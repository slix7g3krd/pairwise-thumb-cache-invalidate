"""六项修复的仓库内行为测试（在 15 个契约用例之外补充真实断言）。

运行：python -m pytest -q

对应题目六条修复要求：
任务按优先级限流 / 写入按文件标识 / 请求按去重合并 /
缓存按删除失效 / 容量按 LRU 清理 / 解码按尺寸降级。
其中真实文件系统、PIL 图像后端、cv2 视频后端与线程并发用例
在本机具备 PIL/cv2 时运行；纯引擎场景只依赖标准库。
"""

import json
import os
import threading
import time

import pytest

import desktop.thumbcache as mod

ENTRIES = [
    "thc_task_throttle", "thc_write_identity", "thc_request_dedupe",
    "thc_delete_invalidate", "thc_lru_cleanup", "thc_size_fallback",
    "load_thumbcache", "build_thumbcache", "render_thumbcache",
    "validate_thumbcache", "metrics_thumbcache", "audit_thumbcache",
    "fallback_thumbcache", "determinism_thumbcache", "replay_thumbcache",
]
CORE = ENTRIES[:6]

# 模块级共享一次 f(1) 报告，避免生命周期入口重复跑重场景。
REPORTS = {name: getattr(mod, name)(1) for name in ENTRIES}


# ---------------------------------------------------------------- 契约健壮性

@pytest.mark.parametrize("name", ENTRIES)
def test_all_entries_demo_return_ok_json_dict(name):
    r = REPORTS[name]
    assert isinstance(r, dict) and r.get("ok") is True
    json.dumps(r, ensure_ascii=False, default=str)


@pytest.mark.parametrize("name", CORE)
def test_core_entries_tolerate_garbage(name):
    # 全 15 入口的垃圾矩阵由仓库根目录 behavior_check.py 覆盖；
    # 这里只对六个复杂核心入口跑丰富探针，避免重生命周期入口反复整场景。
    fn = getattr(mod, name)
    probes = (None, "", 0, 1.5, True, [], {}, object(), lambda: None,
             b"bytes", float("nan"), "   ", {"x": [None, 1, object()]},
             [1, 2, 3], (object(),))
    for probe in probes:
        out = fn(probe)
        assert isinstance(out, dict) and "ok" in out
        json.dumps(out, ensure_ascii=False, default=str)


# ---------------------------------------------------------------- 1. 优先级限流

def test_throttle_demo_reproduces_unbounded_concurrency():
    r = REPORTS["thc_task_throttle"]
    assert r["fix_verified"] is True
    leg = r["legacy"]
    assert leg["submitted"] == 24 and leg["max_concurrent"] == 24
    assert leg["first_wave_starts"] == 24 and leg["scroll_freeze"] is True
    assert leg["decoded_pixels_total"] == 24 * 1920 * 1080


def test_throttle_demo_caps_concurrency_and_orders_priority():
    r = REPORTS["thc_task_throttle"]
    fx = r["fixed"]
    assert fx["max_concurrent_seen"] == 2
    assert fx["tasks_completed"] == 24 and fx["objects_written"] == 24
    order = fx["start_order"]
    assert order == r["legacy"]["start_order"] and order == fx["finish_order"]
    assert [p for p in order if "visible_" in p] == [
        f"videos/visible_{i:02d}.mp4" for i in range(1, 7)]
    assert [p for p in order if "near_" in p] == [
        f"videos/near_{i:02d}.mp4" for i in range(1, 7)]
    assert [p for p in order if "bg_" in p] == [
        f"videos/bg_{i:02d}.mp4" for i in range(1, 13)]
    assert fx["decoded_pixels_total"] < r["legacy"]["decoded_pixels_total"] // 50
    # 背压探针：边界 6 → 准入 6、拒绝 14
    bp = r["backpressure_probe"]
    assert (bp["submitted"], bp["admitted"], bp["rejected"]) == (20, 6, 14)
    # 抢占探针：可见任务抢占最旧的后台排队任务并最先执行
    pe = r["preemption_probe"]
    assert pe["preempted"][0]["id"] == "pe-bg-0"
    assert pe["run_start_order"][0] == "pe-vis"


def test_priority_throttler_aging_and_rejection():
    th = mod.PriorityThrottler(max_concurrent=1, max_outstanding=2, aging_after=8)
    t = mod.Task("low", "low.mp4", priority=mod.PRIORITY_BACKGROUND, seq=0)
    t.enqueued_at = 0
    assert th.aged_priority(t, 10) == 1          # 等待 10 tick，提升一档
    assert th.aged_priority(t, 100) == 0         # 最多提升到 visible
    assert th.submit(mod.Task("a", "a.mp4", priority=2, seq=1)) == "admitted"
    assert th.submit(mod.Task("b", "b.mp4", priority=2, seq=2)) == "admitted"
    assert th.submit(mod.Task("c", "c.mp4", priority=2, seq=3)) == "rejected"


def test_threaded_executor_honors_priority_and_cap():
    ex = mod.ThrottledExecutor(max_workers=2, max_queue=10)
    try:
        gate1, gate2 = threading.Event(), threading.Event()
        starts = []
        lock = threading.Lock()

        def blocked(gate, label):
            with lock:
                starts.append(label)
            gate.wait(5)

        f1 = ex.submit(blocked, gate1, "bg1", priority=2, label="bg1")
        f2 = ex.submit(blocked, gate2, "bg2", priority=2, label="bg2")
        deadline = time.time() + 5
        while ex.snapshot()["active"] < 2 and time.time() < deadline:
            time.sleep(0.01)
        assert ex.snapshot()["active"] == 2

        fvis = ex.submit(lambda: starts.append("vis"), priority=0, label="vis")
        fbg3 = ex.submit(lambda: starts.append("bg3"), priority=2, label="bg3")
        gate1.set()
        assert f1.result(5) is None
        assert fvis.result(5) is None      # 高优先级先被 worker 取走
        gate2.set()
        assert f2.result(5) is None
        assert fbg3.result(5) is None
        assert starts.index("vis") < starts.index("bg3")
        assert ex.max_active_seen <= 2
    finally:
        ex.shutdown()


# ---------------------------------------------------------------- 2. 写入按文件标识

def test_write_identity_demo_evidence():
    r = REPORTS["thc_write_identity"]
    assert r["fix_verified"] is True
    leg = r["legacy"]
    assert leg["misassociated"] is True
    assert leg["written_key"] == "path:videos/new_name.mp4"
    assert leg["decoded_from"] == "videos/old_name.mp4"
    fx = r["fixed"]
    assert fx["new_name_lookup_cached"] is True
    assert fx["bytes_identical_after_rename"] is True
    assert set(fx["paths"]) == {"videos/old_name.mp4", "videos/new_name.mp4"}
    assert "videos/" not in fx["cache_key"]
    assert fx["stale_commit"]["committed"] is False
    assert fx["stale_commit"]["reason"] == "stale-fingerprint"
    assert fx["stale_writes_rejected"] >= 1


def test_identity_key_stable_across_rename_and_new_inode():
    fs = mod.VirtualFS()
    fs.add("a.mp4", ino=42, seed=1)
    k1 = mod.identity_key(fs.stat("a.mp4")["dev"], fs.stat("a.mp4")["ino"])
    fs.rename("a.mp4", "b.mp4")
    k2 = mod.identity_key(fs.stat("b.mp4")["dev"], fs.stat("b.mp4")["ino"])
    assert k1 == k2 and mod.parse_identity_key(k1) == (mod.VirtualFS.DEV, 42)
    fs.recreate_same_name("b.mp4", seed=2)
    k3 = mod.identity_key(fs.stat("b.mp4")["dev"], fs.stat("b.mp4")["ino"])
    assert k3 != k1


def test_real_disk_cache_identity_rename_lru_and_reload(tmp_path):
    from PIL import Image, ImageDraw

    media = tmp_path / "media"
    media.mkdir()
    cache_dir = tmp_path / "cache"
    clock = {"t": 1000.0}
    cache = mod.ThumbnailCache(
        cache_dir, fs=mod.RealFS(media), now_fn=lambda: clock["t"],
        max_entries=3, max_bytes=10 ** 12)

    def make_png(name, color):
        p = media / name
        img = Image.new("RGB", (320, 240), color)
        ImageDraw.Draw(img).rectangle([20, 20, 300, 220], fill=(20, 20, 40))
        img.save(p)
        return p

    p1 = make_png("a.png", (120, 60, 200))
    r1 = cache.get_or_generate(str(p1), 128, now=1000)
    assert r1["committed"] and r1["record"]["backend"] == "pil"
    assert max(r1["record"]["width"], r1["record"]["height"]) <= 128
    sha1 = r1["record"]["sha256"]
    location1 = r1["record"]["location"]

    # 重命名：同一 inode，新路径命中同一身份槽
    os.rename(p1, media / "b.png")
    hit = cache.get_or_generate(str(media / "b.png"), 128, now=1001)
    assert hit["cached"] is True
    assert hit["record"]["sha256"] == sha1
    assert cache.store.exists(location1)

    # 再生成 4 张 → 条目上限 3，LRU 淘汰最旧
    for i, color in enumerate([(10, 200, 10), (200, 10, 10), (10, 10, 200), (200, 200, 10)]):
        cache.get_or_generate(str(make_png(f"c{i}.png", color)), 128, now=1002 + i)
    assert len(cache.index) == 3
    assert (cache_dir / mod.CACHE_INDEX_NAME).is_file()
    assert list((cache_dir / "objects").rglob("*.png"))

    # 重新打开缓存：索引从磁盘恢复，LRU 状态延续
    reloaded = mod.ThumbnailCache(
        cache_dir, fs=mod.RealFS(media), now_fn=lambda: clock["t"],
        max_entries=3, max_bytes=10 ** 12)
    assert len(reloaded.index) == 3
    stats = reloaded.stats()
    assert stats["entries"] == 3 and stats["total_bytes"] > 0


# ---------------------------------------------------------------- 3. 请求去重合并

def test_dedupe_demo_evidence():
    r = REPORTS["thc_request_dedupe"]
    assert r["fix_verified"] is True
    assert r["legacy"]["decode_calls"] == 3
    assert r["legacy"]["write_events"] == 3
    fx = r["fixed"]
    assert fx["leader_flags"] == [True, False, False]
    assert fx["coalescer_counters"]["coalesced"] == 2
    assert fx["batch_decode_calls"] == 1
    assert len(set(fx["all_result_sha256"])) == 1
    assert fx["repeat_cached"] is True
    assert fx["rename_key_unchanged"] is True


def test_coalescer_three_begin_one_leader():
    coal = mod.RequestCoalescer()
    tickets = [coal.begin("k") for _ in range(3)]
    assert [t.leader for t in tickets] == [True, False, False]
    coal.complete("k", "payload")
    assert all(t.box.value == "payload" for t in tickets)
    assert coal.counters["coalesced"] == 2


def test_threaded_fetch_coalesced_decodes_once():
    fs = mod.VirtualFS()
    fs.add("videos/t.mp4", seed=1, ino=777)
    cache = mod.ThumbnailCache(fs=fs, store=mod.MemoryObjectStore(), target_size=128)
    started = threading.Event()
    release = threading.Event()
    calls: list[str] = []
    real_decoder = mod.decode_thumbnail

    def slow_decoder(path, **kwargs):
        calls.append(path)
        started.set()
        assert release.wait(5)
        return real_decoder(path, **kwargs)

    cache.decoder = slow_decoder
    results: list[dict] = []
    errors: list[BaseException] = []

    def worker():
        try:
            results.append(cache.fetch_coalesced("videos/t.mp4", 128))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for t in threads:
        t.start()
    assert started.wait(5)
    deadline = time.time() + 5
    while cache.coalescer.counters["requests"] < 3 and time.time() < deadline:
        time.sleep(0.01)
    assert cache.coalescer.counters["requests"] == 3
    assert cache.coalescer.counters["coalesced"] == 2
    assert len(calls) == 1
    release.set()
    for t in threads:
        t.join(5)
    assert not errors
    assert len(calls) == 1 and len(results) == 3
    assert len({r["record"]["sha256"] for r in results}) == 1


# ---------------------------------------------------------------- 4. 删除失效

def test_delete_demo_evidence():
    r = REPORTS["thc_delete_invalidate"]
    assert r["fix_verified"] is True
    assert r["legacy"]["stale_served"] is True
    fx = r["fixed"]
    assert fx["delete_invalidation"]["removed_records"] == 1
    assert fx["new_identity"]["ino"] == 4002
    assert fx["old_identity"]["ino"] == 4001
    assert fx["new_sha256"] != fx["old_sha256"]
    assert fx["old_object_removed"] is True
    assert fx["lazy_probe"]["new_ino"] != 5001
    assert fx["stale_evicted_counter"] >= 1


def test_delete_hook_and_lazy_alias_invalidation():
    fs = mod.VirtualFS()
    cache = mod.ThumbnailCache(fs=fs, store=mod.MemoryObjectStore())
    fs.add("videos/x.mp4", seed=1, ino=10)
    cache.get_or_generate("videos/x.mp4")
    info = cache.on_path_deleted("videos/x.mp4")
    assert info["removed_records"] == 1 and len(cache.index) == 0

    # 删除事件丢失 + 同名重建（新 inode）：lookup 的别名身份校验清掉旧记录
    fs.add("videos/y.mp4", seed=1, ino=11)
    cache.get_or_generate("videos/y.mp4")
    fs.recreate_same_name("videos/y.mp4", seed=2)
    assert cache.lookup("videos/y.mp4") is None
    assert cache.counters["stale_evicted"] >= 1
    again = cache.get_or_generate("videos/y.mp4")
    assert again["record"]["identity"]["ino"] != 11


# ---------------------------------------------------------------- 5. LRU

def test_lru_demo_evidence():
    r = REPORTS["thc_lru_cleanup"]
    assert r["fix_verified"] is True
    fx = r["fixed"]
    assert fx["evicted_paths"] == [f"videos/lru_{i:02d}.mp4" for i in range(4)]
    assert set(fx["surviving_paths"]) == {
        f"videos/lru_{i:02d}.mp4" for i in range(4, 10)}
    assert fx["objects_removed"] is True
    bp = fx["byte_probe"]
    assert bp["remaining_bytes"] <= bp["cap_bytes"]
    assert r["legacy_growth"]["projected_year_gb"] >= 30
    assert r["legacy_growth"]["eviction_count"] == 0


def test_lru_eviction_order_and_capacity():
    fs = mod.VirtualFS()
    cache = mod.ThumbnailCache(fs=fs, store=mod.MemoryObjectStore(),
                               max_entries=100, max_bytes=10 ** 12)
    for i in range(6):
        fs.add(f"v/{i}.mp4", seed=i, ino=200 + i)
        cache.get_or_generate(f"v/{i}.mp4", 48, now=100 + i)
    for i in (5, 4):  # 最近访问 4、5
        cache.lookup(f"v/{i}.mp4", 48, now=200 + i)
    evicted = cache.enforce_capacity(max_entries=3)
    assert [e["path"] for e in evicted] == ["v/0.mp4", "v/1.mp4", "v/2.mp4"]
    assert {r["path"] for r in cache.index.all()} == {"v/3.mp4", "v/4.mp4", "v/5.mp4"}


# ---------------------------------------------------------------- 6. 尺寸降级

def test_size_fallback_demo_evidence():
    r = REPORTS["thc_size_fallback"]
    assert r["fix_verified"] is True
    assert r["normal"]["decoded_tier"] == 256
    heavy = r["heavy"]
    assert heavy["decoded_tier"] == 96 and (heavy["width"], heavy["height"]) == (96, 54)
    chain = [(a["tier"], a["ok"]) for a in heavy["chain"]]
    assert chain == [(256, False), (160, False), (96, True)]
    assert heavy["pixels_reduction_ratio"] >= 100
    corrupt = r["corrupt"]
    assert corrupt["status"] == "placeholder" and corrupt["png_magic_ok"] is True
    assert mod.build_tier_chain(128) == [128, 96, 48]


def test_real_cv2_video_decodes_at_degraded_size(tmp_path):
    cv2 = pytest.importorskip("cv2")
    import numpy as np
    p = tmp_path / "clip.mp4"
    writer = cv2.VideoWriter(str(p), cv2.VideoWriter_fourcc(*"mp4v"), 10, (320, 240))
    assert writer.isOpened()
    for i in range(12):
        frame = np.full((240, 320, 3), (i * 15 % 255, 80, 200), dtype=np.uint8)
        cv2.putText(frame, str(i), (120, 140), cv2.FONT_HERSHEY_SIMPLEX, 2,
                    (255, 255, 255), 3)
        writer.write(frame)
    writer.release()
    res = mod.decode_thumbnail(str(p), target_size=128, tiers=(128, 96, 48), backend="auto")
    assert res["backend"] == "cv2"
    assert max(res["width"], res["height"]) <= 128
    assert mod._png_magic(res["data"])


def test_strict_cv2_corrupt_video_falls_back_to_placeholder(tmp_path):
    pytest.importorskip("cv2")
    bad = tmp_path / "bad.mp4"
    bad.write_bytes(b"not a real video container" * 32)
    res = mod.decode_thumbnail(str(bad), target_size=64, tiers=(64, 32), backend="cv2")
    assert res["all_tiers_failed"] is True
    assert res["backend"] == "synthetic-placeholder"
    assert mod._png_magic(res["data"])


def test_real_pil_image_tier_chain(tmp_path):
    PIL = pytest.importorskip("PIL")
    from PIL import Image
    p = tmp_path / "photo.png"
    Image.new("RGB", (800, 600), (10, 120, 200)).save(p)
    res = mod.decode_thumbnail(str(p), target_size=96, tiers=(96, 48), backend="auto")
    assert res["backend"] == "pil"
    assert max(res["width"], res["height"]) <= 96


# ---------------------------------------------------------------- 生命周期链

def test_lifecycle_load_file_feed(tmp_path):
    loaded = REPORTS["load_thumbcache"]
    assert loaded["media_count"] == 14
    assert loaded["config"]["max_concurrent"] == 2
    feed = tmp_path / "config.json"
    feed.write_text(json.dumps({
        "target_size": 128, "max_concurrent": 4,
        "files": [{"path": "a.mp4"}, {"path": "b.mp4"}],
    }, ensure_ascii=False), encoding="utf-8")
    from_file = mod.load_thumbcache({"path": str(feed)})
    assert from_file["ok"] is True and from_file["source"] == "file"
    assert from_file["config"]["target_size"] == 128
    assert from_file["config"]["max_concurrent"] == 4
    assert from_file["media_count"] == 2


def test_lifecycle_build_render_validate():
    build = REPORTS["build_thumbcache"]
    assert build["all_requirements_met"] is True
    assert build["component_count"] == 9 and build["requirements_met"] == 6

    render = REPORTS["render_thumbcache"]
    assert render["row_count"] == 12 and render["all_ready"] is True
    assert render["top_path"] == "videos/grid_visible_01.mp4"
    assert render["priority_order_ok"] is True
    assert 'data-priority="visible"' in render["html"]

    validate = REPORTS["validate_thumbcache"]
    assert validate["valid"] is True
    assert validate["checks_passed"] == validate["checks_total"] == 8
    assert validate["bad_config_rejected"] is True
    assert validate["bad_probe_count"] == 15
    assert len(validate["bad_config_issues"]) == 15
    assert validate["accepted_bad_configs"] == []
    assert mod.validate_config(mod.DEFAULT_CONFIG)["valid"] is True
    assert mod.validate_config({"throttle": "unbounded"})["valid"] is False


def test_lifecycle_metrics_audit_determinism():
    metrics = REPORTS["metrics_thumbcache"]
    assert metrics["six_fixes_verified"] == 6
    assert metrics["headline"]["throttle_legacy_max_concurrent"] == 24
    assert metrics["headline"]["throttle_fixed_max_concurrent_seen"] == 2
    assert metrics["counters"]["coalesced"] == 2
    assert metrics["counters"]["lru_evicted"] == 6

    audit = REPORTS["audit_thumbcache"]
    assert audit["ok"] is True and audit["stage_count"] == 8
    assert audit["violations"] == []

    det = REPORTS["determinism_thumbcache"]
    assert det["deterministic"] is True and len(set(det["hashes"])) == 1
    assert len(det["hash"]) == 64


def test_lifecycle_fallback_probes():
    fb = REPORTS["fallback_thumbcache"]
    assert fb["all_safe"] is True and fb["all_errors_structured"] is True
    assert fb["probes_ok"] == fb["probes_total"] == 15
    assert fb["raised_probes"] == []


def test_replay_end_to_end():
    rp = REPORTS["replay_thumbcache"]
    assert rp["all_requirements_met"] is True
    assert rp["events"] == 22
    c = rp["counters"]
    assert c["coalesced"] == 2
    assert c["decodes"] >= 7
    assert c["stale_writes_rejected"] == 1
    assert c["lru_evicted"] == 6
    assert c["tier_degradations"] >= 1
    assert rp["final_index_size"] == 8
    # 事件流里每条记录都可 JSON 序列化
    json.dumps(rp["transcript"], ensure_ascii=False)
