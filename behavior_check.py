"""缩略图缓存六项修复的行为自检（不依赖 pytest，纯标准库）。

运行：python3 -I /home/zhangfeng/feedback/uidreczz28hWGoiOmSS/behavior_check.py
（或在仓库根目录：python3 -I behavior_check.py）

脚本用手工构造、可独立核算的最小场景验证六条修复语义，并检查 15 个
公开入口 f(1) 的演示报告、JSON 可序列化与垃圾输入韧性。真实 PIL/cv2
后端与线程并发由 tests/test_thumbcache_behavior.py 在 pytest 下覆盖。
"""

import json
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO))

import desktop.thumbcache as mod  # noqa: E402

ok = True


def check(name, cond, detail=""):
    global ok
    status = "PASS" if cond else "FAIL"
    if not cond:
        ok = False
    print(f"[{status}] {name}" + (f" -- {detail}" if detail and not cond else ""))


ENTRIES = [
    "thc_task_throttle", "thc_write_identity", "thc_request_dedupe",
    "thc_delete_invalidate", "thc_lru_cleanup", "thc_size_fallback",
    "load_thumbcache", "build_thumbcache", "render_thumbcache",
    "validate_thumbcache", "metrics_thumbcache", "audit_thumbcache",
    "fallback_thumbcache", "determinism_thumbcache", "replay_thumbcache",
]
CORE = ENTRIES[:6]

# ---------------------------------------------------------------------------
# 0. 契约入口 f(1)：ok dict、可 JSON 序列化；六个核心报告 fix_verified
# ---------------------------------------------------------------------------
reports = {}
for name in ENTRIES:
    try:
        r = getattr(mod, name)(1)
        json.dumps(r, ensure_ascii=False, default=str)
    except Exception as exc:  # noqa: BLE001
        check(f"{name}(1) 不抛异常且可序列化", False, f"{type(exc).__name__}: {exc}")
        continue
    reports[name] = r
    check(f"{name}(1) ok-dict", isinstance(r, dict) and r.get("ok") is True,
          str(r.get("error", ""))[:160])

for name in CORE:
    r = reports.get(name) or {}
    failed = [k for k, v in r.get("requirement_checks", {}).items() if not v]
    check(f"{name}(1) fix_verified", r.get("fix_verified") is True and not failed,
          str(failed))

# ---------------------------------------------------------------------------
# 1. 任务按优先级限流
# ---------------------------------------------------------------------------
th = reports["thc_task_throttle"]
check("throttle: 旧实现 24 任务一波全并发、滚动卡死",
      th["legacy"]["max_concurrent"] == 24 and th["legacy"]["scroll_freeze"] is True,
      str(th["legacy"]["max_concurrent"]))
fx = th["fixed"]
check("throttle: 修复后并发峰值封顶为 2", fx["max_concurrent_seen"] == 2,
      str(fx["max_concurrent_seen"]))
order = fx["start_order"]
check("throttle: visible 6 个最先、near 6 个次之、background 12 个最后",
      [p for p in order if "visible_" in p] == [f"videos/visible_{i:02d}.mp4" for i in range(1, 7)]
      and [p for p in order if "near_" in p] == [f"videos/near_{i:02d}.mp4" for i in range(1, 7)]
      and [p for p in order if "bg_" in p] == [f"videos/bg_{i:02d}.mp4" for i in range(1, 13)],
      str(order[:8]))
check("throttle: 24 个任务全部完成并写出 24 个身份对象",
      fx["tasks_completed"] == 24 and fx["objects_written"] == 24)
bp = th["backpressure_probe"]
check("throttle: 准入边界 6 时 20 个后台任务只 admitted 6、rejected 14",
      (bp["admitted"], bp["rejected"]) == (6, 14), str(bp))
pe = th["preemption_probe"]
check("throttle: 高优先级可见任务抢占最旧后台排队任务并最先执行",
      pe["preempted"][0]["id"] == "pe-bg-0" and pe["run_start_order"][0] == "pe-vis",
      str(pe))

sched = mod.PriorityThrottler(max_concurrent=1, max_outstanding=2, aging_after=8)
sched.submit(mod.Task("lo", "lo.mp4", priority=2, seq=0), at=0)
check("throttle: 等待老化把后台优先级提升（防饥饿）",
      sched.aged_priority(sched._queued["lo"], 10) == 1
      and sched.aged_priority(sched._queued["lo"], 100) == 0)

# ---------------------------------------------------------------------------
# 2. 写入按文件标识
# ---------------------------------------------------------------------------
wi = reports["thc_write_identity"]
leg = wi["legacy"]
check("identity: 旧实现把 old_name 的任务写到 new_name 槽下",
      leg["misassociated"] is True and leg["written_key"] == "path:videos/new_name.mp4"
      and leg["decoded_from"] == "videos/old_name.mp4", str(leg))
wfx = wi["fixed"]
check("identity: 缓存键与对象路径只含 (dev,ino) 标识、不含文件名",
      "videos/" not in wfx["cache_key"] and "old_name" not in wfx["location"]
      and f"{2001:016x}" in wfx["location"], wfx["location"])
check("identity: 重命名后新路径命中同一身份记录、缩略图字节一致",
      wfx["new_name_lookup_cached"] is True and wfx["bytes_identical_after_rename"] is True
      and set(wfx["paths"]) == {"videos/old_name.mp4", "videos/new_name.mp4"},
      str(wfx["paths"]))
check("identity: 解码期间文件被改写 → 旧提交被 stale-fingerprint 拒绝",
      wfx["stale_commit"]["committed"] is False
      and wfx["stale_commit"]["reason"] == "stale-fingerprint"
      and wfx["stale_writes_rejected"] >= 1, str(wfx["stale_commit"]))

fs = mod.VirtualFS()
fs.add("a.mp4", ino=42, seed=1)
k_before = mod.identity_key(fs.stat("a.mp4")["dev"], fs.stat("a.mp4")["ino"])
fs.rename("a.mp4", "b.mp4")
k_after = mod.identity_key(fs.stat("b.mp4")["dev"], fs.stat("b.mp4")["ino"])
check("identity: rename 保留 dev/ino 标识", k_before == k_after == f"{1:016x}-{42:016x}")
fs.recreate_same_name("b.mp4", seed=2)
k_recreate = mod.identity_key(fs.stat("b.mp4")["dev"], fs.stat("b.mp4")["ino"])
check("identity: 同名重建拿到新 inode", k_recreate != k_after)

# 磁盘原子写入布局（不依赖 PIL，直接写合成 PNG 字节）
with tempfile.TemporaryDirectory(prefix="thc-check-") as tmp:
    store = mod.DiskObjectStore(Path(tmp) / "cache")
    data = mod.synthetic_png(7, 64)[0]
    loc = mod.object_location(mod.identity_key(1, 99), 256, 64)
    n = store.put(loc, data)
    check("identity: 磁盘身份对象原子写入并可读回",
          n == len(data) and store.get(loc) == data and store.exists(loc))
    check("identity: 原子写入不留 tmp 临时文件",
          list((Path(tmp) / "cache" / "tmp").glob("*.tmp")) == [])

# ---------------------------------------------------------------------------
# 3. 请求按去重合并
# ---------------------------------------------------------------------------
dd = reports["thc_request_dedupe"]
check("dedupe: 旧实现同一视频三次请求解码 3 次、写 3 次",
      dd["legacy"]["decode_calls"] == 3 and dd["legacy"]["write_events"] == 3
      and dd["legacy"]["concurrent_decode_peak"] == 3)
dfx = dd["fixed"]
check("dedupe: 三次请求只有一个 leader、合并两个 follower",
      dfx["leader_flags"] == [True, False, False]
      and dfx["coalescer_counters"]["coalesced"] == 2)
check("dedupe: 批次内只解码 1 次、三个调用者拿到同一结果",
      dfx["batch_decode_calls"] == 1 and len(set(dfx["all_result_sha256"])) == 1)
check("dedupe: 完成后的重复请求走缓存；不同档位是不同键；改名别名同键",
      dfx["repeat_cached"] is True and dfx["rename_key_unchanged"] is True
      and dfx["tier96_key"] != dfx["shared_key"])

coal = mod.RequestCoalescer()
tickets = [coal.begin("k") for _ in range(3)]
coal.complete("k", {"v": 1})
check("dedupe: ResultBox 扇出同一结果",
      [t.box.value for t in tickets] == [{"v": 1}] * 3 and coal.counters["leaders"] == 1)

# ---------------------------------------------------------------------------
# 4. 缓存按删除失效
# ---------------------------------------------------------------------------
de = reports["thc_delete_invalidate"]
check("delete: 旧实现同名重建后仍返回旧缩略图",
      de["legacy"]["stale_served"] is True
      and de["legacy"]["served_sha256"] == de["legacy"]["original_sha256"])
dfx4 = de["fixed"]
check("delete: 删除事件清掉记录与对象；同名重建是新 inode、新图",
      dfx4["delete_invalidation"]["removed_records"] == 1
      and dfx4["new_identity"]["ino"] == 4002 and dfx4["old_identity"]["ino"] == 4001
      and dfx4["new_sha256"] != dfx4["old_sha256"] and dfx4["old_object_removed"] is True)
check("delete: 事件丢失时 stat 身份/别名校验懒失效",
      dfx4["lazy_probe"]["lookup_after_replace"] is None
      and dfx4["lazy_probe"]["new_ino"] != 5001
      and dfx4["stale_evicted_counter"] >= 1)

fs4 = mod.VirtualFS()
cache4 = mod.ThumbnailCache(fs=fs4, store=mod.MemoryObjectStore())
fs4.add("videos/y.mp4", seed=1, ino=11)
cache4.get_or_generate("videos/y.mp4")
fs4.recreate_same_name("videos/y.mp4", seed=2)
check("delete: 别名身份变更触发懒失效并生成新图",
      cache4.lookup("videos/y.mp4") is None
      and cache4.get_or_generate("videos/y.mp4")["record"]["identity"]["ino"] != 11)

# ---------------------------------------------------------------------------
# 5. 容量按 LRU 清理
# ---------------------------------------------------------------------------
lr = reports["thc_lru_cleanup"]
check("lru: 最旧 4 条按序淘汰、最近访问的 6 条保留",
      lr["fixed"]["evicted_paths"] == [f"videos/lru_{i:02d}.mp4" for i in range(4)]
      and set(lr["fixed"]["surviving_paths"]) ==
      {f"videos/lru_{i:02d}.mp4" for i in range(4, 10)},
      str(lr["fixed"]["evicted_paths"]))
bp5 = lr["fixed"]["byte_probe"]
check("lru: 字节上限生效且淘汰是 LRU 前缀",
      bp5["remaining_bytes"] <= bp5["cap_bytes"]
      and bp5["evicted_paths"] == [f"videos/lru_{i:02d}.mp4" for i in range(len(bp5["evicted_paths"]))])
check("lru: 旧缓存一年无清理投影 54.75GB（几十 G），策略容量封顶 256MiB",
      lr["legacy_growth"]["projected_year_gb"] >= 30
      and lr["legacy_growth"]["eviction_count"] == 0
      and lr["fixed"]["configured_cap_gb"] <= 0.27)

fs5 = mod.VirtualFS()
cache5 = mod.ThumbnailCache(fs=fs5, store=mod.MemoryObjectStore(), max_entries=100,
                           max_bytes=10 ** 12)
for i in range(6):
    fs5.add(f"v/{i}.mp4", seed=i, ino=200 + i)
    cache5.get_or_generate(f"v/{i}.mp4", 48, now=100 + i)
cache5.lookup("v/4.mp4", 48, now=204)
cache5.lookup("v/5.mp4", 48, now=205)
ev = cache5.enforce_capacity(max_entries=3)
check("lru: 直接引擎场景淘汰 v/0..v/2、保留最近访问的 v/3..v/5",
      [e["path"] for e in ev] == ["v/0.mp4", "v/1.mp4", "v/2.mp4"]
      and {r["path"] for r in cache5.index.all()} == {"v/3.mp4", "v/4.mp4", "v/5.mp4"})

# ---------------------------------------------------------------------------
# 6. 解码按尺寸降级
# ---------------------------------------------------------------------------
sf = reports["thc_size_fallback"]
check("size: 正常视频在目标 256 档一次成功（256x144）",
      sf["normal"]["decoded_tier"] == 256 and sf["normal"]["width"] == 256)
hv = sf["heavy"]
check("size: 256/160 档失败后降到 96（96x54），尝试链完整记录",
      hv["decoded_tier"] == 96 and (hv["width"], hv["height"]) == (96, 54)
      and [(a["tier"], a["ok"]) for a in hv["chain"]] == [(256, False), (160, False), (96, True)],
      str(hv["chain"]))
check("size: 降档后解码像素比源帧缩小百倍以上", hv["pixels_reduction_ratio"] >= 100)
co = sf["corrupt"]
check("size: 全档位失败产出结构化占位 PNG，不抛异常",
      co["status"] == "placeholder" and co["png_magic_ok"] is True)
check("size: 尺寸链构造正确",
      mod.build_tier_chain(256) == [256, 160, 96, 48]
      and mod.build_tier_chain(128) == [128, 96, 48])

# ---------------------------------------------------------------------------
# 7. 生命周期链
# ---------------------------------------------------------------------------
ld = reports["load_thumbcache"]
check("lifecycle: load 14 条内置媒体 + 默认六项策略配置",
      ld["media_count"] == 14 and ld["config"]["max_concurrent"] == 2
      and ld["config"]["key_by"] == "file-identity"
      and ld["config"]["size_tiers"] == [256, 160, 96, 48])

with tempfile.TemporaryDirectory(prefix="thc-check-") as tmp:
    feed = Path(tmp) / "config.json"
    feed.write_text(json.dumps({"target_size": 128, "max_concurrent": 4,
                                "files": [{"path": "a.mp4"}, {"path": "b.mp4"}]},
                               ensure_ascii=False), encoding="utf-8")
    fl = mod.load_thumbcache({"path": str(feed)})
    check("lifecycle: load JSON 配置文件覆盖参数与清单",
          fl["ok"] and fl["source"] == "file" and fl["media_count"] == 2
          and fl["config"]["target_size"] == 128 and fl["config"]["max_concurrent"] == 4)

bd = reports["build_thumbcache"]
check("lifecycle: build 六项全绿、九个组件就绪",
      bd["all_requirements_met"] and bd["requirements_met"] == 6
      and bd["component_count"] == 9)

rd = reports["render_thumbcache"]
check("lifecycle: render 12 格按优先级排序、首格 visible、HTML 带身份键",
      rd["row_count"] == 12 and rd["all_ready"] and rd["priority_order_ok"]
      and rd["top_path"] == "videos/grid_visible_01.mp4"
      and 'data-priority="visible"' in rd["html"] and "thumb-grid" in rd["html"])

vd = reports["validate_thumbcache"]
check("lifecycle: validate 8/8 检查通过且 15 个坏配置全被拒、好配置通过",
      vd["valid"] and vd["checks_passed"] == vd["checks_total"] == 8
      and vd["bad_config_rejected"] and vd["bad_probe_count"] == 15
      and len(vd["bad_config_issues"]) == 15 and vd["accepted_bad_configs"] == []
      and mod.validate_config(mod.DEFAULT_CONFIG)["valid"]
      and not mod.validate_config({"key_by": "path"})["valid"])

md = reports["metrics_thumbcache"]
check("lifecycle: metrics 六项修复 6/6，回放计数 coalesced=2 / lru_evicted=6",
      md["six_fixes_verified"] == 6 and md["all_requirements_met"]
      and md["counters"]["coalesced"] == 2 and md["counters"]["lru_evicted"] == 6
      and md["headline"]["throttle_fixed_max_concurrent_seen"] == 2)

au = reports["audit_thumbcache"]
check("lifecycle: audit 8 阶段无违规",
      au["ok"] and au["stage_count"] == 8 and au["violations"] == [],
      str([v["stage"] for v in au["violations"]]))

fb = reports["fallback_thumbcache"]
check("lifecycle: fallback 15 个垃圾探针下六个入口均结构化 ok",
      fb["all_safe"] and fb["all_errors_structured"]
      and fb["probes_ok"] == fb["probes_total"] == 15 and fb["raised_probes"] == [],
      str(fb["raised_probes"])[:200])

dt = reports["determinism_thumbcache"]
check("lifecycle: determinism 三次稳定哈希一致（64 位 sha256）",
      dt["deterministic"] and len(set(dt["hashes"])) == 1 and len(dt["hash"]) == 64)

rp = reports["replay_thumbcache"]
check("lifecycle: replay 22 事件、七项不变量全绿、最终索引 8 条",
      rp["all_requirements_met"] and rp["events"] == 22
      and rp["final_index_size"] == 8 and all(rp["requirement_checks"].values()),
      str(rp["requirement_checks"]))
check("lifecycle: replay 关键计数 去重合并2 / 陈旧拒绝1 / LRU淘汰6 / 降级≥1",
      rp["counters"]["coalesced"] == 2
      and rp["counters"]["stale_writes_rejected"] == 1
      and rp["counters"]["lru_evicted"] == 6
      and rp["counters"]["tier_degradations"] >= 1,
      json.dumps(rp["counters"], ensure_ascii=False))

# ---------------------------------------------------------------------------
# 8. 垃圾输入韧性（全部 15 个入口）
# ---------------------------------------------------------------------------
for name in ENTRIES:
    fn = getattr(mod, name)
    bad = False
    for probe in [None, "", [], {}, {"x": [None, 1, object()]}, object(), 0, 1.5, True]:
        try:
            out = fn(probe)
            assert isinstance(out, dict) and "ok" in out
            json.dumps(out, ensure_ascii=False, default=str)
        except Exception as exc:  # noqa: BLE001
            check(f"robust {name}", False, repr(exc))
            bad = True
            break
    if bad:
        break
else:
    check("all 15 entries robust to empty/None/garbage", True)

print()
print("ALL PASS" if ok else "SOME FAILED")
sys.exit(0 if ok else 1)
