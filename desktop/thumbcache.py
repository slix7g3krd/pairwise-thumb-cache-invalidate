"""文件管理器视频缩略图缓存核心模块。

修复纲领（与题目六条症状一一对应）：

1. 任务按优先级限流 ``thc_task_throttle``
   滚动到含大量视频的目录时，旧实现对每个视频无界并发解码、按提交顺序
   全量出图，磁盘被缩略图/临时文件占满、列表滚动卡死。修复后任务分
   ``visible / near / background`` 三级优先级，经优先级堆调度，并发数有
   上限、队列有准入边界（满时高优先级可抢占低优先级排队任务），低优先级
   等待还有老化防饥饿；演示中 24 个视频的解码并发峰值从 24 降到 2。

2. 写入按文件标识 ``thc_write_identity``
   缓存对象以 ``(dev, ino)`` 文件标识寻址，而不是路径字符串；写入走
   “临时文件 + 原子 replace”。任务在入队时捕获文件标识与指纹
   ``(mtime_ns, size)``，提交前做守卫校验：重命名只改路径别名、标识不变
   仍命中；解码期间文件被改写导致指纹变化的旧任务结果被拒绝，绝不覆盖。

3. 请求按去重合并 ``thc_request_dedupe``
   同一个视频的三次请求（网格单元格 / 滚动预取 / 详情预览）合并为同一个
   在途任务：``RequestCoalescer`` 以缓存键为单位选一个 leader 执行解码，
   其余 follower 共享同一结果；三次请求只解码一次、只写一次。

4. 缓存按删除失效 ``thc_delete_invalidate``
   文件删除事件按文件标识清掉该标识的全部尺寸记录与对象；即使删除事件
   丢失，查找时也会用 ``stat`` 的 ``(dev, ino, mtime_ns, size)`` 校验，
   删除后同名重建（新 inode）不会再显示旧缩略图。

5. 容量按 LRU 清理 ``thc_lru_cleanup``
   索引记录 ``last_access`` / ``access_count``，写入后按 ``max_entries``
   与 ``max_bytes`` 双容量执行 LRU 淘汰（最久未访问先删），缓存目录
   一年也不会无限增长到几十 G。

6. 解码按尺寸降级 ``thc_size_fallback``
   解码目标按长边尺寸链 ``256 → 160 → 96 → 48`` 逐级降级：高档位解码
   失败（损坏 / 内存压力 / 后端缺失）时自动尝试更小尺寸，输出长边永远
   不超过目标；全部失败时产出结构化占位图并计数，而不是让整个列表崩掉。

模块同时提供 9 个生命周期入口：load / build / render / validate / metrics /
audit / fallback / determinism / replay。所有公开入口都以 ``*args,
**kwargs`` 容错，``fn(1)`` 运行内置确定性演示并返回带 ``ok=True`` 的证据
字典；字典输入可以覆盖演示参数。核心引擎只依赖标准库；PIL / cv2 仅在
真实文件后端中惰性导入。
"""

from __future__ import annotations

import collections
import functools
import hashlib
import heapq
import json
import os
import struct
import threading
import time
import zlib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Callable

__all__ = [
    # 六个修复入口
    "thc_task_throttle",
    "thc_write_identity",
    "thc_request_dedupe",
    "thc_delete_invalidate",
    "thc_lru_cleanup",
    "thc_size_fallback",
    # 九个生命周期入口
    "load_thumbcache",
    "build_thumbcache",
    "render_thumbcache",
    "validate_thumbcache",
    "metrics_thumbcache",
    "audit_thumbcache",
    "fallback_thumbcache",
    "determinism_thumbcache",
    "replay_thumbcache",
    # 可复用引擎与工具
    "canonical_hash",
    "identity_key",
    "cache_key",
    "parse_identity_key",
    "stat_identity",
    "fingerprint_of",
    "same_identity",
    "same_fingerprint",
    "build_tier_chain",
    "fit_dimensions",
    "encode_png_rows",
    "DecodeError",
    "ThumbnailDecodeError",
    "decode_thumbnail",
    "synthetic_decode",
    "VirtualFS",
    "RealFS",
    "MemoryObjectStore",
    "DiskObjectStore",
    "CacheIndex",
    "ThumbnailCache",
    "WriteToken",
    "RequestCoalescer",
    "CoalesceTicket",
    "ResultBox",
    "Task",
    "PriorityThrottler",
    "ThrottledExecutor",
    "LegacyPathCache",
    "validate_config",
    "ThumbnailSession",
    "PRIORITY_VISIBLE",
    "PRIORITY_NEAR",
    "PRIORITY_BACKGROUND",
    "PRIORITY_NAMES",
    "SIZE_TIERS",
    "DEFAULT_CONFIG",
    "DEMO_MEDIA",
    "DEMO_GRID",
    "DEMO_EVENTS",
    "_REPLAY_INPUT",
    "_SIX_ENTRIES",
]

# ---------------------------------------------------------------------------
# 常量与默认配置
# ---------------------------------------------------------------------------

PRIORITY_VISIBLE = 0    # 正在屏幕上的单元格
PRIORITY_NEAR = 1       # 即将进入视口
PRIORITY_BACKGROUND = 2  # 离屏后台预取

PRIORITY_NAMES = {
    PRIORITY_VISIBLE: "visible",
    PRIORITY_NEAR: "near",
    PRIORITY_BACKGROUND: "background",
}

# 解码尺寸降级链（缩略图长边像素，从大到小）。
SIZE_TIERS = (256, 160, 96, 48)
DEFAULT_TARGET_SIZE = 256

DEFAULT_MAX_CONCURRENT = 2     # 同时解码的任务上限（限流核心）
DEFAULT_MAX_QUEUE = 16          # 生产线程池等待队列上限
DEFAULT_MAX_ENTRIES = 20000    # 缓存条目数上限
DEFAULT_MAX_BYTES = 256 * 1024 * 1024  # 缓存总容量上限 256 MiB

CACHE_INDEX_NAME = "index.json"
CACHE_TMP_DIR = "tmp"

# 旧实现把整帧原样落盘时的单张估算字节（约 2.5MB，用于“一年几十 G”投影）。
LEGACY_FULL_THUMB_BYTES = 2_500_000
LEGACY_DAILY_VIDEOS = 60
LEGACY_YEAR_DAYS = 365

IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".webp", ".bmp", ".gif", ".tif", ".tiff"}
VIDEO_SUFFIXES = {".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v", ".flv", ".wmv"}


def default_config() -> dict[str, Any]:
    """返回当前修复策略的默认配置（``validate_config`` 的合格基准）。"""
    return {
        "throttle": "priority-concurrency",
        "max_concurrent": DEFAULT_MAX_CONCURRENT,
        "max_queue": DEFAULT_MAX_QUEUE,
        "key_by": "file-identity",
        "write_identity": True,
        "atomic_write": True,
        "dedupe": True,
        "coalesce_inflight": True,
        "invalidate_on_delete": True,
        "lazy_stat_validation": True,
        "lru": True,
        "max_entries": DEFAULT_MAX_ENTRIES,
        "max_bytes": DEFAULT_MAX_BYTES,
        "target_size": DEFAULT_TARGET_SIZE,
        "size_tiers": list(SIZE_TIERS),
        "decode": "size-degraded",
    }


DEFAULT_CONFIG = default_config()


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

def canonical_hash(value: Any) -> str:
    """对任意 JSON 化对象求稳定 SHA-256（键排序、无空白）。"""
    text = json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _to_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return default
        return int(value)
    if isinstance(value, str):
        try:
            return int(float(value.strip()))
        except ValueError:
            return default
    return default


def _text(value: Any, default: str = "") -> str:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    return str(value)


def _clamp(value: int, low: int, high: int) -> int:
    return max(low, min(high, value))


_POLICY = {
    "thc_task_throttle": "priority-heap + concurrency-cap + bounded-admission",
    "thc_write_identity": "identity-addressed atomic write with commit guard",
    "thc_request_dedupe": "in-flight key coalescing one leader fans out",
    "thc_delete_invalidate": "delete-event + stat identity/fingerprint invalidation",
    "thc_lru_cleanup": "dual-capacity LRU eviction by last_access",
    "thc_size_fallback": "descending size-tier decode degradation",
    "load_thumbcache": "load config/manifest/index",
    "build_thumbcache": "compose six-fix cache session",
    "render_thumbcache": "render priority-ordered thumbnail grid",
    "validate_thumbcache": "reject legacy configs",
    "metrics_thumbcache": "six-fix counters",
    "audit_thumbcache": "invariant audit stages",
    "fallback_thumbcache": "degrade to structured result",
    "determinism_thumbcache": "stable hash across runs",
    "replay_thumbcache": "event-stream replay",
}


def _safe_entry(fn: Callable[..., dict]) -> Callable[..., dict]:
    """公开入口兜底：任何入参都不能让入口抛异常。"""

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> dict:
        try:
            result = fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - 入口必须返回结构化结果
            return {
                "ok": False,
                "entry": fn.__name__,
                "error": f"{type(exc).__name__}: {exc}",
                "policy": _POLICY.get(fn.__name__, "builtin-demo"),
            }
        if not isinstance(result, dict):
            result = {"ok": True, "entry": fn.__name__, "value": result}
        result.setdefault("ok", True)
        result.setdefault("entry", fn.__name__)
        result.setdefault("policy", _POLICY.get(fn.__name__, "builtin-demo"))
        return result

    return wrapper


def _spec(args: tuple, kwargs: Mapping) -> dict:
    """把 ``*args/**kwargs`` 归一为配置字典；``1`` 表示跑内置演示。

    第一个位置参数可以是配置字典、列表（文件清单/事件流）、字符串（路径）
    或任意标量（``1`` 表示演示）。其余位置参数按 ``_arg1`` 保存。
    """
    out: dict[str, Any] = {}
    positional = list(args)
    if positional:
        first = positional[0]
        if isinstance(first, Mapping):
            out.update(dict(first))
        elif isinstance(first, (list, tuple)):
            out["files"] = list(first)
        elif isinstance(first, str):
            out["path"] = first
        elif isinstance(first, (bytes, bytearray)):
            out["data"] = bytes(first)
        else:
            out["demo"] = first
    for index, extra in enumerate(positional[1:], start=1):
        out[f"_arg{index}"] = extra
    if kwargs:
        out.update(dict(kwargs))
    if not out:
        out["demo"] = 1
    return out


# ---------------------------------------------------------------------------
# 文件标识：(dev, ino) 寻址，路径只是可变别名
# ---------------------------------------------------------------------------

def identity_key(dev: Any, ino: Any) -> str:
    """把 ``(device, inode)`` 格式化为稳定的标识字符串。"""
    return f"{_to_int(dev):016x}-{_to_int(ino):016x}"


def parse_identity_key(key: str) -> tuple[int, int]:
    dev_hex, ino_hex = _text(key).split("-", 1)
    return int(dev_hex, 16), int(ino_hex, 16)


def cache_key(id_key: str, tier: int) -> str:
    return f"id-{id_key}@t{_to_int(tier)}"


def stat_identity(st: os.stat_result | Mapping) -> dict[str, int]:
    """从 ``os.stat_result`` 或字典提取文件标识。"""
    if isinstance(st, Mapping):
        return {"dev": _to_int(st.get("dev")), "ino": _to_int(st.get("ino"))}
    return {"dev": int(st.st_dev), "ino": int(st.st_ino)}


def fingerprint_of(st: os.stat_result | Mapping) -> dict[str, int]:
    """文件内容/版本指纹：``(mtime_ns, size)``。

    重命名不改变两者；同 inode 改写内容会改变 mtime/size；删除后同名重建
    通常拿到新 inode。三者组合足以识别“这个路径现在指向的是不是同一个
    文件版本”。
    """
    if isinstance(st, Mapping):
        return {
            "mtime_ns": _to_int(st.get("mtime_ns", st.get("mtime"))),
            "size": _to_int(st.get("size")),
        }
    return {"mtime_ns": int(st.st_mtime_ns), "size": int(st.st_size)}


def same_identity(a: Mapping | None, b: Mapping | None) -> bool:
    return bool(a and b and _to_int(a.get("dev")) == _to_int(b.get("dev"))
                and _to_int(a.get("ino")) == _to_int(b.get("ino")))


def same_fingerprint(a: Mapping | None, b: Mapping | None) -> bool:
    return bool(a and b and _to_int(a.get("mtime_ns")) == _to_int(b.get("mtime_ns"))
                and _to_int(a.get("size")) == _to_int(b.get("size")))


class FileNotFound(FileNotFoundError):
    """文件系统抽象层的“路径不存在”（同时是内置 FileNotFoundError）。"""


class VirtualFS:
    """确定性内存文件系统，供 ``f(1)`` 演示与自检使用。

    语义与真实文件系统一致的关键点：

    - ``rename`` 保留 ``dev/ino`` 与指纹（改名不改身份）；
    - ``delete`` 后用同名 ``add`` 重建会分配**新 inode**（旧缩略图不得复活）；
    - ``modify`` 保持 inode 但推进 mtime/size（同身份的新版本）。
    """

    DEV = 1

    def __init__(self, files: Mapping[str, Mapping] | None = None) -> None:
        self._files: dict[str, dict[str, Any]] = {}
        self._next_ino = 1000
        if files:
            for path, meta in files.items():
                self.add(path, **(dict(meta) if isinstance(meta, Mapping) else {}))

    def add(self, path: str, *, seed: int | None = None, ino: int | None = None,
            mtime_ns: int = 1_000_000_000, size: int = 48_000_000,
            width: int = 1920, height: int = 1080,
            fail_tiers: list[int] | str | None = None,
            kind: str = "video") -> dict[str, Any]:
        path = _text(path)
        if ino is None:
            self._next_ino += 1
            ino = self._next_ino
        else:
            self._next_ino = max(self._next_ino, int(ino))
        meta = {
            "path": path,
            "dev": self.DEV,
            "ino": int(ino),
            "mtime_ns": _to_int(mtime_ns, 1_000_000_000),
            "size": _to_int(size, 48_000_000),
            "seed": _to_int(seed if seed is not None else ino),
            "width": _to_int(width, 1920),
            "height": _to_int(height, 1080),
            "fail_tiers": fail_tiers,
            "kind": kind,
        }
        self._files[path] = meta
        return dict(meta)

    def stat(self, path: str) -> dict[str, int]:
        meta = self._files.get(_text(path))
        if meta is None:
            raise FileNotFound(f"virtual file not found: {path}")
        return {"dev": meta["dev"], "ino": meta["ino"],
                "mtime_ns": meta["mtime_ns"], "size": meta["size"]}

    def meta(self, path: str) -> dict[str, Any]:
        meta = self._files.get(_text(path))
        if meta is None:
            raise FileNotFound(f"virtual file not found: {path}")
        return dict(meta)

    def exists(self, path: str) -> bool:
        return _text(path) in self._files

    def rename(self, old: str, new: str) -> dict[str, Any]:
        old, new = _text(old), _text(new)
        if old not in self._files:
            raise FileNotFound(f"rename source not found: {old}")
        meta = self._files.pop(old)
        meta["path"] = new
        self._files[new] = meta
        return dict(meta)

    def delete(self, path: str) -> bool:
        return self._files.pop(_text(path), None) is not None

    def modify(self, path: str, *, mtime_ns: int | None = None,
               size: int | None = None) -> dict[str, Any]:
        meta = self.meta(path)
        if mtime_ns is not None:
            meta["mtime_ns"] = _to_int(mtime_ns)
        else:
            meta["mtime_ns"] += 1_000_000
        if size is not None:
            meta["size"] = _to_int(size)
        else:
            meta["size"] += 1_024
        self._files[path] = meta
        return dict(meta)

    def recreate_same_name(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """删除后同名重建：分配新 inode（模拟用户删掉后重新放入同名文件）。"""
        self.delete(path)
        kwargs.pop("ino", None)
        return self.add(path, **kwargs)

    def paths_of_identity(self, id_key: str) -> list[str]:
        dev, ino = parse_identity_key(id_key)
        return sorted(p for p, m in self._files.items()
                      if m["dev"] == dev and m["ino"] == ino)

    def list_paths(self) -> list[str]:
        return sorted(self._files)

    def __len__(self) -> int:
        return len(self._files)


class RealFS:
    """真实文件系统适配器（``pathlib`` / ``os``），接口与 ``VirtualFS`` 对齐。"""

    def __init__(self, root: str | Path | None = None) -> None:
        self.root = Path(root) if root else None

    def _resolve(self, path: str | Path) -> Path:
        p = Path(path)
        if self.root is not None and not p.is_absolute():
            return self.root / p
        return p

    def stat(self, path: str | Path) -> dict[str, int]:
        st = self._resolve(path).stat()
        return {"dev": int(st.st_dev), "ino": int(st.st_ino),
                "mtime_ns": int(st.st_mtime_ns), "size": int(st.st_size)}

    def meta(self, path: str | Path) -> dict[str, Any]:
        p = self._resolve(path)
        st = p.stat()
        return {"path": str(path), "dev": int(st.st_dev), "ino": int(st.st_ino),
                "mtime_ns": int(st.st_mtime_ns), "size": int(st.st_size),
                "seed": (st.st_ino & 0xFFFF), "width": 1920, "height": 1080,
                "fail_tiers": None,
                "kind": "image" if p.suffix.lower() in IMAGE_SUFFIXES else "video"}

    def exists(self, path: str | Path) -> bool:
        return self._resolve(path).exists()

    def rename(self, old: str | Path, new: str | Path) -> None:
        self._resolve(old).rename(self._resolve(new))

    def delete(self, path: str | Path) -> bool:
        p = self._resolve(path)
        try:
            p.unlink()
            return True
        except FileNotFoundError:
            return False

    def list_paths(self, directory: str | Path | None = None) -> list[str]:
        base = self._resolve(directory) if directory is not None else self.root
        if base is None:
            return []
        return sorted(str(p) for p in base.rglob("*") if p.is_file())


# ---------------------------------------------------------------------------
# 解码按尺寸降级：尺寸链、等比适配、PNG 编码、后端解码
# ---------------------------------------------------------------------------

class DecodeError(Exception):
    """单个档位解码失败（损坏文件 / 内存压力 / 后端错误）。"""


class ThumbnailDecodeError(DecodeError):
    """所有尺寸档位与占位兜底都失败（理论上管线会转占位图）。"""


def build_tier_chain(target_size: Any, tiers: Any = SIZE_TIERS) -> list[int]:
    """生成降级链：先尝试目标尺寸，再按给定阶梯中更小的尺寸降序尝试。

    例：``build_tier_chain(256, (256,160,96,48)) == [256,160,96,48]``；
    ``build_tier_chain(128, ...) == [128,96,48]``。
    """
    target = max(1, _to_int(target_size, DEFAULT_TARGET_SIZE))
    chain = [target]
    lower = sorted({_to_int(t) for t in (tiers or ())
                    if _to_int(t) > 0 and _to_int(t) < target}, reverse=True)
    chain.extend(lower)
    # 去重保序
    seen: set[int] = set()
    out: list[int] = []
    for tier in chain:
        if tier not in seen:
            seen.add(tier)
            out.append(tier)
    return out


def fit_dimensions(src_w: Any, src_h: Any, box: Any) -> tuple[int, int]:
    """把源尺寸等比缩放到 ``box`` 长边内（不放大超过 1:1 语义由调用方决定）。"""
    sw = max(1, _to_int(src_w, 16))
    sh = max(1, _to_int(src_h, 9))
    b = max(1, _to_int(box, DEFAULT_TARGET_SIZE))
    scale = min(b / sw, b / sh)
    w = max(1, int(round(sw * scale)))
    h = max(1, int(round(sh * scale)))
    return w, h


def encode_png_rows(width: int, height: int, row_rgb: Callable[[int], bytes]) -> bytes:
    """用纯标准库把 RGB 行回调编码为 PNG（8-bit 真彩）。

    ``row_rgb(y)`` 必须返回长度 ``width*3`` 的 ``bytes``。
    """
    width = max(1, int(width))
    height = max(1, int(height))
    raw = bytearray()
    for y in range(height):
        raw.append(0)  # filter type 0（None）
        row = row_rgb(y)
        if len(row) != width * 3:
            raise ValueError(f"row {y} length {len(row)} != {width * 3}")
        raw.extend(row)

    def chunk(tag: bytes, data: bytes) -> bytes:
        return (struct.pack(">I", len(data)) + tag + data
                + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF))

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (b"\x89PNG\r\n\x1a\n"
            + chunk(b"IHDR", ihdr)
            + chunk(b"IDAT", zlib.compress(bytes(raw), 6))
            + chunk(b"IEND", b""))


def _seed_int(seed: Any) -> int:
    if isinstance(seed, int) and not isinstance(seed, bool):
        return seed & 0xFFFF
    digest = hashlib.sha256(_text(seed).encode("utf-8")).digest()
    return int.from_bytes(digest[:2], "big")


def synthetic_png(seed: Any, tier: int, *, src_w: int = 1920, src_h: int = 1080,
                  placeholder: bool = False) -> tuple[bytes, int, int]:
    """生成确定性的“视频帧”占位 PNG。

    像素由 ``(seed, tier)`` 决定：同一文件标识同一档位三次生成字节完全
    一致；不同文件 / 不同档位图像不同。绘制上下胶片条、渐变帧面与中央
    播放三角，便于在视觉/断言上区分。
    """
    w, h = fit_dimensions(src_w, src_h, tier)
    s = _seed_int(seed)
    bar = max(2, h // 12)
    mark = 0xFFFF if placeholder else 0

    def row_rgb(y: int) -> bytes:
        row = bytearray(w * 3)
        in_bar = y < bar or y >= h - bar
        for x in range(w):
            i = x * 3
            if in_bar:
                # 胶片齿孔：每隔一段留亮孔
                hole = ((x + (y if y < bar else h - y)) % max(6, w // 12)) < max(2, w // 40)
                v = 235 if hole else 24
                row[i] = row[i + 1] = row[i + 2] = v
                continue
            yy = y - bar
            hh = max(1, h - 2 * bar)
            r = (s * 17 + x * 6 + yy * 3 + mark) & 255
            g = (s * 31 + x * 2 + yy * 5) & 255
            b = (s * 53 + x * 9 + yy * 11) & 255
            row[i], row[i + 1], row[i + 2] = r, g, b
        # 中央播放三角
        cx, cy = w // 2, h // 2
        rad = max(3, h // 6)
        if abs(y - cy) <= rad:
            half = int(rad * (1 - abs(y - cy) / max(1, rad)))
            x0 = _clamp(cx - half + 1, 0, w)
            x1 = _clamp(cx + half - 1, 0, w)
            if x1 > x0:
                for x in range(x0, x1):
                    i = x * 3
                    row[i] = row[i + 1] = row[i + 2] = 245
        return bytes(row)

    return encode_png_rows(w, h, row_rgb), w, h


def synthetic_decode(path: str, tier: int, *, source_meta: Mapping | None = None,
                     fault: Callable[[str, int], None] | None = None) -> dict[str, Any]:
    """合成解码器：按档位渲染确定性帧；``fault`` 可注入档位失败。"""
    if fault is not None:
        fault(_text(path), int(tier))
    meta = dict(source_meta or {})
    seed = meta.get("seed") if meta.get("seed") is not None else _seed_int(path)
    data, w, h = synthetic_png(
        seed, tier,
        src_w=_to_int(meta.get("width"), 1920),
        src_h=_to_int(meta.get("height"), 1080),
    )
    return {
        "data": data, "width": w, "height": h, "backend": "synthetic",
        "source_width": _to_int(meta.get("width"), 1920),
        "source_height": _to_int(meta.get("height"), 1080),
    }


def _pil_decode(path: str, tier: int) -> dict[str, Any]:
    """真实图像后端：PIL 打开后等比缩略到档位并编码 PNG（惰性导入）。"""
    import io
    from PIL import Image

    with Image.open(path) as im:
        src_w, src_h = im.size
        if im.mode not in ("RGB", "L"):
            im = im.convert("RGB")
        im.thumbnail((int(tier), int(tier)), Image.LANCZOS)
        buf = io.BytesIO()
        im.save(buf, format="PNG")
        return {
            "data": buf.getvalue(), "width": im.width, "height": im.height,
            "backend": "pil", "source_width": src_w, "source_height": src_h,
        }


def _cv2_decode(path: str, tier: int) -> dict[str, Any]:
    """真实视频后端：cv2 取约 10% 处的帧并按档位降采样（惰性导入）。"""
    import cv2

    cap = cv2.VideoCapture(str(path))
    try:
        if not cap.isOpened():
            raise DecodeError(f"cv2 cannot open video: {path}")
        frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0
        if frame_count > 0:
            cap.set(cv2.CAP_PROP_POS_FRAMES, max(0, int(frame_count * 0.1)))
        ok, frame = cap.read()
        if not ok or frame is None:
            raise DecodeError(f"cv2 read frame failed: {path}")
        src_h, src_w = frame.shape[:2]
        w, h = fit_dimensions(src_w, src_h, tier)
        if (w, h) != (src_w, src_h):
            interpolation = cv2.INTER_AREA if (w < src_w and h < src_h) else cv2.INTER_LINEAR
            frame = cv2.resize(frame, (w, h), interpolation=interpolation)
        ok, encoded = cv2.imencode(".png", frame)
        if not ok:
            raise DecodeError(f"cv2 png encode failed: {path}")
        return {
            "data": encoded.tobytes(), "width": w, "height": h,
            "backend": "cv2", "source_width": src_w, "source_height": src_h,
        }
    finally:
        cap.release()


def _decode_at_tier(path: str, tier: int, *, backend: str,
                    fs: Any, fault: Callable[[str, int], None] | None,
                    source_meta: Mapping | None) -> dict[str, Any]:
    suffix = Path(_text(path)).suffix.lower()
    meta = dict(source_meta or {})

    # 演示文件系统或显式 synthetic 后端 → 确定性合成解码。
    if backend == "synthetic" or isinstance(fs, VirtualFS):
        return synthetic_decode(path, tier, source_meta=meta, fault=fault)

    if backend in ("auto", "pil") and suffix in IMAGE_SUFFIXES:
        try:
            return _pil_decode(path, tier)
        except Exception as exc:  # noqa: BLE001
            if backend == "pil":
                raise DecodeError(f"PIL decode failed at tier {tier}: {exc}") from exc

    if backend in ("auto", "cv2") and suffix in VIDEO_SUFFIXES:
        try:
            return _cv2_decode(path, tier)
        except Exception as exc:  # noqa: BLE001
            if backend == "cv2":
                raise DecodeError(f"cv2 decode failed at tier {tier}: {exc}") from exc

    if backend == "auto":
        # 未知格式 / 本机缺少成像后端：退到确定性合成帧，保证列表有图。
        return synthetic_decode(path, tier, source_meta=meta, fault=fault)

    raise DecodeError(f"no decoder for backend={backend} path={path}")


def decode_thumbnail(path: str, *, target_size: Any = DEFAULT_TARGET_SIZE,
                     tiers: Any = SIZE_TIERS, fs: Any = None, backend: str = "auto",
                     fault: Callable[[str, int], None] | None = None,
                     source_meta: Mapping | None = None,
                     placeholder_on_failure: bool = True) -> dict[str, Any]:
    """按尺寸降级链解码缩略图。

    返回 ``data``（PNG 字节）、实际使用档位 ``tier_used``、尺寸、后端与
    每档尝试记录 ``attempts``。所有档位失败且允许占位时，返回一张
    ``synthetic-placeholder`` 占位图并带 ``all_tiers_failed=True``；
    否则抛 :class:`ThumbnailDecodeError`。
    """
    target = max(1, _to_int(target_size, DEFAULT_TARGET_SIZE))
    chain = build_tier_chain(target, tiers)
    attempts: list[dict[str, Any]] = []
    last_error: Exception | None = None

    for tier in chain:
        try:
            res = _decode_at_tier(
                path, tier, backend=backend, fs=fs, fault=fault, source_meta=source_meta)
            attempts.append({
                "tier": tier, "ok": True,
                "width": res["width"], "height": res["height"], "backend": res["backend"],
            })
            res.update({
                "target_size": target,
                "tier_requested": target,
                "tier_used": tier,
                "degraded": tier < target,
                "attempts": attempts,
                "fallback_chain": attempts,
            })
            return res
        except Exception as exc:  # noqa: BLE001 - 记录后继续降档
            last_error = exc
            attempts.append({"tier": tier, "ok": False,
                             "error": f"{type(exc).__name__}: {exc}"})

    if placeholder_on_failure:
        meta = dict(source_meta or {})
        data, w, h = synthetic_png(
            meta.get("seed", _seed_int(path)), target,
            src_w=_to_int(meta.get("width"), 1920),
            src_h=_to_int(meta.get("height"), 1080), placeholder=True)
        attempts.append({"tier": target, "ok": True, "width": w, "height": h,
                         "backend": "synthetic-placeholder", "placeholder": True})
        return {
            "data": data, "width": w, "height": h,
            "backend": "synthetic-placeholder",
            "target_size": target, "tier_requested": target, "tier_used": target,
            "degraded": True, "all_tiers_failed": True,
            "decode_error": f"{type(last_error).__name__}: {last_error}" if last_error else "unknown",
            "attempts": attempts, "fallback_chain": attempts,
            "source_width": _to_int(meta.get("width"), 1920),
            "source_height": _to_int(meta.get("height"), 1080),
        }

    raise ThumbnailDecodeError(
        f"all size tiers failed for {path}: {last_error}") from last_error


def meta_fault(fs: Any, path: str) -> Callable[[str, int], None] | None:
    """从文件系统元数据构造档位故障注入（演示“某档位解码失败→降级”）。"""
    try:
        meta = fs.meta(path)
    except Exception:  # noqa: BLE001
        return None
    fail_tiers = meta.get("fail_tiers")
    if fail_tiers == "all" or meta.get("fail_all"):
        def _fault_all(_path: str, tier: int) -> None:
            raise DecodeError(f"injected decode failure at tier {tier}")
        return _fault_all
    if isinstance(fail_tiers, (list, tuple, set)) and fail_tiers:
        bad = {_to_int(t) for t in fail_tiers}

        def _fault_some(_path: str, tier: int) -> None:
            if _to_int(tier) in bad:
                raise DecodeError(f"injected decode failure at tier {tier}")
        return _fault_some
    return None


# ---------------------------------------------------------------------------
# 存储与索引：身份寻址的对象布局 + JSON 索引 + LRU
# ---------------------------------------------------------------------------

class MemoryObjectStore:
    """内存对象存储（演示与单测用），接口与磁盘存储一致。"""

    kind = "memory"

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put(self, location: str, data: bytes) -> int:
        self.objects[location] = bytes(data)
        return len(data)

    def get(self, location: str) -> bytes | None:
        return self.objects.get(location)

    def delete(self, location: str) -> bool:
        return self.objects.pop(location, None) is not None

    def exists(self, location: str) -> bool:
        return location in self.objects

    def locations(self) -> list[str]:
        return sorted(self.objects)


class DiskObjectStore:
    """磁盘对象存储：``root/objects/<dev>/<ino>/<req>__got<tier>.png``。

    文件名只含文件标识与档位，不含任何用户路径名；写入先落 ``tmp`` 再
    ``os.replace`` 原子提交，读者永远看不到半张图。
    """

    kind = "disk"

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.objects_dir = self.root / "objects"
        self.tmp_dir = self.root / CACHE_TMP_DIR
        self.objects_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)

    def _path(self, location: str) -> Path:
        return self.root / location

    def put(self, location: str, data: bytes) -> int:
        target = self._path(location)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.tmp_dir / f"{target.name}.{os.getpid()}.{threading.get_ident()}.{hashlib.sha1(location.encode()).hexdigest()[:8]}.tmp"
        try:
            tmp.write_bytes(bytes(data))
            os.replace(tmp, target)  # 同文件系统原子改名
        finally:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass
        return len(data)

    def get(self, location: str) -> bytes | None:
        path = self._path(location)
        return path.read_bytes() if path.is_file() else None

    def delete(self, location: str) -> bool:
        path = self._path(location)
        try:
            path.unlink()
        except FileNotFoundError:
            return False
        for parent in (path.parent, path.parent.parent):
            try:
                parent.rmdir()  # 仅在目录为空时成功
            except OSError:
                pass
        return True

    def exists(self, location: str) -> bool:
        return self._path(location).is_file()

    def locations(self) -> list[str]:
        return sorted(str(p.relative_to(self.root))
                      for p in self.objects_dir.rglob("*") if p.is_file())


def object_location(id_key: str, requested_tier: int, actual_tier: int) -> str:
    """身份寻址的对象相对路径：``objects/<dev>/<ino>/req<R>__got<A>.png``。"""
    dev_hex, ino_hex = parse_identity_key(id_key)
    return (f"objects/{dev_hex:016x}/{ino_hex:016x}/"
            f"req{_to_int(requested_tier)}__got{_to_int(actual_tier)}.png")


class CacheIndex:
    """缓存索引：cache_key → 记录；另有 path → identity 的别名表。"""

    def __init__(self, records: Mapping[str, dict] | None = None,
                 path_aliases: Mapping[str, str] | None = None) -> None:
        self.records: dict[str, dict[str, Any]] = dict(records or {})
        self.path_aliases: dict[str, str] = dict(path_aliases or {})

    def get(self, key: str) -> dict[str, Any] | None:
        return self.records.get(key)

    def put(self, record: Mapping) -> None:
        rec = dict(record)
        self.records[rec["key"]] = rec
        for path in rec.get("paths", []) or []:
            self.path_aliases[_text(path)] = rec["identity_key"]

    def remove(self, key: str) -> dict[str, Any] | None:
        return self.records.pop(key, None)

    def __len__(self) -> int:
        return len(self.records)

    def all(self) -> list[dict[str, Any]]:
        return list(self.records.values())

    def by_identity(self, id_key: str) -> list[dict[str, Any]]:
        return [r for r in self.records.values() if r.get("identity_key") == id_key]

    def remember_path(self, path: str, id_key: str) -> None:
        if path:
            self.path_aliases[_text(path)] = id_key

    def drop_path(self, path: str) -> None:
        self.path_aliases.pop(_text(path), None)

    def to_dict(self) -> dict[str, Any]:
        return {"version": 1, "records": self.records, "path_aliases": self.path_aliases}

    @classmethod
    def from_dict(cls, raw: Mapping) -> "CacheIndex":
        return cls(records=raw.get("records", {}), path_aliases=raw.get("path_aliases", {}))

    def save(self, index_path: str | Path) -> None:
        path = Path(index_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True),
                       encoding="utf-8")
        os.replace(tmp, path)

    @classmethod
    def load(cls, index_path: str | Path) -> "CacheIndex":
        path = Path(index_path)
        if not path.is_file():
            return cls()
        return cls.from_dict(json.loads(path.read_text(encoding="utf-8")))


class WriteToken:
    """任务入队时捕获的写入凭证：文件标识 + 指纹 + 请求档位。

    任务可能在解码期间经历重命名 / 改写；提交时用凭证做守卫校验，
    保证“解码的是哪个版本”和“写入哪个标识槽”始终一致。
    """

    __slots__ = ("path", "tier", "identity", "identity_key", "fingerprint",
                 "meta", "captured_at")

    def __init__(self, path: str, tier: int, st: Mapping, meta: Mapping | None,
                 captured_at: float) -> None:
        self.path = _text(path)
        self.tier = int(tier)
        self.identity = stat_identity(st)
        self.identity_key = identity_key(self.identity["dev"], self.identity["ino"])
        self.fingerprint = fingerprint_of(st)
        self.meta = dict(meta or {})
        self.captured_at = captured_at

    def public(self) -> dict[str, Any]:
        return {
            "path": self.path, "tier": self.tier,
            "identity": dict(self.identity), "identity_key": self.identity_key,
            "fingerprint": dict(self.fingerprint),
            "meta": {k: self.meta.get(k) for k in
                     ("seed", "width", "height", "fail_tiers", "kind") if k in self.meta},
            "captured_at": self.captured_at,
        }


class ThumbnailCache:
    """缩略图缓存门面：身份寻址、去重友好的查询、失效与 LRU 容量治理。

    典型同步用法::

        cache = ThumbnailCache(cache_dir)          # 磁盘持久化
        result = cache.get_or_generate("a.mp4")    # 命中或生成
        cache.on_path_deleted("a.mp4")             # 删除事件失效
        cache.enforce_capacity()                   # LRU 清理

    演示/测试可传 ``fs=VirtualFS()`` 与 ``store=MemoryObjectStore()``
    得到完全确定性的内存缓存。
    """

    def __init__(self, root: str | Path | None = None, *,
                 fs: Any = None, store: Any = None, index: CacheIndex | None = None,
                 target_size: int = DEFAULT_TARGET_SIZE, tiers: Any = SIZE_TIERS,
                 max_bytes: int = DEFAULT_MAX_BYTES, max_entries: int = DEFAULT_MAX_ENTRIES,
                 now_fn: Callable[[], float] | None = None,
                 decoder: Callable[..., dict] = decode_thumbnail) -> None:
        self.root = Path(root) if root else None
        self.fs = fs if fs is not None else RealFS(self.root)
        if store is not None:
            self.store = store
        elif self.root is not None:
            self.store = DiskObjectStore(self.root)
        else:
            self.store = MemoryObjectStore()
        self.index_path = self.root / CACHE_INDEX_NAME if self.root is not None else None
        self.index = index if index is not None else (
            CacheIndex.load(self.index_path) if self.index_path is not None else CacheIndex())
        self.target_size = max(1, _to_int(target_size, DEFAULT_TARGET_SIZE))
        self.tiers = tuple(tiers)
        self.max_bytes = max(1, _to_int(max_bytes, DEFAULT_MAX_BYTES))
        self.max_entries = max(1, _to_int(max_entries, DEFAULT_MAX_ENTRIES))
        self.now_fn = now_fn or time.time
        self.decoder = decoder
        self.counters: collections.Counter = collections.Counter()
        self.coalescer = RequestCoalescer()
        self._lock = threading.RLock()

    # -- 基础工具 ---------------------------------------------------------

    def now(self, explicit: float | None = None) -> float:
        return float(self.now_fn() if explicit is None else explicit)

    def key_for(self, path: str, tier: int | None = None) -> str:
        st = self.fs.stat(path)
        return cache_key(identity_key(st["dev"], st["ino"]),
                         tier or self.target_size)

    def _persist(self) -> None:
        if self.index_path is not None:
            self.index.save(self.index_path)

    def _bump(self, name: str, amount: int = 1) -> None:
        self.counters[name] += amount

    # -- 凭证与查询 -------------------------------------------------------

    def capture_token(self, path: str, tier: int | None = None,
                      now: float | None = None) -> WriteToken:
        tier = int(tier or self.target_size)
        st = self.fs.stat(path)
        meta: dict[str, Any] = {}
        getter = getattr(self.fs, "meta", None)
        if callable(getter):
            try:
                meta = getter(path)
            except Exception:  # noqa: BLE001 - 元数据可选
                meta = {}
        token = WriteToken(path, tier, st, meta, self.now(now))
        self.index.remember_path(path, token.identity_key)
        return token

    def lookup(self, path: str, tier: int | None = None,
               now: float | None = None) -> tuple[dict[str, Any], bytes] | None:
        """按路径查询；命中返回 ``(record, png_bytes)``，否则 ``None``。

        命中前做身份 + 指纹校验，发现路径已指向别的文件版本时懒失效。
        """
        tier = int(tier or self.target_size)
        try:
            st = self.fs.stat(path)
        except FileNotFoundError:
            self._bump("path_missing")
            return None
        id_key = identity_key(st["dev"], st["ino"])
        key = cache_key(id_key, tier)
        rec = self.index.get(key)
        if rec is None:
            # 键按新标识未命中：若路径别名仍指向另一个旧标识，说明发生了
            # “删除后同名重建 / 路径被替换”且删除事件丢失——按旧标识懒失效。
            old_id = self.index.path_aliases.get(path)
            if old_id and old_id != id_key:
                for old_rec in self.index.by_identity(old_id):
                    self._invalidate_key(old_rec["key"],
                                         reason="path-identity-changed")
                self._bump("stale_evicted")
            self._bump("cache_misses")
            return None
        if rec.get("identity_key") != id_key or not same_fingerprint(rec.get("fingerprint"), st):
            self._invalidate_key(key, reason="identity-or-fingerprint-mismatch")
            self._bump("stale_evicted")
            self._bump("cache_misses")
            return None
        data = self.store.get(rec.get("location", ""))
        if data is None:
            self._invalidate_key(key, reason="object-missing")
            self._bump("cache_misses")
            return None
        self._touch(rec, now)
        self._bump("cache_hits")
        return rec, data

    def _touch(self, rec: dict[str, Any], now: float | None = None) -> None:
        rec["last_access"] = self.now(now)
        rec["access_count"] = _to_int(rec.get("access_count"), 0) + 1

    # -- 生成与身份写入 ---------------------------------------------------

    def get_or_generate(self, path: str, tier: int | None = None, *,
                        fault: Callable[[str, int], None] | None = None,
                        now: float | None = None) -> dict[str, Any]:
        """主入口：查缓存 → 未命中则按身份生成并原子写入 → LRU 收口。

        始终返回结构化结果字典：命中带 ``cached=True``；新提交带
        ``committed=True``；提交守卫拒绝时 ``committed=False``。
        """
        tier = int(tier or self.target_size)
        found = self.lookup(path, tier, now=now)
        if found is not None:
            rec, data = found
            return {"ok": True, "committed": True, "cached": True,
                    "record": rec, "data": data}
        token = self.capture_token(path, tier, now=now)
        return self.generate_from_token(token, fault=fault, now=now)

    def generate_from_token(self, token: WriteToken, *,
                            fault: Callable[[str, int], None] | None = None,
                            now: float | None = None) -> dict[str, Any]:
        """用已捕获的 :class:`WriteToken` 执行解码 + 守卫提交。"""
        with self._lock:
            tier_req = token.tier
            id_key = token.identity_key
            meta = dict(token.meta or {})
            if fault is None:
                fault = meta_fault(self.fs, token.path) if isinstance(self.fs, VirtualFS) else None

            self._bump("decodes")
            dec = self.decoder(
                token.path, target_size=tier_req, tiers=self.tiers,
                fs=self.fs, fault=fault, source_meta=meta)
            data: bytes = dec["data"]
            actual_tier = int(dec["tier_used"])
            if bool(dec.get("degraded")):
                self._bump("tier_degradations")
            if dec.get("all_tiers_failed") or dec.get("backend") == "synthetic-placeholder":
                self._bump("decode_placeholders")

            guard = self._commit_guard(token)
            if not guard["allowed"]:
                self._bump("stale_writes_rejected")
                return {
                    "ok": True, "committed": False, "cached": False,
                    "reason": guard["reason"], "guard": guard,
                    "token": token.public(),
                    "decode": {"tier_used": actual_tier, "width": dec["width"],
                               "height": dec["height"], "backend": dec["backend"],
                               "attempts": dec.get("attempts", [])},
                    "data": data,
                }

            location = object_location(id_key, tier_req, actual_tier)
            nbytes = self.store.put(location, data)
            self._bump("writes")
            self._bump("identity_writes")
            if self.store.kind == "disk":
                self._bump("atomic_writes")

            ts = self.now(now)
            paths = self._current_aliases(token)
            status = ("placeholder"
                      if dec.get("all_tiers_failed") or dec.get("backend") == "synthetic-placeholder"
                      else "ready")
            rec = {
                "key": cache_key(id_key, tier_req),
                "identity": dict(token.identity),
                "identity_key": id_key,
                "path": paths[-1] if paths else token.path,
                "paths": paths,
                "fingerprint": dict(token.fingerprint),
                "tier": tier_req,
                "decoded_tier": actual_tier,
                "width": int(dec["width"]),
                "height": int(dec["height"]),
                "bytes": int(nbytes),
                "sha256": hashlib.sha256(data).hexdigest(),
                "location": location,
                "backend": dec["backend"],
                "status": status,
                "degraded": bool(dec.get("degraded")),
                "attempts": dec.get("attempts", []),
                "created_at": ts,
                "last_access": ts,
                "access_count": 1,
            }
            self.index.put(rec)
            self._persist()
            evicted = self.enforce_capacity(now=ts)
            return {"ok": True, "committed": True, "cached": False,
                    "record": rec, "data": data, "guard": guard,
                    "evicted": evicted}

    def _commit_guard(self, token: WriteToken) -> dict[str, Any]:
        """提交前复核凭证对应的路径当前状态。

        - 路径仍在且标识/指纹一致 → 正常提交；
        - 路径已被重命名（原路径不存在）→ 身份槽仍有效，按身份路由；
        - 路径被另一个标识的文件占用 → 仍写入本身份槽（身份寻址），
          但记录别名只保留当前真实别名；
        - 同一标识的文件在解码期间被改写（指纹变化）→ 旧结果拒绝提交。
        """
        try:
            cur = self.fs.stat(token.path)
        except FileNotFoundError:
            return {"allowed": True, "mode": "path-renamed-away", "current": None}
        cur_id = identity_key(cur["dev"], cur["ino"])
        if cur_id != token.identity_key:
            return {"allowed": True, "mode": "path-replaced-by-other-identity",
                    "current_identity": cur_id}
        if not same_fingerprint(cur, token.fingerprint):
            return {"allowed": False, "reason": "stale-fingerprint",
                    "token_fingerprint": dict(token.fingerprint),
                    "current_fingerprint": fingerprint_of(cur)}
        return {"allowed": True, "mode": "current",
                "current_fingerprint": fingerprint_of(cur)}

    def _current_aliases(self, token: WriteToken) -> list[str]:
        aliases: list[str] = []
        if token.path:
            aliases.append(token.path)
        paths_of = getattr(self.fs, "paths_of_identity", None)
        if callable(paths_of):
            try:
                for path in paths_of(token.identity_key):
                    if path not in aliases:
                        aliases.append(_text(path))
            except Exception:  # noqa: BLE001
                pass
        for rec in self.index.by_identity(token.identity_key):
            for path in rec.get("paths", []) or []:
                if path not in aliases:
                    aliases.append(_text(path))
        return aliases

    # -- 删除失效 ---------------------------------------------------------

    def _invalidate_key(self, key: str, *, reason: str) -> dict[str, Any] | None:
        rec = self.index.remove(key)
        if rec is None:
            return None
        self.store.delete(rec.get("location", ""))
        for path in rec.get("paths", []) or []:
            if self.index.path_aliases.get(_text(path)) == rec.get("identity_key"):
                self.index.drop_path(path)
        self._bump("invalidated_records")
        self._bump("invalidated_objects")
        return rec

    def on_path_deleted(self, path: str) -> dict[str, Any]:
        """文件删除事件入口：清掉该路径/标识下所有档位记录与对象。"""
        path = _text(path)
        id_key = self.index.path_aliases.get(path)
        candidate_keys = {r["key"] for r in self.index.all() if path in (r.get("paths") or [])}
        if id_key:
            candidate_keys |= {r["key"] for r in self.index.by_identity(id_key)}
        removed: list[str] = []
        for key in sorted(candidate_keys):
            rec = self._invalidate_key(key, reason="file-deleted")
            if rec is not None:
                removed.append(key)
        self.index.drop_path(path)
        self._persist()
        return {"path": path, "identity_key": id_key,
                "removed_records": len(removed), "removed_keys": removed}

    def invalidate_identity(self, id_key: str) -> int:
        keys = [r["key"] for r in self.index.by_identity(id_key)]
        for key in keys:
            self._invalidate_key(key, reason="identity-invalidated")
        self._persist()
        return len(keys)

    # -- LRU 容量治理 -----------------------------------------------------

    def lru_order(self) -> list[dict[str, Any]]:
        """按最久未访问升序返回记录（``last_access`` 相同时按创建时间/键）。"""
        return sorted(self.index.all(),
                      key=lambda r: (_to_float(r.get("last_access"), 0.0),
                                     _to_float(r.get("created_at"), 0.0),
                                     r.get("key", "")))

    def enforce_capacity(self, *, max_bytes: int | None = None,
                         max_entries: int | None = None,
                         now: float | None = None) -> list[dict[str, Any]]:
        """按双容量执行 LRU 淘汰，返回被淘汰记录的精简信息列表。"""
        cap_bytes = self.max_bytes if max_bytes is None else max(1, _to_int(max_bytes))
        cap_entries = self.max_entries if max_entries is None else max(1, _to_int(max_entries))
        evicted: list[dict[str, Any]] = []
        for rec in self.lru_order():
            total_bytes = sum(_to_int(r.get("bytes")) for r in self.index.all())
            if len(self.index) <= cap_entries and total_bytes <= cap_bytes:
                break
            key = rec["key"]
            removed = self._invalidate_key(key, reason="lru-capacity")
            if removed is None:
                continue
            self._bump("lru_evicted")
            self._bump("lru_bytes_freed", _to_int(removed.get("bytes")))
            evicted.append({
                "key": key, "path": removed.get("path"),
                "paths": list(removed.get("paths", []) or []),
                "identity_key": removed.get("identity_key"),
                "tier": removed.get("tier"), "bytes": _to_int(removed.get("bytes")),
                "last_access": removed.get("last_access"),
            })
        self._persist()
        return evicted

    def cleanup(self) -> list[dict[str, Any]]:
        """显式清理（启动时 / 定时任务调用）。"""
        return self.enforce_capacity()

    def stats(self) -> dict[str, Any]:
        records = self.index.all()
        return {
            "entries": len(records),
            "total_bytes": sum(_to_int(r.get("bytes")) for r in records),
            "max_bytes": self.max_bytes,
            "max_entries": self.max_entries,
            "by_status": dict(collections.Counter(r.get("status", "ready") for r in records)),
            "counters": dict(self.counters),
        }

    # -- 去重合并的线程化入口（真实线程池场景使用） ------------------------

    def fetch_coalesced(self, path: str, tier: int | None = None, *,
                        fault: Callable[[str, int], None] | None = None,
                        now: float | None = None) -> dict[str, Any]:
        """并发请求同一键时合并：只有 leader 真正生成，follower 等同一结果。"""
        tier = int(tier or self.target_size)
        key = self.key_for(path, tier)
        ticket = self.coalescer.begin(key)
        if ticket.leader:
            try:
                result = self.get_or_generate(path, tier, fault=fault, now=now)
                self.coalescer.complete(key, result)
                return result
            except Exception as exc:  # noqa: BLE001
                self.coalescer.fail(key, exc)
                raise
        box = ticket.box
        box.wait()
        if box.error is not None:
            raise box.error
        return box.value


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------------------
# 请求去重合并：in-flight 键 → 单个 ResultBox，多调用者共享
# ---------------------------------------------------------------------------

class ResultBox:
    """一次在途任务的结果信箱（线程安全的一次性 future）。"""

    __slots__ = ("event", "value", "error", "done")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.value: Any = None
        self.error: BaseException | None = None
        self.done = False

    def set(self, value: Any) -> None:
        self.value = value
        self.done = True
        self.event.set()

    def fail(self, error: BaseException) -> None:
        self.error = error
        self.done = True
        self.event.set()

    def wait(self, timeout: float | None = None) -> Any:
        self.event.wait(timeout)
        if self.error is not None:
            raise self.error
        return self.value


class CoalesceTicket:
    """一次 ``begin`` 的凭证：``leader=True`` 负责执行生产，否则等待信箱。"""

    __slots__ = ("key", "leader", "box")

    def __init__(self, key: str, leader: bool, box: ResultBox) -> None:
        self.key = key
        self.leader = leader
        self.box = box


class RequestCoalescer:
    """按缓存键合并并发请求。

    键相同且已有在途任务时，后来者成为 follower 并共享同一个
    :class:`ResultBox`；任务完成后信箱从在途表移除，之后的请求走缓存或
    新任务。计数器记录 requests/leaders/followers/coalesced。
    """

    def __init__(self) -> None:
        self._boxes: dict[str, ResultBox] = {}
        self._lock = threading.RLock()
        self.counters: collections.Counter = collections.Counter(
            requests=0, leaders=0, followers=0, coalesced=0, completed=0, failed=0)

    def begin(self, key: str) -> CoalesceTicket:
        with self._lock:
            self.counters["requests"] += 1
            box = self._boxes.get(key)
            if box is None or box.done:
                box = ResultBox()
                self._boxes[key] = box
                self.counters["leaders"] += 1
                return CoalesceTicket(key, True, box)
            self.counters["followers"] += 1
            self.counters["coalesced"] += 1
            return CoalesceTicket(key, False, box)

    def complete(self, key: str, value: Any) -> ResultBox | None:
        with self._lock:
            box = self._boxes.pop(key, None)
        if box is not None:
            box.set(value)
            self.counters["completed"] += 1
        return box

    def fail(self, key: str, error: BaseException) -> ResultBox | None:
        with self._lock:
            box = self._boxes.pop(key, None)
        if box is not None:
            box.fail(error)
            self.counters["failed"] += 1
        return box

    def wait(self, ticket: CoalesceTicket, timeout: float | None = None) -> Any:
        return ticket.box.wait(timeout)

    def inflight_keys(self) -> list[str]:
        with self._lock:
            return [key for key, box in self._boxes.items() if not box.done]

    def snapshot(self) -> dict[str, Any]:
        return {"counters": dict(self.counters), "inflight": self.inflight_keys()}


# ---------------------------------------------------------------------------
# 任务按优先级限流：确定性优先级调度器 + 线程化执行器
# ---------------------------------------------------------------------------

class Task:
    """一个缩略图生成任务。``priority`` 越小优先级越高（0=visible）。"""

    def __init__(self, task_id: str, path: str, priority: int = PRIORITY_BACKGROUND,
                 seq: int = 0, work: int = 1, tier: int = DEFAULT_TARGET_SIZE,
                 token: WriteToken | None = None, payload: Any = None) -> None:
        self.id = _text(task_id)
        self.path = _text(path)
        self.priority = _clamp(_to_int(priority, PRIORITY_BACKGROUND), 0, 3)
        self.seq = _to_int(seq)
        self.work = max(1, _to_int(work, 1))
        self.tier = _to_int(tier, DEFAULT_TARGET_SIZE)
        self.token = token
        self.payload = payload
        self.state = "queued"          # queued/running/done/rejected/preempted
        self.remaining = self.work
        self.enqueued_at = 0
        self.started_at: int | None = None
        self.finished_at: int | None = None
        self.result: Any = None
        self.reject_reason: str | None = None

    def public(self) -> dict[str, Any]:
        return {"id": self.id, "path": self.path, "priority": self.priority,
                "priority_name": PRIORITY_NAMES.get(self.priority, f"p{self.priority}"),
                "seq": self.seq, "state": self.state,
                "started_at": self.started_at, "finished_at": self.finished_at,
                "reject_reason": self.reject_reason}


class PriorityThrottler:
    """确定性优先级限流调度器（虚拟 tick，无线程/随机，便于演示与测试）。

    限流手段：

    - ``max_concurrent``：同时处于 running 的解码任务上限（并发限流）；
    - ``starts_per_tick``：每个 tick 最多启动任务数（启动速率限流）；
    - ``max_outstanding``：running+queued 准入边界，满员时拒绝新任务，
      高优先级任务可抢占（preempt）最低优先级的**排队中**任务（背压）；
    - 堆键 ``(priority, seq)``：同优先级按提交序号 FIFO；
    - 老化：等待超过 ``aging_after`` tick 的任务有效优先级每档提升 1，
      防止持续的高优先级流量把后台任务饿死。
    """

    def __init__(self, max_concurrent: int = DEFAULT_MAX_CONCURRENT,
                 max_outstanding: int = 64, starts_per_tick: int = 8,
                 aging_after: int = 8) -> None:
        self.max_concurrent = max(1, _to_int(max_concurrent, DEFAULT_MAX_CONCURRENT))
        self.max_outstanding = max(1, _to_int(max_outstanding, 64))
        self.starts_per_tick = max(1, _to_int(starts_per_tick, 8))
        self.aging_after = max(1, _to_int(aging_after, 8))
        self._heap: list[tuple[int, int, str]] = []
        self._queued: dict[str, Task] = {}
        self.running: dict[str, Task] = {}
        self.now = 0
        self.start_order: list[str] = []
        self.finish_order: list[str] = []
        self.rejected: list[dict[str, Any]] = []
        self.preempted: list[dict[str, Any]] = []
        self.start_counts_per_tick: list[int] = []
        self.concurrency_samples: list[int] = []
        self.max_concurrent_seen = 0
        self.counters: collections.Counter = collections.Counter(
            submitted=0, admitted=0, rejected=0, preempted=0, started=0, completed=0)

    # -- 准入 -------------------------------------------------------------

    def submit(self, task: Task, at: int = 0) -> str:
        """提交任务，返回 ``admitted`` / ``rejected``。"""
        task.enqueued_at = _to_int(at)
        self.counters["submitted"] += 1
        outstanding = len(self._queued) + len(self.running)
        if outstanding >= self.max_outstanding:
            victim = self._lowest_priority_queued()
            if victim is not None and task.priority < victim.priority:
                self._remove_queued(victim)
                victim.state = "preempted"
                victim.reject_reason = "preempted-by-higher-priority"
                self.preempted.append({
                    "id": victim.id, "path": victim.path,
                    "priority": victim.priority,
                    "priority_name": PRIORITY_NAMES.get(victim.priority),
                    "replaced_by": task.id, "replaced_by_priority": task.priority,
                })
                self.counters["preempted"] += 1
            else:
                task.state = "rejected"
                task.reject_reason = "backpressure-full"
                self.rejected.append({
                    "id": task.id, "path": task.path, "priority": task.priority,
                    "priority_name": PRIORITY_NAMES.get(task.priority),
                    "reason": "backpressure-full",
                })
                self.counters["rejected"] += 1
                return "rejected"
        task.state = "queued"
        self._queued[task.id] = task
        heapq.heappush(self._heap, (task.priority, task.seq, task.id))
        self.counters["admitted"] += 1
        return "admitted"

    def _lowest_priority_queued(self) -> Task | None:
        if not self._queued:
            return None
        # priority 数值越大优先级越低；同优先级取最早提交（seq 最小）。
        return min(self._queued.values(), key=lambda t: (-t.priority, t.seq, t.id))

    def _remove_queued(self, task: Task) -> None:
        self._queued.pop(task.id, None)
        # 堆里的旧条目在 _pop_next 时按“是否仍在 _queued”惰性跳过。

    def aged_priority(self, task: Task, now: int | None = None) -> int:
        """老化后的有效优先级（仅用于排序参考/饥饿统计）。"""
        clock = self.now if now is None else _to_int(now)
        waited = max(0, clock - task.enqueued_at)
        if waited >= self.aging_after:
            return max(PRIORITY_VISIBLE, task.priority - waited // self.aging_after)
        return task.priority

    def _pop_next(self) -> Task | None:
        while self._heap:
            _priority, _seq, tid = heapq.heappop(self._heap)
            task = self._queued.get(tid)
            if task is not None and task.state == "queued":
                self._queued.pop(tid, None)
                return task
        return None

    # -- 执行 -------------------------------------------------------------

    def run(self, on_start: Callable[[Task], Any] | None = None,
            on_finish: Callable[[Task], Any] | None = None,
            max_ticks: int = 100000) -> dict[str, Any]:
        """按虚拟 tick 推进直到队列与运行集为空；``on_start`` 执行实际解码。"""
        tick = 0
        while self._queued or self.running:
            tick += 1
            self.now = tick
            starts_this_tick = 0
            while (len(self.running) < self.max_concurrent
                   and starts_this_tick < self.starts_per_tick
                   and self._queued):
                task = self._pop_next()
                if task is None:
                    break
                task.state = "running"
                task.started_at = tick
                task.remaining = task.work
                self.running[task.id] = task
                self.start_order.append(task.id)
                self.counters["started"] += 1
                starts_this_tick += 1
                if on_start is not None:
                    task.result = on_start(task)
            self.start_counts_per_tick.append(starts_this_tick)
            self.concurrency_samples.append(len(self.running))
            self.max_concurrent_seen = max(self.max_concurrent_seen, len(self.running))

            finished: list[Task] = []
            for task in self.running.values():
                task.remaining -= 1
                if task.remaining <= 0:
                    finished.append(task)
            for task in sorted(finished, key=lambda t: (t.started_at or 0, t.seq, t.id)):
                self.running.pop(task.id, None)
                task.state = "done"
                task.finished_at = tick
                self.finish_order.append(task.id)
                self.counters["completed"] += 1
                if on_finish is not None:
                    on_finish(task)
            if tick > max_ticks:
                break
        return self.report()

    def report(self) -> dict[str, Any]:
        return {
            "max_concurrent": self.max_concurrent,
            "max_outstanding": self.max_outstanding,
            "starts_per_tick": self.starts_per_tick,
            "max_concurrent_seen": self.max_concurrent_seen,
            "start_order": list(self.start_order),
            "finish_order": list(self.finish_order),
            "start_counts_per_tick": list(self.start_counts_per_tick),
            "concurrency_samples": list(self.concurrency_samples),
            "rejected": [dict(r) for r in self.rejected],
            "preempted": [dict(r) for r in self.preempted],
            "counters": dict(self.counters),
            "ticks": self.now,
        }


class ThrottledExecutor:
    """生产可用的优先级线程池：N 个 worker + 优先级堆 + 有界等待队列。

    与确定性的 :class:`PriorityThrottler` 共用同一套优先级语义；worker 数
    即并发解码上限，队列满时 ``submit`` 返回 ``None``（背压，调用方可
    降级为“稍后重试/仅在滚到可视区时请求”）。
    """

    def __init__(self, max_workers: int = DEFAULT_MAX_CONCURRENT,
                 max_queue: int = DEFAULT_MAX_QUEUE) -> None:
        self.max_workers = max(1, _to_int(max_workers, DEFAULT_MAX_CONCURRENT))
        self.max_queue = max(1, _to_int(max_queue, DEFAULT_MAX_QUEUE))
        self._cond = threading.Condition()
        self._heap: list[tuple[int, int, Any, tuple, dict, Any]] = []
        self._seq = 0
        self._queued = 0
        self._active = 0
        self.max_active_seen = 0
        self.start_order: list[str] = []
        self.counters: collections.Counter = collections.Counter(
            submitted=0, rejected=0, started=0, completed=0, errors=0)
        self._stop = False
        self._threads = [threading.Thread(target=self._worker, name=f"thumb-worker-{i}",
                                          daemon=True) for i in range(self.max_workers)]
        for thread in self._threads:
            thread.start()

    def submit(self, fn: Callable[..., Any], *args: Any, priority: int = PRIORITY_BACKGROUND,
               label: str | None = None, **kwargs: Any) -> Any | None:
        from concurrent.futures import Future

        future: Future = Future()
        with self._cond:
            if self._stop or self._queued >= self.max_queue:
                self.counters["rejected"] += 1
                return None
            self._seq += 1
            seq = self._seq
            self._queued += 1
            self.counters["submitted"] += 1
            heapq.heappush(self._heap, (priority, seq, label or f"task-{seq}",
                                        (fn, args, kwargs), future))
            self._cond.notify()
        return future

    def _worker(self) -> None:
        while True:
            with self._cond:
                while not self._heap and not self._stop:
                    self._cond.wait()
                if self._stop and not self._heap:
                    return
                _priority, _seq, label, call, future = heapq.heappop(self._heap)
                self._queued -= 1
                self._active += 1
                self.max_active_seen = max(self.max_active_seen, self._active)
                self.counters["started"] += 1
                self.start_order.append(_text(label))
            fn, args, kwargs = call
            try:
                result = fn(*args, **kwargs)
                if not future.done():
                    future.set_result(result)
            except BaseException as exc:  # noqa: BLE001 - 传给 Future
                self.counters["errors"] += 1
                if not future.done():
                    future.set_exception(exc)
            finally:
                with self._cond:
                    self._active -= 1
                    self.counters["completed"] += 1
                    self._cond.notify_all()

    def shutdown(self, wait: bool = True) -> None:
        with self._cond:
            self._stop = True
            self._cond.notify_all()
        if wait:
            for thread in self._threads:
                thread.join(timeout=5)

    def snapshot(self) -> dict[str, Any]:
        return {"max_workers": self.max_workers, "max_queue": self.max_queue,
                "active": self._active, "queued": self._queued,
                "max_active_seen": self.max_active_seen,
                "start_order": list(self.start_order), "counters": dict(self.counters)}


# ---------------------------------------------------------------------------
# 旧实现模型：路径字符串键、无身份校验、无去重、无清理（用于复现缺陷）
# ---------------------------------------------------------------------------

class LegacyPathCache:
    """旧版缩略图缓存的行为模型（仅用于演示/自检对比，不是生产代码）。

    缺陷特征：

    - 缓存槽以**路径字符串**为键；rename 监听器会直接改写在途任务的
      目标路径，任务完成时把旧内容写到新名字槽下；
    - 读取时不校验 ``(dev, ino, mtime, size)``，删除后同名重建仍返回旧图；
    - 没有在途合并：同一文件三次请求产生三个解码任务；
    - 没有容量淘汰：槽位只增不减。
    """

    def __init__(self) -> None:
        self.slots: dict[str, dict[str, Any]] = {}
        self.tasks: dict[str, dict[str, Any]] = {}
        self.write_events: list[dict[str, Any]] = []
        self._n = 0

    def submit(self, path: str, artifact: Any = None, *, label: str | None = None) -> dict[str, Any]:
        self._n += 1
        task = {
            "id": f"legacy-task-{self._n}",
            "source_path": _text(path),
            "target_path": _text(path),
            "label": label or Path(_text(path)).name,
            "artifact": artifact,
            "state": "running",
        }
        self.tasks[task["id"]] = task
        return task

    def on_rename(self, old: str, new: str) -> list[str]:
        """旧文件监视器的错误行为：把所有目标仍是旧路径的在途任务改指向新路径。"""
        changed = []
        for task in self.tasks.values():
            if task["state"] == "running" and task["target_path"] == _text(old):
                task["target_path"] = _text(new)
                changed.append(task["id"])
        return changed

    def complete(self, task: dict[str, Any], artifact: Any = None) -> dict[str, Any]:
        if artifact is not None:
            task["artifact"] = artifact
        task["state"] = "done"
        slot = {
            "artifact": task["artifact"],
            "decoded_from": task["source_path"],
            "source_label": task["label"],
        }
        self.slots[task["target_path"]] = slot
        event = {"written_key": f"path:{task['target_path']}",
                 "target_path": task["target_path"],
                 "decoded_from": task["source_path"],
                 "source_label": task["label"],
                 "misassociated": task["target_path"] != task["source_path"]}
        self.write_events.append(event)
        return event

    def get(self, path: str) -> dict[str, Any] | None:
        return self.slots.get(_text(path))

    def size(self) -> int:
        return len(self.slots)


# ---------------------------------------------------------------------------
# 六个修复的确定性演示（fn(1) 的证据来源）
# ---------------------------------------------------------------------------

def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(bytes(data)).hexdigest()


def _png_magic(data: bytes) -> bool:
    return bytes(data[:8]) == b"\x89PNG\r\n\x1a\n"


def _priority_groups() -> list[tuple[int, list[str]]]:
    groups: list[tuple[int, list[str]]] = []
    visible = [f"videos/visible_{i:02d}.mp4" for i in range(1, 7)]
    near = [f"videos/near_{i:02d}.mp4" for i in range(1, 7)]
    background = [f"videos/bg_{i:02d}.mp4" for i in range(1, 13)]
    groups.append((PRIORITY_VISIBLE, visible))
    groups.append((PRIORITY_NEAR, near))
    groups.append((PRIORITY_BACKGROUND, background))
    return groups


def _throttle_demo(spec: Mapping | None = None) -> dict[str, Any]:
    """1. 任务按优先级限流：24 个视频一次滚动扫描。"""
    spec = dict(spec or {})
    groups = _priority_groups()
    order = [p for _pri, paths in groups for p in paths]

    fs = VirtualFS()
    idx = 0
    for prio, paths in groups:
        for path in paths:
            idx += 1
            fs.add(path, seed=100 + idx, ino=7000 + idx,
                   mtime_ns=1_000_000_000 + idx, size=48_000_000 + idx)

    # ---- 旧行为：无界并发、FIFO、按源尺寸全量解码 ----
    src_w, src_h = 1920, 1080
    legacy_pixels = len(order) * src_w * src_h
    legacy_bytes = len(order) * LEGACY_FULL_THUMB_BYTES
    legacy = {
        "policy": "unbounded-fifo-full-resolution",
        "submitted": len(order),
        "first_wave_starts": len(order),
        "max_concurrent": len(order),
        "priority_aware": False,
        "start_order": list(order),
        "completion_order": list(order),
        "decoded_pixels_total": legacy_pixels,
        "artifact_bytes_model": legacy_bytes,
        "peak_decode_memory_mb": round(len(order) * src_w * src_h * 3 / 1_000_000, 1),
        "scroll_freeze": True,
        "disk_fill_risk": True,
    }

    # ---- 修复后：优先级堆 + 并发上限 + 真实缓存管线 ----
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore(),
                           target_size=DEFAULT_TARGET_SIZE,
                           max_entries=10_000, max_bytes=10 ** 12)
    scheduler = PriorityThrottler(max_concurrent=DEFAULT_MAX_CONCURRENT,
                                  max_outstanding=10_000, starts_per_tick=DEFAULT_MAX_CONCURRENT)
    seq = 0
    for prio, paths in groups:
        for path in paths:
            seq += 1
            scheduler.submit(Task(path, path, priority=prio, seq=seq, work=1,
                                  tier=DEFAULT_TARGET_SIZE), at=0)
    run_report = scheduler.run(
        on_start=lambda task: cache.get_or_generate(task.path, task.tier))

    records = cache.index.all()
    fixed_bytes = sum(_to_int(r.get("bytes")) for r in records)
    fixed_pixels = sum(_to_int(r.get("width")) * _to_int(r.get("height")) for r in records)
    start_order = run_report["start_order"]
    finish_order = run_report["finish_order"]
    expected_order = list(order)

    # ---- 背压准入探针：容量边界 6，20 个后台任务 ----
    bp = PriorityThrottler(max_concurrent=2, max_outstanding=6)
    for i in range(20):
        bp.submit(Task(f"bp-{i:02d}", f"videos/bp_probe_{i:02d}.mp4",
                        priority=PRIORITY_BACKGROUND, seq=i), at=0)
    bp_counters = dict(bp.counters)

    # ---- 高优先级抢占探针：4 个后台占满准入边界，可见任务插入 ----
    pe = PriorityThrottler(max_concurrent=2, max_outstanding=4)
    for i in range(4):
        pe.submit(Task(f"pe-bg-{i}", f"videos/pe_bg_{i}.mp4",
                       priority=PRIORITY_BACKGROUND, seq=i), at=0)
    pe_status = pe.submit(Task("pe-vis", "videos/pe_visible.mp4",
                               priority=PRIORITY_VISIBLE, seq=0), at=0)
    pe_run = pe.run(on_start=lambda task: None)

    checks = {
        "concurrency-capped": run_report["max_concurrent_seen"] <= DEFAULT_MAX_CONCURRENT
        and run_report["max_concurrent_seen"] == 2,
        "priority-ordered": start_order == expected_order and finish_order == expected_order,
        "visible-before-background": (
            finish_order.index("videos/visible_06.mp4")
            < finish_order.index("videos/bg_01.mp4")),
        "all-tasks-finish": run_report["counters"]["completed"] == 24 and len(records) == 24,
        "decode-footprint-reduced": 0 < fixed_pixels < legacy_pixels // 50,
        "artifact-bytes-reduced": 0 < fixed_bytes < legacy_bytes // 10,
        "backpressure-bounded": bp_counters["admitted"] == 6 and bp_counters["rejected"] == 14,
        "preemption-high-priority": (
            pe_status == "admitted" and pe.counters["preempted"] == 1
            and pe.preempted[0]["id"] == "pe-bg-0" and pe_run["start_order"][0] == "pe-vis"),
        "start-rate-limited": all(c <= DEFAULT_MAX_CONCURRENT for c in
                                   run_report["start_counts_per_tick"]),
    }
    return {
        "ok": True,
        "fix_verified": all(checks.values()),
        "library": {"video_count": 24, "visible": 6, "near": 6, "background": 12},
        "legacy": legacy,
        "fixed": {
            "policy": _POLICY["thc_task_throttle"],
            "config": {"max_concurrent": DEFAULT_MAX_CONCURRENT,
                       "starts_per_tick": DEFAULT_MAX_CONCURRENT,
                       "priority_levels": ["visible", "near", "background"]},
            "max_concurrent": DEFAULT_MAX_CONCURRENT,
            "max_concurrent_seen": run_report["max_concurrent_seen"],
            "start_order": start_order,
            "finish_order": finish_order,
            "concurrency_samples": run_report["concurrency_samples"],
            "tasks_completed": run_report["counters"]["completed"],
            "objects_written": len(records),
            "bytes_written": fixed_bytes,
            "decoded_pixels_total": fixed_pixels,
            "cache_counters": dict(cache.counters),
        },
        "backpressure_probe": {"max_outstanding": 6,
                               "submitted": 20,
                               "admitted": bp_counters["admitted"],
                               "rejected": bp_counters["rejected"],
                               "rejected_ids": [r["id"] for r in bp.rejected]},
        "preemption_probe": {"submit_status": pe_status,
                             "preempted": list(pe.preempted),
                             "run_start_order": pe_run["start_order"]},
        "requirement_checks": checks,
    }


@_safe_entry
def thc_task_throttle(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """任务按优先级限流；``(1)`` 跑 24 视频滚动演示。"""
    return _throttle_demo(_spec(args, kwargs))


def _write_identity_demo(spec: Mapping | None = None) -> dict[str, Any]:
    """2. 写入按文件标识：重命名竞态 + 指纹守卫。"""
    spec = dict(spec or {})

    # ---- 旧行为复现：路径键 + rename 监听器改写在途任务目标 ----
    legacy_fs_seed = 11
    old_artifact = synthetic_png(legacy_fs_seed, 256, src_w=1920, src_h=1080)[0]
    legacy = LegacyPathCache()
    task = legacy.submit("videos/old_name.mp4", artifact=old_artifact,
                         label="old_name.mp4")
    legacy.on_rename("videos/old_name.mp4", "videos/new_name.mp4")
    event = legacy.complete(task)
    legacy_evidence = {
        "policy": "path-string-key-no-identity-guard",
        "requested_path": "videos/old_name.mp4",
        "written_key": event["written_key"],
        "target_path": event["target_path"],
        "decoded_from": event["decoded_from"],
        "source_label": event["source_label"],
        "misassociated": event["misassociated"],
        "slot_keys": list(legacy.slots),
    }

    # ---- 修复后：身份寻址写入，重命名只改别名 ----
    fs = VirtualFS()
    fs.add("videos/old_name.mp4", seed=11, ino=2001,
           mtime_ns=1_000_000_000, size=48_000_000)
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore())
    token = cache.capture_token("videos/old_name.mp4", 256)
    fs.rename("videos/old_name.mp4", "videos/new_name.mp4")
    out = cache.generate_from_token(token)
    rec = out["record"]
    hit = cache.get_or_generate("videos/new_name.mp4", 256)
    hit_rec = hit["record"]

    id_key = identity_key(VirtualFS.DEV, 2001)
    expected_key = cache_key(id_key, 256)
    identity_records = cache.index.by_identity(id_key)
    sha_same = rec["sha256"] == hit_rec["sha256"]

    # ---- 指纹守卫：解码期间同 inode 文件被改写，旧结果拒绝提交 ----
    id_key_changing = identity_key(VirtualFS.DEV, 2002)
    fs.add("videos/changing.mp4", seed=22, ino=2002,
           mtime_ns=2_000_000_000, size=10_000_000)
    tok2 = cache.capture_token("videos/changing.mp4", 256)
    fs.modify("videos/changing.mp4", mtime_ns=3_000_000_000, size=12_000_000)
    stale_out = cache.generate_from_token(tok2)
    stale_index_empty = cache.index.by_identity(id_key_changing) == []
    fresh = cache.get_or_generate("videos/changing.mp4", 256)

    ino_hex_2001 = f"{2001:016x}"
    checks = {
        "legacy-race-reproduced": legacy_evidence["misassociated"] is True
        and legacy_evidence["written_key"] == "path:videos/new_name.mp4",
        "write-addressed-by-identity": (
            out["committed"] is True and rec["identity_key"] == id_key
            and rec["key"] == expected_key and "videos/" not in rec["key"]
            and "old_name" not in rec["location"] and ino_hex_2001 in rec["location"]),
        "rename-keeps-thumbnail-reachable": (
            hit.get("cached") is True and hit_rec["key"] == expected_key and sha_same),
        "aliases-merged-in-one-record": (
            len(identity_records) == 1
            and set(rec["paths"]) == {"videos/old_name.mp4", "videos/new_name.mp4"}),
        "stale-fingerprint-commit-rejected": (
            stale_out["committed"] is False and stale_out.get("reason") == "stale-fingerprint"
            and cache.counters["stale_writes_rejected"] >= 1 and stale_index_empty),
        "fresh-version-commits": fresh["committed"] is True
        and fresh["record"]["fingerprint"] == {"mtime_ns": 3_000_000_000, "size": 12_000_000},
        "atomic-object-layout": rec["location"].startswith("objects/")
        and rec["location"].endswith(".png"),
    }
    return {
        "ok": True,
        "fix_verified": all(checks.values()),
        "legacy": legacy_evidence,
        "fixed": {
            "policy": _POLICY["thc_write_identity"],
            "identity_key": id_key,
            "cache_key": rec["key"],
            "location": rec["location"],
            "paths": rec["paths"],
            "primary_path": rec["path"],
            "sha256": rec["sha256"],
            "new_name_lookup_cached": hit.get("cached") is True,
            "new_name_sha256": hit_rec["sha256"],
            "bytes_identical_after_rename": sha_same,
            "stale_commit": {"committed": stale_out["committed"],
                              "reason": stale_out.get("reason"),
                              "guard": stale_out.get("guard")},
            "stale_writes_rejected": cache.counters["stale_writes_rejected"],
            "fresh_commit_sha256": fresh["record"]["sha256"],
            "cache_counters": dict(cache.counters),
        },
        "requirement_checks": checks,
    }


@_safe_entry
def thc_write_identity(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """写入按文件标识；``(1)`` 跑重命名竞态 + 指纹守卫演示。"""
    return _write_identity_demo(_spec(args, kwargs))


def _dedupe_demo(spec: Mapping | None = None) -> dict[str, Any]:
    """3. 请求按去重合并：同一视频三次请求只解码一次。"""
    spec = dict(spec or {})
    path = "videos/dedup.mp4"
    fs = VirtualFS()
    fs.add(path, seed=21, ino=3001, mtime_ns=1_000_000_000, size=48_000_000)
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore())

    # ---- 旧行为：三个独立任务各解码一次、各写一次 ----
    legacy_calls = 0

    def counting_decode(p: str, **kw: Any) -> dict[str, Any]:
        nonlocal legacy_calls
        legacy_calls += 1
        return decode_thumbnail(p, **kw)

    legacy_results = [
        counting_decode(path, target_size=256, tiers=SIZE_TIERS, fs=fs, backend="synthetic")
        for _ in range(3)
    ]
    legacy_cache = LegacyPathCache()
    for res in legacy_results:
        t = legacy_cache.submit(path, artifact=res["data"])
        legacy_cache.complete(t)
    legacy = {
        "policy": "per-request-task-no-coalesce",
        "requests": 3,
        "decode_calls": legacy_calls,
        "concurrent_decode_peak": 3,
        "write_events": len(legacy_cache.write_events),
        "slots_after": legacy_cache.size(),
        "duplicate_decode_work": legacy_calls - 1,
        "identical_outputs": len({_sha256_bytes(r["data"]) for r in legacy_results}) == 1,
    }

    # ---- 修复后：三个请求在同一键上合并 ----
    key = cache.key_for(path, 256)
    coalescer = cache.coalescer
    tickets = [coalescer.begin(key) for _ in range(3)]
    leader_flags = [t.leader for t in tickets]
    result = cache.get_or_generate(path, 256)
    coalescer.complete(key, result)
    values = [t.box.value for t in tickets]
    shas = [v["record"]["sha256"] for v in values]
    batch_decodes = cache.counters["decodes"]

    repeat = cache.get_or_generate(path, 256)
    decodes_after_repeat = cache.counters["decodes"]
    tier96 = cache.get_or_generate(path, 96)
    decodes_after_tier = cache.counters["decodes"]

    fs.rename(path, "videos/dedup_renamed.mp4")
    key_after_rename = cache.key_for("videos/dedup_renamed.mp4", 256)

    coal_stats = coalescer.snapshot()["counters"]
    checks = {
        "three-requests-one-leader": leader_flags == [True, False, False],
        "coalesced-two-followers": coal_stats["coalesced"] == 2 and coal_stats["followers"] == 2,
        "single-decode-for-batch": batch_decodes == 1,
        "all-callers-share-result": all(v is result for v in values) and len(set(shas)) == 1,
        "post-completion-serves-cache": repeat.get("cached") is True
        and decodes_after_repeat == 1,
        "different-tier-separate-key": tier96["record"]["key"] != key
        and decodes_after_tier == 2,
        "rename-alias-same-key": key_after_rename == key,
        "legacy-triple-decode-reproduced": legacy["decode_calls"] == 3
        and legacy["write_events"] == 3 and legacy["concurrent_decode_peak"] == 3,
    }
    return {
        "ok": True,
        "fix_verified": all(checks.values()),
        "legacy": legacy,
        "fixed": {
            "policy": _POLICY["thc_request_dedupe"],
            "shared_key": key,
            "requests": 3,
            "leader_flags": leader_flags,
            "coalescer_counters": coal_stats,
            "batch_decode_calls": batch_decodes,
            "decode_calls_including_other_tier": decodes_after_tier,
            "write_calls": cache.counters["writes"],
            "all_result_sha256": shas,
            "repeat_cached": repeat.get("cached") is True,
            "tier96_key": tier96["record"]["key"],
            "rename_key_unchanged": key_after_rename == key,
            "cache_counters": dict(cache.counters),
        },
        "requirement_checks": checks,
    }


@_safe_entry
def thc_request_dedupe(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """请求按去重合并；``(1)`` 跑同一视频三次请求的合并演示。"""
    return _dedupe_demo(_spec(args, kwargs))


def _delete_invalidate_demo(spec: Mapping | None = None) -> dict[str, Any]:
    """4. 缓存按删除失效：删除事件 + 查找时身份校验双保险。"""
    spec = dict(spec or {})
    path = "videos/reuse.mp4"
    fs = VirtualFS()
    fs.add(path, seed=31, ino=4001, mtime_ns=1_000_000_000, size=48_000_000)
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore())

    old = cache.get_or_generate(path, 256)
    old_rec = old["record"]
    old_sha = old_rec["sha256"]
    old_location = old_rec["location"]

    # 旧实现：路径槽永不失效
    legacy = LegacyPathCache()
    lt = legacy.submit(path, artifact=old["data"])
    legacy.complete(lt)

    # 用户删除文件 → 文件监视器通知缓存失效
    fs.delete(path)
    invalidation = cache.on_path_deleted(path)
    objects_after_delete = len(cache.store.locations())

    # 同名新文件（新 inode、新内容）
    fs.add(path, seed=32, ino=4002, mtime_ns=2_000_000_000, size=50_000_000)
    new = cache.get_or_generate(path, 256)
    new_rec = new["record"]
    new_sha = new_rec["sha256"]
    legacy_served = legacy.get(path)
    legacy_stale_sha = _sha256_bytes(legacy_served["artifact"])

    # 懒失效探针：删除事件丢失时，lookup 的 stat 校验也能识别换身份
    lazy_path = "videos/lazy.mp4"
    fs.add(lazy_path, seed=41, ino=5001, mtime_ns=1_000_000_000)
    lazy_old = cache.get_or_generate(lazy_path, 256)
    lazy_old_sha = lazy_old["record"]["sha256"]
    fs.recreate_same_name(lazy_path, seed=42, mtime_ns=2_000_000_000)
    lazy_lookup = cache.lookup(lazy_path, 256)
    lazy_new = cache.get_or_generate(lazy_path, 256)
    lazy_new_sha = lazy_new["record"]["sha256"]

    checks = {
        "legacy-serves-stale-after-recreate": (
            legacy_stale_sha == old_sha and legacy_served is not None),
        "delete-event-removes-record": (
            invalidation["removed_records"] == 1 and objects_after_delete == 0
            and cache.store.get(old_location) is None),
        "recreate-gets-new-identity": (
            old_rec["identity"]["ino"] == 4001 and new_rec["identity"]["ino"] == 4002),
        "new-thumbnail-differs": new_sha != old_sha and new_sha == new_rec["sha256"],
        "old-object-not-resurrected": cache.store.get(old_location) is None,
        "lazy-stat-validation-evicts": (
            lazy_lookup is None and cache.counters["stale_evicted"] >= 1
            and lazy_new["record"]["identity"]["ino"] != 5001),
        "lazy-recreate-new-thumb": lazy_new_sha != lazy_old_sha,
    }
    return {
        "ok": True,
        "fix_verified": all(checks.values()),
        "legacy": {"policy": "path-key-no-invalidation",
                   "served_sha256": legacy_stale_sha,
                   "original_sha256": old_sha,
                   "stale_served": legacy_stale_sha == old_sha},
        "fixed": {
            "policy": _POLICY["thc_delete_invalidate"],
            "delete_invalidation": invalidation,
            "old_identity": old_rec["identity"],
            "new_identity": new_rec["identity"],
            "old_sha256": old_sha,
            "new_sha256": new_sha,
            "old_object_removed": cache.store.get(old_location) is None,
            "lazy_probe": {"old_sha256": lazy_old_sha, "lookup_after_replace": lazy_lookup,
                           "new_ino": lazy_new["record"]["identity"]["ino"],
                           "new_sha256": lazy_new_sha},
            "stale_evicted_counter": cache.counters["stale_evicted"],
            "cache_counters": dict(cache.counters),
        },
        "requirement_checks": checks,
    }


@_safe_entry
def thc_delete_invalidate(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """缓存按删除失效；``(1)`` 跑删除 + 同名重建演示。"""
    return _delete_invalidate_demo(_spec(args, kwargs))


def _lru_cleanup_demo(spec: Mapping | None = None) -> dict[str, Any]:
    """5. 容量按 LRU 清理：条目上限 + 字节上限 + 年度增长投影。"""
    spec = dict(spec or {})
    fs = VirtualFS()
    for i in range(10):
        fs.add(f"videos/lru_{i:02d}.mp4", seed=40 + i, ino=6000 + i,
               mtime_ns=1_000_000_000 + i, size=48_000_000)
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore(),
                           max_entries=100, max_bytes=10 ** 12)
    locations: dict[str, str] = {}
    for i in range(10):
        path = f"videos/lru_{i:02d}.mp4"
        rec = cache.get_or_generate(path, 48, now=100 + i)["record"]
        locations[path] = rec["location"]
    # 用户浏览：最近访问 lru_05..lru_09（时间戳更新）
    for i in range(5, 10):
        cache.lookup(f"videos/lru_{i:02d}.mp4", 48, now=200 + i)

    evicted = cache.enforce_capacity(max_entries=6, now=300)
    ev_paths = [e["path"] for e in evicted]
    surviving = {r["path"] for r in cache.index.all()}
    objects_removed = all(cache.store.get(locations[p]) is None for p in ev_paths)

    # 字节上限探针：cap = 最近两条记录字节和，LRU 前缀淘汰
    cache2 = ThumbnailCache(fs=fs, store=MemoryObjectStore(),
                            max_entries=100, max_bytes=10 ** 12)
    byte_records = []
    for i in range(6):
        byte_records.append(cache2.get_or_generate(
            f"videos/lru_{i:02d}.mp4", 48, now=100 + i)["record"])
    lru_sorted = cache2.lru_order()
    byte_cap = sum(_to_int(r["bytes"]) for r in lru_sorted[-2:])
    byte_evicted = cache2.enforce_capacity(max_bytes=byte_cap, max_entries=100)
    byte_ev_paths = [e["path"] for e in byte_evicted]
    byte_remaining = sum(_to_int(r["bytes"]) for r in cache2.index.all())

    year_entries = LEGACY_DAILY_VIDEOS * LEGACY_YEAR_DAYS
    year_gb = year_entries * LEGACY_FULL_THUMB_BYTES / 1_000_000_000
    fixed_cap_gb = DEFAULT_MAX_BYTES / 1_000_000_000

    expected_evicted = [f"videos/lru_{i:02d}.mp4" for i in range(4)]
    expected_surviving = {f"videos/lru_{i:02d}.mp4" for i in range(4, 10)}
    checks = {
        "entry-lru-evicts-oldest-first": ev_paths == expected_evicted,
        "mru-records-survive": surviving == expected_surviving and len(cache.index) == 6,
        "evicted-objects-removed": objects_removed,
        "byte-cap-respected": byte_remaining <= byte_cap,
        "byte-eviction-is-lru-prefix": byte_ev_paths == [
            f"videos/lru_{i:02d}.mp4" for i in range(len(byte_ev_paths))],
        "legacy-unbounded-year-growth": year_gb >= 30.0,
        "fixed-cap-bounded": DEFAULT_MAX_BYTES <= 512 * 1024 * 1024,
    }
    return {
        "ok": True,
        "fix_verified": all(checks.values()),
        "legacy_growth": {
            "policy": "never-cleaned-path-cache",
            "daily_videos": LEGACY_DAILY_VIDEOS,
            "days": LEGACY_YEAR_DAYS,
            "year_entries": year_entries,
            "per_artifact_bytes_model": LEGACY_FULL_THUMB_BYTES,
            "projected_year_gb": round(year_gb, 2),
            "eviction_count": 0,
        },
        "fixed": {
            "policy": _POLICY["thc_lru_cleanup"],
            "entry_cap": 6,
            "entries_before": 10,
            "evicted_paths": ev_paths,
            "surviving_paths": sorted(surviving),
            "objects_removed": objects_removed,
            "lru_order": [r["path"] for r in cache.lru_order()],
            "byte_probe": {"cap_bytes": byte_cap, "evicted_paths": byte_ev_paths,
                           "remaining_bytes": byte_remaining,
                           "remaining_paths": sorted(r["path"] for r in cache2.index.all())},
            "configured_max_bytes": DEFAULT_MAX_BYTES,
            "configured_cap_gb": fixed_cap_gb,
            "lru_evicted_counter": cache.counters["lru_evicted"],
        },
        "requirement_checks": checks,
    }


@_safe_entry
def thc_lru_cleanup(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """容量按 LRU 清理；``(1)`` 跑条目/字节双上限淘汰演示。"""
    return _lru_cleanup_demo(_spec(args, kwargs))


def _size_fallback_demo(spec: Mapping | None = None) -> dict[str, Any]:
    """6. 解码按尺寸降级：档位链 + 失败降级 + 占位兜底。"""
    spec = dict(spec or {})
    fs = VirtualFS()
    fs.add("videos/normal.mp4", seed=51, ino=8001, width=1920, height=1080)
    fs.add("videos/heavy.mp4", seed=52, ino=8002, width=1920, height=1080,
           fail_tiers=[256, 160])
    fs.add("videos/corrupt.mp4", seed=53, ino=8003, width=1920, height=1080,
           fail_tiers="all")
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore())

    normal = cache.get_or_generate("videos/normal.mp4", 256)["record"]
    heavy = cache.get_or_generate("videos/heavy.mp4", 256)["record"]
    corrupt_out = cache.get_or_generate("videos/corrupt.mp4", 256)
    corrupt = corrupt_out["record"]

    source_pixels = 1920 * 1080
    heavy_pixels = _to_int(heavy["width"]) * _to_int(heavy["height"])
    chain_helper_256 = build_tier_chain(256)
    chain_helper_128 = build_tier_chain(128)

    heavy_chain = [(a.get("tier"), a.get("ok"), a.get("backend"))
                   for a in heavy.get("attempts", [])]
    corrupt_attempts = corrupt.get("attempts", [])
    checks = {
        "normal-uses-target-tier": (
            normal["decoded_tier"] == 256 and normal["degraded"] is False
            and normal["width"] == 256 and normal["height"] == 144
            and len(normal["attempts"]) == 1 and normal["attempts"][0]["ok"] is True),
        "heavy-chain-records-failures": [a[0] for a in heavy_chain] == [256, 160, 96]
        and [a[1] for a in heavy_chain] == [False, False, True],
        "heavy-degrades-to-smaller": (
            heavy["decoded_tier"] == 96 and heavy["width"] == 96 and heavy["height"] == 54
            and heavy["degraded"] is True),
        "output-never-exceeds-target": all(
            _to_int(r["width"]) <= 256 and _to_int(r["height"]) <= 256
            for r in (normal, heavy, corrupt)),
        "decode-pixels-reduced": heavy_pixels < source_pixels // 100,
        "corrupt-placeholder-structured": (
            corrupt["status"] == "placeholder" and corrupt["backend"] == "synthetic-placeholder"
            and _png_magic(corrupt_out["data"])
            and corrupt_attempts[-1].get("placeholder") is True),
        "tier-chain-helper": chain_helper_256 == [256, 160, 96, 48]
        and chain_helper_128 == [128, 96, 48],
    }
    return {
        "ok": True,
        "fix_verified": all(checks.values()),
        "tier_chain": list(SIZE_TIERS),
        "normal": {"path": "videos/normal.mp4", "decoded_tier": normal["decoded_tier"],
                   "width": normal["width"], "height": normal["height"],
                   "backend": normal["backend"]},
        "heavy": {"path": "videos/heavy.mp4", "decoded_tier": heavy["decoded_tier"],
                  "width": heavy["width"], "height": heavy["height"],
                  "source_pixels": source_pixels,
                  "decoded_pixels": heavy_pixels,
                  "pixels_reduction_ratio": round(source_pixels / max(1, heavy_pixels), 1),
                  "chain": heavy.get("attempts", [])},
        "corrupt": {"path": "videos/corrupt.mp4", "status": corrupt["status"],
                    "backend": corrupt["backend"], "width": corrupt["width"],
                    "height": corrupt["height"], "png_magic_ok": _png_magic(corrupt_out["data"]),
                    "attempts": corrupt_attempts},
        "requirement_checks": checks,
    }


@_safe_entry
def thc_size_fallback(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """解码按尺寸降级；``(1)`` 跑正常/高档失败/全损三种视频。"""
    return _size_fallback_demo(_spec(args, kwargs))


_SIX_ENTRIES = (
    "thc_task_throttle",
    "thc_write_identity",
    "thc_request_dedupe",
    "thc_delete_invalidate",
    "thc_lru_cleanup",
    "thc_size_fallback",
)


# ---------------------------------------------------------------------------
# 事件流回放：把六项修复编进同一条可重放的时间线
# ---------------------------------------------------------------------------

DEMO_MEDIA: list[dict[str, Any]] = [
    # 一次滚动扫描的 9 个视频（3 visible / 2 near / 4 background）
    {"path": "videos/scan_vis_01.mp4", "seed": 901, "ino": 9001},
    {"path": "videos/scan_vis_02.mp4", "seed": 902, "ino": 9002},
    {"path": "videos/scan_vis_03.mp4", "seed": 903, "ino": 9003},
    {"path": "videos/scan_near_01.mp4", "seed": 911, "ino": 9101},
    {"path": "videos/scan_near_02.mp4", "seed": 912, "ino": 9102},
    {"path": "videos/scan_bg_01.mp4", "seed": 921, "ino": 9201},
    {"path": "videos/scan_bg_02.mp4", "seed": 922, "ino": 9202},
    {"path": "videos/scan_bg_03.mp4", "seed": 923, "ino": 9203},
    {"path": "videos/scan_bg_04.mp4", "seed": 924, "ino": 9204},
    # 去重演示：同一视频三个请求
    {"path": "videos/r_dedup.mp4", "seed": 1001, "ino": 10001},
    # 重命名竞态
    {"path": "videos/r_race_old.mp4", "seed": 1002, "ino": 10002},
    # 解码期间被改写（指纹守卫）
    {"path": "videos/r_changing.mp4", "seed": 1003, "ino": 10003},
    # 删除后同名重建
    {"path": "videos/r_reuse.mp4", "seed": 1004, "ino": 10004},
    # 高档位解码失败 → 尺寸降级
    {"path": "videos/r_heavy.mp4", "seed": 1006, "ino": 10006,
     "fail_tiers": [256, 160]},
]

DEMO_EVENTS: list[dict[str, Any]] = [
    {"type": "scan", "at": 0, "batch": [
        {"path": "videos/scan_vis_01.mp4", "priority": 0, "seq": 1},
        {"path": "videos/scan_vis_02.mp4", "priority": 0, "seq": 2},
        {"path": "videos/scan_vis_03.mp4", "priority": 0, "seq": 3},
        {"path": "videos/scan_near_01.mp4", "priority": 1, "seq": 1},
        {"path": "videos/scan_near_02.mp4", "priority": 1, "seq": 2},
        {"path": "videos/scan_bg_01.mp4", "priority": 2, "seq": 1},
        {"path": "videos/scan_bg_02.mp4", "priority": 2, "seq": 2},
        {"path": "videos/scan_bg_03.mp4", "priority": 2, "seq": 3},
        {"path": "videos/scan_bg_04.mp4", "priority": 2, "seq": 4},
    ]},
    # 同一视频的三次请求“同时”到达 → 合并为一个在途任务
    {"type": "request", "at": 100, "path": "videos/r_dedup.mp4", "group": "dedup"},
    {"type": "request", "at": 100, "path": "videos/r_dedup.mp4", "group": "dedup"},
    {"type": "request", "at": 100, "path": "videos/r_dedup.mp4", "group": "dedup"},
    {"type": "advance", "at": 101, "finalize_groups": ["dedup"]},
    # 任务在途时用户重命名
    {"type": "request", "at": 200, "path": "videos/r_race_old.mp4"},
    {"type": "rename", "at": 210, "old": "videos/r_race_old.mp4",
     "new": "videos/r_race_new.mp4"},
    {"type": "advance", "at": 220},
    {"type": "request", "at": 230, "path": "videos/r_race_new.mp4"},
    {"type": "advance", "at": 231},
    # 解码期间文件被改写 → 旧提交被指纹守卫拒绝
    {"type": "stale-modify", "at": 240, "path": "videos/r_changing.mp4"},
    {"type": "request", "at": 250, "path": "videos/r_changing.mp4"},
    {"type": "advance", "at": 251},
    # 删除 → 同名重建 → 重新请求
    {"type": "request", "at": 300, "path": "videos/r_reuse.mp4"},
    {"type": "advance", "at": 301},
    {"type": "delete", "at": 310, "path": "videos/r_reuse.mp4"},
    {"type": "recreate", "at": 320, "path": "videos/r_reuse.mp4", "seed": 2001},
    {"type": "request", "at": 330, "path": "videos/r_reuse.mp4"},
    {"type": "advance", "at": 331},
    # 高分辨率档位解码失败 → 降到 96
    {"type": "decode-fault", "at": 400, "path": "videos/r_heavy.mp4"},
    # 容量治理：14 条记录、上限 8 → LRU 淘汰 6 条
    {"type": "cleanup", "at": 500, "max_entries": 8},
    {"type": "advance", "at": 999},
]

_REPLAY_INPUT = {"events": DEMO_EVENTS}


class ThumbnailSession:
    """把缓存引擎、合并器、优先级调度器串成可回放会话的状态机。

    事件驱动、虚拟时间、纯内存；真实应用中事件来自目录扫描 / 滚动回调 /
    文件监视器，执行器换成 :class:`ThrottledExecutor` 与真实磁盘后端即可。
    """

    def __init__(self, *, media: list[Mapping] | None = None,
                 cache_kwargs: Mapping | None = None) -> None:
        self.fs = VirtualFS()
        self.store = MemoryObjectStore()
        kwargs = {"target_size": DEFAULT_TARGET_SIZE,
                  "max_entries": 100_000, "max_bytes": 10 ** 12}
        if cache_kwargs:
            kwargs.update(dict(cache_kwargs))
        self.cache = ThumbnailCache(fs=self.fs, store=self.store, **kwargs)
        self.coalescer = self.cache.coalescer
        self.scheduler = PriorityThrottler(
            max_concurrent=DEFAULT_MAX_CONCURRENT, max_outstanding=100_000,
            starts_per_tick=DEFAULT_MAX_CONCURRENT)
        self.transcript: list[dict[str, Any]] = []
        self.evidence: dict[str, Any] = {}
        self.groups: dict[str, dict[str, Any]] = {}
        self.task_results: dict[str, dict[str, Any]] = {}
        self._tasks_by_id: dict[str, Task] = {}
        self._task_seq = 0
        self._advance_at = 0
        for media_item in media if media is not None else DEMO_MEDIA:
            self._seed_media(media_item)

    def _seed_media(self, item: Mapping) -> None:
        fields = {k: v for k, v in dict(item).items()
                  if k in ("path", "seed", "ino", "mtime_ns", "size",
                           "width", "height", "fail_tiers", "kind")}
        self.fs.add(**fields)

    # -- 事件处理 ---------------------------------------------------------

    def handle(self, event: Mapping) -> dict[str, Any]:
        kind = _text(event.get("type"))
        at = _to_int(event.get("at", 0))
        handler = getattr(self, f"_on_{kind.replace('-', '_')}", None)
        if handler is None:
            summary = {"ignored": kind}
        else:
            summary = handler(event, at) or {}
        self.transcript.append({"type": kind, "at": at, "summary": _json_safe(summary)})
        return summary

    def run(self, events: Any) -> dict[str, Any]:
        for event in events or []:
            if isinstance(event, Mapping):
                self.handle(event)
        return self.report()

    def _on_scan(self, event: Mapping, at: int) -> dict[str, Any]:
        batch = event.get("batch") or []
        for item in batch:
            path = _text(item.get("path"))
            priority = _to_int(item.get("priority"), PRIORITY_BACKGROUND)
            seq = _to_int(item.get("seq"))
            token = self.cache.capture_token(path, DEFAULT_TARGET_SIZE, now=at)
            task = Task(f"scan-{path}", path, priority=priority, seq=seq,
                        work=1, tier=DEFAULT_TARGET_SIZE, token=token)
            self._tasks_by_id[task.id] = task
            self.scheduler.submit(task, at=at)
        rep = self._advance_at_run(at)
        order = rep["start_order"]
        priorities = {_text(i.get("path")): _to_int(i.get("priority")) for i in batch}
        ranks = [priorities.get(p, 2) for p in order]
        priority_order_ok = ranks == sorted(ranks)
        self.evidence["throttle"] = {
            "tasks": len(batch),
            "max_concurrent_seen": rep["max_concurrent_seen"],
            "start_order": order,
            "finish_order": rep["finish_order"],
            "priority_order_ok": priority_order_ok,
            "counters": rep["counters"],
        }
        return {"tasks": len(batch), "max_concurrent_seen": rep["max_concurrent_seen"],
                "priority_order_ok": priority_order_ok}

    def _on_request(self, event: Mapping, at: int) -> dict[str, Any]:
        path = _text(event.get("path"))
        tier = _to_int(event.get("tier"), DEFAULT_TARGET_SIZE)
        key = self.cache.key_for(path, tier)
        ticket = self.coalescer.begin(key)
        group = event.get("group")
        ctx = None
        if group:
            group = _text(group)
            ctx = self.groups.setdefault(group, {
                "key": key, "path": path, "tickets": [],
                "decodes_before": self.cache.counters["decodes"], "at": at})
            ctx["tickets"].append(ticket)
        task_id = None
        if ticket.leader:
            self._task_seq += 1
            token = self.cache.capture_token(path, tier, now=at)
            task = Task(f"req-{self._task_seq}-{path}", path,
                        priority=_to_int(event.get("priority"), PRIORITY_VISIBLE),
                        seq=self._task_seq, work=1, tier=tier, token=token)
            task.payload = key
            task_id = task.id
            self._tasks_by_id[task.id] = task
            self.scheduler.submit(task, at=at)
        return {"path": path, "key": key, "role": "leader" if ticket.leader else "follower",
                "task_id": task_id, "group": group,
                "coalesced_total": self.coalescer.counters["coalesced"]}

    def _on_advance(self, event: Mapping, at: int) -> dict[str, Any]:
        before_decodes = self.cache.counters["decodes"]
        rep = self._advance_at_run(at)
        delta = self.cache.counters["decodes"] - before_decodes
        for group in event.get("finalize_groups") or []:
            self._finalize_group(_text(group), delta)
        return {"ticks": rep["ticks"], "started": rep["counters"]["started"],
                "decode_delta": delta}

    def _advance_at_run(self, at: int) -> dict[str, Any]:
        self._advance_at = at

        def on_start(task: Task) -> dict[str, Any]:
            result = self.cache.generate_from_token(task.token, now=self._advance_at)
            if task.payload:
                self.coalescer.complete(str(task.payload), result)
            self.task_results[task.id] = result
            return result

        return self.scheduler.run(on_start=on_start)

    def _finalize_group(self, group: str, decode_delta: int) -> None:
        ctx = self.groups.get(group)
        if ctx is None:
            return
        shas = []
        same = True
        for ticket in ctx["tickets"]:
            value = ticket.box.value
            if isinstance(value, dict) and value.get("record"):
                shas.append(value["record"]["sha256"])
            else:
                same = False
        if shas:
            same = len(set(shas)) == 1
        self.evidence[f"group_{group}"] = {
            "requests": len(ctx["tickets"]),
            "leader_count": sum(1 for t in ctx["tickets"] if t.leader),
            "coalesced": self.coalescer.counters["coalesced"]
            if group == "dedup" else None,
            "decode_delta": decode_delta,
            "same_sha": same,
            "sha256": shas[0] if shas else None,
        }

    def _on_rename(self, event: Mapping, at: int) -> dict[str, Any]:
        old, new = _text(event.get("old")), _text(event.get("new"))
        meta = self.fs.rename(old, new)
        return {"old": old, "new": new, "identity": meta["ino"]}

    def _on_stale_modify(self, event: Mapping, at: int) -> dict[str, Any]:
        path = _text(event.get("path"))
        token = self.cache.capture_token(path, DEFAULT_TARGET_SIZE, now=at)
        self.fs.modify(path, mtime_ns=_to_int(event.get("mtime_ns"), 4_000_000_000),
                       size=_to_int(event.get("size"), 13_000_000))
        result = self.cache.generate_from_token(token, now=at)
        self.evidence["stale_modify"] = {
            "path": path, "committed": result.get("committed"),
            "reason": result.get("reason"),
            "counter": self.cache.counters["stale_writes_rejected"]}
        return {"committed": result.get("committed"), "reason": result.get("reason")}

    def _on_delete(self, event: Mapping, at: int) -> dict[str, Any]:
        path = _text(event.get("path"))
        old_rec = next((r for r in self.cache.index.all() if path in (r.get("paths") or [])), None)
        old_sha = old_rec["sha256"] if old_rec else None
        old_ino = old_rec["identity"]["ino"] if old_rec else None
        existed = self.fs.delete(path)
        invalidation = self.cache.on_path_deleted(path)
        self.evidence["delete"] = {"path": path, "existed": existed,
                                   "old_sha256": old_sha, "old_ino": old_ino,
                                   "removed_records": invalidation["removed_records"]}
        return {"existed": existed, "removed_records": invalidation["removed_records"]}

    def _on_recreate(self, event: Mapping, at: int) -> dict[str, Any]:
        path = _text(event.get("path"))
        meta = self.fs.add(path, seed=_to_int(event.get("seed"), 2001))
        self.evidence.setdefault("delete", {})["new_ino"] = meta["ino"]
        return {"path": path, "new_ino": meta["ino"], "new_seed": meta["seed"]}

    def _on_decode_fault(self, event: Mapping, at: int) -> dict[str, Any]:
        path = _text(event.get("path"))
        fault = meta_fault(self.fs, path)
        result = self.cache.get_or_generate(path, DEFAULT_TARGET_SIZE, fault=fault, now=at)
        rec = result["record"]
        self.evidence["size_fallback"] = {
            "path": path, "decoded_tier": rec["decoded_tier"],
            "width": rec["width"], "height": rec["height"],
            "degraded": rec["degraded"], "attempts": rec.get("attempts", [])}
        return {"decoded_tier": rec["decoded_tier"], "width": rec["width"],
                "height": rec["height"], "degraded": rec["degraded"]}

    def _on_cleanup(self, event: Mapping, at: int) -> dict[str, Any]:
        cap = _to_int(event.get("max_entries"), 8)
        evicted = self.cache.enforce_capacity(max_entries=cap, now=at)
        self.evidence["lru"] = {
            "max_entries": cap, "evicted_count": len(evicted),
            "evicted_paths": [e["path"] for e in evicted],
            "remaining": len(self.cache.index)}
        return {"evicted": len(evicted), "remaining": len(self.cache.index)}

    # -- 报告与六项不变量 -------------------------------------------------

    def _race_evidence(self) -> dict[str, Any]:
        id_key = identity_key(VirtualFS.DEV, 10002)
        recs = self.cache.index.by_identity(id_key)
        rec = recs[0] if recs else None
        commit_ok = False
        guard_mode = None
        for task in self._tasks_by_id.values():
            if task.token is not None and task.token.path == "videos/r_race_old.mp4":
                res = task.result or {}
                if res.get("committed"):
                    commit_ok = True
                    guard_mode = (res.get("guard") or {}).get("mode")
        paths = set(rec.get("paths", [])) if rec else set()
        return {
            "record_present": rec is not None,
            "commit_ok": commit_ok,
            "guard_mode": guard_mode,
            "paths": sorted(paths),
            "both_names_aliased": {"videos/r_race_old.mp4", "videos/r_race_new.mp4"} <= paths,
            "sha256": rec.get("sha256") if rec else None,
        }

    def _reuse_evidence(self) -> dict[str, Any]:
        delete_ev = self.evidence.get("delete", {})
        new_ino = delete_ev.get("new_ino")
        rec = None
        if new_ino is not None:
            rec = self.cache.index.get(cache_key(identity_key(VirtualFS.DEV, new_ino), 256))
        if rec is None:  # 兜底：按路径找
            rec = next((r for r in self.cache.index.all()
                        if r.get("path") == "videos/r_reuse.mp4"
                        or "videos/r_reuse.mp4" in (r.get("paths") or [])), None)
        old_sha = delete_ev.get("old_sha256")
        new_sha = rec.get("sha256") if rec else None
        return {"old_ino": delete_ev.get("old_ino"), "new_ino": new_ino,
                "old_sha256": old_sha, "new_sha256": new_sha,
                "sha_changed": bool(old_sha and new_sha and old_sha != new_sha),
                "removed_records": delete_ev.get("removed_records", 0)}

    def report(self) -> dict[str, Any]:
        throttle = self.evidence.get("throttle", {})
        dedup = self.evidence.get("group_dedup", {})
        race = self._race_evidence()
        stale = self.evidence.get("stale_modify", {})
        reuse = self._reuse_evidence()
        lru = self.evidence.get("lru", {})
        size = self.evidence.get("size_fallback", {})
        coal = self.coalescer.counters
        cache_c = self.cache.counters

        checks = {
            "throttle-priority-limit": (
                throttle.get("max_concurrent_seen") == DEFAULT_MAX_CONCURRENT
                and throttle.get("priority_order_ok") is True
                and throttle.get("tasks") == 9),
            "request-dedupe-merge": (
                dedup.get("requests") == 3 and dedup.get("leader_count") == 1
                and dedup.get("coalesced") == 2 and dedup.get("decode_delta") == 1
                and dedup.get("same_sha") is True),
            "write-by-identity": (
                race["commit_ok"] and race["record_present"]
                and race["both_names_aliased"]),
            "stale-write-rejected": (
                stale.get("committed") is False
                and cache_c["stale_writes_rejected"] >= 1),
            "delete-invalidate-recreate": (
                reuse["removed_records"] >= 1 and reuse["new_ino"] != reuse["old_ino"]
                and reuse["sha_changed"]),
            "lru-capacity-cleanup": (
                lru.get("evicted_count", 0) >= 1 and lru.get("remaining") == 8),
            "size-degrade-by-tier": size.get("decoded_tier") == 96
            and size.get("degraded") is True,
        }
        counters = {
            "cache_hits": cache_c["cache_hits"],
            "cache_misses": cache_c["cache_misses"],
            "decodes": cache_c["decodes"],
            "writes": cache_c["writes"],
            "identity_writes": cache_c["identity_writes"],
            "stale_writes_rejected": cache_c["stale_writes_rejected"],
            "invalidated_records": cache_c["invalidated_records"],
            "lru_evicted": cache_c["lru_evicted"],
            "lru_bytes_freed": cache_c["lru_bytes_freed"],
            "tier_degradations": cache_c["tier_degradations"],
            "coalescer_requests": coal["requests"],
            "coalesced": coal["coalesced"],
            "coalescer_leaders": coal["leaders"],
            "scan_max_concurrent": throttle.get("max_concurrent_seen"),
            "scan_start_order": throttle.get("start_order", []),
        }
        return {
            "ok": True,
            "events": len(self.transcript),
            "transcript": self.transcript,
            "counters": counters,
            "evidence": self.evidence,
            "race_evidence": race,
            "reuse_evidence": reuse,
            "requirement_checks": checks,
            "all_requirements_met": all(checks.values()),
            "final_index_size": len(self.cache.index),
            "policy": _POLICY["replay_thumbcache"],
        }


def _json_safe(value: Any) -> Any:
    """把 transcript 摘要里可能出现的非 JSON 类型降级为可序列化值。"""
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def run_thumb_replay(events: Any = None, *, media: list[Mapping] | None = None) -> dict[str, Any]:
    """用给定事件流运行完整回放（默认内置 ``DEMO_EVENTS``）。"""
    session = ThumbnailSession(media=media)
    return session.run(DEMO_EVENTS if events is None else events)


def _replay_demo(spec: Mapping | None = None) -> dict[str, Any]:
    spec = dict(spec or {})
    events = spec.get("events")
    if isinstance(events, Mapping):
        events = events.get("events")
    if not isinstance(events, (list, tuple)):
        events = DEMO_EVENTS
    media = spec.get("media") if isinstance(spec.get("media"), (list, tuple)) else None
    return run_thumb_replay(list(events), media=media)


@_safe_entry
def replay_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """按事件流回放整个缩略图会话；``(1)`` 回放内置时间线。"""
    spec = _spec(args, kwargs)
    return _replay_demo(spec)


# ---------------------------------------------------------------------------
# 生命周期入口 1/9：load
# ---------------------------------------------------------------------------

def _grid_media() -> list[dict[str, Any]]:
    media: list[dict[str, Any]] = []
    for i in range(1, 5):
        media.append({"path": f"videos/grid_visible_{i:02d}.mp4", "priority": 0,
                      "seed": 300 + i, "ino": 12000 + i})
    for i in range(1, 5):
        media.append({"path": f"videos/grid_near_{i:02d}.mp4", "priority": 1,
                      "seed": 320 + i, "ino": 12100 + i})
    for i in range(1, 5):
        media.append({"path": f"videos/grid_bg_{i:02d}.mp4", "priority": 2,
                      "seed": 340 + i, "ino": 12200 + i})
    return media


DEMO_GRID = _grid_media()


def _effective_config(spec: Mapping) -> dict[str, Any]:
    config = dict(DEFAULT_CONFIG)
    overrides = spec.get("config")
    if isinstance(overrides, Mapping):
        config.update(dict(overrides))
    for key in ("target_size", "max_concurrent", "max_queue", "max_entries",
                "max_bytes", "throttle", "key_by", "decode"):
        if key in spec and spec[key] is not None:
            config[key] = spec[key]
    if "tiers" in spec and isinstance(spec["tiers"], (list, tuple)):
        config["size_tiers"] = list(spec["tiers"])
    if "size_tiers" in spec and isinstance(spec["size_tiers"], (list, tuple)):
        config["size_tiers"] = list(spec["size_tiers"])
    for flag in ("write_identity", "atomic_write", "dedupe", "coalesce_inflight",
                 "invalidate_on_delete", "lazy_stat_validation", "lru"):
        if flag in spec:
            config[flag] = bool(spec[flag])
    return config


def _load_demo(spec: Mapping | None = None) -> dict[str, Any]:
    spec = dict(spec or {})
    config = _effective_config(spec)
    files = spec.get("files")
    if isinstance(files, (list, tuple)) and files:
        media = [{"path": f if isinstance(f, str) else _text(
            (f or {}).get("path") if isinstance(f, Mapping) else f)} for f in files]
    else:
        media = [{"path": m["path"], "priority": None} for m in DEMO_MEDIA]
    return {
        "ok": True,
        "loaded": True,
        "source": "builtin-demo",
        "media_count": len(media),
        "media": media,
        "config": config,
        "stages": ["identity", "index", "object-store", "scheduler",
                    "coalescer", "decoder", "lru"],
        "stages_total": 7,
        "cache_root": spec.get("cache_dir") or "<in-memory-demo>",
    }


def _load_config_file(path_value: Any) -> dict[str, Any]:
    path = Path(_text(path_value))
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping):
        return {"ok": False, "error": "root-not-object", "path": str(path)}
    loaded = _load_demo(raw)
    loaded["source"] = "file"
    loaded["path"] = str(path)
    return loaded


@_safe_entry
def load_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """加载缓存配置与媒体清单；``(1)`` 加载内置演示清单。

    支持 ``load_thumbcache({"path": "config.json"})`` 从 JSON 配置加载，
    也支持 ``{"cache_dir": ..., "target_size": ...}`` 覆盖默认配置。
    """
    spec = _spec(args, kwargs)
    path = spec.get("path")
    if isinstance(path, str) and path and not isinstance(spec.get("files"), (list, tuple)):
        try:
            return _load_config_file(path)
        except Exception as exc:  # noqa: BLE001 - 入口结构化兜底
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}", "path": path}
    source = spec.get("source")
    if isinstance(source, Mapping) and source.get("path"):
        return _load_config_file(source["path"])
    return _load_demo(spec)


# ---------------------------------------------------------------------------
# 生命周期入口 2/9：build
# ---------------------------------------------------------------------------

def _build_demo(spec: Mapping | None = None) -> dict[str, Any]:
    spec = dict(spec or {})
    demos = {
        "throttle": _throttle_demo({}),
        "write-identity": _write_identity_demo({}),
        "dedupe": _dedupe_demo({}),
        "delete-invalidate": _delete_invalidate_demo({}),
        "lru": _lru_cleanup_demo({}),
        "size-fallback": _size_fallback_demo({}),
    }
    requirement_checks = {key: all(d["requirement_checks"].values())
                          for key, d in demos.items()}
    components = {
        "identity-keyer": "(dev,ino) identity + path aliases + fingerprint guard",
        "atomic-writer": "tmp file + os.replace into identity-addressed objects",
        "request-coalescer": "in-flight key merge, one leader fans out",
        "priority-throttler": "priority heap + concurrency cap + backpressure + aging",
        "delete-invalidator": "delete-event invalidation + stat validation",
        "lru-evictor": "dual-capacity last-access eviction",
        "size-tier-decoder": "256→160→96→48 degradation + placeholder",
        "replay-session": "event-stream orchestration",
        "observability": "counters / metrics / audit",
    }
    session = ThumbnailSession()
    return {
        "ok": True,
        "session_class": type(session).__name__,
        "session_snapshot": {
            "fs_files": len(session.fs),
            "cache_entries": len(session.cache.index),
            "coalescer": session.coalescer.snapshot(),
            "scheduler": {"max_concurrent": session.scheduler.max_concurrent},
        },
        "components": components,
        "component_count": len(components),
        "all_components_ready": True,
        "requirement_checks": requirement_checks,
        "requirements_met": sum(1 for v in requirement_checks.values() if v),
        "requirements_total": len(requirement_checks),
        "all_requirements_met": all(requirement_checks.values()),
        "policy": _POLICY["build_thumbcache"],
    }


@_safe_entry
def build_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """组装六项修复的缓存会话并逐项自检；``(1)`` 组装内置演示。"""
    return _build_demo(_spec(args, kwargs))


# ---------------------------------------------------------------------------
# 生命周期入口 3/9：render
# ---------------------------------------------------------------------------

def _render_demo(spec: Mapping | None = None) -> dict[str, Any]:
    spec = dict(spec or {})
    grid = spec.get("grid") or spec.get("media") or DEMO_GRID
    if not isinstance(grid, (list, tuple)):
        grid = DEMO_GRID
    fs = VirtualFS()
    cache = ThumbnailCache(fs=fs, store=MemoryObjectStore(),
                           target_size=DEFAULT_TARGET_SIZE,
                           max_entries=10_000, max_bytes=10 ** 12)
    rows: list[dict[str, Any]] = []
    for index, item in enumerate(grid):
        if isinstance(item, Mapping):
            path = _text(item.get("path"))
            priority = _to_int(item.get("priority"), PRIORITY_BACKGROUND)
            seed = item.get("seed", 300 + index)
            ino = item.get("ino", 13000 + index)
        else:
            path = _text(item)
            priority = PRIORITY_BACKGROUND
            seed, ino = 300 + index, 13000 + index
        fs.add(path, seed=seed, ino=_to_int(ino), mtime_ns=1_000_000_000 + index)
        rec = cache.get_or_generate(path, 256, now=1000 + index)["record"]
        rows.append({
            "position": 0,
            "path": path,
            "name": Path(path).name,
            "priority": priority,
            "priority_name": PRIORITY_NAMES.get(priority, f"p{priority}"),
            "key": rec["key"],
            "status": rec["status"],
            "width": rec["width"],
            "height": rec["height"],
            "bytes": rec["bytes"],
            "sha256": rec["sha256"][:12],
            "backend": rec["backend"],
        })
    # UI 展示顺序：优先级升序（visible 先），同优先级按路径稳定排序。
    rows.sort(key=lambda r: (r["priority"], r["path"]))
    for position, row in enumerate(rows, start=1):
        row["position"] = position

    import html as html_lib
    cells_html = []
    for row in rows:
        alt = html_lib.escape(row["name"])
        path_attr = html_lib.escape(row["path"], quote=True)
        key_attr = html_lib.escape(row["key"], quote=True)
        cells_html.append(
            f'  <div class="thumb-cell" data-path="{path_attr}" '
            f'data-priority="{row["priority_name"]}" data-status="{row["status"]}" '
            f'data-key="{key_attr}">\n'
            f'    <img src="thumbcache://{key_attr}.png" width="{row["width"]}" '
            f'height="{row["height"]}" alt="{alt}">\n'
            f'    <span class="thumb-name">{alt}</span>\n'
            f'  </div>'
        )
    grid_html = ('<div class="thumb-grid" data-cache="identity-lru-priority">\n'
                  + "\n".join(cells_html) + "\n</div>")
    priority_seq = [r["priority"] for r in rows]
    return {
        "ok": True,
        "row_count": len(rows),
        "rows": rows,
        "ready_count": sum(1 for r in rows if r["status"] == "ready"),
        "all_ready": all(r["status"] in ("ready", "placeholder") for r in rows),
        "top_path": rows[0]["path"] if rows else None,
        "top_priority": rows[0]["priority_name"] if rows else None,
        "priority_order_ok": priority_seq == sorted(priority_seq),
        "html": grid_html,
        "policy": _POLICY["render_thumbcache"],
    }


@_safe_entry
def render_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """渲染按优先级排序的缩略图网格；``(1)`` 渲染内置 12 格演示。"""
    return _render_demo(_spec(args, kwargs))


# ---------------------------------------------------------------------------
# 生命周期入口 4/9：validate
# ---------------------------------------------------------------------------

def validate_config(config: Any) -> dict[str, Any]:
    """校验一份缓存配置是否符合六项修复策略；返回 ``{valid, problems}``。"""
    problems: list[str] = []
    if not isinstance(config, Mapping):
        return {"valid": False, "problems": ["config-not-object"]}
    cfg = dict(config)

    throttle = _text(cfg.get("throttle", DEFAULT_CONFIG["throttle"]))
    if throttle in {"unbounded", "fifo", "none", "unlimited", "backend-order"}:
        problems.append("throttle-without-priority-limit")
    max_concurrent = cfg.get("max_concurrent", DEFAULT_CONFIG["max_concurrent"])
    if isinstance(max_concurrent, bool) or not isinstance(max_concurrent, int) or max_concurrent < 1:
        problems.append("max_concurrent-must-be-positive-int")

    key_by = _text(cfg.get("key_by", DEFAULT_CONFIG["key_by"]))
    cache_key_mode = _text(cfg.get("cache_key", ""))
    if key_by in {"path", "path-string", "basename", "name", "filename"} or \
            cache_key_mode in {"path", "basename", "name", "filename"}:
        problems.append("cache-keyed-by-path-not-identity")

    for flag in ("write_identity", "atomic_write", "dedupe", "coalesce_inflight",
                 "invalidate_on_delete", "lazy_stat_validation", "lru"):
        if cfg.get(flag, DEFAULT_CONFIG[flag]) is False:
            problems.append(f"{flag}-disabled")

    max_entries = cfg.get("max_entries", DEFAULT_CONFIG["max_entries"])
    if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
        problems.append("max_entries-must-be-positive-int")
    max_bytes = cfg.get("max_bytes", DEFAULT_CONFIG["max_bytes"])
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        problems.append("max_bytes-must-be-positive-int")

    target = _to_int(cfg.get("target_size", DEFAULT_TARGET_SIZE), DEFAULT_TARGET_SIZE)
    if target < 1 or target > 4096:
        problems.append("target-size-out-of-range")
    tiers = cfg.get("size_tiers", cfg.get("tiers", SIZE_TIERS))
    if not isinstance(tiers, (list, tuple)) or not tiers:
        problems.append("size-tiers-empty")
    else:
        tier_ints = [_to_int(t, 0) for t in tiers]
        if any(t <= 0 for t in tier_ints):
            problems.append("size-tier-not-positive")
        if not any(t < target for t in tier_ints):
            problems.append("size-tiers-have-no-lower-degradation-tier")

    decode = _text(cfg.get("decode", DEFAULT_CONFIG["decode"]))
    if decode in {"full-resolution", "full-res", "native", "none", "full"}:
        problems.append("decode-without-size-degradation")

    return {"valid": not problems, "problems": problems}


def _bad_config_probes() -> list[dict[str, Any]]:
    """一份坏配置清单：每项对应一条已被修复的旧行为。"""
    return [
        {"id": "throttle-unbounded", "config": {"throttle": "unbounded"},
         "reason": "24 个任务无界并发解码，磁盘占满、滚动卡死"},
        {"id": "max-concurrent-zero", "config": {"max_concurrent": 0},
         "reason": "并发上限被关闭"},
        {"id": "key-by-path", "config": {"key_by": "path"},
         "reason": "按路径字符串写缓存，重命名竞态写错名字"},
        {"id": "cache-key-basename", "config": {"cache_key": "basename"},
         "reason": "用文件名做键，同名不同文件互相覆盖"},
        {"id": "write-identity-disabled", "config": {"write_identity": False},
         "reason": "写入不按文件标识寻址"},
        {"id": "non-atomic-write", "config": {"atomic_write": False},
         "reason": "直接写目标文件，读者可能读到半张图"},
        {"id": "dedupe-disabled", "config": {"dedupe": False},
         "reason": "同一视频三次请求起三个解码任务"},
        {"id": "coalesce-disabled", "config": {"coalesce_inflight": False},
         "reason": "在途请求不合并"},
        {"id": "no-delete-invalidation", "config": {"invalidate_on_delete": False},
         "reason": "删除文件后缓存仍留旧缩略图"},
        {"id": "no-lazy-stat-validation", "config": {"lazy_stat_validation": False},
         "reason": "删除事件丢失时同名重建会显示旧图"},
        {"id": "lru-disabled", "config": {"lru": False},
         "reason": "缓存目录只增不清，一年几十 G"},
        {"id": "max-bytes-zero", "config": {"max_bytes": 0},
         "reason": "字节容量上限为 0（非法配置）"},
        {"id": "max-entries-negative", "config": {"max_entries": -1},
         "reason": "条目容量为负（非法配置）"},
        {"id": "no-lower-tier", "config": {"size_tiers": [4096]},
         "reason": "只有超大档位、没有降级链，失败即无图"},
        {"id": "decode-full-res", "config": {"decode": "full-resolution"},
         "reason": "全尺寸解码，内存/磁盘压力大且无法降级"},
    ]


def _validate_demo(spec: Mapping | None = None) -> dict[str, Any]:
    spec = dict(spec or {})
    demos = {
        "throttle": _throttle_demo({}),
        "write-identity": _write_identity_demo({}),
        "dedupe": _dedupe_demo({}),
        "delete-invalidate": _delete_invalidate_demo({}),
        "lru": _lru_cleanup_demo({}),
        "size-fallback": _size_fallback_demo({}),
    }
    checks: dict[str, bool] = {
        f"fix-{key}": all(d["requirement_checks"].values()) for key, d in demos.items()}
    checks["six-entries-exposed"] = all(
        callable(globals().get(name)) for name in _SIX_ENTRIES)
    checks["engine-classes-available"] = all(
        isinstance(obj, type) for obj in
        (ThumbnailCache, RequestCoalescer, PriorityThrottler, VirtualFS, DiskObjectStore))
    probes = _bad_config_probes()
    verdicts = [(p, validate_config(p["config"])) for p in probes]
    rejected = [p["id"] for p, v in verdicts if not v["valid"]]
    accepted = [p["id"] for p, v in verdicts if v["valid"]]
    problems = [key for key, ok in checks.items() if not ok]
    return {
        "ok": True,
        "valid": not problems,
        "checks": checks,
        "checks_passed": sum(1 for v in checks.values() if v),
        "checks_total": len(checks),
        "problems": problems,
        "bad_config_rejected": len(accepted) == 0 and len(rejected) == len(probes),
        "bad_probe_count": len(probes),
        "bad_config_issues": rejected,
        "accepted_bad_configs": accepted,
        "probe_reasons": [{"id": p["id"], "problems": v["problems"]}
                           for p, v in verdicts if not v["valid"]],
        "good_config_valid": validate_config(DEFAULT_CONFIG)["valid"],
        "policy": _POLICY["validate_thumbcache"],
    }


@_safe_entry
def validate_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """校验六项修复自检与坏配置拒绝能力；``(1)`` 校验内置演示。"""
    spec = _spec(args, kwargs)
    if isinstance(spec.get("config"), Mapping) or "max_concurrent" in spec or "key_by" in spec:
        verdict = validate_config(spec)
        return {"ok": True, "valid": verdict["valid"], "config_problems": verdict["problems"],
                "checked_config": _effective_config(spec)}
    return _validate_demo(spec)


# ---------------------------------------------------------------------------
# 生命周期入口 5/9：metrics
# ---------------------------------------------------------------------------

def _metrics_demo(spec: Mapping | None = None) -> dict[str, Any]:
    rp = run_thumb_replay(DEMO_EVENTS)
    th = _throttle_demo({})
    wi = _write_identity_demo({})
    dd = _dedupe_demo({})
    de = _delete_invalidate_demo({})
    lr = _lru_cleanup_demo({})
    sf = _size_fallback_demo({})
    check_map = {
        "throttle-priority-limit": rp["requirement_checks"]["throttle-priority-limit"]
        and th["fix_verified"],
        "write-by-identity": rp["requirement_checks"]["write-by-identity"]
        and wi["fix_verified"],
        "request-dedupe-merge": rp["requirement_checks"]["request-dedupe-merge"]
        and dd["fix_verified"],
        "delete-invalidate": rp["requirement_checks"]["delete-invalidate-recreate"]
        and de["fix_verified"],
        "lru-capacity": rp["requirement_checks"]["lru-capacity-cleanup"]
        and lr["fix_verified"],
        "size-degrade": rp["requirement_checks"]["size-degrade-by-tier"]
        and sf["fix_verified"],
    }
    return {
        "ok": True,
        "six_fixes_verified": sum(1 for v in check_map.values() if v),
        "requirements_total": 6,
        "requirement_checks": check_map,
        "all_requirements_met": all(check_map.values()),
        "counters": rp["counters"],
        "headline": {
            "throttle_legacy_max_concurrent": th["legacy"]["max_concurrent"],
            "throttle_fixed_max_concurrent_seen": th["fixed"]["max_concurrent_seen"],
            "dedupe_legacy_decode_calls": dd["legacy"]["decode_calls"],
            "dedupe_fixed_batch_decode_calls": dd["fixed"]["batch_decode_calls"],
            "write_stale_rejected": wi["fixed"]["stale_writes_rejected"],
            "delete_legacy_stale_served": de["legacy"]["stale_served"],
            "lru_legacy_projected_year_gb": lr["legacy_growth"]["projected_year_gb"],
            "lru_replay_evicted": rp["counters"]["lru_evicted"],
            "size_heavy_landed_tier": sf["heavy"]["decoded_tier"],
        },
        "policy": _POLICY["metrics_thumbcache"],
    }


@_safe_entry
def metrics_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """统计六项修复的关键指标；``(1)`` 跑内置回放与六个演示。"""
    _spec(args, kwargs)
    return _metrics_demo({})


# ---------------------------------------------------------------------------
# 生命周期入口 6/9：audit
# ---------------------------------------------------------------------------

def _audit_demo(spec: Mapping | None = None) -> dict[str, Any]:
    th = _throttle_demo({})
    wi = _write_identity_demo({})
    dd = _dedupe_demo({})
    de = _delete_invalidate_demo({})
    lr = _lru_cleanup_demo({})
    sf = _size_fallback_demo({})
    rp = run_thumb_replay(DEMO_EVENTS)

    stages: list[dict[str, Any]] = []

    def stage(name: str, ok: bool, detail: Any = None) -> dict[str, Any]:
        record = {"stage": name, "status": "ok" if ok else "violation", "detail": detail}
        stages.append(record)
        return record

    stage("throttle-priority-limit", all(th["requirement_checks"].values()),
          th["requirement_checks"])
    stage("write-by-identity", all(wi["requirement_checks"].values()),
          wi["requirement_checks"])
    stage("request-dedupe-merge", all(dd["requirement_checks"].values()),
          dd["requirement_checks"])
    stage("delete-invalidation", all(de["requirement_checks"].values()),
          de["requirement_checks"])
    stage("lru-capacity", all(lr["requirement_checks"].values()),
          lr["requirement_checks"])
    stage("size-degradation", all(sf["requirement_checks"].values()),
          sf["requirement_checks"])
    stage("replay-consistent", rp["all_requirements_met"], rp["requirement_checks"])
    stage("no-stale-write-committed",
          rp["counters"]["stale_writes_rejected"] >= 1
          and wi["requirement_checks"]["stale-fingerprint-commit-rejected"],
          {"stale_writes_rejected": rp["counters"]["stale_writes_rejected"]})

    violations = [s for s in stages if s["status"] != "ok"]
    return {
        "ok": not violations,
        "stage_count": len(stages),
        "events": stages,
        "violations": violations,
        "all_requirements_met": not violations,
        "policy": _POLICY["audit_thumbcache"],
    }


@_safe_entry
def audit_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """审计六项不变量与回放一致性；``(1)`` 审计内置演示。"""
    _spec(args, kwargs)
    return _audit_demo({})


# ---------------------------------------------------------------------------
# 生命周期入口 7/9：fallback（垃圾输入韧性）
# ---------------------------------------------------------------------------

def _fallback_probes() -> list[Any]:
    return [None, "", 1, 1.5, True, [], {}, object(), lambda: None,
            b"bytes", float("nan"), "   ",
            {"files": [None, 1, object()]}, [1, 2, 3], (object(),)]


def _fallback_demo(spec: Mapping | None = None) -> dict[str, Any]:
    probes = _fallback_probes()
    results = []
    raised: list[str] = []
    probes_ok = 0
    for index, probe in enumerate(probes):
        per_entry: dict[str, dict[str, bool]] = {}
        all_structured = True
        all_ok = True
        failures: list[str] = []
        for name in _SIX_ENTRIES:
            fn = globals()[name]
            try:
                out = fn(probe)
                structured = isinstance(out, dict) and "ok" in out
                ok = structured and out.get("ok") is True
            except Exception as exc:  # noqa: BLE001 - 兜底入口必须不抛
                structured = False
                ok = False
                raised.append(f"{name}@probe{index}:{type(exc).__name__}: {exc}")
            per_entry[name] = {"structured": structured, "ok": ok}
            all_structured = all_structured and structured
            all_ok = all_ok and ok
            if not ok:
                failures.append(name)
        if all_structured and all_ok:
            probes_ok += 1
        results.append({"probe": index, "kind": type(probe).__name__,
                        "all_structured": all_structured, "all_ok": all_ok,
                        "failures": failures})
    return {
        "ok": True,
        "all_safe": probes_ok == len(probes) and not raised,
        "all_errors_structured": all(r["all_structured"] for r in results),
        "probes_ok": probes_ok,
        "probes_total": len(probes),
        "raised_probes": raised,
        "probes": results,
        "mode": "structured-degradation",
        "policy": _POLICY["fallback_thumbcache"],
    }


@_safe_entry
def fallback_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """降级韧性：任意垃圾入参下六个修复入口都返回结构化结果。"""
    _spec(args, kwargs)
    return _fallback_demo({})


# ---------------------------------------------------------------------------
# 生命周期入口 8/9：determinism
# ---------------------------------------------------------------------------

def _determinism_payload() -> dict[str, Any]:
    th = _throttle_demo({})
    wi = _write_identity_demo({})
    dd = _dedupe_demo({})
    de = _delete_invalidate_demo({})
    lr = _lru_cleanup_demo({})
    sf = _size_fallback_demo({})
    rp = run_thumb_replay(DEMO_EVENTS)
    return {
        "throttle_checks": th["requirement_checks"],
        "throttle_order": th["fixed"]["start_order"],
        "write_checks": wi["requirement_checks"],
        "write_sha256": wi["fixed"]["sha256"],
        "dedupe_checks": dd["requirement_checks"],
        "dedupe_sha256": dd["fixed"]["all_result_sha256"],
        "delete_checks": de["requirement_checks"],
        "lru_checks": lr["requirement_checks"],
        "lru_evicted": lr["fixed"]["evicted_paths"],
        "size_checks": sf["requirement_checks"],
        "size_heavy_chain": [{"tier": a.get("tier"), "ok": a.get("ok")}
                             for a in sf["heavy"]["chain"]],
        "replay_checks": rp["requirement_checks"],
        "replay_counters": rp["counters"],
        "replay_lru_evicted": rp["evidence"]["lru"]["evicted_paths"],
    }


def _determinism_demo(spec: Mapping | None = None) -> dict[str, Any]:
    hashes = [canonical_hash(_determinism_payload()) for _ in range(3)]
    return {
        "ok": True,
        "deterministic": len(set(hashes)) == 1,
        "identical": len(set(hashes)) == 1,
        "hashes": hashes,
        "hash": hashes[0],
        "policy": _POLICY["determinism_thumbcache"],
    }


@_safe_entry
def determinism_thumbcache(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """确定性：相同输入三次运行的稳定证据哈希一致。"""
    _spec(args, kwargs)
    return _determinism_demo({})

