# pairwise-thumb-cache-invalidate

## 领域

应用开发

## 主题

缩略图缓存与失效

## 说明

任务按优先级限流、写入按文件标识、请求按去重合并、缓存按删除失效、
容量按 LRU 清理、解码按尺寸降级。

## 目录

- `desktop/__init__.py`
- `desktop/thumbcache.py`：15 个公开入口（6 个修复入口 + 9 个生命周期入口）
  与可复用引擎（`ThumbnailCache` / `RequestCoalescer` /
  `PriorityThrottler` / `ThrottledExecutor` / `VirtualFS` / `RealFS` /
  `DiskObjectStore` / `CacheIndex` / `decode_thumbnail` 等）
- `tests/test_thumbcache.py`：15 个契约参数化用例（`f(1)` 非空）
- `tests/test_thumbcache_behavior.py`：六项修复的真实行为断言
  （含真实文件系统、PIL/cv2 后端、线程合并与优先级线程池）
- `behavior_check.py`：不依赖 pytest 的独立行为自检脚本（纯标准库）
- `conftest.py`：把仓库根目录加入 `sys.path`

## 修复语义

1. 任务按优先级限流 `thc_task_throttle`
   滚动到含大量视频的目录时，任务分 `visible / near / background`
   三级，经优先级堆调度；并发数封顶（演示中 24 个视频的并发峰值
   24→2），每 tick 启动数受限，准入有边界（满员拒绝背压），高优先级
   可抢占低优先级**排队中**任务，等待老化防止后台饥饿。

2. 写入按文件标识 `thc_write_identity`
   缓存对象按 `(dev, ino)` 寻址（`objects/<dev>/<ino>/...png`），
   路径只是可变别名；写入走 `tmp + os.replace` 原子提交。任务入队时
   捕获 `WriteToken`（标识 + `(mtime_ns, size)` 指纹），提交前守卫：
   重命名不改标识仍命中；解码期间同 inode 文件被改写导致指纹变化的
   旧结果以 `stale-fingerprint` 拒绝，绝不覆盖新结果。

3. 请求按去重合并 `thc_request_dedupe`
   同一 `(文件标识, 档位)` 的并发请求由 `RequestCoalescer` 合并：
   第一个请求是 leader 执行一次解码/写入，其余 follower 共享同一个
   `ResultBox`。演示中同一视频三次请求只解码 1 次、只写 1 次，三个
   调用者拿到同一哈希；不同档位仍是不同键。

4. 缓存按删除失效 `thc_delete_invalidate`
   删除事件经 `on_path_deleted` 按路径别名/文件标识清掉该标识的全部
   档位记录与对象；查找时再用 `stat` 的 `(dev, ino, mtime_ns, size)`
   校验，发现路径别名指向旧标识（删除事件丢失、同名重建）时懒失效
   旧标识记录。删除后同名新文件（新 inode 或新指纹）不会显示旧图。

5. 容量按 LRU 清理 `thc_lru_cleanup`
   索引记录 `last_access / access_count`，写入后按 `max_entries` 与
   `max_bytes` 双容量执行 LRU 淘汰（最久未访问先删，对象与索引一起
   清），索引原子持久化、重启后 LRU 状态延续。旧实现一年无清理的
   投影约 54.75 GB；默认容量封顶 256 MiB。

6. 解码按尺寸降级 `thc_size_fallback`
   解码按长边尺寸链 `256 → 160 → 96 → 48` 逐级尝试；高档位失败
   （损坏/内存压力/后端缺失）自动降档并记录完整尝试链，输出长边永不
   超过目标；全部失败时产出确定性结构化占位 PNG 并计数。真实后端
   惰性使用 PIL（图片）与 cv2（视频取 10% 处帧并降采样），核心演示
   与自检只依赖标准库的确定性合成解码器。

九个生命周期入口：`load_thumbcache`（配置/清单/JSON 配置文件）、
`build_thumbcache`（组装九组件并逐项自检）、`render_thumbcache`
（按优先级排序的网格 HTML/行数据）、`validate_thumbcache`
（八项检查 + 15 个坏配置拒绝 + `validate_config`）、
`metrics_thumbcache`（六项计数与关键指标）、`audit_thumbcache`
（8 个审计阶段）、`fallback_thumbcache`（15 种垃圾探针 × 六入口
结构化不抛）、`determinism_thumbcache`（三次稳定哈希一致）、
`replay_thumbcache`（22 个事件的端到端时间线，七项不变量全绿）。

## 运行

```bash
python -m pytest -q
python3 -I behavior_check.py
```

初始状态：15 个契约用例全部失败（函数均抛 `NotImplementedError`）。
当前状态：`pytest` 68 个用例全部通过；`python3 -I behavior_check.py`
66 项自检全部 `PASS`（`ALL PASS`，退出码 0）。
