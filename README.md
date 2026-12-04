# pairwise-thumb-cache-invalidate

## 领域

应用开发

## 主题

缩略图缓存与失效

## 说明

任务按优先级限流、写入按文件标识、缓存按LRU清理。

## 目录

- `desktop/__init__.py`
- `desktop/thumbcache.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_thumbcache.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
