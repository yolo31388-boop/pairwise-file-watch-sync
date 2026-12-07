# pairwise-file-watch-sync

## 领域

应用开发

## 主题

文件监听与外部改动同步

## 说明

变更按比对、占用按重试、刷新按节流。

## 目录

- `desktop/__init__.py`
- `desktop/filewatch.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_filewatch.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
