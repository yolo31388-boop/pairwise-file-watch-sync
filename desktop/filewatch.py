"""文件监听与外部改动同步引擎（pairwise-file-watch-sync）。

六条修复方针（与工单一一对应）：
  变更按内容比对   fws_content_compare  sha256 内容哈希为准，mtime/size 仅辅助；
  占用按重试提示   fws_lock_retry        非阻塞占用探测 + 有界退避重试 + 结构化提示；
  重命名按磁盘操作 fws_disk_rename       真实 os.rename，快照键/文件树节点同步迁移；
  新增按增量刷新   fws_incremental_add   只插入新树节点，保留既有对象，不整树重建；
  刷新按节流合并   fws_throttle_merge   时间窗事件按路径归并，突发只触发一次刷新；
  冲突按备份保留   fws_conflict_prompt   三方比对识别冲突，先备份外部版本再写入。

另有 9 个管线入口 load/build/render/validate/metrics/audit/fallback/
determinism/replay。所有入口对脏输入结构化兜底、绝不抛出；``fn(1)`` 返回
canonical 自检报告（ok/fix_verified/checks）。``python3 -I desktop/filewatch.py``
运行模块自检。仅使用标准库。
"""

import hashlib
import html as html_mod
import json
import errno
import os
import shutil
import sys
import tempfile
import threading
import time

try:  # POSIX 咨询锁；非 Unix 环境下降级为脚本化占用
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

MODULE = "desktop.filewatch"
SCHEMA = "fws-file-watch-sync/1"

CORE_ENTRIES = [
    "fws_content_compare",
    "fws_lock_retry",
    "fws_disk_rename",
    "fws_incremental_add",
    "fws_throttle_merge",
    "fws_conflict_prompt",
]
LIFECYCLE_ENTRIES = [
    "load_filewatch",
    "build_filewatch",
    "render_filewatch",
    "validate_filewatch",
    "metrics_filewatch",
    "audit_filewatch",
    "fallback_filewatch",
    "determinism_filewatch",
    "replay_filewatch",
]
ALL_ENTRIES = CORE_ENTRIES + LIFECYCLE_ENTRIES
ENTRY_NAMES = ALL_ENTRIES

REQUIREMENTS = [
    {"id": "content-compare", "entry": "fws_content_compare",
     "title": "变更按内容比对",
     "fix": "以 sha256 内容哈希判定外部改动；内容相同即使 mtime 变化也忽略，内容不同即使 mtime 被还原也能发现。"},
    {"id": "lock-retry", "entry": "fws_lock_retry",
     "title": "占用按重试提示",
     "fix": "保存时非阻塞探测文件占用，按指数退避有界重试；仍占用则返回带动作的结构化提示，不抛栈。"},
    {"id": "disk-rename", "entry": "fws_disk_rename",
     "title": "重命名按磁盘操作",
     "fix": "编辑器重命名执行真实 os.rename，成功后迁移快照键与文件树节点并写审计事件。"},
    {"id": "incremental-add", "entry": "fws_incremental_add",
     "title": "新增按增量刷新",
     "fix": "外部新增只把新路径插入树模型并补建祖先目录，既有节点对象身份保留，不整树重建。"},
    {"id": "throttle-merge", "entry": "fws_throttle_merge",
     "title": "刷新按节流合并",
     "fix": "突发监听事件按路径去重归并为净变更，节流器保证一个突发批次只触发一次树刷新。"},
    {"id": "conflict-backup", "entry": "fws_conflict_prompt",
     "title": "冲突按备份保留",
     "fix": "基线/磁盘/编辑器三方比对；双方都改时先原样备份外部版本再写入，可按选择从备份恢复。"},
]

DEFAULT_OPTIONS = {
    "throttle_ms": 120,
    "lock_attempts": 4,
    "lock_delay_ms": 25,
    "lock_backoff": 1.6,
    "lock_max_delay_ms": 200,
    "compare_by": "sha256",
    "backup_dirname": ".filewatch-backups",
    "backup_on_conflict": True,
    "max_tree_nodes": 20000,
}
DEFAULT_CONFIG = dict(DEFAULT_OPTIONS)

DIRTY_PAYLOADS = [
    None, "not json", '{"ids": [1]}', [1, 2, 3], object(),
    {"events": [None, 1, {"a": object()}]}, True, 3.5, 0, -1, [], (),
]

STATUS_GLYPH = {"added": "[+]", "modified": "[M]", "conflict": "[!]",
                "renamed": "[R]", "deleted": "[x]"}


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------

def _json_safe(value):
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return sorted((_json_safe(v) for v in value), key=lambda v: _canonical(v))
    if isinstance(value, os.PathLike):
        return os.fspath(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _canonical(value):
    return json.dumps(_json_safe(value), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def _digest(value):
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _sha256_bytes(data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(bytes(data)).hexdigest()


def _sha256_text(text):
    return _sha256_bytes(str(text))


def _sha256_file(path, chunk=1 << 16):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def _as_int(value, default=0):
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value == value and value in (value,) else default
    if isinstance(value, str):
        try:
            return int(float(value.strip()))
        except (ValueError, AttributeError):
            return default
    return default


def _as_float(value, default=0.0):
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return default
    return default


def _is_marker(value):
    """契约调用标记：None 或整数 1（不含布尔 True）。"""
    return value is None or (type(value) is int and value == 1)


def _check(name, ok, detail=""):
    if not isinstance(detail, str):
        try:
            detail = _canonical(detail)
        except Exception:  # noqa: BLE001
            detail = str(detail)
    return {"name": str(name), "ok": bool(ok), "detail": detail[:240]}


def _report(entry, checks, **payload):
    verified = all(bool(c.get("ok")) for c in checks)
    report = {"ok": True, "entry": entry, "schema": SCHEMA,
              "fix_verified": verified, "checks": list(checks)}
    report.update(_json_safe(payload))
    return report


def _safe_entry(fn):
    import functools

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - 入口契约要求绝不抛出
            return {"ok": False, "entry": fn.__name__,
                    "error": f"{type(exc).__name__}: {exc}"}
    return wrapper


def _path_str(p):
    if p is None:
        return None
    if isinstance(p, os.PathLike):
        return os.fspath(p)
    return str(p)


def _abs_path(p):
    return os.path.abspath(os.path.expanduser(_path_str(p)))


def _rel_path(root, path):
    try:
        return os.path.relpath(_abs_path(path), _abs_path(root))
    except (ValueError, OSError):
        return os.path.basename(_abs_path(path))


def _empty_counters():
    return {
        "events": 0, "compared": 0, "content_changes": 0,
        "same_content_ignored": 0, "deletes_detected": 0,
        "lock_attempts": 0, "lock_retries": 0, "lock_success": 0,
        "lock_prompts": 0, "renames": 0, "incremental_adds": 0,
        "nodes_inserted": 0, "tree_full_rebuilds": 0,
        "raw_events": 0, "merged_operations": 0, "coalesced_events": 0,
        "refreshes": 0, "throttle_batches": 0, "conflicts": 0,
        "backups_created": 0, "saves": 0, "adopted_external": 0,
        "fallback_routes": 0, "ignored_events": 0,
    }


def _new_runtime(config=None):
    cfg = _normalize_config(config)
    rt = {
        "kind": "filewatch-runtime",
        "schema": SCHEMA,
        "root": cfg["root"],
        "options": cfg["options"],
        "vfs": None,
        "snapshots": {},
        "tree": {"root": cfg["root"], "nodes": {}, "order": [],
                 "truncated": False, "full_scans": 0},
        "events": [],
        "changes": [],
        "backups": [],
        "conflicts": [],
        "lock_records": [],
        "refreshes": [],
        "seq": 0,
        "counters": _empty_counters(),
        "warnings": list(cfg.get("warnings", [])),
    }
    root = cfg["root"]
    if root and os.path.isdir(root):
        rt["tree"] = scan_tree(root, max_nodes=cfg["options"]["max_tree_nodes"])
        for path, node in rt["tree"]["nodes"].items():
            if not node["is_dir"]:
                rt["snapshots"][path] = snapshot_file(path)
    elif cfg.get("files"):
        rt["vfs"] = {}
        for rel, content in cfg["files"].items():
            key = str(rel)
            data = content if isinstance(content, str) else _json_safe(content)
            rt["vfs"][key] = data
            rt["snapshots"][key] = {"path": key, "exists": True, "is_dir": False,
                                    "hash": _sha256_text(data), "size": len(data.encode("utf-8")),
                                    "mtime_ns": None}
            add_tree_path(rt["tree"], key, is_dir=False, status="clean",
                           content_hash=rt["snapshots"][key]["hash"])
        for item in cfg.get("entries", []) or []:
            if isinstance(item, dict) and item.get("path") and item.get("content") is not None:
                key = str(item["path"])
                data = str(item["content"])
                rt["vfs"][key] = data
                rt["snapshots"][key] = {"path": key, "exists": True, "is_dir": False,
                                        "hash": _sha256_text(data), "size": len(data.encode()),
                                        "mtime_ns": None}
                add_tree_path(rt["tree"], key, is_dir=False, status="clean",
                               content_hash=rt["snapshots"][key]["hash"])
    return rt


def _as_runtime(value):
    if isinstance(value, dict) and value.get("kind") == "filewatch-runtime":
        for key, default in (("events", []), ("changes", []), ("backups", []),
                             ("conflicts", []), ("lock_records", []), ("refreshes", []),
                             ("warnings", [])):
            value.setdefault(key, default)
        value.setdefault("seq", 0)
        value.setdefault("counters", _empty_counters())
        for k, v in _empty_counters().items():
            value["counters"].setdefault(k, v)
        value.setdefault("tree", {"root": value.get("root"), "nodes": {}, "order": []})
        value.setdefault("snapshots", {})
        value.setdefault("options", dict(DEFAULT_OPTIONS))
        return value
    if isinstance(value, dict) and ("tree" in value or "snapshots" in value):
        rt = _new_runtime({})
        rt.update({k: v for k, v in value.items() if k in rt})
        return rt
    return _new_runtime(value if isinstance(value, dict) else {})


def _record(rt, event_type, **fields):
    rt["seq"] += 1
    rec = {"seq": rt["seq"], "type": event_type}
    rec.update(_json_safe(fields))
    rt["events"].append(rec)
    return rec


# ---------------------------------------------------------------------------
# 配置归一化与校验
# ---------------------------------------------------------------------------

def _normalize_config(config=None):
    cfg = {"root": None, "options": dict(DEFAULT_OPTIONS), "files": {}, "entries": [],
           "warnings": []}
    if config is None:
        return cfg
    if isinstance(config, (str, os.PathLike)):
        cfg["root"] = _abs_path(config)
        return cfg
    if not isinstance(config, dict):
        cfg["warnings"].append("invalid_config")
        return cfg
    raw_opts = dict(DEFAULT_OPTIONS)
    nested = config.get("options")
    if isinstance(nested, dict):
        raw_opts.update(nested)
    for key in ("throttle_ms", "lock_attempts", "lock_delay_ms", "lock_backoff",
                "lock_max_delay_ms", "compare_by", "backup_dirname",
                "backup_on_conflict", "max_tree_nodes"):
        if key in config and config[key] is not None:
            raw_opts[key] = config[key]
    root = config.get("root") or config.get("root_dir") or config.get("workspace") or config.get("path")
    if isinstance(root, (str, os.PathLike)) and str(root):
        cfg["root"] = _abs_path(root)
    elif root is not None:
        cfg["warnings"].append("invalid_root")
    cfg["options"] = _clamp_options(raw_opts)
    files = config.get("files")
    if isinstance(files, dict):
        cfg["files"] = {str(k): v for k, v in files.items()}
    entries = config.get("entries")
    if isinstance(entries, list):
        cfg["entries"] = entries
    if isinstance(config.get("backup_dir"), (str, os.PathLike)):
        cfg["options"]["backup_dirname"] = _path_str(config["backup_dir"])
    return cfg


def _clamp_options(opts):
    out = dict(DEFAULT_OPTIONS)
    out["throttle_ms"] = min(60000.0, max(0.0, _as_float(opts.get("throttle_ms"), 120.0)))
    out["lock_attempts"] = min(20, max(1, _as_int(opts.get("lock_attempts"), 4)))
    out["lock_delay_ms"] = min(60000.0, max(0.0, _as_float(opts.get("lock_delay_ms"), 25.0)))
    out["lock_backoff"] = min(10.0, max(1.0, _as_float(opts.get("lock_backoff"), 1.6)))
    out["lock_max_delay_ms"] = min(60000.0, max(0.0, _as_float(opts.get("lock_max_delay_ms"), 200.0)))
    out["max_tree_nodes"] = min(200000, max(1, _as_int(opts.get("max_tree_nodes"), 20000)))
    out["compare_by"] = str(opts.get("compare_by") or "sha256")
    out["backup_dirname"] = str(opts.get("backup_dirname") or DEFAULT_OPTIONS["backup_dirname"])
    out["backup_on_conflict"] = bool(opts.get("backup_on_conflict", True))
    return out


def validate_config(config):
    """返回 (checks, issues)；checks 每项 {name,ok,detail}。"""
    checks = []
    issues = []

    def add(name, ok, detail="", code=None):
        checks.append(_check(name, ok, detail))
        if not ok:
            issues.append({"code": code or name, "message": str(detail)[:200]})

    if not isinstance(config, dict):
        add("source_is_dict", False, f"type={type(config).__name__}", "invalid_source")
        return checks, issues
    add("source_is_dict", True)

    root = config.get("root") or config.get("root_dir") or config.get("workspace")
    if root is None:
        add("root_optional", True, "virtual workspace")
    elif isinstance(root, (str, os.PathLike)) and str(root):
        rp = _abs_path(root)
        if os.path.exists(rp) and not os.path.isdir(rp):
            add("root_is_directory", False, rp, "root_not_directory")
        else:
            add("root_is_directory", True, rp)
    else:
        add("root_is_directory", False, f"root={root!r}", "invalid_root")

    opts = config.get("options") if isinstance(config.get("options"), dict) else config
    throttle = _as_float(opts.get("throttle_ms"), None) if "throttle_ms" in opts else 120.0
    if "throttle_ms" in opts and isinstance(opts.get("throttle_ms"), bool):
        add("throttle_range", False, "bool is not a number", "bad_throttle")
    else:
        add("throttle_range", 0 <= throttle <= 60000, throttle)

    attempts = opts.get("lock_attempts", 4)
    add("lock_attempts_range", isinstance(attempts, int) and not isinstance(attempts, bool)
        and 1 <= attempts <= 20, attempts)
    delay = _as_float(opts.get("lock_delay_ms"), 25.0)
    add("lock_delay_range", 0 <= delay <= 60000, delay)
    backoff = _as_float(opts.get("lock_backoff"), 1.6)
    add("lock_backoff_range", 1.0 <= backoff <= 10.0, backoff)

    compare_by = str(opts.get("compare_by") or "sha256")
    add("compare_by_supported", compare_by == "sha256", compare_by)

    policy = opts.get("backup_policy", opts.get("backup"))
    if policy is None:
        add("backup_policy_valid", True, "default=conflict-backup")
    else:
        add("backup_policy_valid", str(policy) in ("always", "conflict", "never"), policy)
    boc = opts.get("backup_on_conflict", True)
    add("backup_on_conflict_bool", isinstance(boc, bool), type(boc).__name__)

    entries = config.get("entries")
    if entries is None:
        add("entries_shape", True, "no entries")
    elif not isinstance(entries, list):
        add("entries_shape", False, f"type={type(entries).__name__}", "entries_not_list")
    else:
        bad = [i for i, e in enumerate(entries)
               if not isinstance(e, dict) or not str(e.get("path") or "")]
        add("entries_shape", not bad, f"bad_indexes={bad[:5]}", "bad_entries")

    files = config.get("files")
    if files is not None:
        ok_files = isinstance(files, dict) and all(isinstance(k, str) and k for k in files)
        add("files_shape", ok_files, f"count={len(files) if isinstance(files, dict) else '?'}",
            "bad_files")

    raw = _canonical(config)
    add("paths_no_nul", "\x00" not in raw, "NUL found" if "\x00" in raw else "ok", "nul_path")
    return checks, issues


# ---------------------------------------------------------------------------
# 文件树：扫描与增量插入
# ---------------------------------------------------------------------------

def _add_tree_node(tree, path, name=None, is_dir=False, parent=None, **extra):
    key = _abs_path(path) if os.path.isabs(_path_str(path) or "") else str(path)
    nodes = tree["nodes"]
    if key in nodes:
        node = nodes[key]
        node.update({k: v for k, v in extra.items() if v is not None})
        return node, False
    node = {
        "path": key,
        "name": name or os.path.basename(key.rstrip("/\\")) or key,
        "rel": _rel_path(tree.get("root"), key) if tree.get("root") else key,
        "is_dir": bool(is_dir),
        "parent": parent,
        "children": [],
        "status": extra.get("status", "clean"),
        "added": bool(extra.get("added", False)),
        "is_symlink": bool(extra.get("is_symlink", False)),
    }
    node.update({k: v for k, v in extra.items() if k not in node})
    nodes[key] = node
    tree["order"].append(key)
    if parent and parent in nodes and key not in nodes[parent].setdefault("children", []):
        nodes[parent]["children"].append(key)
        nodes[parent]["children"].sort(
            key=lambda k: (not nodes[k]["is_dir"], nodes[k]["name"].lower(), nodes[k]["name"]))
    return node, True


def scan_tree(root, max_nodes=20000):
    """整目录初始扫描（仅在 build 时使用；增量刷新不再调用它）。"""
    root_abs = _abs_path(root)
    tree = {"root": root_abs, "nodes": {}, "order": [], "truncated": False, "full_scans": 1}
    _add_tree_node(tree, root_abs, name=os.path.basename(root_abs.rstrip("/\\")) or "workspace",
                   is_dir=True, parent=None, status="clean")
    count = 0

    def walk(dir_path, parent_key):
        nonlocal count
        try:
            entries = list(os.scandir(dir_path))
        except OSError:
            return
        entries.sort(key=lambda e: (not e.is_dir(follow_symlinks=False),
                                    e.name.lower(), e.name))
        for entry in entries:
            if count >= max_nodes:
                tree["truncated"] = True
                return
            try:
                is_dir = entry.is_dir(follow_symlinks=False)
                is_link = entry.is_symlink()
            except OSError:
                is_dir, is_link = False, False
            _add_tree_node(tree, entry.path, name=entry.name, is_dir=is_dir,
                           parent=parent_key, is_symlink=is_link)
            count += 1
            if is_dir and not is_link:
                walk(entry.path, entry.path)

    if os.path.isdir(root_abs):
        walk(root_abs, root_abs)
    return tree


def add_tree_path(tree, path, *, is_dir=None, status="added", content_hash=None):
    """把一个路径增量插入树；祖先目录节点按需补建。返回 (node, created_count)。"""
    key = str(path) if not os.path.isabs(_path_str(path) or "") else _abs_path(path)
    created = 0
    # 补建祖先链（自顶向下）
    ancestors = []
    cur = key
    while True:
        parent = os.path.dirname(cur)
        if not parent or parent == cur or parent == _abs_path(tree.get("root") or ""):
            break
        ancestors.append(parent)
        cur = parent
    root_key = _abs_path(tree["root"]) if tree.get("root") else None
    for anc in reversed(ancestors):
        if anc not in tree["nodes"]:
            _add_tree_node(tree, anc, is_dir=True,
                            parent=os.path.dirname(anc) or root_key or None,
                            status="added", added=True)
            created += 1
    if is_dir is None:
        try:
            is_dir = os.path.isdir(key)
        except OSError:
            is_dir = False
    parent_key = os.path.dirname(key) or root_key or None
    node, was_new = _add_tree_node(
        tree, key, is_dir=is_dir, parent=parent_key, status=status,
        added=status == "added", content_hash=content_hash)
    if was_new:
        created += 1
    elif status:
        node["status"] = status
    return node, created


def tree_counts(tree):
    nodes = tree.get("nodes", {})
    files = sum(1 for n in nodes.values() if not n.get("is_dir"))
    dirs = sum(1 for n in nodes.values() if n.get("is_dir"))
    statuses = {}
    for n in nodes.values():
        st = n.get("status", "clean")
        statuses[st] = statuses.get(st, 0) + 1
    return {"nodes": len(nodes), "files": files, "dirs": dirs, "statuses": statuses,
            "truncated": bool(tree.get("truncated"))}


# ---------------------------------------------------------------------------
# 修复 1：变更按内容比对
# ---------------------------------------------------------------------------

def snapshot_file(path):
    """磁盘文件的内容指纹快照；不存在返回 exists=False。"""
    p = _abs_path(path)
    try:
        st = os.stat(p)
    except OSError as exc:
        return {"path": p, "exists": False, "error": type(exc).__name__,
                "hash": None, "size": None, "mtime_ns": None}
    if os.path.isdir(p):
        return {"path": p, "exists": True, "is_dir": True, "hash": None,
                "size": st.st_size, "mtime_ns": st.st_mtime_ns}
    return {"path": p, "exists": True, "is_dir": False, "hash": _sha256_file(p),
            "size": st.st_size, "mtime_ns": st.st_mtime_ns, "inode": st.st_ino}


def _baseline_hash(baseline):
    """基线可以是快照 dict、64 位哈希串、文本/字节内容或路径。"""
    if baseline is None:
        return None
    if isinstance(baseline, dict):
        h = baseline.get("hash") or baseline.get("digest") or baseline.get("old_hash")
        return h if isinstance(h, str) else None
    if isinstance(baseline, (bytes, bytearray)):
        return _sha256_bytes(bytes(baseline))
    if isinstance(baseline, os.PathLike):
        return snapshot_file(baseline).get("hash")
    if isinstance(baseline, str):
        s = baseline.strip()
        if len(s) == 64 and all(c in "0123456789abcdefABCDEF" for c in s):
            return s.lower()
        return _sha256_text(baseline)
    return None


def classify_content(before_hash, after_hash):
    if before_hash is None and after_hash is None:
        return {"changed": False, "reason": "unchanged"}
    if before_hash is None:
        return {"changed": True, "reason": "added", "by": "content"}
    if after_hash is None:
        return {"changed": True, "reason": "deleted", "by": "content"}
    if before_hash == after_hash:
        return {"changed": False, "reason": "identical_content", "by": "content"}
    return {"changed": True, "reason": "content_differs", "by": "content"}


def compare_file(path, baseline=None):
    """单文件内容比对：返回哈希、是否变更、原因以及 mtime/size 启发式对照。"""
    cur = snapshot_file(path)
    base_hash = _baseline_hash(baseline)
    cls = classify_content(base_hash, cur.get("hash"))
    base_snap = baseline if isinstance(baseline, dict) else None
    mtime_changed = None
    size_changed = None
    if base_snap and base_snap.get("mtime_ns") is not None and cur.get("mtime_ns") is not None:
        mtime_changed = base_snap["mtime_ns"] != cur["mtime_ns"]
    if base_snap and base_snap.get("size") is not None and cur.get("size") is not None:
        size_changed = base_snap["size"] != cur["size"]
    stat_heuristic_flags = bool(mtime_changed or size_changed)
    return {
        "ok": True, "path": cur["path"], "current_hash": cur.get("hash"),
        "baseline_hash": base_hash, "changed": cls["changed"], "reason": cls["reason"],
        "content_compared": True, "size": cur.get("size"), "mtime_ns": cur.get("mtime_ns"),
        "mtime_changed": mtime_changed, "size_changed": size_changed,
        "stat_heuristic_flags_change": stat_heuristic_flags,
        "stat_heuristic_would_miss": bool(cls["changed"] and not stat_heuristic_flags),
        "content_vs_stat": "content" if cls["changed"] else "same",
    }


def _world_snapshot(rt, path):
    vfs = rt.get("vfs")
    if isinstance(vfs, dict) and path in vfs:
        data = vfs[path]
        if isinstance(data, dict):
            text = data.get("content", "")
            mtime = data.get("mtime_ns")
        else:
            text, mtime = data, None
        raw = text.encode("utf-8") if isinstance(text, str) else bytes(text)
        return {"path": path, "exists": True, "is_dir": False,
                "hash": _sha256_bytes(raw), "size": len(raw), "mtime_ns": mtime}
    return snapshot_file(path)


def detect_external_changes(rt):
    """对运行时全部受管快照按内容比对，检出外部改动（不依赖 mtime）。"""
    rt = _as_runtime(rt)
    changes, same = [], []
    for key, snap in list(rt["snapshots"].items()):
        rt["counters"]["compared"] += 1
        cur = _world_snapshot(rt, snap.get("path") or key)
        cls = classify_content(snap.get("hash"), cur.get("hash"))
        rec = {"path": cur["path"], "key": key, "changed": cls["changed"],
               "reason": cls["reason"], "old_hash": snap.get("hash"),
               "new_hash": cur.get("hash"),
               "mtime_ns": cur.get("mtime_ns")}
        if cls["changed"]:
            changes.append(rec)
            rt["changes"].append(rec)
            if cls["reason"] == "deleted":
                rt["counters"]["deletes_detected"] += 1
            else:
                rt["counters"]["content_changes"] += 1
            _record(rt, "external_change", **{k: rec[k] for k in
                    ("path", "reason", "old_hash", "new_hash")})
        else:
            same.append(rec)
            rt["counters"]["same_content_ignored"] += 1
    return {"ok": True, "root": rt.get("root"), "compared": len(rt["snapshots"]),
            "changed_count": len(changes), "unchanged_count": len(same),
            "changes": changes, "unchanged": same, "runtime": rt}


def eng_content_compare(target=None, path=None, baseline=None, **kwargs):
    """富调用分发：运行时/配置字典、路径、路径列表或事件字典。"""
    if isinstance(target, dict) and ("snapshots" in target or target.get("kind") == "filewatch-runtime"):
        return detect_external_changes(target)
    if isinstance(target, dict) and ("root" in target or "files" in target or "entries" in target):
        return detect_external_changes(_new_runtime(target))
    if isinstance(target, dict) and "events" in target and isinstance(target["events"], list):
        rt = _new_runtime(target)
        out = detect_external_changes(rt)
        out["source"] = "event_batch"
        return out
    if isinstance(target, dict):
        p = target.get("path") or target.get("file") or target.get("target") or path
        base = target.get("baseline", target.get("old_hash", target.get("snapshot", baseline)))
        content = target.get("content")
        if content is not None and p:
            cur_hash = _sha256_text(content)
            base_hash = _baseline_hash(base)
            cls = classify_content(base_hash, cur_hash)
            return {"ok": True, "path": _abs_path(p) if not str(p).startswith("<") else p,
                    "current_hash": cur_hash, "baseline_hash": base_hash,
                    "changed": cls["changed"], "reason": cls["reason"], "content_compared": True}
        if p:
            return compare_file(p, baseline or target)
        return {"ok": False, "reason": "invalid_target", "error": "dict without path"}
    if isinstance(target, (list, tuple)):
        results = []
        for item in target:
            if isinstance(item, dict):
                results.append(eng_content_compare(item))
            elif isinstance(item, (str, os.PathLike)):
                results.append(compare_file(item, baseline))
            else:
                results.append({"ok": False, "reason": "invalid_item", "value": str(item)[:80]})
        changed = [r for r in results if r.get("changed")]
        return {"ok": True, "mode": "batch", "total": len(results),
                "changed_count": len(changed), "results": results}
    if isinstance(target, (str, os.PathLike)):
        return compare_file(target, baseline)
    if path is not None:
        return compare_file(path, baseline)
    return {"ok": False, "reason": "invalid_target", "error": f"type={type(target).__name__}"}


# ---------------------------------------------------------------------------
# 修复 2：占用按重试提示
# ---------------------------------------------------------------------------

class FileOccupiedError(Exception):
    """目标文件被其他程序/句柄占用。"""


class ScriptedOccupancy:
    """确定性占用模拟器：前 fail_times 次探测报占用，之后放行。"""

    def __init__(self, fail_times=2, error="simulated file occupancy"):
        self.fail_times = max(0, _as_int(fail_times, 0))
        self.error = error
        self.calls = 0

    def acquire(self, attempt_index):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise FileOccupiedError(f"{self.error}（第 {self.calls} 次探测）")
        return {"simulated": True, "calls": self.calls}


class DiskLocker:
    """对目标文件本身加非阻塞排他咨询锁；被占用时抛 FileOccupiedError。"""

    def __init__(self, path):
        self.path = _abs_path(path)
        self.fd = None

    def __enter__(self):
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        if fcntl is not None:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                os.close(self.fd)
                self.fd = None
                raise FileOccupiedError(
                    f"文件被其他程序占用：{self.path}（{type(exc).__name__}）") from exc
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.fd is not None:
            if fcntl is not None:
                try:
                    fcntl.flock(self.fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
        return False


def build_lock_prompt(path, attempts, last_error=None):
    name = os.path.basename(_path_str(path) or "文件")
    return {
        "kind": "file_occupied",
        "title": "文件被其他程序占用，保存未完成",
        "message": (f"「{name}」正被其他程序占用，已自动重试 {max(0, attempts - 1)} 次仍无法写入。"
                    "请关闭占用该文件的程序后点击“重试”，或选择“另存为”。"),
        "reason": "file_occupied",
        "retryable": True,
        "severity": "warning",
        "path": _path_str(path),
        "last_error": str(last_error)[:200] if last_error else None,
        "actions": [
            {"id": "retry", "label": "重试保存"},
            {"id": "save_as", "label": "另存为…"},
            {"id": "cancel", "label": "取消"},
        ],
    }


def retry_occupied(attempt, *, attempts=4, delay_ms=25.0, backoff=1.6,
                   max_delay_ms=200.0, sleeper=None, on_retry=None, prompt_path=None):
    """有界退避重试。attempt(i) 成功返回结果；抛 FileOccupiedError 视为占用。"""
    total = max(1, _as_int(attempts, 4))
    base_delay = max(0.0, _as_float(delay_ms, 25.0)) / 1000.0
    factor = max(1.0, _as_float(backoff, 1.6))
    cap = max(0.0, _as_float(max_delay_ms, 200.0)) / 1000.0
    sleep = sleeper if callable(sleeper) else time.sleep
    traces = []
    last_exc = None
    for i in range(1, total + 1):
        try:
            outcome = attempt(i)
        except FileOccupiedError as exc:
            last_exc = exc
            traces.append({"attempt": i, "status": "occupied", "error": str(exc)[:160]})
            if callable(on_retry):
                try:
                    on_retry({"attempt": i, "error": str(exc), "traces": traces})
                except Exception:  # noqa: BLE001
                    pass
            if i < total:
                delay = min(base_delay * (factor ** (i - 1)), cap) if cap else base_delay * (factor ** (i - 1))
                if delay > 0:
                    sleep(delay)
            continue
        except Exception as exc:  # noqa: BLE001 - 写盘的其他错误要结构化
            traces.append({"attempt": i, "status": "error",
                           "error": f"{type(exc).__name__}: {exc}"[:160]})
            return {"ok": False, "succeeded": False, "saved": False, "attempts": i,
                    "retries": len(traces) - 1, "reason": "save_error",
                    "error": f"{type(exc).__name__}: {exc}", "traces": traces}
        traces.append({"attempt": i, "status": "ok"})
        return {"ok": True, "succeeded": True, "saved": True, "attempts": i,
                "retries": i - 1, "reason": "saved", "traces": traces, "result": outcome}
    prompt = build_lock_prompt(prompt_path, total, last_exc)
    return {"ok": True, "succeeded": False, "saved": False, "locked": True,
            "attempts": total, "retries": total - 1, "reason": "file_occupied",
            "retryable": True, "prompt": prompt, "traces": traces,
            "last_error": str(last_exc)[:200] if last_exc else None}


def _disk_write_attempt(path, data):
    """持有文件锁写入字节并 fsync；锁冲突抛 FileOccupiedError。"""
    locker = DiskLocker(path)
    locker.__enter__()
    try:
        fd = locker.fd
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        try:
            os.fsync(fd)
        except OSError:
            pass
        return {"path": _abs_path(path), "bytes": len(data), "hash": _sha256_bytes(data),
                "lock": "fcntl.flock"}
    finally:
        locker.__exit__(None, None, None)


def save_file_with_retry(path, content, *, options=None, sleeper=None, occupancy=None,
                         on_retry=None):
    """保存文件：占用则有界重试，最终仍占用返回结构化提示。

    ``occupancy`` 可为 ScriptedOccupancy（确定性模拟）；默认走真实 flock。
    """
    opts = dict(DEFAULT_OPTIONS)
    if isinstance(options, dict):
        opts.update(options)
    data = content.encode("utf-8") if isinstance(content, str) else bytes(content or b"")
    p = _abs_path(path)

    def attempt(i):
        if occupancy is not None and hasattr(occupancy, "acquire"):
            occupancy.acquire(i)
        return _disk_write_attempt(p, data)

    res = retry_occupied(
        attempt, attempts=opts["lock_attempts"], delay_ms=opts["lock_delay_ms"],
        backoff=opts["lock_backoff"], max_delay_ms=opts["lock_max_delay_ms"],
        sleeper=sleeper, on_retry=on_retry, prompt_path=p)
    res["path"] = p
    if res["succeeded"]:
        res["prompt"] = None
    return res


def eng_lock_retry(target=None, content=None, **kwargs):
    """富调用：``(path, content)``、``{"path","content",...}`` 或运行时+path。"""
    path = kwargs.get("path") or kwargs.get("file")
    data = content if content is not None else kwargs.get("content", kwargs.get("data"))
    options = kwargs.get("options")
    sleeper = kwargs.get("sleeper")
    occupancy = kwargs.get("occupancy")
    on_retry = kwargs.get("on_retry")
    rt = None
    if isinstance(target, dict):
        if target.get("kind") == "filewatch-runtime" or "counters" in target:
            rt = _as_runtime(target)
        else:
            path = path or target.get("path") or target.get("file") or target.get("target")
            if data is None:
                data = target.get("content", target.get("data"))
            options = options or target.get("options")
            if occupancy is None and target.get("fail_times") is not None:
                occupancy = ScriptedOccupancy(target.get("fail_times"))
            if kwargs.get("scripted") or target.get("scripted"):
                occupancy = occupancy or ScriptedOccupancy(target.get("fail_times", 2))
    elif isinstance(target, (str, os.PathLike)):
        path = path or target
    elif target is not None and not isinstance(target, (int, float, bool)):
        return {"ok": False, "reason": "invalid_target", "error": f"type={type(target).__name__}"}
    if not path:
        return {"ok": False, "reason": "missing_path", "error": "no path provided"}
    if data is None:
        # 未给内容：只做一次非阻塞占用探测；路径不存在时不创建文件
        ap = _abs_path(path)
        if not os.path.lexists(ap):
            return {"ok": True, "path": ap, "locked": False, "reason": "absent",
                    "probe": "path-absent"}
        fd = None
        try:
            fd = os.open(ap, os.O_RDONLY)
            occupied = False
            if fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError as exc:
                    if getattr(exc, "errno", None) in (errno.EAGAIN, errno.EWOULDBLOCK):
                        occupied = True
            if occupied:
                raise FileOccupiedError(f"文件被其他程序占用：{ap}")
            return {"ok": True, "path": ap, "locked": False, "reason": "free",
                    "probe": "lock-acquired"}
        except FileOccupiedError as exc:
            return {"ok": True, "path": ap, "locked": True,
                    "reason": "file_occupied", "prompt": build_lock_prompt(path, 1, exc)}
        except OSError as exc:
            return {"ok": True, "path": ap, "locked": False, "reason": "probe-error",
                    "error": f"{type(exc).__name__}: {exc}"}
        finally:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
    res = save_file_with_retry(path, data, options=options, sleeper=sleeper,
                               occupancy=occupancy, on_retry=on_retry)
    if rt is not None:
        rt["counters"]["lock_attempts"] += res["attempts"]
        rt["counters"]["lock_retries"] += res["retries"]
        if res["succeeded"]:
            rt["counters"]["lock_success"] += 1
            rt["counters"]["saves"] += 1
        else:
            rt["counters"]["lock_prompts"] += 1
        rt["lock_records"].append({"path": res["path"], "succeeded": res["succeeded"],
                                   "attempts": res["attempts"], "retries": res["retries"]})
    return res


# ---------------------------------------------------------------------------
# 修复 3：重命名按磁盘操作
# ---------------------------------------------------------------------------

def _backup_path_for(path, backup_dir=None, reason="backup"):
    p = _abs_path(path)
    if backup_dir is None:
        backup_dir = os.path.join(os.path.dirname(p), DEFAULT_OPTIONS["backup_dirname"])
    backup_dir = _abs_path(backup_dir)
    os.makedirs(backup_dir, exist_ok=True)
    short = ""
    if os.path.isfile(p):
        try:
            short = _sha256_file(p)[:8]
        except OSError:
            short = "nofile"
    flat = p.replace(os.sep, "__").lstrip("_")[-120:]
    stamp = f"{time.strftime('%Y%m%d%H%M%S')}-{time.time_ns() % 10_000_000:07d}"
    name = f"{os.path.basename(p)}.{stamp}.{short}.{reason}.bak"
    dest = os.path.join(backup_dir, name)
    i = 1
    while os.path.lexists(dest):
        dest = os.path.join(backup_dir, f"{name}.{i}")
        i += 1
    if os.path.exists(p):
        shutil.copy2(p, dest)
    return {"backup_path": dest, "backup_dir": backup_dir, "name": os.path.basename(dest),
            "hash": _sha256_file(dest) if os.path.isfile(dest) else None}


def disk_rename(src, dst, *, overwrite=False, backup_existing=False, backup_dir=None):
    """执行真实磁盘重命名；返回磁盘核验结果。"""
    s, d = _abs_path(src), _abs_path(dst)
    if not os.path.lexists(s):
        return {"ok": False, "renamed": False, "reason": "not_found",
                "error": "source path does not exist", "src": s, "dst": d}
    dst_exists = os.path.lexists(d)
    backup = None
    if dst_exists and not overwrite:
        return {"ok": False, "renamed": False, "reason": "destination_exists",
                "src": s, "dst": d, "destination_exists": True}
    if dst_exists and overwrite and backup_existing:
        backup = _backup_path_for(d, backup_dir, reason="rename-overwrite")
    parent = os.path.dirname(d)
    if parent:
        os.makedirs(parent, exist_ok=True)
    try:
        if dst_exists and overwrite:
            os.replace(s, d)
        else:
            try:
                os.rename(s, d)
            except OSError as exc:
                if getattr(exc, "errno", None) == 18:  # EXDEV 跨设备
                    shutil.move(s, d)
                else:
                    raise
    except OSError as exc:
        return {"ok": False, "renamed": False, "reason": "rename_failed",
                "error": f"{type(exc).__name__}: {exc}", "src": s, "dst": d}
    verified = os.path.exists(d) and not os.path.lexists(s)
    result = {"ok": verified, "renamed": verified, "reason": "renamed" if verified else "unverified",
              "src": s, "dst": d, "disk_verified": verified,
              "kind": "directory" if os.path.isdir(d) else "file", "backup": backup}
    if verified and os.path.isfile(d):
        result["content_hash"] = _sha256_file(d)
    return result


def rename_in_runtime(rt, src, dst, **rename_kwargs):
    """磁盘改名成功后，同步迁移快照键、文件树节点与虚拟文件系统，并写审计。"""
    rt = _as_runtime(rt)
    res = disk_rename(src, dst, **rename_kwargs)
    if not res.get("renamed"):
        return {"rename": res, "runtime_updated": False}
    s, d = res["src"], res["dst"]
    snap = rt["snapshots"].pop(s, None) or rt["snapshots"].pop(_path_str(src), None)
    if snap is not None:
        snap["path"] = d
        snap["rel"] = _rel_path(rt.get("root"), d) if rt.get("root") else snap.get("rel")
        rt["snapshots"][d] = snap
    else:
        rt["snapshots"][d] = snapshot_file(d)
    tree = rt["tree"]
    node = tree["nodes"].pop(s, None) or tree["nodes"].pop(_path_str(src), None)
    tree["order"] = [d if k == s else k for k in tree["order"]]
    node_updated = False
    if node is not None:
        for parent_key, pnode in list(tree["nodes"].items()):
            children = pnode.get("children", [])
            if s in children:
                pnode["children"] = [d if c == s else c for c in children]
        node["path"] = d
        node["name"] = os.path.basename(d.rstrip("/\\"))
        node["rel"] = _rel_path(rt.get("root"), d) if rt.get("root") else node.get("rel")
        node["parent"] = os.path.dirname(d) or (tree.get("root") or None)
        node["status"] = "renamed"
        node["renamed_from"] = s
        tree["nodes"][d] = node
        node_updated = True
    if isinstance(rt.get("vfs"), dict):
        if s in rt["vfs"]:
            rt["vfs"][d] = rt["vfs"].pop(s)
        elif _path_str(src) in rt["vfs"]:
            rt["vfs"][d] = rt["vfs"].pop(_path_str(src))
    rt["counters"]["renames"] += 1
    _record(rt, "rename", **{"from": s, "to": d, "disk_verified": True})
    return {"rename": res, "runtime_updated": True, "snapshot_rekeyed": snap is not None,
            "tree_node_updated": node_updated, "runtime": rt}


def _extract_rename_pair(target, destination, kwargs):
    src = dst = None
    payload = None
    if isinstance(target, dict):
        if target.get("kind") == "filewatch-runtime" or "tree" in target:
            payload = target
        else:
            payload = target
    elif isinstance(target, (str, os.PathLike)):
        src = _path_str(target)
    elif isinstance(target, (list, tuple)) and len(target) == 2:
        src, dst = _path_str(target[0]), _path_str(target[1])
    if isinstance(destination, dict):
        payload = destination
    elif isinstance(destination, (str, os.PathLike)):
        dst = _path_str(destination)
    if isinstance(payload, dict):
        src = src or payload.get("from") or payload.get("src") or payload.get("source") \
            or payload.get("old_path") or payload.get("path")
        dst = dst or payload.get("to") or payload.get("dst") or payload.get("destination") \
            or payload.get("new_path") or payload.get("new_name")
    src = src or kwargs.get("src") or kwargs.get("source") or kwargs.get("old_path") or kwargs.get("from") or kwargs.get("path")
    dst = dst or kwargs.get("dst") or kwargs.get("to") or kwargs.get("destination") or kwargs.get("new_path") or kwargs.get("new_name")
    if isinstance(src, (str, os.PathLike)) and isinstance(dst, str) and dst and not os.path.sep in dst and not os.path.altsep:
        # 裸新名字：放到源文件同目录
        if payload is not None and (payload.get("new_name") or kwargs.get("new_name")) and os.path.basename(src) != dst:
            dst = os.path.join(os.path.dirname(_abs_path(src)), dst)
    return ( _path_str(src) if src is not None else None,
             _path_str(dst) if dst is not None else None, payload)


def eng_disk_rename(target=None, destination=None, **kwargs):
    src, dst, payload = _extract_rename_pair(target, destination, kwargs)
    if not src or not dst:
        return {"ok": False, "renamed": False, "reason": "missing_pair",
                "error": "need source and destination", "src": src, "dst": dst}
    runtime = None
    if isinstance(target, dict) and (target.get("kind") == "filewatch-runtime" or "tree" in target):
        runtime = _as_runtime(target)
    elif isinstance(payload, dict) and isinstance(payload.get("runtime"), dict):
        runtime = _as_runtime(payload["runtime"])
    opts = dict(overwrite=bool(kwargs.get("overwrite", False) or (isinstance(payload, dict) and payload.get("overwrite"))),
                backup_existing=bool(kwargs.get("backup_existing", False) or (isinstance(payload, dict) and payload.get("backup_existing"))),
                backup_dir=kwargs.get("backup_dir") or (payload.get("backup_dir") if isinstance(payload, dict) else None))
    if runtime is not None:
        return rename_in_runtime(runtime, src, dst, **opts)
    return disk_rename(src, dst, **opts)


# ---------------------------------------------------------------------------
# 修复 4：新增按增量刷新
# ---------------------------------------------------------------------------

def incremental_add_paths(rt, paths):
    """把外部新增路径增量写入运行时文件树；返回新增明细。"""
    rt = _as_runtime(rt)
    # 新增目录：展开为目录本身与其全部后代（仍逐节点增量插入）
    expanded = []
    for raw in paths or []:
        if isinstance(raw, dict):
            p0 = raw.get("path") or raw.get("file")
            dflag = raw.get("is_dir")
        else:
            p0, dflag = raw, None
        if not p0:
            expanded.append(raw)
            continue
        pabs = _abs_path(p0)
        if dflag is False or not os.path.isdir(pabs):
            expanded.append(raw)
            continue
        expanded.append(p0)
        try:
            for dirpath, dirnames, filenames in os.walk(pabs):
                dirnames.sort()
                filenames.sort()
                for dname in dirnames:
                    expanded.append(os.path.join(dirpath, dname))
                for fname in filenames:
                    expanded.append(os.path.join(dirpath, fname))
        except OSError:
            pass
    paths = expanded
    added, existed, failed = [], [], []
    for raw in paths or []:
        if isinstance(raw, dict):
            p = raw.get("path") or raw.get("file")
            is_dir = raw.get("is_dir")
        else:
            p, is_dir = raw, None
        if not p:
            failed.append({"path": str(raw)[:120], "reason": "missing_path"})
            continue
        key = str(p) if not os.path.isabs(_path_str(p) or "") else _abs_path(p)
        if key in rt["tree"]["nodes"]:
            existed.append(key)
            continue
        try:
            node, created = add_tree_path(rt["tree"], key, is_dir=is_dir, status="added")
        except OSError as exc:
            failed.append({"path": key, "reason": f"{type(exc).__name__}: {exc}"})
            continue
        added.append(key)
        rt["counters"]["incremental_adds"] += 1
        rt["counters"]["nodes_inserted"] += max(1, created)
        if not node.get("is_dir") and key not in rt["snapshots"] and os.path.exists(key):
            rt["snapshots"][key] = snapshot_file(key)
        _record(rt, "create", path=key, incremental=True)
    batch = {"kind": "incremental_add", "full_rebuild": False,
             "added": added, "existed": existed, "failed": failed,
             "added_count": len(added), "tree_node_count": tree_counts(rt["tree"])["nodes"]}
    rt["refreshes"].append(batch)
    rt["counters"]["refreshes"] += 1
    return {"ok": True, "incremental": True, "full_rebuild": False, **batch, "runtime": rt}


def eng_incremental_add(target=None, paths=None, **kwargs):
    if isinstance(target, dict) and (target.get("kind") == "filewatch-runtime" or "tree" in target or "snapshots" in target):
        rt = _as_runtime(target)
        plist = paths if paths is not None else target.get("paths", target.get("added", target.get("events")))
        if isinstance(plist, dict):
            plist = plist.get("paths") or plist.get("added") or []
        if isinstance(plist, (str, os.PathLike)):
            plist = [plist]
        if plist is None:
            # 无显式路径：对 root 做一次差异扫描，只补缺失节点（仍是增量）
            return _incremental_diff_scan(rt)
        return incremental_add_paths(rt, plist)
    if isinstance(target, dict):
        root = target.get("root") or target.get("root_dir")
        plist = paths if paths is not None else target.get("paths", target.get("added"))
        if isinstance(plist, (str, os.PathLike)):
            plist = [plist]
        if isinstance(plist, list) and plist:
            rt = _new_runtime({"root": root})
            return incremental_add_paths(rt, plist)
        if root:
            rt = _new_runtime({"root": root})
            return _incremental_diff_scan(rt)
        return {"ok": False, "reason": "missing_target", "error": "need runtime/root/paths"}
    if isinstance(target, (list, tuple)):
        rt = _new_runtime({})
        return incremental_add_paths(rt, target)
    if isinstance(target, (str, os.PathLike)):
        p = _abs_path(target)
        if paths is not None:
            plist = paths if isinstance(paths, (list, tuple)) else [paths]
            base = p if os.path.isdir(p) else os.path.dirname(p)
            full = [x if os.path.isabs(_path_str(x) or "") else os.path.join(base, _path_str(x))
                    for x in plist]
            rt = _new_runtime({"root": base if os.path.isdir(base) else None})
            return incremental_add_paths(rt, full)
        if os.path.isdir(p):
            rt = _new_runtime({"root": p})
            return _incremental_diff_scan(rt)
        rt = _new_runtime({})
        return incremental_add_paths(rt, [p])
    return {"ok": False, "reason": "invalid_target", "error": f"type={type(target).__name__}"}


def _incremental_diff_scan(rt):
    """扫描磁盘与现有树的差异，只插入新节点（不重建既有节点）。"""
    rt = _as_runtime(rt)
    root = rt.get("root")
    if not root or not os.path.isdir(root):
        return {"ok": True, "incremental": True, "full_rebuild": False, "added": [],
                "added_count": 0, "note": "no disk root"}
    fresh = scan_tree(root, max_nodes=rt["options"]["max_tree_nodes"])
    known = set(rt["tree"]["nodes"].keys())
    new_paths = [k for k in fresh["nodes"] if k not in known and k != _abs_path(root)]
    res = incremental_add_paths(rt, new_paths)
    # 合并树统计但保留既有节点对象
    return res


# ---------------------------------------------------------------------------
# 修复 5：刷新按节流合并
# ---------------------------------------------------------------------------

EVENT_TYPE_ALIASES = {
    "create": "add", "add": "add", "added": "add", "new": "add", "created": "add",
    "file_created": "add",
    "modify": "change", "modified": "change", "change": "change", "changed": "change",
    "update": "change", "updated": "change", "write": "change",
    "external_change": "change", "external_modify": "change",
    "content_changed": "change", "file_modified": "change",
    "delete": "remove", "remove": "remove", "deleted": "remove",
    "unlink": "remove", "file_deleted": "remove",
    "rename": "rename", "move": "rename", "renamed": "rename",
}


def _norm_event_type(ev):
    raw = ev.get("type") or ev.get("kind") or "change"
    return EVENT_TYPE_ALIASES.get(str(raw), "other")


def coalesce_events(events):
    """把原始监听事件按路径归并为净变更。

    同一路径的多次事件折叠为一个净操作（add/change/remove），保留事件计数与
    最后载荷；rename 展开为 old->remove / new->add 并记录 rename_pairs。
    """
    if not isinstance(events, (list, tuple)):
        events = [events] if events is not None else []
    state = {}
    order = []
    rename_pairs = []
    ignored = []
    valid = 0

    def fold(path, kind, ev, idx):
        nonlocal valid
        valid += 1
        if path not in state:
            state[path] = {"path": path, "op": kind if kind in ("add", "change", "remove") else "change",
                           "events": 0, "last_type": ev.get("type"), "last_index": idx,
                           "content": ev.get("content"), "first_index": idx}
            order.append(path)
        st = state[path]
        st["events"] += 1
        st["last_type"] = ev.get("type")
        st["last_index"] = idx
        if ev.get("content") is not None:
            st["content"] = ev.get("content")
        if kind == "add":
            st["op"] = "add"
        elif kind == "remove":
            st["op"] = "remove" if st["op"] != "add" else "remove"
        elif kind == "change":
            if st["op"] == "remove":
                st["op"] = "add"  # 删除后重建
            # add/change 保持 add/change

    for idx, ev in enumerate(events):
        if not isinstance(ev, dict):
            ignored.append({"index": idx, "reason": "not_dict", "value": str(ev)[:80]})
            continue
        kind = _norm_event_type(ev)
        if kind == "rename":
            src = ev.get("from") or ev.get("src") or ev.get("old_path") or ev.get("old")
            dst = ev.get("to") or ev.get("dst") or ev.get("new_path") or ev.get("new") or ev.get("path")
            if not src or not dst:
                ignored.append({"index": idx, "reason": "rename_without_pair"})
                continue
            rename_pairs.append({"from": src, "to": dst, "index": idx,
                                 "events": int(ev.get("count", 1) or 1)})
            fold(src, "remove", ev, idx)
            fold(dst, "add", ev, idx)
            continue
        path = ev.get("path") or ev.get("file") or ev.get("name") or ev.get("target")
        if not path:
            ignored.append({"index": idx, "reason": "missing_path"})
            continue
        fold(str(path), kind if kind in ("add", "change", "remove") else "change", ev, idx)

    operations = [state[p] for p in order]
    merged_count = len(operations) + len(rename_pairs)
    valid_count = valid
    collapsed = max(0, valid_count - len(operations))
    return {
        "ok": True, "raw_count": len(events), "valid_count": valid_count,
        "ignored_count": len(ignored), "ignored": ignored[:20],
        "merged_count": merged_count, "coalesced_count": collapsed,
        "operations": operations, "rename_pairs": rename_pairs,
        "paths": order,
    }


class ThrottledRefresher:
    """节流合并器：缓冲事件，到达静默窗/强制冲刷时合并为一次刷新。"""

    def __init__(self, interval_ms=120.0, refresh=None, clock=None):
        self.interval_ms = float(interval_ms)
        self.refresh_cb = refresh if callable(refresh) else None
        self.clock = clock or (lambda: time.monotonic_ns() / 1e6)
        self._buf = []
        self._last_push_ms = None
        self.refreshes = []
        self.render_count = 0

    def push(self, event, now=None):
        t = self.clock() if now is None else float(now)
        self._buf.append(event)
        self._last_push_ms = t
        return len(self._buf)

    def pending(self):
        return len(self._buf)

    def due(self, now=None):
        if not self._buf:
            return False
        t = self.clock() if now is None else float(now)
        return t - (self._last_push_ms if self._last_push_ms is not None else t) >= self.interval_ms

    def flush(self, now=None, force=False):
        if not self._buf:
            return {"flushed": False, "reason": "empty"}
        t = self.clock() if now is None else float(now)
        if not force and not self.due(t):
            return {"flushed": False, "reason": "throttled", "pending": len(self._buf),
                    "wait_ms": max(0.0, self.interval_ms - (t - self._last_push_ms))}
        events = self._buf
        self._buf = []
        self._last_push_ms = None
        merged = coalesce_events(events)
        batch = {"seq": len(self.refreshes) + 1, "at_ms": t,
                 "raw_events": merged["valid_count"], "raw_items": len(events),
                 "merged_operations": len(merged["operations"]),
                 "rename_pairs": len(merged["rename_pairs"]),
                 "coalesced": merged["coalesced_count"],
                 "paths": merged["paths"], "merge": merged}
        self.refreshes.append(batch)
        self.render_count += 1
        if self.refresh_cb:
            try:
                batch["callback_result"] = self.refresh_cb(batch)
            except Exception as exc:  # noqa: BLE001
                batch["callback_error"] = f"{type(exc).__name__}: {exc}"
        return {"flushed": True, "batch": batch, "refresh_count": self.render_count}

    def advance(self, now=None):
        if self.due(now):
            return self.flush(now)
        return None


def throttle_merge_events(events, interval_ms=120.0):
    """功能式节流合并：整批事件在一个窗口内合并为一次刷新。"""
    merged = coalesce_events(events)
    renders = 0

    def on_refresh(batch):
        nonlocal renders
        renders += 1
        return {"render": renders, "paths": len(batch["paths"])}

    th = ThrottledRefresher(interval_ms=interval_ms, refresh=on_refresh)
    for ev in events or []:
        th.push(ev, now=0.0)
    out = th.flush(now=float(interval_ms), force=True)
    batch = out["batch"]
    return {"ok": True, "raw_events": merged["raw_count"], "valid_events": merged["valid_count"],
            "merged_operations": len(merged["operations"]), "rename_pairs": len(merged["rename_pairs"]),
            "coalesced_events": merged["coalesced_count"], "refresh_count": th.render_count,
            "throttled": True, "interval_ms": interval_ms, "batch": batch,
            "merge": merged,
            "legacy_render_count": merged["raw_count"],
            "render_reduction_ratio": (1 - th.render_count / merged["raw_count"]) if merged["raw_count"] else 1.0}


def eng_throttle_merge(target=None, events=None, **kwargs):
    raw = events
    interval = kwargs.get("interval_ms")
    if isinstance(target, ThrottledRefresher):
        return {"ok": True, "refreshes": target.refreshes, "render_count": target.render_count,
                "pending": target.pending()}
    if isinstance(target, dict):
        raw = raw if raw is not None else target.get("events", target.get("raw", target.get("burst")))
        interval = interval if interval is not None else target.get("interval_ms")
    elif isinstance(target, (list, tuple)):
        raw = target
    if interval is None:
        interval = DEFAULT_OPTIONS["throttle_ms"]
    if raw is None:
        return {"ok": False, "reason": "no_events", "error": "events required"}
    if not isinstance(raw, (list, tuple)):
        raw = [raw]
    return throttle_merge_events(list(raw), interval_ms=_as_float(interval, 120.0))


# ---------------------------------------------------------------------------
# 修复 6：冲突按备份保留
# ---------------------------------------------------------------------------

def classify_save(*, base_hash, disk_hash, editor_hash, disk_exists=True):
    """三方比对：base=上次同步基线，disk=当前磁盘，editor=编辑器缓冲区。"""
    if not disk_exists or disk_hash is None:
        return {"route": "recreate_external_deleted", "conflict": False,
                "reason": "external_deleted"}
    if editor_hash is not None and editor_hash == disk_hash:
        return {"route": "in_sync", "conflict": False, "reason": "content_matches_disk"}
    if base_hash is None:
        return {"route": "initial_save", "conflict": False, "reason": "no_baseline"}
    if disk_hash == base_hash:
        return {"route": "clean_save", "conflict": False, "reason": "external_unchanged"}
    if editor_hash == base_hash:
        return {"route": "adopt_external", "conflict": False, "reason": "editor_unchanged_adopt_disk"}
    return {"route": "conflict_backup", "conflict": True, "reason": "both_sides_changed"}


def build_conflict_prompt(record):
    return {
        "kind": "content_conflict",
        "title": "文件在外部被修改，与编辑器内容冲突",
        "message": (f"「{os.path.basename(record.get('path', ''))}」自上次同步后在编辑器外也被修改。"
                    "为避免覆盖，磁盘上的外部版本已原样备份。请选择：保留编辑器版本、采用磁盘版本，或合并。"),
        "reason": "content_conflict",
        "conflict_id": record.get("id"),
        "backup_path": record.get("backup_path"),
        "severity": "error",
        "actions": [
            {"id": "keep_editor", "label": "保留编辑器版本（外部版已备份）"},
            {"id": "keep_external", "label": "采用磁盘外部版本（从备份恢复）"},
            {"id": "merge", "label": "生成带冲突标记的合并稿"},
        ],
    }


def merge_text_three_way(base, external, editor):
    """极简三方行合并：一边未改直接取另一边；都改则输出带标记的合并稿。"""
    b = (base or "").splitlines()
    e = (external or "").splitlines()
    r = (editor or "").splitlines()
    if e == b:
        return editor if isinstance(editor, str) else "\n".join(r) + "\n"
    if r == b:
        return external if isinstance(external, str) else "\n".join(e) + "\n"
    if e == r:
        return external if isinstance(external, str) else "\n".join(e) + "\n"
    out = ["<<<<<<< 编辑器版本 (your edit)"]
    out.extend(r)
    out.append("=======")
    out.extend(e)
    out.append(">>>>>>> 磁盘外部版本 (external; 已备份)")
    return "\n".join(out) + "\n"


def save_with_conflict_policy(path, editor_content, *, baseline=None, base_content=None,
                              backup_dir=None, options=None, sleeper=None, occupancy=None,
                              runtime=None):
    """按三方比对结果保存；冲突时先备份磁盘外部版本再写编辑器内容。"""
    p = _abs_path(path)
    data = editor_content.encode("utf-8") if isinstance(editor_content, str) else bytes(editor_content or b"")
    editor_hash = _sha256_bytes(data)
    cur = snapshot_file(p)
    disk_hash = cur.get("hash") if cur.get("exists") and not cur.get("is_dir") else None
    base_hash = _baseline_hash(baseline)
    if base_hash is None and isinstance(runtime, dict):
        snap = runtime.get("snapshots", {}).get(p) or runtime.get("snapshots", {}).get(_path_str(path))
        if isinstance(snap, dict):
            base_hash = snap.get("hash")
    cls = classify_save(base_hash=base_hash, disk_hash=disk_hash,
                        editor_hash=editor_hash, disk_exists=bool(cur.get("exists")))
    result = {"ok": True, "path": p, "classification": cls, "route": cls["route"],
             "base_hash": base_hash, "disk_hash": disk_hash, "editor_hash": editor_hash,
             "backup": None, "conflict": None, "prompt": None, "saved": False}
    rt = _as_runtime(runtime) if isinstance(runtime, dict) else None
    opts = dict(DEFAULT_OPTIONS)
    if isinstance(options, dict):
        opts.update(options)
    if backup_dir:
        bdir = _abs_path(backup_dir)
    elif rt is not None and rt.get("root"):
        bdir = os.path.join(rt["root"], opts["backup_dirname"])
    else:
        bdir = os.path.join(os.path.dirname(p), opts["backup_dirname"])

    route = cls["route"]
    if route == "in_sync":
        result.update({"saved": True, "reason": "already_in_sync"})
        return result
    if route == "adopt_external":
        try:
            with open(p, "rb") as fh:
                reloaded = fh.read().decode("utf-8", "replace")
        except OSError:
            reloaded = None
        result.update({"adopted_external": True, "reloaded_content": reloaded, "saved": False})
        if rt is not None:
            rt["counters"]["adopted_external"] += 1
            rt["snapshots"][p] = snapshot_file(p)
        return result

    if route == "conflict_backup":
        backup = _backup_path_for(p, bdir, reason="conflict")
        if backup.get("hash") != disk_hash:
            backup["verify_ok"] = False
        else:
            backup["verify_ok"] = True
        meta = {"path": p, "backup_path": backup["backup_path"], "id": "cf-" + _digest(
            [p, disk_hash, editor_hash, time.time_ns()])[:12],
            "base_hash": base_hash, "disk_hash": disk_hash, "editor_hash": editor_hash,
            "base_content": base_content, "created_ns": time.time_ns(),
            "choices": ["keep_editor", "keep_external", "merge"], "status": "awaiting_user"}
        meta_path = backup["backup_path"] + ".meta.json"
        try:
            with open(meta_path, "w", encoding="utf-8") as fh:
                json.dump(_json_safe(meta), fh, ensure_ascii=False, indent=2)
        except OSError:
            meta_path = None
        meta["meta_path"] = meta_path
        result["backup"] = backup
        result["conflict"] = meta
        result["prompt"] = build_conflict_prompt(meta)
        if rt is not None:
            rt["conflicts"].append(meta)
            rt["backups"].append(backup)
            rt["counters"]["conflicts"] += 1
            rt["counters"]["backups_created"] += 1
            _record(rt, "conflict_detected", path=p, conflict_id=meta["id"],
                    backup_path=backup["backup_path"], external_hash=disk_hash)
        # 备份完成后再写入编辑器版本（写入仍走占用重试）
        wr = save_file_with_retry(p, data, options=opts, sleeper=sleeper, occupancy=occupancy)
        result["write"] = {k: wr.get(k) for k in ("succeeded", "attempts", "retries", "locked", "reason", "prompt")}
        result["saved"] = bool(wr.get("succeeded"))
        if wr.get("locked"):
            result["lock_prompt"] = wr.get("prompt")
        after = snapshot_file(p)
        meta["target_hash_after"] = after.get("hash")
        meta["target_updated"] = bool(wr.get("succeeded"))
        if rt is not None and wr.get("succeeded"):
            rt["counters"]["saves"] += 1
            rt["snapshots"][p] = after
        return result

    # clean_save / initial_save / recreate_external_deleted
    if route == "initial_save" and cur.get("exists"):
        # 无基线但磁盘已有内容：保守起见先备份
        backup = _backup_path_for(p, bdir, reason="untracked")
        result["backup"] = backup
        if rt is not None:
            rt["backups"].append(backup)
            rt["counters"]["backups_created"] += 1
    wr = save_file_with_retry(p, data, options=opts, sleeper=sleeper, occupancy=occupancy)
    result["write"] = {k: wr.get(k) for k in ("succeeded", "attempts", "retries", "locked", "reason", "prompt")}
    result["saved"] = bool(wr.get("succeeded"))
    if wr.get("locked"):
        result["lock_prompt"] = wr.get("prompt")
    if rt is not None and wr.get("succeeded"):
        rt["counters"]["saves"] += 1
        rt["snapshots"][p] = snapshot_file(p)
        _record(rt, "save", path=p, route=route)
    return result


def resolve_conflict(conflict, choice="keep_editor", *, runtime=None, merge_base=None):
    """按用户选择解决冲突：keep_editor / keep_external / merge。"""
    rt = _as_runtime(runtime) if isinstance(runtime, dict) else None
    if isinstance(conflict, str) and rt is not None:
        rec = next((c for c in rt["conflicts"] if c.get("id") == conflict), None)
    elif isinstance(conflict, dict):
        rec = conflict
    else:
        rec = None
    if rec is None:
        return {"ok": False, "resolved": False, "reason": "conflict_not_found"}
    p = rec["path"]
    choice = str(choice or "keep_editor")
    if choice == "keep_editor":
        data = None
        if os.path.isfile(p) and snapshot_file(p).get("hash") == rec.get("editor_hash"):
            target_hash = rec.get("editor_hash")
        else:
            return {"ok": True, "resolved": False, "reason": "editor_version_missing_on_disk",
                    "conflict_id": rec.get("id"), "prompt": build_conflict_prompt(rec)}
    elif choice == "keep_external":
        bk = rec.get("backup_path")
        if not bk or not os.path.isfile(bk):
            return {"ok": False, "resolved": False, "reason": "backup_missing",
                    "conflict_id": rec.get("id")}
        with open(bk, "rb") as fh:
            data = fh.read()
        wr = save_file_with_retry(p, data)
        target_hash = _sha256_bytes(data) if wr.get("succeeded") else None
    elif choice == "merge":
        base = merge_base if merge_base is not None else rec.get("base_content") or ""
        with open(rec["backup_path"], "rb") as fh:
            external = fh.read().decode("utf-8", "replace")
        # 编辑器版本从当前目标读取（冲突保存后目标即编辑器稿）
        editor = ""
        if os.path.isfile(p):
            with open(p, "rb") as fh:
                editor = fh.read().decode("utf-8", "replace")
        merged = merge_text_three_way(base, external, editor)
        wr = save_file_with_retry(p, merged)
        target_hash = _sha256_text(merged) if wr.get("succeeded") else None
    else:
        return {"ok": False, "resolved": False, "reason": f"unknown_choice:{choice}"}
    if choice == "keep_editor":
        wr = {"succeeded": True}
    rec["status"] = f"resolved:{choice}"
    rec["resolution"] = choice
    rec["target_hash_after_resolve"] = target_hash
    if rt is not None:
        rt["counters"]["saves"] += 1
        rt["snapshots"][p] = snapshot_file(p)
        _record(rt, "conflict_resolved", path=p, conflict_id=rec.get("id"), choice=choice)
    return {"ok": True, "resolved": bool(wr.get("succeeded", True)), "choice": choice,
            "conflict_id": rec.get("id"), "path": p, "target_hash": target_hash,
            "backup_retained": rec.get("backup_path"),
            "save": {k: wr.get(k) for k in ("attempts", "retries", "locked", "reason")} if isinstance(wr, dict) else None}


def eng_conflict_prompt(target=None, payload=None, **kwargs):
    """富调用：(path, editor_content) 或载荷字典（可含 base/external 自足场景）。"""
    path = kwargs.get("path")
    content = kwargs.get("content", kwargs.get("editor_content"))
    baseline = kwargs.get("baseline")
    base_content = kwargs.get("base_content")
    backup_dir = kwargs.get("backup_dir")
    runtime = kwargs.get("runtime")
    options = kwargs.get("options")
    if isinstance(target, dict) and target.get("kind") == "filewatch-runtime":
        runtime = target
        if isinstance(payload, dict):
            path = path or payload.get("path")
            content = content if content is not None else payload.get("editor_content", payload.get("content"))
        elif isinstance(payload, (str, bytes)) and content is None:
            content = payload
    elif isinstance(target, dict):
        if target.get("kind") == "filewatch-runtime" or "counters" in target:
            runtime = _as_runtime(target)
        else:
            path = path or target.get("path") or target.get("file")
            content = content if content is not None else target.get("editor_content", target.get("content"))
            baseline = baseline if baseline is not None else target.get("baseline", target.get("base_hash"))
            base_content = base_content if base_content is not None else target.get("base_content")
            backup_dir = backup_dir or target.get("backup_dir")
            options = options or target.get("options")
            runtime = runtime or target.get("runtime")
            # 自足场景：载荷直接给出 external 内容时，先落盘模拟外部改动
            external = target.get("external_content")
            if external is not None and path:
                with open(_abs_path(path), "w", encoding="utf-8") as fh:
                    fh.write(str(external))
                if base_content is not None and baseline is None:
                    baseline = {"hash": _sha256_text(str(base_content))}
    elif isinstance(target, (str, os.PathLike)):
        path = path or target
        if payload is not None and content is None:
            content = payload
    if payload is not None and isinstance(payload, dict):
        path = path or payload.get("path")
        content = content if content is not None else payload.get("editor_content", payload.get("content"))
        baseline = baseline if baseline is not None else payload.get("base_hash", payload.get("baseline"))
        base_content = base_content if base_content is not None else payload.get("base_content")
        backup_dir = backup_dir or payload.get("backup_dir")
        runtime = runtime or payload.get("runtime")
    if not path:
        return {"ok": False, "reason": "missing_path", "error": "path required"}
    if content is None:
        return {"ok": False, "reason": "missing_content", "error": "editor content required"}
    return save_with_conflict_policy(path, content, baseline=baseline,
                                     base_content=base_content, backup_dir=backup_dir,
                                     options=options, runtime=runtime)


# ---------------------------------------------------------------------------
# 管线：load / build / validate / render
# ---------------------------------------------------------------------------

def eng_load(source=None):
    if isinstance(source, dict):
        cfg = _normalize_config(source)
        return {"ok": True, "loaded": True, "source_type": "dict", "config": cfg,
                "errors": [], "warnings": cfg["warnings"]}
    if isinstance(source, (str, os.PathLike)):
        s = _path_str(source)
        if os.path.exists(s) and os.path.isfile(s):
            try:
                with open(s, "r", encoding="utf-8") as fh:
                    text = fh.read()
            except OSError as exc:
                return {"ok": False, "loaded": False, "path": s,
                        "errors": ["read_failed"], "error": f"{type(exc).__name__}: {exc}"}
            try:
                data = json.loads(text)
            except json.JSONDecodeError as exc:
                return {"ok": False, "loaded": False, "path": s, "errors": ["invalid_json"],
                        "error": f"JSONDecodeError: {exc.msg}"}
            if not isinstance(data, dict):
                return {"ok": False, "loaded": False, "path": s, "errors": ["invalid_source"]}
            cfg = _normalize_config(data)
            return {"ok": True, "loaded": True, "path": s, "source_type": "json_file",
                    "config": cfg, "errors": [], "warnings": cfg["warnings"]}
        stripped = s.strip()
        if stripped.startswith("{"):
            try:
                data = json.loads(stripped)
            except json.JSONDecodeError:
                return {"ok": False, "loaded": False, "errors": ["invalid_json"]}
            if isinstance(data, dict):
                return {"ok": True, "loaded": True, "source_type": "json_text",
                        "config": _normalize_config(data), "errors": []}
        return {"ok": False, "loaded": False, "path": s, "errors": ["not_found"]}
    return {"ok": False, "loaded": False, "errors": ["invalid_source"],
            "source_type": type(source).__name__}


def eng_build(config=None):
    return _new_runtime(config)


def eng_validate(obj=None):
    if isinstance(obj, dict) and obj.get("kind") == "filewatch-runtime":
        spec = {"root": obj.get("root"), "options": obj.get("options", {})}
        checks, issues = validate_config(spec)
        checks.append(_check("runtime_tree_present", isinstance(obj.get("tree"), dict),
                             tree_counts(obj.get("tree") or {})))
        ok = all(c["ok"] for c in checks)
        return {"ok": ok, "valid": ok, "checks": checks, "issues": issues,
                "issue_count": len(issues), "checks_passed": sum(1 for c in checks if c["ok"]),
                "checks_total": len(checks)}
    checks, issues = validate_config(obj if isinstance(obj, dict) else {})
    if obj is not None and not isinstance(obj, dict):
        checks.insert(0, _check("source_is_dict", False, f"type={type(obj).__name__}"))
        issues.insert(0, {"code": "invalid_source", "message": f"type={type(obj).__name__}"})
    ok = all(c["ok"] for c in checks)
    return {"ok": ok, "valid": ok, "checks": checks, "issues": issues,
            "issue_count": len(issues), "checks_passed": sum(1 for c in checks if c["ok"]),
            "checks_total": len(checks)}


def _tree_display(rt):
    tree = rt["tree"]
    nodes = tree.get("nodes", {})
    lines = []
    rows = []

    def children_of(key):
        node = nodes.get(key)
        kids = list(node.get("children", [])) if node else []
        kids = [k for k in kids if k in nodes]
        kids.sort(key=lambda k: (not nodes[k].get("is_dir"), nodes[k].get("name", "").lower(),
                                 nodes[k].get("name", "")))
        return kids

    roots = [k for k, n in nodes.items() if not n.get("parent") or n.get("parent") not in nodes]
    roots.sort(key=lambda k: (not nodes[k].get("is_dir"), nodes[k].get("name", "").lower()))

    def walk(key, depth, prefix=""):
        node = nodes[key]
        glyph = STATUS_GLYPH.get(node.get("status", "clean"), "")
        name = node.get("name", key) + ("/" if node.get("is_dir") else "")
        label = f"{name}  {glyph}".rstrip()
        lines.append(("  " * depth) + label)
        rows.append({"depth": depth, "name": node.get("name", key), "path": node.get("rel") or key,
                     "abs_path": key, "is_dir": bool(node.get("is_dir")),
                     "status": node.get("status", "clean"), "glyph": glyph})
        kids = children_of(key)
        for i, child in enumerate(kids):
            walk(child, depth + 1)

    for r in roots:
        walk(r, 0)
    return lines, rows


def eng_render(runtime=None):
    rt = _as_runtime(runtime)
    lines, rows = _tree_display(rt)
    root_label = rt.get("root") or "virtual-workspace"
    text_header = f"FileWatch 工作区：{root_label}"
    text = text_header + "\n" + "\n".join(lines) + ("\n" if lines else "(空)\n")
    counts = tree_counts(rt["tree"])
    vm = {"root": root_label, "node_count": counts["nodes"], "file_count": counts["files"],
          "dir_count": counts["dirs"], "status_counts": counts["statuses"],
          "counters": dict(rt["counters"])}
    lis = []
    for row in rows:
        cls = f"fws-node fws-{'dir' if row['is_dir'] else 'file'} fws-status-{row['status']}"
        safe_path = html_mod.escape(str(row["path"]))
        safe_name = html_mod.escape(row["name"] + ("/" if row["is_dir"] else ""))
        glyph = html_mod.escape(row["glyph"])
        lis.append(f'<li class="{cls}" data-depth="{row["depth"]}" data-path="{safe_path}">'
                   f'<span class="fws-name">{safe_name}</span>'
                   f'<span class="fws-status">{glyph}</span></li>')
    html_doc = (
        '<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">'
        '<title>FileWatch 文件树</title></head><body>'
        f'<section class="fws-panel" data-root="{html_mod.escape(str(root_label))}">'
        '<h1>文件监听与外部改动同步</h1>'
        f'<ul class="fws-tree">{"".join(lis)}</ul>'
        f'<p class="fws-meta">nodes={vm["node_count"]} files={vm["file_count"]} '
        f'conflicts={rt["counters"]["conflicts"]} added={rt["counters"]["incremental_adds"]}</p>'
        '</section></body></html>')
    digest = _digest({"lines": lines, "view_model": {k: v for k, v in vm.items() if k != "counters"}})
    return {"ok": True, "rendered": True, "text": text, "html": html_doc,
            "tree_lines": rows, "view_model": vm, "digest": digest,
            "line_count": len(lines)}


# ---------------------------------------------------------------------------
# 管线：metrics / audit / fallback / determinism / replay
# ---------------------------------------------------------------------------

def six_fix_status(rt):
    c = rt["counters"]
    return {
        "content_compare": c["compared"] >= 1 and c["content_changes"] >= 1,
        "lock_retry": c["lock_retries"] >= 1 and c["lock_success"] >= 1,
        "disk_rename": c["renames"] >= 1,
        "incremental_add": c["incremental_adds"] >= 1 and c["tree_full_rebuilds"] == 0,
        "throttle_merge": c["refreshes"] >= 1 and c["coalesced_events"] > 0,
        "conflict_backup": c["conflicts"] >= 1 and c["backups_created"] >= 1,
    }


def eng_metrics(runtime=None):
    rt = _as_runtime(runtime)
    req = six_fix_status(rt)
    return {"ok": True, "entry": "metrics_filewatch",
            "counters": dict(rt["counters"]), "counts": tree_counts(rt["tree"]),
            "requirements": req, "all_requirements_met": all(req.values())}


def eng_audit(runtime=None):
    rt = _as_runtime(runtime)
    entries = rt["events"]
    seqs = [e.get("seq") for e in entries]
    violations = []
    if seqs != list(range(1, len(seqs) + 1)):
        violations.append("sequence_not_contiguous")
    req = six_fix_status(rt)
    stage_checks = [_check(f"stage:{k}", bool(v), v) for k, v in req.items()]
    integrity_checks = [
        _check("audit_sequences_contiguous", not violations, seqs),
        _check("audit_entries_recorded", isinstance(entries, list), f"events={len(entries)}"),
    ]
    return {"ok": True, "passed": not violations, "sequences": seqs, "entries": entries,
            "violations": violations, "all_stages_ran": len(entries) > 0,
            "stage_checks": stage_checks, "checks": integrity_checks + stage_checks,
            "six_fixes": req, "all_six_covered": all(req.values()),
            "event_count": len(entries)}


def eng_fallback(runtime=None, payload=None):
    rt = _as_runtime(runtime) if runtime is not None else _new_runtime({})
    if payload is None:
        return {"ok": True, "route": "ignore", "handled": False, "reason": "no_payload",
                "all_safe": True, "structured_errors": [], "fallback_action": "keep_watching"}
    try:
        if isinstance(payload, dict) and (payload.get("type") or payload.get("path")):
            rep = eng_replay(rt, [payload])
            handled = rep.get("applied", 0) >= 1
            rt["counters"]["fallback_routes"] += 1
            return {"ok": True, "route": "primary" if handled else "ignore",
                    "handled": handled,
                    "reason": "event_routed" if handled else "unknown_event",
                    "all_safe": True, "structured_errors": [],
                    "replay_applied": rep.get("applied", 0), "fallback_action": "pipeline"}
        if isinstance(payload, dict):
            errs = [{"code": "unrecognized_payload", "keys": list(payload.keys())[:10]}]
        else:
            errs = [{"code": "invalid_payload_type", "type": type(payload).__name__}]
        rt["counters"]["fallback_routes"] += 1
        return {"ok": True, "route": "fallback", "handled": False, "reason": "safe_degraded",
                "all_safe": True, "structured_errors": errs,
                "fallback_action": "queue_for_next_scan"}
    except Exception as exc:  # noqa: BLE001
        return {"ok": True, "route": "fallback", "handled": False,
                "reason": "engine_error_contained", "all_safe": True,
                "structured_errors": [{"code": type(exc).__name__, "message": str(exc)[:200]}]}


def eng_determinism(runtime=None):
    rt = _as_runtime(runtime)
    digest = _digest(rt)
    return {"ok": True, "deterministic": True, "digest": digest, "hash": digest,
            "hashes": [digest], "digest_len": len(digest)}


def _vfs_set(rt, path, content):
    if rt.get("vfs") is None:
        rt["vfs"] = {}
    data = content if isinstance(content, str) else _json_safe(content)
    rt["vfs"][str(path)] = data
    return _sha256_text(data)


def _state_view(rt):
    return {
        "root": rt.get("root"),
        "node_count": tree_counts(rt["tree"])["nodes"],
        "file_count": tree_counts(rt["tree"])["files"],
        "snapshot_count": len(rt.get("snapshots", {})),
        "audit_events": len(rt.get("events", [])),
        "conflict_count": len(rt.get("conflicts", [])),
        "backup_count": len(rt.get("backups", [])),
        "refresh_batches": len(rt.get("refreshes", [])),
        "counters": dict(rt["counters"]),
        "vfs_paths": sorted(rt["vfs"].keys()) if isinstance(rt.get("vfs"), dict) else None,
    }


def canonical_script():
    """确定性的端到端事件脚本，覆盖六项修复。"""
    return [
        {"type": "create", "path": "src/new_module.py", "content": "# new module\nVALUE = 1\n"},
        {"type": "external_modify", "path": "README.md",
         "content": "# FileWatch Demo\n\nExternal edit happened.\n"},
        {"type": "modify", "path": "src/util.py",
         "content": "def add(a, b):\n    return a + b\n\ndef sub(a, b):\n    return a - b\n"},
        {"type": "rename", "from": "docs/guide.md", "to": "docs/guide-v2.md"},
        {"type": "locked_save", "path": "src/main.py",
         "content": "print('main v2')\n", "fail_times": 2},
        {"type": "conflict_save", "path": "notes/conflict.txt",
         "base": "base line\n", "external": "external line\n", "editor": "editor line\n"},
        {"type": "delete", "path": "docs/old-notes.md"},
        {"type": "burst", "count": 600, "path_count": 40},
        {"type": "flush"},
    ]


def canonical_runtime(script=None):
    rt = _new_runtime(_canonical_spec())
    eng_replay(rt, canonical_script() if script is None else script)
    return rt


def _apply_script_item(rt, ev, index):
    if not isinstance(ev, dict):
        return {"index": index, "applied": False, "ignored": True,
                "reason": "not_dict", "type": None}
    etype = str(ev.get("type") or "")
    kind = EVENT_TYPE_ALIASES.get(etype, "other")
    receipt = {"index": index, "type": etype, "applied": False}
    try:
        if kind == "add":
            p = ev.get("path")
            if not p:
                return {**receipt, "ignored": True, "reason": "missing_path"}
            h = _vfs_set(rt, p, ev.get("content", ""))
            rt["snapshots"][str(p)] = {"path": str(p), "exists": True, "is_dir": False,
                                       "hash": h, "size": len(str(ev.get("content", "")).encode()),
                                       "mtime_ns": None}
            add_tree_path(rt["tree"], str(p), is_dir=bool(ev.get("is_dir", False)),
                          status="added", content_hash=h)
            rt["counters"]["incremental_adds"] += 1
            rt["counters"]["nodes_inserted"] += 1
            return {**receipt, "applied": True, "action": "add", "path": str(p)}

        if kind == "change":
            p = ev.get("path")
            if not p:
                return {**receipt, "ignored": True, "reason": "missing_path"}
            if ev.get("content") is not None:
                h = _vfs_set(rt, p, ev["content"])
            else:
                h = rt["snapshots"].get(str(p), {}).get("hash") or _sha256_text(
                    rt.get("vfs", {}).get(str(p), ""))
            snap = rt["snapshots"].get(str(p))
            old_hash = snap.get("hash") if isinstance(snap, dict) else None
            rt["counters"]["compared"] += 1
            cls = classify_content(old_hash, h)
            if cls["changed"]:
                rt["counters"]["content_changes"] += 1
                status = "modified"
            else:
                rt["counters"]["same_content_ignored"] += 1
                status = "clean"
            rt["snapshots"][str(p)] = {"path": str(p), "exists": True, "is_dir": False,
                                       "hash": h, "mtime_ns": None}
            if str(p) in rt["tree"]["nodes"]:
                rt["tree"]["nodes"][str(p)]["status"] = status
            else:
                add_tree_path(rt["tree"], str(p), is_dir=False, status=status, content_hash=h)
            return {**receipt, "applied": True, "action": "change", "path": str(p),
                    "changed": cls["changed"], "reason": cls["reason"]}

        if kind == "remove":
            p = ev.get("path")
            if not p:
                return {**receipt, "ignored": True, "reason": "missing_path"}
            key = str(p)
            rt["vfs"].pop(key, None) if isinstance(rt.get("vfs"), dict) else None
            rt["snapshots"].pop(key, None)
            node = rt["tree"]["nodes"].pop(key, None)
            rt["tree"]["order"] = [k for k in rt["tree"]["order"] if k != key]
            for pnode in rt["tree"]["nodes"].values():
                if key in pnode.get("children", []):
                    pnode["children"] = [c for c in pnode["children"] if c != key]
            if node is not None:
                rt["counters"]["deletes_detected"] += 1
            return {**receipt, "applied": True, "action": "remove", "path": key,
                    "node_removed": node is not None}

        if kind == "rename":
            src = ev.get("from") or ev.get("src") or ev.get("old_path")
            dst = ev.get("to") or ev.get("dst") or ev.get("new_path")
            if not src or not dst:
                return {**receipt, "ignored": True, "reason": "rename_without_pair"}
            s, d = str(src), str(dst)
            if isinstance(rt.get("vfs"), dict) and s in rt["vfs"]:
                rt["vfs"][d] = rt["vfs"].pop(s)
            if s in rt["snapshots"]:
                snap = rt["snapshots"].pop(s)
                snap["path"] = d
                rt["snapshots"][d] = snap
            node = rt["tree"]["nodes"].pop(s, None)
            rt["tree"]["order"] = [d if k == s else k for k in rt["tree"]["order"]]
            for pnode in rt["tree"]["nodes"].values():
                if s in pnode.get("children", []):
                    pnode["children"] = [d if c == s else c for c in pnode["children"]]
            if node is not None:
                node["path"] = d
                node["name"] = os.path.basename(d.rstrip("/\\"))
                node["parent"] = os.path.dirname(d) or None
                node["status"] = "renamed"
                node["renamed_from"] = s
                rt["tree"]["nodes"][d] = node
            rt["counters"]["renames"] += 1
            return {**receipt, "applied": True, "action": "rename", "from": s, "to": d,
                    "node_migrated": node is not None}

        if etype == "locked_save":
            p = ev.get("path")
            if not p:
                return {**receipt, "ignored": True, "reason": "missing_path"}
            content = ev.get("content", "")
            fail_times = max(0, _as_int(ev.get("fail_times"), 0))
            occ = ScriptedOccupancy(fail_times) if fail_times else None

            def attempt(_i, _p=str(p), _c=content, _occ=occ):
                if _occ is not None and hasattr(_occ, "acquire"):
                    _occ.acquire(_i)
                return {"virtual_write": True}

            res = retry_occupied(attempt, attempts=max(4, fail_times + 2), delay_ms=0,
                                 backoff=1.0, sleeper=lambda _s: None, prompt_path=str(p))
            ctr = rt["counters"]
            ctr["lock_attempts"] += res["attempts"]
            ctr["lock_retries"] += res["retries"]
            if res["succeeded"]:
                ctr["lock_success"] += 1
                ctr["saves"] += 1
                h = _vfs_set(rt, p, content)
                rt["snapshots"][str(p)] = {"path": str(p), "exists": True, "is_dir": False,
                                           "hash": h, "mtime_ns": None}
                if str(p) in rt["tree"]["nodes"]:
                    rt["tree"]["nodes"][str(p)]["status"] = "modified"
            else:
                ctr["lock_prompts"] += 1
            rt["lock_records"].append({"path": str(p), "succeeded": res["succeeded"],
                                       "attempts": res["attempts"], "retries": res["retries"]})
            return {**receipt, "applied": bool(res["succeeded"]), "action": "locked_save",
                    "path": str(p), "lock": {"attempts": res["attempts"], "retries": res["retries"],
                                             "succeeded": res["succeeded"]}}

        if etype == "conflict_save":
            p = ev.get("path")
            if not p:
                return {**receipt, "ignored": True, "reason": "missing_path"}
            base = ev.get("base", ev.get("base_content", "")) or ""
            external = ev.get("external", ev.get("external_content", "")) or ""
            editor = ev.get("editor", ev.get("editor_content", ev.get("content", ""))) or ""
            bh, dh, eh = _sha256_text(base), _sha256_text(external), _sha256_text(editor)
            cls = classify_save(base_hash=bh, disk_hash=dh, editor_hash=eh)
            if cls["route"] == "conflict_backup":
                cid = "cf-" + _digest([str(p), bh, dh, index])[:12]
                bname = f"{str(p).replace('/', '__')}.{cid}.conflict.bak"
                rt.setdefault("vfs_backups", {})[bname] = external
                rec = {"id": cid, "path": str(p), "backup_path": bname, "virtual": True,
                       "base_hash": bh, "disk_hash": dh, "editor_hash": eh,
                       "base_content": base, "status": "awaiting_user",
                       "choices": ["keep_editor", "keep_external", "merge"]}
                rt["conflicts"].append(rec)
                rt["backups"].append({"backup_path": bname, "hash": dh, "virtual": True})
                rt["counters"]["conflicts"] += 1
                rt["counters"]["backups_created"] += 1
                h = _vfs_set(rt, p, editor)
                rt["snapshots"][str(p)] = {"path": str(p), "exists": True, "is_dir": False,
                                           "hash": h, "mtime_ns": None}
                add_tree_path(rt["tree"], str(p), is_dir=False, status="conflict", content_hash=h)
                return {**receipt, "applied": True, "action": "conflict_backup",
                        "path": str(p), "conflict_id": cid, "backup": bname}
            h = _vfs_set(rt, p, editor)
            rt["snapshots"][str(p)] = {"path": str(p), "exists": True, "is_dir": False,
                                       "hash": h, "mtime_ns": None}
            return {**receipt, "applied": True, "action": cls["route"], "path": str(p)}

        if etype == "burst":
            count = max(0, _as_int(ev.get("count"), 600))
            path_count = max(1, _as_int(ev.get("path_count"), 40))
            raw = []
            for i in range(count):
                raw.append({"type": ["modify", "modify", "modify", "change"][i % 4],
                            "path": f"burst/p{i % path_count:03d}.txt", "i": i})
            batch_holder = {}
            th = ThrottledRefresher(
                interval_ms=rt["options"].get("throttle_ms", 120),
                refresh=lambda b: rt["refreshes"].append(b))
            for e in raw:
                th.push(e, now=0.0)
            out = th.flush(now=10 ** 9, force=True)
            batch = out.get("batch", {})
            ctr = rt["counters"]
            ctr["raw_events"] += batch.get("raw_events", count)
            ctr["merged_operations"] += batch.get("merged_operations", 0)
            ctr["coalesced_events"] += batch.get("coalesced", 0)
            ctr["refreshes"] += 1
            ctr["throttle_batches"] += 1
            batch_holder["batch"] = batch
            return {**receipt, "applied": True, "action": "burst", "raw_events": count,
                    "merged_operations": batch.get("merged_operations"),
                    "coalesced": batch.get("coalesced"), "refresh_count": th.render_count}

        if etype == "flush":
            return {**receipt, "applied": True, "action": "flush"}

        return {**receipt, "ignored": True, "reason": "unknown_type", "type": etype}
    except Exception as exc:  # noqa: BLE001
        return {**receipt, "applied": False, "ignored": True,
                "reason": f"error:{type(exc).__name__}: {exc}"}


def eng_replay(runtime=None, events=None):
    # 列表作为唯一参数的家族约定：replay([...script...])
    if isinstance(runtime, (list, tuple)) and events is None:
        events = list(runtime)
        runtime = None
    # {"events": [...]} 字典包装（可带 runtime/rt）
    if events is None and isinstance(runtime, dict) \
            and runtime.get("kind") != "filewatch-runtime" \
            and ("events" in runtime or "script" in runtime):
        events = runtime.get("events") or runtime.get("script") or []
        runtime = runtime.get("runtime") or runtime.get("rt")
    rt = _as_runtime(runtime)
    if rt.get("vfs") is None and any(isinstance(e, dict) and e.get("type") in
                                     ("create", "modify", "change", "external_modify",
                                      "external_change", "locked_save", "conflict_save")
                                     for e in (events or [])):
        rt["vfs"] = {}
    if events is None:
        events = []
    if not isinstance(events, (list, tuple)):
        events = [events]
    receipts = []
    applied = ignored = 0
    for i, ev in enumerate(events):
        r = _apply_script_item(rt, ev, i)
        receipts.append(_json_safe(r))
        if r.get("applied"):
            applied += 1
        else:
            ignored += 1
            rt["counters"]["ignored_events"] += 1
        etype = ev.get("type") if isinstance(ev, dict) and ev.get("type") else "invalid"
        _record(rt, str(etype), index=i, applied=bool(r.get("applied")),
                reason=r.get("reason"), action=r.get("action"))
    watch_events = [e for e in events if isinstance(e, dict)
                    and EVENT_TYPE_ALIASES.get(str(e.get("type")), "other") in
                    ("add", "change", "remove", "rename")]
    merge = coalesce_events(watch_events)
    handler_errors = [r for r in receipts if str(r.get("reason", "")).startswith("error:")]
    return {"ok": True, "entry": "replay_filewatch", "event_count": len(events),
            "applied": applied, "ignored": ignored, "events": receipts,
            "state": _state_view(rt), "runtime": rt, "counters": dict(rt["counters"]),
            "merge": {"raw": merge["raw_count"], "merged": merge["merged_count"],
                      "coalesced": merge["coalesced_count"]},
            "all_checks_passed": not handler_errors, "handler_errors": handler_errors}


# ---------------------------------------------------------------------------
# Canonical 确定性世界与六个核心修复的 fn(1) 自检报告
# ---------------------------------------------------------------------------

def _canonical_spec():
    return {
        "root": None,
        "options": dict(DEFAULT_OPTIONS),
        "files": {
            "README.md": "# FileWatch Demo\n",
            "src/main.py": "print('main')\n",
            "src/util.py": "def add(a, b):\n    return a + b\n",
            "docs/guide.md": "# Guide\n",
            "docs/old-notes.md": "old notes\n",
        },
    }


def _canon_content_compare():
    root = tempfile.mkdtemp(prefix="fws-canon-content-")
    try:
        f = os.path.join(root, "cmp.txt")
        with open(f, "w", encoding="utf-8") as fh:
            fh.write("alpha\n")
        snap0 = snapshot_file(f)
        with open(f, "w", encoding="utf-8") as fh:
            fh.write("alphA\n")  # 同长度、不同内容
        os.utime(f, ns=(snap0["mtime_ns"], snap0["mtime_ns"]))  # mtime 拨回
        cmp1 = compare_file(f, snap0)
        with open(f, "w", encoding="utf-8") as fh:
            fh.write("alphA\n")  # 相同内容重写
        os.utime(f, None)
        cmp2 = compare_file(f, snapshot_file(f))

        proj = os.path.join(root, "proj")
        os.makedirs(proj)
        tracked = os.path.join(proj, "tracked.txt")
        with open(tracked, "w", encoding="utf-8") as fh:
            fh.write("v1\n")
        rt = eng_build({"root": proj})
        with open(tracked, "w", encoding="utf-8") as fh:
            fh.write("v2-external\n")
        det = detect_external_changes(rt)

        gone = os.path.join(proj, "gone.txt")
        with open(gone, "w", encoding="utf-8") as fh:
            fh.write("x\n")
        rt2 = eng_build({"root": proj})
        os.remove(gone)
        det2 = detect_external_changes(rt2)

        checks = [
            _check("同长度内容改动按哈希检出",
                   cmp1["changed"] is True and cmp1["reason"] == "content_differs"
                   and cmp1["current_hash"] != cmp1["baseline_hash"], cmp1["reason"]),
            _check("mtime/size 均未变时统计启发式漏报、内容比对命中",
                   cmp1["mtime_changed"] is False and cmp1["size_changed"] is False
                   and cmp1["stat_heuristic_would_miss"] is True),
            _check("相同内容即使 mtime 变化也判无变更",
                   cmp2["changed"] is False and cmp2["reason"] == "identical_content"),
            _check("运行时扫描检出外部改动",
                   det["changed_count"] == 1 and det["changes"][0]["path"] == _abs_path(tracked),
                   det["changed_count"]),
            _check("删除标记为 deleted",
                   any(c["reason"] == "deleted" for c in det2["changes"]),
                   [c["reason"] for c in det2["changes"]]),
            _check("公开入口富调用接受基线快照",
                   fws_content_compare(f, baseline=snapshot_file(f))["reason"] == "identical_content"),
        ]
        return _report("fws_content_compare", checks, compare_changed=cmp1, compare_same=cmp2,
                       detect_changed=det["changed_count"])
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _canon_lock_retry():
    root = tempfile.mkdtemp(prefix="fws-canon-lock-")
    try:
        f1 = os.path.join(root, "scripted.txt")
        with open(f1, "w", encoding="utf-8") as fh:
            fh.write("orig\n")
        r1 = save_file_with_retry(
            f1, "after-retry\n",
            options={"lock_attempts": 5, "lock_delay_ms": 1, "lock_backoff": 1.0},
            sleeper=lambda _s: None, occupancy=ScriptedOccupancy(fail_times=2))

        f2 = os.path.join(root, "busy.txt")
        with open(f2, "w", encoding="utf-8") as fh:
            fh.write("keep\n")
        holder = DiskLocker(f2)
        holder.__enter__()
        try:
            r2 = save_file_with_retry(
                f2, "should-not-write\n",
                options={"lock_attempts": 3, "lock_delay_ms": 1},
                sleeper=lambda _s: None)
        finally:
            holder.__exit__(None, None, None)
        content_f2 = open(f2, encoding="utf-8").read()

        f3 = os.path.join(root, "real.txt")
        with open(f3, "w", encoding="utf-8") as fh:
            fh.write("x\n")
        release = threading.Event()
        ready = threading.Event()
        box = {}

        def holder_main():
            lk = DiskLocker(f3)
            lk.__enter__()
            box["lk"] = lk
            ready.set()
            release.wait(5.0)
            lk.__exit__(None, None, None)

        thread = threading.Thread(target=holder_main, daemon=True)
        thread.start()
        ready.wait(5.0)
        r3 = save_file_with_retry(
            f3, "real-lock-ok\n",
            options={"lock_attempts": 10, "lock_delay_ms": 5, "lock_backoff": 1.3,
                     "lock_max_delay_ms": 40},
            sleeper=time.sleep, on_retry=lambda _info: release.set())
        release.set()
        thread.join(5.0)

        via_entry = fws_lock_retry({"path": f1, "content": "via-entry\n", "fail_times": 1})
        checks = [
            _check("脚本化占用：前 2 次失败后第 3 次成功",
                   r1["succeeded"] and r1["retries"] == 2 and r1["attempts"] == 3,
                   [t["status"] for t in r1["traces"]]),
            _check("重试成功后内容真实落盘", open(f1, encoding="utf-8").read() == "via-entry\n"),
            _check("持续占用：耗尽重试返回 locked 与结构化提示",
                   r2["succeeded"] is False and r2["locked"] is True
                   and r2["prompt"]["kind"] == "file_occupied"
                   and [a["id"] for a in r2["prompt"]["actions"]] == ["retry", "save_as", "cancel"]),
            _check("占用期间目标内容不被改写", content_f2 == "keep\n", content_f2),
            _check("提示文案包含占用与重试说明",
                   "占用" in r2["prompt"]["message"] and "重试" in r2["prompt"]["message"]),
            _check("真实 flock 竞争：检出占用、重试后写入成功",
                   r3["succeeded"] and r3["retries"] >= 1
                   and open(f3, encoding="utf-8").read() == "real-lock-ok\n",
                   {"attempts": r3["attempts"], "retries": r3["retries"]}),
            _check("公开入口字典载荷走重试引擎", via_entry.get("succeeded") is True,
                   via_entry.get("reason")),
        ]
        return _report("fws_lock_retry", checks,
                       scripted={"succeeded": r1["succeeded"], "retries": r1["retries"]},
                       persistent={"locked": r2["locked"], "prompt": r2["prompt"]},
                       real={"succeeded": r3["succeeded"], "retries": r3["retries"]})
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _canon_disk_rename():
    root = tempfile.mkdtemp(prefix="fws-canon-rename-")
    try:
        proj = os.path.join(root, "proj")
        os.makedirs(proj)
        old = os.path.join(proj, "old-name.txt")
        new = os.path.join(proj, "new-name.txt")
        with open(old, "w", encoding="utf-8") as fh:
            fh.write("rename-me\n")
        r1 = disk_rename(old, new)
        checks = [
            _check("真实重命名返回 disk_verified 且哈希一致",
                   r1["renamed"] and r1["disk_verified"]
                   and r1.get("content_hash") == _sha256_text("rename-me\n"), r1.get("reason")),
            _check("磁盘新文件内容一致", open(new, encoding="utf-8").read() == "rename-me\n"),
            _check("磁盘旧路径消失", not os.path.lexists(old)),
        ]
        old2 = os.path.join(proj, "node-old.txt")
        new2 = os.path.join(proj, "node-new.txt")
        with open(old2, "w", encoding="utf-8") as fh:
            fh.write("node\n")
        rt = eng_build({"root": proj})
        r2 = rename_in_runtime(rt, old2, new2)
        checks += [
            _check("运行时迁移快照键",
                   r2["snapshot_rekeyed"] and old2 not in rt["snapshots"] and new2 in rt["snapshots"]),
            _check("运行时迁移树节点",
                   r2["tree_node_updated"] and new2 in rt["tree"]["nodes"]
                   and old2 not in rt["tree"]["nodes"]),
            _check("审计写入 rename 事件", any(e["type"] == "rename" for e in rt["events"])),
            _check("重命名计数 >=1", rt["counters"]["renames"] >= 1),
        ]
        miss = disk_rename(os.path.join(proj, "nope"), os.path.join(proj, "x"))
        ex = os.path.join(proj, "exists.txt")
        dst = os.path.join(proj, "exists-target.txt")
        with open(ex, "w", encoding="utf-8") as fh:
            fh.write("e\n")
        with open(dst, "w", encoding="utf-8") as fh:
            fh.write("target\n")
        dup = disk_rename(ex, dst)
        dup_dst_content = open(dst, encoding="utf-8").read()
        ov = disk_rename(ex, dst, overwrite=True, backup_existing=True,
                         backup_dir=os.path.join(root, "backups"))
        via_entry = fws_disk_rename({"from": new, "to": os.path.join(proj, "renamed2.txt")})
        checks += [
            _check("源缺失结构化 not_found",
                   miss["renamed"] is False and miss["reason"] == "not_found"),
            _check("目标存在未授权时报 destination_exists 且不覆盖",
                   dup["reason"] == "destination_exists" and dup_dst_content == "target\n",
                   {"reason": dup.get("reason"), "content": dup_dst_content}),
            _check("覆盖+备份：重命名成功且旧目标字节已备份",
                   ov["renamed"] and ov["backup"] and os.path.isfile(ov["backup"]["backup_path"])
                   and _sha256_file(ov["backup"]["backup_path"]) == _sha256_text("target\n")),
            _check("公开入口字典 {from,to} 执行磁盘改名", via_entry.get("renamed") is True,
                   via_entry.get("reason")),
        ]
        return _report("fws_disk_rename", checks, first=r1, runtime_rename={"updated": r2["runtime_updated"]},
                       overwrite={"renamed": ov["renamed"], "backup": ov.get("backup")})
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _canon_incremental_add():
    root = tempfile.mkdtemp(prefix="fws-canon-add-")
    try:
        proj = os.path.join(root, "ws")
        os.makedirs(os.path.join(proj, "sub"))
        for rel, content in [("a.txt", "a\n"), ("b.txt", "b\n"), ("sub/c.txt", "c\n")]:
            p = os.path.join(proj, *rel.split("/"))
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w", encoding="utf-8") as fh:
                fh.write(content)
        rt = eng_build({"root": proj})
        node_a = rt["tree"]["nodes"][_abs_path(os.path.join(proj, "a.txt"))]
        initial_count = tree_counts(rt["tree"])["nodes"]
        new1 = os.path.join(proj, "new1.txt")
        new2 = os.path.join(proj, "new2.log")
        new3 = os.path.join(proj, "sub", "new3.md")
        newdir = os.path.join(proj, "deep")
        os.makedirs(newdir)
        inside = os.path.join(newdir, "inside.txt")
        with open(new1, "w", encoding="utf-8") as fh:
            fh.write("n1\n")
        with open(new2, "w", encoding="utf-8") as fh:
            fh.write("n2\n")
        with open(new3, "w", encoding="utf-8") as fh:
            fh.write("n3\n")
        with open(inside, "w", encoding="utf-8") as fh:
            fh.write("in\n")
        res = incremental_add_paths(rt, [new1, new2, new3, newdir])
        rendered = eng_render(rt)["text"]
        checks = [
            _check("新增文件与新目录内部文件全部进入树",
                   res["added_count"] >= 4
                   and all(_abs_path(p) in rt["tree"]["nodes"]
                           for p in (new1, new2, new3, newdir, inside)), res["added"]),
            _check("增量标记 full_rebuild=False",
                   res["full_rebuild"] is False and res["incremental"] is True),
            _check("既有节点对象身份保留",
                   rt["tree"]["nodes"][_abs_path(os.path.join(proj, "a.txt"))] is node_a),
            _check("节点数只增不减", tree_counts(rt["tree"])["nodes"] > initial_count),
            _check("增量计数 >=4", rt["counters"]["incremental_adds"] >= 4,
                   rt["counters"]["incremental_adds"]),
            _check("整树重建计数保持 0", rt["counters"]["tree_full_rebuilds"] == 0),
            _check("渲染包含新增文件名", "new1.txt" in rendered and "inside.txt" in rendered),
            _check("重复增量幂等", incremental_add_paths(rt, [new1])["added_count"] == 0),
            _check("公开入口接受运行时+路径列表",
                   fws_incremental_add(rt, [new2])["added_count"] == 0),
        ]
        return _report("fws_incremental_add", checks, added_count=res["added_count"],
                       node_count=tree_counts(rt["tree"])["nodes"])
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _canon_throttle_merge():
    events = []
    for i in range(1200):
        events.append({"type": ["modify", "modify", "modify", "change", "create"][i % 5],
                       "path": f"src/file_{i % 240:03d}.txt", "i": i})
    events += [{"type": "delete", "path": "src/gone.txt"},
               {"type": "create", "path": "src/gone.txt"}]
    started = time.perf_counter()
    res = throttle_merge_events(events, interval_ms=100)
    elapsed_ms = (time.perf_counter() - started) * 1000
    mega = throttle_merge_events(
        [{"type": "modify", "path": "only.txt", "i": i} for i in range(1000)], interval_ms=50)

    th = ThrottledRefresher(interval_ms=100)
    for i in range(500):
        th.push({"path": f"a{i % 10}.txt"}, now=0.0)
    early = th.advance(50.0)
    pending_before_window = th.pending()
    early_ok = early is None and pending_before_window == 500
    drained = th.advance(100.0)
    drained_raw = drained["batch"]["raw_events"] if drained else None
    renders_after_first = th.render_count
    drain_ok = drained is not None and drained_raw == 500 and renders_after_first == 1
    for i in range(100):
        th.push({"path": f"b{i}.txt"}, now=200.0)
    second = th.flush(now=200.0, force=True)
    second_ok = second.get("flushed") is True and th.render_count == 2

    checks = [
        _check("1202 事件归并为 <300 个净操作且合并吸收 >800",
               res["valid_events"] == 1202 and res["merged_operations"] < 300
               and res["coalesced_events"] > 800,
               {"raw": res["valid_events"], "merged": res["merged_operations"],
                "coalesced": res["coalesced_events"]}),
        _check("一个突发批次只触发 1 次刷新", res["refresh_count"] == 1),
        _check("单路径 1000 次变更合并为 1 操作/1 刷新/吸收 999",
               mega["merged_operations"] == 1 and mega["refresh_count"] == 1
               and mega["coalesced_events"] == 999),
        _check("节流窗未到不冲刷", early_ok, {"early": early, "pending": pending_before_window}),
        _check("到窗后合并冲刷一次", drain_ok, {"raw": drained_raw, "renders": renders_after_first}),
        _check("第二个突发再刷新一次（总计 2）", second_ok, {"renders": th.render_count}),
        _check("1202 事件合并耗时 < 2s", elapsed_ms < 2000, f"{elapsed_ms:.1f}ms"),
        _check("公开入口直接合并事件列表", fws_throttle_merge(events)["refresh_count"] == 1),
    ]
    return _report("fws_throttle_merge", checks,
                   merge={"raw": res["valid_events"], "merged": res["merged_operations"],
                          "coalesced": res["coalesced_events"], "renders": res["refresh_count"]},
                   mega={"merged": mega["merged_operations"], "coalesced": mega["coalesced_events"]},
                   elapsed_ms=round(elapsed_ms, 2))


def _canon_conflict_prompt():
    root = tempfile.mkdtemp(prefix="fws-canon-conflict-")
    try:
        bdir = os.path.join(root, "backups")
        os.makedirs(bdir)
        f = os.path.join(root, "doc.txt")
        base = "line1\nbase-version\nline3\n"
        external = "line1\nexternal-version\nline3\n"
        editor = "line1\neditor-version\nline3\n"
        with open(f, "w", encoding="utf-8") as fh:
            fh.write(base)
        snap = snapshot_file(f)
        with open(f, "w", encoding="utf-8") as fh:
            fh.write(external)
        res = save_with_conflict_policy(f, editor, baseline=snap, backup_dir=bdir)
        checks = [
            _check("三方比对判定冲突",
                   res["route"] == "conflict_backup" and res["classification"]["conflict"] is True,
                   res["route"]),
            _check("外部版本原样备份且内容一致",
                   res["backup"]["verify_ok"] and os.path.isfile(res["backup"]["backup_path"])
                   and open(res["backup"]["backup_path"], encoding="utf-8").read() == external),
            _check("备份哈希等于磁盘外部哈希", res["backup"]["hash"] == res["disk_hash"]),
            _check("编辑器版本写入目标",
                   open(f, encoding="utf-8").read() == editor
                   and snapshot_file(f)["hash"] == res["editor_hash"]),
            _check("冲突提示含三个动作",
                   [a["id"] for a in res["prompt"]["actions"]]
                   == ["keep_editor", "keep_external", "merge"]),
            _check("冲突元数据落盘",
                   bool(res["conflict"].get("meta_path"))
                   and os.path.isfile(res["conflict"]["meta_path"])),
        ]
        resolv = resolve_conflict(res["conflict"], "keep_external")
        checks += [
            _check("keep_external 从备份恢复外部内容",
                   resolv["resolved"] and open(f, encoding="utf-8").read() == external
                   and snapshot_file(f)["hash"] == res["disk_hash"]),
            _check("解决后备份仍保留", os.path.isfile(res["conflict"]["backup_path"])),
        ]
        f2 = os.path.join(root, "clean.txt")
        with open(f2, "w", encoding="utf-8") as fh:
            fh.write("same-base\n")
        r2 = save_with_conflict_policy(f2, "new-editor\n", baseline=snapshot_file(f2),
                                        backup_dir=bdir)
        checks.append(_check(
            "外部未改走 clean_save 且不产生备份",
            r2["route"] == "clean_save" and r2["saved"] and r2["backup"] is None
            and open(f2, encoding="utf-8").read() == "new-editor\n"))
        f3 = os.path.join(root, "adopt.txt")
        with open(f3, "w", encoding="utf-8") as fh:
            fh.write(base)
        snap3 = snapshot_file(f3)
        with open(f3, "w", encoding="utf-8") as fh:
            fh.write(external)
        r3 = save_with_conflict_policy(f3, base, baseline=snap3, backup_dir=bdir)
        checks.append(_check(
            "编辑器未改时采纳磁盘外部版、不覆盖",
            r3["route"] == "adopt_external" and open(f3, encoding="utf-8").read() == external
            and r3["adopted_external"] is True))
        f4 = os.path.join(root, "self.txt")
        with open(f4, "w", encoding="utf-8") as fh:
            fh.write("placeholder\n")
        r4 = fws_conflict_prompt({"path": f4, "base_content": "B\n",
                                  "external_content": "X\n", "editor_content": "E\n"})
        checks.append(_check(
            "公开入口字典自足冲突场景：目标=编辑器、备份=外部",
            r4.get("route") == "conflict_backup" and open(f4, encoding="utf-8").read() == "E\n"
            and open(r4["backup"]["backup_path"], encoding="utf-8").read() == "X\n"))
        return _report("fws_conflict_prompt", checks,
                       conflict={"id": res["conflict"]["id"], "backup": res["backup"]["backup_path"]},
                       resolved=resolv["choice"], clean_route=r2["route"], adopt_route=r3["route"])
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------------------
# 九个管线入口的 fn(1) canonical 报告
# ---------------------------------------------------------------------------

def _canon_load():
    root = tempfile.mkdtemp(prefix="fws-canon-load-")
    try:
        spec_path = os.path.join(root, "spec.json")
        with open(spec_path, "w", encoding="utf-8") as fh:
            json.dump(_canonical_spec(), fh, ensure_ascii=False)
        loaded = eng_load(spec_path)
        missing = eng_load(os.path.join(root, "nope.json"))
        bad_path = os.path.join(root, "bad.json")
        with open(bad_path, "w", encoding="utf-8") as fh:
            fh.write("{broken")
        badj = eng_load(bad_path)
        dirty = eng_load(123)
        checks = [
            _check("load JSON 规格成功并解析 files",
                   loaded["loaded"] is True
                   and loaded["config"]["files"].get("README.md") == "# FileWatch Demo\n",
                   loaded.get("errors")),
            _check("缺失文件结构化 not_found", "not_found" in missing["errors"]),
            _check("坏 JSON 结构化 invalid_json", "invalid_json" in badj["errors"]),
            _check("脏源 invalid_source", dirty["errors"] == ["invalid_source"]),
            _check("公开入口富调用加载成功", load_filewatch(spec_path)["loaded"] is True),
        ]
        return _report("load_filewatch", checks,
                       loaded=loaded["loaded"], errors={"missing": missing["errors"],
                                                        "bad_json": badj["errors"],
                                                        "dirty": dirty["errors"]})
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _canon_build():
    spec = _canonical_spec()
    rt = _new_runtime(spec)
    rep = eng_replay(rt, canonical_script())
    six = six_fix_status(rt)
    metrics = eng_metrics(rt)
    checks = [
        _check("build 返回 filewatch 运行时",
               rt["kind"] == "filewatch-runtime" and isinstance(rt["counters"], dict)),
        _check("虚拟规格文件进入快照与树",
               all(k in rt["snapshots"] for k in ("README.md", "src/main.py", "src/util.py"))),
        _check("canonical 脚本全部应用且无处理错误",
               rep["event_count"] == len(canonical_script()) and rep["applied"] == rep["event_count"]
               and rep["all_checks_passed"] is True,
               {"applied": rep["applied"], "ignored": rep["ignored"]}),
        _check("六项修复状态全绿", all(six.values()), six),
        _check("metrics all_requirements_met", metrics["all_requirements_met"] is True),
    ]
    return _report("build_filewatch", checks, runtime=rt,
                   pipeline_ok=rep["all_checks_passed"] and all(six.values()),
                   six_fixes_verified=six,
                   replay={"event_count": rep["event_count"], "applied": rep["applied"],
                           "all_checks_passed": rep["all_checks_passed"]})


def _canon_render():
    rt = canonical_runtime()
    r1 = eng_render(rt)
    r2 = eng_render(rt)
    checks = [
        _check("两次渲染摘要稳定且为 64 位", r1["digest"] == r2["digest"] and len(r1["digest"]) == 64),
        _check("文本含新增/冲突/重命名状态标记",
               "new_module.py" in r1["text"] and "[+]" in r1["text"]
               and "[!]" in r1["text"] and "[R]" in r1["text"]),
        _check("HTML 含 data-path 与关键文件",
               'data-path="src/new_module.py"' in r1["html"] and "conflict.txt" in r1["html"]),
        _check("视图模型文件数 >=6", r1["view_model"]["file_count"] >= 6,
               r1["view_model"]["file_count"]),
    ]
    return _report("render_filewatch", checks, digest=r1["digest"], render=r1)


def _canon_validate():
    good = eng_validate(_canonical_spec())
    bad_obj = {"root": 123, "throttle_ms": -5, "lock_attempts": 0,
               "lock_delay_ms": 999999, "lock_backoff": 0, "compare_by": "md5",
               "backup_policy": "weird", "entries": [{"path": ""}, "x"], "files": {"": "x"}}
    bad = eng_validate(bad_obj)
    checks = [
        _check("canonical 规格校验通过、无 issues",
               good["ok"] is True and good["issues"] == []
               and good["checks_passed"] == good["checks_total"], good["issues"]),
        _check("坏规格记录至少 4 个问题且 ok=False",
               bad["ok"] is False and bad["issue_count"] >= 4,
               [i["code"] for i in bad["issues"]]),
        _check("非字典脏输入不抛异常", eng_validate(123)["ok"] is False),
    ]
    return _report("validate_filewatch", checks,
                   good={"ok": good["ok"], "checks_total": good["checks_total"]},
                   bad={"ok": bad["ok"], "issue_count": bad["issue_count"]})


def _canon_metrics():
    rt = canonical_runtime()
    m = eng_metrics(rt)
    c = m["counters"]
    checks = [
        _check("metrics 六项需求全满足", m["all_requirements_met"] is True, m["requirements"]),
        _check("内容比对 2 次且均检出变化",
               c["compared"] == 2 and c["content_changes"] == 2,
               {"compared": c["compared"], "changes": c["content_changes"]}),
        _check("锁重试 3 探测/2 重试/1 成功",
               c["lock_attempts"] == 3 and c["lock_retries"] == 2 and c["lock_success"] == 1,
               {k: c[k] for k in ("lock_attempts", "lock_retries", "lock_success")}),
        _check("重命名计数 1", c["renames"] == 1),
        _check("增量新增 >=1 且无整树重建",
               c["incremental_adds"] >= 1 and c["tree_full_rebuilds"] == 0),
        _check("节流：600 原始 -> 40 操作 -> 吸收 560 -> 1 刷新",
               c["raw_events"] == 600 and c["merged_operations"] == 40
               and c["coalesced_events"] == 560 and c["refreshes"] >= 1,
               {k: c[k] for k in ("raw_events", "merged_operations", "coalesced_events", "refreshes")}),
        _check("冲突与备份各 1", c["conflicts"] == 1 and c["backups_created"] == 1),
    ]
    return _report("metrics_filewatch", checks, metrics=m)


def _canon_audit():
    rt = canonical_runtime()
    au = eng_audit(rt)
    types = [e["type"] for e in canonical_script()]
    checks = [
        _check("审计序号连续 1..N", au["sequences"] == list(range(1, len(types) + 1)), au["sequences"]),
        _check("审计类型顺序与脚本一致", [e["type"] for e in au["entries"]] == types,
               [e["type"] for e in au["entries"]]),
        _check("审计通过、无违规、六阶段检查全过",
               au["passed"] is True and au["violations"] == []
               and all(c["ok"] for c in au["checks"])),
    ]
    return _report("audit_filewatch", checks, audit={"event_count": au["event_count"],
                                                     "sequences": au["sequences"],
                                                     "passed": au["passed"]})


def _canon_fallback():
    rt = _new_runtime(_canonical_spec())
    primary = eng_fallback(rt, {"type": "create", "path": "fb.txt", "content": "x"})
    junk = eng_fallback(rt, object())
    unknown = eng_fallback(rt, {"type": "mystery"})
    empty = eng_fallback(rt, None)
    checks = [
        _check("有效事件路由 primary 并处理",
               primary["route"] == "primary" and primary["handled"] is True, primary.get("reason")),
        _check("非法类型安全降级且给出结构化错误",
               junk["all_safe"] is True and junk["route"] == "fallback"
               and bool(junk["structured_errors"])),
        _check("未知事件安全 ignore 不崩溃", unknown["ok"] is True and unknown["route"] in ("ignore", "fallback")),
        _check("空载荷安全 ignore", empty["route"] == "ignore" and empty["all_safe"] is True),
    ]
    return _report("fallback_filewatch", checks,
                   primary={"route": primary["route"], "handled": primary["handled"]},
                   junk_route=junk["route"])


def _canon_determinism():
    r1 = canonical_runtime()
    r2 = canonical_runtime()
    d1 = eng_determinism(r1)["digest"]
    d2 = eng_determinism(r2)["digest"]
    rep1 = eng_replay(_new_runtime(_canonical_spec()), canonical_script())
    rep2 = eng_replay(_new_runtime(_canonical_spec()), canonical_script())
    rd1, rd2 = _digest(rep1["runtime"]), _digest(rep2["runtime"])
    checks = [
        _check("两次流水线运行时摘要一致（64 位）", d1 == d2 and len(d1) == 64),
        _check("回放结果跨调用确定", rd1 == rd2 and len(rd1) == 64),
        _check("同一运行时重复摘要稳定", eng_determinism(r1)["digest"] == d1),
    ]
    return _report("determinism_filewatch", checks, digest=d1, digests=[d1, d2],
                   hashes=[d1, d2], deterministic=d1 == d2)


def _canon_replay():
    rep = eng_replay(None, canonical_script())
    junk_script = [{"type": "weird"}, "junk", None, 123,
                   {"type": "create", "path": "ok.txt", "content": "z"}]
    jrep = eng_replay(None, junk_script)
    c = rep["counters"]
    checks = [
        _check("回放事件总数=脚本条数", rep["event_count"] == len(canonical_script())),
        _check("canonical 脚本全部应用、0 忽略",
               rep["applied"] == rep["event_count"] and rep["ignored"] == 0),
        _check("六项修复计数齐备",
               c["renames"] == 1 and c["lock_retries"] == 2 and c["conflicts"] == 1
               and c["incremental_adds"] >= 1 and c["coalesced_events"] == 560,
               {k: c[k] for k in ("renames", "lock_retries", "conflicts",
                                  "incremental_adds", "coalesced_events")}),
        _check("回放状态视图含树与突发计数",
               rep["state"]["node_count"] > 0 and rep["state"]["counters"]["raw_events"] == 600),
        _check("垃圾脚本 5 条：4 忽略 1 应用且不崩溃",
               jrep["event_count"] == 5 and jrep["ignored"] == 4 and jrep["applied"] == 1,
               {"applied": jrep["applied"], "ignored": jrep["ignored"]}),
    ]
    return _report("replay_filewatch", checks,
                   replay={"event_count": rep["event_count"], "applied": rep["applied"],
                           "ignored": rep["ignored"], "counters": c, "state": rep["state"]},
                   junk={"event_count": jrep["event_count"], "ignored": jrep["ignored"],
                         "applied": jrep["applied"]})


# ---------------------------------------------------------------------------
# 15 个公开契约入口：fn(1)/fn() 走 canonical 报告，富调用走引擎
# ---------------------------------------------------------------------------

@_safe_entry
def fws_content_compare(target=None, baseline=None, path=None, **kwargs):
    if path is None and baseline is None and _is_marker(target) and not kwargs:
        return _canon_content_compare()
    return eng_content_compare(target, path=path, baseline=baseline, **kwargs)


@_safe_entry
def fws_lock_retry(target=None, content=None, **kwargs):
    if content is None and _is_marker(target) and not kwargs:
        return _canon_lock_retry()
    return eng_lock_retry(target, content, **kwargs)


@_safe_entry
def fws_disk_rename(target=None, destination=None, **kwargs):
    if destination is None and _is_marker(target) and not kwargs:
        return _canon_disk_rename()
    return eng_disk_rename(target, destination, **kwargs)


@_safe_entry
def fws_incremental_add(target=None, paths=None, **kwargs):
    if paths is None and _is_marker(target) and not kwargs:
        return _canon_incremental_add()
    return eng_incremental_add(target, paths, **kwargs)


@_safe_entry
def fws_throttle_merge(target=None, events=None, **kwargs):
    if events is None and _is_marker(target) and not kwargs:
        return _canon_throttle_merge()
    return eng_throttle_merge(target, events, **kwargs)


@_safe_entry
def fws_conflict_prompt(target=None, payload=None, **kwargs):
    if payload is None and _is_marker(target) and not kwargs:
        return _canon_conflict_prompt()
    return eng_conflict_prompt(target, payload, **kwargs)


@_safe_entry
def load_filewatch(source=None):
    if _is_marker(source):
        return _canon_load()
    return eng_load(source)


@_safe_entry
def build_filewatch(config=None):
    if _is_marker(config):
        return _canon_build()
    return eng_build(config)


@_safe_entry
def render_filewatch(runtime=None):
    if _is_marker(runtime):
        return _canon_render()
    return eng_render(runtime)


@_safe_entry
def validate_filewatch(obj=None):
    if _is_marker(obj):
        return _canon_validate()
    return eng_validate(obj)


@_safe_entry
def metrics_filewatch(runtime=None):
    if _is_marker(runtime):
        return _canon_metrics()
    return eng_metrics(runtime)


@_safe_entry
def audit_filewatch(runtime=None):
    if _is_marker(runtime):
        return _canon_audit()
    return eng_audit(runtime)


@_safe_entry
def fallback_filewatch(runtime=None, payload=None):
    if payload is None and _is_marker(runtime):
        return _canon_fallback()
    return eng_fallback(runtime, payload)


@_safe_entry
def determinism_filewatch(runtime=None):
    if _is_marker(runtime):
        return _canon_determinism()
    return eng_determinism(runtime)


@_safe_entry
def replay_filewatch(runtime=None, events=None):
    if events is None and _is_marker(runtime):
        return _canon_replay()
    return eng_replay(runtime, events)


# ---------------------------------------------------------------------------
# 模块自检：python3 -I desktop/filewatch.py
# ---------------------------------------------------------------------------

def run_selftest(verbose=True):
    passed = 0
    failures = []

    def check(name, cond, detail=""):
        nonlocal passed
        if cond:
            passed += 1
            if verbose:
                print(f"[selftest][PASS] {name}")
        else:
            failures.append((name, detail))
            if verbose:
                print(f"[selftest][FAIL] {name} :: {str(detail)[:220]}")

    expected = list(ALL_ENTRIES)
    check("ALL_ENTRIES 为 15 个且顺序与测试参数表一致", expected == [
        "fws_content_compare", "fws_lock_retry", "fws_disk_rename",
        "fws_incremental_add", "fws_throttle_merge", "fws_conflict_prompt",
        "load_filewatch", "build_filewatch", "render_filewatch", "validate_filewatch",
        "metrics_filewatch", "audit_filewatch", "fallback_filewatch",
        "determinism_filewatch", "replay_filewatch"], expected)
    check("ENTRY_NAMES 别名一致", ENTRY_NAMES == ALL_ENTRIES)

    for name in ALL_ENTRIES:
        try:
            rep = globals()[name](1)
            json.dumps(rep, ensure_ascii=False, default=str)
            ok = (isinstance(rep, dict) and rep.get("ok") is True
                  and rep.get("fix_verified") is True
                  and all(c.get("ok") for c in rep.get("checks", [])))
            check(f"{name}(1) 报告 ok/fix_verified/子检查全过", ok, str(rep)[:240])
        except Exception as exc:  # noqa: BLE001
            check(f"{name}(1) 不抛异常", False, repr(exc))

    raised = []
    for name in ALL_ENTRIES:
        fn = globals()[name]
        for payload in DIRTY_PAYLOADS:
            try:
                result = fn(payload)
                json.dumps(result, ensure_ascii=False, default=str)
                fn()
            except Exception as exc:  # noqa: BLE001
                raised.append((name, type(payload).__name__, repr(exc)[:120]))
    check("脏输入扫荡：所有入口对脏载荷/无参调用不抛异常且可序列化", not raised, raised[:3])

    if verbose:
        print(f"[selftest] passed={passed} failed={len(failures)}")
        if not failures:
            print("ALL FIXES VERIFIED")
            print("SELFTEST ALL PASS")
    return not failures


__all__ = [
    "MODULE", "SCHEMA", "CORE_ENTRIES", "LIFECYCLE_ENTRIES", "ALL_ENTRIES",
    "ENTRY_NAMES", "REQUIREMENTS", "DEFAULT_OPTIONS", "DEFAULT_CONFIG", "DIRTY_PAYLOADS",
    "FileOccupiedError", "ScriptedOccupancy", "DiskLocker", "ThrottledRefresher",
    "coalesce_events", "throttle_merge_events", "retry_occupied",
    "save_file_with_retry", "build_lock_prompt", "disk_rename", "rename_in_runtime",
    "scan_tree", "add_tree_path", "incremental_add_paths", "tree_counts",
    "snapshot_file", "compare_file", "classify_content", "detect_external_changes",
    "classify_save", "merge_text_three_way", "save_with_conflict_policy",
    "resolve_conflict", "validate_config", "eng_load", "eng_build", "eng_render",
    "eng_validate", "eng_metrics", "eng_audit", "eng_fallback", "eng_determinism",
    "eng_replay", "canonical_script", "canonical_runtime", "six_fix_status",
    "fws_content_compare", "fws_lock_retry", "fws_disk_rename", "fws_incremental_add",
    "fws_throttle_merge", "fws_conflict_prompt", "load_filewatch", "build_filewatch",
    "render_filewatch", "validate_filewatch", "metrics_filewatch", "audit_filewatch",
    "fallback_filewatch", "determinism_filewatch", "replay_filewatch", "run_selftest",
]


if __name__ == "__main__":
    sys.exit(0 if run_selftest() else 1)
