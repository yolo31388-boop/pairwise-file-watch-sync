import pytest
import desktop.filewatch as mod

CASES = [
    ("fws_content_compare", (1,)),
    ("fws_lock_retry", (1,)),
    ("fws_disk_rename", (1,)),
    ("fws_incremental_add", (1,)),
    ("fws_throttle_merge", (1,)),
    ("fws_conflict_prompt", (1,)),
    ("load_filewatch", (1,)),
    ("build_filewatch", (1,)),
    ("render_filewatch", (1,)),
    ("validate_filewatch", (1,)),
    ("metrics_filewatch", (1,)),
    ("audit_filewatch", (1,)),
    ("fallback_filewatch", (1,)),
    ("determinism_filewatch", (1,)),
    ("replay_filewatch", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
