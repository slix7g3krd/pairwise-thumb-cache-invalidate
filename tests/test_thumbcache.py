import pytest
import desktop.thumbcache as mod

CASES = [
    ("thc_task_throttle", (1,)),
    ("thc_write_identity", (1,)),
    ("thc_request_dedupe", (1,)),
    ("thc_delete_invalidate", (1,)),
    ("thc_lru_cleanup", (1,)),
    ("thc_size_fallback", (1,)),
    ("load_thumbcache", (1,)),
    ("build_thumbcache", (1,)),
    ("render_thumbcache", (1,)),
    ("validate_thumbcache", (1,)),
    ("metrics_thumbcache", (1,)),
    ("audit_thumbcache", (1,)),
    ("fallback_thumbcache", (1,)),
    ("determinism_thumbcache", (1,)),
    ("replay_thumbcache", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
