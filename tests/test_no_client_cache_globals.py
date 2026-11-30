"""Runtime attr-absence test -- permanent CI guard.

Parametrized over the 6 deleted module-level names. Asserts each is
absent from `web.supabase_client` at runtime -- reintroducing any of
them (even at a different line or under a different docstring) trips
the test immediately, forcing a deliberate decision rather than a
silent regression.

Mirrors tests/test_no_user_lists_mgr_field.py. The
parametrization shape is identical; only the DELETED_GLOBALS list
differs (6 names instead of 3).

The cache plumbing made cross-user authenticated-client
leakage possible via dict-cache lookup AND via the supabase event
listener mutating the singleton's Authorization header. Both
vectors are removed -- the cache by deletion, the event
listener leak by a throwaway-client refactor.

The test has no xfail marker: it passes because the names are gone.
"""

import pytest

DELETED_GLOBALS = [
    '_client_cache',
    '_session_locks',
    '_locks_guard',
    '_CLIENT_CACHE_TTL',
    '_clear_stale_auth',
    '_prune_session_client_cache',
]


@pytest.mark.parametrize('name', DELETED_GLOBALS)
def test_attr_absent(name):
    """The named module-level attribute MUST NOT exist on web.supabase_client.

    The process-wide auth client cache and its plumbing
    (`_client_cache`, `_session_locks`, `_locks_guard`,
    `_CLIENT_CACHE_TTL`, `_prune_session_client_cache`) and the
    auth-resurrection guard (`_clear_stale_auth`) are all deleted.
    Reintroducing any of them must be a deliberate
    decision (delete this xfail/parametrize-entry with rationale),
    not a silent regression.
    """
    import web.supabase_client as mod
    assert not hasattr(mod, name), (
        f"{name} survived deletion. The cache + lock plumbing "
        "was removed; reintroducing it must be a deliberate decision, "
        "not a silent regression. If a future PR genuinely needs to "
        "re-cache authenticated clients, delete this test parameter "
        "with an explicit written rationale referencing the new "
        "cross-user-isolation guarantee."
    )
