"""Runtime attribute-absence regression tests.

Asserts the 3 fields deleted from the lists code cannot be accessed directly on
their respective instances:

  - AppState._user_lists_mgr             (singleton)
  - UserListsManager._cache_entry         (10s TTL tuple)
  - UserListsManager._cache_ttl           (10s TTL constant)

The static AST guard (tests/test_no_deleted_lists_state_references.py)
catches `state._user_lists_mgr = ...` re-introductions at AST-scan time
even when the dynamic attribute would not yet have been read. This
runtime test catches the converse: someone re-introduces the field via
`__init__` body but the static scanner misses it (e.g., the field is
created via `setattr(self, name_built_from_concat, ...)` which the AST
walker doesn't statically resolve).
"""
from web.state import AppState
from web.user_lists import UserListsManager


def test_appstate_does_not_have_user_lists_mgr():
    """Direct attribute access on AppState() for ``_user_lists_mgr`` is False.

    The AppState class is a __new__-based singleton, so AppState() returns
    the cached instance. We test hasattr.

    If a future PR re-introduces ``self._user_lists_mgr = None`` in
    AppState.init() OR sets the attribute dynamically anywhere before this
    test runs (e.g. fixture setup), this test will fail with a clear
    message naming the field.
    """
    instance = AppState()
    assert not hasattr(instance, '_user_lists_mgr'), (
        "AppState._user_lists_mgr still exists. It was deleted "
        "this field; it must not be re-added directly or dynamically. "
        "If perf or convenience requires a server-side cache, the path "
        "forward is _session_uuid-keyed storage via safe_storage helpers."
    )


def test_user_lists_manager_does_not_have_cache_entry():
    """Direct instantiation of UserListsManager produces no ``_cache_entry`` field.

    Defends against direct-instantiation regressions: someone re-adds
    ``self._cache_entry = ...`` in __init__ but the static AST scanner
    misses it (e.g., the field name is built via string concat or set
    through a metaclass).
    """
    mgr = UserListsManager(None, None)
    assert not hasattr(mgr, '_cache_entry'), (
        "UserListsManager._cache_entry still exists. It "
        "was deleted (the 10s TTL cache tuple); it must not be re-added."
    )


def test_user_lists_manager_does_not_have_cache_ttl():
    """Direct instantiation of UserListsManager produces no ``_cache_ttl`` field.

    Defends against direct-instantiation regressions of the TTL constant.
    """
    mgr = UserListsManager(None, None)
    assert not hasattr(mgr, '_cache_ttl'), (
        "UserListsManager._cache_ttl still exists. It "
        "was deleted (the 10s TTL constant)."
    )


def test_appstate_still_has_local_lists_mgr():
    """Sanity check: ``_local_lists_mgr`` was never deleted and must
    still be present on AppState. Only ``_user_lists_mgr`` is deleted;
    ``_local_lists_mgr`` is the per-device anonymous store wired by
    web/main.py:1505 ``state.lists_mgr = ListsManager(state.meta_mgr)``
    (which the setter writes to ``_local_lists_mgr``).

    If this test fails, the deletion was not surgical and accidentally
    removed an out-of-scope field.
    """
    instance = AppState()
    assert hasattr(instance, '_local_lists_mgr'), (
        "AppState._local_lists_mgr should still exist after the deletion. "
        "Only _user_lists_mgr was to be deleted, not _local_lists_mgr."
    )
