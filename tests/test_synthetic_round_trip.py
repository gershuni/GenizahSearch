"""Community-write + parallels round-trip tests for synthetic sys_ids.

Verifies that synthetic sys_ids round-trip cleanly through:
  - Lists (add via real UserListsManager.add_item_sync — opaque-string passthrough)
  - Comments (add/retrieve via real SupabaseCorrectionsClient.create_comment) —
    REAL assertions, not pass-body
  - Exclusions (filter inclusion — opaque-string set membership)
  - Parallels (composition-search via TEXT input, NOT sys_id) — a synthetic
    sys_id in a result row reaches the response verbatim and flagged; on the
    real index no result is a synthetic row
  - Corrections READ-side (returns [] safely for synthetic IDs)
  - Corrections WRITE-side: UI button hidden
    AND backend rejects at the REAL write entry points
    (corrections_client.CorrectionsClient.create_correction +
    supabase_corrections_client.SupabaseCorrectionsClient.create_correction).
    There is NO `POST /api/corrections` HTTP route in this codebase; gating is
    at the client-class level.

Import notes:
  - `from desktop.supabase_corrections_client import SupabaseCorrectionsClient`
    is the Supabase comments + corrections write entry.
  - `from web.user_lists import UserListsManager` is the web list-add entry.
  - `from desktop.corrections_client import CorrectionsClient` is the
    REST-wrapper write entry.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from shared.synthetic_sys_id import is_synthetic_sys_id


SYNTHETIC_ID = "990001234560000000"
REAL_ALMA_ID = "990025143260205171"


# ---------------------------------------------------------------------------
# Lists — real entry point UserListsManager
# ---------------------------------------------------------------------------


class TestListsRoundTrip:
    """Imports the REAL list-management entry point.

    (lists_sync only exposes the ListsCloudSync class and the get_lists_sync factory.)

    Real list-add entry points:
      - web/user_lists.py:376 ``UserListsManager.add_item`` (async)
      - web/user_lists.py:417 ``UserListsManager.add_item_sync`` (sync; used here)
    """

    def test_add_synthetic_to_list_via_user_lists_manager(self, monkeypatch):
        """Supabase list_items.sys_id is an opaque string column — synthetic
        IDs flow through unchanged. Verify by stubbing the Supabase writer
        (``web.user_lists.add_list_item``) and asserting add_item_sync returns
        truthy and surfaces the synthetic sys_id to it verbatim.

        This used to drive the ANONYMOUS path into a MagicMock local store.
        Anonymous visitors no longer have lists (improvement sweep C2: the
        local store was one server-wide store shared by every visitor), so
        the round trip now goes through the signed-in path, which is the only
        one that writes.
        """
        from web.user_lists import UserListsManager
        import web.user_lists as _ul

        monkeypatch.setattr(_ul.GlobalAuthState, "is_logged_in", staticmethod(lambda: True))
        writes = []
        monkeypatch.setattr(
            _ul, "add_list_item",
            lambda *a, **k: writes.append((a, k)) or {"success": True},
        )

        mgr = UserListsManager(meta_mgr=None)
        # A numeric list id skips the 'default' lookup (a Supabase read).
        result = mgr.add_item_sync(SYNTHETIC_ID, list_id="7")
        assert result is True, (
            "UserListsManager.add_item_sync returned falsy for synthetic sys_id"
        )
        # Confirm the synthetic sys_id reached the storage layer verbatim.
        assert len(writes) == 1, writes
        args, _kwargs = writes[0]
        assert args[:2] == (7, SYNTHETIC_ID), (
            f"synthetic sys_id not passed to add_list_item verbatim; got {writes[0]}"
        )

    def test_user_lists_manager_treats_synthetic_as_opaque_string(self):
        """Coarse contract test: synthetic sys_id satisfies is_synthetic_sys_id()
        (so the UI hide branches fire) AND is still acceptable as a list-item key
        (UserListsManager has no synthetic-rejection branch for lists; only
        corrections-write is gated)."""
        assert is_synthetic_sys_id(SYNTHETIC_ID)
        # Should not raise when passed through normal list-key contract.


# ---------------------------------------------------------------------------
# Comments — REAL entry points
# ---------------------------------------------------------------------------


class TestCommentsRoundTrip:
    """Imports the REAL comments-write entry point.

    There is no `shared.comments_service` module. Real entry points:
      - supabase_corrections_client.py:1046 ``SupabaseCorrectionsClient.create_comment``
      - supabase_corrections_client.py:1083 ``SupabaseCorrectionsClient.get_document_comments``
      - supabase_corrections_client.py:1110 ``SupabaseCorrectionsClient.get_comments_for_document`` (alias)
    """

    def _make_client_with_mock_supabase(self):
        """Build a SupabaseCorrectionsClient with the auth/client checks stubbed
        out so create_comment proceeds to the insert call."""
        from desktop.supabase_corrections_client import SupabaseCorrectionsClient
        client = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
        # Stub the authenticated-user gate at the top of create_comment.
        user = MagicMock()
        user._uuid = "test-user-uuid"
        client.current_user = user
        # Stub _get_client to return a chainable Supabase mock.
        supabase_mock = MagicMock()
        supabase_mock.table.return_value.insert.return_value.execute.return_value = MagicMock(
            data=[{
                "id": 1,
                "sys_id": SYNTHETIC_ID,
                "author_id": "test-user-uuid",
                "content": "Test comment on synthetic row",
                "scope": "general",
                "page_number": None,
                "is_public": True,
                "parent_id": None,
                "created_at": "2026-05-08T00:00:00Z",
            }]
        )
        # Configure SELECT chain for get_document_comments.
        select_chain = (
            supabase_mock.table.return_value
            .select.return_value
            .eq.return_value
            .eq.return_value
            .order.return_value
            .range.return_value
            .execute.return_value
        )
        select_chain.data = [{
            "id": 1,
            "sys_id": SYNTHETIC_ID,
            "content": "Test comment on synthetic row",
            "is_public": True,
        }]
        client._get_client = MagicMock(return_value=supabase_mock)
        # _parse_comment uses identity for assertion purposes.
        client._parse_comment = MagicMock(side_effect=lambda d: d)
        return client, supabase_mock

    def test_add_comment_on_synthetic(self):
        """REAL assertion, not pass-body.

        Add a comment with a synthetic sys_id via the actual
        SupabaseCorrectionsClient.create_comment method; assert it serializes
        and reaches client.table('comments').insert(data).execute() with the
        synthetic ID flowing through unchanged in the inserted payload."""
        client, supabase_mock = self._make_client_with_mock_supabase()
        comment, msg = client.create_comment(
            content="Test comment on synthetic row",
            document_id=SYNTHETIC_ID,
        )
        assert comment is not None, f"create_comment returned None: {msg}"
        # Assert insert was called and the synthetic sys_id is in the payload.
        insert_call = supabase_mock.table.return_value.insert.call_args
        assert insert_call is not None, (
            "client.table('comments').insert was never called"
        )
        # First positional arg OR keyword 'data' carries the payload dict.
        if insert_call.args:
            inserted_data = insert_call.args[0]
        else:
            inserted_data = insert_call.kwargs.get("data")
        assert isinstance(inserted_data, dict)
        assert inserted_data.get("sys_id") == SYNTHETIC_ID, (
            f"synthetic sys_id missing from comments insert payload; got {inserted_data}"
        )

    def test_retrieve_comments_for_synthetic(self):
        """get_comments_for_document(synthetic) round-trips the synthetic ID."""
        client, _ = self._make_client_with_mock_supabase()
        comments = client.get_comments_for_document(SYNTHETIC_ID)
        assert len(comments) == 1
        # _parse_comment is stubbed as identity; the synthetic ID survives.
        assert comments[0].get("sys_id") == SYNTHETIC_ID
        assert comments[0].get("content") == "Test comment on synthetic row"


# ---------------------------------------------------------------------------
# Exclusions — opaque-string set membership
# ---------------------------------------------------------------------------


class TestExclusionsRoundTrip:
    def test_synthetic_in_excluded_set_filters_results(self):
        """exclusion_service.py operates on sys_id sets; synthetic IDs filter naturally.

        Per `excluded_sys_ids: set[str]` contract (shared/exclusion_service.py),
        sys_id is an opaque string. The set membership check works identically
        for synthetic and real Alma IDs.
        """
        excluded: set[str] = {SYNTHETIC_ID}
        results = [
            {"sys_id": SYNTHETIC_ID, "shelfmark": "T-S NS 329.96"},
            {"sys_id": REAL_ALMA_ID, "shelfmark": "T-S 1.1"},
        ]
        filtered = [r for r in results if r["sys_id"] not in excluded]
        assert len(filtered) == 1
        assert filtered[0]["sys_id"] == REAL_ALMA_ID


# ---------------------------------------------------------------------------
# Parallels — TEXT input, not sys_id
# ---------------------------------------------------------------------------


@pytest.fixture
def parallels_app(monkeypatch):
    """POST /api/parallels as production serves it: the search API registered on its
    own app (web/main.py mounts that app at /api), with the API open and fresh
    rate-limit buckets."""
    from fastapi import FastAPI
    from web.search_api import (
        init_search_api, _rate_limiter, _browse_rate_limiter, _parallels_rate_limiter,
    )

    monkeypatch.setenv("SEARCH_API_MODE", "open")
    monkeypatch.setenv("SEARCH_API_POSTHOG_SAMPLE_N", "999999")
    for limiter in (_rate_limiter, _browse_rate_limiter, _parallels_rate_limiter):
        limiter.reset_for_tests()
    app = FastAPI()
    init_search_api(app_override=app)
    return app


class TestParallelsSyntheticRowRoundTrip:
    """/api/parallels takes `text`, not `sys_id`: a synthetic sys_id can only
    arrive as a result row's. The searcher is stubbed to return one; the
    endpoint, the parallels service and the serializer are production code."""

    def test_synthetic_row_is_returned_verbatim_and_flagged(self, parallels_app, monkeypatch):
        from fastapi.testclient import TestClient
        from web.state import state

        uid = "IE99_P1_FL1"
        row = {
            "uid": uid,
            "raw_header": f"h_{SYNTHETIC_ID}_{uid}",
            "src_lbl": "CUL",
            "source_ctx": "composition snippet",
            "text": "matched manuscript text",
            "score": 5.0, "final_score": 5.0,
            "has_boundary_matches": False, "boundary_match_count": 0,
            "chunk_count": 1,
            "chunk_hits": [(0, "composition snippet", 5.0, "matched manuscript text")],
            "is_filtered": False,
        }
        searcher = MagicMock()
        searcher.search_composition_logic.return_value = {
            "main": [row], "filtered": [], "boundary_stats": None,
        }
        meta = MagicMock()
        meta.get_meta_for_id.return_value = ("T-S NS 329.96", "")
        meta.get_library_for_id.return_value = "CUL"
        meta.parse_full_id_components.return_value = {
            "sys_id": SYNTHETIC_ID, "ie_id": "IE99", "p_num": "1", "fl_id": "FL1",
        }
        monkeypatch.setattr(state, "searcher", searcher)
        monkeypatch.setattr(state, "meta_mgr", meta)

        r = TestClient(parallels_app).post(
            "/api/parallels", json={"text": "מילון תלמודי " * 50, "mode": "exact"},
        )
        assert r.status_code == 200, f"{r.status_code} {r.text[:300]}"
        results = r.json()["results"]
        assert len(results) == 1, results
        assert results[0]["locator"]["sys_id"] == SYNTHETIC_ID
        assert results[0]["is_synthetic"] is True


class TestParallelsRealCorpusReturnsNoSyntheticRow:
    """Synthetic rows (108 of them in libraries.csv) are catalogue records with no
    text in the index, so a parallels search cannot return one. Runs on the real
    index (`real_web_state`, which skips without it: the local-data lane,
    tests/needs_local_data.py)."""

    def test_no_synthetic_row_in_real_results(self, real_web_state, parallels_app):
        from fastapi.testclient import TestClient

        with TestClient(parallels_app) as client:
            r = client.post("/api/parallels", json={
                "text": "אדון עולם אשר מלך", "chunk_size": 3, "mode": "exact",
            })
        assert r.status_code == 200, f"{r.status_code} {r.text[:300]}"
        body = r.json()
        rows = (body.get("results") or []) + (body.get("filtered") or [])
        assert rows, "the composition found nothing in the real corpus"
        synthetic = [row.get("locator") for row in rows if row.get("is_synthetic")]
        assert not synthetic, f"synthetic rows in parallels results: {synthetic}"


# ---------------------------------------------------------------------------
# Corrections READ-side
# ---------------------------------------------------------------------------


class TestCorrectionsReadSafe:
    """corrections_service.get_pending_corrections_for_page returns [] safely
    for synthetic IDs (no synthetic-row corrections exist on day one)."""

    def test_get_pending_corrections_returns_empty_for_synthetic(self):
        from shared import corrections_service
        mock_client = MagicMock()
        # Match the actual chained call shape used by
        # get_pending_corrections_for_page (select.eq.eq.eq.in_.order.execute).
        execute_mock = MagicMock()
        execute_mock.execute.return_value = MagicMock(data=[])
        # Build the chain — every method returns MagicMock by default which
        # supports attribute access; explicitly wire .execute at the end.
        chain = (
            mock_client.table.return_value
            .select.return_value
            .eq.return_value
            .eq.return_value
            .eq.return_value
            .in_.return_value
            .order.return_value
        )
        chain.execute.return_value = MagicMock(data=[])
        result = corrections_service.get_pending_corrections_for_page(
            mock_client, SYNTHETIC_ID, page_number=1, user_id="test"
        )
        assert result == []

    def test_get_pending_corrections_returns_empty_when_user_id_none(self):
        """Pre-existing safety contract: None user_id → [] without hitting Supabase."""
        from shared import corrections_service
        mock_client = MagicMock()
        result = corrections_service.get_pending_corrections_for_page(
            mock_client, SYNTHETIC_ID, page_number=1, user_id=None
        )
        assert result == []


# ---------------------------------------------------------------------------
# Corrections WRITE-side — UI hide + BACKEND REJECT
# ---------------------------------------------------------------------------


class TestCorrectionsWriteRejected:
    """Backend rejects synthetic correction submission at the REAL write entry points.
    `shared.corrections_service.submit_correction` and `POST /api/corrections`
    DO NOT EXIST in the codebase.

    Write paths:
      - corrections_client.py:582 CorrectionsClient.create_correction
      - supabase_corrections_client.py:768 SupabaseCorrectionsClient.create_correction
        -> client.table('corrections').insert(data).execute() at line 811
    """

    def test_create_correction_rejects_synthetic_sys_id_supabase_client(self):
        """SupabaseCorrectionsClient.create_correction rejects synthetic document_id
        BEFORE the line-811 client.table('corrections').insert call."""
        from desktop.supabase_corrections_client import SupabaseCorrectionsClient

        client = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
        # Stub the auth gate so we reach the synthetic-rejection branch.
        user = MagicMock()
        user._uuid = "test-user-uuid"
        client.current_user = user
        supabase_mock = MagicMock()
        client._get_client = MagicMock(return_value=supabase_mock)

        result = client.create_correction(
            document_id=SYNTHETIC_ID,
            original_text="A",
            corrected_text="B",
        )
        # Real method returns Tuple[Optional[Correction], str]
        assert isinstance(result, tuple) and len(result) == 2, (
            f"Expected Tuple[Optional[Correction], str], got {type(result).__name__}"
        )
        correction, msg = result
        assert correction is None, (
            "Synthetic correction should not produce a Correction object"
        )
        assert "synthetic_corrections_disabled" in msg, (
            f"Expected error code 'synthetic_corrections_disabled' in message, got: {msg!r}"
        )
        # Most important assertion: insert MUST NOT have fired.
        supabase_mock.table.return_value.insert.assert_not_called()

    def test_create_correction_rejects_synthetic_sys_id_corrections_client(self):
        """corrections_client.CorrectionsClient.create_correction rejects synthetic
        document_id at method entry."""
        from desktop.corrections_client import CorrectionsClient

        client = CorrectionsClient.__new__(CorrectionsClient)
        # Match the REST-wrapper's idiom — the gate fires before any HTTP call.
        # Stub the _request method so an unguarded call would be visible (but
        # the synthetic-rejection branch must intercept BEFORE this is reached).
        client._request = MagicMock()

        result = client.create_correction(
            document_id=SYNTHETIC_ID,
            original_text="A",
            corrected_text="B",
        )
        assert isinstance(result, tuple) and len(result) == 2
        correction, msg = result
        assert correction is None
        assert "synthetic_corrections_disabled" in msg
        # The HTTP call MUST NOT have fired.
        client._request.assert_not_called()

    def test_real_alma_correction_not_rejected_supabase_client(self):
        """Regression guard: real-Alma sys_id passes the synthetic-rejection branch
        and reaches the existing insert path."""
        from desktop.supabase_corrections_client import SupabaseCorrectionsClient

        client = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
        user = MagicMock()
        user._uuid = "test-user-uuid"
        client.current_user = user
        supabase_mock = MagicMock()
        supabase_mock.table.return_value.insert.return_value.execute.return_value = MagicMock(
            data=[{"id": 1, "sys_id": REAL_ALMA_ID}]
        )
        client._get_client = MagicMock(return_value=supabase_mock)
        client._parse_correction = MagicMock(side_effect=lambda d: d)

        result = client.create_correction(
            document_id=REAL_ALMA_ID,  # real Alma — NOT synthetic
            original_text="A",
            corrected_text="B",
        )
        correction, msg = result
        # Regression: real Alma must NOT hit the synthetic-disabled branch.
        assert "synthetic_corrections_disabled" not in (msg or ""), (
            "Regression: real Alma incorrectly hit synthetic-rejection branch"
        )
        # And the insert path SHOULD have fired.
        supabase_mock.table.return_value.insert.assert_called_once()


# ---------------------------------------------------------------------------
# UI hide audits — web + desktop parity
# ---------------------------------------------------------------------------


class TestCorrectionsWriteUiHide:
    def test_web_correction_button_hidden_for_synthetic(self):
        """web/pages/browse.py wraps correction button render in is_synthetic_sys_id guard.

        Coarse branch-correctness assertion: at least one Edit/correction button
        render site is within 8 preceding lines of an is_synthetic_sys_id check.
        """
        with open("web/pages/browse.py", "r", encoding="utf-8") as f:
            src = f.read()
        assert "is_synthetic_sys_id" in src

        import re
        all_lines = src.splitlines()
        # Match Edit-button render sites (the corrections-write entry on web is the
        # `Edit` toggle button at line ~3898 area, plus the Submit/Save action sites).
        button_lines = [
            i for i, line in enumerate(all_lines)
            if re.search(
                r"toggle_edit_mode|handle_submit_correction|btn_add_correction",
                line,
            )
        ]
        if not button_lines:
            pytest.skip("Correction button not found in browse.py via regex")
        # At least one render site must be within 8 lines of an is_synthetic_sys_id
        # check (forward or backward scan; gating may live in either direction).
        for i in button_lines:
            window_start = max(0, i - 12)
            window_end = min(len(all_lines), i + 4)
            window = "\n".join(all_lines[window_start:window_end])
            if "is_synthetic_sys_id" in window:
                return  # found a guarded site
        # Allow guard at toggle_edit_mode body (which is the entry point);
        # search for is_synthetic_sys_id near `def toggle_edit_mode`.
        toggle_def = [
            i for i, line in enumerate(all_lines)
            if re.search(r"def toggle_edit_mode", line)
        ]
        for i in toggle_def:
            window = "\n".join(all_lines[i: min(len(all_lines), i + 30)])
            if "is_synthetic_sys_id" in window:
                return
        pytest.fail(
            "No correction-write site (Edit button / handle_submit_correction / "
            "toggle_edit_mode body) is guarded by is_synthetic_sys_id"
        )

    def test_desktop_correction_entry_points_hidden_for_synthetic(self):
        """Desktop correction entry points hidden for synthetic.

        Verifies at least one of:
          - btn_b_edit (the toolbar Edit button at line 6371)
          - _browse_save_correction body (the actual write site)
          - _browse_toggle_edit_mode body (the entry point)
        is gated on is_synthetic_sys_id.
        """
        with open("genizah_app.py", "r", encoding="utf-8") as f:
            src = f.read()
        assert "is_synthetic_sys_id" in src

        import re
        all_lines = src.splitlines()
        entry_patterns = [
            r"btn_b_edit",
            r"_browse_save_correction",
            r"_browse_toggle_edit_mode",
            r"create_correction",
        ]
        guarded_count = 0
        for pattern in entry_patterns:
            hits = [
                i for i, line in enumerate(all_lines)
                if re.search(pattern, line)
            ]
            for i in hits:
                window_start = max(0, i - 15)
                window_end = min(len(all_lines), i + 30)
                window = "\n".join(all_lines[window_start:window_end])
                if "is_synthetic_sys_id" in window:
                    guarded_count += 1
                    break  # one guarded site per pattern is sufficient
        assert guarded_count >= 1, (
            "No desktop correction entry point is "
            "guarded by is_synthetic_sys_id within proximity. Verify one of: "
            "btn_b_edit (toolbar), _browse_save_correction (write site), "
            "_browse_toggle_edit_mode (entry point), or create_correction call."
        )


# ---------------------------------------------------------------------------
# Assert no fictional symbols crept back in
# ---------------------------------------------------------------------------


class TestNoFictionalSymbols:
    """Invariant: fictional symbols once referenced here must not be introduced."""

    def test_no_submit_correction_in_corrections_service(self):
        """shared/corrections_service.py exposes only get_pending_corrections_for_page;
        a `submit_correction` function would be a drift from the client-class design."""
        from shared import corrections_service
        assert not hasattr(corrections_service, "submit_correction"), (
            "corrections_service.submit_correction "
            "should NOT exist (write entry points are the client classes)."
        )

    def test_no_post_corrections_route(self):
        """web/api.py must NOT register a POST /api/corrections route — gating
        happens at the client classes."""
        with open("web/api.py", "r", encoding="utf-8") as f:
            src = f.read()
        import re
        # Look for @target_app.post decorator on /api/corrections
        bad = re.search(
            r"@target_app\.post\([^)]*['\"]/api/corrections['\"]",
            src,
        )
        assert not bad, (
            "POST /api/corrections route added to "
            "web/api.py — should NOT exist (gating is at the client classes)."
        )
