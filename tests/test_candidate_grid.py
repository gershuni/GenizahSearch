# -*- coding: utf-8 -*-
"""Headless tests for web/components/candidate_grid.py.

Tests pure helper functions — build_thumbnail_url, build_browse_url —
without requiring a NiceGUI event loop or Qt runtime.  The helper functions are
importable in isolation via the real module (no stubs needed; web.services and
web.translations are thin pure-Python modules with no side-effects at import time).

Coverage targets (per plan acceptance criteria):
  - build_thumbnail_url: NLI proxy URL form (page/no-page)
  - build_thumbnail_url: synthetic sys_id -> None
  - build_thumbnail_url: Oxford fork (Bodleian / /api/oxford_image, NOT NLI proxy)
  - build_thumbnail_url: no direct iiif.nli.org.il URL ever
  - build_browse_url: page/no-page URL forms
  - empty-list message string (module-level constant sanity)
The cards and rows themselves: tests/test_candidate_cards.py.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional
from unittest.mock import patch
from urllib.parse import urlsplit

import web.components.candidate_grid as cgrid
from web.translations import using_language

# Aliases for convenience
build_thumbnail_url = cgrid.build_thumbnail_url
build_browse_url = cgrid.build_browse_url


# ---------------------------------------------------------------------------
# Minimal Candidate stand-in (mirrors shared.joins_lab.Candidate fields).
# Using a local dataclass avoids importing the heavy genizah_core chain.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _Cand:
    sys_id: str
    page: Optional[int]
    shelfmark: str = "?"
    title: str = ""
    library_code: str = ""


# Realistic NLI sys_id (real Alma - NOT synthetic, NLI institution suffix 205171)
_NLI_SYS_ID = "990025143260205171"

# Synthetic sys_id (18 digits, 99 prefix, 000000 suffix)
_SYNTH_SYS_ID = "990001234560000000"

# Oxford shelfmark + library code (matches the regex in web/services.py)
_OX_SHELFMARK = "MS Heb e.7/5"
_OX_LIBRARY = "Oxford"


# ===========================================================================
# Tests: build_thumbnail_url — NLI default proxy
# ===========================================================================

class TestBuildThumbnailUrlNli:
    """NLI default proxy URL: /api/nli_image_by_sysid/{id}?page={idx}&width=300"""

    def test_page_2_yields_page_idx_1(self):
        """page=2 -> page_idx = max(0, 2-1) = 1"""
        url = build_thumbnail_url(_NLI_SYS_ID, page=2, shelfmark="T-S 12.100", library_code="CUL")
        assert url == f"/api/nli_image_by_sysid/{_NLI_SYS_ID}?page=1&width=300"

    def test_page_none_yields_page_0(self):
        """page=None -> (page or 1) - 1 = 0"""
        url = build_thumbnail_url(_NLI_SYS_ID, page=None, shelfmark="T-S 12.100", library_code="CUL")
        assert url == f"/api/nli_image_by_sysid/{_NLI_SYS_ID}?page=0&width=300"

    def test_page_1_yields_page_0(self):
        """page=1 -> page_idx = max(0, 1-1) = 0"""
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.100", library_code="CUL")
        assert url == f"/api/nli_image_by_sysid/{_NLI_SYS_ID}?page=0&width=300"

    def test_no_direct_iiif_url(self):
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.100", library_code="CUL")
        assert url is not None
        assert "iiif.nli.org.il" not in url

    def test_contains_nli_proxy_path(self):
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.100", library_code="CUL")
        assert "/api/nli_image_by_sysid/" in url

    def test_contains_width_300(self):
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.100", library_code="CUL")
        assert "width=300" in url


# ===========================================================================
# Tests: build_thumbnail_url — synthetic sys_id
# ===========================================================================

class TestBuildThumbnailUrlSynthetic:
    """Synthetic sys_ids must return None (placeholder path, no proxy attempt)."""

    def test_synthetic_returns_none(self):
        url = build_thumbnail_url(_SYNTH_SYS_ID, page=1)
        assert url is None

    def test_synthetic_with_page_none_returns_none(self):
        url = build_thumbnail_url(_SYNTH_SYS_ID, page=None)
        assert url is None

    def test_synthetic_page_5_returns_none(self):
        url = build_thumbnail_url(_SYNTH_SYS_ID, page=5)
        assert url is None

    def test_synthetic_with_shelfmark_still_none(self):
        """Even if shelfmark/library_code are provided, synthetic -> None."""
        url = build_thumbnail_url(_SYNTH_SYS_ID, page=1, shelfmark="T-S 12.100", library_code="CUL")
        assert url is None


# ===========================================================================
# Tests: build_thumbnail_url — Oxford fork
# ===========================================================================

class TestBuildThumbnailUrlOxford:
    """Oxford fork: Bodleian direct URL or /api/oxford_image proxy — NOT the NLI proxy."""

    def test_derivable_oxford_shelfmark_returns_the_websites_bodleian_thumbnail(self):
        """MS Heb e.7/5, page_idx=0 -> the Bodleian's thumbnail through the website (GS-255):
        a reader's browser never loads the Bodleian's own address."""
        url = build_thumbnail_url(
            _NLI_SYS_ID, page=1,
            shelfmark=_OX_SHELFMARK, library_code=_OX_LIBRARY
        )
        assert url is not None
        assert urlsplit(url).hostname is None
        assert url.startswith("/api/bodleian_image/thumbs/") or url.startswith("/api/oxford_image/")

    def test_oxford_url_not_nli_proxy(self):
        url = build_thumbnail_url(
            _NLI_SYS_ID, page=1,
            shelfmark=_OX_SHELFMARK, library_code=_OX_LIBRARY
        )
        assert "/api/nli_image_by_sysid/" not in url

    def test_oxford_no_direct_iiif(self):
        """Oxford uses Bodleian or /api/oxford_image — never iiif.nli.org.il."""
        url = build_thumbnail_url(
            _NLI_SYS_ID, page=1,
            shelfmark=_OX_SHELFMARK, library_code=_OX_LIBRARY
        )
        assert url is None or "iiif.nli.org.il" not in url

    def test_oxford_non_derivable_shelfmark_falls_back_to_api_proxy(self):
        """Oxford library_code but non-matching shelfmark -> /api/oxford_image fallback."""
        url = build_thumbnail_url(
            _NLI_SYS_ID, page=2,
            shelfmark="UNKNOWN FORMAT",
            library_code="Oxford"
        )
        assert url is not None
        assert "/api/oxford_image/" in url
        assert "/api/nli_image_by_sysid/" not in url

    def test_oxford_monkeypatch_bodleian_url(self):
        """Monkeypatch: is_oxford_manuscript True + get_oxford_image_src known path; a grid
        asks for the thumbnail."""
        src = "/api/bodleian_image/thumbs/MS_HEB_e_7_5a.jpg"
        with (
            patch.object(cgrid, "is_oxford_manuscript", return_value=True),
            patch.object(cgrid, "get_oxford_image_src", return_value=src) as image_src,
        ):
            url = build_thumbnail_url("990099999990205171", page=1)
        assert url == src
        assert image_src.call_args.kwargs.get("thumbnail") is True
        assert "/api/nli_image_by_sysid/" not in url

    def test_oxford_monkeypatch_no_bodleian_uses_api_proxy(self):
        """When get_oxford_image_src returns empty, fallback to /api/oxford_image."""
        sys_id = "990099999990205171"
        with (
            patch.object(cgrid, "is_oxford_manuscript", return_value=True),
            patch.object(cgrid, "get_oxford_image_src", return_value=""),
        ):
            url = build_thumbnail_url(sys_id, page=3)
        # page=3 -> page_idx = max(0, 3-1) = 2
        assert url == f"/api/oxford_image/{sys_id}?page=2"
        assert "/api/nli_image_by_sysid/" not in url

    def test_oxford_ms_heb_prefix_detected_by_shelfmark(self):
        """Shelfmark 'MS Heb' prefix, no library_code -> Oxford fork."""
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="MS Heb c.50/14", library_code="")
        assert url is not None
        assert "/api/nli_image_by_sysid/" not in url

    def test_another_librarys_ms_heb_is_not_the_bodleians(self):
        """The library's code decides: "Ms. Heb." opens shelfmarks in Jerusalem and Paris too,
        and their images never came while they were asked for at the Bodleian."""
        for shelfmark, library in (("Ms. Heb. 577.4.21=4", "NLI"), ("Ms. hebr. 1489.7", "BNF")):
            url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark=shelfmark, library_code=library)
            assert url.startswith("/api/nli_image_by_sysid/"), url


# ===========================================================================
# Tests: build_browse_url
# ===========================================================================

class TestBuildBrowseUrl:
    """Browse URL construction."""

    def test_with_page(self):
        cand = _Cand(sys_id=_NLI_SYS_ID, page=2)
        url = build_browse_url(cand)
        assert url == f"/browse?sys_id={_NLI_SYS_ID}&page=2"

    def test_without_page(self):
        cand = _Cand(sys_id=_NLI_SYS_ID, page=None)
        url = build_browse_url(cand)
        assert url == f"/browse?sys_id={_NLI_SYS_ID}"
        assert "&page=" not in url

    def test_page_1_included(self):
        cand = _Cand(sys_id=_NLI_SYS_ID, page=1)
        url = build_browse_url(cand)
        assert "&page=1" in url

    def test_sys_id_in_url(self):
        cand = _Cand(sys_id=_NLI_SYS_ID, page=None)
        url = build_browse_url(cand)
        assert _NLI_SYS_ID in url

    def test_starts_with_browse(self):
        cand = _Cand(sys_id=_NLI_SYS_ID, page=None)
        url = build_browse_url(cand)
        assert url.startswith("/browse?sys_id=")


# ===========================================================================
# Tests: Module-level constants and string keys
# ===========================================================================

class TestModuleConstants:
    """Sanity checks on module-level constants used in empty state and cards."""

    def test_empty_state_message_string_present(self):
        """The empty-state message must use the UI-SPEC canonical EN string."""
        # We can verify by checking that the tr() call key is the correct one
        # by scanning the source for the string.
        import inspect
        source = inspect.getsource(cgrid)
        assert "No candidates found. Try different lines or broader terms." in source


# ===========================================================================
# Tests: cap_candidates (WebSocket-safety render cap)
# ===========================================================================

class TestCapCandidates:
    """The render cap prevents a common-term search (700+ hits) from dropping
    the NiceGUI websocket ('Connection Lost' + session reset)."""

    cap_candidates = staticmethod(cgrid.cap_candidates)

    def _cands(self, n: int) -> list:
        return [_Cand(sys_id=str(i), page=1) for i in range(n)]

    def test_cap_constant_is_200(self):
        assert cgrid._MAX_RENDERED_CANDIDATES == 200

    def test_under_cap_returns_all(self):
        cands = self._cands(50)
        to_render, total = self.cap_candidates(cands)
        assert total == 50
        assert len(to_render) == 50
        assert to_render is cands  # no copy when under the cap

    def test_exactly_at_cap_returns_all(self):
        cands = self._cands(200)
        to_render, total = self.cap_candidates(cands)
        assert total == 200
        assert len(to_render) == 200

    def test_over_cap_truncates_but_reports_full_total(self):
        # The 782-candidate "פזורה" case.
        cands = self._cands(782)
        to_render, total = self.cap_candidates(cands)
        assert total == 782, "header must show the FULL count"
        assert len(to_render) == 200, "only the cap is rendered"
        assert to_render == cands[:200]

    def test_custom_cap(self):
        cands = self._cands(10)
        to_render, total = self.cap_candidates(cands, max_rendered=3)
        assert total == 10
        assert len(to_render) == 3

    def test_empty_list(self):
        to_render, total = self.cap_candidates([])
        assert total == 0
        assert to_render == []


# ===========================================================================
# Tests: Threat boundary asserts (static source inspection)
# ===========================================================================

class TestThreatBoundaryAsserts:
    """Source-level asserts that the security boundaries are not breached."""

    def _get_source_lines(self):
        import inspect
        return inspect.getsource(cgrid).splitlines()

    def test_no_direct_iiif_url_in_source(self):
        """build_thumbnail_url must never emit a direct iiif.nli.org.il URL."""
        lines = self._get_source_lines()
        # Allow comments/docstrings; check that no f-string / return produces it
        code_lines = [
            l for l in lines
            if not l.lstrip().startswith("#")
            and "iiif.nli.org.il" in l
        ]
        # Only docstring lines (inside triple-quoted strings) are OK
        # We check that none of those lines contain `return` or `f"` (actual code)
        for line in code_lines:
            stripped = line.strip()
            assert not stripped.startswith("return"), \
                f"Direct iiif.nli.org.il URL in return statement: {line}"

    def test_no_handle_image_error_in_source(self):
        """handleImageError must not appear as a callable/function call in functional code.

        It may appear in comments and docstrings (as a prohibition note) but
        must never be invoked as a JS handler string or Python call.
        """
        lines = self._get_source_lines()
        # Look for lines that call or reference handleImageError as JS/Python code
        # (not just mentions in comments/docstrings).  The key patterns would be:
        #   js_handler="...handleImageError..."   (JS handler)
        #   .on('error', js_handler='...handleImageError...')
        #   or a Python function call handleImageError(...)
        for line in lines:
            stripped = line.lstrip()
            if "handleImageError" not in line:
                continue
            # Skip comment lines
            if stripped.startswith("#"):
                continue
            # Skip docstring-style lines (contain the word as a prohibition note,
            # not as a function call).  A call would have '(' or '=' nearby.
            # We allow the word in strings that describe the prohibition.
            assert "handleImageError(" not in line and \
                   ("js_handler" not in line or "no handleImageError" in line or "NO handleImageError" in line), \
                   f"handleImageError appears as functional code: {line!r}"

    def test_no_raw_storage_user_access_in_code(self):
        """app.storage.user must not appear as a Python expression in functional code."""
        lines = self._get_source_lines()
        # Only allow in comments and string literals (docstrings)
        for i, line in enumerate(lines, 1):
            stripped = line.lstrip()
            if stripped.startswith("#"):
                continue  # skip comments
            if "app.storage.user" in line:
                # Check it's inside a string literal (docstring context)
                # Simple heuristic: the surrounding module docstring lines
                # are all in the top section and contain known marker text
                assert "CI-guarded" in line or "Zero raw" in line or "zero raw" in line, \
                    f"Line {i}: app.storage.user in non-comment, non-docstring code: {line!r}"


# ===========================================================================
# Add-as-Join in the TABLE bulk action bar — enabled
# only when exactly ONE row is selected (pairwise anchor + one candidate).
# ===========================================================================

class _RecordingBtn:
    """Mock NiceGUI button — records props() add/remove + tooltip + on_click."""

    def __init__(self, *args, **kwargs):
        self.init_args = args
        self.init_kwargs = kwargs
        self.props_history: list = []  # list of (positional_str, remove_kwarg)
        self.tooltips: list = []
        self.on_click = kwargs.get("on_click")

    def props(self, s: str = "", *, remove: str = None):
        self.props_history.append((s, remove))
        return self

    def style(self, *a, **k):
        return self

    def tooltip(self, t):
        self.tooltips.append(t)
        return self

    def on(self, event, handler=None, **kwargs):
        # The bulk-bar triage buttons attach handlers via .on('click', ...).
        # Capture a click handler if one is supplied this way.
        if event == "click" and handler is not None:
            self.on_click = handler
        return self

    def classes(self, *a, **k):
        return self

    def is_currently_disabled(self) -> bool:
        """Replay props history to compute the current disabled state."""
        disabled = "disable" in (self.init_kwargs.get("props") or "")
        for s, remove in self.props_history:
            if s and "disable" in s:
                disabled = True
            if remove and "disable" in remove:
                disabled = False
        return disabled


def _build_table_with_mock_ui(*, on_add_as_join=None, candidates=None):
    """Build create_candidate_table under a mocked NiceGUI ``ui``.

    Returns (selection_handler, add_join_btn, button_factory_calls).
    selection_handler is the function registered on the table's 'selection' event.
    """
    from unittest.mock import MagicMock, patch

    candidates = candidates or []

    # Element factory shared by row/column/label/icon
    def _mk_el():
        el = MagicMock()
        el.__enter__ = lambda s: s
        el.__exit__ = MagicMock(return_value=False)
        for m in ("classes", "props", "style", "mark", "tooltip", "on", "set_text"):
            setattr(el, m, MagicMock(return_value=el))
        return el

    created_buttons: list = []

    def _button_factory(*args, **kwargs):
        btn = _RecordingBtn(*args, **kwargs)
        created_buttons.append(btn)
        return btn

    table_handlers: dict = {}

    def _make_table(*args, **kwargs):
        t = MagicMock()
        t.__enter__ = lambda s: s
        t.__exit__ = MagicMock(return_value=False)
        t.classes = MagicMock(return_value=t)
        t.props = MagicMock(return_value=t)
        t.style = MagicMock(return_value=t)

        def _on(event, handler=None, **kw):
            if handler is not None:
                table_handlers[event] = handler
            return t
        t.on = MagicMock(side_effect=_on)
        return t

    with patch("web.components.candidate_grid.ui") as mock_ui:
        mock_ui.button = MagicMock(side_effect=_button_factory)
        mock_ui.table = MagicMock(side_effect=_make_table)
        for attr in ("row", "column", "label", "icon", "grid"):
            factory = MagicMock(side_effect=lambda *a, **k: _mk_el())
            setattr(mock_ui, attr, factory)

        cgrid.create_candidate_table(
            candidates,
            triage={},
            enrichment={},
            on_add_as_join=on_add_as_join,
        )

    # The Add-as-Join button is the one carrying icon='add_link'
    add_join_btn = next(
        (b for b in created_buttons if b.init_kwargs.get("icon") == "add_link"),
        None,
    )
    return table_handlers.get("selection"), add_join_btn, created_buttons


class TestTableAddAsJoinSingleSelectGate:
    """Issue A: the table bulk-bar Add-as-Join button is enabled only on a single
    selected row, and calls back with the row's sys_id + RAW shelfmark."""

    def test_table_accepts_on_add_as_join_param(self):
        import inspect
        sig = inspect.signature(cgrid.create_candidate_table)
        assert "on_add_as_join" in sig.parameters, (
            "Issue A: create_candidate_table must accept on_add_as_join="
        )

    def test_add_join_button_created_when_callback_provided(self):
        _sel, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: None,
        )
        assert add_join_btn is not None, (
            "Issue A: an Add-as-Join button (icon='add_link') must be created in the "
            "table bulk bar when on_add_as_join is provided."
        )

    def test_add_join_button_starts_disabled(self):
        _sel, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: None,
        )
        assert add_join_btn.is_currently_disabled(), (
            "Issue A: Add-as-Join must start disabled (no selection yet)."
        )

    def test_add_join_enabled_on_exactly_one_selection(self):
        sel_handler, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: None,
        )
        assert sel_handler is not None, "selection handler must be registered"

        # Simulate selecting exactly one row
        from types import SimpleNamespace
        ev = SimpleNamespace(args=[{"sys_id": "S1", "shelfmark_raw": "T-S 1.1"}])
        sel_handler(ev)
        assert not add_join_btn.is_currently_disabled(), (
            "Issue A: Add-as-Join must be ENABLED when exactly one row is selected."
        )

    def test_add_join_disabled_on_two_selections(self):
        sel_handler, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: None,
        )
        from types import SimpleNamespace
        # First select one (enables), then two (must re-disable)
        sel_handler(SimpleNamespace(args=[{"sys_id": "S1", "shelfmark_raw": "T-S 1.1"}]))
        sel_handler(SimpleNamespace(args=[
            {"sys_id": "S1", "shelfmark_raw": "T-S 1.1"},
            {"sys_id": "S2", "shelfmark_raw": "T-S 2.2"},
        ]))
        assert add_join_btn.is_currently_disabled(), (
            "Issue A: Add-as-Join must be DISABLED when more than one row is selected."
        )

    def test_add_join_disabled_on_zero_selection(self):
        sel_handler, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: None,
        )
        from types import SimpleNamespace
        sel_handler(SimpleNamespace(args=[{"sys_id": "S1", "shelfmark_raw": "T-S 1.1"}]))
        sel_handler(SimpleNamespace(args=[]))
        assert add_join_btn.is_currently_disabled(), (
            "Issue A: Add-as-Join must be DISABLED when the selection is cleared."
        )

    def test_add_join_click_calls_back_with_sysid_and_raw_shelfmark(self):
        captured = []
        sel_handler, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: captured.append((sid, sm)),
        )
        from types import SimpleNamespace
        sel_handler(SimpleNamespace(args=[{"sys_id": "S42", "shelfmark_raw": "T-S 42.42"}]))

        # The bulk button's on_click is captured at init
        on_click = add_join_btn.on_click
        assert callable(on_click), "Add-as-Join must have an on_click handler"
        on_click()
        assert captured == [("S42", "T-S 42.42")], (
            "Issue A: clicking Add-as-Join with one selection must call back with the "
            f"row's sys_id + RAW shelfmark (no badge prefix). Got: {captured!r}"
        )

    def test_add_join_click_noop_when_not_exactly_one(self):
        captured = []
        sel_handler, add_join_btn, _btns = _build_table_with_mock_ui(
            on_add_as_join=lambda sid, sm: captured.append((sid, sm)),
        )
        from types import SimpleNamespace
        sel_handler(SimpleNamespace(args=[
            {"sys_id": "S1", "shelfmark_raw": "T-S 1.1"},
            {"sys_id": "S2", "shelfmark_raw": "T-S 2.2"},
        ]))
        add_join_btn.on_click()
        assert captured == [], (
            "Issue A: Add-as-Join click must be a no-op when not exactly one row selected."
        )

    def test_no_add_join_button_when_callback_absent(self):
        _sel, add_join_btn, _btns = _build_table_with_mock_ui(on_add_as_join=None)
        assert add_join_btn is None, (
            "Issue A: no Add-as-Join button should be created when on_add_as_join is None."
        )


class TestTableRowsHaveRawShelfmark:
    """Issue A support: table rows must carry a raw (un-prefixed) shelfmark so the
    single-select Add-as-Join can resolve it without the badge marker."""

    def test_make_table_rows_includes_shelfmark_raw(self):
        from dataclasses import dataclass as _dc

        @_dc
        class _C:
            uid: str
            sys_id: str
            shelfmark: str
            title: str = ""
            page: object = None
            score: object = None
            snippet: str = ""
            # Fields read by badge_and_tooltip / _make_table_rows
            is_anchor_self: bool = False
            via_other_side: bool = False
            via_vs: bool = False
            vs_rank: object = None

        rows = cgrid._make_table_rows(
            [_C(uid="u1", sys_id="S1", shelfmark="T-S 1.1")],
            triage={},
            enrichment={},
        )
        assert rows, "expected one row"
        assert rows[0].get("shelfmark_raw") == "T-S 1.1", (
            "Issue A: each table row must carry 'shelfmark_raw' (the un-prefixed shelfmark)."
        )


# ===========================================================================
# Candidate grid fixes
# ===========================================================================

import inspect as _inspect  # noqa: E402


def test_grid_accepts_new_callbacks():
    """create_candidate_grid must accept on_add_to_puzzle,
    on_card_select, and selected_sys_ids."""
    sig = _inspect.signature(cgrid.create_candidate_grid)
    for p in ("on_add_to_puzzle", "on_card_select", "selected_sys_ids"):
        assert p in sig.parameters, (
            f"create_candidate_grid must accept {p!r}."
        )


# ---------------------------------------------------------------------------
# Breaker-aware grid thumbnail routing
# ---------------------------------------------------------------------------
# When NLI is UP (breaker closed) non-Oxford thumbnails use the fast NLI proxy
# (unchanged). When NLI is DOWN (breaker open) they route to the provider's own
# proxy so CUDL/Manchester/JTS thumbnails still resolve during an outage.

class TestSeed010BreakerAwareThumbnail:
    def test_nli_up_routes_cul_to_nli_proxy(self, monkeypatch):
        import shared.nli_circuit_breaker as br
        monkeypatch.setattr(br, "is_open", lambda: False)
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.1", library_code="CUL")
        assert url.startswith(f"/api/nli_image_by_sysid/{_NLI_SYS_ID}")

    def test_nli_down_routes_cul_to_cambridge_proxy(self, monkeypatch):
        import shared.nli_circuit_breaker as br
        monkeypatch.setattr(br, "is_open", lambda: True)
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.1", library_code="CUL")
        assert url.startswith(f"/api/cambridge_image/{_NLI_SYS_ID}")
        assert "iiif.nli.org.il" not in url

    def test_nli_down_routes_manchester_and_jts(self, monkeypatch):
        import shared.nli_circuit_breaker as br
        monkeypatch.setattr(br, "is_open", lambda: True)
        man = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="x", library_code="Manchester")
        jts = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="ENA 1.1", library_code="JTS")
        assert man.startswith(f"/api/manchester_image/{_NLI_SYS_ID}")
        assert jts.startswith(f"/api/jts_image/{_NLI_SYS_ID}")

    def test_nli_down_unknown_library_stays_nli_proxy(self, monkeypatch):
        """BL/RNL/etc. have no alternate provider → still the NLI proxy even when down."""
        import shared.nli_circuit_breaker as br
        monkeypatch.setattr(br, "is_open", lambda: True)
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="Or 1.1", library_code="BL")
        assert url.startswith(f"/api/nli_image_by_sysid/{_NLI_SYS_ID}")

    def test_nli_down_oxford_still_uses_oxford_fork(self, monkeypatch):
        """Oxford fork wins before provider routing even when NLI is down."""
        import shared.nli_circuit_breaker as br
        monkeypatch.setattr(br, "is_open", lambda: True)
        url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="MS Heb. e.93/58", library_code="Oxford")
        assert "/api/nli_image_by_sysid" not in url
        assert "iiif.nli.org.il" not in url


def test_a_picture_size_is_one_of_four_and_medium_without_one():
    from web.components.candidate_grid import CARD_SIZES, normalize_card_size
    assert normalize_card_size(None) == 'm' and normalize_card_size('xxl') == 'm' and normalize_card_size('xl') == 'xl'
    assert normalize_card_size(['l']) == 'm'   # a mangled stored value, not a crash
    for at in (1, 2):       # a card's image, a row's
        heights = [CARD_SIZES[key][at] for key in ('s', 'm', 'l', 'xl')]
        assert heights == sorted(set(heights))


def test_thumbnail_width_is_the_callers():
    url = build_thumbnail_url(_NLI_SYS_ID, page=1, shelfmark="T-S 12.100",
                              library_code="CUL", width=600)
    assert url.endswith("&width=600")


# ---------------------------------------------------------------------------
# The bar above the results, and what the results are drawn as
# ---------------------------------------------------------------------------

def _drawn(cands, **kwargs):
    """What create_candidate_grid put on the page, as a list of elements."""
    from nicegui import ui
    with ui.column() as root:
        cgrid.create_candidate_grid(cands, **kwargs)
    out, todo = [], [root]
    while todo:
        el = todo.pop(0)
        out.append(el)
        todo[:0] = [child for slot in el.slots.values() for child in slot.children]
    return out


def _marked(els, marker):
    return [el for el in els if marker in getattr(el, "_markers", [])]


def _candidates(n, **kw):
    from shared.joins_lab import Candidate
    return [Candidate(sys_id=f"99000{i:03d}0205171", shelfmark=f"T-S {i}.1", title="", library_code="CUL",
                      page=1, **kw) for i in range(n)]


def test_look_alikes_are_cards_and_a_searchs_pages_are_rows():
    cands = _candidates(3)
    cards = _drawn(cands)
    assert len(_marked(cards, "joins-card")) == 3 and not _marked(cards, "joins-row")
    rows = _drawn(cands, look=cgrid.ResultsLook(rows=True))
    assert len(_marked(rows, "joins-row")) == 3 and not _marked(rows, "joins-card")


def test_the_bar_says_how_many_or_the_searchs_own_words():
    cands = _candidates(2)
    for lang, one, two in (("en", "1 result", "2 results"), ("he", "תוצאה אחת", "2 תוצאות")):
        with using_language(lang):
            assert _marked(_drawn(cands), "joins-count")[0].text == two
            assert _marked(_drawn(cands[:1]), "joins-count")[0].text == one
    said = _drawn(cands, look=cgrid.ResultsLook(count_text="2 pages where a line ends with these words"))
    assert _marked(said, "joins-count")[0].text == "2 pages where a line ends with these words"


def test_a_single_result_has_no_filters_or_sort_unless_a_filter_made_it_so():
    one, two = _candidates(1), _candidates(2)
    calls = dict(on_order_change=lambda o: None, on_filter_change=lambda: None)
    assert not _marked(_drawn(one, all_candidates=one, **calls), "joins-order")
    assert _marked(_drawn(two, all_candidates=two, **calls), "joins-order")
    filtered = _drawn(one, all_candidates=two, filter_state={"libraries": ["CUL"]}, **calls)
    assert _marked(filtered, "joins-order") and _marked(filtered, "joins-filter-library")


def test_the_pictures_grow_and_shrink_by_one_size():
    asked = []
    els = _drawn(_candidates(2), all_candidates=_candidates(2),
                 look=cgrid.ResultsLook(size="s", on_size=asked.append))
    smaller, larger = _marked(els, "joins-images-smaller")[0], _marked(els, "joins-images-larger")[0]
    assert not smaller.enabled and larger.enabled      # nothing under the smallest
    next(li for li in larger._event_listeners.values() if li.type == "click").handler(None)
    assert asked == ["m"]
    table = _drawn(_candidates(2), all_candidates=_candidates(2),
                   look=cgrid.ResultsLook(table=True, on_size=asked.append))
    assert not _marked(table, "joins-images-larger")   # the table has no pictures


def test_prev_and_next_leave_the_direction_to_the_document():
    """The page is dir=rtl in Hebrew, so a plain row already puts Prev on the right; the row was once
    reversed for Hebrew as well, which turned it back."""
    import pathlib
    for path in ("web/components/candidate_grid.py", "web/components/compare_modal.py"):
        src = pathlib.Path(path).read_text(encoding="utf-8")
        assert "flex-row-reverse" not in src, path
