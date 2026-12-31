# -*- coding: utf-8 -*-
"""The desktop Joins Lab's look-alikes as data: a suggestion's row made a Candidate, the loading of a fragment's,
the badge a result has, and the two windows that open the lab.

What the lab does with them: tests/test_desktop_joins_pane.py and test_desktop_joins_window.py.
"""
import sqlite3

import pytest

from shared.visual_similarity_service import VisualSimilarityService
from shared.joins_lab import normalize_candidate
from desktop.join_workbench import _normalize_vs_row


@pytest.fixture
def tmp_vs_db(tmp_path):
    """Create a temporary visual_similarity.db with known VS rows for alma_id_a=100."""
    db_path = str(tmp_path / 'visual_similarity.db')
    conn = sqlite3.connect(db_path)
    conn.execute('''CREATE TABLE visual_suggestions (
        alma_id_a INTEGER NOT NULL, alma_id_b INTEGER NOT NULL,
        svm_score REAL NOT NULL, PRIMARY KEY (alma_id_a, alma_id_b))''')
    conn.execute('CREATE INDEX idx_vs_a ON visual_suggestions(alma_id_a)')
    conn.executemany('INSERT INTO visual_suggestions VALUES (?,?,?)',
        [(100, 201, 15.5), (100, 202, 12.3), (100, 203, 10.1), (100, 204, 8.7), (100, 205, 5.2)])
    conn.commit()
    conn.close()
    return db_path


def test_vs_adapter_maps_fields():
    """VS dict -> normalize_candidate produces correct Candidate fields."""
    row = {"alma_id": "990001234500205171", "svm_score": 14.7, "rank": 1}
    c = normalize_candidate(_normalize_vs_row(row))
    assert c.sys_id == "990001234500205171"
    assert c.page is None            # VS is manuscript-level (display.img=None -> page_of -> None)
    assert c.via_vs is True
    assert c.vs_rank == 1
    assert c.vs_score == 14.7


def test_vs_adapter_shelfmark_fallback():
    """Shim must never produce an empty shelfmark — cards render blank otherwise."""
    row = {"alma_id": "990007654300205171", "svm_score": 9.1, "rank": 3}
    c = normalize_candidate(_normalize_vs_row(row))
    assert c.shelfmark, "VS shim must never produce an empty shelfmark (cards render blank)"
    assert c.shelfmark == "990007654300205171"   # fallback == str(alma_id) when no metadata


def test_visual_source_greyed_when_no_vs(tmp_vs_db):
    """Anchor absent from VS DB -> has_suggestions False -> empty candidate list."""
    svc = VisualSimilarityService(db_path=tmp_vs_db, thread_safe=False)
    assert svc.has_suggestions("100") is True
    assert svc.has_suggestions("999999") is False   # anchor absent -> grey out Visual
    # When has_suggestions is False, the VS load contract is: produce []
    raw = svc.get_suggestions("999999", 200)
    assert [normalize_candidate(_normalize_vs_row(r)) for r in raw] == []


def test_load_visual_candidates_parity(tmp_vs_db):
    """The Workbench Visual source returns the SAME sys_id set as get_suggestions."""
    from desktop.joins_pane import JoinCandidatePane
    svc = VisualSimilarityService(db_path=tmp_vs_db, thread_safe=False)

    class _StubMeta:  # supplies csv_bank for the batch shelfmark enrichment
        csv_bank = {}

    class _StubWB:
        meta_mgr = _StubMeta()
        _anchor_sid = "100"

    # Call the helper unbound with a stub self exposing .wb (no Qt construction needed).
    stub = type("S", (), {"wb": _StubWB()})()
    cands = JoinCandidatePane._load_visual_candidates(stub, "100", service=svc)
    expected = {r["alma_id"] for r in svc.get_suggestions("100", 200)}
    assert {c.sys_id for c in cands} == expected      # SAME sys_id set
    assert all(c.via_vs for c in cands)
    assert all(c.shelfmark for c in cands)            # never blank (fallback)


def test_page_none_actions_do_not_crash():
    """The four-action dispatch must not crash on a page=None VS Candidate.

    candidate_to_result_dict (Browse seam) and the add-to-list img derivation both derive a
    page from c.page=None; assert they tolerate None without raising and produce safe values.
    """
    from desktop.join_workbench import candidate_to_result_dict, _normalize_vs_row
    from shared.joins_lab import normalize_candidate
    c = normalize_candidate(_normalize_vs_row({"alma_id": "990001", "svm_score": 7.0, "rank": 2}))
    assert c.page is None
    res = candidate_to_result_dict(c)                  # Browse action seam — must not raise
    assert res["display"]["id"] == "990001"
    assert res["display"]["img"] is None               # page=None propagates safely (host re-derives)
    assert (c.page or 1) == 1                           # add-to-list img derivation: None -> 1
    # puzzle + add-as-join use c.sys_id / c.shelfmark only (no page) — page-safe by construction
    assert c.sys_id and c.shelfmark


def test_invoke_pick_forwards_sysid_shelfmark():
    """_invoke_pick(callback, c) calls callback(c.sys_id, c.shelfmark) and returns True.
    Returns False without calling callback when callback is None (Qt-free / module-level helper).
    """
    from desktop.join_workbench import _invoke_pick, _normalize_vs_row
    from shared.joins_lab import normalize_candidate

    c = normalize_candidate(_normalize_vs_row(
        {"alma_id": "990001234500205171", "svm_score": 14.7, "rank": 1},
        shelfmark="T-S 12.123",
    ))

    # Case 1: valid callback — must forward sys_id + shelfmark and return True
    received = []
    def cb(sys_id, shelf):
        received.append((sys_id, shelf))

    result = _invoke_pick(cb, c)
    assert result is True, "_invoke_pick must return True when callback is provided"
    assert len(received) == 1, "_invoke_pick must call the callback exactly once"
    assert received[0] == (c.sys_id, c.shelfmark), (
        f"_invoke_pick must forward (sys_id, shelfmark); got {received[0]}"
    )

    # Case 2: None callback — must return False without calling anything
    result_none = _invoke_pick(None, c)
    assert result_none is False, "_invoke_pick must return False when callback is None"
    assert len(received) == 1, "_invoke_pick must NOT call callback when callback is None"


def _badge_stub(**kw):
    import types
    base = dict(shelfmark="T-S 1.1", is_anchor_self=False, via_other_side=False, via_vs=False)
    base.update(kw)
    return types.SimpleNamespace(**base)


def test_shelf_badge_for_visual_lookalike():
    """A visual look-alike gets Visual Similarity's icon, said in the tooltip, and no eye (View)."""
    from desktop.join_workbench import _candidate_shelf_badge

    assert _candidate_shelf_badge(_badge_stub(via_vs=True)) in (
        ("T-S 1.1", "compare", "visual similarity"), ("T-S 1.1", "compare", "דמיון חזותי"))


def test_shelf_badge_precedence_and_text_only_unbadged():
    """Precedence in the shared helper: anchor-self > other-side > visual; text-only plain."""
    from desktop.join_workbench import _candidate_shelf_badge

    # text-only -> no badge, no tooltip
    assert _candidate_shelf_badge(_badge_stub()) == ("T-S 1.1", None, None), "text-only candidate must be unbadged"

    # anchor-self wins over the other two, and says so in a word, without the old symbol
    text, icon, tip = _candidate_shelf_badge(_badge_stub(is_anchor_self=True, via_other_side=True, via_vs=True))
    assert text in ("T-S 1.1 · self", "T-S 1.1 · עצמו") and icon == "anchor" and text.endswith(f" · {tip}")

    # other-side wins over via_vs
    text, icon, tip = _candidate_shelf_badge(_badge_stub(via_other_side=True, via_vs=True))
    assert text in ("T-S 1.1 · other side", "T-S 1.1 · צד שני") and icon == "swap_horiz" and text.endswith(f" · {tip}")


def test_browse_resultdialog_vs_buttons_removed():
    """Static source scan asserts both VS buttons are gone and both Find-Joins buttons survive.

    btn_b_visual_sim must be absent from genizah_app.py.
    btn_rd_visual_sim must be absent from desktop/result_dialog.py.
    btn_b_find_joins must still be present in genizah_app.py (untouched).
    Find joins must still be in the Manuscript Viewer's Joins menu (desktop/viewer_bars.py).

    Those two opened the retired Visual Similarity window. The "Visual Similarity (N)" buttons
    added since (Browse's button, the viewer's Joins menu) open the Joins Lab with its toggle on:
    tests/test_desktop_visual_similarity_button.py.
    """
    import pathlib
    root = pathlib.Path(__file__).parent.parent
    app_src = (root / "genizah_app.py").read_text(encoding="utf-8")
    rd_src = (root / "desktop" / "result_dialog.py").read_text(encoding="utf-8")

    # VS buttons must be gone
    assert "btn_b_visual_sim" not in app_src, (
        "btn_b_visual_sim still present in genizah_app.py — Browse VS button not removed"
    )
    assert "btn_rd_visual_sim" not in rd_src, (
        "btn_rd_visual_sim still present in desktop/result_dialog.py — ResultDialog VS button not removed"
    )

    # Find-Joins buttons must survive
    assert "btn_b_find_joins" in app_src, (
        "btn_b_find_joins missing from genizah_app.py — Find Joins button incorrectly removed"
    )
    bars_src = (root / "desktop" / "viewer_bars.py").read_text(encoding="utf-8")
    assert '(tr("Find joins"), d._open_join_workbench)' in bars_src, (
        "Find joins missing from the viewer's Joins menu"
    )


def test_joinsdialog_opens_plain_and_closes():
    """_show_vs_picker opens the Workbench PLAIN (no pick_callback, no source='visual')
    then closes the JoinsDialog (self.close()).

    Static source scan of corrections_ui.py — keeps test headless (no Qt construction).
    """
    import pathlib
    src = (pathlib.Path(__file__).parent.parent / "desktop" / "corrections_ui.py").read_text(encoding="utf-8")
    assert "sys.modules[__name__]" not in src, (
        "read the real module, not the root alias stub (tests/test_no_root_alias_stubs.py)"
    )

    # Find _show_vs_picker method body
    method_start = src.find("def _show_vs_picker(")
    assert method_start != -1, "_show_vs_picker method not found in corrections_ui.py"

    # Find the next method definition after _show_vs_picker to bound the method body
    next_def = src.find("\n    def ", method_start + 1)
    assert next_def != -1, "Could not find end of _show_vs_picker method"
    method_body = src[method_start:next_def]

    # Must NOT have pick_callback= in the call (no pick-back wiring)
    assert "pick_callback=" not in method_body, (
        "_show_vs_picker still passes pick_callback= to open_joins_workbench — "
        "pick-back must be removed (reverses the earlier pick-back wiring)"
    )

    # Must NOT have source=\"visual\" in the call (plain open, toggle OFF)
    assert 'source="visual"' not in method_body, (
        "_show_vs_picker still passes source='visual' to open_joins_workbench — "
        "plain open (toggle OFF) must not force visual source"
    )

    # Must call open_joins_workbench( — i.e., it still calls the function
    assert "open_joins_workbench(" in method_body, (
        "open_joins_workbench( not found in _show_vs_picker — method must still call it"
    )

    # Must call self.close() to abandon the in-progress JoinsDialog
    assert "self.close()" in method_body, (
        "self.close() not found in _show_vs_picker — JoinsDialog must be closed "
        "after opening the Workbench so the user works in the Lab"
    )
