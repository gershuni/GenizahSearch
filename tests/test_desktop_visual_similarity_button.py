# -*- coding: utf-8 -*-
"""The desktop's "Visual Similarity (N)" button, in Browse and in the Manuscript Viewer.

The website's Browse page says when a manuscript has visual look-alikes; the desktop said so
only inside the Joins Lab. Pinned here, on the real widgets (the real Browse tab on a bare
window, the real viewer) and the real service over a small database:

* the button shows the website's words and count, in English and in Hebrew;
* it is hidden without the database, for a manuscript with no look-alikes, for a file of My
  Library and when nothing is loaded, and it follows the manuscript on screen;
* a click opens the Joins Lab on that manuscript with Visual Similarity on.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import ast
import os
import pathlib
import sqlite3
from unittest.mock import MagicMock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMainWindow, QPushButton  # noqa: E402

import desktop.result_dialog as rd  # noqa: E402
import genizah_app  # noqa: E402
import genizah_core  # noqa: E402
import shared.visual_similarity_service as vs_service  # noqa: E402
from desktop.visual_similarity_button import (  # noqa: E402
    ICON, VisualSimilarityButton, label, lookalike_count, shelfmark_of)
from desktop.widgets.overflow_row import explicitly_hidden  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

REPO = pathlib.Path(__file__).resolve().parent.parent

WITH = "990001234560205171"       # three look-alikes
OTHER = "990007654320205171"      # one look-alike
WITHOUT = "990005555550205171"    # in the corpus, none in the database
LOCAL = "970000000123"            # a file of My Library


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    # tr() reads the language of whoever runs the tests; these assert English labels.
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")


def _database(path):
    conn = sqlite3.connect(str(path))
    conn.execute("""CREATE TABLE visual_suggestions (
        alma_id_a INTEGER NOT NULL, alma_id_b INTEGER NOT NULL,
        svm_score REAL NOT NULL, PRIMARY KEY (alma_id_a, alma_id_b))""")
    conn.execute("CREATE INDEX idx_vs_a ON visual_suggestions(alma_id_a)")
    conn.executemany("INSERT INTO visual_suggestions VALUES (?,?,?)", [
        (int(WITH), 201, 15.5), (int(WITH), 202, 12.25), (int(WITH), 203, 10.0),
        (int(OTHER), 301, 9.5)])
    conn.commit()
    conn.close()


def _serve(monkeypatch, db_path):
    """The real service over ``db_path``, as get_vs_service() hands it out."""
    service = vs_service.VisualSimilarityService(db_path=str(db_path))
    monkeypatch.setattr(vs_service, "_vs_instance", service)
    return service


@pytest.fixture
def database(tmp_path, monkeypatch):
    path = tmp_path / "visual_similarity.db"
    _database(path)
    service = _serve(monkeypatch, path)
    yield service
    service.close()


@pytest.fixture
def no_database(tmp_path, monkeypatch):
    service = _serve(monkeypatch, tmp_path / "not-downloaded.db")
    assert not service.is_available()
    return service


# -- the count --------------------------------------------------------------------------------

def test_the_count_is_the_services_and_nothing_is_zero(database):
    assert lookalike_count(WITH) == 3
    assert lookalike_count(OTHER) == 1
    for nothing in (WITHOUT, LOCAL, "not-a-number", "", None):
        assert lookalike_count(nothing) == 0


def test_without_the_database_every_count_is_zero(no_database):
    assert lookalike_count(WITH) == 0


def test_a_service_that_fails_counts_zero_and_never_raises(monkeypatch):
    def broken():
        raise RuntimeError("the file is locked")
    monkeypatch.setattr(vs_service, "get_vs_service", broken)
    assert lookalike_count(WITH) == 0


def test_the_labs_anchor_is_named_by_the_catalogue_or_by_its_number():
    class Catalogue:
        def __init__(self, answer):
            self.answer = answer

        def get_meta_for_id(self, sid):
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer, "a title"

    assert shelfmark_of(Catalogue("T-S 12.123"), WITH) == "T-S 12.123"
    for nothing in ("Unknown", "", None, RuntimeError("the catalogue is closed")):
        assert shelfmark_of(Catalogue(nothing), WITH) == WITH


def test_the_label_is_the_websites_string():
    assert label(7) == "Visual Similarity (7)"
    page = (REPO / "web" / "pages" / "browse_enrichment.py").read_text(encoding="utf-8")
    assert """f'{tr("Visual Similarity")} ({vs_count})'""" in page    # the chip this mirrors


def test_the_button_alone_shows_hides_and_calls(database):
    opened = []
    button = VisualSimilarityButton(lambda: opened.append(1))
    try:
        assert explicitly_hidden(button) and button.styleSheet() == ""
        assert button.show_for(WITH) == 3
        assert not button.isHidden()
        assert button.text() == "Visual Similarity (3)" and button.icon().name() == ICON == "compare"
        assert button.toolTip() == button.accessibleName() == "Visual Similarity (3)"
        button.click()
        assert opened == [1]
        assert button.show_for(WITHOUT) == 0 and explicitly_hidden(button)
        assert button.show_for(OTHER) == 1 and button.text() == "Visual Similarity (1)"
        assert button.show_for(None) == 0 and explicitly_hidden(button)
    finally:
        button.deleteLater()


def test_the_button_reads_hebrew_in_hebrew(database, monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "he")
    button = VisualSimilarityButton(lambda: None)
    try:
        button.show_for(WITH)
        assert button.text() == "\u05d3\u05de\u05d9\u05d5\u05df \u05d7\u05d6\u05d5\u05ea\u05d9 (3)"
    finally:
        button.deleteLater()


# -- Browse -----------------------------------------------------------------------------------

class _Meta:
    def get_meta_for_id(self, sid):
        return {WITH: "T-S 12.123", OTHER: "MS Heb c 57"}.get(sid, "Unknown"), ""


@pytest.fixture
def browse(monkeypatch):
    """The real Browse tab on a bare window: `__new__` plus the one attribute `__init__` gives
    the tab, rather than `GenizahGUI()`, which opens the index, the sidecars and every tab."""
    monkeypatch.setattr(genizah_app.shelf_picker, "shelf_tree_service", lambda: None)
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.current_browse_sid = None
    w.setCentralWidget(w.create_browse_tab())
    w.meta_mgr = _Meta()
    w.opened = []
    w.open_joins_workbench = lambda res, source="text", pick_callback=None: w.opened.append((res, source))
    yield w
    w.close()
    w.deleteLater()


def _show(w, sid):
    """What every path that changes Browse's manuscript does (tests/test_web_links.py holds
    that each assignment is followed by this sync)."""
    w.current_browse_sid = sid
    w._sync_browse_cite_button()


def test_browse_has_a_flat_button_after_what_is_known_of_the_page(browse):
    from desktop import theme
    button = browse.btn_b_lookalikes
    assert isinstance(button, VisualSimilarityButton) and type(button).__bases__ == (QPushButton,)
    assert theme.role_of(button) == theme.FLAT_ROLE  # no style string of its own
    bar = button.parentWidget().layout()
    widgets = [bar.itemAt(i).widget() for i in range(bar.count())]
    assert widgets.index(button) == widgets.index(browse.btn_b_measurements) + 1 == len(widgets) - 1
    assert explicitly_hidden(button)                 # nothing loaded: nothing to offer


def test_browse_shows_the_count_and_follows_the_manuscript(browse, database):
    button = browse.btn_b_lookalikes
    _show(browse, WITH)
    assert not button.isHidden() and button.text() == "Visual Similarity (3)"
    _show(browse, WITHOUT)
    assert explicitly_hidden(button)
    _show(browse, OTHER)
    assert not button.isHidden() and button.text() == "Visual Similarity (1)"
    _show(browse, LOCAL)
    assert explicitly_hidden(button)
    _show(browse, WITH)
    _show(browse, None)                              # a load that did not resolve
    assert explicitly_hidden(button)


def test_browse_hides_the_button_without_the_database(browse, no_database):
    _show(browse, WITH)
    assert explicitly_hidden(browse.btn_b_lookalikes)


def test_browse_click_opens_the_joins_lab_with_visual_similarity_on(browse, database):
    _show(browse, WITH)
    browse.current_browse_p = 2
    browse.browse_original_text = "the page's text"
    browse.btn_b_lookalikes.click()
    assert len(browse.opened) == 1
    res, source = browse.opened[0]
    assert source == "visual"                        # open_joins_workbench turns the toggle on
    assert res["display"]["id"] == WITH and res["display"]["shelfmark"] == "T-S 12.123"
    assert res["display"]["img"] == 2 and res["uid"] == f"{WITH}_P002"
    assert res["full_text"] == "the page's text"


def test_browse_click_names_a_manuscript_the_catalogue_does_not_know_by_its_number(browse, database):
    """The catalogue answers "Unknown" for a number it has not read (its file is still loading):
    the lab's anchor then carries the system number, not that word."""
    browse.meta_mgr.get_meta_for_id = lambda sid: ("Unknown", "")
    _show(browse, WITH)
    browse.btn_b_lookalikes.click()
    assert browse.opened[0][0]["display"]["shelfmark"] == WITH


def test_find_joins_names_the_volume_whose_page_is_on_show(browse, database):
    _show(browse, WITH)
    browse.current_browse_p, browse.current_browse_volume_ie = 2, "IE22"
    browse._browse_open_join_workbench()
    browse.current_browse_volume_ie = None
    browse._browse_open_join_workbench()
    assert [res["uid"] for res, _source in browse.opened] == ["IE22_P002", f"{WITH}_P002"]


def test_the_click_lands_in_the_real_joins_lab_on_its_look_alikes(browse, database, monkeypatch):
    """The whole way: the button, the real `open_joins_workbench`, the real Joins Lab. Only the
    lab's loaders are held back (the fragment's page and details, its known joins, the results'
    pictures and sizes), so that no worker starts; the way and the look-alikes it lists are the lab's own."""
    from desktop import join_workbench as jw, joins_page_pane, joins_pane
    monkeypatch.setattr(jw.JoinWorkbenchWindow, "_reload_known_joins", lambda self, gen=None: None)
    monkeypatch.setattr(jw.JoinWorkbenchWindow, "_read_details", lambda self: None)
    monkeypatch.setattr(joins_page_pane.PagePane, "_read", lambda self, *a, **k: None)
    monkeypatch.setattr(joins_pane.JoinCandidatePane, "_find_pictures", lambda self, wanted: None)
    monkeypatch.setattr(joins_pane.JoinCandidatePane, "read_text", lambda self, sid, page, done, volume: None)
    monkeypatch.setattr(joins_pane.JoinCandidatePane, "_start_enrich", lambda self, *a, **k: None)
    del browse.open_joins_workbench                  # the real method again
    browse.meta_mgr = MagicMock(csv_bank={})
    browse.meta_mgr.get_meta_for_id.return_value = ("T-S 12.123", "")
    browse.searcher, browse.joins_mgr, browse._join_workbench = MagicMock(), MagicMock(), None
    events = []
    browse._emit_feature_opened = lambda **kw: events.append(kw)
    try:
        _show(browse, WITH)
        # Find joins first: the lab opens on the manuscript in the way last used, so it is the
        # click below, not the lab, that goes to the look-alikes.
        browse._browse_open_join_workbench()
        lab = browse._join_workbench
        pane = lab._candidate_pane
        assert lab._anchor_sid == WITH and pane.find.ways["look"].isEnabled()
        pane.find.choose("text")
        assert pane.find.way == "text"
        browse.btn_b_lookalikes.click()
        assert browse._join_workbench is lab and lab._anchor_sid == WITH
        assert pane.find.way == "look" and pane.find.ways["look"].isChecked()
        assert [c.sys_id for c in pane._vs_cands] == ["201", "202", "203"]
        assert events == [{"feature_name": "joins_lab"}, {"dialog_name": "visual_similarity"}]
    finally:
        if browse._join_workbench is not None:
            browse._join_workbench.close()
            browse._join_workbench.deleteLater()


# -- the Manuscript Viewer ----------------------------------------------------------------------

class _ViewerMeta:
    nli_cache: dict = {}

    def parse_full_id_components(self, header):
        return {"sys_id": header or None, "fl_id": None, "p_num": 1, "ie_id": None}

    def get_meta_for_id(self, sid):
        return {WITH: "T-S 12.123", WITHOUT: "T-S 1.1", OTHER: "MS Heb c 57"}.get(sid, "Unknown"), ""


def _row(sid, shelfmark):
    return {"uid": f"{sid}_P001", "raw_header": sid, "full_text": "text", "text": "text",
            "display": {"id": sid, "shelfmark": shelfmark, "title": "", "img": "1"}}


@pytest.fixture
def viewer(monkeypatch):
    """The real viewer over three results. It is built without loading one (as the other viewer
    tests build it); each test then loads results through the real `load_result_by_index`,
    whose page read answers None, so no image or metadata worker starts."""
    real_load = rd.ResultDialog.load_result_by_index
    monkeypatch.setattr(rd.ResultDialog, "load_result_by_index", lambda self, i: None)
    searcher = MagicMock()
    searcher.get_browse_page.return_value = None
    rows = [_row(WITH, "T-S 12.123"), _row(WITHOUT, "T-S 1.1"), _row(OTHER, "MS Heb c 57")]
    dlg = rd.ResultDialog(MagicMock(), rows, 0, _ViewerMeta(), searcher)
    monkeypatch.setattr(rd.ResultDialog, "load_result_by_index", real_load)
    monkeypatch.setattr(dlg, "_preload_next_result", lambda _i: None)   # it starts a thread
    dlg.opened, dlg.closed = [], []
    dlg._app = MagicMock()
    dlg._app.open_joins_workbench = lambda res, source="text": dlg.opened.append((res, source))
    monkeypatch.setattr(dlg, "close", lambda: dlg.closed.append(True))
    yield dlg
    dlg.deleteLater()


def _load(dlg, idx):
    dlg.current_result_idx = idx
    dlg.load_result_by_index(idx)


def test_the_viewer_has_a_plain_button_in_its_actions_row(viewer):
    button = viewer.btn_rd_lookalikes
    assert isinstance(button, VisualSimilarityButton) and button.styleSheet() == ""
    assert button.parentWidget() is viewer.actions_row
    row = [viewer.actions_row.row.itemAt(i).widget() for i in range(viewer.actions_row.row.count())]
    assert row.index(button) == row.index(viewer.btn_rd_find_joins) + 1
    assert explicitly_hidden(button)


def test_the_viewer_shows_the_count_and_follows_the_result(viewer, database):
    button = viewer.btn_rd_lookalikes
    _load(viewer, 0)
    assert viewer.current_sys_id == WITH
    assert not button.isHidden() and button.text() == "Visual Similarity (3)"
    _load(viewer, 1)
    assert viewer.current_sys_id == WITHOUT and explicitly_hidden(button)
    _load(viewer, 2)
    assert not button.isHidden() and button.text() == "Visual Similarity (1)"


def test_the_viewer_hides_the_button_without_the_database(viewer, no_database):
    _load(viewer, 0)
    assert viewer.current_sys_id == WITH and explicitly_hidden(viewer.btn_rd_lookalikes)


def test_the_viewer_hides_the_button_for_a_file_of_my_library(viewer, database):
    viewer.current_sys_id = WITH
    viewer._sync_lookalikes_button()
    assert not viewer.btn_rd_lookalikes.isHidden()
    viewer.current_sys_id = LOCAL
    viewer._sync_lookalikes_button()
    assert explicitly_hidden(viewer.btn_rd_lookalikes)


def test_viewer_click_opens_the_joins_lab_with_visual_similarity_on(viewer, database):
    _load(viewer, 0)
    viewer.current_p_num, viewer.current_page_text, viewer.current_page_uid = 4, "page text", f"{WITH}_P004"
    viewer.btn_rd_lookalikes.click()
    assert len(viewer.opened) == 1
    res, source = viewer.opened[0]
    assert source == "visual"
    assert res["display"]["id"] == WITH and res["display"]["shelfmark"] == "T-S 12.123"
    assert res["display"]["img"] == 4 and res["uid"] == f"{WITH}_P004" and res["full_text"] == "page text"
    assert viewer.closed == [True]                   # as Find joins: the viewer makes way for the lab


def test_viewer_click_after_the_pages_ran_into_the_next_manuscript_names_that_manuscript(viewer, database):
    """Paging past a manuscript's last image runs on into the next one (`load_page`), while the
    search result the viewer was opened on stays the first. The lab's anchor is named by the
    manuscript shown, from the catalogue, never by that result. The state is set as `load_page`
    leaves it (the test below holds that it syncs the button there)."""
    _load(viewer, 0)
    assert viewer.all_results[viewer.current_result_idx]["display"]["shelfmark"] == "T-S 12.123"
    viewer.current_sys_id = OTHER                    # the pages ran on into the next manuscript
    viewer._sync_lookalikes_button()
    viewer.current_p_num, viewer.current_page_text, viewer.current_page_uid = 1, "its text", f"{OTHER}_P001"
    assert viewer.btn_rd_lookalikes.text() == "Visual Similarity (1)"
    viewer.btn_rd_lookalikes.click()
    res, source = viewer.opened[0]
    assert source == "visual" and res["display"]["id"] == OTHER
    assert res["display"]["shelfmark"] == "MS Heb c 57"
    assert res["uid"] == f"{OTHER}_P001" and res["full_text"] == "its text"


def _run_on_into(dlg, sid):
    """What `load_page` does when the pages run on into the next manuscript: the system number
    and the dialog's row follow the folio shown, the search result stays the one opened."""
    dlg.current_sys_id = sid
    dlg._rd_align_data_with_page({"full_header": sid, "uid": f"{sid}_P001", "text": "its text"})
    dlg.current_p_num, dlg.current_page_text, dlg.current_page_uid = 1, "its text", f"{sid}_P001"


def test_find_joins_after_the_pages_ran_into_the_next_manuscript_names_that_manuscript(viewer):
    _load(viewer, 0)
    _run_on_into(viewer, OTHER)
    viewer.btn_rd_find_joins.click()
    res, source = viewer.opened[0]
    assert source == "text" and res["display"]["id"] == OTHER
    assert res["display"]["shelfmark"] == "MS Heb c 57"


def test_add_to_puzzle_after_the_pages_ran_into_the_next_manuscript_names_that_manuscript(viewer):
    added = []
    viewer._app.add_to_puzzle = lambda sid, shelfmark, folio, fl_id: added.append((sid, shelfmark))
    _load(viewer, 0)
    _run_on_into(viewer, OTHER)
    viewer._add_to_puzzle()
    assert added == [(OTHER, "MS Heb c 57")]


def test_on_the_result_itself_the_results_own_name_stays(viewer, database):
    """While the manuscript shown is the search result's, its name is the result's (a file of
    My Library has none in the catalogue): the three actions agree on it."""
    added = []
    viewer._app.add_to_puzzle = lambda sid, shelfmark, folio, fl_id: added.append((sid, shelfmark))
    viewer.meta_mgr.get_meta_for_id = lambda sid: ("Unknown", "")
    _load(viewer, 0)
    _run_on_into(viewer, OTHER)
    _run_on_into(viewer, WITH)                       # and back again
    viewer._sync_lookalikes_button()
    viewer._add_to_puzzle()
    viewer.btn_rd_find_joins.click()
    viewer.btn_rd_lookalikes.click()
    assert added == [(WITH, "T-S 12.123")]
    assert [res["display"]["shelfmark"] for res, _source in viewer.opened] == ["T-S 12.123"] * 2


def _method(path, cls, name):
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == cls:
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == name:
                    return item
    raise AssertionError(f"{path.name} has no {cls}.{name}")


def test_every_change_of_the_viewers_manuscript_resyncs_the_button():
    """`load_result_by_index` is driven above; `load_page` crosses into the next manuscript at
    a manuscript's last image. Every method that sets `current_sys_id` syncs after it."""
    tree = ast.parse((REPO / "desktop" / "result_dialog.py").read_text(encoding="utf-8-sig"))
    viewer_cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "ResultDialog")
    setters = {}
    for method in (n for n in viewer_cls.body if isinstance(n, ast.FunctionDef)):
        sets = [n.lineno for n in ast.walk(method) if isinstance(n, ast.Assign) and any(
            isinstance(t, ast.Attribute) and t.attr == "current_sys_id" for t in n.targets)]
        syncs = [n.lineno for n in ast.walk(method) if isinstance(n, ast.Call)
                 and isinstance(n.func, ast.Attribute) and n.func.attr == "_sync_lookalikes_button"]
        if sets and method.name != "__init__":
            setters[method.name] = [line for line in sets if not any(
                line < sync <= line + 6 for sync in syncs)]
    assert set(setters) == {"load_result_by_index", "load_page"}
    assert not any(setters.values()), f"current_sys_id set without a sync after it: {setters}"
