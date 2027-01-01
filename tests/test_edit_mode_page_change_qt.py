# -*- coding: utf-8 -*-
"""Editing a page in Browse and in the Manuscript Viewer (desktop/edit_mode.py).

Exit Edit gives back what was on screen when Edit was pressed, as it was drawn. It, and another page,
result or version, end edit mode; with something unsaved they ask first, and can save it, so nothing
typed is lost unasked and the text given back is never another page's. The "Version" chooser holds
the shown page's versions only, and is short in Browse. Signed out, the message has a Login button.

Both windows are the real ones, driven through their own handlers; the index, the corrections
server and the sources worker are stand-ins.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import MagicMock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QCoreApplication, QEvent, Qt, QUrl  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMainWindow, QMessageBox  # noqa: E402

import genizah_app as app  # noqa: E402
import genizah_core  # noqa: E402
from desktop import browse_hit, result_dialog  # noqa: E402
from desktop.widgets import text_lines_to_html  # noqa: E402
from shared.browse_map_utils import normalize_shelfmark  # noqa: E402
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: E402,F401  (fixture)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_SID = "990000000000001"
_LOCAL = "970012345601234567"
_TYPED = "typed and not saved"


def _turns():
    for _ in range(4):
        _APP.processEvents()


def _correction(page, text):
    return SimpleNamespace(id=f"c{page}", page_number=page, author_id="a", author_username="a",
                           created_at="2026-12-01", status="approved", corrected_text=text)


def _edition(page):
    """One scholar's edition of the manuscript, its text page by page: the same source id on each."""
    return {"doc_relation": "Edition", "content": f"EDITION OF PAGE {page} *note*", "id": 5,
            "source_scholar": "A scholar", "pgpid": 1}


def _translation(page):
    return {"doc_relation": "Translation", "content": f"TRANSLATION OF PAGE {page}\nits second line",
            "id": 6, "language": "English", "source_scholar": "A scholar", "pgpid": 1}


def _page(page, text=None, sid=_SID):
    return {"sys_id": sid, "p_num": page, "text": f"page {page}" if text is None else text,
            "total_pages": 3, "current_idx": page, "internal_index": page - 1, "full_header": "",
            "uid": f"{sid}_{page}"}


def _versions(combo):
    """The chooser's rows, its headings and rules apart."""
    return [combo.itemData(i)["source"] for i in range(combo.count())
            if combo.itemData(i) and combo.itemData(i)["source"] != "header"]


def _choose(combo, source):
    combo.setCurrentIndex(next(i for i in range(combo.count())
                               if (combo.itemData(i) or {}).get("source") == source))
    _turns()


@pytest.fixture
def answers(monkeypatch):
    """The question asked before unsaved changes are left: what it is answered ("save", True to drop
    them, False to keep editing), and how often."""
    from desktop import edit_mode
    asked = SimpleNamespace(leave=True, times=0)

    def ask(_window):
        asked.times += 1
        return {True: "drop", False: None}.get(asked.leave, asked.leave)
    monkeypatch.setattr(edit_mode, "ask_to_leave", ask)
    return asked


# ── Browse ───────────────────────────────────────────────────────────────────────────────────────

@pytest.fixture
def browse(monkeypatch, answers):
    """Browse's tab as the window builds it, page 1 of a three-page manuscript opened: page 1 has a
    correction of its own, the others none."""
    w = app.GenizahGUI.__new__(app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.setCentralWidget(w.create_browse_tab())
    client = w.corrections_client = MagicMock(current_user=None)
    client.is_logged_in.return_value = client.is_server_available.return_value = True
    client.get_comments_for_document.return_value = []
    client.get_page_versions.return_value = {"all_versions": [], "current_default": None}
    client.get_corrections_for_document.return_value = [_correction(1, "CORRECTION OF PAGE 1")]
    w.meta_mgr = MagicMock(
        nli_cache={_SID: {}}, get_meta_for_id=lambda _sid: ("T-S 1", "a title"),
        parse_header_smart=lambda _h: (_SID, 1), get_library_for_id=lambda _sid: None,
        get_part_for_folio=lambda _sid: None, parse_part_identifier=lambda _q: (None, False),
        parse_full_id_components=lambda _h: {"sys_id": _SID, "fl_id": None, "p_num": "1"})
    monkeypatch.setattr(genizah_core, "get_volumes_for_sys_id", lambda _sid: [])
    monkeypatch.setattr(app, "PGPSourceWorker", MagicMock())
    w.lists_mgr, w._browse_printed_cache, w._browse_folio_images = None, {_SID: False}, []
    w.browse_reading_desk_active, w._browse_pgp_worker, w._browse_pgp_doc = False, None, {}
    w.current_browse_part_id, w.current_browse_part_folios, w.current_browse_volume_ie = None, [], None
    browse_hit.init_state(w)
    browse_hit.drop_search(w)
    for name in ("_update_browse_pgp_button", "_update_joins_dropdown", "fetch_browse_thumbnail",
                 "_start_browse_enrichment"):
        setattr(w, name, lambda *a, **k: None)
    shown = {"page": 1}

    def get_browse_page(sid, p_num=None, next_prev=0, absolute_index=None, **_k):
        page = (absolute_index + 1 if absolute_index is not None else p_num or 1) + next_prev
        shown["page"] = page
        return _page(page, sid=sid) if 1 <= page <= 3 else None
    w.searcher = MagicMock(get_browse_page=get_browse_page)
    w.searcher.get_full_manuscript.return_value = [_page(1), _page(2)]
    w.searcher.get_local_browse_page.side_effect = lambda sid, **_k: _page(1, "a file", sid)
    w._lookup_local_filepath = lambda _sid: None
    w.browse_tab, w.tabs = w.centralWidget(), MagicMock()
    w.current_browse_sid = _SID
    w.resize(1000, 700)
    w.browse_render_page(_page(1))
    w._check_document_community_status()
    w._browse_offer_edit(True)
    _turns()
    yield w
    answers.leave = True
    w.close()
    w.deleteLater()
    _turns()


def _edit_browse(w, typed=_TYPED):
    w._browse_toggle_edit_mode()
    assert w.browse_edit_mode
    if typed:
        w.browse_text.setPlainText(typed)
    _turns()


def _view_all(w):
    w.btn_b_all.setEnabled(True)
    w.btn_b_all.click()


def _go(w):
    w.browse_sys_input.setText("990000000000002")
    w.browse_shelf_input.setText("")
    w._set_last_browse_field("sys")
    w.browse_load()


def _random_manuscript(w):
    w.meta_mgr.csv_bank = {"990000000000002": {}}
    assert w.btn_browse_random.icon().name() == "casino"
    w.btn_browse_random.click()


def _next_manuscript(w):
    w._browse_shelf_step = lambda _sid: None               # no shelf tree: the file's order
    w.searcher.get_adjacent_sys_id_by_file_order.return_value = "990000000000002"
    w.navigate_manuscript(1)


_LEAVE_BROWSE = {
    "next": (lambda w: w.browse_navigate(1), "page 2"),
    "page_list": (lambda w: w.combo_browse_page.setCurrentIndex(2), "page 3"),
    "view_all": (_view_all, "page 2"),
    "go": (_go, "page 1"),
    "random": (_random_manuscript, "page 1"),
    "my_library": (lambda w: w._open_local_browse(_LOCAL, {}), "a file"),
    "version": (lambda w: _choose(w.browse_version_combo, "correction"), "CORRECTION OF PAGE 1"),
    "next_manuscript": (_next_manuscript, "page 1"),
    "result": (lambda w: w.open_result_in_browse({"sys_id": "990000000000002"}), "page 1"),
}


@pytest.mark.parametrize("way", _LEAVE_BROWSE)
def test_another_page_or_version_ends_browses_edit_mode(browse, answers, way):
    """Edit mode stayed on under the new page, and Exit Edit then put the first page's text there."""
    go, text = _LEAVE_BROWSE[way]
    _edit_browse(browse)
    go(browse)
    _turns()
    assert answers.times == 1
    assert not browse.browse_edit_mode and browse.browse_text.isReadOnly()
    assert browse.browse_edit_bar.isHidden()
    shown = browse.browse_text.toPlainText()
    assert text in shown and _TYPED not in shown


@pytest.mark.parametrize("way", _LEAVE_BROWSE)
def test_keep_editing_stays_on_browses_page(browse, answers, way):
    """The reader keeps editing: the page, its text and the lists above it are as they were."""
    answers.leave = False
    _edit_browse(browse)
    sid = browse.current_browse_sid
    browse.browse_sys_input.setText(sid)
    _LEAVE_BROWSE[way][0](browse)
    _turns()
    if way != "go":                                              # there the reader typed another
        assert browse.browse_sys_input.text() == sid
    assert answers.times == 1
    assert browse.browse_edit_mode and browse.browse_text.toPlainText() == _TYPED
    assert (browse.current_browse_sid, browse.current_browse_p) == (sid, 1)
    assert browse.combo_browse_page.currentIndex() == 0 and not browse.btn_b_all.isChecked()
    assert browse.browse_version_combo.currentData()["source"] == "original"


def test_opening_the_reading_desk_ends_browses_edit_mode(browse, answers):
    fragments = [{"sys_id": "990000000000002", "shelfmark": "T-S 2", "sequence_order": 1}]
    answers.leave = False
    _edit_browse(browse)
    browse._browse_enter_reading_desk(fragments)
    assert not browse.browse_reading_desk_active
    assert browse.browse_edit_mode and browse.browse_text.toPlainText() == _TYPED
    answers.leave = True
    browse._browse_enter_reading_desk(fragments)
    _turns()
    assert browse.browse_reading_desk_active and not browse.browse_edit_mode
    assert _TYPED not in browse.browse_text.toPlainText()


def test_keep_editing_at_a_folios_link_leaves_view_all_as_it_is(browse, answers):
    _view_all(browse)
    browse.current_browse_part_id = "a Part"
    answers.leave = False
    _edit_browse(browse)
    browse._on_browse_link_clicked(QUrl("genizah://load/990000000000002"))
    assert answers.times == 1 and browse.browse_edit_mode and browse.btn_b_all.isChecked()
    assert browse.browse_viewer.isHidden() and browse.current_browse_part_id == "a Part"
    assert browse.browse_text.toPlainText() == _TYPED


def test_nothing_unsaved_is_not_asked_about(browse, answers):
    _edit_browse(browse, typed=None)
    browse.browse_navigate(1)
    _turns()
    assert answers.times == 0
    assert not browse.browse_edit_mode and "page 2" in browse.browse_text.toPlainText()


def test_a_page_drawn_by_any_other_way_ends_browses_edit_mode(browse, answers):
    """What no handler asked about (a page drawn when an answer arrives) still ends edit mode, and
    says nothing of the page before."""
    _edit_browse(browse)
    browse.browse_render_page(_page(2))
    _turns()
    assert not browse.browse_edit_mode and browse.browse_text.isReadOnly()
    assert "page 2" in browse.browse_text.toPlainText()


def test_a_message_in_the_pane_ends_browses_edit_mode(browse, answers):
    _edit_browse(browse, typed=None)
    browse.searcher.get_browse_page = lambda *a, **k: None
    browse.browse_load_page()
    assert browse.browse_text.toPlainText() == genizah_core.tr("Page not found.")
    assert not browse.browse_edit_mode and browse.browse_text.isReadOnly()
    assert _versions(browse.browse_version_combo) == ["original"]


def test_the_page_being_edited_drawn_again_keeps_the_edit(browse, answers):
    """A manuscript's catalogue record arrives, or Translations is switched: Browse draws the page
    again. That replaced what the reader had typed."""
    _edit_browse(browse)
    browse._check_document_community_status()
    browse.browse_load_page()
    _turns()
    assert browse.browse_edit_mode and browse.browse_text.toPlainText() == _TYPED
    assert browse.browse_original_page_text == "page 1"          # not what was typed
    browse._browse_toggle_edit_mode()
    assert browse.browse_text.toPlainText() == "page 1" and answers.times == 1


def test_editions_arriving_while_editing_leave_browses_edit_alone(browse, answers):
    _edit_browse(browse)
    browse._on_browse_pgp_loaded(_SID, [_edition(1)], {})
    _turns()
    combo = browse.browse_version_combo
    assert browse.browse_edit_mode and browse.browse_text.toPlainText() == _TYPED
    assert _versions(combo) == ["pgp_edition", "original", "correction"]
    assert combo.currentData()["source"] == "original"
    browse._browse_toggle_edit_mode()
    assert browse.browse_text.toPlainText() == "page 1"


@pytest.mark.parametrize("source, make", [("pgp_edition", _edition), ("pgp_translation", _translation)])
def test_browses_exit_edit_gives_back_the_version_as_it_was_drawn(browse, source, make):
    browse._on_browse_pgp_loaded(_SID, [make(1)], {})
    _choose(browse.browse_version_combo, source)
    drawn, plain = browse.browse_text.toHtml(), browse.browse_text.toPlainText()
    _edit_browse(browse)
    browse._browse_toggle_edit_mode()
    assert browse.browse_text.toPlainText() == plain
    assert browse.browse_text.toHtml() == drawn
    assert browse.browse_version_combo.currentData()["source"] == source


def test_browses_exit_edit_after_save_gives_back_the_draft_and_names_it(browse, answers):
    client = browse.corrections_client
    draft = _correction(1, _TYPED)
    draft.id, draft.status, draft.author_id, draft.author_username = "d1", "draft", "me", "me"
    client.current_user = SimpleNamespace(id="me", username="me", full_name=None, role="user")
    client.create_correction.return_value = (draft, "")
    _edit_browse(browse)
    client.get_corrections_for_document.return_value = [_correction(1, "CORRECTION OF PAGE 1"), draft]
    browse._browse_save_correction(submit=False)
    assert browse.browse_edit_mode
    assert browse.browse_version_combo.currentData()["correction_id"] == "d1"
    assert browse.browse_original_page_text == "page 1"
    browse._browse_toggle_edit_mode()
    assert browse.browse_text.toPlainText() == _TYPED and answers.times == 0
    _choose(browse.browse_version_combo, "original")
    assert browse.browse_text.toPlainText() == "page 1"


def test_browses_chooser_holds_the_shown_pages_versions(browse):
    """Page 1's correction and edition stayed in the chooser on page 2, which has none. Back on page
    1 its correction is there again."""
    combo = browse.browse_version_combo
    browse._on_browse_pgp_loaded(_SID, [_edition(1)], {})
    assert _versions(combo) == ["pgp_edition", "original", "correction"]
    browse.browse_navigate(1)
    browse._on_browse_pgp_loaded(_SID, [], {})
    assert _versions(combo) == ["original"] and not combo.isEnabled()
    assert browse._browse_text_for_parallels("page 2") == "page 2"
    browse.browse_navigate(-1)
    assert _versions(combo) == ["original", "correction"] and combo.isEnabled()
    assert combo.currentData()["source"] == "original"


def test_the_page_drawn_again_as_v08_is_named_v08(browse):
    _choose(browse.browse_version_combo, "correction")
    browse.browse_load_page()
    assert browse.browse_text.toPlainText() == "page 1"
    assert browse.browse_version_combo.currentData()["source"] == "original"
    assert _versions(browse.browse_version_combo) == ["original", "correction"]


def test_browses_edition_chosen_on_the_next_page_is_that_pages(browse):
    """An edition was kept by its source's id, the same on every page: chosen again on page 2 it
    showed page 1's text."""
    combo = browse.browse_version_combo
    for page in (1, 2):
        browse._on_browse_pgp_loaded(_SID, [_edition(page)], {})
        _choose(combo, "original")
        _choose(combo, "pgp_edition")
        assert f"EDITION OF PAGE {page}" in browse.browse_text.toPlainText()
        browse.browse_navigate(1)


def test_a_my_library_file_in_browse_has_no_versions_of_the_last_page(browse):
    browse._on_browse_pgp_loaded(_SID, [_edition(1)], {})
    browse._open_local_browse(_LOCAL, {})
    assert "a file" in browse.browse_text.toPlainText()
    assert _versions(browse.browse_version_combo) == ["original"]
    assert browse._browse_text_for_parallels("a file") == "a file"


def test_v08_of_a_page_with_no_text_empties_browses_pane(browse):
    browse.browse_render_page(_page(2, text=""))
    browse._on_browse_pgp_loaded(_SID, [_edition(2)], {})
    _choose(browse.browse_version_combo, "original")
    assert browse.browse_text.toPlainText() == ""


def test_another_volume_fetches_its_own_sources(browse, answers):
    combo = browse.combo_browse_volume
    combo.blockSignals(True)
    combo.addItem("1", "IE1")
    combo.addItem("2", "IE2")
    combo.blockSignals(False)
    browse._refresh_browse_images_for_volume = lambda *_: None
    asked = []
    browse._browse_refresh_pgp_for_page = lambda: asked.append(browse.current_browse_volume_ie)
    answers.leave = False
    _edit_browse(browse)
    combo.setCurrentIndex(1)
    assert combo.currentIndex() == 0 and browse.current_browse_volume_ie is None and asked == []
    answers.leave = True
    combo.setCurrentIndex(1)
    assert browse.current_browse_volume_ie == "IE2" and asked == ["IE2"] and not browse.browse_edit_mode


# ── The Manuscript Viewer ────────────────────────────────────────────────────────────────────────

@pytest.fixture
def viewer(monkeypatch, answers):
    """The Viewer on the first of two results, page 1 of a three-page manuscript; the corrections
    server does not answer."""
    parent = MagicMock()
    client = parent.corrections_client
    client.is_logged_in.return_value = True
    client.is_server_available.return_value = False
    for name in ("_populate_pgp_combo", "_auto_select_pgp_edition"):
        setattr(parent, name, lambda *a, _f=getattr(app.GenizahGUI, name), **k: _f(parent, *a, **k))
    monkeypatch.setattr(result_dialog, "PGPSourceWorker", MagicMock())
    monkeypatch.setattr(genizah_core, "get_volumes_for_sys_id", lambda _sid: [])
    cls = result_dialog.ResultDialog
    for name in ("_rd_update_joins_menu", "_rd_start_metadata", "_refresh_compound_strip",
                 "_update_add_to_list_button", "cancel_image_thread", "_another_manuscript",
                 "_render_local_pdf_image", "_cancel_local_pdf_image", "_preload_next_result"):
        monkeypatch.setattr(cls, name, lambda *a, **k: None)
    monkeypatch.setattr(cls, "_rd_displayed_image_keys", lambda *a, **k: (None, None))
    monkeypatch.setattr(cls, "_pdf_controller", lambda self: None)
    meta = MagicMock(get_meta_for_id=lambda _sid: ("T-S 1", "a title"),
                     parse_full_id_components=lambda h: {"sys_id": h or _SID, "fl_id": None,
                                                         "p_num": "1", "ie_id": None})
    texts = {}

    def get_browse_page(sid, p_num=None, next_prev=0, absolute_index=None, **_k):
        page = (absolute_index + 1 if absolute_index is not None and next_prev else p_num or 1) + next_prev
        return _page(page, texts.get(page), sid) if 1 <= page <= 3 else None
    searcher = MagicMock(get_browse_page=get_browse_page)
    searcher.get_local_browse_page.side_effect = lambda sid, **_k: _page(1, "a file", sid)
    rows = [{"raw_header": sid, "full_text": "page 1", "display": {"id": sid, "shelfmark": "C:/a/b/c.txt"}}
            for sid in (_SID, "990000000000002", _LOCAL)]
    dlg = cls(parent, rows, 0, meta, searcher)
    dlg.texts = texts
    _turns()
    yield dlg
    answers.leave = True                                         # closing asks about what was typed
    dlg.close()
    dlg.deleteLater()
    _turns()
    # The app's running loop deletes it now. ``processEvents`` leaves that undone, and Python then clears the window
    # away in the middle of making the next test's: a crash in about one run of ten.
    QCoreApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete)


def _edit_viewer(dlg, typed=_TYPED):
    dlg._rd_toggle_edit_mode()
    assert dlg._rd_edit_mode
    if typed:
        dlg.text_ms.setPlainText(typed)
    _turns()


def _sources(dlg, *sources):
    dlg._on_rd_pgp_loaded(dlg.current_sys_id, list(sources), None)
    _turns()


def _jump(dlg):
    dlg.spin_page.setValue(3)
    dlg._commit_spin_page_jump()


def _by_shelfmark(dlg):
    parent = dlg._app
    parent._shelf_to_sys = {normalize_shelfmark("T-S 2"): "990000000000002"}
    dlg.load_by_shelfmark("T-S 2")


_LEAVE_VIEWER = {
    "next_page": (lambda d: d.load_page(offset=1), "page 2"),
    "page_number": (_jump, "page 3"),
    "next_result": (lambda d: d.navigate_results(1), "page 1"),
    "next_manuscript": (lambda d: d.navigate_manuscript_results(1), "page 1"),
    "version": (lambda d: _choose(d.rd_version_combo, "pgp_edition"), "EDITION OF PAGE 1"),
    "shelfmark": (_by_shelfmark, "page 1"),
}


@pytest.mark.parametrize("way", _LEAVE_VIEWER)
def test_another_page_result_or_version_ends_the_viewers_edit_mode(viewer, answers, way):
    _sources(viewer, _edition(1))
    _choose(viewer.rd_version_combo, "original")
    go, text = _LEAVE_VIEWER[way]
    _edit_viewer(viewer)
    go(viewer)
    _turns()
    assert answers.times == 1
    assert not viewer._rd_edit_mode and viewer.text_ms.isReadOnly()
    shown = viewer.text_ms.toPlainText()
    assert text in shown and _TYPED not in shown


@pytest.mark.parametrize("way", _LEAVE_VIEWER)
def test_keep_editing_stays_on_the_viewers_page(viewer, answers, way):
    _sources(viewer, _edition(1))
    _choose(viewer.rd_version_combo, "original")
    answers.leave = False
    _edit_viewer(viewer)
    _LEAVE_VIEWER[way][0](viewer)
    _turns()
    assert answers.times == 1
    assert viewer._rd_edit_mode and viewer.text_ms.toPlainText() == _TYPED
    assert (viewer.current_sys_id, viewer.current_p_num, viewer.current_result_idx) == (_SID, 1, 0)
    assert viewer.spin_page.value() == 1
    assert viewer.rd_version_combo.currentData()["source"] == "original"


def test_the_viewers_exit_edit_on_a_page_with_no_text_empties_the_pane(viewer):
    viewer.texts[2] = ""
    viewer.load_page(offset=1)
    _edit_viewer(viewer)
    viewer._rd_toggle_edit_mode()
    assert viewer.text_ms.toPlainText() == "" and viewer.text_ms.isReadOnly()


def test_v08_of_a_page_with_no_text_empties_the_viewers_pane(viewer):
    viewer.texts[2] = ""
    viewer.load_page(offset=1)
    _sources(viewer, _edition(2))
    assert "EDITION OF PAGE 2" in viewer.text_ms.toPlainText()
    _choose(viewer.rd_version_combo, "original")
    assert viewer.text_ms.toPlainText() == ""


def test_the_viewers_exit_edit_after_save_gives_back_the_draft_and_names_it(viewer, answers):
    client = viewer._app.corrections_client
    draft = _correction(1, _TYPED)
    draft.id, draft.status, draft.author_id, draft.author_username = "d1", "draft", "me", "me"
    client.current_user = SimpleNamespace(id="me", username="me", full_name=None, role="user")
    client.is_server_available.return_value = True
    client.get_page_versions.return_value = {"all_versions": [], "current_default": None}
    client.get_corrections_for_document.return_value = [draft]
    client.create_correction.return_value = (draft, "")
    _edit_viewer(viewer)
    viewer._rd_save_correction(submit=False)
    assert viewer._rd_edit_mode
    viewer._rd_toggle_edit_mode()
    assert viewer.text_ms.toPlainText() == _TYPED and answers.times == 0
    assert viewer.rd_version_combo.currentData()["correction_id"] == "d1"


@pytest.mark.parametrize("source, make", [("pgp_edition", _edition), ("pgp_translation", _translation)])
def test_the_viewers_exit_edit_gives_back_the_version_as_it_was_drawn(viewer, source, make):
    """It was drawn as V0.8: an edition's own *note* lost its stars and turned red, an English
    translation was laid out right to left."""
    _sources(viewer, make(1))
    _choose(viewer.rd_version_combo, source)
    drawn, plain = viewer.text_ms.toHtml(), viewer.text_ms.toPlainText()
    _edit_viewer(viewer)
    viewer._rd_toggle_edit_mode()
    assert viewer.text_ms.toPlainText() == plain
    assert viewer.text_ms.toHtml() == drawn
    assert viewer.rd_version_combo.currentData()["source"] == source


def test_editions_arriving_while_editing_leave_the_viewers_edit_alone(viewer, answers):
    fill, told = viewer._app._populate_pgp_combo, []
    viewer._app._populate_pgp_combo = lambda *a, **k: (told.append(k["htr_text"]), fill(*a, **k))[1]
    _edit_viewer(viewer)
    _sources(viewer, _edition(1))
    assert told == ["page 1"]                                    # which editions cover the page: not
    assert viewer._rd_edit_mode and viewer.text_ms.toPlainText() == _TYPED      # what was typed
    assert viewer.rd_version_combo.currentData()["source"] == "original"
    assert "pgp_edition" in _versions(viewer.rd_version_combo)
    viewer._rd_toggle_edit_mode()
    assert viewer.text_ms.toPlainText() == "page 1"


def test_the_viewers_chooser_holds_the_shown_pages_versions(viewer):
    """With the corrections server silent, and no sources for the new page, the last page's edition
    stayed in the chooser, and Find Parallels sent it."""
    _sources(viewer, _edition(1))
    assert viewer.rd_version_combo.currentData()["source"] == "pgp_edition"
    viewer.load_page(offset=1)
    _sources(viewer)
    assert _versions(viewer.rd_version_combo) == ["original"]
    assert viewer._rd_text_for_parallels() == "page 2"


def test_a_my_library_file_after_a_manuscript_has_its_own_text_and_versions(viewer):
    _sources(viewer, _edition(1))
    viewer.current_result_idx = 2
    viewer.load_result_by_index(2)
    _turns()
    assert "a file" in viewer.text_ms.toPlainText()
    assert _versions(viewer.rd_version_combo) == ["original"]
    assert viewer._rd_text_for_parallels() == "a file"


def test_a_result_whose_page_is_not_found_has_no_versions_of_the_last(viewer):
    _sources(viewer, _edition(1))
    viewer.all_results[1]["full_text"] = "the second result"
    viewer.searcher.get_browse_page = lambda *a, **k: None
    viewer.navigate_results(1)
    assert _versions(viewer.rd_version_combo) == ["original"]
    assert viewer._rd_text_for_parallels() == "the second result"


# ── The question ─────────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("pressed, answer", [("Save", "save"), ("Exit without saving", "drop"),
                                             ("Keep editing", None), ("escape", None)])
def test_the_question_offers_to_save_and_keeps_the_edit_on_escape(monkeypatch, pressed, answer):
    from desktop import edit_mode
    tr = genizah_core.tr

    def exec_(box):
        buttons = {b.text(): b for b in box.buttons()}
        assert set(buttons) == {tr("Save"), tr("Exit without saving"), tr("Keep editing")}
        assert box.defaultButton() is buttons[tr("Save")]        # Enter never drops the text
        (box.escapeButton() if pressed == "escape" else buttons[tr(pressed)]).click()
    monkeypatch.setattr(QMessageBox, "exec", exec_)
    assert edit_mode.ask_to_leave(None) == answer


def test_text_with_marks_is_compared_as_it_is_read():
    """What Edit keeps is the draw on screen, known by its text: a page's own ``<...>`` marks and
    runs of spaces read the same from the draw as from the pane."""
    from PyQt6.QtWidgets import QTextBrowser
    from desktop import edit_mode
    from desktop.widgets.line_number_text_edit import apply_line_numbered_text
    pane = QTextBrowser()
    text = "one <\u05E8\u05D0>  two\nthree"
    apply_line_numbered_text(pane, f"<div dir='rtl'>{text_lines_to_html(text)}</div>", source_text=text)
    drawn = pane.toHtml()
    edit_mode.begin(pane, lambda: None)
    pane.setPlainText(_TYPED)
    assert edit_mode.give_back(pane) and pane.toHtml() == drawn
    pane.setText("a message")                                    # drawn over it: that is what is given back
    edit_mode.begin(pane, lambda: None)
    pane.setPlainText(_TYPED)
    assert edit_mode.give_back(pane) and pane.toPlainText() == "a message"


# ── Exit Edit asks, and can save ─────────────────────────────────────────────────────────────────

def _saves(client, others=()):
    """The corrections server takes a draft and a correction, and lists them from then on."""
    client.current_user = SimpleNamespace(id="me", username="me", full_name=None, role="user")
    client.is_server_available.return_value = True
    client.get_page_versions.return_value = {"all_versions": [], "current_default": None}

    def create(corrected_text, page_number, status, **_k):
        made = _correction(page_number, corrected_text)
        made.id, made.status, made.author_id, made.author_username = f"mine {status}", status, "me", "me"
        client.get_corrections_for_document.return_value = [*others, made]
        return made, ""
    client.create_correction.side_effect = create


@pytest.fixture(params=["browse", "viewer"])
def window(request, answers):
    """Either window, by the same names."""
    w = request.getfixturevalue(request.param)
    if request.param == "browse":
        client = w.corrections_client
        w._browse_on_pgp = lambda *s: w._on_browse_pgp_loaded(_SID, list(s), {"pgpid": 1})
        made = dict(pane=w.browse_text, combo=w.browse_version_combo, exit=w._browse_toggle_edit_mode,
                    sources=w._browse_on_pgp, save=w._browse_save_correction, type=lambda: _edit_browse(w),
                    editing=lambda: w.browse_edit_mode, next=lambda: w.browse_navigate(1))
    else:
        client = w._app.corrections_client
        made = dict(pane=w.text_ms, combo=w.rd_version_combo, exit=w._rd_toggle_edit_mode,
                    sources=lambda *s: _sources(w, *s), save=w._rd_save_correction,
                    type=lambda: _edit_viewer(w), editing=lambda: getattr(w, "_rd_edit_mode", False),
                    next=lambda: w.load_page(offset=1))
    client.get_corrections_for_document.return_value = []
    return SimpleNamespace(client=client, win=w, answers=answers, **made)


def test_exit_edit_asks_before_it_drops_what_was_typed(window):
    before = window.pane.toPlainText()
    window.answers.leave = False
    window.type()
    window.exit()
    assert window.answers.times == 1 and window.editing() and window.pane.toPlainText() == _TYPED
    window.answers.leave = True
    window.exit()
    assert window.answers.times == 2 and not window.editing() and window.pane.toPlainText() == before
    assert not window.client.create_correction.called


def test_exit_edit_saves_a_draft_when_asked_to(window):
    _saves(window.client)
    window.answers.leave = "save"
    window.type()
    window.exit()
    sent = window.client.create_correction.call_args.kwargs
    assert sent["save_as_draft"] and sent["corrected_text"] == _TYPED and sent["page_number"] == 1
    assert not window.editing() and window.pane.isReadOnly() and window.pane.toPlainText() == _TYPED
    assert window.combo.currentData()["correction_id"] == "mine draft"


def test_a_save_that_fails_keeps_the_edit(window, monkeypatch):
    warned = []
    monkeypatch.setattr(QMessageBox, "warning", lambda *a: warned.append(a[2]))
    window.client.create_correction.side_effect = None
    window.client.create_correction.return_value = (None, "no server")
    window.answers.leave = "save"
    window.type()
    for go in (window.exit, window.next):
        go()
        assert window.editing() and window.pane.toPlainText() == _TYPED
    assert len(warned) == 2 and "no server" in warned[0]


def test_moving_to_another_page_saves_the_draft_of_the_page_edited(window):
    _saves(window.client)
    window.answers.leave = "save"
    window.type()
    window.next()
    _turns()
    assert window.client.create_correction.call_args.kwargs["page_number"] == 1
    assert not window.editing() and "page 2" in window.pane.toPlainText()


def test_choosing_another_version_and_saving_shows_the_version_chosen(window):
    """Saving fills the chooser again and names the draft: the version the reader chose is named, and
    drawn, after it."""
    _saves(window.client)
    window.sources(_edition(1))
    _choose(window.combo, "original")
    window.answers.leave = "save"
    window.type()
    _choose(window.combo, "pgp_edition")
    assert not window.editing() and window.client.create_correction.called
    assert window.combo.currentData()["source"] == "pgp_edition"
    assert "EDITION OF PAGE 1" in window.pane.toPlainText()


@pytest.mark.parametrize("submit", [False, True])
def test_a_save_keeps_the_pages_editions_and_names_the_correction(window, monkeypatch, submit):
    """The chooser was filled again from the corrections server alone: the editions were gone until
    the page was changed, and Browse named V0.8 over the text sent."""
    monkeypatch.setattr(app.QInputDialog, "getMultiLineText", lambda *a, **k: ("", True))
    monkeypatch.setattr(QMessageBox, "information", lambda *a: None)
    _saves(window.client)
    window.sources(_edition(1), _translation(1))
    combo, tip = window.combo, Qt.ItemDataRole.ToolTipRole
    combo.setItemData(1, "the team's credit", tip)               # as a Genuzot transcription has
    before = [(combo.itemText(i), combo.itemData(i, tip), combo.model().item(i).isEnabled())
              for i in range(combo.findText("MiDRASH-v0.8") + 1)]
    window.type()
    window.save(submit=submit)
    assert _versions(combo) == ["pgp_edition", "pgp_translation", "original", "correction"]
    assert [(combo.itemText(i), combo.itemData(i, tip), combo.model().item(i).isEnabled())
            for i in range(len(before))] == before
    assert combo.isEnabled() and combo.currentData()["correction_id"] == f"mine {'pending' if submit else 'draft'}"
    assert window.pane.toPlainText() == _TYPED and window.editing() is not submit


@pytest.mark.parametrize("text", ["revised", "", None])
def test_draft_and_latest_text_go_together_only_on_the_authors_own_draft(text):
    from desktop.supabase_corrections_client import SupabaseCorrectionsClient
    client = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
    client.current_user = SimpleNamespace(_uuid="author")
    client._get_client = MagicMock()
    table = client._get_client.return_value.table.return_value
    query = table.update.return_value
    query.eq.return_value = query
    query.execute.return_value.data = [{"id": 17}]
    assert client.submit_correction(17, "notes", corrected_text=text)[0]
    expected = {"status": "pending", "notes": "notes"}
    if text is not None:
        expected["corrected_text"] = text
    table.update.assert_called_once_with(expected)
    assert dict(call.args for call in query.eq.call_args_list) == {"id": 17, "author_id": "author", "status": "draft"}
    query.execute.assert_called_once()
    query.execute.return_value.data = []
    assert not client.submit_correction(17, corrected_text=text)[0]


def test_submit_after_a_save_sends_the_text_now_in_the_editor(window, monkeypatch):
    monkeypatch.setattr(app.QInputDialog, "getMultiLineText", lambda *a, **k: ("my note", True))
    monkeypatch.setattr(QMessageBox, "information", lambda *a: None)
    monkeypatch.setattr(QMessageBox, "warning", lambda *a: None)
    _saves(window.client)
    window.client.submit_correction.return_value = (True, "")
    window.type()
    window.save(submit=False)
    window.pane.setPlainText("the revised text")
    window.save(submit=True)
    window.client.submit_correction.assert_called_once_with("mine draft", "my note", corrected_text="the revised text")
    assert not window.editing() and window.client.create_correction.call_count == 1


def test_a_server_that_only_submits_by_id_gets_the_later_edit_as_a_new_correction(window, monkeypatch):
    monkeypatch.setattr(app.QInputDialog, "getMultiLineText", lambda *a, **k: ("", True))
    monkeypatch.setattr(QMessageBox, "information", lambda *a: None)
    _saves(window.client)
    window.client.can_revise_draft = False
    window.type()
    window.save(submit=False)
    window.pane.setPlainText("a revision")
    window.save(submit=True)
    assert not window.client.submit_correction.called and not window.editing()
    assert window.client.create_correction.call_args.kwargs["corrected_text"] == "a revision"
    assert window.client.create_correction.call_args.kwargs["status"] == "pending"


def test_a_failed_submit_keeps_the_later_edit_and_does_not_submit_twice(window, monkeypatch):
    monkeypatch.setattr(app.QInputDialog, "getMultiLineText", lambda *a, **k: ("", True))
    monkeypatch.setattr(QMessageBox, "information", lambda *a: None)
    monkeypatch.setattr(QMessageBox, "warning", lambda *a: None)
    _saves(window.client)
    window.client.submit_correction.return_value = (False, "draft already approved")
    window.type()
    window.save(submit=False)
    window.pane.setPlainText("more")
    window.save(submit=True)
    assert window.editing() and window.pane.toPlainText() == "more"
    assert window.client.create_correction.call_count == 1


def test_browses_choice_survives_the_record_and_the_editions_arriving(browse, monkeypatch):
    from desktop import readings_view
    from shared.transcription_credits import PUBLISHED_SOURCE
    monkeypatch.setattr(readings_view, "published_text", lambda uid: "as published" if uid == _page(1)["uid"] else None)
    browse._browse_prefetcher = MagicMock()
    browse._browse_show_images = MagicMock()
    browse.browse_render_page(_page(1))
    browse._check_document_community_status()
    combo = browse.browse_version_combo
    _choose(combo, PUBLISHED_SOURCE)
    assert browse.browse_text.toPlainText() == "as published"
    browse.on_browse_enriched_loaded(_SID, {"title": "a title", "marc": {}})
    _turns()
    assert combo.currentData()["source"] == PUBLISHED_SOURCE
    assert browse.browse_text.toPlainText() == "as published"
    browse._on_browse_pgp_loaded(_SID, [_edition(1)], {})
    assert combo.currentData()["source"] == PUBLISHED_SOURCE
    assert browse.browse_text.toPlainText() == "as published"
    browse.browse_navigate(1)
    _turns()
    assert browse.browse_text.toPlainText() == "page 2"


@pytest.mark.parametrize("choose_again", [False, True])
def test_translation_survives_a_refresh_unless_the_reader_chooses_again(browse, choose_again):
    browse._browse_prefetcher = MagicMock()
    browse._browse_show_images = MagicMock()
    sources = [_edition(1), _translation(1)]
    browse._on_browse_pgp_loaded(_SID, sources, {})
    combo = browse.browse_version_combo
    _choose(combo, "pgp_translation")
    browse.on_browse_enriched_loaded(_SID, {"title": "a title"})
    _turns()
    if choose_again:
        _choose(combo, "correction")
    browse._on_browse_pgp_loaded(_SID, sources, {})
    assert combo.currentData()["source"] == ("correction" if choose_again else "pgp_translation")
    text = "CORRECTION OF PAGE 1" if choose_again else "TRANSLATION OF PAGE 1"
    assert text in browse.browse_text.toPlainText()


def test_a_correction_chosen_while_loading_is_kept_only_while_still_offered(browse):
    browse._browse_prefetcher = MagicMock()
    browse._browse_show_images = MagicMock()
    _choose(browse.browse_version_combo, "correction")
    browse.on_browse_enriched_loaded(_SID, {"title": "a title"})
    assert browse.browse_version_combo.currentData()["correction_id"] == "c1"
    assert browse.browse_text.toPlainText() == "CORRECTION OF PAGE 1"
    browse.corrections_client.get_corrections_for_document.return_value = []
    browse.on_browse_enriched_loaded(_SID, {"title": "a title"})
    assert browse.browse_version_combo.currentData()["source"] == "original"
    assert browse.browse_text.toPlainText() == "page 1"


def test_a_default_version_drawn_after_a_submit_is_the_one_named(browse, monkeypatch):
    """Where the page has a default version, the refresh draws it over the text sent."""
    monkeypatch.setattr(app.QInputDialog, "getMultiLineText", lambda *a, **k: ("", True))
    monkeypatch.setattr(QMessageBox, "information", lambda *a: None)
    client = browse.corrections_client
    _saves(client)
    version = {"id": "v1", "source": "user", "user_name": "a reader", "created_at": "2026-12-01"}
    client.get_page_versions.return_value = {"all_versions": [version], "current_default": version}
    client.get_version_content.return_value = {"content": "THE DEFAULT"}
    _edit_browse(browse)
    browse._browse_save_correction(submit=True)
    assert browse.browse_text.toPlainText() == "THE DEFAULT"
    assert browse.browse_version_combo.currentData()["version_id"] == "v1"


def test_browses_save_keeps_the_pages_princeton_record(browse):
    _saves(browse.corrections_client)
    shown = []
    browse._update_browse_pgp_button = shown.append
    browse._on_browse_pgp_loaded(_SID, [_edition(1)], {"pgpid": 7})
    _edit_browse(browse)
    browse._browse_save_correction(submit=False)
    assert browse._browse_pgp_doc == {"pgpid": 7} == shown[-1]
    assert len(browse._browse_pgp_sources) == 1


@pytest.mark.parametrize("close", ["close", "reject"])          # the X, Esc
def test_closing_the_viewer_asks_about_what_was_typed(viewer, answers, close):
    viewer.show()
    answers.leave = False
    _edit_viewer(viewer)
    getattr(viewer, close)()
    assert answers.times == 1 and viewer.isVisible() and viewer._rd_edit_mode
    assert not getattr(viewer, "_workers_torn_down", False)
    answers.leave = True
    getattr(viewer, close)()
    assert answers.times == 2 and not viewer.isVisible()


def test_another_result_does_not_replace_a_viewer_kept_editing(browse, viewer, answers, monkeypatch):
    opened = MagicMock()
    monkeypatch.setattr(app, "ResultDialog", opened)
    browse._result_dialog = viewer
    viewer.show()
    answers.leave = False
    _edit_viewer(viewer)
    browse._show_result_dialog([{}], 0)
    assert not opened.called and viewer.isVisible() and viewer.text_ms.toPlainText() == _TYPED
    answers.leave = True
    browse._show_result_dialog([{}], 0)
    assert opened.called and not viewer.isVisible()


@pytest.mark.parametrize("where", ["browse", "viewer"])
def test_quitting_asks_about_what_was_typed(browse, viewer, answers, where):
    browse._result_dialog, browse._puzzle_window = viewer, None
    (_edit_browse if where == "browse" else _edit_viewer)(browse if where == "browse" else viewer)
    event = MagicMock()
    answers.leave = False
    assert browse._defer_close_for_puzzle(event) and event.ignore.called
    assert browse.browse_edit_mode is (where == "browse") and getattr(viewer, "_rd_edit_mode", False) is (where == "viewer")
    event = MagicMock()
    answers.leave = True
    assert not browse._defer_close_for_puzzle(event) and not event.ignore.called
    assert not browse.browse_edit_mode and not getattr(viewer, "_rd_edit_mode", False) and answers.times == 2


# ── Browse's "Version" chooser is short ──────────────────────────────────────────────────────────

_REFERENCE = "Moshe Gil, In the Kingdom of Ishmael: Studies in Jewish History (in Hebrew) (Tel Aviv, 1997), vol. 2."


@pytest.mark.parametrize("points", [9, 16])
def test_a_long_reference_leaves_the_buttons_after_the_chooser_in_sight(browse, monkeypatch, points):
    """The chooser was as wide as its longest row: Edit and the buttons after it needed a scroll."""
    font = browse.font()
    font.setPointSize(points)
    browse.setFont(font)
    browse.show()
    browse._on_browse_pgp_loaded(_SID, [dict(_edition(1), source_scholar=_REFERENCE)], {})
    combo = browse.browse_version_combo
    letter = combo.fontMetrics().averageCharWidth()
    for width in (2400, 1000):                                   # no wider where there is room for it
        browse.resize(width, 700)
        _turns()
        assert combo.fontMetrics().horizontalAdvance(_REFERENCE) > combo.width()
        assert 18 * letter <= combo.width() <= 40 * letter
    if points == 9:
        assert not browse.btn_b_edit.visibleRegion().isEmpty()
        assert not browse.btn_b_comment.visibleRegion().isEmpty()
    assert combo.currentText().strip() == _REFERENCE and combo.toolTip().strip() == _REFERENCE
    assert combo.shown_text() != combo.currentText()             # shortened, whole in the tooltip
    assert _REFERENCE.startswith(combo.shown_text().strip(" \u2026")[:10])


def test_a_corrections_status_icon_does_not_cover_its_name(browse):
    """The name is shortened to the room its status's icon leaves."""
    from PyQt6.QtWidgets import QStyle
    from desktop.widgets import icons
    combo = browse.browse_version_combo
    browse.show()
    combo.addItem(icons.status_icon("approved", fallback=False), "Approved - " + "a long name " * 9, {"source": "correction"})
    combo.setCurrentIndex(combo.count() - 1)
    _turns()
    field = combo.style().subControlRect(QStyle.ComplexControl.CC_ComboBox, combo._option(),
                                         QStyle.SubControl.SC_ComboBoxEditField, combo)
    text = combo.fontMetrics().horizontalAdvance(combo.shown_text())
    assert not combo.itemIcon(combo.currentIndex()).isNull()
    assert 0.6 * field.width() < text <= field.width() - combo.iconSize().width() - 4


def test_the_chooser_shows_the_version_it_names(browse, answers):
    """It is filled, and put back when the reader keeps editing, with its signals off: the row is read
    when it is drawn."""
    combo = browse.browse_version_combo
    browse.show()
    browse._on_browse_pgp_loaded(_SID, [dict(_edition(1), source_scholar=_REFERENCE)], {})
    _turns()
    assert combo.shown_text().split()[0] == "Moshe" and combo.toolTip() == combo.currentText()
    _choose(combo, "original")
    assert combo.shown_text() == combo.currentText() == "MiDRASH-v0.8" and combo.toolTip() == ""
    answers.leave = False
    _edit_browse(browse)
    _choose(combo, "pgp_edition")
    assert combo.currentText() == combo.shown_text() == "MiDRASH-v0.8" and combo.toolTip() == ""
    answers.leave = True
    browse.browse_navigate(1)
    browse._on_browse_pgp_loaded(_SID, [], {})
    _turns()
    assert combo.shown_text() == combo.currentText() == "MiDRASH-v0.8"


def test_a_short_version_is_shown_whole(browse):
    combo = browse.browse_version_combo
    browse.show()
    _turns()
    assert combo.shown_text() == combo.currentText() == "MiDRASH-v0.8" and combo.toolTip() == ""


# ── Signed out: the message has a Login button ───────────────────────────────────────────────────

@pytest.fixture
def signed_out(monkeypatch):
    """The message over the window: which button is pressed, and what it said."""
    said = SimpleNamespace(press="Login", texts=[])

    def exec_(box):
        said.texts.append(box.text())
        login = next(b for b in box.buttons() if b.text() == genizah_core.tr("Login"))
        assert box.defaultButton() is login
        (login if said.press == "Login" else box.button(QMessageBox.StandardButton.Cancel)).click()
    monkeypatch.setattr(QMessageBox, "exec", exec_)
    return said


def test_edit_signed_out_offers_to_log_in_and_goes_on(window, signed_out):
    logged = window.client.is_logged_in
    logged.return_value = False
    main = window.win if hasattr(window.win, "browse_text") else window.win._app
    opened = main._show_login_dialog = MagicMock()
    signed_out.press = "Cancel"
    window.exit()                                                # Edit
    assert not opened.called and not window.editing()
    signed_out.press = "Login"
    window.exit()                                                # the login window, closed
    opened.assert_called_once_with(window.win)
    assert not window.editing()
    opened.side_effect = lambda _over: setattr(logged, "return_value", True)
    window.exit()                                                # signed in: Edit goes on
    assert window.editing() and len(signed_out.texts) == 3


def test_saving_after_a_sign_out_offers_to_log_in_and_saves(window, signed_out):
    _saves(window.client)
    window.type()
    window.client.is_logged_in.return_value = False
    main = window.win if hasattr(window.win, "browse_text") else window.win._app
    main._show_login_dialog = MagicMock(
        side_effect=lambda _over: setattr(window.client.is_logged_in, "return_value", True))
    window.save(submit=False)
    assert len(signed_out.texts) == 1 and window.client.create_correction.called


def test_a_window_with_no_program_behind_it_opens_the_login_window_itself(monkeypatch, signed_out):
    from PyQt6.QtWidgets import QWidget
    from desktop import corrections_ui
    login = MagicMock()
    monkeypatch.setattr(corrections_ui, "LoginDialog", login)
    over, client = QWidget(), MagicMock()
    client.is_logged_in.side_effect = [False, True]
    assert corrections_ui.signed_in(over, client, "why")
    login.assert_called_once_with(over, client)
    assert signed_out.texts == ["why"]


def test_every_message_that_asks_for_an_account_has_the_button():
    """``signed_in`` is the one place that says "Login Required", but for a puzzle window with no
    corrections client to log in to."""
    from pathlib import Path
    root = Path(app.__file__).parent
    said = [f"{path.name}:{line.strip()}" for path in [root / "genizah_app.py", *(root / "desktop").rglob("*.py")]
            for line in path.read_text(encoding="utf-8").splitlines() if 'tr("Login Required")' in line]
    assert len(said) == 2, said
    assert {row.split(":")[0] for row in said} == {"corrections_ui.py", "puzzle.py"}


# ── Logging out, and in again ────────────────────────────────────────────────────────────────────

_ME = SimpleNamespace(id="me", username="me", full_name=None, role="user", _uuid="me")


@pytest.fixture
def account(window, request, monkeypatch):
    """The account menu of the program over either window: the reader has a draft on page 1, which the
    corrections server lists for them alone, beside another reader's approved correction."""
    client, others, mine = window.client, [_correction(1, "AN APPROVED ONE")], _correction(1, "MY DRAFT")
    mine.id, mine.status, mine.author_id, mine.author_username = "d1", "draft", "me", "me"
    _saves(client, others)
    client.current_user = _ME
    client.get_corrections_for_document.return_value = [*others, mine]
    main = window.win if hasattr(window.win, "browse_text") else request.getfixturevalue("browse")
    main._result_dialog = None if main is window.win else window.win
    main.corrections_client = client
    main._logout_pending, main._logout_generation, main._logout_knew_unsent = False, 0, False
    main._logout_job = main._logout_timer = main._lists_sync = main.lists_mgr = main._join_workbench = None
    main._lists_changed_while_sync_off, main.corner_login_btn = False, MagicMock()
    for name in ("_drop_held_lists_dialog", "_stop_web_removal_offer", "_set_lists_sync_now_enabled",
                 "_update_corner_login_state", "_refresh_community_panels", "_enable_lists_cloud_sync",
                 "_sync_telemetry_identity"):
        monkeypatch.setattr(main, name, lambda *a, **k: None, raising=False)
    monkeypatch.setattr(app, "_show_ok_notice", lambda *a: None)
    monkeypatch.setattr("desktop.telemetry.reset_identity", lambda: None)
    monkeypatch.setattr(app, "LoginDialog", MagicMock())

    def logout(**_k):
        client.current_user = None
        listed = client.get_corrections_for_document.return_value
        client.get_corrections_for_document.return_value = [c for c in listed if c.status == "approved"]
        logout.listed = listed
    client.logout.side_effect = logout

    def log_in():
        client.current_user, client.get_corrections_for_document.return_value = _ME, logout.listed
        main._show_login_dialog()
        _turns()

    def log_out():
        main._do_logout()
        _turns()

    def read():
        """The page's corrections are fetched, and the draft is chosen."""
        if window.win is main:
            main._check_document_community_status()
        else:
            window.win._rd_refresh_versions()                    # which names it, and draws nothing
            _choose(window.combo, "original")
        choose("d1")

    def choose(correction_id):
        combo = window.combo
        combo.setCurrentIndex(next(i for i in range(combo.count())
                                   if (combo.itemData(i) or {}).get("correction_id") == correction_id))
        _turns()
    return SimpleNamespace(main=main, out=log_out, log_in=log_in, read=read, choose=choose)


def _corrections(combo):
    return [combo.itemData(i)["correction_id"] for i in range(combo.count())
            if (combo.itemData(i) or {}).get("source") == "correction"]


def test_logging_out_takes_a_draft_off_the_screen_and_logging_in_brings_it_back(window, account):
    account.read()
    assert window.pane.toPlainText() == "MY DRAFT" and _corrections(window.combo) == ["c1", "d1"]
    account.out()
    assert window.pane.toPlainText() == "page 1" and window.combo.currentData()["source"] == "original"
    assert _corrections(window.combo) == ["c1"]
    account.log_in()
    assert window.pane.toPlainText() == "MY DRAFT" and _corrections(window.combo) == ["c1", "d1"]
    assert window.combo.currentData()["correction_id"] == "d1"


def test_what_everyone_may_read_stays_on_screen_after_logging_out(window, account):
    account.read()
    account.choose("c1")
    for go in (account.out, account.log_in):
        go()
        assert window.pane.toPlainText() == "AN APPROVED ONE"
        assert window.combo.currentData()["correction_id"] == "c1"
    assert _corrections(window.combo) == ["c1", "d1"]


def test_after_logging_out_the_page_shows_the_edition_that_leads(window, account):
    window.client.get_corrections_for_document.return_value = window.client.get_corrections_for_document.return_value[1:]
    account.read()
    window.sources(_edition(1))
    rows = [window.combo.itemText(i) for i in range(window.combo.count())]
    account.choose("d1")
    account.out()
    assert "EDITION OF PAGE 1" in window.pane.toPlainText()
    assert window.combo.currentData()["source"] == "pgp_edition"
    assert [window.combo.itemText(i) for i in range(window.combo.count())] == rows[:-2]     # no rule under them


def test_logging_in_leaves_the_version_chosen_meanwhile(window, account):
    account.read()
    window.sources(_edition(1))
    account.choose("d1")
    account.out()
    _choose(window.combo, "original")
    account.log_in()
    assert window.pane.toPlainText() == "page 1" and window.combo.currentData()["source"] == "original"
    assert "d1" in _corrections(window.combo) and "pgp_edition" in _versions(window.combo)


@pytest.mark.parametrize("typing", [False, True])
def test_logging_in_does_not_draw_the_default_version_over_the_text(window, account, typing):
    """Where the page has a default version: what is on screen, or being typed, stays."""
    account.read()
    account.choose("c1")
    account.out()
    version = {"id": "v1", "source": "user", "user_name": "a reader", "created_at": "2026-12-01"}
    window.client.get_page_versions.return_value = {"all_versions": [version], "current_default": version}
    window.client.get_version_content.return_value = {"content": "THE DEFAULT"}
    if typing:
        window.type()
    account.log_in()
    assert window.pane.toPlainText() == (_TYPED if typing else "AN APPROVED ONE")
    assert window.editing() is typing
    assert window.combo.currentData()["correction_id"] == "c1" and "user" in _versions(window.combo)


@pytest.mark.parametrize("answer", ["save", True, False])
def test_logging_out_asks_about_what_was_typed(window, account, answer):
    window.answers.leave = answer
    window.type()
    account.out()
    assert window.answers.times == 1
    if answer is False:                                          # keep editing: still logged in
        assert window.editing() and window.pane.toPlainText() == _TYPED and not window.client.logout.called
        return
    assert window.client.logout.called and not window.editing() and window.pane.toPlainText() == "page 1"
    assert window.client.create_correction.called is (answer == "save")
    assert "mine draft" not in _corrections(window.combo)


def test_what_is_typed_while_logging_out_ends_stays_and_exit_edit_gives_no_draft_back(window, account):
    """The last list upload can take seconds, and Edit is there meanwhile."""
    account.read()
    account.main._logout_pending = True
    window.type()
    account.main._finish_logout()
    assert window.editing() and window.pane.toPlainText() == _TYPED and window.answers.times == 0
    window.exit()
    assert window.answers.times == 1 and not window.editing()
    assert window.pane.toPlainText() == "page 1" and window.combo.currentData()["source"] == "original"


@pytest.mark.parametrize("window", ["viewer"], indirect=True)
def test_a_draft_the_viewer_opened_on_is_not_taken_for_the_pages_own_text(window, account):
    """The page opens on the reader's last version, and its editions arrive over it."""
    window.win.load_page()
    assert window.pane.toPlainText() == "MY DRAFT"
    window.sources(_edition(1))
    account.choose("d1")
    window.type()
    account.main._logout_pending = True
    account.main._finish_logout()
    window.exit()
    assert window.pane.toPlainText() == "page 1"


@pytest.mark.parametrize("window", ["browse"], indirect=True)
def test_a_draft_kept_for_the_page_before_goes_too(window, account):
    account.read()
    window.next()
    account.out()
    window.win.browse_navigate(-1)
    assert _corrections(window.combo) == ["c1"]


@pytest.mark.parametrize("window", ["browse"], indirect=True)
def test_all_pages_open_stays_as_it_is(window, account):
    account.read()
    account.out()
    _view_all(window.win)
    _turns()
    text = window.pane.toPlainText()
    account.log_in()
    assert "page 2" in text and window.pane.toPlainText() == text


@pytest.mark.parametrize("window", ["browse"], indirect=True)
def test_the_reading_desk_keeps_its_text_and_its_chooser(window, account):
    account.read()
    window.win._browse_enter_reading_desk(
        [{"sys_id": "990000000000002", "shelfmark": "T-S 2", "sequence_order": 1}])
    _turns()
    window.combo.setEnabled(True)
    text, rows = window.pane.toPlainText(), _versions(window.combo)
    for go in (account.out, account.log_in):
        go()
        assert window.pane.toPlainText() == text and window.combo.isEnabled()
        assert _versions(window.combo) == rows


@pytest.mark.parametrize("window", ["browse"], indirect=True)
def test_logging_in_asks_the_server_nothing_of_a_my_library_file(window, account):
    window.win._open_local_browse(_LOCAL, {})
    account.out()
    window.client.get_corrections_for_document.reset_mock()
    account.log_in()
    assert not window.client.get_corrections_for_document.called and "a file" in window.pane.toPlainText()
