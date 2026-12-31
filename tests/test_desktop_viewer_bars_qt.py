# -*- coding: utf-8 -*-
"""The Manuscript Viewer's two bars and its three panes (``desktop/viewer_bars.py``).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402
from unittest.mock import MagicMock  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMenu  # noqa: E402

import desktop.result_dialog as rd  # noqa: E402
from desktop import viewer_bars  # noqa: E402
from desktop.info_pane import PANE_LETTERS  # noqa: E402
from desktop.widgets.list_switch import Switch  # noqa: E402
from genizah_core import tr  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID, LOCAL, SYNTHETIC = "990000412990205171", "970000000000000123", "990000412990000000"


def _settle():
    for _ in range(6):
        _APP.processEvents()


@pytest.fixture
def kept(monkeypatch):
    values: dict = {}
    monkeypatch.setattr(viewer_bars, "load_app_config", lambda: dict(values))
    monkeypatch.setattr(rd, "load_app_config", lambda: dict(values))
    monkeypatch.setattr(rd, "save_app_config", values.update)
    return values


@pytest.fixture
def make(kept, monkeypatch):
    monkeypatch.setattr(rd.ResultDialog, "load_result_by_index", lambda self, i: None)
    made: list = []

    def build(sid=SID):
        meta = MagicMock()
        meta.nli_cache = {}
        dlg = rd.ResultDialog(MagicMock(joins_mgr=None), [{}], 0, meta, MagicMock())
        dlg.info_pane._read = lambda sys_id, **known: viewer_bars_info(sys_id)
        dlg.current_sys_id = sid
        dlg.show()
        dlg.resize(5 * PANE_LETTERS * dlg.fontMetrics().averageCharWidth(), 700)
        dlg._another_manuscript()
        _settle()
        made.append(dlg)
        return dlg
    yield build
    for dlg in made:
        dlg.close()
        dlg.deleteLater()


def viewer_bars_info(sys_id):
    from shared.manuscript_info import Info
    return Info(sys_id)


def _with_image(dlg):
    dlg.btn_toggle_image.setVisible(True)
    dlg.btn_toggle_image.setChecked(True)
    dlg.external_pane.setVisible(True)
    _settle()


def _labels(menu):
    return [action.text() for action in menu.actions() if not action.isSeparator()]


# -- the menus --------------------------------------------------------------------------------------

def test_the_programs_own_website_is_first_among_the_websites(make):
    dlg = make()
    dlg.rd_library_links = SimpleNamespace(links=lambda: [("Cambridge", "https://cudl.lib.cam.ac.uk/x")], several=False, name="")
    dlg._rd_pgp_url = "https://geniza.princeton.edu/documents/1/"
    menu = QMenu()
    viewer_bars.fill_open_menu(dlg, menu)
    assert _labels(menu) == [tr("Dicta Genizah website"), tr("Ktiv: the manuscript"), tr("Ktiv: this image"),
                             tr("Library website: {name}").format(name="Cambridge"), tr("Princeton Geniza Project")]
    assert menu.actions()[1].isSeparator()


def test_a_record_that_ktiv_has_not_is_not_offered_there(make):
    dlg = make(SYNTHETIC)
    dlg.rd_library_links = SimpleNamespace(links=lambda: [], several=False, name="")
    assert [entry[0] for entry in viewer_bars.websites(dlg) if entry] == [tr("Dicta Genizah website")]


def test_copy_has_the_citation_the_address_and_the_numbers(make):
    dlg = make()
    dlg.current_fl_id = "12345"
    dlg.lbl_shelf.setText("Cambridge University Library | T-S 1.1")
    menu = QMenu()
    viewer_bars.fill_copy_menu(dlg, menu)
    said = _labels(menu)
    assert said[:2] == [tr("Cite this page"), tr("Link to this page")]
    assert ["T-S 1.1" in said[2], SID in said[3], "FL12345" in said[4]] == [True] * 3
    next(action for action in menu.actions() if SID in action.text()).trigger()
    assert QApplication.clipboard().text() == SID


def test_the_joins_menu_ends_with_the_ways_to_look_for_more(make, monkeypatch):
    monkeypatch.setattr(viewer_bars, "lookalike_count", lambda _sid: 3)
    dlg = make()
    viewer_bars.fill_joins_menu(dlg)
    assert _labels(dlg.rd_joins_menu)[-4:] == [f"{tr('Known joins')}\u2026", tr("Find joins"),
                                               viewer_bars.lookalikes_label(3), tr("Add to Puzzle")]


def test_joins_says_how_many_are_known(make):
    dlg = make()
    viewer_bars.show_known_joins(dlg, 4)
    assert dlg.btn_joins.text() == f"{tr('Joins')} (4)" + viewer_bars.OPENS
    viewer_bars.show_known_joins(dlg)
    assert dlg.btn_joins.text() == tr("Joins") + viewer_bars.OPENS


# -- which image Ktiv is asked for -------------------------------------------------------------------

def test_ktivs_page_of_the_image_goes_by_ktivs_own_number(make):
    dlg = make()
    dlg.current_fl_id = "999"                             # the text's number, which Ktiv no longer has
    dlg.current_p_num, dlg.current_total_pages = 2, 2
    dlg.meta_mgr.nli_cache = {SID: {"images_nli": [{"fl_id": "11"}, {"fl_id": "22"}]}}
    assert viewer_bars.ktiv_image(dlg) == "22"
    dlg.current_total_pages = 3                           # the two lists are not of the same pages
    assert viewer_bars.ktiv_image(dlg) == ""
    _with_image(dlg)                                      # Ktiv's image is on screen: that one
    dlg.ms_viewer._ktiv_sys_id, dlg.ms_viewer.current_source = SID, "nli"
    dlg.ms_viewer.active_list, dlg.ms_viewer.current_idx = [{"fl_id": "33"}], 0
    assert viewer_bars.ktiv_image(dlg) == "33"


# -- a Catalog search's result --------------------------------------------------------------------------

def test_a_catalog_result_opens_info_while_its_own_manuscript_is_shown(make, kept, monkeypatch):
    from collections import OrderedDict
    from PyQt6.QtTest import QTest
    from desktop import catalog_in_info, catalog_search
    from shared.catalog_text_service import CatalogMatch
    from shared.manuscript_info import Info, Record, Source, Text
    monkeypatch.setattr(catalog_in_info.startup_tips, "mark_used", lambda _name: None)
    monkeypatch.setattr(catalog_search, "_FOUND_CACHE", OrderedDict())
    row = {"display": {"id": SID, "title": ""}, "catalogue": {"searched": {"query": "letter"}}}
    match = CatalogMatch(record_id=1, source="fjms", field="RunningTitle", lang="en", automatic=False, text="A letter",
                         spans=((2, 8),), exact=True, near=False)
    catalog_search.keep_found(catalog_search.found_lookup(row), ([match], 1))
    dlg = make()
    dlg.info_pane._read = lambda sys_id, **known: Info(sys_id, sources=[Source("g", "Goitein", [Record(Text("A letter"))])])
    dlg.all_results, dlg._rd_result_sid = [row], SID

    def shown(sid):
        dlg.current_sys_id = sid
        dlg._another_manuscript()
        for _ in range(100):
            if dlg.info_pane.isHidden() != (sid == SID):
                break
            QTest.qWait(10)
        return not dlg.info_pane.isHidden() and dlg.btn_ext_info.isChecked()

    assert shown(SID) and dlg.info_pane.tab() == "catalogues" and kept == {}
    assert not shown("990000412980205171") and kept == {}      # paged on into the next manuscript
    assert shown(SID) and dlg._show_catalogue_found(row) is True
    dlg.btn_ext_info.click()
    assert kept == {viewer_bars.INFO_KEY: False} and dlg.info_pane.isHidden()


# -- a file of My Library -------------------------------------------------------------------------------

def test_a_file_of_my_library_has_none_of_what_only_a_manuscript_has(make, kept):
    kept[viewer_bars.INFO_KEY] = True
    dlg = make()
    assert not dlg.info_pane.isHidden()
    dlg.current_sys_id = LOCAL
    dlg._another_manuscript()
    for name in ("btn_rd_open_in", "btn_rd_copy", "btn_ext_info", "btn_joins", "lbl_info", "info_pane"):
        assert getattr(dlg, name).isHidden(), name
    dlg.current_sys_id = SID
    dlg._another_manuscript()
    for name in ("btn_rd_open_in", "btn_rd_copy", "btn_ext_info", "btn_joins", "info_pane"):
        assert not getattr(dlg, name).isHidden(), name


# -- one bar in place of two ------------------------------------------------------------------------------

def test_one_bar_in_place_of_two_keeps_every_tool_and_names_what_is_open(make):
    dlg = make()
    dlg.lbl_shelf.setText("Cambridge University Library | T-S 1.1")
    tools = (dlg.btn_view_transcription, dlg.btn_rd_open_in, dlg.btn_rd_copy, dlg.btn_add_to_list, dlg.btn_rd_translations)
    for small in (True, False, True):
        dlg._toggle_compact_mode(small)
        _settle()
        assert all(tool.isVisible() for tool in tools), small
        assert dlg.header_widget.isVisible() is (not small) and dlg.lbl_small_shelf.isVisible() is small
    assert "T-S 1.1" in dlg.lbl_small_shelf.full_text


# -- the panes ---------------------------------------------------------------------------------------------------

def test_the_one_bar_names_the_manuscript_on_screen_after_another_was(make):
    dlg = make()
    viewer_bars.make_small(dlg, True)
    for name in ("T-S 1.1", "T-S 2.2"):                 # the name comes after the bar was made small
        dlg.lbl_shelf.setText(f"Cambridge | {name}")
        assert name in dlg.lbl_small_shelf.full_text


def test_the_switch_and_the_parallels_are_where_browse_has_them(make):
    dlg = make()
    switch = dlg.btn_ext_info.parentWidget()
    assert isinstance(switch, Switch) and dlg.rd_page_line.isAncestorOf(switch)
    assert [switch.flow.itemAt(at).widget() for at in range(switch.flow.count())] == [
        dlg.btn_toggle_text, dlg.btn_ext_info, dlg.btn_toggle_image]
    tools = dlg.rd_card_tools.flow
    assert tools.indexOf(dlg.btn_search_parallels) == tools.indexOf(dlg.btn_rd_open_in) + 1


# -- the bar over the text -------------------------------------------------------------------------------

def _middles(dlg, *widgets):
    return [widget.mapTo(dlg, widget.rect().center()).y() for widget in widgets]


def test_the_bar_over_the_text_is_one_row_and_two_in_a_narrow_pane(make):
    """Browse's own (``browse_bars.TextHead``): it was three, over a text beside an image."""
    dlg = make()
    head, one = dlg.rd_text_head, dlg.btn_rd_line_numbers.sizeHint().height()
    row = (dlg.rd_version_combo, dlg.btn_rd_edit, dlg.btn_comment, dlg.btn_view_corrections, head.finder.button,
           dlg.btn_text_larger, dlg.btn_rd_line_numbers)
    assert head.height() < 2 * one and max(_middles(dlg, *row)) - min(_middles(dlg, *row)) <= 3
    assert [button.text() for button in row[1:4]] == ["", "", ""] and all(button.toolTip() or button.accessibleName()
                                                                         for button in row[1:4])
    assert not head._plan(330)[0] and head.heightForWidth(330) < 3 * one


def test_find_opens_from_its_icon_and_from_the_keyboard(make):
    dlg = make()
    assert dlg.find_ms_input.isHidden() and dlg.find_ms_nav.isHidden()
    dlg._focus_find()
    assert dlg.find_ms_input.isVisible() and dlg.rd_text_head.finder.button.isHidden()
    dlg.find_ms_input.setText("a")
    assert not dlg.find_ms_nav.isHidden()


def test_while_editing_the_way_out_and_what_saves_say_so_in_words(make):
    dlg = make()
    dlg._rd_edit_mode = True
    dlg.btn_rd_edit.setText(tr("Exit Edit"))
    for button in (dlg.btn_rd_save_draft, dlg.btn_rd_submit):
        button.setVisible(True)
    _settle()
    assert dlg.btn_rd_edit.text() == tr("Exit Edit")
    assert dlg.btn_rd_save_draft.text() and dlg.btn_rd_submit.text()
    dlg._rd_edit_mode = False                             # nothing to keep: it closes without asking


# -- back from Browse ---------------------------------------------------------------------------------------

def test_open_in_browse_leaves_the_way_back_before_the_viewer_closes(make):
    dlg = make()
    dlg.data, order = {}, []
    dlg._app.open_result_in_browse = lambda *a, **k: order.append("opened")
    dlg._app.browse_back.came_from = lambda dialog: order.append((dialog is dlg, dialog.isVisible()))
    dlg.open_full_transcription()
    assert order == ["opened", (True, True)] and not dlg.isVisible()


def test_the_info_starts_closed_and_stays_as_the_reader_left_it(make, kept):
    dlg = make()
    assert dlg.info_pane.isHidden() and not dlg.btn_ext_info.isChecked()
    dlg.btn_ext_info.click()
    assert not dlg.info_pane.isHidden() and kept == {viewer_bars.INFO_KEY: True}
    assert not make().info_pane.isHidden()                # the next viewer


def test_in_a_narrow_viewer_the_info_takes_the_images_place_until_it_is_closed(make):
    dlg = make()
    _with_image(dlg)
    wide, narrow = dlg.width(), 2 * PANE_LETTERS * dlg.fontMetrics().averageCharWidth()
    dlg.btn_ext_info.click()
    assert dlg.external_pane.isVisible() and dlg.info_pane.isVisible()
    dlg.resize(narrow, 700)
    _settle()
    assert dlg.external_pane.isHidden() and not dlg.btn_toggle_image.isChecked() and dlg.info_pane.isVisible()
    dlg.resize(wide, 700)
    _settle()
    assert dlg.external_pane.isVisible() and dlg.btn_toggle_image.isChecked()
    dlg.resize(narrow, 700)
    _settle()
    dlg.btn_toggle_image.click()                          # the image is asked for: the info gives way
    _settle()
    assert dlg.external_pane.isVisible() and dlg.info_pane.isHidden() and not dlg.btn_ext_info.isChecked()


def test_with_the_text_hidden_a_narrow_viewer_has_room_for_the_info_and_the_image(make):
    dlg = make()
    _with_image(dlg)
    dlg.resize(round(2.4 * PANE_LETTERS * dlg.fontMetrics().averageCharWidth()), 700)
    dlg.btn_ext_info.click()
    _settle()
    assert dlg.external_pane.isHidden() and dlg.info_pane.isVisible()
    dlg.btn_toggle_text.click()
    _settle()
    assert dlg.ms_widget.isHidden() and dlg.info_pane.isVisible() and dlg.external_pane.isVisible()
    dlg.btn_toggle_text.click()                           # the text again: the image gives way as before
    _settle()
    assert dlg.ms_widget.isVisible() and dlg.info_pane.isVisible() and dlg.external_pane.isHidden()


def test_nothing_of_the_text_is_past_the_edge_in_hebrew(make, monkeypatch):
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "he")
    dlg = make()
    dlg.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    _with_image(dlg)
    for width in (1301, 1200, 999):
        dlg.resize(width, 700)
        _settle()
        assert dlg.ms_widget.geometry().right() < dlg.main_splitter.width(), width


def test_the_last_pane_in_sight_cannot_be_hidden(make):
    dlg = make()
    dlg.btn_toggle_text.click()
    assert not dlg.ms_widget.isHidden() and dlg.btn_toggle_text.isChecked()
    dlg.btn_ext_info.click()
    dlg.btn_toggle_text.click()
    assert dlg.ms_widget.isHidden() and dlg.info_pane.isVisible()
    dlg.btn_ext_info.click()                              # the only one goes: the text is back
    _settle()
    assert not dlg.ms_widget.isHidden() and dlg.btn_toggle_text.isChecked()


def test_what_is_pressed_in_the_info_closes_the_viewer_and_leads_there(make):
    dlg = make()
    app = dlg._app
    dlg.close = lambda: False                             # an edit the reader stays with
    dlg.info_pane._follow("domain", "Tosefta")
    app._navigate_to_catalog_browse.assert_not_called()
    dlg.close = lambda: True
    dlg.info_pane._follow("domain", "Tosefta")
    app._navigate_to_catalog_browse.assert_called_once_with(domain="Tosefta")
    dlg.info_pane._follow("tag", "wine")
    app._search_by_pgp_tag.assert_called_once_with("wine")
    del dlg.close
