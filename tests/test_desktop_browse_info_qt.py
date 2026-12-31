# -*- coding: utf-8 -*-
"""What is known about the manuscript open in Browse: one pane beside its text (``desktop/browse_info.py``).

Built for real on a bare window (``create_browse_tab``), with the reading of the databases replaced.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtCore import QUrl  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMainWindow, QWidget  # noqa: E402

from desktop import browse_bars, browse_hit, browse_idle, browse_info, reading_desk_bar  # noqa: E402
from desktop.info_pane import PANE_LETTERS, InfoPane  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from shared.manuscript_info import Field, Info, Text  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID, OTHER, LOCAL = "990000412990205171", "990000412980205171", "970000000000000123"


@pytest.fixture
def kept(monkeypatch):
    """What the settings file holds."""
    values: dict = {}
    monkeypatch.setattr(browse_info, "load_app_config", lambda: dict(values))
    monkeypatch.setattr(browse_info, "save_app_config", values.update)
    return values


@pytest.fixture
def make(kept, monkeypatch):
    """A window with Browse, wide enough for three panes; what its pane reads is in ``asked``."""
    made: list = []

    def build(width=None):
        asked: list = []

        def read(sys_id, **known):
            asked.append((sys_id, known))
            facts = [Field("Domain", (Text("Tosefta", href="domain:Tosefta"),)), Field("Author", (Text("Saadya", href="author:Saadya"),))]
            return Info(sys_id, facts=facts, detail={"records": [{}, {}]})
        monkeypatch.setattr(browse_info, "InfoPane", lambda **kw: InfoPane(read=read, **kw))
        w = GenizahGUI.__new__(GenizahGUI)
        QMainWindow.__init__(w)
        w._local_filter_state_parallels = 'all'
        w.meta_mgr = w.lists_mgr = w.current_browse_volume_ie = None
        w.setCentralWidget(w.create_browse_tab())
        w.meta_mgr = SimpleNamespace(codico_mgr=SimpleNamespace(get_part_display_name=lambda part: f"part {part}"),
                                     get_meta_for_id=lambda _sid: ("T-S 1.1", ""))
        w.asked, w.narrow = asked, round(1.9 * PANE_LETTERS * w.fontMetrics().averageCharWidth())
        w.resize(width or 5 * PANE_LETTERS * w.fontMetrics().averageCharWidth(), 700)
        w.show()
        made.append(w)
        _settle()
        return w
    yield build
    for w in made:
        w.close()
        w.deleteLater()


def _settle():
    for _ in range(6):
        _APP.processEvents()


def _open(w, sid=SID, meta=None):
    """What a manuscript opened in Browse does to the pane."""
    w.current_browse_sid = sid
    w.browse_info.manuscript(sid)
    browse_idle.sync(w)
    w.btn_b_toggle_img.setEnabled(True)
    w.browse_info.record(sid, "a title", meta or {"marc": {}}, None, None)
    _settle()


def _until(true):
    for _ in range(500):
        if true():
            break
        QTest.qWait(10)
    assert true()
    _settle()


def _read(w):
    _until(lambda: w.browse_info.pane.info is not None)


def _shown(w):
    return not w.browse_info.pane.isHidden()


# -- open and closed --------------------------------------------------------------------------------

def test_the_pane_starts_closed_and_reads_nothing_until_it_is_opened(make):
    w = make()
    assert not _shown(w)
    _open(w)
    assert not _shown(w) and not w.btn_b_ext_info.isChecked()
    QTest.qWait(60)
    assert w.asked == []
    w.btn_b_ext_info.click()
    _read(w)
    assert _shown(w) and [sid for sid, _known in w.asked] == [SID]
    assert w.asked[0][1]["title"] == "a title" and w.browse_info.pane.info.sys_id == SID


def test_the_pane_stays_as_the_reader_left_it(make, kept):
    w = make()
    _open(w)
    w.btn_b_ext_info.click()
    assert kept == {browse_info.INFO_KEY: True}
    _open(w, OTHER)                                       # the next manuscript
    _read(w)
    assert _shown(w) and w.browse_info.pane.info.sys_id == OTHER
    again = make()                                        # the next time the program runs
    assert again.btn_b_ext_info.isChecked() and not _shown(again)      # nothing is open yet
    _open(again)
    assert _shown(again)
    again.btn_b_ext_info.click()
    assert kept == {browse_info.INFO_KEY: False} and not _shown(again)


def _found(sid=SID):
    """A row of a Catalog search, and the record it was found by, as they are kept."""
    from desktop import catalog_search
    from shared.catalog_text_service import CatalogMatch
    row = {"display": {"id": sid, "title": "a title"}, "catalogue": {"searched": {"query": "saadya"}}}
    match = CatalogMatch(record_id=1, source="fjms", field="AuthorText", lang="en", automatic=False, text="Saadya",
                         spans=((0, 6),), exact=True, near=False)
    catalog_search.keep_found(catalog_search.found_lookup(row), ([match], 1))
    return row


def test_a_catalog_searchs_result_opens_the_pane_and_the_readers_setting_stays(make, kept, monkeypatch):
    from desktop import catalog_in_info
    monkeypatch.setattr(catalog_in_info.startup_tips, "mark_used", lambda _name: None)
    w = make()
    w._browse_catalogue_row = _found()
    w._update_browse_found(SID)                           # as open_result_in_browse does, before the page is read
    _open(w)
    _until(lambda: _shown(w))
    assert w.btn_b_ext_info.isChecked() and kept == {} and w.browse_found_view.isHidden()
    w._update_browse_found(SID)                           # another page of it
    assert _shown(w) and w.browse_info.pane.found.marks
    _open(w, OTHER)
    w._update_browse_found(OTHER)                         # as browse_render_page does
    assert not _shown(w) and not w.btn_b_ext_info.isChecked() and kept == {}
    _open(w)                                              # back at the result
    w._update_browse_found(SID)
    _until(lambda: _shown(w))
    w.btn_b_ext_info.click()                              # closed by the reader: the box has it
    _until(lambda: not w.browse_found_view.isHidden())
    assert kept == {browse_info.INFO_KEY: False} and "Saadya" in w.browse_found_view.toPlainText()


def test_a_result_opened_in_a_narrow_window_gives_the_image_its_place_back(make, monkeypatch):
    from desktop import catalog_in_info
    monkeypatch.setattr(catalog_in_info.startup_tips, "mark_used", lambda _name: None)
    w = make()
    w.resize(w.narrow, 700)
    w._browse_catalogue_row = _found()
    w._update_browse_found(SID)
    _open(w)
    _until(lambda: _shown(w))
    assert not w.browse_viewer.isVisible()
    _open(w, OTHER)
    w._update_browse_found(OTHER)
    _settle()
    assert not _shown(w) and w.browse_viewer.isVisible()


def test_nothing_of_the_last_manuscript_stays_while_the_next_one_loads(make, kept):
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    _read(w)
    assert "Tosefta" in w.browse_info.pane.text.toPlainText()
    w.current_browse_sid = OTHER
    w.browse_info.manuscript(OTHER)
    assert "Tosefta" not in w.browse_info.pane.text.toPlainText()


def test_the_page_on_screen_is_known_before_the_manuscript_is(make, kept):
    """The arrows draw the next manuscript's page first, and only then is its record asked for."""
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    w.browse_info.page(SID, 2, 2)
    w.browse_info.page(OTHER, 1, 6)
    _open(w, OTHER)
    assert w.browse_info.pane._page == (1, 6)


def test_the_oxford_part_goes_with_the_record(make, kept):
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    w.browse_info.record(SID, "a title", {"marc": {}}, "MS. Heb. b. 10/43", {"title": "Letters"})
    _until(lambda: any(known.get("part_name") for _sid, known in w.asked))
    assert w.asked[-1][1]["part"] == {"title": "Letters"} and w.asked[-1][1]["part_name"] == "part MS. Heb. b. 10/43"


# -- where there is no one manuscript to speak of ---------------------------------------------------

def test_a_file_of_my_library_has_no_info_and_the_next_manuscript_has(make, kept):
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    assert _shown(w)
    w._show_local_browse_controls(True)
    assert not _shown(w) and w.btn_b_ext_info.isHidden()
    w._show_local_browse_controls(False)
    _open(w, OTHER)
    assert _shown(w) and not w.btn_b_ext_info.isHidden() and kept[browse_info.INFO_KEY]


def test_the_info_is_away_on_the_reading_desk_and_comes_back(make, kept):
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    w.browse_reading_desk_active = True
    reading_desk_bar.show_desk(w, True)
    assert not _shown(w)
    w.browse_info.manuscript(OTHER)                       # opened with the desk in front
    assert not _shown(w)
    w.browse_reading_desk_active = False
    reading_desk_bar.show_desk(w, False)
    assert _shown(w)


def test_the_info_is_away_while_nothing_is_open(make, kept):
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    sizes = w.browse_splitter.sizes()
    w.current_browse_sid = None
    browse_idle.sync(w)
    assert not _shown(w)
    _open(w)
    assert _shown(w)
    assert all(abs(a - b) <= 30 for a, b in zip(w.browse_splitter.sizes(), sizes)), (w.browse_splitter.sizes(), sizes)


# -- room ----------------------------------------------------------------------------------------------

def _widths(w):
    text, info = w.browse_info.side.sizes()
    return text, info, w.browse_splitter.sizes()[2]


def test_the_pane_takes_its_room_from_the_text_and_the_image_and_gives_it_back(make):
    w = make()
    _open(w)
    text, info, image = _widths(w)
    assert info == 0 and text and image
    for _ in range(3):                                    # nothing creeps
        w.btn_b_ext_info.click()
        _settle()
        with_text, with_info, with_image = _widths(w)
        assert with_info > 0.2 * (text + image) and with_text < text and with_image < image
        assert abs(with_text / with_image - text / image) < 0.1
        w.btn_b_ext_info.click()
        _settle()
        assert abs(_widths(w)[0] - text) <= 12 and abs(_widths(w)[2] - image) <= 12, (_widths(w), text, image)


def test_in_a_narrow_window_the_info_takes_the_images_place_until_it_is_closed(make):
    w = make()
    _open(w)
    w.resize(w.narrow, 700)
    _settle()
    assert w.browse_viewer.isVisible()
    width = w.width()                                     # with some systems' letters the bars need more than that
    w.btn_b_ext_info.click()
    _settle()
    assert _shown(w) and w.browse_viewer.isHidden() and not w.btn_b_toggle_img.isChecked()
    assert w.width() == width, "the panes widened the window"
    w.btn_b_ext_info.click()
    _settle()
    assert not _shown(w) and w.browse_viewer.isVisible() and w.btn_b_toggle_img.isChecked() and _widths(w)[2] > 100


def test_the_image_asked_for_in_a_narrow_window_takes_its_place_back(make, kept):
    w = make()
    _open(w)
    w.resize(w.narrow, 700)
    _settle()
    w.btn_b_ext_info.click()
    w.btn_b_toggle_img.click()
    _settle()
    assert w.browse_viewer.isVisible() and not _shown(w) and kept == {browse_info.INFO_KEY: False}
    assert _widths(w)[2] > 100, "the image is back with no room"


def test_a_window_made_wider_has_the_image_back_beside_the_info(make):
    w = make()
    wide = w.width()
    _open(w)
    w.btn_b_ext_info.click()
    w.resize(w.narrow, 700)
    _settle()
    assert _shown(w) and w.browse_viewer.isHidden()
    w.resize(wide, 700)
    _settle()
    assert _shown(w) and w.browse_viewer.isVisible() and w.btn_b_toggle_img.isChecked() and _widths(w)[2] > 200
    w.btn_b_toggle_img.click()                            # hidden by the reader: it stays hidden
    w.resize(w.narrow, 700)
    w.resize(wide, 700)
    _settle()
    assert w.browse_viewer.isHidden() and _shown(w)


def test_an_image_out_of_sight_comes_back_with_its_room(make):
    w = make()
    _open(w)
    image = _widths(w)[2]
    w.btn_b_toggle_img.click()                            # hidden, then the info opened and closed
    w.btn_b_ext_info.click()
    _settle()
    assert _shown(w) and _widths(w)[2] == 0
    w.btn_b_toggle_img.click()
    _settle()
    text, info, with_image = _widths(w)
    assert min(text, info, with_image) > 200, _widths(w)
    w.btn_b_toggle_img.click()
    w.btn_b_ext_info.click()
    w.btn_b_toggle_img.click()
    _settle()
    assert abs(_widths(w)[2] - image) <= 12


def _text_shown(w):
    shown = w.browse_text.isVisible()
    assert shown == (w.btn_b_toggle_text.isChecked() or w.browse_reading_desk_active or w.current_browse_sid is None)
    return shown


def test_the_text_can_be_hidden_and_comes_back_with_its_room(make):
    w = make()
    _open(w)
    w.btn_b_ext_info.click()
    _settle()
    before = _widths(w)
    w.btn_b_toggle_text.click()
    _settle()
    assert not _text_shown(w) and _shown(w) and w.browse_viewer.isVisible()
    _text, info, image = _widths(w)
    assert info > 200 and image >= before[0] + before[2] - 12, (before, _widths(w))
    w.btn_b_ext_info.click()                              # the image alone has all the room
    _settle()
    assert w.browse_info.side.isHidden() and _widths(w)[2] >= w.browse_splitter.width() - 12
    w.btn_b_ext_info.click()
    w.btn_b_toggle_text.click()
    _settle()
    assert _text_shown(w) and all(abs(a - b) <= 12 for a, b in zip(_widths(w), before)), (_widths(w), before)


def test_the_last_part_in_sight_cannot_be_hidden(make):
    w = make()
    _open(w)
    w.btn_b_toggle_text.click()
    w.btn_b_toggle_img.click()                            # the image goes: the text is back
    _settle()
    assert _text_shown(w) and w.browse_viewer.isHidden()
    w.btn_b_toggle_text.click()                           # it is the only one
    _settle()
    assert _text_shown(w) and w.btn_b_toggle_text.isChecked()
    w.btn_b_ext_info.click()
    w.btn_b_toggle_text.click()
    _settle()
    assert not _text_shown(w) and _shown(w)
    w.btn_b_ext_info.click()
    _settle()
    assert _text_shown(w) and not _shown(w)


def test_with_the_text_hidden_a_narrow_window_has_room_for_the_info_and_the_image(make):
    w = make()
    _open(w)
    w.resize(round(2.4 * PANE_LETTERS * w.fontMetrics().averageCharWidth()), 700)
    w.btn_b_ext_info.click()
    _settle()
    width = w.width()
    assert _shown(w) and w.browse_viewer.isHidden()
    w.btn_b_toggle_text.click()
    _settle()
    assert not _text_shown(w) and _shown(w) and w.browse_viewer.isVisible() and _widths(w)[2] > 100
    w.btn_b_toggle_text.click()
    _settle()
    assert _text_shown(w) and _shown(w) and w.browse_viewer.isHidden() and w.width() == width


@pytest.mark.parametrize("with_info", [True, False])
def test_a_file_with_no_image_and_the_desk_have_their_text_whatever_was_hidden(make, with_info):
    w = make()
    _open(w)
    if with_info:
        w.btn_b_ext_info.click()
    w.btn_b_toggle_text.click()
    _settle()
    reading_desk_bar.show_desk(w, True)
    w.browse_reading_desk_active = True
    _settle()
    assert _text_shown(w)
    w.browse_reading_desk_active = False
    reading_desk_bar.show_desk(w, False)
    _settle()
    assert not _text_shown(w)
    w.current_browse_sid = LOCAL
    browse_bars.show_local_file(w, True)                  # an image of it is still in sight
    _settle()
    assert not _text_shown(w) and w.browse_info.side.isHidden() and w.browse_viewer.isVisible()
    w._set_browse_image_pane_visible(False)               # a text file: nothing else is in sight
    _settle()
    assert _text_shown(w) and w.browse_viewer.isHidden()


def test_a_hit_and_find_bring_the_text_back(make):
    w = make()
    _open(w)
    browse_hit.init_state(w)
    w.btn_b_toggle_text.click()
    w.browse_highlight_pattern = w._browse_edition_target = None
    browse_hit.arm(w)
    assert not w.btn_b_toggle_text.isChecked()            # no search: nothing to show in the text
    w.browse_highlight_pattern = "x"
    browse_hit.arm(w)
    _settle()
    assert _text_shown(w)
    w.btn_b_toggle_text.click()
    w.browse_tab, w.tabs = object(), None
    w.tabs = SimpleNamespace(currentWidget=lambda: w.browse_tab)
    assert w._focus_section_field() is w.browse_find_input
    _settle()
    assert _text_shown(w)


def test_the_room_is_as_the_reader_divided_it(make):
    w = make()
    _open(w)
    w.btn_b_ext_info.click()
    _settle()
    side = w.browse_info.side
    side.moveSplitter(side.handle(1).pos().x() + 60, 1)   # a drag of the edge between the text and the info
    _settle()
    before = _widths(w)
    w.btn_b_ext_info.click()
    w.btn_b_ext_info.click()
    _settle()
    assert all(abs(a - b) <= 12 for a, b in zip(_widths(w), before)), (_widths(w), before)


def test_the_lists_and_all_pages_keep_their_places_beside_the_info(make, kept):
    """The text and the info are one part of the panes: what counts on the image's place is right with both."""
    kept[browse_info.INFO_KEY] = True
    w = make()
    _open(w)
    assert w.browse_splitter.count() == 3 and w.browse_splitter.indexOf(w.browse_viewer) == 2
    assert w.browse_text.parentWidget().parentWidget() is w.browse_info.side
    images = QWidget()
    w._browse_rd_place_image_pane(images)                 # the desk's images: half of the room
    assert w.browse_splitter.indexOf(images) == 3
    _settle()
    sizes = w.browse_splitter.sizes()
    assert sizes[2] == 0 and abs(sizes[1] - sizes[3]) <= 8, sizes


# -- what is pressed in it -----------------------------------------------------------------------------

def test_what_is_pressed_leads_where_it_says(make, kept, monkeypatch):
    kept[browse_info.INFO_KEY] = True
    w = make()
    went: list = []
    w._navigate_to_catalog_browse = lambda **kw: went.append(kw)
    w._search_by_pgp_tag = lambda tag: went.append(tag)
    w._emit_feature_opened = lambda **kw: went.append(kw)
    from desktop import dialogs_scholarly
    monkeypatch.setattr(dialogs_scholarly, "FjmsCatalogDialog", lambda detail, **kw: SimpleNamespace(
        exec=lambda: went.append((detail, kw["sys_id"], kw["shelfmark"]))))
    _open(w)
    _read(w)
    pane = w.browse_info.pane
    for at, link in enumerate(list(pane._links)):
        if link[0] in ("domain", "author"):
            pane._pressed(QUrl(f"l:{at}"))
    pane._follow("tag", "wine")
    pane._compare(pane.info.detail)
    assert went == [{"domain": "Tosefta"}, {"author": "Saadya"}, "wine",
                    {"dialog_name": "fjms_catalog"}, ({"records": [{}, {}]}, SID, "T-S 1.1")]


def test_the_globe_turns_the_panes_translations_on(make, monkeypatch):
    w = make()
    monkeypatch.setattr("genizah_app.save_app_config", lambda _values: None)
    w._refresh_browse_title = w._refresh_search_titles = lambda: None
    was = w.browse_info.pane.state.translate
    w._browse_toggle_translations(not was)
    assert w.browse_info.pane.state.translate is (not was)
