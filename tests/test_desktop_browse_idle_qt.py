# -*- coding: utf-8 -*-
"""Browse by Shelfmark with nothing open (``desktop/browse_idle.py``): a page that says how to start, in
the place of the greyed controls and the two empty panes; and Go to in the first seconds, while the
catalogue is being read.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QAbstractButton, QApplication, QLabel, QMainWindow, QTabWidget, QWidget  # noqa: E402

from desktop import all_pages, browse_bars, browse_idle, reading_desk_bar, start_page  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from genizah_core import load_app_config, save_app_config, tr  # noqa: E402
from shared.search_mode_examples import SHELFMARK_EXAMPLES  # noqa: E402
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: E402,F401  (fixture)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID = "990000412990205171"


def _settle(ms=0):
    if ms:
        QTest.qWait(ms)
    for _ in range(5):
        QApplication.processEvents()


class _Catalogue:
    """The metadata manager while libraries.csv is being read, and after."""
    read = True
    csv_bank = {SID: {}}
    nli_cache = {}

    def catalogue_loaded(self):
        return self.read

    def catalogue_pending(self):
        return not self.read


@pytest.fixture
def window(monkeypatch):
    """The window as it opens, Browse in front; ``opened`` is what was asked for."""
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = 'all'
    w.lists_mgr = SimpleNamespace(get_item=lambda i: {"sys_id": f"sid{i}"})
    w.meta_mgr, w.searcher, w.current_browse_sid, w.opened, w.recent = _Catalogue(), object(), None, [], []
    w._go_to_recent_items = lambda limit: w.recent[:limit]
    w._open_recent_item = lambda item: w.opened.append(("recent", item))
    w._catalogue_has_shelfmark = lambda _t: False

    @browse_idle.follows
    def load(win, kind, value):
        win.opened.append((kind, value))
        win.current_browse_sid = SID if value != "T-S 99.9999" else None
        if win.current_browse_sid:
            browse_bars.show_record(win, f"Cambridge University Library | {value}", "")
    w._browse_open_field = lambda kind, value: load(w, kind, value)
    w.tabs = QTabWidget()
    w.browse_tab, w.catalog_browse_tab = w.create_browse_tab(), QWidget()
    w.tabs.addTab(w.browse_tab, "browse")
    w.tabs.addTab(w.catalog_browse_tab, "catalog")
    w._set_active_tab = w.tabs.setCurrentWidget
    w.setCentralWidget(w.tabs)
    w.resize(1200, 700)
    w.show()
    _settle()
    yield w
    w.close()
    w.deleteLater()


def _buttons(w):
    return {b.text().replace('&&', '&'): b for b in w.browse_empty.widget().findChildren(QAbstractButton)
            if b.text() and not b.isHidden() and not b.parentWidget().isHidden()}


def _said(w):
    return ' '.join(x.text() for x in w.browse_empty.widget().findChildren(QLabel)
                    if not x.isHidden() and not x.parentWidget().isHidden())


def _of_a_manuscript(w):
    """One control of each bar and pane that acts on a manuscript."""
    return (w.btn_browse_add_to_list, w.btn_b_save, w.combo_browse_page, w.browse_finder, w.browse_text, w.browse_viewer)


# -- the page ---------------------------------------------------------------------------------------

def test_with_nothing_open_only_ways_to_start_are_shown(window):
    w = window
    assert browse_idle.shown(w) and not any(x.isVisible() for x in _of_a_manuscript(w))
    assert w.browse_go_box.isVisible() and w.btn_browse_go.isVisible() and w.browse_help_btn.isVisible()
    assert tr("Enter a shelfmark to browse the manuscript") in _said(w)
    assert set(_buttons(w)) == {*SHELFMARK_EXAMPLES[:3], tr("Browse by List"), tr("Browse by Identification"),
                                tr("Open a random fragment")}


def test_the_die_opens_a_catalogue_manuscript_from_the_start_page(window):
    w = window
    button = _buttons(w)[tr("Open a random fragment")]
    assert button.icon().name() == w.btn_browse_random.icon().name() == "casino"
    button.click()
    _settle()
    assert w.opened == [("sys_id", SID)]
    assert not browse_idle.shown(w) and w.browse_text.isVisible()


def test_an_example_opens_and_the_bars_and_panes_come_with_it(window):
    w = window
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    _settle()
    assert w.opened == [("shelfmark", SHELFMARK_EXAMPLES[0])] and w.browse_go_box.text() == ""
    assert not browse_idle.shown(w) and all(x.isVisible() for x in _of_a_manuscript(w))
    lists, text, image = w.browse_splitter.sizes()
    assert lists == 0 and text > image > 200


def test_the_divider_stays_where_the_reader_put_it(window):
    w = window
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    _settle()
    w.browse_splitter.setSizes([0, 400, 780])
    _settle()
    before = w.browse_splitter.sizes()
    w.browse_go_box.setText("T-S 99.9999")
    browse_bars.go(w)                                       # not found: nothing is open
    _settle()
    w.browse_go_box.setText("T-S 12.123")
    browse_bars.go(w)
    _settle()
    assert all(abs(a - b) <= 2 for a, b in zip(before, w.browse_splitter.sizes(), strict=True))


def test_what_was_not_found_leaves_the_page_with_the_text_to_mend(window):
    w = window
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    w.browse_go_box.setText("T-S 99.9999")
    browse_bars.go(w)
    _settle()
    assert browse_idle.shown(w) and not any(x.isVisible() for x in _of_a_manuscript(w))
    assert w.browse_name_lbl.isVisible() is False, "the manuscript that was open is not"
    assert w.browse_go_box.text() == w.browse_go_box.selectedText() == "T-S 99.9999"
    assert w.focusWidget() is w.browse_go_box


def test_what_was_not_found_from_all_pages_leaves_no_images_beside_the_page(window, monkeypatch):
    w = window
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    _settle()
    monkeypatch.setattr(all_pages, "page_image", lambda _win, _page: ("", ""))    # nothing is fetched
    w.btn_b_all.setChecked(True)
    all_pages.view(w).open([{"sid": SID, "p_num": n, "text": "a", "fl_id": "", "ie": "", "shelf": "a", "image": None,
                              "label": ""} for n in (1, 2)])
    _settle()
    pane = all_pages.view(w).pane
    assert pane.isVisible() and w.browse_splitter.count() == 4
    w.browse_go_box.setText("T-S 99.9999")
    browse_bars.go(w)
    _settle()
    assert browse_idle.shown(w) and not all_pages.is_open(w) and not w.btn_b_all.isChecked()
    assert w.browse_splitter.count() == 3 and not any(x.isVisible() for x in _of_a_manuscript(w))
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    _settle()
    assert w.browse_viewer.isVisible() and w.browse_text.isVisible()


def test_a_load_that_fails_leaves_the_page_and_its_error(window):
    w = window
    browse_bars.show_record(w, "Cambridge University Library | T-S 1", "")

    @browse_idle.follows
    def load(_win):
        raise ValueError("no")
    with pytest.raises(ValueError):
        load(w)
    assert browse_idle.shown(w)


def test_browse_load_is_followed_by_the_page():
    assert GenizahGUI.browse_load.__wrapped__.__name__ == 'browse_load'


def test_the_other_ways_to_start_go_there(window):
    w, asked = window, []
    assert tr("Pick from the shelf") not in _buttons(w)     # it opens in the background, a moment after start
    w.btn_browse_shelf.clicked.disconnect()
    w.btn_browse_by_list.clicked.disconnect()
    w.btn_browse_shelf.clicked.connect(lambda: asked.append("shelf"))
    w.btn_browse_by_list.clicked.connect(lambda: asked.append("list"))
    w.btn_browse_shelf.setVisible(True)
    browse_idle.redraw(w)
    _settle()
    _buttons(w)[tr("Pick from the shelf")].click()
    _buttons(w)[tr("Browse by List")].click()
    assert asked == ["shelf", "list"]
    _buttons(w)[tr("Browse by Identification")].click()
    assert w.tabs.currentWidget() is w.catalog_browse_tab


def test_a_click_on_the_tab_puts_the_cursor_in_go_to_only_with_nothing_open(window):
    w = window
    w.browse_help_btn.setFocus()
    w._land_after_click()
    assert w.focusWidget() is w.browse_go_box
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    w.browse_text.setFocus()
    w._land_after_click()
    assert w.focusWidget() is w.browse_text


def test_the_reading_desk_takes_the_pages_place_and_gives_it_back(window):
    w = window
    w.browse_reading_desk_active = True
    reading_desk_bar.show_desk(w, True)
    _settle()
    assert not browse_idle.shown(w) and w.browse_text.isVisible()
    w.browse_reading_desk_active = False
    reading_desk_bar.show_desk(w, False)
    _settle()
    assert browse_idle.shown(w) and not any(x.isVisible() for x in _of_a_manuscript(w))


def test_the_lists_panel_opens_beside_the_page_and_stays(window):
    w = window
    w._browse_populate_lists_tree = w._browse_populate_list_items = lambda *a, **k: None
    w.browse_lists_panel.setVisible(True)
    w.browse_splitter.setSizes([300, 900, 0])
    _settle()
    assert browse_idle.shown(w) and w.browse_splitter.sizes()[0] >= 200
    lists = w.browse_splitter.sizes()[0]
    _buttons(w)[SHELFMARK_EXAMPLES[0]].click()
    _settle()
    kept, text, image = w.browse_splitter.sizes()
    assert abs(kept - lists) <= 2 and min(text, image) > 150


# -- what was viewed lately ---------------------------------------------------------------------------

def _viewed(w, *names):
    w.recent = [(name, i) for i, name in enumerate(names, 1)]
    w.browse_empty.refresh()
    _settle()


def test_the_last_manuscripts_by_their_shelfmarks(window):
    w = window
    _viewed(w, *(f"T-S {i} \u2014 Letters" for i in range(1, 12)))
    assert tr("Recently Viewed") in _said(w)
    shown = [text for text in _buttons(w) if text not in SHELFMARK_EXAMPLES and text.startswith("T-S")]
    assert shown == [f"T-S {i}" for i in range(1, browse_idle.RECENT_SHOWN + 1)]
    assert _buttons(w)["T-S 2"].toolTip() == "T-S 2 \u2014 Letters"
    _buttons(w)["T-S 2"].click()
    assert w.opened == [("recent", 2)]


def test_they_are_read_again_when_the_tab_is_opened(window):
    w = window
    w.tabs.setCurrentWidget(w.catalog_browse_tab)
    w.recent = [("ENA 1", 1)]
    w.tabs.setCurrentWidget(w.browse_tab)
    _settle()
    assert "ENA 1" in _buttons(w)


def test_hiding_them_is_one_choice_with_the_recent_searches(window):
    w, drawn = window, []
    w.search_empty = SimpleNamespace(refresh=lambda again=False: drawn.append(again))
    _viewed(w, "ENA 1")
    w.browse_empty.hide_menu().actions()[0].trigger()
    _settle()
    assert "ENA 1" not in _buttons(w) and drawn == [True] and load_app_config().get(start_page.SHOW_RECENT, True)
    w._recent_hidden_now = False
    w.browse_empty.refresh(again=True)
    w.browse_empty.hide_menu().actions()[1].trigger()
    _settle()
    assert load_app_config().get(start_page.SHOW_RECENT) is False and drawn == [True, True]
    assert w.focusWidget() is w.browse_go_box
    _buttons(w)[tr("Undo")].click()
    _settle()
    assert load_app_config().get(start_page.SHOW_RECENT) is True and "ENA 1" in _buttons(w)


def test_turned_off_in_the_settings_they_do_not_show(window):
    save_app_config({start_page.SHOW_RECENT: False})
    _viewed(window, "ENA 1")
    window.browse_empty.refresh(again=True)
    _settle()
    assert "ENA 1" not in _buttons(window) and tr("Undo") not in _buttons(window)


# -- while the catalogue is being read ------------------------------------------------------------------

@pytest.fixture
def reading(window, monkeypatch):
    monkeypatch.setattr(browse_bars, 'CATALOGUE_LOOK_MS', 5)
    window.meta_mgr.read = False
    return window


def test_the_die_waits_for_the_whole_catalogue_even_with_no_recent_items(reading):
    w = reading
    browse_idle.redraw(w)
    _settle()
    button = _buttons(w)[tr("Open a random fragment")]
    assert not button.isEnabled()
    button.click()
    assert not w.opened
    w.meta_mgr.read = True
    _settle(30)
    _buttons(w)[tr("Open a random fragment")].click()
    assert w.opened == [("sys_id", SID)]


def test_a_shelfmark_waits_for_the_catalogue_and_opens_once(reading):
    w = reading
    w.browse_go_box.setText("T-S 12.123")
    browse_bars.go(w)
    browse_bars.go(w)                                       # pressed again
    _settle(30)
    assert w.opened == [] and "T-S 12.123" in _said(w) and browse_idle.shown(w)
    w.meta_mgr.read = True
    # The timer starts a second, asynchronous shelfmark lookup. Give its worker
    # time to finish on a busy machine, then check that a second open never arrives.
    for _ in range(200):
        if w.opened:
            break
        _settle(10)
    _settle(30)
    assert w.opened == [("shelfmark", "T-S 12.123")] and not browse_idle.shown(w)


def test_what_was_typed_over_it_meanwhile_is_not_opened(reading):
    w = reading
    w.browse_go_box.setText("T-S 12.123")
    browse_bars.go(w)
    w.browse_go_box.setText("T-S 12.1234")
    w.meta_mgr.read = True
    _settle(30)
    assert w.opened == [] and tr("Enter a shelfmark to browse the manuscript") in _said(w)


def test_a_system_number_needs_no_catalogue(reading):
    reading.browse_go_box.setText(SID)
    browse_bars.go(reading)
    assert reading.opened == [("sys_id", SID)]


def test_the_last_manuscripts_come_with_their_names(reading):
    w = reading
    _viewed(w, SID)                                         # its number, for a name not read yet
    assert SID not in _buttons(w)
    w.recent = [("ENA 1", 1)]
    w.meta_mgr.read = True
    _settle(30)
    assert "ENA 1" in _buttons(w)
