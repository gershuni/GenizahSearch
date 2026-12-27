# -*- coding: utf-8 -*-
"""The ring that a tip's Show me and the What's New tour point with (desktop/show_me.py), on real
widgets: what it is drawn around, that it follows its control, and where there is none.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6 import sip  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, QRect, Qt  # noqa: E402
from PyQt6.QtGui import QImage  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import (  # noqa: E402
    QApplication, QHBoxLayout, QMainWindow, QPushButton, QScrollArea, QSplitter, QTableWidget, QTabWidget,
    QVBoxLayout, QWidget)

from desktop import show_me, theme  # noqa: E402
from desktop.show_me import FOLLOW_MS, Place, open_place, ring_of, where  # noqa: E402
from desktop.widgets.overflow_row import OverflowRow  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
OUT = show_me.ROOM + show_me.LINE + show_me.EDGE


class Window(QMainWindow):
    """Two tabs with a control in every kind of place."""

    nav_layout = 'tabs'

    def __init__(self):
        super().__init__()
        self.tabs = QTabWidget()
        self.setCentralWidget(self.tabs)
        self.search_tab, self.browse_tab = QWidget(), QWidget()
        self.tabs.addTab(self.search_tab, "a")
        self.tabs.addTab(self.browse_tab, "b")
        self.composition_tab = self.catalog_browse_tab = self.lists_tab = self.browse_tab

        column = QVBoxLayout(self.search_tab)
        self.plain, self.off = QPushButton("plain"), QPushButton("off")
        self.off.setEnabled(False)
        line = QHBoxLayout()
        line.addWidget(self.plain)
        line.addWidget(self.off)
        column.addLayout(line)
        self.row = OverflowRow("More")
        self.first, self.last = QPushButton("first " * 6), QPushButton("last " * 6)
        self.row.add(self.first)
        self.row.add(self.last)
        column.addWidget(self.row)
        self.table = QTableWidget(3, 3)
        column.addWidget(self.table)

        column = QVBoxLayout(self.browse_tab)
        self.area = QScrollArea()
        inside = QWidget()
        inside.setFixedSize(300, 3000)
        self.deep = QPushButton("deep", inside)
        self.deep.setGeometry(10, 2500, 90, 30)
        self.area.setWidget(inside)
        self.splitter = QSplitter()
        self.pane = QWidget()
        self.in_pane = QPushButton("pane", self.pane)
        self.splitter.addWidget(self.area)
        self.splitter.addWidget(self.pane)
        column.addWidget(self.splitter)
        self.splitter.setSizes([400, 200])

    def _set_active_tab(self, tab):
        self.tabs.setCurrentWidget(tab)


@pytest.fixture
def window():
    made = Window()
    made.resize(700, 500)
    made.show()
    QTest.qWait(30)
    yield made
    made.close()
    made.deleteLater()


def _around(window, widget) -> QRect:
    """The rectangle a ring round the whole of *widget* has."""
    box = QRect(widget.mapTo(window, QPoint(0, 0)), widget.size())
    return box.adjusted(-OUT, -OUT, OUT, OUT).intersected(window.rect())


def _point(window, action):
    place = open_place(window, action)
    ring_of(window).point_at(place)
    return ring_of(window)


def _look():
    QTest.qWait(FOLLOW_MS + 60)


def test_the_ring_is_round_the_control_and_takes_no_clicks(window):
    ring = _point(window, 'search:plain')
    assert ring.isVisible() and ring.geometry() == _around(window, window.plain)
    assert ring.testAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
    assert ring.focusPolicy() == Qt.FocusPolicy.NoFocus and not ring.styleSheet()
    assert ring_of(window) is ring                          # one for the window


@pytest.mark.parametrize('dark', [False, True])
def test_the_ring_has_two_lines_of_the_theme(window, monkeypatch, dark):
    monkeypatch.setitem(theme._scheme, 'dark', dark)
    ring = _point(window, 'search:plain')
    image = QImage(ring.size(), QImage.Format.Format_ARGB32)     # at 1:1, whatever the screen's scale
    image.fill(Qt.GlobalColor.white)
    ring.render(image)
    row = {image.pixelColor(x, image.height() // 2).name() for x in range(OUT)}
    tones = theme.shades(dark)
    assert {tones.focus_ring, tones.primary_border} <= row


def test_a_control_with_no_room_in_its_row_is_shown_by_the_more_button(window):
    window.row.setFixedWidth(window.first.sizeHint().width() + 90)
    QTest.qWait(30)
    assert window.last in window.row.row.overflowed() and window.last.isVisible()
    ring = _point(window, 'search:last')
    assert ring.geometry() == _around(window, window.row.more_button)
    window.last.setEnabled(False)                           # its entry in the menu is grey too
    _look()
    assert not ring.isVisible()


def test_a_control_scrolled_out_is_scrolled_to_and_then_followed(window):
    window._set_active_tab(window.browse_tab)
    QTest.qWait(30)
    assert window.deep.isVisible() and window.deep.visibleRegion().isEmpty()
    ring = _point(window, 'browse:deep')
    assert window.area.verticalScrollBar().value() > 0
    _look()
    assert ring.isVisible() and ring.geometry() == _around(window, window.deep)
    bar = window.area.verticalScrollBar()
    at = bar.value()
    bar.setValue(at + 20)
    _look()
    assert bar.value() == at + 20                           # the reader scrolls: not pulled back
    assert ring.geometry() == _around(window, window.deep)
    bar.setValue(0)
    _look()
    assert not ring.isVisible()


def test_only_the_part_in_sight_is_ringed(window):
    _point(window, 'browse:deep')
    _look()
    # its top half is above the area
    window.area.verticalScrollBar().setValue(2500 + 15)
    seen = where(window, Place(window, 'deep', window.browse_tab))
    assert seen.height() == 15 and seen.width() == 90
    assert seen.top() == window.area.viewport().mapTo(window, QPoint(0, 0)).y()


def test_a_pane_pushed_shut_has_no_ring(window):
    window._set_active_tab(window.browse_tab)
    window.splitter.setSizes([500, 0])
    QTest.qWait(30)
    ring = _point(window, 'browse:in_pane')
    assert not ring.isVisible()
    window.splitter.setSizes([300, 200])
    _look()
    assert ring.isVisible() and ring.geometry() == _around(window, window.in_pane)


def test_a_disabled_control_has_no_ring_until_it_is_enabled(window):
    said = []
    ring = ring_of(window)
    ring.told.connect(said.append)
    _point(window, 'search:off')
    assert not ring.isVisible() and said == [show_me.NOT_NOW]
    window.off.setEnabled(True)
    _look()
    assert ring.isVisible() and said == [show_me.NOT_NOW, '']
    _look()
    assert said == [show_me.NOT_NOW, '']                            # said when it changes


def test_a_deleted_control_takes_its_ring_with_it(window):
    ring = _point(window, 'search:plain')
    sip.delete(window.plain)
    _look()
    assert not ring.isVisible()


def test_a_table_is_shown_by_its_headings(window):
    ring = _point(window, 'search:table')
    assert ring.geometry() == _around(window, window.table.horizontalHeader())


def test_the_ring_follows_the_window_and_goes_with_its_tab(window):
    ring = _point(window, 'search:plain')
    window.resize(900, 600)
    _look()
    assert ring.geometry() == _around(window, window.plain)
    window._set_active_tab(window.browse_tab)
    _look()
    assert not ring.isVisible()


def test_with_the_menu_at_the_side_its_own_entry_is_shown(window):
    window.corner_settings_btn, window.nav_settings_btn = window.plain, window.first
    ring = _point(window, 'window:corner_settings_btn')
    assert ring.geometry() == _around(window, window.plain)
    window.nav_layout = 'side'
    _look()
    assert ring.geometry() == _around(window, window.first)


def test_a_timed_ring_goes_and_the_next_place_takes_over(window):
    ring = ring_of(window)
    ring.point_at(open_place(window, 'search:first'), 150)
    ring.point_at(open_place(window, 'search:plain'))       # at once: no time left over from the first
    QTest.qWait(300)
    assert ring.isVisible() and ring.geometry() == _around(window, window.plain)
    ring.point_at(open_place(window, 'search:first'), 150)
    QTest.qWait(300)
    assert not ring.isVisible() and not ring._follow.isActive()


def test_a_place_the_window_does_not_have(window):
    assert open_place(window, 'search:nothing') is None
    assert open_place(window, 'help:plain') is None


def test_a_tip_rings_as_the_tour_does(window):
    show_me.run_tip(window, 'search:plain')
    ring = ring_of(window)
    assert ring.isVisible() and ring._leave.interval() == show_me.TIP_MS
    show_me.run_tip(window, 'tab:browse_tab')
    assert window.tabs.currentWidget() is window.browse_tab
    # a button on the window itself: over whatever tab is open
    window.corner = QPushButton("corner", window)
    window.corner.setGeometry(5, 5, 60, 30)
    window.corner.show()
    ring.leave()
    show_me.run_tip(window, 'window:corner')
    assert ring.isVisible() and window.tabs.currentWidget() is window.browse_tab


def test_a_switch_between_light_and_dark_needs_nothing_of_the_ring(window, monkeypatch):
    """It reads the scheme each time it is painted: no colour is kept."""
    ring = _point(window, 'search:plain')
    before = ring.grab().toImage()
    monkeypatch.setitem(theme._scheme, 'dark', not theme.dark_now())
    QApplication.sendEvent(ring, QEvent(QEvent.Type.PaletteChange))
    assert ring.grab().toImage() != before


def test_a_widget_made_later_does_not_cover_the_ring(window):
    ring = _point(window, 'search:plain')
    cover = QWidget(window)
    cover.setGeometry(window.rect())
    cover.show()
    _look()
    children = [child for child in window.children() if isinstance(child, QWidget)]
    assert children.index(ring) > children.index(cover)


@pytest.fixture
def waiting(window):
    """The window with the two boxes that bring what a control waits for."""
    window.query_input, window.browse_go_box = window.plain, window.in_pane
    window.last_results, window.current_browse_sid = [], None
    window.first.hide()
    return window


@pytest.mark.parametrize('empty_table_in_sight', [False, True])
def test_what_waits_for_results_is_shown_by_the_way_there(waiting, empty_table_in_sight):
    waiting.first.setVisible(empty_table_in_sight)
    said = []
    ring = ring_of(waiting)
    ring.told.connect(said.append)
    ring.point_at(open_place(waiting, 'search:first', 'results'))
    assert ring.geometry() == _around(waiting, waiting.query_input)
    waiting.last_results = [1]
    waiting.first.show()
    _look()
    assert ring.geometry() == _around(waiting, waiting.first)
    assert said == [show_me.OPEN_FIRST['results'], '']


def test_a_search_that_runs_leaves_the_ring_where_it_was(waiting):
    waiting.first.show()
    waiting.last_results = [1]
    place = open_place(waiting, 'search:first', 'results')
    ring_of(waiting).point_at(place)
    waiting.is_searching, waiting.last_results = True, []
    _look()
    assert not place.missing() and ring_of(waiting).geometry() == _around(waiting, waiting.first)
    waiting.is_searching = False                # it found nothing
    _look()
    assert place.missing() and ring_of(waiting).geometry() == _around(waiting, waiting.query_input)


def test_results_without_the_kinds_of_text_say_why_and_ring_the_way_there(waiting):
    """Matched in / What's new needs a search of the scholarly transcriptions too, whose index is built again after an
    update of their data."""
    window = waiting
    window.matched_in_combo, window.sources_combo, window.btn_search = window.table, window.first, window.off
    window.first.show()
    window.off.setEnabled(True)
    window.matched_in_combo.hide()
    window.last_results, sources, index = [1], ['automatic'], ['preparing']
    window._search_sources = lambda: sources[0]
    window.searcher = SimpleNamespace(editions_ready=lambda: index[0] == 'ready')
    window._editions_index = SimpleNamespace(preparing=lambda: index[0] == 'preparing')
    said = []
    ring = ring_of(window)
    ring.told.connect(said.append)
    ring.point_at(open_place(window, 'search:matched_in_combo', 'results'))
    assert ring.geometry() == _around(window, window.sources_combo)
    sources[0] = 'all'
    _look()
    assert not ring.isVisible()
    index[0] = 'gone'
    _look()
    assert not ring.isVisible()
    index[0] = 'ready'
    _look()
    assert ring.geometry() == _around(window, window.btn_search)
    window.is_searching, window.last_results = True, []
    _look()
    assert ring.geometry() == _around(window, window.btn_search)        # until the search ends
    window.is_searching, window.last_results = False, [1]
    window.matched_in_combo.show()
    _look()
    assert ring.geometry() == _around(window, window.table.horizontalHeader())
    assert said == [show_me.NOT_OFFERED[why] for why in ('other', 'preparing', 'not searched', 'again')] + ['']


def test_pgp_tags_has_a_search_box_of_its_own(waiting):
    waiting.tag_search_combo = waiting.query_input
    waiting.query_input = QWidget(waiting)
    waiting.query_input.hide()
    ring_of(waiting).point_at(open_place(waiting, 'search:first', 'results'))
    assert ring_of(waiting).geometry() == _around(waiting, waiting.tag_search_combo)


@pytest.mark.parametrize('there', ['current_browse_sid', 'browse_reading_desk_active'])
def test_an_open_manuscript_or_desk_is_not_asked_for(waiting, there):
    waiting.deep.setEnabled(False)
    place = open_place(waiting, 'browse:deep', 'page')
    QTest.qWait(30)
    assert show_me.why_not(place) == show_me.OPEN_FIRST['page']
    setattr(waiting, there, True)
    assert show_me.why_not(place) == show_me.NOT_NOW
    waiting.deep.hide()
    assert show_me.why_not(place) == show_me.NOT_IN_SIGHT
    ring_of(waiting).point_at(place)
    assert not ring_of(waiting).isVisible()


@pytest.mark.parametrize('action, said', [
    ('search:first', show_me.NOT_IN_SIGHT), ('search:off', show_me.NOT_NOW), ('search:plain', ''),
    ('search:results_table', show_me.OPEN_FIRST['results']), ('browse:deep', show_me.OPEN_FIRST['page'])])
def test_a_tip_says_why_its_control_is_not_shown(waiting, monkeypatch, action, said):
    import genizah_core
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')
    waiting.results_table = waiting.first
    waiting.deep.setEnabled(False)
    show_me.run_tip(waiting, action)
    assert waiting.statusBar().currentMessage() == said


def test_the_go_to_box_waits_for_nothing(waiting):
    show_me.run_tip(waiting, 'browse:browse_go_box')
    assert waiting.statusBar().currentMessage() == ''


def test_the_tips_places_that_wait_for_results_are_all_known():
    """A tip whose place appears with a search's results is one of WITH_RESULTS."""
    from desktop.startup_tips import TIPS
    shown = {tip.show.partition(':')[2] for tip in TIPS if (tip.show or '').startswith('search:')}
    assert shown == set(show_me.WITH_RESULTS) | {'btn_pre_search_filters', 'text_position_combo', 'btn_search'}
