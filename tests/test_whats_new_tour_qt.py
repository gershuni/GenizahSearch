# -*- coding: utf-8 -*-
"""The What's New bar and tour on a window of three tabs (desktop/whats_new_tour.py): what each
button does, how a tour goes and ends, and what is written to the settings. The real window and
its stops: tests/test_whats_new_stops_qt.py.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os
import re
from dataclasses import replace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6 import sip  # noqa: E402
from PyQt6.QtCore import QEvent, Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import (  # noqa: E402
    QApplication, QLineEdit, QMainWindow, QPushButton, QTabWidget, QVBoxLayout, QWidget)

import genizah_core  # noqa: E402
from desktop import show_me, whats_new, whats_new_tour, whats_new_window  # noqa: E402
from desktop.notice_order import OneAtATime  # noqa: E402
from desktop.show_me import NOT_IN_SIGHT, NOT_NOW, OPEN_FIRST  # noqa: E402
from desktop.whats_new_tour import WhatsNew, bar_text  # noqa: E402
from shared import whats_new_tour as rules  # noqa: E402
from shared.whats_new_stops import DESKTOP  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _stop(key, show, state='', was=()):
    return rules.Stop(key, '12.7.0', 'search', show, (f'Title {key}', f'כותרת {key}'),
                      (f'Text {key}.', f'טקסט {key}.'), state=state, was=was)


STOPS = [_stop('a', 'search:first', was=('here', 'כאן')), _stop('b', 'browse:second'),
         _stop('c', 'browse:closed', state='page'), _stop('d', 'window:corner')]


class Window(QMainWindow):
    nav_layout = 'tabs'

    def __init__(self):
        super().__init__()
        self.sent, self.tips_asked = [], []
        self._offer_startup_tip = lambda: self.tips_asked.append(self.notices.any())
        self.tabs = QTabWidget()
        self.whats_new = WhatsNew(self)
        self.other_bar = QPushButton("a version to install")
        self.other_bar.hide()
        middle = QWidget()
        self.setCentralWidget(middle)
        column = QVBoxLayout(middle)
        for widget in (self.whats_new.strip, self.other_bar, self.whats_new.bar, self.tabs):
            column.addWidget(widget)
        self.notices = OneAtATime(self, self.whats_new.strip, self.other_bar, self.whats_new.bar)
        for name in ('lists_tab', 'search_tab', 'browse_tab'):
            setattr(self, name, QWidget())
            self.tabs.addTab(getattr(self, name), name)
        self.first, self.second, self.closed = QLineEdit(), QPushButton("2"), QPushButton("3")
        self.closed.setEnabled(False)
        self.browse_go_box = QLineEdit()
        self.current_browse_sid, self.browse_reading_desk_active = None, False
        self.searcher = None                    # no data, so the tour has nothing of its own to open
        self._programmatic_tab_change = False
        QVBoxLayout(self.search_tab).addWidget(self.first)
        column = QVBoxLayout(self.browse_tab)
        column.addWidget(self.browse_go_box)
        column.addWidget(self.second)
        column.addWidget(self.closed)
        self.corner = QPushButton("corner")
        self.tabs.setCornerWidget(self.corner)
        self.field = QLineEdit()
        QVBoxLayout(self.lists_tab).addWidget(self.field)

    def _is_browsing_local(self):
        return False

    def _set_active_tab(self, tab):
        self.tabs.setCurrentWidget(tab)

    def _emit_feature_opened(self, **sent):
        self.sent.append(sent)


@pytest.fixture
def cfg(monkeypatch):
    store = {'whats_new_seen': '12.0.0'}
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')
    monkeypatch.setattr(whats_new, '_read_app_config', lambda: (dict(store), None))
    monkeypatch.setattr(whats_new, 'save_app_config', store.update)
    monkeypatch.setattr(whats_new, 'APP_VERSION', '12.7.0')
    monkeypatch.setattr(whats_new, 'stops', lambda app, now, preview=None: list(STOPS))
    monkeypatch.delenv(rules.PREVIEW_ENV, raising=False)
    return store


@pytest.fixture
def window(cfg):
    made = Window()
    made.resize(900, 500)
    made.show()
    made.activateWindow()
    made.field.setFocus()
    QTest.qWait(30)
    yield made
    made.close()
    made.deleteLater()


def _kept(cfg):
    return cfg[whats_new.STATE_KEY]


# -- the bar --------------------------------------------------------------------------------------

def test_the_bar_says_how_many_things_are_new(window):
    window.whats_new.offer()
    bar = window.whats_new.bar
    assert bar.isVisible()
    assert bar.lbl_msg.text() == "4 new things to see since version \u206812.0.0\u2069."
    assert bar_text(1, '12.0.0').startswith("One new thing") and bar_text(2, '12.0.0').startswith("Two new")


def test_a_day_counts_once_the_bar_has_been_in_sight(window, cfg, monkeypatch):
    bar = window.whats_new.bar
    bar._counted.setInterval(40)
    window.other_bar.show()
    window.whats_new.offer()
    QTest.qWait(120)
    assert not bar.isVisible() and _kept(cfg)['days'] == 0     # it waits behind the other one
    window.other_bar.hide()
    assert bar.isVisible()
    QTest.qWait(120)
    assert _kept(cfg)['days'] == 1


def test_no_news_no_bar(window, cfg):
    window.whats_new.news.acknowledge()
    window.whats_new.offer()
    assert not window.whats_new.bar.isVisible()


def test_hiding_the_bar_ends_the_news(window, cfg):
    window.whats_new.offer()
    window.whats_new.bar.btn_close.click()
    assert window.whats_new.bar.isHidden() and not window.notices.any()
    assert _kept(cfg)['seen'] == '12.7.0'
    assert window.sent == [{'feature_name': 'whats_new', 'action': 'dismiss'}]
    assert window.tips_asked == [False]                 # the start's tip can come now, with the line gone


# -- the tour -------------------------------------------------------------------------------------

def _tour(window):
    window.whats_new.offer()
    QTest.mouseClick(window.whats_new.bar.btn_tour, Qt.MouseButton.LeftButton)
    QTest.qWait(show_me.FOLLOW_MS + 40)
    return window.whats_new.strip


def _forward(window, times=1):
    for _ in range(times):
        window.whats_new.strip.btn_next.click()
    QTest.qWait(show_me.FOLLOW_MS + 40)


def test_the_tour_takes_the_bars_row_and_is_the_only_one_up(window, cfg):
    strip = _tour(window)
    assert strip.isVisible() and window.whats_new.bar.isHidden()
    assert _kept(cfg)['seen'] == '12.7.0'
    assert window.sent == [{'feature_name': 'whats_new', 'action': 'tour'}]
    window.other_bar.show()
    assert window.other_bar.isHidden()
    strip.btn_close.click()
    assert window.other_bar.isVisible()


def test_each_step_is_named_shown_and_said(window):
    strip = _tour(window)
    text = strip.lbl_msg.text()
    assert "1 of 4 \u00b7 <b>\u2068Title a\u2069.</b> Text a. (Before: here)" in text
    assert window.tabs.currentWidget() is window.search_tab
    assert not strip.btn_previous.isEnabled() and strip.btn_next.text() == "Next" and strip.btn_news.isHidden()
    assert QApplication.focusWidget() is strip.btn_next
    assert "1 of 4: Title a. Text a." in strip.btn_next.accessibleDescription()
    _forward(window)
    assert window.tabs.currentWidget() is window.browse_tab and strip.btn_previous.isEnabled()
    assert "2 of 4: Title b. Text b." in strip.btn_next.accessibleDescription()
    strip.btn_previous.click()
    assert window.tabs.currentWidget() is window.search_tab and "1 of 4" in strip.lbl_msg.text()
    _forward(window, 3)
    assert strip.btn_next.text() == "Finish" and strip.btn_news.text() == "What's new"


def test_a_screen_reader_is_told_of_each_step_by_a_focus_that_moves(window):
    strip = _tour(window)
    moved = []
    _APP.focusChanged.connect(lambda _old, new: moved.append(new))
    try:
        _forward(window)
    finally:
        _APP.focusChanged.disconnect()
    assert moved[-1] is strip.btn_next and len(moved) >= 2


def test_a_control_that_is_closed_says_what_opens_it(window):
    strip = _tour(window)
    ring = show_me.ring_of(window)
    _forward(window, 2)
    box = window.browse_go_box
    assert ring.isVisible() and ring.geometry().contains(box.mapTo(window, box.rect().center()))
    assert strip.lbl_msg.text().endswith(OPEN_FIRST['page'])
    assert strip.btn_next.accessibleDescription().endswith(OPEN_FIRST['page'])
    box.setFocus()                              # the user opens one
    window.current_browse_sid = '990000000000000000'
    QTest.qWait(show_me.FOLLOW_MS + 40)
    assert not ring.isVisible() and strip.lbl_msg.text().endswith(NOT_NOW)
    window.closed.setEnabled(True)
    QTest.qWait(show_me.FOLLOW_MS + 40)
    assert ring.geometry().contains(window.closed.mapTo(window, window.closed.rect().center()))
    assert strip.lbl_msg.text().endswith("Text c.")
    assert strip.btn_next.accessibleDescription().endswith("Text c.")
    assert QApplication.focusWidget() is box    # the keyboard stays with the user
    window.current_browse_sid = None
    window.closed.setEnabled(False)
    window._set_active_tab(window.lists_tab)        # the user goes elsewhere: opening one is not the answer
    QTest.qWait(show_me.FOLLOW_MS + 40)
    assert strip.lbl_msg.text().endswith(NOT_IN_SIGHT)


def test_a_quick_next_leaves_no_ring_of_the_step_before(window):
    _tour(window)
    window.whats_new.strip.btn_next.click()
    window.whats_new.strip.btn_next.click()         # to the closed one
    window.current_browse_sid = '990000000000000000'
    show_me.ring_of(window)._look()
    for _ in range(4):
        assert not show_me.ring_of(window).isVisible()
        QTest.qWait(show_me.FOLLOW_MS // 2)


@pytest.mark.parametrize('how', ['finish', 'close', 'esc'])
def test_the_end_goes_back_to_the_tab_and_the_field_it_began_on(window, how):
    strip = _tour(window)
    if how == 'finish':
        _forward(window, 4)
    elif how == 'close':
        strip.btn_close.click()
    else:
        QTest.keyClick(strip.btn_next, Qt.Key.Key_Escape)
    assert strip.isHidden() and not show_me.ring_of(window).isVisible()
    assert not show_me.ring_of(window)._follow.isActive()
    assert window.tabs.currentWidget() is window.lists_tab
    assert QApplication.focusWidget() is window.field


def test_a_user_who_went_elsewhere_stays_there(window):
    strip = _tour(window)
    window._set_active_tab(window.browse_tab)
    strip.btn_close.click()
    assert window.tabs.currentWidget() is window.browse_tab


def test_what_had_the_keyboard_may_be_gone_at_the_end(window):
    strip = _tour(window)
    sip.delete(window.field)
    strip.btn_close.click()
    assert strip.isHidden()


def test_a_long_tour_sends_the_rest_to_the_window(window, monkeypatch):
    many = [_stop(f'n{i}', 'search:first') for i in range(rules.TOUR_STOPS + 3)]
    monkeypatch.setattr(whats_new, 'stops', lambda *a, **k: many)
    strip = _tour(window)
    assert f"1 of {rules.TOUR_STOPS}" in strip.lbl_msg.text()
    _forward(window, rules.TOUR_STOPS - 1)
    assert strip.btn_news.text() == "3 more in What's new"


def test_hebrew_keeps_a_title_and_a_version_apart(window, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    window.whats_new.offer()
    assert "\u206812.0.0\u2069" in window.whats_new.bar.lbl_msg.text()
    strip = _tour(window)
    assert strip.lbl_msg.text().startswith("\u200f") and "\u2068כותרת a\u2069" in strip.lbl_msg.text()


# -- the main item's examples -----------------------------------------------------------------------

MAIN = next(stop.main for stop in DESKTOP if stop.main)
LOOKS = [rules.Look('own', ('Own', 'שלו'), ('', '')), rules.Look('page', ('T-S 1', 'T-S 1'), ('What is on it.', 'מה יש בו.'), sys_id='99'),
         rules.Look('words', ('Search: abc', 'חיפוש: abc'), ('What it finds.', 'מה הוא מוצא.'), words='abc')]


@pytest.fixture
def examples(window, monkeypatch):
    """The first stop has examples; where each opens is kept, as there is no data here."""
    monkeypatch.setattr(whats_new_tour.whats_new_gains, 'looks', lambda main: LOOKS if main else [])
    monkeypatch.setattr(whats_new, 'stops', lambda app, now, preview=None: [replace(STOPS[0], main=MAIN), *STOPS[1:]])
    window.query_input = window.first       # where a search that has no results yet is written
    monkeypatch.setattr(whats_new_tour, 'OF_LOOK', {'page': 'browse:second', 'results': 'search:first'})
    brought = []
    monkeypatch.setattr(window.whats_new.examples, 'bring', lambda place, look=None: brought.append((place.name, place.state, look)))
    return brought


def _links(strip):
    return re.findall('<a href="([a-z]+)"[^>]*>([^<]*)</a>', strip.lbl_msg.text())


def test_the_strip_offers_the_examples_at_their_own_step_only(window, examples):
    strip = _tour(window)
    assert _links(strip) == [('page', '\u2068T-S\u00a01\u2069'), ('words', '\u2068Search:\u00a0abc\u2069')]
    assert '<br>Examples: <b>\u2068Own\u2069</b>' in strip.lbl_msg.text() and 'Text a.' in strip.lbl_msg.text()
    assert strip.lbl_msg.textInteractionFlags() & Qt.TextInteractionFlag.LinksAccessibleByKeyboard
    assert strip.lbl_msg.height() >= strip.lbl_msg.heightForWidth(strip.lbl_msg.width())
    _forward(window)
    assert not _links(strip) and 'Examples' not in strip.lbl_msg.text()
    assert strip.lbl_msg.textInteractionFlags() == Qt.TextInteractionFlag.NoTextInteraction


def test_a_press_on_an_example_opens_it_and_stays_at_the_step(window, examples):
    strip = _tour(window)
    for key, said, place in (('page', 'What is on it.', ('second', 'page')), ('words', 'What it finds.', ('first', 'results'))):
        strip.lbl_msg.linkActivated.emit(key)
        QTest.qWait(show_me.FOLLOW_MS + 40)
        look = next(look for look in LOOKS if look.key == key)
        assert examples[-1] == (*place, look)
        text = strip.lbl_msg.text()
        assert '1 of 4' in text and said in text and 'Text a.' not in text and '<b>\u2068%s\u2069</b>' % look.label[0].replace(' ', '\u00a0') in text
        assert [link for link, _label in _links(strip)] == [other.key for other in LOOKS if other is not look]
        assert QApplication.focusWidget() is strip.btn_next and said in strip.btn_next.accessibleDescription()
    assert window.sent[-1] == {'feature_name': 'whats_new', 'action': 'example'}
    strip.lbl_msg.linkActivated.emit('nothing')
    assert len(examples) == 3
    _forward(window)                                    # on to the next stop, and back to this one's own place
    strip.btn_previous.click()
    assert examples[-1] == ('first', '', None) and 'Text a.' in strip.lbl_msg.text()


def test_the_links_are_in_the_bars_colour_in_the_dark_too(window, examples, monkeypatch):
    strip = _tour(window)
    for dark in (True, False):
        monkeypatch.setattr(whats_new_tour.theme, 'dark_now', lambda dark=dark: dark)
        QApplication.sendEvent(strip, QEvent(QEvent.Type.PaletteChange))
        colour = whats_new_tour.theme.bar_tones(strip.kind, dark).text
        assert strip.lbl_msg.text().count(f'style="color: {colour}"') == 2


# -- the window -----------------------------------------------------------------------------------

def _answers(monkeypatch, answer):
    """The What's New window without its event loop: *answer* is what the user does in it."""
    opened = []

    def run(dialog):
        assert not dialog.parent().whats_new.strip.isVisible()
        opened.append(dialog)
        answer(dialog)
        return 0
    monkeypatch.setattr(whats_new_window.WhatsNewWindow, 'exec', run)
    return opened


def _press_show_me(title, since=None):
    def answer(dialog):
        if since:
            dialog.show_since(since)
        next(b for b in dialog.findChildren(QPushButton) if title in b.accessibleName()).click()
    return answer


def test_opening_the_window_ends_the_news_and_still_shows_it(window, cfg, monkeypatch):
    opened = _answers(monkeypatch, lambda dialog: None)
    window.whats_new.offer()
    window.whats_new.bar.btn_news.click()
    assert [dialog.since() for dialog in opened] == ['12.0.0']
    assert window.whats_new.bar.isHidden() and _kept(cfg)['seen'] == '12.7.0'
    assert not window.whats_new.strip.isVisible()
    assert window.sent == [{'feature_name': 'whats_new', 'action': 'window'}]


def test_show_me_opens_the_tour_at_its_place_with_the_way_back(window, monkeypatch):
    _answers(monkeypatch, _press_show_me('Title b', since='11.5.0'))
    window.whats_new.open_window()
    strip = window.whats_new.strip
    QTest.qWait(show_me.FOLLOW_MS + 40)
    assert strip.isVisible() and "2 of 4" in strip.lbl_msg.text() and "Title b" in strip.lbl_msg.text()
    assert strip.btn_next.isEnabled() and strip.btn_previous.isEnabled() and not strip.btn_next.isHidden()
    assert strip.btn_news.text() == "What's new" and not strip.btn_news.isHidden()       # at each step of it
    assert QApplication.focusWidget() is strip.btn_next
    assert window.tabs.currentWidget() is window.browse_tab and show_me.ring_of(window).isVisible()
    counted = []
    _answers(monkeypatch, lambda dialog: counted.append(dialog.since()))
    strip.btn_news.click()
    assert counted == ['11.5.0']                                # as it was left
    assert window.tabs.currentWidget() is window.browse_tab     # they went no further: where they asked to be


def test_an_example_pressed_in_the_window_opens_the_tour_at_it(window, examples, monkeypatch):
    def answer(dialog):
        dialog._leave(dialog._found, dialog._found[0], LOOKS[2])
    _answers(monkeypatch, answer)
    window.whats_new.open_window()
    QTest.qWait(show_me.FOLLOW_MS + 40)
    text = window.whats_new.strip.lbl_msg.text()
    assert '1 of 4' in text and 'What it finds.' in text and examples == [('first', 'results', LOOKS[2])]


def test_a_tour_that_show_me_began_ends_where_the_user_was(window, monkeypatch):
    began = window.tabs.currentWidget()
    _answers(monkeypatch, _press_show_me('Title a', since='11.5.0'))
    window.whats_new.open_window()
    window.whats_new.strip.btn_next.click()
    assert "2 of 4" in window.whats_new.strip.lbl_msg.text() and window.tabs.currentWidget() is window.browse_tab
    window.whats_new.strip.btn_close.click()
    assert window.tabs.currentWidget() is began


def test_a_tour_from_the_window_begins_once_it_has_closed(window, monkeypatch):
    def answer(dialog):
        dialog.btn_tour.click()
        assert dialog.result() == dialog.DialogCode.Accepted and not window.whats_new.strip.isVisible()
    _answers(monkeypatch, answer)
    window.whats_new.open_window()
    assert window.whats_new.strip.isVisible() and "1 of 4" in window.whats_new.strip.lbl_msg.text()


def test_a_tour_from_the_window_gives_the_keyboard_back_too(window, monkeypatch):
    _answers(monkeypatch, lambda dialog: (window.setFocus(), dialog.btn_tour.click()))
    window.whats_new.open_window()
    window.whats_new.strip.btn_close.click()
    assert QApplication.focusWidget() is window.field


def test_only_a_tab_the_tour_opens_is_not_the_users(window):
    window._programmatic_tab_change = True              # as _set_active_tab has it meanwhile
    assert not whats_new_tour.is_pointing(window)
    _tour(window)
    assert whats_new_tour.is_pointing(window)
    window._programmatic_tab_change = False
    assert not whats_new_tour.is_pointing(window)


def test_an_empty_list_gets_the_keyboard_back(window):
    from PyQt6.QtWidgets import QListWidget
    empty = QListWidget()                               # which Python takes for False
    window.lists_tab.layout().addWidget(empty)
    empty.show()
    window.whats_new._begin(STOPS[:1], focus=empty)
    window.whats_new.finish()
    assert QApplication.focusWidget() is empty


def test_opening_the_window_ends_a_tour(window, monkeypatch):
    _tour(window)
    _answers(monkeypatch, lambda dialog: None)
    window.whats_new.open_window()
    assert window.whats_new.strip.isHidden() and not show_me.ring_of(window).isVisible()


def test_a_tips_ring_says_nothing_in_the_strip(window):
    window.whats_new._begin(STOPS[:1], first=STOPS[0])
    window.whats_new.finish()
    show_me.run_tip(window, 'browse:closed')
    assert window.statusBar().currentMessage() == OPEN_FIRST['page']      # said, as nothing is ringed
    window.current_browse_sid = '990000000000000000'
    show_me.run_tip(window, 'browse:closed')
    assert window.statusBar().currentMessage() == NOT_NOW
    assert window.whats_new.strip.isHidden() and not window.notices.any()

