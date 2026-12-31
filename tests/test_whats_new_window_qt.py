# -*- coding: utf-8 -*-
"""The What's New window (desktop/whats_new_window.py), on the desktop's real stops and releases.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os
from dataclasses import replace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QRect, Qt  # noqa: E402
from PyQt6.QtGui import QColor, QFontMetricsF, QPalette  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QPushButton  # noqa: E402

import genizah_core  # noqa: E402
from desktop import theme, whats_new_window  # noqa: E402
from desktop.version_history import FRAME_ALLOWANCE  # noqa: E402
from desktop.whats_new_window import WhatsNewWindow  # noqa: E402
from genizah_core import tr  # noqa: E402
from shared.whats_new_history import releases  # noqa: E402
from shared.whats_new_tour import TOUR_STOPS, newer_than, stops  # noqa: E402
from version import APP_VERSION  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
#: One of them says where its control was before.
STOPS = [replace(stop, was=('in the menu', 'בתפריט')) if stop.key == 'icons' else stop
         for stop in stops('desktop', '13.0.0', '13.0.0')]
RELEASES = releases('desktop')


@pytest.fixture(autouse=True)
def english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


@pytest.fixture
def make():
    made = []

    def build(since, found=STOPS, size=None):
        dialog = WhatsNewWindow(None, found, since)
        made.append(dialog)
        if size:
            dialog.setMinimumSize(1, 1)
            dialog.resize(*size)
        dialog.show()
        QTest.qWait(30)
        return dialog
    yield build
    for dialog in made:
        dialog.close()
        dialog.deleteLater()


def _said(dialog):
    return [label.text() for label in dialog._area.widget().findChildren(QLabel)]


def _show_me(dialog):
    return [b for b in dialog._area.widget().findChildren(QPushButton) if b.text() == tr("Show me")]


def test_it_shows_what_is_new_since_the_version_and_then_every_change(make):
    dialog = make('12.0.0')
    new = newer_than(STOPS, '12.0.0')
    said = _said(dialog)
    assert dialog.since() == '12.0.0'
    assert [b.accessibleName() for b in _show_me(dialog)] and len(_show_me(dialog)) == len(new)
    for stop in new:
        assert stop.title[0] in said and any(stop.text[0] in text.replace('\u2068', '').replace('\u2069', '').replace(
            '\u2060', '') for text in said)
        assert f"Show me: \u2068{stop.title[0]}\u2069" in [b.accessibleName() for b in _show_me(dialog)]
    assert "Before: in the menu" in said
    order = [said.index(text) for text in ("Things to see", "Every change", "Earlier versions")]
    assert order == sorted(order)
    every, earlier = (label.text() for label in dialog._texts)
    versions = [release['version'] for release in RELEASES]
    newer = versions[:versions.index('12.0.0')]
    assert newer
    for version in versions:
        assert (f"Version {version} <" in every) == (version in newer), version
        assert (f"Version {version} <" in earlier) == (version not in newer), version


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_main_item_is_first_with_its_figures_and_its_line(make, monkeypatch, lang):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    [stop] = [stop for stop in STOPS if stop.main]
    others = [other for other in newer_than(STOPS, '12.0.0') if not other.main]
    dialog, of = make('12.0.0'), 1 if lang == 'he' else 0
    said = _said(dialog)
    assert said.index(stop.title[of]) < min(said.index(other.title[of]) for other in others)
    plain = [text.replace('\u2068', '').replace('\u2069', '').replace('\u2060', '') for text in said]
    for figure, what in stop.main.figures:
        assert f'<b style="font-size: large">{figure[of]}</b> {what[of]}' in plain
    assert [text.split('>', 1)[1] for text in said if text.startswith('<div dir="rtl"') and '<u>' in text] == [
        line.replace('[', '<b><u>').replace(']', '</u></b>') + '</div>' for _name, line in stop.main.lines]
    assert f'{stop.text[of]} {stop.main.more[of]}' in plain and stop.main.meaning[of] in plain
    for heading, text in stop.main.notes:       # the small print, whole
        [label] = [label for label in dialog._area.widget().findChildren(QLabel) if text[of] in label.text()]
        assert label.wordWrap() and label.height() >= label.heightForWidth(label.width())


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_all_that_was_improved_is_listed_with_its_examples(make, monkeypatch, lang):
    """Each with its number; an example opens the tour there, and a gain with a stop of its own opens that stop."""
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    monkeypatch.setattr(whats_new_window.whats_new_gains, 'COUNTS', {key: lambda: 40_000 for key in whats_new_window.whats_new_gains.COUNTS})
    monkeypatch.setattr(whats_new_window.whats_new_gains, 'HAS_PAGE', {key: lambda uid: True for key in whats_new_window.whats_new_gains.HAS_PAGE})
    [stop], of = [stop for stop in STOPS if stop.main], 1 if lang == 'he' else 0
    looks = [look for gain in stop.main.gains for look in gain.looks]

    def pressed(name, size=None):
        dialog = make('12.0.0', size=size)
        [button] = [b for b in dialog._area.widget().findChildren(QPushButton) if b.accessibleName().endswith(name)
                    and (b.text() != tr("Show me") or name == other)][:1]
        button.click()
        return dialog

    dialog = make('12.0.0', size=(420, 600))
    said = [text.replace('\u2068', '').replace('\u2069', '').replace('\u2060', '') for text in _said(dialog)]
    assert said.count(stop.main.gained[of]) == 1
    for gain in stop.main.gains:
        assert any(f"<b>{gain.title[of].format(count='40,000')}.</b>" in text for text in said), gain.key
    buttons = {b.text().strip('\u2068\u2069'): b for b in dialog._area.widget().findChildren(QPushButton)}
    assert all(look.label[of] in buttons for look in looks)
    inside = dialog._area.widget()
    for look in looks:                          # on a narrow window they go to the next line
        button = buttons[look.label[of]]
        left = button.mapTo(inside, button.rect().topLeft()).x()
        assert left >= 0 and left + button.width() <= inside.width(), look.key
    other = next(one for one in STOPS if one.key == 'word-places').title[of]
    for look in looks[1:3]:
        dialog = pressed(look.label[of] + '\u2069')
        assert (dialog.first, dialog.look) == (stop, look) and dialog.chosen


def test_the_version_is_said_with_its_date(make):
    dialog = make('12.0.0')
    assert dialog.lbl_since.text() == "Since version \u206812.0.0\u2069 \u00b7 \u20689 December 2026\u2069"
    assert dialog.btn_earlier.hasFocus()


def test_earlier_and_later_move_the_version_a_step(make):
    """Every press of Earlier shows more, down to the oldest; Later goes back through the same versions."""
    dialog = make('12.0.0')
    gone, shown = [dialog.since()], [len(_show_me(dialog))]
    assert not dialog.btn_later.isEnabled()
    while dialog.btn_earlier.isEnabled():
        said = dialog.btn_earlier.toolTip()
        dialog.btn_earlier.click()
        gone.append(dialog.since())
        shown.append(len(_show_me(dialog)))
        assert said == f"Since version \u2068{gone[-1]}\u2069"
        assert shown[-1] == len(newer_than(STOPS, gone[-1])) > shown[-2]
    assert dialog.btn_tour.text() == f"Take the tour ({TOUR_STOPS} stops)"
    for version in reversed(gone[:-1]):
        dialog.btn_later.click()
        assert dialog.since() == version
    assert not dialog.btn_later.isEnabled()


def test_nothing_new_shows_the_latest(make):
    dialog = make(RELEASES[0]['version'], found=stops('desktop', APP_VERSION))
    said = _said(dialog)
    assert f"Nothing new to see since version \u2068{RELEASES[0]['version']}\u2069." in said
    assert "The latest changes" in said and _show_me(dialog)
    assert "Every change" not in said and "Earlier versions" in said
    assert dialog.btn_tour.isHidden()
    assert dialog.btn_earlier.isEnabled() and not dialog.btn_later.isEnabled()


def test_nothing_to_show_at_all(make):
    dialog = make(RELEASES[0]['version'], found=[])
    assert not dialog.btn_earlier.isEnabled() and not dialog.btn_later.isEnabled()
    assert not _show_me(dialog) and "The latest changes" not in _said(dialog)


def test_it_only_asks_for_a_place_or_a_tour(make):
    dialog, since = make('12.0.0'), newer_than(STOPS, '12.0.0')
    button = _show_me(dialog)[1]
    button.click()
    assert dialog.chosen == since and dialog.first in since and dialog.isHidden()       # with the others round it
    assert dialog.first.title[0] in button.accessibleName()
    assert dialog.result() == dialog.DialogCode.Accepted
    dialog = make('12.0.0')
    dialog.btn_tour.click()
    assert dialog.first is None and dialog.chosen == since
    dialog = make('12.0.0')
    QTest.keyClick(dialog, Qt.Key.Key_Escape)
    assert dialog.isHidden() and not dialog.chosen


@pytest.mark.parametrize('lang', ['en', 'he'])
@pytest.mark.parametrize('size', [(600, 290), (360, 290), (640, 640)])
@pytest.mark.parametrize('points', [9, 16])
def test_nothing_is_cut_on_a_small_screen_or_with_large_text(make, monkeypatch, lang, size, points):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    kept = QApplication.font()
    larger = QApplication.font()
    larger.setPointSizeF(16)
    wide = QFontMetricsF(larger).horizontalAdvance('Show me in the program')      # 230 pixels in the program's own font
    if wide > 400:
        pytest.skip('the offscreen platform has no font here, only wide boxes: nothing fits as it does on a screen')
    larger.setPointSizeF(points * min(1, 230 / wide))       # a Linux machine's is wider
    QApplication.setFont(larger)
    try:
        dialog = make('9.0.0', size=size)
        assert dialog.size().width() == size[0]
        assert dialog.isRightToLeft() == (lang == 'he')
        area = dialog._area
        page = area.widget()
        assert page.width() <= area.viewport().width()
        for label in page.findChildren(QLabel):
            assert label.height() >= label.heightForWidth(label.width()), label.text()[:60]
        for button in (*_show_me(dialog), dialog.btn_tour):
            assert button.width() >= button.minimumSizeHint().width()
            place = QRect(button.mapTo(dialog, button.rect().topLeft()), button.size())
            assert 0 <= place.left() and place.right() < dialog.width(), button.text()
        assert area.viewport().height() > 40
    finally:
        QApplication.setFont(kept)


def test_it_is_no_larger_than_the_screen(monkeypatch, make):
    class _Screen:
        def availableGeometry(self):
            return QRect(0, 0, 640, 360)
    monkeypatch.setattr(whats_new_window.QApplication, 'primaryScreen', staticmethod(lambda: _Screen()))
    dialog = make('12.0.0')
    assert dialog.height() <= 360 - FRAME_ALLOWANCE.height() and dialog.width() <= 640 - FRAME_ALLOWANCE.width()


def test_it_follows_the_light_and_the_dark_window_while_open(make, monkeypatch):
    kept, style = QApplication.palette(), _APP.style().objectName()
    _APP.setStyle('Fusion')
    light = _APP.style().standardPalette()
    try:
        QApplication.setPalette(light)
        monkeypatch.setitem(theme._scheme, 'dark', False)
        dialog = make('12.0.0')
        muted = next(label for label in dialog.findChildren(QLabel) if label.text().startswith("Before: "))
        for dark, colour in ((False, '#fafafa'), (True, '#1e1e1e'), (False, '#fafafa')):
            monkeypatch.setitem(theme._scheme, 'dark', dark)
            QApplication.setPalette(QPalette(QColor(colour), QColor(colour)))
            QTest.qWait(30)
            tones = theme.shades(dark)
            assert tones.toggle_on_text in dialog._texts[0].text()
            assert theme.shades(not dark).toggle_on_text not in dialog._texts[0].text()
            assert muted.palette().windowText().color() == QColor(tones.muted_text)
    finally:
        QApplication.setPalette(kept)
        _APP.setStyle(style)
