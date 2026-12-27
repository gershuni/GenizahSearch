# -*- coding: utf-8 -*-
"""The desktop What's New bar and the tour's strip never hold the main window wide.

A QLabel that does not wrap asks for its whole line as its minimum width, and the bar, which
sits in the main window's layout, passes that on: 11.0.0's line asked for about 1,000 px. The
two wrap their text instead: nothing is cut, and a narrow window makes them taller.
"""
from __future__ import annotations

import pytest
from PyQt6.QtWidgets import QApplication

from desktop.whats_new_tour import TourStrip, WhatsNewBar
from shared.whats_new_stops import DESKTOP

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _bar():
    bar = WhatsNewBar()
    bar.show_news(12, "12.7.0")
    return bar


def _strip():
    strip = TourStrip()
    longest = max(DESKTOP, key=lambda stop: len(stop.title[0] + stop.text[0]))
    strip.show_step(longest, 1, 8, touring=True)
    return strip


@pytest.mark.parametrize("make", [_bar, _strip])
def test_the_row_does_not_ask_for_its_whole_line(make):
    bar = make()
    try:
        text, whole = bar.lbl_msg, bar.sizeHint().width()
        assert text.wordWrap()
        assert bar.minimumSizeHint().width() < 560, bar.minimumSizeHint().width()
        # narrow: every word is there, on more lines
        narrow, wide = bar.minimumSizeHint().width(), whole + 1200
        assert bar.heightForWidth(narrow) > bar.heightForWidth(wide)
        bar.resize(narrow, bar.heightForWidth(narrow))
        bar.layout().activate()
        assert text.height() >= text.heightForWidth(text.width())
    finally:
        bar.deleteLater()


@pytest.mark.parametrize("make", [_bar, _strip])
def test_a_wide_row_is_one_line(make):
    bar = make()
    try:
        # Wider than the row asks for, whatever the fonts measure.
        wide = bar.sizeHint().width() + 1600
        bar.resize(wide, bar.heightForWidth(wide))
        bar.layout().activate()
        assert bar.lbl_msg.heightForWidth(bar.lbl_msg.width()) < 2 * bar.lbl_msg.fontMetrics().height()
    finally:
        bar.deleteLater()
