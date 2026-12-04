# -*- coding: utf-8 -*-
"""The "?" beside a search option on the desktop, on real widgets (desktop/option_help.py).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QComboBox, QHBoxLayout, QLabel, QSpinBox, QWidget

from desktop import option_help as doh
from genizah_core import tr
from shared import option_help as oh

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _depth_row():
    host = QWidget()
    row = QHBoxLayout(host)
    combo = QComboBox()
    for value, label in (('normal', 'Normal (fast, default)'),
                         ('deep', 'Deep (slower, more witnesses)'),
                         ('deepest', 'Deepest (slowest, most)')):
        combo.addItem(tr(label), value)
    opened = []
    box = doh.wrap(combo, 'search_depth', opened.append, named=True)
    row.addWidget(box)
    host.show()
    return host, combo, box, opened


def _popup_texts(popup):
    return [lbl.text() for lbl in popup.findChildren(QLabel)]


def test_name_dropdown_and_question_mark_are_one_item():
    host, combo, box, _ = _depth_row()
    try:
        assert combo.parentWidget() is box
        assert box.findChild(QLabel).text() == tr('Search depth') + ':'
        assert box.help_button.text() == '?'
        assert box.help_button.accessibleName() == tr('Help: {name}').format(name=tr('Search depth'))
    finally:
        host.close()


def test_the_control_keeps_one_line_and_each_item_its_own():
    host, combo, _, _ = _depth_row()
    try:
        lead = tr(oh.entry('search_depth').lead)
        assert combo.toolTip() == lead and combo.accessibleDescription() == lead
        assert combo.itemData(1, Qt.ItemDataRole.ToolTipRole) == tr(
            'More manuscripts, damaged and reworked copies too. Long texts gain the most.')
    finally:
        host.close()


def test_the_popup_ticks_the_current_choice_and_has_the_desktop_line():
    host, combo, box, opened = _depth_row()
    try:
        combo.setCurrentIndex(1)
        popup = box.help_button.open_popup()
        texts = _popup_texts(popup)
        ticked = [t for t in texts if t.startswith('✓')]
        assert len(ticked) == 1 and tr('Deep (slower, more witnesses)') in ticked[0]
        assert any(tr('A deep search cannot be interrupted once it has started.') in t
                   and '#e74c3c' in t for t in texts), 'the red desktop-only line'
        popup.more.linkActivated.emit('#')
        assert opened == ['letter-level-options'] and not popup.isVisible()
    finally:
        host.close()


def test_the_web_only_lines_stay_off_the_desktop():
    texts = doh.popup_html(oh.entry('search_mode'))
    assert not any(tr('how many letters in a word may change.') in t for t in texts)
    assert any(tr('The slider beside it: how many kinds of letter swap are tried, the most '
                  'common first. Higher finds more spellings, more slowly and with more noise.') in t
               for t in texts)


def test_the_item_follows_the_control_when_the_page_hides_it():
    """`_apply_passage_mode_ui` and `_set_passage_options_visible` hide the control itself; its
    name and "?" must not stay behind on the row."""
    host, combo, box, _ = _depth_row()
    try:
        combo.setVisible(False)
        assert box.isHidden()
        combo.setVisible(True)
        assert not box.isHidden() and box.isVisible()
    finally:
        host.close()


def test_a_control_hidden_before_it_is_wrapped_starts_hidden():
    host = QWidget()
    row = QHBoxLayout(host)
    spin = QSpinBox()
    spin.setVisible(False)
    box = doh.wrap(spin, 'chunk_size', None)
    row.addWidget(box)
    host.show()
    try:
        assert box.isHidden() and not box.isWindow() and box.parentWidget() is host
        spin.setVisible(True)
        assert box.isVisible()
    finally:
        host.close()


def test_a_greyed_control_keeps_its_help():
    host, combo, box, _ = _depth_row()
    try:
        combo.setEnabled(False)
        assert box.help_button.isEnabled()
    finally:
        host.close()
