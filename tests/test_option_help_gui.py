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


def _mode_list(catalog: bool):
    """The Search tab's mode list as genizah_app.py builds it (rows, values, "?")."""
    from desktop.catalog_search import MODE_INDEX_CATALOG, MODE_INDEX_TITLE, MODE_VALUES, ModeCombo
    host = QWidget()
    row = QHBoxLayout(host)
    combo = ModeCombo()
    combo.addItems([tr("Exact (=)"), tr("Variants (?)"), tr("Responsa (R)"), tr("Fuzzy (~)"),
                    tr("Regex (/)"), tr("Title ($)"), tr("Shelfmark (#)"), tr("PGP Tags")])
    if catalog:
        combo.addItem(tr("Catalog") + " (%)")
        combo.show_after(MODE_INDEX_CATALOG, MODE_INDEX_TITLE)
    for i in range(combo.count()):
        combo.setItemData(i, MODE_VALUES[i])
    opened = []
    box = doh.wrap(combo, 'search_tab_mode', opened.append)
    row.addWidget(box)
    host.show()
    return host, combo, box, opened


def _labels_in(texts):
    labels = [tr(ln.label) for ln in oh.entry('search_tab_mode').lines if ln.label]
    return [next(lbl for lbl in labels if f'<b>{lbl}:</b>' in t) for t in texts
            if any(f'<b>{lbl}:</b>' in t for lbl in labels)]


def test_the_mode_list_popup_follows_the_list_and_ticks_the_mode():
    from desktop.catalog_search import MODE_INDEX_CATALOG
    host, combo, box, opened = _mode_list(catalog=True)
    try:
        combo.setCurrentIndex(MODE_INDEX_CATALOG)
        popup = box.help_button.open_popup()
        texts = _popup_texts(popup)
        assert _labels_in(texts) == [tr(s) for s in (
            'Exact (=)', 'Variants (?)', 'Responsa (R)', 'Fuzzy (~)', 'Regex (/)', 'Title ($)',
            'Catalog (%)', 'Shelfmark (#)', 'PGP Tags')], 'the rows in the order the list shows them'
        ticked = [t for t in texts if t.startswith('✓')]
        assert len(ticked) == 1 and tr('Catalog (%)') in ticked[0]
        popup.more.linkActivated.emit('#')
        assert opened == ['search-modes']
    finally:
        host.close()


def test_the_mode_list_without_the_catalogue_does_not_describe_it():
    host, combo, box, _ = _mode_list(catalog=False)
    try:
        combo.setCurrentIndex(1)
        texts = _popup_texts(box.help_button.open_popup())
        assert tr('Catalog (%)') not in ' '.join(texts)
        ticked = [t for t in texts if t.startswith('✓')]
        assert len(ticked) == 1 and tr('Variants (?)') in ticked[0]
    finally:
        host.close()


def test_each_mode_item_has_its_own_line_and_the_list_the_lead():
    from desktop.catalog_search import MODE_INDEX_CATALOG
    host, combo, _, _ = _mode_list(catalog=True)
    try:
        assert combo.toolTip() == tr(oh.entry('search_tab_mode').lead)
        assert combo.itemData(MODE_INDEX_CATALOG, Qt.ItemDataRole.ToolTipRole) == tr(
            'The catalogue records about the manuscripts, in Hebrew and English; one result per '
            'manuscript.')
        assert combo.itemData(6, Qt.ItemDataRole.ToolTipRole) == tr('Manuscripts by their shelfmark.')
        assert combo.currentIndex() == 0 and combo.currentData() == 'exact'
    finally:
        host.close()


def test_a_greyed_control_keeps_its_help():
    host, combo, box, _ = _depth_row()
    try:
        combo.setEnabled(False)
        assert box.help_button.isEnabled()
    finally:
        host.close()
