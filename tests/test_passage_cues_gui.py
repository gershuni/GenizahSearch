# -*- coding: utf-8 -*-
"""The marked-words checkbox and the text box's placeholder in Composition
Search, on real widgets (desktop/passage_cues_view.py::add_filter / absorb /
only / set_placeholder).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from PyQt6.QtWidgets import QApplication, QHBoxLayout, QPlainTextEdit, QWidget

from desktop import passage_cues_view as pcv
from genizah_core import tr

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _win():
    host = QWidget()
    row = QHBoxLayout(host)
    calls = []
    win = SimpleNamespace(_apply_comp_tree_filters=lambda: calls.append(1),
                          comp_stage_added=[], comp_stage_evidence=[])
    pcv.add_filter(win, row)
    assert row.count() == 1, 'the checkbox alone: the help is in the text box'
    host.show()
    return win, host, calls


def _row(words=None):
    row = {'raw_header': 'x_P1', 'score': 40}
    if words is not None:
        row['cue_hits'] = [{'cue': w} for w in words]
    return row


def test_the_checkbox_appears_only_after_a_search_with_marked_words():
    win, host, calls = _win()
    try:
        assert win.chk_comp_cues.text() == tr(pcv.FILTER_LABEL)
        assert win.chk_comp_cues.isHidden()
        assert not pcv.only(win)

        pcv.absorb(win, [_row()], [])                        # no marks in the text
        assert win.chk_comp_cues.isHidden() and not pcv.only(win)

        pcv.absorb(win, [{'pages': [_row([])]}], [_row(['x'])])
        assert not win.chk_comp_cues.isHidden()
        assert not pcv.only(win), 'off until ticked'

        win.chk_comp_cues.setChecked(True)
        assert pcv.only(win) and calls == [1], 'ticking re-runs the view filter'

        pcv.absorb(win, [_row([])], [])                      # the next search
        assert not win.chk_comp_cues.isChecked() and calls == [1], 'unticked, quietly'
        pcv.absorb(win, [_row()], [])
        win.chk_comp_cues.blockSignals(True)
        win.chk_comp_cues.setChecked(True)
        win.chk_comp_cues.blockSignals(False)
        assert not pcv.only(win), 'a hidden checkbox filters nothing'
    finally:
        host.close()


def test_rows_of_the_very_short_groups_count_too():
    win, host, _calls = _win()
    try:
        win.comp_stage_added = [{'pages': [_row(['x'])]}]
        pcv.absorb(win, [], [])
        assert not win.chk_comp_cues.isHidden()
        win.comp_stage_added = []
        pcv.absorb(win, [], [])
        assert win.chk_comp_cues.isHidden()
        win.comp_stage_filtered = [{'pages': [_row(['x'])]}]
        pcv.absorb(win, [], [])
        assert not win.chk_comp_cues.isHidden(), 'the filtered group counts too'
    finally:
        host.close()


def test_the_text_box_says_how_to_mark_a_word_in_letter_level_mode():
    box = QPlainTextEdit()
    win = SimpleNamespace(comp_text_area=box)
    pcv.set_placeholder(win, True)
    assert box.placeholderText() == tr('Paste source text...') + '\n\n' + tr(pcv.HINT)
    pcv.set_placeholder(win, False)
    assert box.placeholderText() == tr('Paste source text...')
    pcv.set_placeholder(SimpleNamespace(), True)              # no box yet: nothing to do
