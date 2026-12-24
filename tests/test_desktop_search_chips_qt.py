# -*- coding: utf-8 -*-
"""The desktop Search tab's chips (desktop/search_chips.py): one for each thing left out, and one for
each step of a search within results; a press takes it away, and an "&" in it is shown.
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtWidgets import QAbstractButton, QApplication, QLabel  # noqa: E402

from desktop import search_chips as chips  # noqa: E402
from desktop.widgets import ElidingChip  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _buttons(row):
    return [b for b in row.findChildren(QAbstractButton) if not b.isHidden()]


def _said(button):
    """What the button reads, without the mark that takes a chip away."""
    return button.text().replace('&&', '&').removesuffix(ElidingChip.MARK)


def test_a_chip_for_each_source_left_out(search_tab, monkeypatch):  # noqa: F811
    w, _panel = search_tab
    removed = []
    monkeypatch.setattr(w, '_remove_exclusion_source', lambda sid, tab: removed.append((sid, tab)), raising=False)
    w.exclusion_sources = [SimpleNamespace(label='A & B', sys_ids={'1', '2'}, unresolved=[], source_id='a'),
                           SimpleNamespace(label='typed', sys_ids=set(), unresolved=['x'], source_id='b')]
    row = w.lbl_main_exclude_status
    row.setText('3 left out')
    assert row.text() == '3 left out' and not row.isHidden()
    first, second = _buttons(row)
    assert _said(first) == tr("Excluding: {} ({})").format('A & B', 2)
    assert _said(second) == tr("Excluding: {} ({})").format('typed', 1)
    second.click()
    assert removed == [('b', 'search')]
    row.setText('')
    assert row.isHidden() and not _buttons(row)


def test_a_chip_for_each_step_and_the_last_ones_count(search_tab, monkeypatch):  # noqa: F811
    w, _panel = search_tab
    removed = []
    monkeypatch.setattr(w, '_remove_refinement_step', removed.append, raising=False)
    step = lambda query, n: SimpleNamespace(query=query, mode='exact', display_label=query, result_count=n,  # noqa: E731
                                            result_count_capped=False)
    w.refinement_chain, w._refinement_stale = [step('one', 200), step('two', 14)], False
    chips.show_steps(w)
    strip = w.refinement_strip
    said = [x.text() for x in strip.findChildren(QLabel) if not x.isHidden()]
    assert any(x.startswith('14 ') for x in said), said           # a bare number says nothing
    named = {_said(b): b for b in _buttons(strip)}
    named['one'].click()
    assert removed == [0]
    assert tr('Only results with all terms') in named and tr('Clear all') in named
    w.refinement_chain = []
    chips.show_steps(w)
    assert strip.isHidden()
