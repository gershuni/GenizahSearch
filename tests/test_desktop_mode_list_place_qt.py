# -*- coding: utf-8 -*-
"""The desktop Search tab's rows (desktop/search_bars.py): the mode list keeps its place and its
width in every mode, each line holds what belongs together, and nothing is cut off at any text size.

The first line holds what is typed, the mode list, where to search, Search and New Search; the
second what is read and what is left in or out. PGP Tags has the first line alone, with Exclude
shelfmarks in the place of the list of where to search. The tab is built for real
(tests/test_exclusion_surfaces.py's search_tab fixture), in both directions.
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QPoint, Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop.browse_bars import Group  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

_BOTH = pytest.mark.parametrize('direction', [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])


def _settle():
    for _ in range(6):
        QApplication.processEvents()


@_BOTH
def test_the_mode_list_and_search_keep_their_place_in_every_mode(search_tab, direction):  # noqa: F811
    w, panel = search_tab
    panel.setLayoutDirection(direction)          # the panel's alone: its widgets inherit it
    for width in (1600, 1100):
        panel.resize(width, 600)
        places = {}
        for index in range(w.mode_combo.count()):     # the hidden Fuzzy and Regex rows too
            w.mode_combo.setCurrentIndex(index)
            _settle()
            places[index] = (w.mode_combo.mapTo(panel, QPoint(0, 0)).x(), w.mode_combo.width(),
                             w.search_btn_box.mapTo(panel, QPoint(0, 0)).x())
        assert len(set(places.values())) == 1, (width, places)
    names = [w.mode_combo.itemText(i) for i in range(w.mode_combo.count())]
    assert w.mode_combo.width() >= max(map(w.mode_combo.fontMetrics().horizontalAdvance, names))


def test_each_line_holds_what_belongs_together(search_tab):  # noqa: F811
    w, _panel = search_tab
    for name in ('query_input', 'tag_search_combo', 'mode_combo', 'corpus_scope_combo', 'search_btn_box',
                 'btn_reset_search'):
        assert w.search_row1_container.isAncestorOf(getattr(w, name)), name
    for name in ('sources_combo', 'gap_input', 'text_position_combo', 'catalog_sub_row', 'btn_pre_search_filters',
                 'exclude_input', 'btn_main_exclude', 'btn_query_builder', 'btn_lab_mode_toggle', 'chk_lab_deep'):
        assert w.search_row2.isAncestorOf(getattr(w, name)), name
    for name in ('refine_badge', 'filter_chip_bar', 'lbl_main_exclude_status'):    # what is on, below both
        assert w.search_card.isAncestorOf(getattr(w, name)), name
        assert not w.search_row1_container.isAncestorOf(getattr(w, name)), name


def test_the_word_before_the_box_says_what_is_typed(search_tab):  # noqa: F811
    w, _panel = search_tab
    said = {}
    for index in range(w.mode_combo.count()):
        w.mode_combo.setCurrentIndex(index)
        said[index] = w.query_label.text()
    assert (said[0], said[5], said[6], said[7]) == (tr("Words:"), tr("Title:"), tr("Shelfmark:"), tr("Tag:"))


def test_pgp_tags_has_one_line_with_exclude_shelfmarks_on_it(search_tab):  # noqa: F811
    w, panel = search_tab
    panel.resize(1600, 600)
    w.mode_combo.setCurrentIndex(w.MODE_PGP_TAGS)
    _settle()
    assert w.tag_search_combo.isVisible() and not w.query_input.isVisible()
    assert w.search_row2.isHidden() and w.btn_main_exclude.isVisible()
    assert w.search_scope_slot.isAncestorOf(w.btn_main_exclude) and not w.corpus_scope_combo.isVisible()
    w.mode_combo.setCurrentIndex(0)
    _settle()
    assert not w.search_row2.isHidden() and w.search_narrow.isAncestorOf(w.btn_main_exclude)
    assert w.corpus_scope_combo.isVisible() and w.btn_main_exclude.isVisible()


def _cut(card):
    """The card's shown groups that hold more than their size shows."""
    return [(type(g).__name__, g.geometry(), g.flow.heightForWidth(g.width())) for g in card.findChildren(Group)
            if g.isVisible() and g.height() < g.flow.heightForWidth(g.width())]


@_BOTH
def test_no_line_cuts_a_control_off_when_the_text_grows(search_tab, direction):  # noqa: F811
    """A line that did not hear that a group on it had grown kept it too narrow, and its last
    button wrapped below it, out of sight."""
    w, panel = search_tab
    panel.setLayoutDirection(direction)
    panel.resize(800, 520)
    _settle()
    font = panel.font()
    for step in range(1, 7):
        font.setPointSizeF(font.pointSizeF() + 1)
        panel.setFont(font)              # the panel's alone: other tests' windows are still about
        _settle()
        assert not _cut(w.search_card), step
        shown = w.search_btn_box.visibleRegion().boundingRect().size()
        assert shown == w.search_btn_box.size(), step
