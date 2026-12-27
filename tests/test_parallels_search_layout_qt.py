# -*- coding: utf-8 -*-
"""Parallels Search on real widgets: the Search button beside the text, and
"Search again with the results" under the results only when it means something.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtGui import QColor  # noqa: E402
from PyQt6.QtWidgets import (  # noqa: E402
    QApplication, QMainWindow, QPushButton, QTabWidget, QTreeWidgetItem, QWidget)

import genizah_app  # noqa: E402
from desktop import parallels_tab, theme  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_box_style_qt import (  # noqa: E402
    DARK, HALF, LIGHT, OFF, ON, _contrast, _pixels, program_in)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _window():
    """The real Parallels Search tab on a bare window: `__new__` plus the few
    attributes `__init__` gives the tab, rather than `GenizahGUI()`, which pulls
    in the index, the sidecars and every other tab."""
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w.comp_main, w.comp_filtered_main, w.comp_known = [], [], []
    w.comp_appendix, w.comp_filtered_appendix = {}, {}
    w.is_comp_running = False
    w._pause_comp = genizah_app._PauseCtx()
    w._pause_search = genizah_app._PauseCtx()
    for i, name in enumerate(('library', 'shelfmark', 'title', 'sysid', 'context',
                              'ms_context', 'printed', 'src', 'witnesses'), 1):
        setattr(w, 'comp_col_' + name, i)
    w.comp_filters = {}
    w._comp_view_groups = []
    w._local_filter_state_composition = 'all'
    w.composition_tab = w.create_composition_tab()
    w.setCentralWidget(w.composition_tab)
    return w


def _set_method(w, method):
    combo = w.comp_method_combo
    combo.blockSignals(True)
    combo.setCurrentIndex(combo.findData(method))
    combo.blockSignals(False)


def _with_results(w, ticked=()):
    w.comp_main = [{'uid': 'page-1'}]
    w._collect_checked_comp_page_uids = lambda: list(ticked)


def _layout_widgets(layout):
    items = (layout.itemAt(i) for i in range(layout.count()))
    return [it.widget() for it in items if it.widget() is not None]


@pytest.fixture
def win():
    w = _window()
    yield w
    w.close()
    w.deleteLater()


def test_the_run_button_reads_search_and_keeps_its_bold(win):
    """Its look, bold included, is the main action's (desktop/theme.py)."""
    assert win.btn_comp_run.text() == tr("Search")
    assert theme.role_of(win.btn_comp_run) == theme.PRIMARY_ROLE
    win.btn_comp_run.ensurePolished()
    assert win.btn_comp_run.font().bold()


def test_search_new_and_the_corpus_choice_sit_at_the_end_of_the_method_row(win):
    """Beside the text, in one place: in the wrapping options row the button
    landed wherever the row happened to break."""
    row = _layout_widgets(win._comp_method_row)
    assert row[-4:] == [win.comp_corpus_scope_combo, win.btn_comp_run,
                        win.btn_comp_pause, win.btn_reset_comp]
    for w in (win.btn_comp_run, win.btn_reset_comp, win.comp_corpus_scope_combo,
              win.btn_comp_recursive):
        assert not win.comp_options_row.isAncestorOf(w)
    # Lab Mode stays with the options.
    assert win.comp_options_row.isAncestorOf(win.btn_lab_mode_toggle_comp)


def test_search_again_is_a_link_beside_add_to_list_and_hidden_without_results(win):
    assert win.btn_comp_recursive.isFlat()
    assert win.btn_comp_recursive.parentWidget() is win.btn_comp_add_to_list.parentWidget()
    assert win.btn_comp_recursive.isHidden()


def test_with_results_in_a_chunk_search_the_link_offers_all_or_the_ticked(win):
    _set_method(win, 'chunk')
    _with_results(win)
    win._update_recursive_button_state()
    assert not win.btn_comp_recursive.isHidden()
    assert win.btn_comp_recursive.isEnabled()
    assert win.btn_comp_recursive.text() == tr("Search again with the results")

    _with_results(win, ticked=['page-1'])
    win._update_recursive_button_state()
    assert win.btn_comp_recursive.text() == tr("Search again with the ticked results")


def test_while_a_search_runs_the_link_stays_but_cannot_be_pressed(win):
    _set_method(win, 'chunk')
    _with_results(win)
    win.is_comp_running = True
    win._update_recursive_button_state()
    assert not win.btn_comp_recursive.isHidden()
    assert not win.btn_comp_recursive.isEnabled()


def test_letter_level_never_shows_the_link(win):
    """The Witnesses window's "Run auto-expand now" does that job there,
    under its one name."""
    _with_results(win, ticked=['page-1'])
    _set_method(win, 'passage')
    win._update_recursive_button_state()
    assert win.btn_comp_recursive.isHidden()
    assert parallels_tab.context_actions(win, None) == []


def test_switching_method_hides_a_link_shown_for_a_chunk_search(win):
    _set_method(win, 'chunk')
    _with_results(win)
    win._update_recursive_button_state()
    assert not win.btn_comp_recursive.isHidden()
    _set_method(win, 'passage')
    win._apply_passage_mode_ui(True)
    assert win.btn_comp_recursive.isHidden()


def test_new_hides_the_link_with_the_results(win):
    _set_method(win, 'chunk')
    _with_results(win)
    win._update_recursive_button_state()
    win.comp_main = []
    win._update_recursive_button_state()
    assert win.btn_comp_recursive.isHidden()


def test_right_click_offers_open_and_search_again_with_the_ticked_results(win):
    _set_method(win, 'chunk')
    row = QTreeWidgetItem(win.comp_tree, ['0.9'])
    row.setData(0, Qt.ItemDataRole.UserRole, {'uid': 'page-1', 'type': 'page'})
    caption = QTreeWidgetItem(win.comp_tree, ['Main Results'])

    _with_results(win)                                  # nothing ticked
    assert [label for label, _ in parallels_tab.context_actions(win, row)] == [tr("Open")]
    assert parallels_tab.context_actions(win, caption) == []     # a group caption

    _with_results(win, ticked=['page-1'])
    labels = [label for label, _ in parallels_tab.context_actions(win, row)]
    assert labels == [tr("Open"), tr("Search again with the ticked results")]
    _, again = parallels_tab.context_actions(win, caption)[0]
    assert again == win.run_recursive_composition


def test_the_tree_opens_its_menu_on_right_click(win):
    assert win.comp_tree.contextMenuPolicy() == Qt.ContextMenuPolicy.CustomContextMenu


def test_the_former_name_goes_under_the_hover_it_does_not_replace_it():
    """`GenizahGUI.__init__` gives each tab the hover "<name> (Ctrl+N)" and then, building the side
    menu, calls `note_former_name`. The tab's hover kept only "Formerly Composition Search": the
    tab's own name and key were gone, while the side menu's button kept both."""
    tabs = QTabWidget()
    tabs.addTab(QWidget(), tr("Parallels Search"))
    tabs.setTabToolTip(0, f"{tr('Parallels Search')} (Ctrl+2)")
    button = QPushButton(tr("Parallels Search"))
    button.setToolTip(f"{tr('Parallels Search')} (Ctrl+2)")

    parallels_tab.note_former_name(button, tabs, 0)

    expected = f"{tr('Parallels Search')} (Ctrl+2)\n{tr('Formerly Composition Search')}"
    assert tabs.tabToolTip(0) == expected
    assert button.toolTip() == expected


def test_without_a_hover_the_former_name_is_the_whole_hover():
    tabs = QTabWidget()
    tabs.addTab(QWidget(), tr("Parallels Search"))
    button = QPushButton(tr("Parallels Search"))

    parallels_tab.note_former_name(button, tabs, 0)

    assert tabs.tabToolTip(0) == tr("Formerly Composition Search")
    assert button.toolTip() == tr("Formerly Composition Search")


@pytest.mark.parametrize("colours", [LIGHT, DARK], ids=["light", "dark"])
def test_a_ticked_result_does_not_look_like_an_unticked_one(colours):
    """The ticks decide what "Search again" and the exports take. The list had boxes of its own, whose
    tick was a wash of white: nothing to see on a light window, a grey square on a dark one."""
    with program_in(colours):
        w = _window()
        w.comp_tree_updating = True              # only the drawing is tried here
        row = QTreeWidgetItem(w.comp_tree, [''])
        row.setFlags(row.flags() | Qt.ItemFlag.ItemIsUserCheckable)
        w.resize(1200, 800)
        pictures = {}
        for state in (OFF, ON, HALF):
            row.setCheckState(0, state)
            picture = w.comp_tree.viewport().grab(w.comp_tree.visualItemRect(row)).toImage()
            assert QColor(picture.pixel(100, 5)).name() == colours["Base"]
            pictures[state] = _pixels(picture)
        w.close()
        w.deleteLater()
    for one, other, least in ((OFF, ON, 4.5), (OFF, HALF, 3), (HALF, ON, 3)):
        most = max(_contrast(a, b) for a, b in zip(pictures[one], pictures[other]))
        assert most >= least, f"{one.name} against {other.name}: {most:.2f}:1"
