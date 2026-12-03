# -*- coding: utf-8 -*-
"""The two groups of "Also very short passages" in the Composition Search
tree, on real widgets (desktop/passage_staged.py::add_groups).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
Titles are compared with tr(), never with literal text, so the test holds in
either UI language.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QTreeWidget, QTreeWidgetItem

from desktop import comp_view_filter as cvf
from desktop import passage_staged as ps
from genizah_core import tr

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _win(added, evidence, filtered=(), evidence_filtered=()):
    return SimpleNamespace(
        comp_tree=QTreeWidget(), comp_stage_added=added, comp_stage_evidence=evidence,
        comp_stage_filtered=list(filtered), comp_stage_evidence_filtered=list(evidence_filtered),
        _sort_comp_items=lambda items: sorted(items, key=lambda i: i['sys_id']),
        _comp_view_groups=[])


def test_both_groups_are_drawn_collapsed_after_the_others_with_counts():
    win = _win([{'sys_id': 'b'}, {'sys_id': 'a'}], [{'sys_id': 'c'}])
    nodes, checkable = [], []
    try:
        ps.add_groups(win, lambda root, item: nodes.append((root.text(0), item['sys_id'])),
                      checkable.append)
        tree = win.comp_tree
        assert tree.topLevelItemCount() == 2
        added, evidence = tree.topLevelItem(0), tree.topLevelItem(1)
        assert added.text(0) == f"{tr('Found only in very short passages')} (2)"
        assert evidence.text(0) == (
            f"{tr('Further very short passages, in manuscripts listed above')} (1)")
        assert [r.data(0, Qt.ItemDataRole.UserRole + 100) for r in (added, evidence)] == [
            ps.ROOT_ADDED, ps.ROOT_EVIDENCE]
        assert not added.isExpanded() and not evidence.isExpanded()
        assert checkable == [added, evidence]
        assert [sid for _title, sid in nodes] == ['a', 'b', 'c'], 'sorted as the window sorts'
        assert [g.category for g in win._comp_view_groups] == [
            cvf.CATEGORY_STAGE_ADDED, cvf.CATEGORY_STAGE_EVIDENCE]
    finally:
        win.comp_tree.deleteLater()


def test_a_filtered_manuscript_only_the_second_search_found_has_its_own_group():
    """Not among the additions the progress line counts: a group of its own
    between them and the further passages, in the Filtered group's amber,
    its viewer entries marked filtered."""
    win = _win([{'sys_id': 'a'}], [{'sys_id': 'c'}], filtered=[{'sys_id': 'f'}])
    nodes = []
    try:
        ps.add_groups(win, lambda root, item: nodes.append((root.text(0), item['sys_id'])),
                      lambda root: None)
        tree = win.comp_tree
        roots = [tree.topLevelItem(i) for i in range(tree.topLevelItemCount())]
        assert [r.data(0, Qt.ItemDataRole.UserRole + 100) for r in roots] == [
            ps.ROOT_ADDED, ps.ROOT_ADDED_FILTERED, ps.ROOT_EVIDENCE]
        assert roots[0].text(0) == f"{tr('Found only in very short passages')} (1)"
        assert roots[1].text(0) == (
            f"{tr('Found only in very short passages')} — {tr('Filtered')} (1)")
        assert roots[1].foreground(0).color().name() == '#f39c12'
        assert ('f' not in [sid for title, sid in nodes if title == roots[0].text(0)])
        assert [(g.category, g.subgroup) for g in win._comp_view_groups] == [
            (cvf.CATEGORY_STAGE_ADDED, None), (cvf.CATEGORY_STAGE_ADDED, tr('Filtered')),
            (cvf.CATEGORY_STAGE_EVIDENCE, None)]
    finally:
        win.comp_tree.deleteLater()


def test_further_pages_the_second_search_filtered_have_their_own_group():
    """A quoted text or duplicate photograph among the further pages in
    listed manuscripts: a group of its own after theirs, in amber, its viewer
    entries in the evidence category's Filtered subgroup."""
    win = _win([], [{'sys_id': 'c'}], evidence_filtered=[{'sys_id': 'q'}])
    nodes = []
    try:
        ps.add_groups(win, lambda root, item: nodes.append((root.text(0), item['sys_id'])),
                      lambda root: None)
        tree = win.comp_tree
        roots = [tree.topLevelItem(i) for i in range(tree.topLevelItemCount())]
        assert [r.data(0, Qt.ItemDataRole.UserRole + 100) for r in roots] == [
            ps.ROOT_EVIDENCE, ps.ROOT_EVIDENCE_FILTERED]
        further = tr('Further very short passages, in manuscripts listed above')
        assert roots[1].text(0) == f"{further} — {tr('Filtered')} (1)"
        assert roots[1].foreground(0).color().name() == '#f39c12'
        assert nodes == [(roots[0].text(0), 'c'), (roots[1].text(0), 'q')]
        assert [(g.category, g.subgroup) for g in win._comp_view_groups] == [
            (cvf.CATEGORY_STAGE_EVIDENCE, None), (cvf.CATEGORY_STAGE_EVIDENCE, tr('Filtered'))]
    finally:
        win.comp_tree.deleteLater()


def test_an_empty_group_is_not_drawn():
    win = _win([], [{'sys_id': 'c'}])
    try:
        ps.add_groups(win, lambda root, item: None, lambda root: None)
        assert win.comp_tree.topLevelItemCount() == 1
        assert win.comp_tree.topLevelItem(0).data(
            0, Qt.ItemDataRole.UserRole + 100) == ps.ROOT_EVIDENCE
    finally:
        win.comp_tree.deleteLater()


def test_an_export_of_ticked_rows_takes_the_rows_ticked_in_each_group():
    """Ticked rows under the two groups go to the export under their own
    group; rows under the window's other groups are not theirs."""
    from types import MethodType

    from genizah_app import GenizahGUI
    tree = QTreeWidget()
    win = SimpleNamespace(comp_tree=tree)
    win._checked_items_under = MethodType(GenizahGUI._checked_items_under, win)
    try:
        def group(key, rows):
            root = QTreeWidgetItem(tree, [key])
            root.setData(0, Qt.ItemDataRole.UserRole + 100, key)
            for sid, ticked in rows:
                node = QTreeWidgetItem(root, [sid])
                node.setData(0, Qt.ItemDataRole.UserRole, {'sys_id': sid, 'pages': []})
                node.setCheckState(0, Qt.CheckState.Checked if ticked else Qt.CheckState.Unchecked)
        group('ROOT_MAIN', [('m', True)])
        group(ps.ROOT_ADDED, [('a1', True), ('a2', False)])
        group(ps.ROOT_ADDED_FILTERED, [('f1', True)])
        group(ps.ROOT_EVIDENCE, [('e1', False)])
        group(ps.ROOT_EVIDENCE_FILTERED, [('q1', True), ('q2', False)])
        ((t_added, added), (t_filt, filt), (t_further, further),
         (t_further_filt, further_filt)) = ps.export_groups(win, True)
        assert (t_added, t_further) == ps._titles() and t_filt == ps._filtered_title()
        assert t_further_filt == ps._filtered_title(ps._titles()[1])
        assert [i['sys_id'] for i in added] == ['a1'] and further == []
        assert [i['sys_id'] for i in filt] == ['f1']
        assert [i['sys_id'] for i in further_filt] == ['q1']
    finally:
        tree.deleteLater()


def test_an_export_of_everything_takes_the_groups_less_excluded_manuscripts():
    win = SimpleNamespace(
        comp_stage_added=[{'sys_id': 'a1'}, {'sys_id': 'x'}], comp_stage_evidence=[{'sys_id': 'e1'}],
        comp_stage_filtered=[{'sys_id': 'f1'}, {'sys_id': 'x'}],
        comp_stage_evidence_filtered=[{'sys_id': 'q1'}, {'sys_id': 'x'}],
        _apply_manual_exclusions=lambda main, appx: (
            [i for i in main if i['sys_id'] != 'x'], appx, []))
    (_t1, added), (t_filt, filt), (_t2, further), (_t3, further_filt) = ps.export_groups(win, False)
    assert [i['sys_id'] for i in added] == ['a1']
    assert t_filt == ps._filtered_title() and [i['sys_id'] for i in filt] == ['f1']
    assert [i['sys_id'] for i in further] == ['e1']
    assert [i['sys_id'] for i in further_filt] == ['q1']
