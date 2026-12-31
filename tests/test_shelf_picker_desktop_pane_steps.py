# -*- coding: utf-8 -*-
"""The desktop shelf picker's details pane: the arrows on the two sides of the shelfmark go to the list's
previous / next one, chosen as a click chooses it, and past the list's ends along the shelf. The real dialog
on the fixture tree (as tests/test_shelf_picker_desktop_quicklook.py).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt

import desktop.widgets.shelfmark_tree_picker as picker
from tests.shelfmark_tree_fixture import SYS
from tests.test_shelf_picker_desktop_quicklook import _isolated_profile, svc  # noqa: F401 -- fixtures
from tests.test_shelf_picker_desktop_round4 import _click_item, _close, _open, _switch_picker, _wait
from tests.test_shelf_picker_desktop_round5 import _focus

pytestmark = pytest.mark.gui


def test_the_arrows_choose_the_list_s_next_and_previous(svc):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        pane = dialog.details
        assert not pane.head.isVisibleTo(dialog)                     # no shelfmark, no arrows
        _click_item(dialog, SYS["as2"][0])
        assert pane.head.isVisibleTo(dialog)
        pane.leaf_next.click()
        pane.leaf_next.click()
        assert pane.leaf.sys_id == SYS["as2"][2]
        pane.leaf_prev.click()
        assert pane.leaf.sys_id == SYS["as2"][1]
        assert dialog._chosen_leaf.id == pane.leaf.id                # Open takes the one the pane shows
        assert dialog.leaf_panel.current_leaf().id == pane.leaf.id
    finally:
        _close(dialog)


def test_past_the_list_s_end_the_picker_goes_on_along_the_shelf_and_back(svc):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        pane, last = dialog.details, dialog.listed_leaves()[-1]
        _click_item(dialog, last.sys_id)
        after = svc.neighbours(last.id)[1]
        assert all(lf.id != after.id for lf in dialog.listed_leaves())
        pane.leaf_next.setFocus()
        pane.leaf_next.click()
        assert _wait(lambda: pane.leaf is not None and pane.leaf.id == after.id)
        assert dialog._chosen_leaf.id == after.id and dialog.leaf_panel.current_leaf().id == after.id
        assert _focus() is pane.leaf_next                            # pressed from the keyboard: it keeps it
        pane.leaf_prev.click()
        assert _wait(lambda: pane.leaf is not None and pane.leaf.id == last.id)
        assert dialog._chosen_leaf.id == last.id
    finally:
        _close(dialog)


def test_at_the_library_s_end_it_stays_and_says_so(svc, monkeypatch):  # noqa: F811
    said = []
    monkeypatch.setattr(picker.QToolTip, "showText", lambda _at, text, *_a: said.append(text))
    dialog = _open(svc, start="vol:100")
    try:
        _click_item(dialog, SYS["as2"][0])
        shown = dialog.details.leaf
        monkeypatch.setattr(svc, "neighbours", lambda _id: (None, None))
        monkeypatch.setattr(dialog, "listed_leaves", lambda: [shown])
        dialog.details.leaf_next.click()
        assert _wait(lambda: said == ["At the end of the shelf"])
        dialog.details.leaf_prev.click()
        assert _wait(lambda: said[1:] == ["At the start of the shelf"])
        assert dialog.details.leaf.id == shown.id
    finally:
        _close(dialog)


def test_several_at_once_a_step_shows_and_never_ticks(svc):  # noqa: F811
    dialog = _switch_picker(svc)
    try:
        _click_item(dialog, SYS["as2"][0])
        dialog.switch.setChecked(True)
        assert _wait(lambda: dialog.multi and dialog.details.leaf is not None)
        before = dialog.chosen().to_dict()
        dialog.details.leaf_next.click()
        assert dialog.details.leaf.sys_id == SYS["as2"][1]
        assert dialog.leaf_panel.current_leaf().sys_id == SYS["as2"][1]
        assert dialog.chosen().to_dict() == before
        dialog.switch.setChecked(False)                              # one at a time again: the one shown
        assert dialog._chosen_leaf.sys_id == SYS["as2"][1]
    finally:
        _close(dialog)


def test_in_hebrew_the_arrows_point_the_other_way(svc):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        dialog.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        _click_item(dialog, SYS["as2"][0])
        assert dialog.details.leaf_prev.arrowType() == Qt.ArrowType.RightArrow
        assert dialog.details.leaf_next.arrowType() == Qt.ArrowType.LeftArrow
    finally:
        _close(dialog)
