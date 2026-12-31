# -*- coding: utf-8 -*-
"""Two joined manuscripts shown by one shelfmark: the desktop's Joins menus and the Reading Desk keep them apart by
their records (``shared/joins_manager.py::records_by_name``).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402
from unittest.mock import MagicMock  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMenu, QPushButton  # noqa: E402

import desktop.result_dialog as rd  # noqa: E402
import genizah_app  # noqa: E402
from genizah_core import tr  # noqa: E402
from shared.joins_manager import JoinsManager, next_record, records_by_name  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
# The catalogue's own (libraries.csv, 2026-12-30): JTS Ms. 1138, "Ms. 636" before, and another library's Ms. 1138.
JTS, OTHER, THIRD = "990001013650205171", "990053940890205171", "990000000020205171"
NAMES = {JTS: "Ms. 1138", OTHER: "Ms. 1138", THIRD: "T-S 12.1"}
TITLES = {JTS: "Bible", OTHER: "Letter", THIRD: "Poem"}


@pytest.fixture()
def joins(tmp_path, monkeypatch):
    """Both of the one number are joined, and one of them to a third."""
    monkeypatch.setattr(JoinsManager, "JOINS_FILE", str(tmp_path / "joins_cache.pkl"))
    manager = JoinsManager()
    for join_id, (a, b) in enumerate([(JTS, OTHER), (OTHER, THIRD)], 1):
        row = {"id": join_id, "fragment_a": NAMES[a], "document_id_a": a, "fragment_b": NAMES[b], "document_id_b": b}
        manager.data["joins"][join_id] = row
        manager._index_join(row)
    return manager


@pytest.fixture()
def host(joins, monkeypatch):
    """The main window, as far as Browse's joins need it."""
    from shared import document_service, fjms_service
    monkeypatch.setattr(document_service, "get_document_for_fragment", lambda _sid: None)
    monkeypatch.setattr(fjms_service, "get_fjms_service", lambda: SimpleNamespace(is_available=lambda: False))
    window = SimpleNamespace(
        joins_mgr=joins, joins_menu=QMenu(), btn_b_joins=QPushButton(), current_browse_sid=JTS, _shelf_to_sys={},
        meta_mgr=SimpleNamespace(get_meta_for_id=lambda sid: (NAMES[sid], TITLES[sid])), opened=[], desk=[],
        _browse_view_joins=lambda: None, _browse_open_joins_in_reading_desk=lambda: None)
    window._navigate_to_joined_fragment = lambda *asked: window.opened.append(asked)
    window._browse_enter_reading_desk = lambda fragments, pgpid=None: window.desk.extend(fragments)
    return window


def _fragments(menu):
    return {a.text(): a for a in menu.actions() if a.text().startswith(("\u2022", "\u2192"))}


def _expected():
    return {f"\u2022 Ms. 1138 - Bible ({tr('current')})", f"\u2192 Ms. 1138 - Letter ({tr('direct')})",
            "\u2192 T-S 12.1 - Poem"}


def test_the_store_names_both_records(joins):
    found = joins.get_connected_fragments_by_id(JTS)
    named = records_by_name(found["fragment_details"])
    assert {name: sorted(ids) for name, ids in named.items()} == {"MS. 1138": sorted((JTS, OTHER)), "T-S 12.1": [THIRD]}
    assert sorted(next_record(named, name) for name in found["fragments"]) == sorted((JTS, OTHER, THIRD))
    assert next_record(named, "Ms. 7") is None


def test_browses_menu_marks_one_as_the_current_and_opens_the_other_by_its_record(host):
    genizah_app.GenizahGUI._update_joins_dropdown(host)
    lines = _fragments(host.joins_menu)
    assert set(lines) == _expected()
    assert [line.isEnabled() for text, line in lines.items() if tr("current") in text] == [False]
    next(line for text, line in lines.items() if "Letter" in text).trigger()
    assert host.opened == [("Ms. 1138", OTHER)]


def test_a_join_without_its_record_is_marked_by_its_name(host):
    row = {"id": 1, "fragment_a": "Ms. 1138", "document_id_a": None, "fragment_b": "T-S 12.1", "document_id_b": THIRD}
    host.joins_mgr.data["joins"] = {1: row}
    host.joins_mgr.data["by_document_id"] = {}
    host.joins_mgr._index_join(row)
    genizah_app.GenizahGUI._update_joins_dropdown(host)
    assert [text for text in _fragments(host.joins_menu) if tr("current") in text] == [f"\u2022 Ms. 1138 ({tr('current')})"]


def test_browse_opens_the_record_and_not_the_shelfmark():
    window = MagicMock()
    genizah_app.GenizahGUI._navigate_to_joined_fragment(window, "Ms. 1138", OTHER)
    window.browse_sys_input.setText.assert_called_once_with(OTHER)
    window._set_last_browse_field.assert_called_once_with("sys")
    window = MagicMock()
    genizah_app.GenizahGUI._navigate_to_joined_fragment(window, "Ms. 1138")
    window.browse_sys_input.setText.assert_not_called()
    window._set_last_browse_field.assert_called_once_with("shelf")


def test_the_reading_desk_gets_both(host):
    genizah_app.GenizahGUI._browse_open_joins_in_reading_desk(host)
    assert sorted((f["sys_id"], f["shelfmark"]) for f in host.desk) == sorted(NAMES.items())
    assert [f["sequence_order"] for f in host.desk] == [0, 1, 2]


def test_the_viewers_menu_does_the_same(joins, monkeypatch):
    monkeypatch.setattr(rd, "load_app_config", dict)
    monkeypatch.setattr(rd.ResultDialog, "load_result_by_index", lambda self, i: None)
    meta = MagicMock(nli_cache={})
    meta.get_meta_for_id.side_effect = lambda sid: (NAMES[sid], TITLES[sid])
    app = MagicMock(joins_mgr=joins, meta_mgr=meta, _shelf_to_sys={})
    searcher = MagicMock()
    searcher.get_browse_page.return_value = None                        # asked for, and no further
    monkeypatch.setattr(rd.QMessageBox, "warning", lambda *_a: None)
    dlg = rd.ResultDialog(app, [{}], 0, meta, searcher)
    try:
        dlg.current_sys_id = JTS
        dlg.lbl_shelf.setText("Ms. 1138")
        dlg._rd_update_joins_menu()
        lines = _fragments(dlg.rd_joins_menu)
        assert set(lines) == _expected()
        next(line for text, line in lines.items() if "Letter" in text).trigger()
        assert searcher.get_browse_page.call_args.args[0] == OTHER
    finally:
        dlg.close()
        dlg.deleteLater()
