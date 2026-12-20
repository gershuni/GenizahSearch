# -*- coding: utf-8 -*-
"""What stayed when the desktop's own Visual Similarity window was removed.

The window had no caller once Joins Lab's Visual Similarity switch took over its work, and it went
with the handlers only it called. One handler written beside them is still in use: Joins Lab's
Add to Puzzle runs through it. These tests run that path.

The window's cache went too: it asked the website for the look-alike data's version at each
start, and had no reader left.

GUI lane: importing ``genizah_app`` imports PyQt6.
"""
from __future__ import annotations

import os
from pathlib import Path
from types import MethodType, SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402

from genizah_app import GenizahGUI  # noqa: E402

pytestmark = pytest.mark.gui


class _Meta:
    def __init__(self, shelfmarks):
        self._shelfmarks = shelfmarks

    def get_meta_for_id(self, sys_id):
        return self._shelfmarks[sys_id], ""


def _host(meta_mgr):
    added = []
    host = SimpleNamespace(meta_mgr=meta_mgr, added=added,
                           add_to_puzzle=lambda sys_id, shelfmark: added.append((sys_id, shelfmark)))
    host._vs_add_to_puzzle = MethodType(GenizahGUI._vs_add_to_puzzle, host)
    return host


def test_joins_labs_add_to_puzzle_reaches_the_puzzle_with_the_shelfmark():
    host = _host(_Meta({"990000412345": "T-S 12.123"}))
    GenizahGUI.open_anchor_in_puzzle(host, "990000412345")
    assert host.added == [("990000412345", "T-S 12.123")]


def test_add_to_puzzle_names_the_fragment_by_its_id_where_no_shelfmark_is_found():
    """An id the metadata does not hold raises in the lookup; the fragment is added all the same."""
    host = _host(_Meta({}))
    GenizahGUI.open_anchor_in_puzzle(host, "990000412345")
    assert host.added == [("990000412345", "990000412345")]


def test_add_to_puzzle_works_before_the_metadata_is_loaded():
    host = _host(None)
    GenizahGUI.open_anchor_in_puzzle(host, "990000412345")
    assert host.added == [("990000412345", "990000412345")]


def test_the_desktop_asks_the_website_nothing_about_look_alikes():
    """Joins Lab reads the look-alike database on disk (shared/visual_similarity_service.py). The
    request at each start came from a cache nothing read."""
    repo = Path(__file__).resolve().parent.parent
    files = [repo / "genizah_app.py", *sorted((repo / "desktop").rglob("*.py"))]
    assert len(files) > 20
    asking = [p.relative_to(repo).as_posix() for p in files
              if "/api/visual_suggestions" in p.read_text(encoding="utf-8")]
    assert asking == []
