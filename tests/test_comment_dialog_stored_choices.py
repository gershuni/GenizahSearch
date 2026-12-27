# -*- coding: utf-8 -*-
"""The comments window says where each comment applies: "Page 3", or "Entire manuscript".

The lists put the stored scope in a badge as it is ("page", "manuscript"), in English in the Hebrew window too.
The window's own load path, over rows parsed by the client's own ``_parse_comment``. (Writing a comment:
tests/test_community_share_qt.py.)
"""
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication, QLabel  # noqa: E402

import genizah_core  # noqa: E402
from desktop.corrections_ui import CommentsViewerDialog  # noqa: E402
from desktop.supabase_corrections_client import SupabaseCorrectionsClient  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.lists_manager import ListsManager  # noqa: E402

_APP = QApplication.instance() or QApplication([])


@pytest.fixture(autouse=True)
def _personal_state_in_tmp(tmp_path, monkeypatch):
    """Nothing here should write personal state; if it ever does, it lands in tmp_path."""
    monkeypatch.setattr(Config, "SESSION_FILE", str(tmp_path / "session.json"))
    monkeypatch.setattr(Config, "CONFIG_FILE", str(tmp_path / "config.pkl"))
    monkeypatch.setattr(Config, "LANGUAGE_FILE", str(tmp_path / "lang.pkl"))
    monkeypatch.setattr(ListsManager, "LISTS_FILE", str(tmp_path / "lists.pkl"))

_SYS_ID = "990000000000000001"

# What the table holds: 'page' / 'manuscript' from the web and from the desktop since
# 2026-05-12; 'general' with or without a page from the desktop before that; and a
# NULL or missing scope. The page number decides, as it does on the website.
_ROWS = [
    {'scope': 'page', 'page_number': 3},
    {'scope': 'manuscript', 'page_number': None},
    {'scope': 'general', 'page_number': 5},
    {'scope': 'general', 'page_number': None},
    {'scope': None, 'page_number': None},
    {'page_number': 7},
]
_BADGES = {
    'en': ["Page 3", "Entire manuscript", "Page 5", "Entire manuscript",
           "Entire manuscript", "Page 7"],
    'he': ["עמוד 3", "כל כתב היד", "עמוד 5", "כל כתב היד",
           "כל כתב היד", "עמוד 7"],
}


def _comments():
    cli = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
    return [cli._parse_comment(dict(row, id=i, content="c", sys_id=_SYS_ID,
                                    author_id="u", created_at="2026-09-25"))
            for i, row in enumerate(_ROWS, 1)]


@pytest.mark.parametrize("lang", ["en", "he"])
def test_comment_badge_says_where_the_comment_applies(monkeypatch, lang):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    client = MagicMock()
    client.is_server_available.return_value = True
    client.get_comments_for_document.return_value = _comments()
    dlg = CommentsViewerDialog(None, client, document_id=_SYS_ID, shelfmark="T-S 12.123")
    try:
        texts = {lbl.text() for lbl in dlg.findChildren(QLabel)}
        assert not texts & {'page', 'manuscript', 'general'}, "raw scope value shown"
        badges = [lbl.text() for lbl in dlg.findChildren(QLabel, "comment_scope_badge")]
        assert badges == _BADGES[lang]
    finally:
        dlg.deleteLater()
