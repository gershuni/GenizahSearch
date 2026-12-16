# -*- coding: utf-8 -*-
"""The desktop What's New bar follows its CONTENT, not the app version.

9.6.0 has no desktop What's New. The bar used to show
whenever the saved ``whats_new_seen`` differed from APP_VERSION, so every
version bump showed the previous release's bar again. It now compares with
``WHATS_NEW_CONTENT_VERSION``: whoever dismissed that content sees nothing
after an update, and whoever never dismissed it still sees it.

Runs the real GenizahGUI methods on a stub window (no QApplication).
"""
from __future__ import annotations

import inspect
from types import SimpleNamespace
from unittest import mock

import genizah_app
from desktop.update_ui import WHATS_NEW_CONTENT_VERSION, WhatsNewBar
from shared.whats_new_data import HISTORY


def _window():
    return SimpleNamespace(whats_new_bar=mock.Mock())


def test_content_dismissed_before_an_update_is_not_shown_again():
    window = _window()
    genizah_app.GenizahGUI._maybe_show_whats_new(
        window, {'whats_new_seen': WHATS_NEW_CONTENT_VERSION})
    window.whats_new_bar.show_whats_new.assert_not_called()


def test_content_never_dismissed_is_shown():
    for cfg in ({}, {'whats_new_seen': '9.4.0'}):
        window = _window()
        genizah_app.GenizahGUI._maybe_show_whats_new(window, cfg)
        window.whats_new_bar.show_whats_new.assert_called_once_with(WHATS_NEW_CONTENT_VERSION)


def test_dismissing_saves_the_content_version_not_the_app_version():
    with mock.patch.object(genizah_app, 'save_app_config') as save:
        genizah_app.GenizahGUI.on_whats_new_dismissed(SimpleNamespace())
    save.assert_called_once_with({'whats_new_seen': WHATS_NEW_CONTENT_VERSION})


def test_whoever_dismissed_the_previous_content_sees_this_one():
    # 12.6.0 replaced 12.0.0's bar and dialog: a reader who dismissed 12.0.0's sees the new one
    window = _window()
    genizah_app.GenizahGUI._maybe_show_whats_new(window, {'whats_new_seen': '12.0.0'})
    window.whats_new_bar.show_whats_new.assert_called_once_with(WHATS_NEW_CONTENT_VERSION)


#: The bar's text for each content version. A new bar text under the old version is never shown
#: to whoever dismissed the old one, so the two change together, and this table with them.
BAR_TEXT_OF = {
    "12.6.0": "New: a search result opens at its hit, in the Manuscript Viewer and in Browse",
}


def test_the_content_version_changes_with_the_bar_text():
    src = inspect.getsource(WhatsNewBar.show_whats_new)
    assert f'tr("{BAR_TEXT_OF[WHATS_NEW_CONTENT_VERSION]}")' in src
    # ... and it is a version whose history entry has desktop news
    entry = next(e for e in HISTORY if e["version"] == WHATS_NEW_CONTENT_VERSION)
    assert "desktop" in entry["apps"]
