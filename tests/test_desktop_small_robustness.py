# -*- coding: utf-8 -*-
"""Three small desktop fixes (2026-12-05):

- the default export file name, built from the whole search query, is capped at 80
  characters and is never a Windows device name (``genizah_app.py::_sanitize_filename``);
- the viewer's "Save Image As..." adds the chosen format's extension when none was typed
  and says so when ``QPixmap.save`` fails (``desktop/viewers.py``);
- the update check compares versions by PEP 440: ``11.6.1-hotfix`` is newer than
  ``11.6.1``, and a tag that is no version is reported, never read as "up to date"
  (``desktop/gui_threads.py::UpdateCheckerThread``).
"""
from __future__ import annotations

import sys

import pytest
from PyQt6.QtGui import QColor, QPixmap
from PyQt6.QtWidgets import QApplication, QWidget

import desktop.gui_threads as gt
import desktop.viewers as viewers
import genizah_core
from genizah_app import GenizahGUI

pytestmark = pytest.mark.gui

APP = QApplication.instance() or QApplication(sys.argv)


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


# ── the default export file name ─────────────────────────────────────


@pytest.mark.parametrize('query, name', [
    ('שלום עולם', 'שלום_עולם'),
    ('a' * 300, 'a' * 80),
    ('CON', '_CON'),
    ('lpt1', '_lpt1'),
    ('???', 'Search_Results'),
    ('', 'Search_Results'),
])
def test_the_default_export_name_is_capped_and_never_a_device_name(query, name):
    assert GenizahGUI._sanitize_filename(None, query, 'Search_Results') == name


# ── Save Image As... ─────────────────────────────────────────────────


@pytest.mark.parametrize('typed, chosen, path', [
    ('C:/x/page', 'PNG (*.png)', 'C:/x/page.png'),
    ('C:/x/page', 'JPEG (*.jpg *.jpeg)', 'C:/x/page.jpg'),
    ('C:/x/page', 'BMP (*.bmp)', 'C:/x/page.bmp'),
    ('C:/x/page', '', 'C:/x/page.png'),
    ('C:/x/page.JPEG', 'PNG (*.png)', 'C:/x/page.JPEG'),
    ('C:/x/T-S 12.123', 'PNG (*.png)', 'C:/x/T-S 12.123.png'),
])
def test_the_chosen_format_s_extension_is_added_when_none_was_typed(typed, chosen, path):
    assert viewers.image_save_path(typed, chosen) == path


class _Viewer(QWidget):
    _save_image = viewers.ZoomableScrollArea._save_image

    def _get_rotated_pixmap(self):
        pix = QPixmap(8, 8)
        pix.fill(QColor('white'))
        return pix


def _dialog(monkeypatch, path, chosen='PNG (*.png)'):
    monkeypatch.setattr(viewers.QFileDialog, 'getSaveFileName', lambda *a, **k: (str(path), chosen))
    warned = []
    monkeypatch.setattr(viewers.QMessageBox, 'warning', lambda *a, **k: warned.append(a[1:]))
    return warned


def test_an_image_saved_without_an_extension_is_written_as_the_chosen_format(monkeypatch, tmp_path):
    warned = _dialog(monkeypatch, tmp_path / 'page', 'JPEG (*.jpg *.jpeg)')
    _Viewer()._save_image()
    assert (tmp_path / 'page.jpg').stat().st_size > 0 and warned == []


def test_a_failed_save_is_reported(monkeypatch, tmp_path):
    target = tmp_path / 'missing-folder' / 'page.png'
    warned = _dialog(monkeypatch, target)
    _Viewer()._save_image()
    assert not target.exists()
    assert len(warned) == 1 and str(target) in warned[0][1]


# ── the update check's versions ──────────────────────────────────────


class _Resp:
    status_code = 200

    def __init__(self, tag):
        self.tag = tag

    def json(self):
        return {'tag_name': self.tag, 'html_url': 'https://example.invalid/r', 'assets': []}


def _check(monkeypatch, tag, current='11.6.1'):
    monkeypatch.setattr(gt.requests, 'get', lambda *a, **k: _Resp(tag))
    t = gt.UpdateCheckerThread(current, is_manual=True)
    got = []
    t.finished_signal.connect(lambda *a: got.append(('found',) + a))
    t.error_signal.connect(lambda *a: got.append(('error',) + a))
    t.run()                          # on this thread: the signals arrive at once
    return got


@pytest.mark.parametrize('tag, found', [
    ('v11.6.2', True),
    ('11.6.1-hotfix', True),
    ('v11.6.1', False),
    ('v11.6.0', False),
    ('v11.10.0', True),
])
def test_the_update_check_compares_versions_by_pep_440(monkeypatch, tag, found):
    got = _check(monkeypatch, tag)
    assert len(got) == 1 and got[0][0] == 'found' and got[0][1] is found and got[0][2] == tag


def test_a_tag_that_is_no_version_is_reported_not_read_as_up_to_date(monkeypatch):
    got = _check(monkeypatch, 'data-latest')
    assert len(got) == 1 and got[0][0] == 'error' and 'data-latest' in got[0][1]
