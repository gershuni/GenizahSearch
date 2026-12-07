# -*- coding: utf-8 -*-
"""The installed program's first start takes the installer's language (shared/first_language.py)."""
import pickle
import sys

import pytest

from shared import first_language as fl


def _ini(folder, text, encoding='utf-8'):
    (folder / fl.SETUP_INI).write_bytes(text.encode(encoding))


def test_the_setup_language_is_read_from_setup_ini(tmp_path):
    assert fl.setup_language(str(tmp_path)) is None
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert fl.setup_language(str(tmp_path)) == 'he'
    _ini(tmp_path, '[Setup]\r\nLanguage=english\r\n')
    assert fl.setup_language(str(tmp_path)) == 'en'
    _ini(tmp_path, '﻿[Setup]\r\nLanguage=hebrew\r\n', 'utf-16-le')   # a Unicode INI
    assert fl.setup_language(str(tmp_path)) == 'he'
    for bad in ('[Setup]\nLanguage=klingon\n', 'Language=hebrew\n', '\x00\xff[[', ''):
        _ini(tmp_path, bad)
        assert fl.setup_language(str(tmp_path)) is None


def test_the_installed_program_takes_setup_then_windows_then_english(tmp_path):
    hebrew_windows = lambda: 'he'                                      # noqa: E731
    assert fl.first_language(str(tmp_path), frozen=True, system=hebrew_windows) == 'he'
    assert fl.first_language(str(tmp_path), frozen=True, system=lambda: None) == 'en'
    _ini(tmp_path, '[Setup]\nLanguage=english\n')
    assert fl.first_language(str(tmp_path), frozen=True, system=hebrew_windows) == 'en'
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert fl.first_language(str(tmp_path), frozen=True, system=lambda: 'en') == 'he'


def test_a_run_from_source_stays_in_english(tmp_path):
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert fl.first_language(str(tmp_path), frozen=False, system=lambda: 'he') == 'en'


def test_windows_language_is_none_off_windows(monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'linux')
    assert fl.windows_language() is None


@pytest.fixture
def core(tmp_path, monkeypatch):
    import genizah_core
    monkeypatch.setattr(genizah_core.Config, 'LANGUAGE_FILE', str(tmp_path / 'Index' / 'lang.pkl'))
    monkeypatch.setattr(genizah_core.Config, 'BASE_DIR', str(tmp_path))
    monkeypatch.setattr(genizah_core.Config, 'CONFIG_FILE', str(tmp_path / 'Index' / 'config.pkl'))
    (tmp_path / 'Index').mkdir()
    monkeypatch.setattr(fl, 'windows_language', lambda: None)
    return genizah_core


def test_the_first_start_keeps_the_setup_language_once_chosen(core, tmp_path, monkeypatch):
    monkeypatch.setattr(sys, 'frozen', True, raising=False)
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert core.load_language() == 'he'
    with open(core.Config.LANGUAGE_FILE, 'rb') as f:
        assert pickle.load(f) == 'he'
    # A later Setup (an in-app update) in English does not change what the first start chose.
    _ini(tmp_path, '[Setup]\nLanguage=english\n')
    assert core.load_language() == 'he'


def test_a_saved_choice_wins_and_source_runs_write_nothing(core, tmp_path, monkeypatch):
    monkeypatch.delattr(sys, 'frozen', raising=False)
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert core.load_language() == 'en'
    assert not (tmp_path / 'Index' / 'lang.pkl').exists()
    core.save_language('he')
    monkeypatch.setattr(sys, 'frozen', True, raising=False)
    _ini(tmp_path, '[Setup]\nLanguage=english\n')
    assert core.load_language() == 'he'


def test_a_returning_user_with_no_saved_language_keeps_english(core, tmp_path, monkeypatch):
    # An earlier version ran here (its settings file is there) and English was never changed: an
    # update whose silent Setup took a Hebrew Windows' language must not switch the program.
    monkeypatch.setattr(sys, 'frozen', True, raising=False)
    (tmp_path / 'Index' / 'config.pkl').write_bytes(pickle.dumps({'whats_new_seen': 'x'}))
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert core.load_language() == 'en'
    with open(core.Config.LANGUAGE_FILE, 'rb') as f:
        assert pickle.load(f) == 'en'          # saved: no later Setup changes it either


def test_returning_wins_over_setup_and_windows(tmp_path):
    _ini(tmp_path, '[Setup]\nLanguage=hebrew\n')
    assert fl.first_language(str(tmp_path), frozen=True, system=lambda: 'he', returning=True) == 'en'
