# -*- coding: utf-8 -*-
"""The interface language of the installed program's first start, before the user has chosen one.

Setup asks for its own language (English or Hebrew) and leaves it in ``setup.ini`` beside the
program (the ``[INI]`` section of ``CompileScriptGenizah.iss``). With no saved choice yet
(``lang.pkl``, ``genizah_core.load_language``), the first start takes that language; without the
file, the Windows display language (Hebrew or not); else English. ``load_language`` then saves it,
so a later Setup in another language (an in-app update) does not change it.

Only a first start in this Windows profile does this. Someone who ran the program before
(``returning``: its settings file, ``config.pkl``, is there) and never chose a language has been
using English, the old default: they keep it. Otherwise an update would switch them, since the
in-app update runs Setup silently (``desktop/update_ui.py``) and Setup then takes the Windows
display language.

A run from source keeps English, as before: only the installed program reads these, so a
developer's machine and the test suite never start in another language.
"""
from __future__ import annotations

import configparser
import os
import sys
from typing import Callable, Optional

SETUP_INI = 'setup.ini'
#: Setup's language names ([Languages] in the .iss; Inno's ``{language}``) -> the program's.
SETUP_NAMES = {'english': 'en', 'hebrew': 'he'}
LANG_HEBREW = 0x0D       # PRIMARYLANGID of a Windows LANGID


def setup_language(base_dir: str) -> Optional[str]:
    """'he' or 'en' from Setup's ``setup.ini`` in *base_dir*; None without a readable one."""
    try:
        with open(os.path.join(base_dir, SETUP_INI), 'rb') as f:
            raw = f.read(64 * 1024)
    except OSError:
        return None
    text = raw.decode('utf-16') if raw[:2] in (b'\xff\xfe', b'\xfe\xff') else raw.decode('utf-8', 'replace')
    parser = configparser.ConfigParser()
    try:
        parser.read_string(text.lstrip('﻿'))
        value = parser.get('Setup', 'Language', fallback='')
    except configparser.Error:
        return None
    return SETUP_NAMES.get(value.strip().lower())


def windows_language() -> Optional[str]:
    """'he' when the Windows display language is Hebrew, 'en' for any other; None off Windows."""
    if sys.platform != 'win32':
        return None
    try:
        import ctypes
        langid = ctypes.windll.kernel32.GetUserDefaultUILanguage()
    except Exception:
        return None
    return 'he' if (langid & 0x3FF) == LANG_HEBREW else 'en'


def installed() -> bool:
    """The installed program (PyInstaller's frozen executable), not a run from source."""
    return bool(getattr(sys, 'frozen', False))


def first_language(base_dir: str, frozen: Optional[bool] = None,
                   system: Optional[Callable[[], Optional[str]]] = None, returning: bool = False) -> str:
    """The language of a start with no saved choice: on a first start, Setup's, else Windows',
    else English. *returning* (the program ran here before) or not *frozen* (a run from source):
    English."""
    if returning or not (installed() if frozen is None else frozen):
        return 'en'
    return setup_language(base_dir) or (system or windows_language)() or 'en'
