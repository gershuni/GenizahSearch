# -*- coding: utf-8 -*-
"""The Hebrew strings ask the reader to enter something in the plural, "הזינו", as the rest of the
site addresses its readers, not in the masculine singular "הזן" (shared/genizah_translations.py,
both apps). A new string in the singular fails here."""
from __future__ import annotations

import re

from shared.genizah_translations import TRANSLATIONS

# "הזן" as a word of its own: not inside another word.
MASCULINE_ENTER = re.compile(r'(?<![\u05d0-\u05ea])הזן(?![\u05d0-\u05ea])')


def test_no_hebrew_string_says_enter_in_the_masculine_singular():
    found = {key: value for key, value in TRANSLATIONS.items()
             if isinstance(value, str) and MASCULINE_ENTER.search(value)}
    assert not found, found


def test_the_pattern_finds_the_singular_and_only_it():
    assert MASCULINE_ENTER.search('אנא הזן מספר מדף')
    assert MASCULINE_ENTER.search('הזן: ')
    assert not MASCULINE_ENTER.search('הזינו מספר מדף')
    assert not MASCULINE_ENTER.search('המזון')
