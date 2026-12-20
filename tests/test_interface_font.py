"""The interface font is served by the site itself (web/static/fonts/heebo).

The stylesheet once named Inter first, which the site never served, so every reader saw the
interface in whatever their system had. Heebo is now served from /static with its licence.
Pinned here: the files are present with the licence beside them, every address in the font
rules is a file of this site stamped with that file's hash (so it may be cached for a year and
changes when the file does), nothing is fetched from another host, and the body's stack starts
with the served font.
"""
from __future__ import annotations

import hashlib
import re
from pathlib import Path

from web.framework_patches import IMMUTABLE_CACHE_CONTROL, versioned_static_cache_control

STATIC = Path(__file__).resolve().parents[1] / 'web' / 'static'
CSS = (STATIC / 'common.css').read_text(encoding='utf-8')
FACES = re.findall(r'@font-face\s*\{([^}]*)\}', CSS)
SRC_RE = re.compile(r"src:\s*url\('([^'?]+)\?v=([0-9a-f]+)'\)\s*format\('woff2'\)")


def test_the_font_rules_name_files_of_this_site_by_their_hash():
    assert len(FACES) == 3, len(FACES)
    for face in FACES:
        assert "font-family: 'Heebo';" in face and 'font-display: swap;' in face, face
        assert 'http' not in face, 'a font fetched from another host'
        (rel, stamp), = SRC_RE.findall(face)
        data = (STATIC / rel).read_bytes()
        assert data[:4] == b'wOF2', rel
        assert stamp == hashlib.md5(data).hexdigest()[:10], (
            f'{rel} changed and its ?v= did not: a browser may keep the old file for a year')
        assert versioned_static_cache_control(f'/static/{rel}', stamp, 200) == IMMUTABLE_CACHE_CONTROL


def test_the_hebrew_and_latin_subsets_are_both_served():
    ranges = ' '.join(FACES)
    assert 'U+0590-05FF' in ranges          # Hebrew
    assert 'U+0000-00FF' in ranges          # Latin
    assert 'U+1E00-1E9F' in ranges          # the dotted letters of transliteration


def test_the_licence_travels_with_the_files():
    licence = (STATIC / 'fonts' / 'heebo' / 'OFL.txt').read_text(encoding='utf-8')
    assert 'The Heebo Project Authors' in licence
    assert 'SIL OPEN FONT LICENSE Version 1.1' in licence


def test_the_interface_starts_with_the_served_font_and_reading_text_keeps_its_own():
    body = re.search(r'\nbody \{([^}]*)\}', CSS).group(1)
    assert "font-family: 'Heebo', " in body
    assert "'Inter'" not in CSS, 'Inter is named and not served'
    reading = re.search(r'\.hebrew-text, \[dir="rtl"\] \{([^}]*)\}', CSS).group(1)
    assert 'Heebo' not in reading and "'David'" in reading
