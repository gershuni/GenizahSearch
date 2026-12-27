# -*- coding: utf-8 -*-
"""Help names each button, choice and box as the screen does, in both languages: what stands in bold is a text of the
apps (shared/genizah_translations.py), or a key. A few words
in bold that open a line, before what it says of them, are left out."""
from __future__ import annotations

import re

import pytest

from desktop.search_scope import SCOPE_LABELS
from shared import help_source
from shared.export_dossier import CREDITS_TITLE_EN, CREDITS_TITLE_HE
from shared.genizah_translations import TRANSLATIONS

SECTIONS = [section for topic in help_source.source() for section in topic.sections if not section.draw]
_KEY = re.compile(r'(?:(?:Ctrl|Shift|Alt|Tab|Space|Enter|Esc|F\d+|PgUp|PgDown|Left|Right|[A-Z0-9/?,=+<>|⇄✕−-]|A[−+])\+?)+')
#: Names of things that are not texts of the program: products, sites, signs and file formats.
_OWN = {'Dicta Genizah Search', 'Dicta Genizah Search Pro', 'PGP', 'Excel', 'MiDRASH-v0.8', 'MiDRASH-Dicta'}
#: Texts that the apps keep elsewhere: where to look (the program), a sheet of a file, buttons.
_ELSEWHERE = {**{english: hebrew for _value, english, hebrew in SCOPE_LABELS}, CREDITS_TITLE_EN: CREDITS_TITLE_HE,
              'Filter Local': 'סנן מקומי', 'Privacy details': 'פרטיות', 'Clear image cache': 'ניקוי מטמון התמונות',
              'Plain record': 'Plain record', 'Standard': 'סטנדרטי',
              "Matched in / What's new": 'מקורות ההתאמה / מה חדש', '▶': '▶'}


def _bold(text: str, opening: bool = True) -> list:
    """The names in bold; without those that open a line or a sentence of it when *opening* is false."""
    text = re.sub(r'\{\{ltr:([^}]*)\}\}', r'\1', text)
    return [bold.group(1).strip() for bold in re.finditer(r'\*\*(.+?)\*\*(?!\*)', text, re.S)
            if opening or not re.search(r'(?:^|\n|\]\])\s*(?:-|\d\.)?\s*$', text[:bold.start()])]


def _screen(name: str) -> set:
    """The Hebrew of the texts of the apps that show as *name*: some end in dots, a colon, an arrow or what they hold."""
    found = {TRANSLATIONS[key] for key in (name, f'{name}:', f'{name}...', f'{name}…', name.rstrip(':…')) if key in TRANSLATIONS}
    found |= {TRANSLATIONS[key] for key in _WITH_HOLES.get(name.rstrip('… '), ())}
    if name in _ELSEWHERE:
        found.add(_ELSEWHERE[name])
    return {re.sub(r'(?:[({\s-]*\{[^}]*\}[)\s]*|[:.…>\s]+)+$', '', hebrew) for hebrew in found}


#: 'New results since' for 'New results since {month}', 'Filter >' for 'Filter > '.
_WITH_HOLES: dict = {}
for _key in TRANSLATIONS:
    _short = re.sub(r'(?:[(\s]*\{[^}]*\}[)\s]*|\s+)$', '', _key)
    if _short != _key:
        _WITH_HOLES.setdefault(_short, []).append(_key)


@pytest.mark.parametrize('section', SECTIONS, ids=lambda section: section.name)
def test_each_name_is_one_of_the_screen(section):
    lost = [name for name in _bold(section.text['en'], opening=False)
            if not (name in _OWN or name[-1] in ':.,?' or _KEY.fullmatch(name) or _screen(name))]
    assert not lost


@pytest.mark.parametrize('section', SECTIONS, ids=lambda section: section.name)
def test_hebrew_names_the_same_things_as_the_hebrew_screen(section):
    hebrew = re.sub(r'\{\{ltr:([^}]*)\}\}', r'\1', section.text['he'])
    lost = [(name, *sorted(_screen(name))) for name in _bold(section.text['en'])
            if name[-1] not in ':.,?' and _screen(name) and not any(said in hebrew for said in _screen(name))]
    assert not lost
