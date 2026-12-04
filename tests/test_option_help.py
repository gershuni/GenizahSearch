# -*- coding: utf-8 -*-
"""The "?" help of the search options says one thing everywhere (shared/option_help.py).

Both apps build their popup from the table, the web Help renders it, and Help.html is written
by hand, so this file checks Help.html word for word against the table, in both languages, and
fails naming the entry when one place is reworded alone. It also checks that every choice line
matches a choice the control really has, that each app wires every entry, and the rule that the
screen states no figures (2026-12-03): the only numbers are the two rules a user acts on,
"120 letters" and "50 or more".
"""
from __future__ import annotations

import html
import pathlib
import re

import pytest

from shared import option_help as oh
from shared.genizah_translations import TRANSLATIONS

ROOT = pathlib.Path(__file__).resolve().parents[1]
_HEBREW = re.compile(r'[֐-׿]')
_ALLOWED_NUMBERS = {'120', '50'}


def _read(rel):
    return (ROOT / rel).read_text(encoding='utf-8')


def _he(s):
    return TRANSLATIONS[s]


def _plain(fragment):
    """Visible text of an HTML fragment: tags dropped, entities decoded, spaces collapsed."""
    text = re.sub(r'<[^>]+>', ' ', fragment)
    return re.sub(r'\s+', ' ', html.unescape(text)).strip()


def _help_halves():
    src = _read('Help.html')
    start = src.index('<h2 id="intro">הקדמה')
    return {'en': src[:start], 'he': src[start:]}


# -- the table ----------------------------------------------------------------------------------

def test_the_table_has_the_options_of_the_page():
    assert [e.key for e in oh.ENTRIES] == [
        'search_method', 'match_width', 'passage_length', 'search_depth', 'search_mode',
        'chunk_size', 'max_frequency', 'min_chunks', 'paragraph_search', 'lab_mode']
    assert set(oh.METHOD) | set(oh.LETTER_LEVEL) | set(oh.CHUNK) <= set(oh.BY_KEY)
    for e in oh.ENTRIES:
        assert e.anchor in {'search-method', 'letter-level-options', 'chunk-options',
                            'cross-paragraph', 'lab'}
        assert all(ln.app in (oh.BOTH, oh.DESKTOP, oh.WEB) for ln in e.lines), e.key


def test_every_string_has_real_hebrew():
    for s in sorted(oh.strings()):
        assert s in TRANSLATIONS, f'no Hebrew for {s!r}'
        assert _HEBREW.search(TRANSLATIONS[s]), f'the "Hebrew" of {s!r} has no Hebrew letters'
        assert s.count('{name}') == TRANSLATIONS[s].count('{name}'), s


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_no_figures_but_the_two_rules(lang):
    tr = (lambda s: s) if lang == 'en' else _he
    for e in oh.ENTRIES:
        for text in [e.lead] + [ln.text for ln in e.lines]:
            numbers = set(re.findall(r'\d[\d,.]*\d|\d', tr(text)))
            assert numbers <= _ALLOWED_NUMBERS, (
                f'{e.key}: {sorted(numbers - _ALLOWED_NUMBERS)} in {tr(text)!r}; figures belong in '
                'the spec and the changelog')


def test_the_freeze_warning_and_the_rare_phrases_claim_are_gone():
    lab = ' '.join([oh.entry('lab_mode').lead] + [ln.text for ln in oh.entry('lab_mode').lines])
    assert 'freeze' not in lab.lower() and 'rare phrase' not in lab.lower()
    for rel in ('genizah_app.py', 'web/pages/parallels.py', 'Help.html', 'web/pages/help.py'):
        src = _read(rel)
        assert 'Can freeze the program' not in src, rel
        assert 'rare phrases' not in src, rel


# -- the controls -------------------------------------------------------------------------------

def _pairs_in(src, value, label):
    v, lbl = re.escape(repr(value)[1:-1]), re.escape(label)
    return (re.search(rf'''['"]{v}['"]\s*[:,]\s*tr\(\s*['"]{lbl}['"]\s*\)''', src)
            or re.search(rf'''tr\(\s*['"]{lbl}['"]\s*\)\s*,\s*['"]{v}['"]''', src))


@pytest.mark.parametrize('rel', ['genizah_app.py', 'web/pages/parallels.py'])
def test_every_choice_line_names_a_choice_the_control_has(rel):
    """A line under a label the control does not show, or for a value it does not have, is a
    line nobody can match to what is on the screen."""
    src = _read(rel)
    for e in oh.ENTRIES:
        for ln in e.lines:
            if ln.value is None:
                continue
            if rel == 'genizah_app.py' and e.key == 'search_mode':
                continue   # by position, below
            assert _pairs_in(src, ln.value, ln.label), (
                f'{rel}: {e.key} has no choice {ln.value!r} labelled {ln.label!r}')
    if rel == 'genizah_app.py':
        assert 'addItems([tr("Exact"), tr("Variants"), tr("Fuzzy")])' in src
        assert oh.entry('search_mode').values() == ('exact', 'variants', 'fuzzy')


def test_the_desktop_wires_every_entry():
    src = _read('genizah_app.py')
    for e in oh.ENTRIES:
        assert re.search(rf"_oh\.wrap\([^\n]*'{e.key}'|\([^\n]*, '{e.key}'\)", src), e.key
    assert "_oh.wrap(_combo, _key, self.open_help_center, named=True)" in src
    for gone in ('setToolTip(tr("Search all text chunks', 'comp_mode_combo.setToolTip(',
                 'passage_width_combo.setToolTip(', 'passage_length_combo.setToolTip(',
                 'passage_depth_combo.setToolTip('):
        assert gone not in src, gone


def test_the_web_wires_every_entry():
    src = _read('web/pages/parallels.py')
    for e in oh.ENTRIES:
        assert re.search(rf"option_help\.\w+\(\s*[^\n]*'{e.key}'", src), e.key
    for name in ('passage_width', 'passage_length', 'passage_depth'):
        assert f'{name}.tooltip(' not in src, f'{name} has a long tooltip of its own again'
    assert 'recommended: 4-7' not in src


# -- the Help pages -----------------------------------------------------------------------------

@pytest.mark.parametrize('lang', ['en', 'he'])
def test_help_html_says_what_the_popup_says(lang):
    """Help.html is hand-written; each desktop line of each entry must appear in it verbatim,
    under the entry's anchor."""
    half = _help_halves()[lang]
    tr = (lambda s: s) if lang == 'en' else _he
    text = _plain(half)
    for e in oh.ENTRIES:
        assert f'id="{e.anchor}"' in half, f'{lang}: no anchor {e.anchor!r}'
        head = f'{tr(e.name)}: {tr(e.lead)}'
        assert head in text, f'{lang}: {e.key}: Help.html does not say {head!r}'
        for ln in e.lines_for(oh.DESKTOP):
            line = f'{tr(ln.label)}: {tr(ln.text)}' if ln.label else tr(ln.text)
            assert line in text, f'{lang}: {e.key}: Help.html does not say {line!r}'
        for ln in e.lines:
            if ln.app == oh.WEB and ln.label:
                assert f'{tr(ln.label)}: {tr(ln.text)}' not in text, (
                    f'{lang}: {e.key}: a web-only line is in the desktop Help')


def test_the_web_help_renders_the_table_with_its_anchors():
    src = _read('web/pages/help.py')
    for anchor in ('search-method', 'letter-level-options', 'chunk-options', 'cross-paragraph',
                   'lab'):
        assert src.count(f'name="help-{anchor}"') == 2, f'help-{anchor}: once per language'
    calls = re.findall(r'option_help\.help_markdown\(([^)]*\))', src)
    assert len(calls) == 10, calls   # five groups, two languages
    for figure in ('six seconds', 'twenty', 'roughly double', '(2\\u20133)', 'rare phrases'):
        assert figure not in src, figure


def test_the_web_help_markdown_lists_each_line_once():
    md = oh.help_markdown(oh.LETTER_LEVEL, oh.WEB, str)
    assert md.startswith('- **Match width**: How far a manuscript')
    assert '    - **Very wide (default):** Damaged and reworked copies too' in md
    assert 'A deep search cannot be interrupted' not in md, 'a desktop-only line on the web'
    he = oh.help_markdown(('search_mode',), oh.WEB, _he)
    assert f"    - **{_he('Num Changes')}:** {_he('how many letters in a word may change.')}" in he
