# -*- coding: utf-8 -*-
"""Help has one source, shared/help/*.md (shared/help_source.py), for the website's pages and for the desktop's
Help.html (scripts/build_help.py)."""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

import markdown2
import pytest

from scripts import build_help
from shared import help_source, option_help
from shared.genizah_translations import TRANSLATIONS

ROOT = Path(__file__).resolve().parents[1]
BOTH = [(app, lang) for app in help_source.APPS for lang in help_source.LANGUAGES]
_BLOCK = re.compile(r'\[\[(/?(?:web|desktop|if [a-z_]+))\]\]|\{\{((?:options:)?(?!ltr)[^}]*)\}\}')
_HEBREW = re.compile('[\u05d0-\u05ea]')


def _tr(lang):
    return (lambda text: TRANSLATIONS.get(text, text)) if lang == 'he' else str


def _pages(app, lang, on=lambda _name: True, **more):
    return help_source.pages(app, lang, on, _tr(lang), **more)


def test_help_html_is_what_the_source_gives():
    written = (ROOT / 'Help.html').read_text(encoding='utf-8')
    assert written == build_help.build(), 'run: python scripts/build_help.py'
    for name in build_help.MARKED:          # each mark a comment of its own, none eaten by the Markdown
        opened, closed = (written.count(f'<!-- {word}_{name.upper()} -->') for word in ('START', 'END'))
        assert opened == closed == sum(text.count(f'[[if {name}]]') for topic in help_source.source()
                                       for section in topic.sections if section.app != 'web'
                                       for text in section.text.values()) + 2 * sum(
            name in section.when for topic in help_source.source() for section in topic.sections if section.app != 'web'), name


def test_every_section_is_written_in_both_languages_with_the_same_parts():
    for topic in help_source.source():
        for section in topic.sections:
            if section.draw:
                assert section.draw in help_source.DRAWN
                continue
            assert set(section.text) == {'en', 'he'}, section.name
            parts = {lang: [''.join(found) for found in _BLOCK.findall(text)] for lang, text in section.text.items()}
            assert parts['en'] == parts['he'], section.name
            pictures = {lang: re.findall(r'!\[(.*?)\]\((.*?)\)', text) for lang, text in section.text.items()}
            assert [place for _shows, place in pictures['en']] == [place for _shows, place in pictures['he']], section.name
            assert all(shows for found in pictures.values() for shows, _place in found), f'{section.name}: say what it shows'
            assert not _HEBREW.search(section.title['en']) and _HEBREW.search(section.title['he'] + 'א' * (
                section.title['en'] == section.title['he'])), section.name


def test_names_are_said_once_and_switches_are_known():
    names = [name for topic in help_source.source() for section in topic.sections
             for name in (section.name, *section.also)]
    twice = {name for name in names if names.count(name) > 1}
    assert not twice
    for topic in help_source.source():
        for head in (topic, *topic.sections):
            assert set(head.when) <= set(help_source.SWITCHES) and head.app in ('', *help_source.APPS), head.name
        for section in topic.sections:
            for text in section.text.values():
                assert set(re.findall(r'\[\[if ([a-z_]+)\]\]', text)) <= set(help_source.SWITCHES), section.name


@pytest.mark.parametrize('app,lang', BOTH)
def test_nothing_of_the_format_is_left_in_the_text_and_every_link_leads_somewhere(app, lang):
    known = help_source.where(app)
    for on in (lambda _name: True, lambda _name: False):
        for page in _pages(app, lang, on):
            for part in page.parts:
                assert not re.search(r'\[\[|\]\]|\{\{|\}\}', part.text), part.anchor
                for name in re.findall(r'\]\(#([^)]+)\)', part.text):
                    assert name in known, f'{app}: {part.anchor} leads to {name}'


def _picture_names():
    return {name for topic in help_source.source() for section in topic.sections for text in section.text.values()
            for name in re.findall(r'\(picture:([a-z]+)\)', text)}


@pytest.mark.parametrize('app,lang', BOTH)
def test_every_picture_is_there_for_this_app_in_this_language(app, lang):
    asked = []
    _pages(app, lang, picture=lambda file, shows: asked.append((file, shows)) or '')
    assert {file.name for file, _shows in asked} == {f'{app}-{name}-{lang}.jpg' for name in _picture_names()}
    for file, shows in asked:
        assert file.read_bytes()[:3] == b'\xff\xd8\xff' and file.stat().st_size < 500_000, file.name
        assert bool(_HEBREW.search(shows)) == (lang == 'he'), file.name


@pytest.mark.parametrize('app, lang', BOTH)
def test_help_stands_without_a_picture_whose_file_is_not_there(app, lang, monkeypatch, tmp_path):
    whole = _pages(app, lang, picture=lambda _file, _shows: '')
    monkeypatch.setattr(help_source, 'PICTURES', tmp_path)
    assert _pages(app, lang, picture=lambda file, _shows: str(file.stat())) == whole


def test_no_picture_is_kept_that_help_does_not_show():
    kept = {file.name for file in help_source.PICTURES.iterdir()}
    assert kept == {f'{app}-{name}-{lang}.jpg' for app, lang in BOTH for name in _picture_names()}


@pytest.mark.parametrize('app,lang', BOTH)
def test_a_name_in_bold_is_drawn_in_bold(app, lang):
    """Markdown leaves the asterisks where a Hebrew letter stands before them and a sign after them."""
    for page in _pages(app, lang):
        for part in page.parts:
            drawn = re.sub(r'<(code|pre)\b.*?</\1>', '', markdown2.markdown(part.text, extras=build_help.EXTRAS), flags=re.S)
            assert '**' not in drawn, f'{part.anchor}: {drawn[max(0, drawn.index("**") - 40):][:90]}'


def test_a_part_that_waits_for_a_switch_is_told_of_only_while_it_is_on():
    source = help_source.parse('''@topic one
title: One | אחת
lead: L | ל
@section a
title: A | א
@en
First.
[[if gap_tool]]
Second.
[[/if gap_tool]]
[[desktop]]
Third.
[[/desktop]]
Ends[[web]] here[[/web]].
@he
א
''')
    text = source.sections[0].text['en']

    def shown(app, gap):
        return help_source._resolve(help_source._of_app(text, app), app, lambda _name: gap, str, lambda _key: None, {})
    assert shown('web', True) == 'First.\nSecond.\nEnds here.'
    assert shown('web', False) == 'First.\nEnds here.'
    assert shown('desktop', False) == 'First.\nThird.\nEnds.'


#: Names that "?" buttons, older links and the tour ask for. A name may move, and never goes.
_ASKED_WEB = ('api', 'browse', 'catalog-browse', 'chunk-options', 'community-publish', 'computed-identifications',
              'confidence', 'cross-paragraph', 'exclude-manuscripts', 'export', 'filters', 'intro', 'joins-lab', 'lab',
              'letter-level-options', 'lists', 'my-library', 'parallels', 'pgp', 'puzzle', 'reading-desk', 'regex',
              'responsa', 'search', 'search-method', 'search-modes', 'search-within', 'shelf', 'shortcuts', 'tabular',
              'translations', 'visual-atlas')


def test_the_names_that_old_links_have_lead_somewhere():
    assert not set(_ASKED_WEB) - set(help_source.where('web'))


def test_every_question_mark_in_the_program_has_its_section():
    files = subprocess.run(['git', 'ls-files', 'genizah_app.py', 'desktop'], cwd=ROOT, capture_output=True, text=True,
                           encoding='utf-8').stdout.split()
    asked = set()
    for name in files:
        if name.endswith('.py'):
            text = (ROOT / name).read_text(encoding='utf-8')
            asked |= set(re.findall(r'''help_(?:button|key)\([\w.]+, ["']([a-z-]+)["']\)''', text))
            asked |= set(re.findall(r'''open_help_center\(anchor=["']([a-z-]+)["']\)''', text))
            asked |= set(re.findall(r'''HELP_SECTION = ["']([a-z-]+)["']''', text))
    assert {'browse', 'composition', 'joins-lab', 'puzzle', 'tabular'} <= asked, 'the calls are written otherwise now'
    html = (ROOT / 'Help.html').read_text(encoding='utf-8')
    for name in sorted(asked):
        assert len(re.findall(rf'(?:id|name)="{name}"', html)) == 2, f'{name}: once in each language'


def test_an_options_question_mark_opens_help_where_the_option_is_told_of():
    for app in help_source.APPS:
        known = help_source.where(app)
        for entry in (*option_help.ENTRIES, *option_help.PHRASE_ENTRIES):
            if entry.lines_for(app):
                assert entry.anchor in known, f'{app}: {entry.key}'


def test_finding_in_help():
    pages = _pages('web', 'en')
    page, part, around = help_source.find(pages, 'shelfmark')[0]
    assert 'shelfmark' in part.title.casefold(), 'a section named by the word comes first'
    assert all('**' not in around and '](' not in around for _page, _part, around in help_source.find(pages, 'the'))
    assert help_source.plain('- **Rotation**, by [any angle](#a): `x|` | y') == 'Rotation, by any angle: x y'
    assert help_source.find(pages, 'no-such-word-here') == [] == help_source.find(pages, '  ')


def test_a_mistake_in_a_file_is_said_with_its_name():
    for text, why in (('@topic a\ntitle: only English', 'needs English | Hebrew'), ('title: A | א', 'cannot read'),
                      ('@topic a\n@section b\n@fr\n', 'cannot read')):
        with pytest.raises(help_source.HelpSourceError, match=f'file.md: .*{re.escape(why)}'):
            help_source.parse(text, 'file.md')
