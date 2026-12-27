# -*- coding: utf-8 -*-
"""Help describes MiDRASH-Dicta, the word places and the measuring tools in both apps and both languages, by the
labels on the screen; each only while it is there."""
import re
from pathlib import Path

import pytest

from shared.genizah_translations import TRANSLATIONS
from web.pages import help as web_help

ROOT = Path(__file__).resolve().parents[1]
LOOK = ("Do not enlarge", "Enlarge the word where it stands", "Enlarge it in a corner of the image",
        "A light band along the line")
NEWS = ("New results only", "New result")
# What is on the image's tools and on the Puzzle, by the switch it needs.
MEASURE = ("Measure", "Set the scale by hand")
GAP = ("What fits in a gap", "Do these words fit?", "Copy a piece")
PUZZLE = ("Same scale", "True size")
LINES = ("Extend the lines", "Draw a line")
WHATS_NEW = "What's new"


def label(text, lang):
    return TRANSLATIONS[text] if lang == 'he' else text


def desktop(lang):
    html = (ROOT / 'Help.html').read_text(encoding='utf-8')
    block = html[html.index(f'<!-- START_LANG_{lang.upper()} -->'):html.index(f'<!-- END_LANG_{lang.upper()} -->')]
    return re.sub(r'</?bdi[^>]*>', '', block)


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_desktop_names_each_label_as_the_program_does(lang):
    block = desktop(lang)
    assert '<h3 id="automatic-transcriptions">' in block
    for text in (*LOOK, *NEWS, "Words on image", "Word places on the images", "New automatic readings (MiDRASH-Dicta)"):
        assert f'<b>{label(text, lang)}</b>' in block, text
    assert f"<b>{label('Matched in', lang)} / {label(WHATS_NEW, lang)}</b>" in block
    assert '; V0.8' not in block
    assert 'Gemini 3.8 Flash' in block


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_website_names_each_label_and_only_while_it_is_served(lang, monkeypatch):
    drawn = []

    class Drawn:
        def style(self, *_):
            return self
        classes = style

    monkeypatch.setattr(web_help, 'h3', lambda title, **_: drawn.append(title))
    monkeypatch.setattr(web_help, '_md', lambda body, **_: drawn.append(body) or Drawn())
    for served in (False, True):
        monkeypatch.setattr(web_help, '_readings_served', lambda: served)
        monkeypatch.setattr(web_help, '_word_places_served', lambda: served)
        web_help._render_readings_help(lang)
        bullet = web_help._word_places_bullet(lang)
        assert bool(drawn) is bool(bullet) is served
    for text in NEWS:
        assert f'**{label(text, lang)}**' in drawn[1], text
    assert 'Gemini 3.8 Flash' in drawn[1]
    for text in (*LOOK, "Words on image", "Show words on the image"):
        assert f'**{label(text, lang)}**' in bullet, text


def test_each_language_of_the_page_asks_for_both():
    source = (ROOT / 'web' / 'pages' / 'help.py').read_text(encoding='utf-8')
    for lang, start in (('en', 'def _create_english_content'), ('he', 'def _create_hebrew_content')):
        body = source[source.index(start):].split('\ndef ', 1)[0]
        for call in ('_render_readings_help', '_word_places_bullet', '_measuring_bullets', '_puzzle_sizes'):
            assert f"{call}('{lang}')" in body, call


def named(text, words, lang, mark):
    return [word for word in words if mark.format(label(word, lang)) not in text.replace(':</b>', '</b>').replace(':**', '**')]


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_website_tells_of_the_measuring_tools_only_while_they_are_there(lang, monkeypatch):
    def said(scale, gap, lines):
        monkeypatch.setenv('IMAGE_SCALE_ENABLED', scale)
        monkeypatch.setenv('GAP_TOOL_ENABLED', gap)
        monkeypatch.setattr(web_help, '_word_places_served', lambda: lines)
        return web_help._measuring_bullets(lang), web_help._puzzle_sizes(lang)

    assert said('0', '0', True) == ('', '')
    tools, puzzle = said('1', '1', True)
    assert named(tools, MEASURE + GAP, lang, '**{}**') == [] == named(puzzle, PUZZLE + LINES, lang, '**{}**')
    assert tools.count('\n- ') == 1 and tools.endswith('\n') and puzzle.endswith('\n\n')
    # A press on a line, and the lines of the Puzzle, need the places of the lines.
    press = web_help._MEASURE_HELP[lang][1]
    assert press in tools
    tools, puzzle = said('1', '0', False)
    assert press not in tools and named(tools, GAP, lang, '**{}**') == list(GAP)
    assert named(puzzle, LINES, lang, '**{}**') == list(LINES) and named(puzzle, PUZZLE, lang, '**{}**') == []
    assert named(said('0', '1', True)[0], MEASURE + GAP, lang, '**{}**') == list(MEASURE)


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_desktop_marks_what_needs_a_switch(lang):
    from desktop.help_window import _GAP_PARTS, _SCALE_PARTS
    block = desktop(lang)
    browse = block[block.index('<h2 id="browse">'):block.index('<h2 id="shelf">')]
    puzzle = block[block.index('<h2 id="puzzle">'):block.index('<h2 id="joins-lab">')]
    assert named(browse, MEASURE + GAP + ("Show words on the image",), lang, '<b>{}</b>') == []
    assert named(puzzle, PUZZLE + LINES, lang, '<b>{}</b>') == []
    assert named(_SCALE_PARTS.sub('', browse), MEASURE + GAP, lang, '<b>{}</b>') == list(MEASURE)
    assert named(_GAP_PARTS.sub('', browse), MEASURE + GAP, lang, '<b>{}</b>') == list(GAP)
    assert named(_SCALE_PARTS.sub('', puzzle), PUZZLE + LINES, lang, '<b>{}</b>') == list(PUZZLE + LINES)
