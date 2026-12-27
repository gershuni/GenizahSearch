# -*- coding: utf-8 -*-
"""Help describes MiDRASH-Dicta and the word places in both apps and both languages, by the
labels on the screen; the website's only while each is served."""
import re
from pathlib import Path

import pytest

from shared.genizah_translations import TRANSLATIONS
from web.pages import help as web_help

ROOT = Path(__file__).resolve().parents[1]
LOOK = ("Do not enlarge", "Enlarge the word where it stands", "Enlarge it in a corner of the image",
        "A light band along the line")
NEWS = ("New results only", "New result")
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
        assert f"_render_readings_help('{lang}')" in body and f"_word_places_bullet('{lang}')" in body
