# -*- coding: utf-8 -*-
"""Browser translation and the text a reader must see as written (web/verbatim.py).

A session recording (2026-12) showed a visitor reading the English site through their browser's
Hebrew translation: the language switch read "עב" among translated words, and the query in the
"no results" sentence was moved out of place. The header now names the other language in that
language, never translated (tests/test_ui_language_per_visitor.py), and the manuscripts' text,
shelfmarks and the typed query carry ``translate="no"`` while the interface around them stays
translatable. The dictionary panels and the Browse page are checked rendered, in
tests/render_smoke/test_blau_panel_render_smoke.py.
"""
from __future__ import annotations

import re

import pytest

from web.verbatim import ATTR, PROPS

NO = 'translate="no"'


def test_the_attribute_is_html_s_own():
    assert ATTR == NO
    assert PROPS == 'translate=no'


def test_the_language_switch_names_each_language_in_that_language():
    from web.language_address import LANGUAGE_SWITCH, LANGUAGES
    assert set(LANGUAGE_SWITCH) == set(LANGUAGES)
    label_he, tip_he = LANGUAGE_SWITCH['he']
    label_en, tip_en = LANGUAGE_SWITCH['en']
    assert label_he == 'עברית' and re.search('[֐-׿]', tip_he)
    assert label_en == 'English' and tip_en.isascii()


@pytest.mark.parametrize('line_numbers', [True, False])
def test_a_transcription_is_left_alone_and_a_translation_is_not(line_numbers):
    from web.components.typography import render_line_numbered_html
    text = 'שורה ראשונה\nשורה שנייה'
    shown = render_line_numbered_html(text, show_line_numbers=line_numbers)
    outer = shown[:shown.index('>') + 1]
    assert NO in outer, outer
    assert shown.count(NO) == 1, 'once, on the text: the line numbers carry no words to translate'
    translation = render_line_numbered_html('First line\nSecond line', show_line_numbers=line_numbers,
                                            rtl=False, verbatim=False)
    assert NO not in translation


def test_the_no_results_sentence_stays_translatable_and_the_query_does_not():
    from web.pages.search_empty_state import bidi_query_html
    shown = bidi_query_html('No results for {query} in Exact.', 'אן נקט ותאיק')
    before, query_tag, rest = re.match(r'(.*?)(<bdi[^>]*>)(.*)', shown).groups()
    assert before == 'No results for ' and NO not in before
    assert NO in query_tag
    assert rest == 'אן נקט ותאיק</bdi> in Exact.'


def test_a_plain_page_s_text_is_left_alone_unless_it_is_a_translation():
    from shared.page_texts import Version
    from shared.transcription_credits import TranscriptionCredit
    from web import transcription_page as tp
    assert NO in tp._text_block('text-1', 'שלום', 10_000)
    assert NO not in tp._text_block('text-1', 'Peace', 10_000, translation=True)

    def version(translation, text):
        return Version(key='pgp:1', provider='pgp', translation=translation, text=text,
                       credit=TranscriptionCredit(kind='pgp', heading='An edition'))

    edition = tp.version_html('990000000000000001', version(False, 'שלום'), text_cap=10_000, on_page=True)
    english = tp.version_html('990000000000000001', version(True, 'Peace'), text_cap=10_000, on_page=True)
    assert f'class="text" dir="auto" {NO}' in edition
    assert NO not in english
