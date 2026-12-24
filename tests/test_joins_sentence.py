# -*- coding: utf-8 -*-
"""What a Joins Lab search will find, in a sentence (web/pages/joins_sentence.py)."""
from __future__ import annotations

import re

import pytest

from web.pages import joins_sentence
from web.pages.joins_sentence import search_sentence


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(joins_sentence, 'tr', lambda text: text)


def _plain(sentence: str) -> str:
    return re.sub(r'</?b[^>]*>', '', sentence)


def _line(*terms, place='any', gap=0, without=()):
    return {'words': [{'term': t, 'mods': {'negation': t in without}, 'gap_to_next_word': 0} for t in terms],
            'line_start': place == 'start', 'line_end': place == 'end', 'gap_to_next_line': gap}


def _state(*lines, kind='exact', **more):
    return {'search_type': kind, 'lines_state': list(lines), 'text_position': 'anywhere', **more}


def test_nothing_typed_says_nothing():
    assert search_sentence(_state(_line(''))) == ''
    assert search_sentence({'search_type': 'fuzzy', 'single_text': ' '}) == ''


@pytest.mark.parametrize('lines, said', [
    ([_line('aa')], 'Pages where a line has aa.'),
    ([_line('aa', place='end'), _line('bb', place='end')],
     'Pages where a line ends with aa and the next line ends with bb.'),
    ([_line('aa', gap=1), _line('bb', place='start')],
     'Pages where a line has aa and after one more line, a line starts with bb.'),
    ([_line('aa'), _line('bb', gap=2), _line('cc')],
     'Pages where a line has aa, the next line has bb and after 2 more lines, a line has cc.'),
    ([_line('aa', 'bb', without=('bb',))], 'Pages where a line has aa without bb.'),
])
def test_each_line_its_place_and_the_lines_between(lines, said):
    assert _plain(search_sentence(_state(*lines))) == said


def test_an_empty_line_between_two_is_a_line_between_them():
    """The search counts it so (joins_builder._with_words), and so must the sentence."""
    assert (search_sentence(_state(_line('aa'), _line(''), _line('bb')))
            == search_sentence(_state(_line('aa', gap=1), _line('bb'))))


def test_the_place_on_the_page_and_the_spellings():
    said = _plain(search_sentence(_state(_line('aa'), kind='variants', text_position='start')))
    assert said == 'Pages where a line has aa. The words open the page. Other spellings count too.'


def test_the_other_side_of_the_leaf():
    here, there = _state(_line('aa')), _state(_line('bb', place='start'))
    assert _plain(search_sentence(here, there)).endswith(' And on the other side of the leaf, a line starts with bb.')
    assert ' Or, on the other side of the leaf, ' in search_sentence(here, there, 'OR')
    assert search_sentence(here, _state(_line(''))) == search_sentence(here)


def test_one_text_searches():
    assert _plain(search_sentence({'search_type': 'fuzzy', 'single_text': 'aa', 'text_position': 'line_end'})) == (
        'Pages that have aa, or nearly: a letter or two may differ. It closes a line.')
    assert 'something matches' in search_sentence({'search_type': 'regex', 'single_text': 'a.*b'})


def test_the_readers_words_are_escaped():
    said = search_sentence(_state(_line('<img src=x>')))
    assert '<img' not in said and '&lt;img src=x&gt;' in said
