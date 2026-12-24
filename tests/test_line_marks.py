# -*- coding: utf-8 -*-
"""The | a reader types beside a word: it starts a line, or ends one (shared/line_marks.py), in every search of
the Joins Lab."""
from __future__ import annotations

import pytest
from nicegui import ui

from shared.line_marks import edges, lines_of, marked_lines


@pytest.mark.parametrize('text, lines', [
    ('aa bb', [('aa bb', False, False)]),
    ('|aa bb', [('aa bb', True, False)]),
    ('aa bb|', [('aa bb', False, True)]),
    ('|aa bb|', [('aa bb', True, True)]),
    (' | aa bb ', [('aa bb', True, False)]),                 # a space after it is what people type
    ('aa bb | ', [('aa bb', False, True)]),
    ('aa | bb', [('aa', False, False), ('bb', False, False)]),
    ('aa| |bb', [('aa', False, True), ('bb', True, False)]),
    ('aa |bb cc| dd', [('aa', False, False), ('bb cc', True, True), ('dd', False, False)]),
    ('|', []), ('', []), (None, []),
])
def test_the_lines_of_a_text(text, lines):
    assert lines_of(text) == lines


def test_a_box_that_is_one_line_has_only_its_edges():
    assert edges('|aa | bb') == ('aa bb', True, False) and edges(' ') == ('', False, False)


def _line(*terms, **kw):
    return {'words': [{'term': t, 'mods': {}, 'gap_to_next_word': 0} for t in terms],
            'line_start': False, 'line_end': False, 'gap_to_next_line': 0, **kw}


def test_the_forms_lines_take_their_marks():
    one, = marked_lines([_line('|aa', 'bb|')])
    assert [w['term'] for w in one['words']] == ['aa', 'bb'] and one['line_start'] and one['line_end']
    first, second = marked_lines([_line('aa| bb', gap_to_next_line=2, line_start=True)])
    assert (first['line_start'], first['line_end'], first['gap_to_next_line']) == (True, True, 0)
    assert (second['line_start'], second['line_end'], second['gap_to_next_line']) == (False, False, 2)
    plain = [_line('aa'), _line('')]
    assert marked_lines(plain) == plain


@pytest.mark.parametrize('boxes, lines', [
    (('aa|', '|bb'), [('aa', False, True), ('bb', True, False)]),
    (('aa|', 'bb', 'cc'), [('aa', False, True), ('bb cc', False, False)]),
    (('aa', '|bb', 'cc|'), [('aa', False, False), ('bb cc', True, True)]),
    (('aa', '|', 'bb'), [('aa', False, False), ('bb', False, False)]),
    (('|', 'aa', 'bb', '|'), [('aa bb', True, True)]),
    (('aa', 'bb| |cc', 'dd'), [('aa bb', False, True), ('cc dd', True, False)]),
    (('|', ''), []),
])
def test_a_lines_end_between_two_boxes_is_kept(boxes, lines):
    found = marked_lines([_line(*boxes, gap_to_next_line=2)])
    assert [(' '.join(w['term'] for w in f['words']), f['line_start'], f['line_end']) for f in found] == lines
    assert [f['gap_to_next_line'] for f in found] == [0] * (len(lines) - 1) + [2] * bool(lines)


# ---- the simple search ---------------------------------------------------------------------

def _asked(text, kind='exact', gap=0, variants=False):
    from web.components.joins_simple import SimpleForm
    from web.pages.joins_lab import _built_query
    with ui.column():
        form = SimpleForm(on_submit=lambda: None, on_change=lambda: None)
    form.input.value, form.gap.value = text, gap
    form._set_kind(kind)
    query, mode, options, place = _built_query(form.query(variants), form.place(), {})
    return query, mode, bool(options), place


@pytest.mark.parametrize('kind, text, asked', [
    ('exact', 'aa bb', ('aa bb', 'literal', False, None)),
    ('exact', '|aa bb', ('|aa bb', 'exact', True, None)),        # not one text at 'line_start': see joins_simple
    ('variants', 'aa bb|', ('aa bb|', 'variants', True, None)),
    ('fuzzy', '|aa', ('aa', 'fuzzy', False, 'line_start')),
    ('exact', 'aa| |bb', ('aa| [|0] |bb', 'exact', True, None)),
    ('exact', '|aa|', ('|aa|', 'exact', True, None)),
    ('responsa', '#aa| (b/c)', ('#aa| (b/c)', 'exact', True, None)),
    ('regex', 'aa|bb', ('aa|bb', 'Regex', False, None)),                            # there it is "or"
])
def test_a_simple_search_reads_it(kind, text, asked):
    assert _asked(text, kind) == asked


def test_words_between_hold_within_a_line():
    assert _asked('aa bb| |cc', gap=2)[0] == 'aa [2] bb| [|0] |cc'


def test_the_hint_stands_by_the_box_where_it_is_read_in_full():
    from web.components.joins_simple import SimpleForm
    with ui.column():
        form = SimpleForm(on_submit=lambda: None, on_change=lambda: None)
    assert form._hint.visible and '|' in form._hint.content
    for kind in ('fuzzy', 'regex'):
        form._set_kind(kind)
        assert not form._hint.visible


def test_the_simple_search_says_it_in_words():
    from web.components.joins_simple import simple_sentence
    from web.translations import tr
    said = simple_sentence({'q': '|aa', 'type': 'exact', 'gap': 0}, False)
    assert '|' not in said and said == tr('Pages where {clauses}.').format(
        clauses=tr('a line starts with {words}').format(words='<b dir="rtl" translate="no">aa</b>'))
    assert tr('It opens a line.') in simple_sentence({'q': '|aa', 'type': 'fuzzy', 'gap': 0}, False)


# ---- line by line --------------------------------------------------------------------------

@pytest.mark.parametrize('kind, query, place', [
    ('exact', '|aa bb', None), ('variants', '|aa bb', None), ('fuzzy', 'aa bb', 'line_start')])
def test_line_by_line_reads_it_too(kind, query, place):
    from web.components.joins_builder import create_joins_builder
    from web.pages.joins_lab import _built_query
    for typed in (True, False) if kind != 'fuzzy' else (True,):        # typed, or chosen with "Starts it"
        with ui.column():
            form = create_joins_builder()
        form['set_state']({'search_type': kind, **({'single_text': '|aa bb'} if kind == 'fuzzy' else {
            'lines_state': [_line('|aa bb' if typed else 'aa bb', line_start=not typed)]})})
        asked = _built_query(form['build_query'](), form['get_text_position'](), {})
        assert (asked[0], asked[3]) == (query, place)


def test_two_lines_typed_with_it():
    from web.components.joins_builder import create_joins_builder
    from web.pages.joins_lab import _built_query
    with ui.column():
        form = create_joins_builder()
    form['set_state']({'search_type': 'exact', 'lines_state': [_line('aa|'), _line('|bb', 'cc')]})
    query = _built_query(form['build_query'](), form['get_text_position'](), {})[0]
    assert query == 'aa| [|0] |bb cc'


@pytest.mark.parametrize('typed', ['aa [|3] bb', 'aa| [|0] |bb'])
def test_lines_apart_typed_in_advanced_stay_as_typed(typed):
    from web.components.joins_builder import create_joins_builder
    from web.pages.joins_lab import _built_query
    with ui.column():
        form = create_joins_builder()
    form['set_state']({'search_type': 'responsa', 'lines_state': [_line(typed)]})
    assert _built_query(form['build_query'](), form['get_text_position'](), {})[0] == typed


def test_the_sentence_and_the_marks_follow_it():
    from web.pages.joins_sentence import hit_lines, search_sentence
    typed = {'search_type': 'exact', 'lines_state': [_line('aa|'), _line('|bb')]}
    chosen = {'search_type': 'exact', 'lines_state': [_line('aa', line_end=True), _line('bb', line_start=True)]}
    assert search_sentence(typed) == search_sentence(chosen) and hit_lines(typed) == hit_lines(chosen) != []
    assert search_sentence({'search_type': 'exact', 'lines_state': [_line('|aa|')]}) != search_sentence(
        {'search_type': 'exact', 'lines_state': [_line('|aa')]})
