# -*- coding: utf-8 -*-
"""The Joins Lab's simple search (web/components/joins_simple.py)."""
from __future__ import annotations

import pytest
from nicegui import ui

from web.components.joins_simple import SimpleForm, simple_sentence


def _form():
    changes = []
    with ui.column():
        form = SimpleForm(on_submit=lambda: None, on_change=lambda: changes.append(1))
    return form, changes


def test_a_phrase_is_the_search_pages_own_search():
    form, changes = _form()
    assert form.is_empty()
    form.input.value = ' aa bb '
    form.gap.value = 2
    assert changes and form.query(False) == {'kind': 'simple', 'mode': 'exact', 'query': 'aa bb'}
    assert form.between() == 2 and form.place() == 'anywhere'


@pytest.mark.parametrize('kind, mode', [('variants', 'variants'), ('fuzzy', 'fuzzy'), ('regex', 'Regex')])
def test_each_kind_has_the_engines_mode(kind, mode):
    form, _changes = _form()
    form.input.value = 'aa'
    form._set_kind(kind)
    assert form.query(True) == {'kind': 'simple', 'mode': mode, 'query': 'aa'}


@pytest.mark.parametrize('variants', [True, False])
def test_advanced_reads_its_signs(variants):
    form, _changes = _form()
    form.input.value = '#aa'
    form.gap.value = 3
    form._set_kind('responsa')
    asked = form.query(variants)
    assert form.between() == 0 and asked['kind'] == 'responsa' and asked['side'].variants is variants
    assert [row.term for row in asked['side'].rows] == ['#aa']
    assert not form._gap_field.visible       # [N] says it there


def test_what_it_keeps_comes_back_and_a_reset_clears_it():
    form, _changes = _form()
    form.restore({'q': 'aa bb', 'type': 'fuzzy', 'gap': 1})
    assert form.state() == {'q': 'aa bb', 'type': 'fuzzy', 'gap': 1}
    form.restore({'q': 7, 'type': 'nothing', 'gap': 'x'})
    assert form.state() == {'q': '', 'type': 'exact', 'gap': 0}


def test_the_first_or_the_last_lines_of_the_page():
    form, changes = _form()
    form.input.value = 'aa'
    form._set_page('first')
    assert form.place() == 'first_lines' and form.state()['page'] == 'first' and changes
    form.input.value = '|aa'
    assert form.query(False)['kind'] == 'responsa' and form.place() == 'first_lines'     # its | is in the query
    form._set_kind('fuzzy')
    form._set_page('last')
    assert form.place() == 'last_lines+line_start'
    form.restore({'q': 'aa', 'page': 'last'})
    assert form.place() == 'last_lines'
    form.reset()
    assert form.page == 'anywhere' and 'page' not in form.state()
    said = {simple_sentence({'q': 'a', 'type': kind, 'page': page}, False) for kind in ('exact', 'fuzzy', 'regex')
            for page in ('anywhere', 'first', 'last')}
    assert len(said) == 9


def test_the_place_reaches_the_engine():
    from web.pages.joins_lab import _built_query
    form, _changes = _form()
    form._set_page('last')
    for typed, mode in (('aa bb', None), ('|aa', None)):
        form.input.value = typed
        assert _built_query(form.query(False), form.place(), {})[3] == 'last_lines'


def test_the_search_in_words():
    assert simple_sentence({'q': ''}, False) == ''
    said = simple_sentence({'q': '<i> b', 'type': 'variants', 'gap': 2}, False)
    assert '&lt;i&gt; b' in said and '2' in said and '<i>' not in said
    assert simple_sentence({'q': 'a', 'type': 'responsa', 'gap': 0}, True) != simple_sentence(
        {'q': 'a', 'type': 'responsa', 'gap': 0}, False)
