# -*- coding: utf-8 -*-
"""Web Joins Lab: a single-line Exact search is the website's whole-word Exact.

As with the public API's 'exact', the single-line
search sends its mode through ``web.pages.search_state.engine_mode``, so Exact
reaches the engine as 'literal'. The Responsa-style branch keeps its own
'exact' / 'variants' (its structured query is the Responsa engine's), and
both reach the one ``execute_search`` call through ``mode_str``.
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

from web.pages.search_state import engine_mode

JOINS_LAB = Path(__file__).resolve().parents[1] / 'web' / 'pages' / 'joins_lab.py'


def _asked(q, place='anywhere'):
    from web.pages.joins_lab import _built_query
    return _built_query(q, place, {'flex_spacing': True, 'bidirectional': False})


def test_one_plain_text_goes_through_engine_mode():
    assert _asked({'kind': 'simple', 'mode': 'exact', 'query': 'aa'}) == ('aa', 'literal', None, None)
    assert _asked({'kind': 'simple', 'mode': 'fuzzy', 'query': 'aa'}, 'line_start')[1:] == ('fuzzy', None, 'line_start')


def test_lines_of_words_keep_their_own_exact():
    from shared.joins_lab import BuilderRow, SideQuery
    row = BuilderRow(term='aa')
    query, mode, options, place = _asked({'kind': 'responsa', 'side': SideQuery(rows=(row,), page_position='start')})
    assert (query, mode, place) == ('aa', 'exact', 'start') and options['flex_spacing'] is True
    assert _asked({'kind': 'responsa', 'side': SideQuery(rows=(row,), variants=True)})[1] == 'variants'


@pytest.mark.parametrize('q', [{'kind': 'simple', 'mode': 'exact', 'query': ''}, {'kind': 'responsa', 'side': None}])
def test_nothing_to_run_says_why(q):
    from web.translations import tr
    with pytest.raises(ValueError) as said:
        _asked(q)
    assert tr(str(said.value))


def test_the_search_runs_with_mode_str():
    tree = ast.parse(JOINS_LAB.read_text(encoding='utf-8'))
    modes = [ast.unparse(kw.value) for node in ast.walk(tree)
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
             and node.func.attr == 'execute_search'
             for kw in node.keywords if kw.arg == 'mode']
    assert modes == ['mode_str'], modes


def test_engine_mode_maps_only_exact():
    assert engine_mode('exact') == 'literal'
    for mode in ('variants', 'variants_extended', 'fuzzy', 'Regex', 'Responsa'):
        assert engine_mode(mode) == mode
