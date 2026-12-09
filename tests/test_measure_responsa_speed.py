# -*- coding: utf-8 -*-
"""scripts/measure_responsa_speed.py: the parts its verdict rests on, without an index.

`compare` must call two runs the same only when every query/engine pair returned the same
rows, and say which pair differs; `fingerprint` must tell apart rows that show differently.
"""
from __future__ import annotations

import copy

from scripts.measure_responsa_speed import QUERIES, VERIFY_QUERIES, compare, fingerprint


def _row(uid='u1', snippet='<b>משה</b> ואהרן', span=(3, 7)):
    return {'uid': uid, 'display': {'id': 'T-S 1.1', 'source': 'CUL'}, 'scope': 'page',
            'snippet': snippet, 'raw_file_hl': snippet, 'cross_page': False,
            'page_highlights': [{'uid': uid, 'span': span}], 'highlight_pattern': 'משה',
            'full_text': 'משה ואהרן'}


def _run(rows_by_key, wall=10.0):
    return [{'engine': engine, 'key': key, 'query': key, 'rep': 0, 'wall': wall,
             'rows': len(rows), 'error': None, 'timeout': False,
             'phases': {'cross_agg': wall / 2}, 'fp': fingerprint(rows)}
            for (engine, key), rows in rows_by_key.items()]


def test_the_same_rows_are_identical_and_the_speed_up_is_reported():
    rows = {('regex', 'A1'): [_row()], ('re', 'A1'): [_row(), _row('u2')]}
    lines, ok = compare(_run(rows, wall=30.0), _run(rows, wall=10.0))
    assert ok
    assert any('| regex | A1 |' in line and '| 3.0 |' in line and '| yes |' in line for line in lines)


def test_any_shown_difference_is_a_difference():
    base = {('regex', 'A1'): [_row(), _row('u2')]}
    changes = [
        lambda rows: rows[0].update(snippet='<b>משה</b>'),
        lambda rows: rows[0]['page_highlights'][0].update(span=(3, 8)),
        lambda rows: rows[0].update(full_text='משה'),
        lambda rows: rows.reverse(),
        lambda rows: rows.pop(),
    ]
    for change in changes:
        after = copy.deepcopy(base)
        change(after[('regex', 'A1')])
        lines, ok = compare(_run(base), _run(after))
        assert not ok
        assert any('| NO |' in line for line in lines)


def test_an_error_a_timeout_or_a_missing_pair_is_not_identical():
    rows = {('regex', 'A1'): [_row()], ('re', 'A1'): [_row()]}
    errored = _run(rows)
    errored[0]['error'] = 'InterruptedError: timed out'
    assert not compare(_run(rows), errored)[1]
    timed_out = _run(rows)
    timed_out[1]['timeout'] = True
    assert not compare(_run(rows), timed_out)[1]
    assert not compare(_run(rows), _run({('regex', 'A1'): [_row()]}))[1]
    assert not compare(_run({('regex', 'A1'): [_row()]}), _run(rows))[1]


def test_the_measured_queries_cover_and_line_and_controls():
    kinds = {kind for _key, _query, kind in QUERIES}
    assert kinds == {'baseline', 'and', 'line'}
    assert len({key for key, _q, _k in QUERIES}) == len(QUERIES)
    assert any('AND' in q for q in VERIFY_QUERIES) and any('|' in q for q in VERIFY_QUERIES)
