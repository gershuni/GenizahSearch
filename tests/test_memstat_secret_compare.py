# -*- coding: utf-8 -*-
"""The `/_internal/*` diagnostics compare their secret header in constant time.

`web/main.py::_memstat_secret_matches` is the one comparison all three routes use
(`secrets.compare_digest`); an absent, empty or non-text header is refused without raising.
"""
from __future__ import annotations

import ast
import os

import pytest
from fastapi import HTTPException

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def web_main(monkeypatch):
    import web.main as web_main
    monkeypatch.setattr(web_main, '_MEMSTAT_SECRET', 's3cret-value')
    return web_main


@pytest.mark.parametrize('given,ok', [
    ('s3cret-value', True),
    ('s3cret-valuE', False),
    ('s3cret-value ', False),
    ('', False),
    (None, False),
    (b's3cret-value', False),
    (123, False),
    ('ש3cret-value', False),      # not ASCII: compared as bytes, no TypeError
])
def test_the_comparison(web_main, given, ok):
    assert web_main._memstat_secret_matches(given) is ok


def test_an_unset_secret_matches_nothing(web_main, monkeypatch):
    monkeypatch.setattr(web_main, '_MEMSTAT_SECRET', '')
    assert web_main._memstat_secret_matches('') is False


@pytest.mark.parametrize('endpoint', ['_memstat_endpoint', '_objgraph_endpoint', '_tracemalloc_endpoint'])
def test_each_route_refuses_a_wrong_header(web_main, endpoint):
    with pytest.raises(HTTPException) as e:
        getattr(web_main, endpoint)(x_memstat_secret='wrong')
    assert e.value.status_code == 401


def test_no_route_compares_the_secret_with_an_operator():
    with open(os.path.join(REPO, 'web', 'main.py'), encoding='utf-8') as fh:
        tree = ast.parse(fh.read())
    bad = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Compare)
           and any(isinstance(n, ast.Name) and n.id == '_MEMSTAT_SECRET' for n in [node.left, *node.comparators])]
    assert not bad, f'web/main.py compares _MEMSTAT_SECRET with ==/!= at lines {bad}'
