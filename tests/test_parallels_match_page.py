# -*- coding: utf-8 -*-
"""A comment, a question or a correction made from a parallel is about the page that matched, not page 1
(web/pages/parallels.py::_match_page)."""
from __future__ import annotations

import ast
import pathlib
from types import SimpleNamespace

import pytest

from web.pages import parallels


@pytest.mark.parametrize('parsed,expected', [
    ({'fl_id': 'FL1', 'ie_id': 'IE7', 'p_num': '12'}, {'page_number': 12, 'ie_id': 'IE7'}),
    ({'fl_id': 'FL1'}, {'page_number': None, 'ie_id': None}),
])
def test_the_page_comes_from_the_match(monkeypatch, parsed, expected):
    meta = SimpleNamespace(parse_full_id_components=lambda _header: parsed)
    monkeypatch.setattr(parallels, 'state', SimpleNamespace(meta_mgr=meta))
    assert parallels._match_page({'raw_header': 'x'}) == expected


def test_every_writing_button_of_a_result_asks_for_it():
    tree = ast.parse(pathlib.Path(parallels.__file__).read_text(encoding='utf-8'))
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
             and getattr(node.func, 'id', '') in ('create_comment_button', 'create_edit_button')]
    assert len(calls) == 4
    for call in calls:
        given = ' '.join(ast.unparse(keyword) for keyword in call.keywords)
        assert '**_match_page(item)' in given or (
            "page_number=_match_page(item)['page_number']" in given and "ie_id=_match_page(item)['ie_id']" in given), given
