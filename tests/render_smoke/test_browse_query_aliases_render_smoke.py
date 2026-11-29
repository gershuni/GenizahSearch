# -*- coding: utf-8 -*-
"""Render-smoke: /browse reads ``q``, ``query`` and ``search`` as the shelfmark (PR 3d).

A server log showed about 45 requests that put a shelfmark in ``q`` (``/browse?q=L-G Bib.VI.26``). The page ignored
the name and answered 200 with an empty Browse. Now, when neither ``sys_id`` nor
``shelfmark`` is given, the first of ``q``, ``query``, ``search`` that holds a value is the
shelfmark. ``text`` and ``term`` are not read. ``fl_id`` keeps its place as the page locator.

Each test requests the real page and records what it hands to the Browse page factory, so it
checks the route's reading of the address and nothing of the page below it.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import quote

import pytest

from tests.render_smoke.test_ai_listings_render import _run
from web.state import state

SID = '990053927650205171'
SHELFMARK = 'L-G Bib.VI.26'
CATALOGUE = SimpleNamespace(csv_bank={SID: {'shelfmark': SHELFMARK, 'library_code': 'CUL', 'title': ''}})


def _open(params):
    """(status, served HTML, what /browse asked the page factory for) for ``params``, in order."""
    address = '/browse?' + '&'.join(f'{name}={quote(value, safe="")}' for name, value in params)
    asked = []

    async def driver(_user, client):
        response = await client.get(address)
        return response.status_code, response.text

    with patch.object(state, 'meta_mgr', CATALOGUE), \
            patch('web.pages.browse.create_browse_page', lambda **kwargs: asked.append(kwargs)):
        status, page = _run(driver)
    assert len(asked) == 1, asked
    return status, page, asked[0]


def _opened(params):
    status, _page, asked = _open(params)
    assert status == 200
    return asked['initial_sys_id'], asked['initial_shelfmark'], asked['initial_fl_id']


@pytest.mark.parametrize('name', ['q', 'query', 'search'])
def test_each_alias_is_read_as_the_shelfmark(name):
    assert _opened([(name, SHELFMARK)]) == (None, SHELFMARK, None)


@pytest.mark.parametrize('name', ['text', 'term'])
def test_text_and_term_are_not_read(name):
    assert _opened([(name, SHELFMARK)]) == (None, None, None)


@pytest.mark.parametrize('params,expected', [
    # sys_id first: the alias is not read at all.
    ([('q', 'A'), ('sys_id', SID)], (SID, None, None)),
    ([('search', 'A'), ('sys_id', SID)], (SID, None, None)),
    # then shelfmark
    ([('q', 'A'), ('shelfmark', 'B')], (None, 'B', None)),
    ([('search', 'A'), ('shelfmark', 'B')], (None, 'B', None)),
    # then q, query, search, whatever their order in the address
    ([('query', 'B'), ('q', 'A')], (None, 'A', None)),
    ([('search', 'B'), ('q', 'A')], (None, 'A', None)),
    ([('search', 'B'), ('query', 'A')], (None, 'A', None)),
    # an empty one is not given
    ([('q', ''), ('query', 'A')], (None, 'A', None)),
    ([('shelfmark', ' '), ('q', 'A')], (None, 'A', None)),
    # and a blank sys_id is not handed on, or Browse would try to open it first
    ([('sys_id', ' '), ('q', 'A')], (None, 'A', None)),
])
def test_the_order_is_sys_id_shelfmark_q_query_search(params, expected):
    assert _opened(params) == expected


def test_fl_id_keeps_its_place_as_the_page_locator():
    assert _opened([('fl_id', 'FL777'), ('q', SHELFMARK)]) == (None, SHELFMARK, 'FL777')


def test_a_system_number_given_as_q_opens_that_manuscript():
    # As /browse?shelfmark=<system number> always has.
    assert _opened([('q', SID)]) == (SID, None, None)


def test_an_alias_never_reaches_the_page_as_markup():
    # The head tags still go through web/browse_head.py; with no sys_id they are the generic ones.
    status, page, _asked = _open([('q', 'X</script><i id=probe>')])
    assert status == 200
    assert '<i id=probe>' not in page
