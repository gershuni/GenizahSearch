# -*- coding: utf-8 -*-
"""Render-smoke: an address with a trailing slash moves to the one without it for good.

Starlette's router answers ``/about/`` with a 307 to ``/about`` (redirect_slashes), a temporary
move, so a search engine kept both. ``web/main.py::_mark_non_document_paths_noindex`` makes that
redirect, and only that one, a 308.
"""
from __future__ import annotations

import pytest

from tests.render_smoke.test_ai_listings_render import _run


def _get(path, method='GET'):
    async def driver(_user, client):
        response = await client.request(method, path)
        return response.status_code, response.headers.get('location')
    return _run(driver)


@pytest.mark.parametrize('path,target', [('/about/', '/about'), ('/help/', '/help'),
                                         ('/browse/?sys_id=990053927650205171', '/browse?sys_id=990053927650205171')])
def test_a_trailing_slash_is_a_permanent_redirect(path, target):
    status, location = _get(path)
    assert status == 308
    assert location.endswith(target)


def test_other_redirects_are_unchanged():
    status, location = _get('/chatgpt')
    assert status == 307 and location   # web/ai_listings.py: where it leads changes with the listings
