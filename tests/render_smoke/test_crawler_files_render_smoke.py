# -*- coding: utf-8 -*-
"""Render-smoke: on the real application, a /static file asked for by its content hash is immutable,
an unstamped one keeps NiceGUI's hour, and robots.txt carries its Cache-Control and no session
cookie (tests/test_crawler_file_caching.py has the parts)."""
from __future__ import annotations

from tests.render_smoke.test_ai_listings_render import _run


def _get(path):
    async def driver(_user, client):
        response = await client.get(path)
        return response.status_code, dict(response.headers)
    return _run(driver)


def test_a_stamped_static_file_is_immutable_and_an_unstamped_one_is_not():
    from web.main import COMMON_STYLES
    stamped = COMMON_STYLES.split('href="', 1)[1].split('"', 1)[0]   # /static/common.css?v=<hash>
    status, headers = _get(stamped)
    assert status == 200 and headers['cache-control'] == 'public, max-age=31536000, immutable'
    status, headers = _get('/static/common.css')
    assert status == 200 and headers['cache-control'] == 'public, max-age=3600'


def test_robots_txt_on_the_real_application():
    status, headers = _get('/robots.txt')
    assert status == 200 and headers['cache-control'] == 'public, max-age=3600'
    assert 'set-cookie' not in headers
