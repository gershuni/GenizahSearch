"""The static sitemap leaves out /help while /help carries noindex.

A sitemap that lists a noindex page sends search engines two contradicting
signals; Search Console reports it as "Submitted URL marked 'noindex'".
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.discovery
from web.api import init_api_routes

HELP_EN = '<loc>https://genizahsearch.com/help</loc>'


def _static_sitemap() -> str:
    bare = FastAPI()
    init_api_routes(app_override=bare)
    response = TestClient(bare).get('/sitemap-static.xml')
    assert response.status_code == 200
    return response.text


@pytest.mark.parametrize('noindex', [True, False])
def test_help_is_listed_exactly_when_it_may_be_indexed(monkeypatch, noindex):
    monkeypatch.setattr(web.discovery, 'discovery_methods_noindex', lambda: noindex)
    sitemap = _static_sitemap()
    assert (HELP_EN in sitemap) is (not noindex)
    assert ('https://genizahsearch.com/help?lang=he' in sitemap) is (not noindex)
    # The other pages stay either way.
    assert '<loc>https://genizahsearch.com/about</loc>' in sitemap
    assert '<loc>https://genizahsearch.com/start</loc>' in sitemap
