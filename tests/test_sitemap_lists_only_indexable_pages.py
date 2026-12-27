"""The static sitemap leaves out the topic of Help that has the confidence bands while it carries noindex.

A sitemap that lists a noindex page sends search engines two contradicting
signals; Search Console reports it as "Submitted URL marked 'noindex'".
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.discovery
from web.api import init_api_routes

TOPIC = 'https://genizahsearch.com/help/catalog'


def _static_sitemap() -> str:
    bare = FastAPI()
    init_api_routes(app_override=bare)
    response = TestClient(bare).get('/sitemap-static.xml')
    assert response.status_code == 200
    return response.text


@pytest.mark.parametrize('noindex', [True, False])
def test_the_topic_is_listed_exactly_when_it_may_be_indexed(monkeypatch, noindex):
    monkeypatch.setattr(web.discovery, 'discovery_methods_noindex', lambda: noindex)
    sitemap = _static_sitemap()
    assert (f'<loc>{TOPIC}</loc>' in sitemap) is (not noindex)
    assert (f'{TOPIC}?lang=he' in sitemap) is (not noindex)
    # The other pages stay either way, Help's among them; all of Help on one page is never listed.
    assert '<loc>https://genizahsearch.com/help</loc>' in sitemap
    assert '<loc>https://genizahsearch.com/help/reading</loc>' in sitemap and '/help/all' not in sitemap
    assert '<loc>https://genizahsearch.com/about</loc>' in sitemap
    assert '<loc>https://genizahsearch.com/start</loc>' in sitemap
