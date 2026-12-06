# -*- coding: utf-8 -*-
"""The crawler files are built once and say how long they may be kept (web/sitemap_cache.py).

- A manuscript sitemap chunk is built once per catalogue and kept gzip-compressed; a client that
  accepts gzip gets those bytes, one that does not gets the same text.
- The sorted ids are kept only once the catalogue has been read to the end: during the
  background read the index lists no manuscript chunk and nothing is kept.
- robots.txt, llms.txt and the sitemaps send a Cache-Control, and no session cookie (with one,
  Cloudflare would keep none of them).
- A /static file asked for by its content hash is immutable for a year.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.responses import PlainTextResponse

import web.sitemap_cache as sitemap_cache
from web.api import init_api_routes
from web.framework_patches import (
    IMMUTABLE_CACHE_CONTROL,
    _CacheSafeRequestTrackingMiddleware,
    _CacheSafeSessionMiddleware,
    _skips_session,
    versioned_static_cache_control,
)
from web.state import state

IDS = [f'99{n:016d}' for n in range(sitemap_cache.CHUNK_SIZE + 1)]   # two chunks


class Catalogue(SimpleNamespace):
    def catalogue_loaded(self):
        return self.loaded


@pytest.fixture
def site(monkeypatch):
    catalogue = Catalogue(csv_bank={sys_id: {} for sys_id in IDS}, loaded=True)
    monkeypatch.setattr(state, 'meta_mgr', catalogue)
    bare = FastAPI()
    init_api_routes(app_override=bare)
    return TestClient(bare), catalogue


def test_a_chunk_is_built_once_and_sent_compressed(site, monkeypatch):
    client, _ = site
    built = []
    real = sitemap_cache.chunk_xml
    monkeypatch.setattr(sitemap_cache, 'chunk_xml', lambda ids: built.append(len(ids)) or real(ids))
    first = client.get('/sitemap-manuscripts-0.xml', headers={'Accept-Encoding': 'gzip'})
    again = client.get('/sitemap-manuscripts-0.xml', headers={'Accept-Encoding': 'gzip'})
    plain = client.get('/sitemap-manuscripts-0.xml', headers={'Accept-Encoding': 'identity'})
    assert built == [sitemap_cache.CHUNK_SIZE]
    assert first.headers['content-encoding'] == 'gzip' and 'content-encoding' not in plain.headers
    assert first.text == again.text == plain.text   # the test client decodes the gzip
    # each manuscript twice: its English address and its Hebrew one (web/language_address.py)
    assert plain.text.count('<loc>') == 2 * sitemap_cache.CHUNK_SIZE and f'sys_id={IDS[0]}</loc>' in plain.text
    for response in (first, plain):
        assert response.headers['cache-control'] == sitemap_cache.SITEMAP_CACHE_CONTROL
        assert response.headers['vary'] == 'Accept-Encoding'
    last = client.get('/sitemap-manuscripts-1.xml')
    assert last.text.count('<loc>') == 2 and f'sys_id={IDS[-1]}</loc>' in last.text
    past = client.get('/sitemap-manuscripts-2.xml')
    assert past.status_code == 200 and '<loc>' not in past.text


def test_nothing_is_kept_while_the_catalogue_is_read(site):
    client, catalogue = site
    catalogue.loaded = False
    index = client.get('/sitemap.xml')
    assert 'sitemap-manuscripts' not in index.text
    assert index.headers['cache-control'] == 'no-store'
    chunk = client.get('/sitemap-manuscripts-0.xml')
    assert '<loc>' not in chunk.text and chunk.headers['cache-control'] == 'no-store'
    catalogue.loaded = True
    index = client.get('/sitemap.xml')
    assert index.text.count('sitemap-manuscripts-') == 2
    assert index.headers['cache-control'] == sitemap_cache.SITEMAP_CACHE_CONTROL
    # Kept from then on: rows the catalogue no longer has stay listed until a restart
    catalogue.csv_bank.clear()
    assert client.get('/sitemap.xml').text.count('sitemap-manuscripts-') == 2


@pytest.mark.parametrize('path,cache', [
    ('/robots.txt', sitemap_cache.ROBOTS_CACHE_CONTROL),
    ('/llms.txt', sitemap_cache.ROBOTS_CACHE_CONTROL),
    ('/sitemap-static.xml', sitemap_cache.SITEMAP_CACHE_CONTROL),
])
def test_each_crawler_file_says_how_long_it_may_be_kept(site, path, cache):
    client, _ = site
    assert client.get(path).headers['cache-control'] == cache


@pytest.mark.parametrize('path', ['/robots.txt', '/llms.txt', '/sitemap.xml', '/sitemap-static.xml',
                                  '/sitemap-manuscripts-0.xml', '/sitemap-manuscripts-12.xml'])
def test_the_crawler_files_get_no_session(path):
    assert _skips_session(path)

    async def app(scope, receive, send):
        assert 'session' not in scope
        await PlainTextResponse('file')(scope, receive, send)

    stack = _CacheSafeSessionMiddleware(_CacheSafeRequestTrackingMiddleware(app), secret_key='test-secret')
    response = TestClient(stack).get(path, headers={'Cookie': 'session=an-existing-cookie'})
    assert response.status_code == 200 and 'set-cookie' not in response.headers


@pytest.mark.parametrize('path', ['/robots.txt.bak', '/sitemap-manuscripts-x.xml', '/sitemap.xml/', '/llms.txtx',
                                  '/sitemaps.xml', '/browse'])
def test_nothing_else_loses_its_session(path):
    assert not _skips_session(path)


def test_a_static_file_by_its_content_hash_is_immutable():
    assert versioned_static_cache_control('/static/common.css', '0123abcd45', 200) == IMMUTABLE_CACHE_CONTROL
    assert 'immutable' in IMMUTABLE_CACHE_CONTROL and 'max-age=31536000' in IMMUTABLE_CACHE_CONTROL
    for path, version, status in [
        ('/static/common.css', None, 200),           # no stamp
        ('/static/common.css', '0', 200),            # a missing file's fallback stamp
        ('/static/common.css', '11.6.1', 200),       # the app version
        ('/static/common.css', '0123abcd45', 404),
        ('/static/common.css', '0123abcd45', 304),
        ('/browse', '0123abcd45', 200),
    ]:
        assert versioned_static_cache_control(path, version, status) is None, (path, version, status)


@pytest.mark.parametrize('header,gzip_ok', [
    ('gzip', True),
    ('gzip, deflate, br', True),
    ('GZIP;q=0.5', True),
    ('*', True),
    ('br, *;q=0.1', True),
    ('*;q=1, gzip;q=0', False),     # an explicit refusal wins over the wildcard, in either order
    ('gzip;q=0, *;q=1', False),
    ('gzip;q=0.000', False),
    ('*;q=0', False),
    ('identity', False),
    ('', False),
    (None, False),
    ('deflate, br', False),
])
def test_the_whole_accept_encoding_header_decides(header, gzip_ok):
    assert sitemap_cache.accepts_gzip(header) is gzip_ok


def test_a_refused_gzip_gets_the_text_and_every_chunk_answer_varies_on_the_header(site):
    client, _ = site
    for header, encoded in (('*;q=1, gzip;q=0', False), ('gzip', True), ('identity', False)):
        response = client.get('/sitemap-manuscripts-0.xml', headers={'Accept-Encoding': header})
        assert ('content-encoding' in response.headers) is encoded, header
        assert response.headers['vary'] == 'Accept-Encoding', header
        assert response.text.count('<loc>') == 40000


def test_repeated_accept_encoding_fields_are_read_as_one(site):
    """Two Accept-Encoding fields mean what their comma-joined form means: "*;q=1" then
    "gzip;q=0" refuses gzip, as "*;q=1, gzip;q=0" does."""
    client, _ = site
    response = client.get('/sitemap-manuscripts-0.xml',
                          headers=[('Accept-Encoding', '*;q=1'), ('Accept-Encoding', 'gzip;q=0')])
    assert 'content-encoding' not in response.headers
    assert response.headers['vary'] == 'Accept-Encoding' and response.text.count('<loc>') == 40000
    accepted = client.get('/sitemap-manuscripts-0.xml',
                          headers=[('Accept-Encoding', 'br'), ('Accept-Encoding', 'gzip')])
    assert accepted.headers['content-encoding'] == 'gzip'
