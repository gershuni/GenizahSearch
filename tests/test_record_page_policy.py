# -*- coding: utf-8 -*-
"""Who may fetch the plain record page, and what it leaves behind (AI traffic PR 3a).

- robots.txt, as served and read by the standard library's parser: /manuscript is refused to
  the crawlers that collect text and to the Internet Archive, and allowed to the fetchers
  that act on a person's request, whose group repeats every other rule;
- the archive crawlers are refused /manuscript at run time too, and it is never indexed;
- through the application's real session middlewares, it never sets or reissues a cookie.
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from urllib.robotparser import RobotFileParser

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from web.crawler_visibility import (
    PERSON_FETCHER_ROBOTS_AGENTS,
    should_block_archive_request,
    should_mark_noindex,
)
from web.framework_patches import (
    _CacheSafeRequestTrackingMiddleware,
    _CacheSafeSessionMiddleware,
    _is_public_cacheable_asset_path,
)
from web.state import state

RECORD = f'/manuscript/{fx.SYS}'
PAGE = f'/manuscript/{fx.SYS}/page/{fx.P1}'   # one page's text (PR 3e)
WHOLE = f'/manuscript/{fx.SYS}/text'         # the whole manuscript's text
TRAINING = ('GPTBot', 'ClaudeBot', 'CCBot')
ARCHIVE = 'archive.org_bot'
UNNAMED = 'SomeNewCrawler/1.0'
PERSON = ('ChatGPT-User', 'Claude-User', 'Perplexity-User')


@pytest.fixture(scope='module')
def robots():
    from web.api import init_api_routes
    app = FastAPI()
    init_api_routes(app_override=app)
    with TestClient(app) as client:
        response = client.get('/robots.txt')
    assert response.status_code == 200
    parser = RobotFileParser()
    parser.parse(response.text.splitlines())
    return parser, response.text


def test_the_person_fetchers_are_named_in_one_place():
    assert PERSON_FETCHER_ROBOTS_AGENTS == PERSON


@pytest.mark.parametrize('agent', TRAINING + (ARCHIVE, UNNAMED))
def test_the_record_page_is_refused_to_collecting_crawlers(robots, agent):
    parser, _ = robots
    assert not parser.can_fetch(agent, RECORD)
    assert not parser.can_fetch(agent, '/manuscript?shelfmark=T-S%2012.123')
    assert not parser.can_fetch(agent, PAGE)
    assert not parser.can_fetch(agent, WHOLE)


@pytest.mark.parametrize('agent', PERSON)
def test_the_record_page_is_allowed_to_person_fetchers(robots, agent):
    parser, _ = robots
    assert parser.can_fetch(agent, RECORD)
    assert parser.can_fetch(agent, '/manuscript?shelfmark=T-S%2012.123')
    assert parser.can_fetch(agent, PAGE)
    assert parser.can_fetch(agent, WHOLE)


@pytest.mark.parametrize('agent', TRAINING + (ARCHIVE, UNNAMED) + PERSON)
def test_every_group_keeps_the_other_rules(robots, agent):
    parser, _ = robots
    for path in ('/api/search', '/admin', '/auth/login', '/profile', '/settings',
                 '/corrections', '/lists', '/reset-hints'):
        assert not parser.can_fetch(agent, path), (agent, path)
    assert parser.can_fetch(agent, '/browse?sys_id=990053927650205171')
    assert parser.can_fetch(agent, '/')


def test_no_group_opens_with_allow_all_or_breaks_on_an_empty_line(robots):
    _, text = robots
    groups = text.split('\n\n')
    for group in groups:
        lines = [line for line in group.splitlines() if line and not line.startswith('#')]
        if not lines or lines[0].startswith('Sitemap:'):
            continue
        agents = [line for line in lines if line.startswith('User-agent:')]
        rules = [line for line in lines if not line.startswith('User-agent:')]
        assert agents and rules, group
        assert lines[:len(agents)] == agents, group   # the agents first, then the rules
        assert rules[0] != 'Allow: /', group


def test_the_archive_crawlers_are_refused_at_run_time_and_nothing_is_indexed():
    archive_ua = 'Mozilla/5.0 (compatible; archive.org_bot +http://www.archive.org/details/archive.org_bot)'
    for path in ('/manuscript', RECORD, f'{RECORD}/page/IE1_P1_FL1', PAGE, WHOLE):
        assert should_block_archive_request(path, archive_ua)
        assert not should_block_archive_request(path, 'Mozilla/5.0 Chrome/149.0')
        assert should_mark_noindex(path)
    for path in ('/manuscripts', '/manuscriptx', '/browse'):
        assert not should_block_archive_request(path, archive_ua)
        assert not should_mark_noindex(path)


# ---------------------------------------------------------------- no session

@pytest.fixture
def stack(monkeypatch, tmp_path):
    """The record routes inside the two patched NiceGUI middleware classes, as the site runs
    them (tests/test_mcp_sessions.py); /search stands for an ordinary page."""
    from web.record_page import register_record_routes
    fx.install_sidecars(monkeypatch, tmp_path)
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    monkeypatch.setattr(state, 'meta_mgr', fx.manager())
    monkeypatch.setattr(state, 'searcher', fx.searcher())

    @asynccontextmanager
    async def lifespan(app):
        yield

    host = FastAPI(lifespan=lifespan)
    register_record_routes(host)

    @host.get('/search')
    async def page():
        return {'page': True}

    seen = []

    async def recorder(scope, receive, send):
        if scope['type'] == 'http':
            seen.append((scope['path'], 'session' in scope))
        await host(scope, receive, send)

    app = _CacheSafeSessionMiddleware(_CacheSafeRequestTrackingMiddleware(recorder), secret_key='test-secret')
    return app, seen


@pytest.mark.parametrize('cookie', [{}, {'Cookie': 'session=an-existing-cookie-must-not-be-reissued'}])
def test_the_record_page_sets_no_cookie(stack, cookie):
    app, seen = stack
    with TestClient(app, base_url='http://127.0.0.1:8081') as client:
        responses = [
            client.get(RECORD, headers=cookie),
            client.get('/manuscript', params={'shelfmark': 'T-S 12.123'}, headers=cookie,
                       follow_redirects=False),
            client.get('/manuscript', params={'shelfmark': 'QQ 999'}, headers=cookie),
            client.get('/manuscript/990000009990205171', headers=cookie),
        ]
    assert [r.status_code for r in responses] == [200, 302, 404, 404]
    for response in responses:
        assert 'set-cookie' not in response.headers, response.request.url
    assert seen and not any(has for _, has in seen)


@pytest.mark.parametrize('cookie', [{}, {'Cookie': 'session=an-existing-cookie-must-not-be-reissued'}])
def test_a_pages_own_page_sets_no_cookie(stack, monkeypatch, cookie):
    """/manuscript/<sys_id>/page/<uid> (PR 3e), in each of its answers, through the same
    middlewares: PR 3a's session-free rule covers it."""
    app, seen = stack
    fx.install_pages(monkeypatch)
    from web.search_api import _browse_rate_limiter   # the page spends /api/browse's counters
    _browse_rate_limiter.reset_for_tests()
    with TestClient(app, base_url='http://127.0.0.1:8081') as client:
        responses = [
            client.get(PAGE, headers=cookie),                                     # its text
            client.get(f'/manuscript/{fx.SYS}/page/{fx.P2}', headers=cookie),     # no text
            client.get(f'/manuscript/{fx.SYS}/page/IE1_P000001_FL1', headers=cookie),
            client.get(f'/manuscript/990000009990205171/page/{fx.P1}', headers=cookie),
            client.get(WHOLE, headers=cookie),                                    # the whole text
            client.get(WHOLE + '?from=99', headers=cookie),
            client.get(WHOLE + '?from=x', headers=cookie),
            client.get('/manuscript/990000009990205171/text', headers=cookie),
        ]
    assert [r.status_code for r in responses] == [200, 200, 404, 404, 200, 404, 400, 404]
    for response in responses:
        assert 'set-cookie' not in response.headers, response.request.url
        assert response.headers['cache-control'] == 'no-store'
        assert response.headers['x-robots-tag'] == 'noindex, noarchive'
    assert seen and not any(has for _, has in seen)


def test_ordinary_pages_keep_their_sessions_and_the_record_is_no_cacheable_asset(stack):
    app, seen = stack
    with TestClient(app, base_url='http://127.0.0.1:8081') as client:
        response = client.get('/search')
    assert response.headers['set-cookie'].startswith('session=')
    assert seen == [('/search', True)]
    for path in ('/manuscript', RECORD, PAGE, WHOLE):
        assert not _is_public_cacheable_asset_path(path)
