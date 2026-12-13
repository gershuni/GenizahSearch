# -*- coding: utf-8 -*-
"""robots.txt keeps GoogleOther, Meta's web indexer and ElevenLabs' crawler off /browse.

Each of them built one whole manuscript page per visit, as for a reader, and brought no
readers: on 2026-12-13 about 1,900 page builds an hour between them, of about 4,600 from all
crawlers against fewer than 120 from people, and the pages crawlers left made garbage
collection stop the web process for 3-4 s about every 24 s. Pinned here, reading robots.txt
as served:

- those crawlers are refused /browse and nothing else that the general group allows: their
  group repeats every rule of the general group, at every stage of /manuscript;
- Google Search's own crawler and the other crawlers keep /browse.
"""
from __future__ import annotations

from urllib.robotparser import RobotFileParser

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.manuscript_indexing as indexing
from web.crawler_visibility import BROWSE_LIMITED_ROBOTS_AGENTS, BROWSE_PATH

SYS = '990053927650205171'
LIMITED = ('GoogleOther', 'GoogleOther-Image', 'GoogleOther-Video', 'Meta-WebIndexer',
           'ElevenlabsCrawler')
# Meta's crawler sends its token in lower case: robots.txt matching ignores case.
LIMITED_USER_AGENTS = (
    'meta-webindexer/1.1 (+https://developers.facebook.com/docs/sharing/webmasters/crawler)',
)
KEEP_BROWSE = ('Googlebot', 'Googlebot-Image', 'bingbot', 'YandexBot', 'GPTBot', 'ClaudeBot',
               'SomeNewCrawler/1.0', 'ChatGPT-User')
PATHS = ('/', '/about', '/help', '/start', '/search?q=x', '/catalog-browse', '/api/search',
         '/admin', '/auth/login', '/profile', '/settings', '/corrections', '/lists',
         '/reset-hints', f'/manuscript/{SYS}', f'/manuscript/{SYS}/text',
         f'/manuscript/{SYS}/page/1', '/manuscript?shelfmark=T-S%2012.123')


def _robots(monkeypatch, stage: str = 'closed') -> tuple[RobotFileParser, str]:
    monkeypatch.setattr(indexing, 'robots_stage', lambda: stage)
    from web.api import init_api_routes
    app = FastAPI()
    init_api_routes(app_override=app)
    with TestClient(app) as client:
        response = client.get('/robots.txt')
    assert response.status_code == 200
    parser = RobotFileParser()
    parser.parse(response.text.splitlines())
    return parser, response.text


def test_the_crawlers_are_named_in_one_place():
    assert BROWSE_LIMITED_ROBOTS_AGENTS == LIMITED
    assert BROWSE_PATH == '/browse'


@pytest.mark.parametrize('agent', LIMITED + LIMITED_USER_AGENTS)
def test_these_crawlers_are_refused_browse(monkeypatch, agent):
    parser, _ = _robots(monkeypatch)
    assert not parser.can_fetch(agent, f'/browse?sys_id={SYS}')
    assert not parser.can_fetch(agent, '/browse')
    assert parser.can_fetch(agent, '/')


@pytest.mark.parametrize('stage', ('closed', 'texts', 'all'))
@pytest.mark.parametrize('agent', LIMITED)
def test_their_group_repeats_every_other_rule(monkeypatch, stage, agent):
    parser, _ = _robots(monkeypatch, stage)
    for path in PATHS:
        assert parser.can_fetch(agent, path) == parser.can_fetch('SomeNewCrawler/1.0', path), \
            (stage, agent, path)


@pytest.mark.parametrize('agent', KEEP_BROWSE)
def test_every_other_crawler_keeps_browse(monkeypatch, agent):
    parser, _ = _robots(monkeypatch)
    assert parser.can_fetch(agent, f'/browse?sys_id={SYS}'), agent


def test_the_group_is_one_block_before_the_sitemap(monkeypatch):
    _, text = _robots(monkeypatch)
    group = next(block for block in text.split('\n\n') if 'User-agent: GoogleOther\n' in block)
    for agent in LIMITED:
        assert f'User-agent: {agent}\n' in group
    assert group.splitlines().count(f'Disallow: {BROWSE_PATH}') == 1
    assert text.splitlines().count(f'Disallow: {BROWSE_PATH}') == 1, 'only this group refuses /browse'
    assert text.index('User-agent: GoogleOther\n') < text.index('Sitemap:')
