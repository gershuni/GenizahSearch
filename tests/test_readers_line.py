# -*- coding: utf-8 -*-
"""The Community page's posts where their manuscript is read (web/components/readers_line.py)."""
from __future__ import annotations

import asyncio

import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation

from web import community_feed as feed
from web.community_feed import Author, Community, Place, Post
from web.components import readers_line
from web.translations import tr

SYS = '990000010205171'


def _post(id_, **more):
    return Post(**{'id': id_, 'kind': 'question', 'title': f'Post {id_}', 'text': 'x', 'places': (Place(SYS, 'T-S A1.1'),),
                   'author': Author('u1', 'Ruth Example'), 'created_at': '2026-11-01', **more})


def _draw(function, *args):
    prepare_simulation()
    seen = {}

    async def go():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_readers_line_{id(seen)}')) as client:
            function(*args)
            seen['all'] = list(client.elements.values())
    asyncio.run(go())
    return seen['all']


def _line(elements):
    found = [e for e in elements if e.props.get('data-testid') == 'browse-readers-line']
    return found[0] if found else None


def test_the_line_names_the_posts_and_links_each(monkeypatch):
    posts = tuple(_post(n, replies=n) for n in (1, 2, 3, 4))
    monkeypatch.setattr(feed, 'kept', lambda: Community(posts=posts))
    line = _line(_draw(readers_line.draw_readers_line, SYS))
    assert line.visible and line.content.count('href="/discoveries/') == readers_line.MOST
    assert 'Ruth Example' in line.content and tr('Open question') in line.content and tr('1 answer') in line.content


def test_an_anonymous_post_and_a_title_with_markup(monkeypatch):
    post = _post(1, title='<b>x</b>', anonymous=True, author=Author('u1'))
    html = readers_line.line_html((post,))
    assert '<b>' not in html and tr('Anonymous') in html


@pytest.mark.parametrize('posts', [(), (_post(1, places=(Place('990000020205171', 'T-S B'),)),)])
def test_a_manuscript_without_a_post_shows_nothing(monkeypatch, posts):
    monkeypatch.setattr(feed, 'kept', lambda: Community(posts=posts))
    assert not _line(_draw(readers_line.draw_readers_line, SYS)).visible


def test_a_readers_own_scan_has_no_community(monkeypatch):
    monkeypatch.setattr(feed, 'kept', lambda: pytest.fail('asked'))
    assert _line(_draw(readers_line.draw_readers_line, '970000000000001')) is None


@pytest.mark.parametrize('text, way', [('T-S 8J6.1 is the other leaf', 'ltr'), ('הדף השני הוא T-S 8J6.1', 'rtl'),
                                       ('1. כן', 'rtl'), ('', 'rtl')])
def test_a_comment_reads_in_its_own_direction(text, way):
    from web.components.notes_display import _direction
    assert _direction(text) == way
