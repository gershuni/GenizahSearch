# -*- coding: utf-8 -*-
"""The signed-in reader's menu and the "Mine" tab, with stand-in news, in a NiceGUI User simulation
(web/components/user_menu.py, web/components/community_news.py)."""
from __future__ import annotations

from dataclasses import replace

import pytest
from nicegui import ui
from nicegui.testing.user_interaction import UserInteraction

from tests.render_smoke.test_community_share_form import _go
from tests.render_smoke.test_shelf_pick_discovery_comment_hosts import _all, _open, _until, served  # noqa: F401
from tests.test_community_feed import _build, _post
from tests.test_community_notices import ME, _news, _reply, _reviewed
from web import community_notices as notices
from web.community_notices import News

NEW = '2099-01-01T00:00:00+00:00'


@ui.page('/_test/menu')
def _menu_page():
    from web.components.user_menu import UserMenu
    MENUS.append(UserMenu())


@ui.page('/_test/community')
async def _community(show: str = ''):
    from web.pages.community import create_community_page
    await create_community_page(show)


MENUS: list = []
STATE: dict = {}


@pytest.fixture
def reader(served, monkeypatch):                         # noqa: F811
    from web.auth_state import GlobalAuthState
    MENUS.clear()
    STATE.clear()
    STATE.update(seen={}, admin=False, community=_build(discoveries=[_post(1), _post(2, user_id='u2')]),
                 news=_news([_post(1, title='<b>Which prayer?</b>', type='question')],
                            [dict(_reply(1, 1), created_at=NEW)],
                            [_reviewed(3, 'rejected', day=1, rejection_reason='<i>Clear</i> as it is')]))

    async def news():
        return STATE['news']
    for name, value in (('is_logged_in', True), ('get_user_id', ME), ('get_username', 'Ruth Example'),
                        ('get_role', 'user')):
        monkeypatch.setattr(GlobalAuthState, name, staticmethod(lambda value=value: value))
    monkeypatch.setattr(GlobalAuthState, 'is_admin', staticmethod(lambda: STATE['admin']))
    monkeypatch.setattr(notices, 'kept', lambda _user: None)
    monkeypatch.setattr(notices, 'safe_user_get', lambda key, default=None: STATE['seen'].get(key, default))
    monkeypatch.setattr(notices, 'safe_user_set', STATE['seen'].__setitem__)
    monkeypatch.setattr('web.components.user_menu.reader_news', news)
    monkeypatch.setattr('web.pages.community.reader_news', news)
    monkeypatch.setattr('web.pages.community.feed.load', lambda: STATE['community'])


def _notices(user):
    return ' '.join(e.content for e in _all(user) if isinstance(e, ui.html) and 'cn-row' in (e.content or ''))


def _links(user):
    return {e.props['href'] for e in _all(user) if e.props.get('href')}


def test_the_number_shows_what_is_new_and_goes_when_the_menu_opens(reader):
    async def steps(user):
        await _open(user, '/_test/menu')
        [menu] = MENUS
        assert await _until(lambda: menu.news is not None)
        assert menu.badge.visible and menu.badge.text == '1', 'the old one is not counted'
        assert menu.button.props['aria-label'] == 'Account. New for you: 1'
        menu.menu.open()
        assert not menu.badge.visible and menu.button.props['aria-label'] == 'Account'
        assert _notices(user).count('<a class="cn-row') == _notices(user).count('is-new') == 1, (
            'only what is new is in the menu, and it keeps its mark while it is read')

        await _open(user, '/_test/menu')
        assert await _until(lambda: MENUS[-1].news is not None)
        assert not MENUS[-1].badge.visible and 'is-new' not in _notices(user)
        assert _notices(user).count('<a class="cn-row') == 1, 'the newest one stays'
        assert '/discoveries?show=mine' in {e.props.get('href') for e in _all(user) if isinstance(e, ui.link)}
        assert 'Updates' in {e.text for e in _all(user) if 'acc-head' in e.classes}
    _go(steps)


def test_logout_in_the_menu_keeps_what_the_page_holds_and_signs_out(reader, monkeypatch):
    from web import sign_out
    done = []

    async def keep():
        done.append('kept')
        return True
    monkeypatch.setattr(sign_out, 'do_logout', lambda: done.append('signed out'))

    async def steps(user):
        await _open(user, '/_test/menu')
        sign_out.keep_before_sign_out(MENUS[-1].box.client, keep)
        [row] = [e for e in _all(user) if isinstance(e, ui.item)
                 and 'Logout' in {getattr(inner, 'text', '') for inner in e.descendants()}]
        UserInteraction(user, {row}, None).click()
        assert await _until(lambda: 'signed out' in done) and done == ['kept', 'signed out']
    _go(steps)


def test_what_readers_wrote_is_escaped_and_each_notice_is_a_link(reader):
    async def steps(user):
        STATE['news'] = News(tuple(replace(n, at=NEW) for n in STATE['news'].notices))
        await _open(user, '/_test/menu')
        assert await _until(lambda: 'cn-row' in _notices(user))
        html = _notices(user)
        assert '<b>' not in html and '&lt;b&gt;Which prayer?' in html
        assert '<i>Clear' not in html and '&lt;i&gt;Clear&lt;/i&gt; as it is' in html
        assert 'href="/discoveries/1#answer"' in html and 'href="/corrections"' in html
        assert 'Your question was answered' in html and 'Your correction was not accepted' in html
    _go(steps)


def test_the_menu_leads_to_the_community_and_shows_what_waits_only_when_something_does(reader):
    async def steps(user):
        STATE['news'] = News()
        await _open(user, '/_test/menu')
        assert await _until(lambda: MENUS[-1].news is not None)
        assert not MENUS[-1].badge.visible
        assert _links(user) == {'/discoveries/share', '/discoveries/share?kind=question', '/discoveries?show=mine',
                                '/profile', '/lists', '/corrections'}
        STATE.update(news=News((), open_questions=2, to_review=5), admin=True)
        await _open(user, '/_test/menu')
        assert await _until(lambda: MENUS[-1].news is not None)
        assert {'/discoveries?show=questions', '/admin'} <= _links(user)
        assert {'2', '5'} <= {e.text for e in _all(user) if 'acc-count' in e.classes}
    _go(steps)


def test_without_an_answer_from_the_database_the_menu_is_whole(reader):
    async def steps(user):
        STATE['news'] = None
        await _open(user, '/_test/menu')
        assert '/profile' in _links(user) and not MENUS[-1].badge.visible
        MENUS[-1].menu.open()
        assert STATE['seen'] == {}, 'nothing was shown, so nothing was seen'
    _go(steps)


def test_mine_lists_all_the_notices_and_what_the_reader_added(reader):
    async def steps(user):
        await _open(user, '/_test/community?show=mine')
        assert await _until(lambda: 'cn-row' in _notices(user))
        assert _notices(user).count('<a class="cn-row') == 2 and STATE['seen']
        posts = ' '.join(e.content for e in _all(user) if isinstance(e, ui.html) and 'cm-post' in (e.content or ''))
        assert 'Post 1' in posts and 'Post 2' not in posts
    _go(steps)


def test_mine_says_when_the_updates_could_not_be_read(reader):
    async def steps(user):
        said = 'Some of this could not be loaded now.'
        await _open(user, '/_test/community?show=mine')
        assert await _until(lambda: 'cn-row' in _notices(user))
        assert said not in {getattr(e, 'text', '') for e in _all(user)}
        STATE['news'] = None
        await _open(user, '/_test/community?show=mine')
        assert await _until(lambda: said in {getattr(e, 'text', '') for e in _all(user)})
    _go(steps)


def test_mine_says_what_will_be_there_for_a_reader_who_added_nothing(reader):
    async def steps(user):
        STATE.update(community=_build(discoveries=[_post(2, user_id='u2')]), news=News())
        await _open(user, '/_test/community?show=mine')
        words = [e.text for e in _all(user) if isinstance(e, ui.label)]
        assert 'What you share, join, correct and note will be listed here.' in words
        assert 'New for you' not in words
    _go(steps)
