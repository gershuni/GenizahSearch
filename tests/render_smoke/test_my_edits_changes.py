# -*- coding: utf-8 -*-
"""What a correction changed, in My Edits & Comments: for the reader who made it and for its reviewer
(web/pages/corrections.py), on a test page in a NiceGUI User simulation. The rows are stand-ins."""
from __future__ import annotations

import pytest
from nicegui import ui

from tests.render_smoke.test_shelf_pick_discovery_comment_hosts import (  # noqa: F401
    _all, _button, _click, _open, _until, served)
from tests.render_smoke.test_community_share_form import _go

ROW = {'id': 1, 'sys_id': '990000010205171', 'page_number': 2, 'original_text': 'שלום רב לך', 'notes': None,
       'corrected_text': 'שלום רב לכם', 'created_at': '2026-11-01T10:00:00', 'profiles': None}


@ui.page('/_test/my-edits')
async def _page():
    from web.pages.corrections import create_corrections_page
    await create_corrections_page()


@pytest.fixture
def my_edits(served, monkeypatch):                       # noqa: F811
    """The page of someone signed in, a contributor until a test says otherwise, with one draft of their own;
    one correction waits for review."""
    from web.pages import corrections as page

    def rows(author_id=None, status=None, client=None):
        return [dict(ROW, status=status or 'draft')]
    user = {'full_name': 'Ruth Example', 'role': 'contributor', 'reputation': 0}
    monkeypatch.setattr(page, 'get_corrections', rows)
    monkeypatch.setattr(page, 'get_comments', lambda *_a, **_k: [])
    monkeypatch.setattr(page, 'get_user_client', lambda: None)
    monkeypatch.setattr(page, 'get_shelfmark_for_id', lambda _sys_id: ('T-S AS 2.1', ''))
    monkeypatch.setattr(page.GlobalAuthState, 'is_logged_in', staticmethod(lambda: True))
    monkeypatch.setattr(page.GlobalAuthState, 'get_user', staticmethod(lambda: user))
    monkeypatch.setattr(page.GlobalAuthState, 'get_user_id', staticmethod(lambda: 'user-1'))
    monkeypatch.setattr(page.GlobalAuthState, 'get_role', staticmethod(lambda: user['role']))
    return user


def _links(user):
    """The shelfmarks that open Browse, and the eye buttons."""
    return [e for e in _all(user) if e.visible and all(a.visible for a in e.ancestors()) and (
        e.tag == 'a' and 'hover:underline' in e.classes or isinstance(e, ui.button) and e.props.get('icon') == 'visibility')]


def _marked(user):
    """The words shown as taken out and as put in."""
    html = ' '.join(e.content for e in _all(user) if isinstance(e, ui.html) and 'cw-' in (e.content or ''))
    return '<del' in html and 'לך' in html, '<ins' in html and 'לכם' in html


def test_the_reader_opens_what_their_correction_changed(my_edits):
    async def steps(user):
        await _open(user, '/_test/my-edits')
        assert await _until(lambda: any(isinstance(e, ui.expansion) for e in _all(user)))
        assert _marked(user) == (False, False), 'the changes are worked out only when they are opened'
        [opened] = [e for e in _all(user) if isinstance(e, ui.expansion)]
        opened.open()
        assert await _until(lambda: _marked(user) == (True, True))
        before = len(_all(user))
        opened.close()
        opened.open()
        assert len(_all(user)) == before, 'opened again, they are not drawn twice'
    _go(steps)


@pytest.mark.parametrize('volumes,volume', [([], ''), ([{'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}],
                                                       '&volume_ie=IE20')])
@pytest.mark.parametrize('tab', [None, 'My Comments', 'Review'])
def test_each_opens_on_its_page_in_its_volume(my_edits, monkeypatch, tab, volumes, volume):
    from web.pages import corrections as page
    my_edits['role'] = 'reviewer'
    row = dict(ROW, ie_id='IE20', status='draft', content='A note')
    monkeypatch.setattr(page, 'get_corrections', lambda **_k: [row])
    monkeypatch.setattr(page, 'get_comments', lambda *_a, **_k: [row])
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda _s: volumes)
    went = []

    async def steps(user):
        await _open(user, '/_test/my-edits')
        if tab:
            [tabs] = [e for e in _all(user) if isinstance(e, ui.tabs)]
            tabs.value = tab
        assert await _until(lambda: _links(user))
        monkeypatch.setattr(ui.navigate, 'to', went.append)
        for link in _links(user):
            _click(user, link)
        assert await _until(lambda: went)
    _go(steps)
    assert set(went) == {f'/browse?sys_id={ROW["sys_id"]}&page=2{volume}'}


def test_the_reviewer_sees_what_a_waiting_correction_changed(my_edits):
    my_edits['role'] = 'reviewer'

    async def steps(user):
        await _open(user, '/_test/my-edits')
        [tabs] = [e for e in _all(user) if isinstance(e, ui.tabs)]
        tabs.value = 'Review'
        assert await _until(lambda: _marked(user) == (True, True))
    _go(steps)


@pytest.mark.parametrize('pressed,status', [('Approve', 'approved'), ('Reject', 'rejected')])
def test_a_review_says_who_and_when_so_that_the_reader_is_told(my_edits, monkeypatch, pressed, status):
    from web.pages import corrections as page
    my_edits['role'] = 'reviewer'
    saved = []
    monkeypatch.setattr(page, 'update_correction', lambda id_, data: saved.append((id_, data)) or {'success': True})
    monkeypatch.setattr(page.ui.navigate, 'reload', lambda: None)

    async def steps(user):
        await _open(user, '/_test/my-edits')
        [tabs] = [e for e in _all(user) if isinstance(e, ui.tabs)]
        tabs.value = 'Review'
        assert await _until(lambda: any(getattr(e, 'text', '') == pressed for e in _all(user)))
        _click(user, _button(user, pressed))
        [(id_, data)] = saved
        assert (id_, data['status'], data['reviewed_by']) == (1, status, 'user-1') and data['reviewed_at']
    _go(steps)


def test_logout_here_signs_out_as_the_menu_does(my_edits, monkeypatch):
    from web import sign_out
    done = []
    monkeypatch.setattr(sign_out, 'do_logout', lambda: done.append('signed out'))

    async def steps(user):
        await _open(user, '/_test/my-edits')
        _click(user, _button(user, 'Logout'))
        assert await _until(lambda: done == ['signed out'])
    _go(steps)
