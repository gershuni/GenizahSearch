# -*- coding: utf-8 -*-
"""The form that shares a finding or a question (web/pages/community_share.py), on test pages in a NiceGUI
User simulation. What it would write is recorded by a stand-in; nothing here reaches the database."""
from __future__ import annotations

import threading
from dataclasses import replace

import pytest
from nicegui import ui

from tests.image_count_fakes import SYS, VOLUMES, Library, index_of
from tests.render_smoke.test_search_url_open_dispatch import _app, _run
from tests.render_smoke.test_shelf_pick_discovery_comment_hosts import (
    ANSWER, PICK, PICKED_SYS, _all, _button, _by_testid, _click, _open, _until, served)  # noqa: F401 (a fixture)
from web.community_feed import Author, Place, Post

OTHER = '990000040205171'
SAVED: dict = {}
KEPT: dict = {}
SIGNED = {'in': True}
POST = Post(id=7, kind='identification', title='T-S AS 2.1: a letter', text='Text', author=Author('user-1'),
            places=(Place('990000010205171', 'T-S AS 2.1', 1),), created_at='2026-11-01')


@ui.page('/_test/share')
def _share_page(kind: str = '', sys_id: str = '', page: int | None = None):
    from web.pages.community_share import create_share_page
    create_share_page(kind, sys_id, page)


@ui.page('/_test/edit')
def _edit_page(sys_id: str = '', page: int | None = None):
    """``POST``, or the same about another manuscript."""
    from web.pages.community_share import create_edit_page
    create_edit_page(replace(POST, places=(Place(sys_id, 'T-S AS 9.9', page),)) if sys_id else POST)


@pytest.fixture
def form(served, monkeypatch):                          # noqa: F811
    """The form with its writes recorded, no manuscript data and a visitor who is signed in."""
    from web.pages import community_share as share

    async def nothing_recent():
        return []
    SAVED.clear()
    KEPT.clear()
    SIGNED['in'] = True
    monkeypatch.setattr(share, 'create_discovery', lambda *a, **k: SAVED.setdefault('create', []).append((a, k)) or {
        'success': True, 'discovery': {'id': 12}})
    monkeypatch.setattr(share, 'update_discovery', lambda i, data: SAVED.update(update=(i, data)) or {'success': True})
    monkeypatch.setattr(share, 'pages_of', lambda _sys_id, _volume='': 2)
    monkeypatch.setattr(share, 'describe', lambda sys_id: ('T-S AS 9.9' if sys_id == OTHER else '', '', 'CUL'))
    monkeypatch.setattr(share, 'safe_user_set', KEPT.__setitem__)
    monkeypatch.setattr(share, 'safe_user_pop', lambda key, default=None: KEPT.pop(key, default))
    monkeypatch.setattr(share, 'return_here', lambda path: SAVED.update(back=path))
    monkeypatch.setattr(share, 'create_login_dialog', lambda: ui.dialog())
    monkeypatch.setattr('web.pages.browse_start.my_recent_items', nothing_recent)
    monkeypatch.setattr(share.GlobalAuthState, 'get_user_id', staticmethod(lambda: 'user-1' if SIGNED['in'] else None))
    monkeypatch.setattr(share.GlobalAuthState, 'is_logged_in', staticmethod(lambda: SIGNED['in']))
    monkeypatch.setattr(share.GlobalAuthState, 'get_profile', staticmethod(lambda: {'full_name': 'Ruth Example'}))
    yield share


def _fields(user):
    [title] = [e for e in _all(user) if isinstance(e, ui.input) and e.props.get('aria-label') == 'Title']
    [text] = [e for e in _all(user) if isinstance(e, ui.textarea)]
    return title, text


def _nameless(user):
    return next(e for e in _all(user) if isinstance(e, ui.checkbox) and e.text == 'Without my name')


def _shelfmarks(user):
    return ' '.join(e.content for e in _all(user) if isinstance(e, ui.html) and 'cm-shelfmark' in (e.content or ''))


def _preview(user):
    return next(e.content for e in _all(user) if isinstance(e, ui.html) and 'cm-title' in (e.content or ''))


def _go(steps, engine=None):
    async def go():
        async with _app(engine or object()) as user:
            if engine:
                from web.state import state
                state.meta_mgr = engine.meta_mgr        # _app puts the site's own back
            await steps(user)
    _run(go)


def test_a_picked_manuscript_is_posted_with_its_id_and_its_shelfmark_before_the_title(form):
    async def steps(user):
        await _open(user, '/_test/share')
        _click(user, _by_testid(user, 'community-shelf-pick')[0])
        assert await _until(lambda: 'T-S AS 2.2' in _shelfmarks(user))
        title, text = _fields(user)
        title.value, text.value = 'a leaf of a letter', 'It names the sender.'
        assert 'T-S AS 2.2: a leaf of a letter' in _preview(user) and 'Ruth Example' in _preview(user)
        _click(user, _button(user, 'Post it'))
        assert await _until(lambda: 'create' in SAVED)
    _go(steps)
    [(args, more)] = SAVED['create']
    assert args == ('user-1', 'T-S AS 2.2: a leaf of a letter', 'It names the sender.', 'identification',
                    [{'document_id': PICKED_SYS, 'shelfmark': 'T-S AS 2.2', 'page_number': None}])
    assert more == {'is_anonymous': False}


def test_the_same_manuscript_twice_and_a_readers_own_scan_are_not_added(form):
    async def steps(user):
        await _open(user, '/_test/share')
        pick = _by_testid(user, 'community-shelf-pick')[0]
        _click(user, pick)
        assert await _until(lambda: _shelfmarks(user).count('T-S AS 2.2') == 1)
        _click(user, pick)
        ANSWER['selection'] = {'sys_id': '970000000000001', 'shelfmark': 'My scan', 'placement_id': 'x'}
        _click(user, pick)
        ANSWER['selection'] = {'sys_id': OTHER, 'shelfmark': 'T-S AS 2.4', 'placement_id': 'y'}
        _click(user, pick)
        assert await _until(lambda: 'T-S AS 2.4' in _shelfmarks(user))
        assert _shelfmarks(user).count('T-S AS 2.2') == 1 and 'My scan' not in _shelfmarks(user)
    _go(steps)


def test_a_link_from_a_manuscripts_page_fills_it_and_its_image_in(form):
    async def steps(user):
        await _open(user, f'/_test/share?kind=question&sys_id={OTHER}&page=2')
        assert 'T-S AS 9.9' in _shelfmarks(user)
        title, text = _fields(user)
        title.value, text.value = 'T-S AS 9.9, what is it?', 'I looked in the catalogues.'
        _click(user, _button(user, 'Post it'))
        assert await _until(lambda: 'create' in SAVED)
    _go(steps)
    [(args, _more)] = SAVED['create']
    assert args[1] == 'T-S AS 9.9, what is it?' and args[3] == 'question'      # the title has the shelfmark already
    assert args[4] == [{'document_id': OTHER, 'shelfmark': 'T-S AS 9.9', 'page_number': 2}]


def test_without_a_title_or_a_text_nothing_is_posted(form):
    async def steps(user):
        await _open(user, f'/_test/share?sys_id={OTHER}')
        _title, text = _fields(user)
        text.value = 'Only a text'
        _click(user, _button(user, 'Post it'))
        await _until(lambda: 'create' in SAVED, timeout=0.5)
    _go(steps)
    assert 'create' not in SAVED


def test_what_was_written_before_signing_in_is_there_afterwards(form):
    SIGNED['in'] = False

    async def steps(user):
        await _open(user, f'/_test/share?kind=question&sys_id={OTHER}&page=2')
        title, text = _fields(user)
        title.value, text.value = 'what is it?', 'A long text'
        _nameless(user).value = True
        _click(user, _button(user, 'Sign in and post'))
        assert await _until(lambda: 'back' in SAVED)
        assert SAVED['back'] == form.SHARE_URL and 'create' not in SAVED
        SIGNED['in'] = True
        await _open(user, '/_test/share')
        title, text = _fields(user)
        assert (title.value, text.value) == ('what is it?', 'A long text') and 'T-S AS 9.9' in _shelfmarks(user)
        assert _nameless(user).value and 'Ruth' not in _preview(user)
        _click(user, _button(user, 'Post it'))
        assert await _until(lambda: 'create' in SAVED)
    _go(steps)
    [(args, more)] = SAVED['create']
    assert args[3] == 'question' and args[4][0]['page_number'] == 2 and KEPT == {} and more == {'is_anonymous': True}


def test_editing_writes_only_what_an_author_may_change(form):
    from web.supabase_client import DISCOVERY_EDITABLE

    async def steps(user):
        await _open(user, '/_test/edit')
        title, _text = _fields(user)
        title.value = 'T-S AS 2.1: a letter from Fustat'
        _click(user, _by_testid(user, 'community-shelf-pick')[0])
        assert await _until(lambda: 'T-S AS 2.2' in _shelfmarks(user))
        _click(user, _button(user, 'Save'))
        assert await _until(lambda: 'update' in SAVED)
    _go(steps)
    post_id, data = SAVED['update']
    assert post_id == 7 and set(data) <= set(DISCOVERY_EDITABLE)
    assert set(data) == {'title', 'shelfmarks', 'is_anonymous'}      # what was not changed can be more than is shown
    assert data['title'] == 'T-S AS 2.1: a letter from Fustat'
    assert [s['document_id'] for s in data['shelfmarks']] == ['990000010205171', PICKED_SYS]


def test_only_the_author_gets_the_edit_form(form, monkeypatch):
    monkeypatch.setattr(form.GlobalAuthState, 'get_user_id', staticmethod(lambda: 'user-2'))

    async def steps(user):
        await _open(user, '/_test/edit')
        assert not [e for e in _all(user) if isinstance(e, (ui.input, ui.textarea))]
    _go(steps)


# --- which image: as many as the manuscript has -------------------------------------------------------

@pytest.fixture
def counted(form, monkeypatch):
    """The form with the real count of images, on the index and the library a test gives it."""
    from web.pages import community_post
    monkeypatch.setattr(form, 'pages_of', community_post.pages_of)
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda sys_id: VOLUMES if sys_id == SYS else [])
    return form


def _images(user):
    """The numbers of the images offered for the first manuscript, and the one chosen; None without a choice."""
    choices = [e for e in _all(user) if isinstance(e, ui.select) and e.props.get('aria-label') == 'Image number']
    return ([n for n in choices[0].options if n], choices[0].value) if choices else None


def _offered(engine, images, path=f'/_test/share?sys_id={SYS}'):
    async def steps(user):
        await _open(user, path)
        await _until(lambda: _images(user) == images, timeout=2)
        assert _images(user) == images
    _go(steps, engine)


def test_an_image_can_be_chosen_without_a_transcription(counted):
    library = Library({1: 3})
    _offered(index_of({}, library), ([1, 2, 3], None))
    assert library.asked == [1] and threading.main_thread() not in library.threads      # off the event loop


def test_the_last_image_is_offered_where_the_index_skips_one(counted):
    _offered(index_of({'IE10': (1, 2, 4)}, Library({})), ([1, 2, 3, 4], None))


@pytest.mark.parametrize('volume,images', [('IE20', [1, 2, 3]), ('IE30', [1, 2])])
def test_the_images_of_a_volume_are_that_volumes(counted, volume, images):
    """The second has a page the index skips; the third is not in the index at all."""
    KEPT[counted._KEPT] = {'places': [[SYS, 'T-S AS 9.9', 2, volume]]}
    _offered(index_of({'IE10': range(1, 9), 'IE20': (2, 3)}, Library({1: 8, 2: 3, 3: 2})), (images, 2), '/_test/share')


THREE_VOLUMES = {'IE10': (1, 2, 3, 4), 'IE20': (1, 2), 'IE30': (1, 2, 3)}


def _choose(user, image):
    next(e for e in _all(user) if isinstance(e, ui.select) and e.props.get('aria-label') == 'Image number').value = image


@pytest.mark.parametrize('image,saved', [(3, {'page_number': 3, 'ie_id': 'IE10'}), (None, {'page_number': None})])
def test_without_a_volume_the_images_are_the_firsts_and_are_posted_with_it(counted, image, saved):
    """Each volume has its own image 1, so they are not offered as one run."""
    library = Library({1: 4, 2: 2, 3: 3})

    async def steps(user):
        await _open(user, f'/_test/share?sys_id={SYS}')
        assert await _until(lambda: _images(user) == ([1, 2, 3, 4], None))
        _choose(user, image)
        title, text = _fields(user)
        title.value, text.value = 'a letter', 'It names the sender.'
        _click(user, _button(user, 'Post it'))
        assert await _until(lambda: 'create' in SAVED)
    _go(steps, index_of(THREE_VOLUMES, library))
    [(args, _more)] = SAVED['create']
    assert args[4] == [{'document_id': SYS, 'shelfmark': 'T-S AS 9.9', **saved}] and library.asked == []


@pytest.mark.parametrize('image,saved', [(2, None), (3, {'page_number': 3, 'ie_id': 'IE10'})])
def test_editing_names_a_volume_only_for_an_image_chosen_now(counted, image, saved):
    """Which volume an older post meant only its writer knew."""
    async def steps(user):
        await _open(user, f'/_test/edit?sys_id={SYS}&page=2')
        assert await _until(lambda: _images(user) == ([1, 2, 3, 4], 2))
        _choose(user, image)
        _click(user, _button(user, 'Save'))
        assert await _until(lambda: 'update' in SAVED)
    _go(steps, index_of(THREE_VOLUMES, Library({})))
    assert SAVED['update'][1].get('shelfmarks') == (saved and [{'document_id': SYS, 'shelfmark': 'T-S AS 9.9', **saved}])


@pytest.mark.parametrize('failing', ['index', 'library'])
def test_a_count_that_failed_is_asked_for_again(counted, failing):
    library = Library({1: 3}, down=1 if failing == 'library' else 0)
    engine, asked = index_of({} if failing == 'library' else {'IE10': (1, 2, 3)}, library), []
    answer = engine.get_browse_page

    def get_browse_page(sys_id, **which):
        asked.append(sys_id)
        if failing == 'index' and len(asked) == 1:
            raise OSError('the index is being replaced')
        return answer(sys_id, **which)
    engine.get_browse_page = get_browse_page

    async def steps(user):
        await _open(user, f'/_test/share?sys_id={SYS}')
        assert await _until(lambda: asked)
        await _until(lambda: _images(user), timeout=0.3)
        assert _images(user) is None
        ANSWER['selection'] = {'sys_id': PICKED_SYS, 'shelfmark': 'T-S AS 2.2', 'placement_id': 'x'}
        _click(user, _by_testid(user, 'community-shelf-pick')[0])       # the manuscripts are drawn again
        assert await _until(lambda: _images(user) == ([1, 2, 3], None))
    _go(steps, engine)


@pytest.mark.parametrize('pages,page,images', [
    ({}, 3, ([3], 3)), ({'IE10': (1, 2)}, 9999999, ([1, 2, 9999999], 9999999)), ({'IE10': (1, 2)}, 0, ([1, 2], None))])
def test_the_image_the_form_was_opened_on_is_shown_though_it_was_not_counted(counted, pages, page, images):
    """It is posted, so the reader sees it and can take it back. Its number is from the address: it does not
    say how many images there are."""
    _offered(index_of(pages, Library({})), images, f'/_test/share?sys_id={SYS}&page={page}')


def test_the_insert_keeps_every_manuscripts_id(monkeypatch):
    from web import supabase_client
    inserted = {}

    class _Table:
        def insert(self, data):
            inserted.update(data)
            return self

        def execute(self):
            return type('R', (), {'data': [dict(inserted, id=1)]})()

    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: type('C', (), {'table': lambda self, n: _Table()})())
    marks = [{'document_id': PICKED_SYS, 'shelfmark': 'T-S AS 2.2', 'page_number': 1, 'ie_id': 'IE20'},
             {'document_id': OTHER, 'shelfmark': 'T-S AS 2.4'}]
    assert supabase_client.create_discovery('user-1', 'A find', 'Text', 'discovery', marks)['success']
    assert inserted['shelfmarks'] == marks and PICK['sys_id'] == PICKED_SYS
