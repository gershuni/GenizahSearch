# -*- coding: utf-8 -*-
"""Pick from the shelf in the comment's shelfmark reference.

The call site, not the picker: on a test page in a NiceGUI User simulation the "Pick from the shelf"
button is clicked with the picker replaced by a stand-in that answers one selection, and the test checks
the ``[[shelfmark:…|id:…]]`` mention it leaves, without the comment being submitted. With the shelf tree
not served there is no button. The harness is the one tests/render_smoke/test_search_url_open_dispatch.py
built; tests/render_smoke/test_community_share_form.py uses this file's stand-ins for the Community form.
"""
from __future__ import annotations

import asyncio
import time

import pytest
from nicegui import background_tasks, ui
from nicegui.testing.user_interaction import UserInteraction

from tests.render_smoke.test_search_url_open_dispatch import _app, _connect, _get_page, _run

PICKED_SYS = '990000020205171'
PICK = {'sys_id': PICKED_SYS, 'shelfmark': 'T-S AS 2.2', 'placement_id': 'inv:2002'}
OPENED: list = []      # (start, title) of each picker opened
ANSWER: dict = {'selection': PICK}
TESTIDS = ('comment-shelf-pick',)
WORDS: list = []


def _fake_picker(container, service, on_pick, start=None, title=None, pick_label=None, **_kw):
    """The shelf picker's stand-in: records where it opened and the word on its button, then
    answers in the client's context (as the real dialog's button does), or, with no answer, is
    closed without a choice."""
    OPENED.append((start, title))
    WORDS.append(pick_label)
    if ANSWER['selection'] is not None:
        selection = dict(ANSWER['selection'])

        async def answer():
            with container:
                await on_pick(selection)
        background_tasks.create(answer(), name='fake-shelf-pick')


@ui.page('/_test/comment')
def _comment_page():
    from web.components.comment_dialog import create_comment_dialog
    ui.label('host')
    create_comment_dialog(document_id='990000030205171', page_number=1, shelfmark='T-S AS 2.3').open()


@pytest.fixture
def served(monkeypatch):
    """The shelf tree served, the picker replaced, and the community database out of reach."""
    from web import supabase_client
    from web.components import shelf_pick as spb

    def refuse(*_a, **_k):
        raise AssertionError('a test page asked for the live database')
    for name in ('get_client', 'get_user_client', 'get_public_read_client'):
        if hasattr(supabase_client, name):
            monkeypatch.setattr(supabase_client, name, refuse)
    monkeypatch.setattr(spb, 'shelf_tree_service', lambda: object())
    monkeypatch.setattr(spb, 'open_shelf_picker', _fake_picker)
    OPENED.clear()
    WORDS.clear()
    ANSWER['selection'] = PICK
    yield


def _all(user):
    with user.client:
        return list(user.client.elements.values())


def _by_testid(user, testid):
    return [e for e in _all(user) if e.props.get('data-testid') == testid]


def _button(user, text):
    return next(e for e in _all(user) if isinstance(e, ui.button) and getattr(e, 'text', '') == text)


async def _until(predicate, timeout=5.0):
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return predicate()


async def _open(user, path):
    await _get_page(user, path)
    await _connect(user)


def _click(user, element):
    UserInteraction(user, {element}, None).click()


def test_the_comment_gets_the_mention_and_is_not_submitted(served, monkeypatch):
    from web.components import comment_dialog
    submitted = []
    monkeypatch.setattr(comment_dialog, 'create_comment', lambda **kw: submitted.append(kw) or {'id': 1})
    monkeypatch.setattr(comment_dialog.GlobalAuthState, 'is_logged_in', staticmethod(lambda: True))
    seen = {}

    async def go():
        async with _app(object()) as user:
            await _open(user, '/_test/comment')
            text = next(e for e in _all(user) if isinstance(e, ui.textarea))
            text.value = 'See'
            seen['submit_enabled'] = 'disable' not in _button(user, 'Submit').props
            _click(user, _by_testid(user, 'comment-shelf-pick')[0])
            assert await _until(lambda: 'shelfmark:' in (text.value or ''))
            await asyncio.sleep(0.1)
            seen['text'] = text.value
            seen['open'] = [d for d in _all(user) if isinstance(d, ui.dialog) and d.value]

    _run(go)
    assert seen['submit_enabled']                                # signed in: submitting was possible
    assert OPENED == [('990000030205171', None)]                 # opens at the commented manuscript
    assert WORDS == ['Add shelfmark reference']                  # the host's own words
    assert seen['text'] == f'See [[shelfmark:T-S AS 2.2|id:{PICKED_SYS}]] '
    assert submitted == [] and len(seen['open']) == 1            # not submitted; the dialog stays open


def test_the_list_paths_and_the_picker_insert_the_same_mention():
    from types import SimpleNamespace

    from web.components.comment_dialog import insert_shelfmark_mention
    box = SimpleNamespace(value=None)
    insert_shelfmark_mention(box, 'T-S AS 2.2', PICKED_SYS)
    insert_shelfmark_mention(box, 'Ms. 3', '990000403020517')
    assert box.value == f' [[shelfmark:T-S AS 2.2|id:{PICKED_SYS}]]  [[shelfmark:Ms. 3|id:990000403020517]] '


def test_no_button_without_the_shelf_tree(monkeypatch):
    # SHELFMARK_TREE_ENABLED on, the file missing: shelf_tree_service() answers None.
    from web.components import shelf_pick as spb
    monkeypatch.setattr(spb, 'shelf_tree_service', lambda: None)
    seen = {}

    async def go():
        async with _app(object()) as user:
            await _open(user, '/_test/comment')
            seen['ids'] = [e.props.get('data-testid') for e in _all(user) if e.props.get('data-testid') in TESTIDS]
            seen['host'] = any(isinstance(e, ui.button) for e in _all(user))

    _run(go)
    assert seen['host'] and seen['ids'] == []


def test_only_a_corpus_selection_is_taken():
    from web.components.shelf_pick import corpus_selection
    assert corpus_selection(PICK) is not None
    assert corpus_selection({'sys_id': '970000000000001'}) is None
    assert corpus_selection({'sys_id': ''}) is None and corpus_selection(None) is None
    assert corpus_selection({'sys_id': f'x{PICKED_SYS}'}) is None
