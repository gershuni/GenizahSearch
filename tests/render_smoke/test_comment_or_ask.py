# -*- coding: utf-8 -*-
"""The window that writes a comment, a question or a finding (web/components/comment_dialog.py): what it
hands to the Community form, from one manuscript and from several, in a NiceGUI User simulation."""
from __future__ import annotations

import pytest
from nicegui import ui

from tests.render_smoke.test_community_share_form import _go
from tests.render_smoke.test_shelf_pick_discovery_comment_hosts import (  # noqa: F401
    _all, _button, _by_testid, _click, _open, _until, served)

MS_A, MS_B, OWN_SCAN = '990000030205171', '990000040205171', '970000000000001'
ASKED: dict = {}
HANDED: list = []


@ui.page('/_test/ask')
def _page():
    from web.components.comment_dialog import create_comment_dialog
    create_comment_dialog(**ASKED).open()


@pytest.fixture
def window(served, monkeypatch):                         # noqa: F811
    from web.components import comment_dialog
    from web.pages import community_share
    HANDED.clear()
    ASKED.clear()
    ASKED.update(document_id=MS_A, page_number=2, shelfmark='T-S AS 2.1')
    monkeypatch.setattr(community_share, 'safe_user_set', lambda key, value: HANDED.append((key, value)))
    monkeypatch.setattr(comment_dialog.GlobalAuthState, 'is_logged_in', staticmethod(lambda: False))
    monkeypatch.setattr(comment_dialog, 'create_comment', lambda **_k: pytest.fail('a comment was sent'))

    def go_on(user):
        # the simulation puts its own navigation in place while it runs, so it is replaced here
        with monkeypatch.context() as m:
            m.setattr(ui.navigate, 'to', HANDED.append)
            _click(user, _button(user, 'Continue'))
    return go_on


def _shown(user, text):
    return any(getattr(e, 'text', '') == text and e.visible and all(
        a.visible for a in e.ancestors()) for e in _all(user))


def _choose(user, key):
    [button] = _by_testid(user, f'comment-choice-{key}')
    _click(user, button)


def test_a_question_goes_on_to_the_form_with_the_manuscript_and_the_words(window):
    async def steps(user):
        await _open(user, '/_test/ask')
        assert _shown(user, 'Submit') and _shown(user, 'Comment Scope') and not _shown(user, 'Continue')
        next(e for e in _all(user) if isinstance(e, ui.textarea)).value = ' Who wrote this? '
        _choose(user, 'question')
        assert _shown(user, 'Continue') and not _shown(user, 'Submit') and not _shown(user, 'Comment Scope')
        assert not _shown(user, 'Login to submit comments'), 'the form asks for signing in, at its end'
        window(user)
        assert HANDED == [('community_draft', {'kind': 'question', 'title': '', 'text': 'Who wrote this?',
                                               'places': [[MS_A, 'T-S AS 2.1', 2, '']]}), '/discoveries/share']
    _go(steps)


def test_the_volume_goes_along_where_there_are_several(window, monkeypatch):
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda _s: [
        {'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}])

    async def steps(user):
        ASKED.update(ie_id='IE20')
        await _open(user, '/_test/ask')
        _choose(user, 'question')
        window(user)
        assert HANDED[0][1]['places'] == [[MS_A, 'T-S AS 2.1', 2, 'IE20']]
    _go(steps)


def test_a_finding_opens_the_form_on_a_finding(window):
    from shared.community_words import POST_KINDS as KINDS

    async def steps(user):
        await _open(user, '/_test/ask')
        _choose(user, 'discovery')
        window(user)
        assert HANDED[0][1]['kind'] == 'discovery' and 'discovery' in [kind for kind, *_words in KINDS]
    _go(steps)


def test_choosing_a_comment_again_brings_its_own_controls_back(window):
    async def steps(user):
        await _open(user, '/_test/ask')
        _choose(user, 'discovery')
        _choose(user, 'comment')
        assert _shown(user, 'Submit') and _shown(user, 'Comment Scope') and not _shown(user, 'Continue')
    _go(steps)


def test_about_several_manuscripts_there_is_no_comment_and_each_goes_along_once(window):
    async def steps(user):
        ASKED.update(page_number=None, others=[(MS_B, 'T-S AS 2.2'), (MS_A, 'again'), (OWN_SCAN, 'mine')],
                     can_comment=False)
        await _open(user, '/_test/ask')
        assert not _by_testid(user, 'comment-choice-comment') and not _shown(user, 'Submit')
        assert _shown(user, 'T-S AS 2.1 + T-S AS 2.2')
        window(user)
        assert HANDED[0][1]['places'] == [[MS_A, 'T-S AS 2.1', None, ''], [MS_B, 'T-S AS 2.2', None, '']]
    _go(steps)


def test_no_fragment_of_a_large_puzzle_is_left_behind(window):
    async def steps(user):
        many = [(f'9900{n:05d}0205171', f'T-S NS {n}.1') for n in range(20)]
        ASKED.update(others=many, can_comment=False)
        await _open(user, '/_test/ask')
        window(user)
        assert [sid for sid, *_rest in HANDED[0][1]['places']] == [MS_A] + [sid for sid, _name in many]
    _go(steps)


def test_a_readers_own_scan_can_only_be_commented_on(window):
    async def steps(user):
        ASKED.update(document_id=OWN_SCAN, shelfmark='mine')
        await _open(user, '/_test/ask')
        assert not _by_testid(user, 'comment-choice-question') and _shown(user, 'Submit')
    _go(steps)


def test_the_form_opens_with_what_the_window_handed_over(served, monkeypatch):       # noqa: F811
    """The same draft the form keeps over signing in: read once, and only then gone."""
    from web.components.comment_dialog import QUESTION
    from web.community_feed import Place
    from web.pages import community_share as share
    kept = {}
    monkeypatch.setattr(share, 'safe_user_set', kept.__setitem__)
    monkeypatch.setattr(share, 'safe_user_pop', lambda key, default=None: kept.pop(key, default))
    monkeypatch.setattr(share.ui.navigate, 'to', lambda _url: None)
    share.write_about(QUESTION, [Place(MS_A, 'T-S AS 2.1', 2)], 'Who wrote this?')
    monkeypatch.setattr(share, 'pages_of', lambda _sys_id, _volume='': 1)

    async def steps(user):
        await _open(user, '/_test/share')
        assert next(e for e in _all(user) if isinstance(e, ui.textarea)).value == 'Who wrote this?'
        html = ' '.join(e.content or '' for e in _all(user) if isinstance(e, ui.html))
        assert 'T-S AS 2.1' in html and not kept
    _go(steps)
