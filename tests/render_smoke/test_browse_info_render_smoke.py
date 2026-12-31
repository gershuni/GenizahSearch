# -*- coding: utf-8 -*-
"""Browse's Info: read when it is opened, kept while its manuscript is on screen, open on the next visit."""
import io
import threading
from types import SimpleNamespace
from unittest.mock import patch

from docx import Document
from nicegui import ui

from shared.codex_contents import Contents
from shared.manuscript_info import Field, Info, Text
from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE,
    _all_elements,
    _open_browse,
    _run_browse,
    _wait_until,
)
from web.pages import browse_info


def _said(user):
    [card] = [e for e in _all_elements(user) if e.props.get('data-testid') == 'browse-info']
    [body] = [e for e in card.descendants() if isinstance(e, ui.html)]
    return body.content


def test_info_is_read_once_it_is_opened_and_stays_open():
    asked, pages = [], []
    real = browse_info.BrowseInfo.__init__

    def init(self, *args, **more):
        real(self, *args, **more)
        pages.append(self)

    def read(sys_id, *_rest):
        asked.append(sys_id)
        return Info(sys_id, facts=[Field('Material', (Text('Paper of Fustat'),))])

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        assert asked == [] and _said(user) == ''                       # closed: nothing is read
        with user.client:
            await pages[-1]._heard(SimpleNamespace(args={'does': 'open', 'on': True, 'keep': True}))
        await _wait_until(lambda: 'Paper of Fustat' in _said(user))
        assert 'Paper of Fustat' in _said(user)
        with user.client:
            await pages[-1]._heard(SimpleNamespace(args={'does': 'word'}))
        await _wait_until(lambda: user.download.http_responses)
        [made] = user.download.http_responses
        assert 'Paper of Fustat' in '\n'.join(one.text for one in Document(io.BytesIO(made.content)).paragraphs)
        # what a page could send that is not the pane's own changes nothing
        with user.client:
            for args in (None, 'x', {'does': 'report', 'which': '99'}, {'does': 'report', 'which': 'x'}):
                await pages[-1]._heard(SimpleNamespace(args=args))
        await _open_browse(user, lambda texts: 'Edit' in texts)
        await _wait_until(lambda: 'Paper of Fustat' in _said(user))
        assert pages[-1].is_open and 'Paper of Fustat' in _said(user)

    with patch.object(browse_info.BrowseInfo, '__init__', init), patch.object(browse_info, 'read', read):
        _run_browse(OPEN_PAGE, driver)


def test_the_works_of_a_codex_come_after_the_pane_is_drawn_and_a_failure_leaves_the_list():
    wait, seen, answers = threading.Event(), [], [OSError('down'), Contents(('1) Work',), ({'sys_id': '1'},))]

    def read(sys_id, *rest):
        contents = rest[-1]
        seen.append(contents)
        return Info(sys_id, contents=(Text('Work', href='ktiv:990000639340205171' if contents else ''),), ask_contents=not contents)

    def ask(_sys_id):
        wait.wait(20)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        await _wait_until(lambda: 'Work' in _said(user))
        assert 'Work' in _said(user) and '990000639340205171' not in _said(user)      # shown before the library answered
        wait.set()
        await _wait_until(lambda: len(answers) == 1)
        assert set(seen) == {None} and 'Work' in _said(user)
        await _open_browse(user, lambda texts: 'Edit' in texts)
        await _wait_until(lambda: '990000639340205171' in _said(user))
        assert '990000639340205171' in _said(user) and answers == [] and sum(one is not None for one in seen) == 1

    with patch.object(browse_info, 'read', read), patch.object(browse_info, 'ask_contents', ask), \
            patch.object(browse_info, 'safe_user_get', lambda key, default=None: key == browse_info.OPEN_KEY or default):
        _run_browse(OPEN_PAGE, driver)


def test_a_failed_read_says_so():
    def read(*_args):
        raise OSError('no file')

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        await _wait_until(lambda: 'could not be loaded' in _said(user))
        assert 'could not be loaded' in _said(user)

    with patch.object(browse_info, 'read', read), \
            patch.object(browse_info, 'safe_user_get', lambda key, default=None: key == browse_info.OPEN_KEY or default):
        _run_browse(OPEN_PAGE, driver)
