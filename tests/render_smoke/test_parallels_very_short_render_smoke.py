# -*- coding: utf-8 -*-
"""Render-smoke: "Also very short passages" on the /parallels page.

tests/test_parallels_stages_page.py tests the module's state and run, and
pins where the page calls it. This drives the page itself: the real Run
button and handler, with a stand-in letter-level searcher (no index) that
answers the first search with one manuscript and the second with that page
again, another page of the same manuscript and a new manuscript. The visitor
must see the first list, a line saying what only the second search found
with a button to it, the group with its count, and the other page under the
manuscript the first search already listed -- never as a second entry.
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest
from nicegui import core, ui
from nicegui.context import context as _nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret

import web.main  # noqa: F401  -- registers /parallels on core.app at import
from shared.genizah_translations import TRANSLATIONS
from web import research_jobs
from web.state import state as _web_state
from tests.render_smoke._bounded_run import run_bounded

MS_A = '990000000010205171'
MS_B = '990000000020205171'
TEXT = 'ברוך אתה יי אלהינו מלך העולם אשר קדשנו במצותיו וצונו על נטילת ידים'


def _row(ms, page, windows):
    return {'raw_header': f'IE{ms}_{page}', 'score': 30.0, 'final_score': 30.0,
            'text': 'ברוך *אתה* יי', 'source_ctx': 'ברוך *אתה* יי', 'snippet': '',
            'chunk_hits': [], 'page_windows': tuple(windows)}


class _Searcher:
    def __init__(self, stage, calls):
        self.stage, self.calls = stage, calls

    def search_composition_logic(self, text, **kwargs):
        self.calls.append(self.stage)
        main = [_row(MS_A, 1, [(0, 30)])]
        if self.stage == 1:
            main += [_row(MS_A, 2, [(5, 26)]), _row(MS_B, 1, [(0, 22)])]
        return {'main': main, 'filtered': [], 'truncated_to_200': False,
                'dropped_text_lookup_failures': 0, 'query_report': {}}


@asynccontextmanager
async def _parallels_user(calls, language):
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    saved = (_web_state.is_ready, _web_state.searcher, _web_state.lab_engine, _web_state.meta_mgr)
    _web_state.is_ready = lambda: True
    _web_state.searcher = SimpleNamespace()
    _web_state.lab_engine = SimpleNamespace(settings=None)
    _web_state.meta_mgr = SimpleNamespace(csv_bank={})
    saved_executor = research_jobs._wait_executor
    research_jobs._wait_executor = None

    def factory(fetcher, **kwargs):
        return _Searcher(kwargs.get('stage', 0), calls)
    try:
        prepare_simulation()
        set_storage_secret('render-smoke-test-secret', {})
        with patch('web.pages.parallels.passage_available', return_value=True), \
                patch('web.pages.parallels.get_passage_searcher', factory), \
                patch('web.passage_assets.get_passage_searcher', factory), \
                patch('web.main._resolve_ui_language', return_value=language):
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                async with core.app.router.lifespan_context(core.app):
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(core.app),
                        base_url='http://test',
                    ) as client:
                        yield User(client)
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)
        (_web_state.is_ready, _web_state.searcher, _web_state.lab_engine,
         _web_state.meta_mgr) = saved
        research_jobs._wait_executor = saved_executor


def _texts(user):
    return {getattr(el, 'text', None) for el in user.client.elements.values()} - {None}


@pytest.mark.parametrize('language', ['en', 'he'])
def test_the_second_search_adds_its_own_group_and_evidence(language):
    calls = []
    saved_slot_stack = list(_nicegui_context.slot_stack)

    def t(english):
        return TRANSLATIONS[english] if language == 'he' else english

    async def _go():
        async with _parallels_user(calls, language) as user:
            await user.open('/parallels')
            length = next(e for e in user.client.elements.values()
                          if isinstance(e, ui.select) and isinstance(e.options, dict)
                          and 'very_short' in e.options)
            assert list(length.options) == ['normal', 'short', 'very_short', 'long']
            assert length.options['very_short'] == t('Also very short passages')
            # With letter-level search the placeholder also holds the marked-words hint
            # (web/pages/parallels_cues.py::placeholder), so match its first line.
            text_box = next(e for e in user.find(kind=ui.textarea).elements
                            if (e.props.get('placeholder') or '').startswith(
                                t('Paste your Hebrew text here...')))
            with user.client:
                length.value = 'very_short'
                text_box.value = TEXT
            user.find(kind=ui.button, content=t('Find Parallels')).click()
            try:
                await user.should_see(f"{t('Found only in very short passages')}: 1", retries=200)
            except AssertionError as exc:
                raise AssertionError(f'searches run: {calls}; notifications: '
                                     f'{list(user.notify.messages)}') from exc
            texts = _texts(user)
            expansions = {e.props.get('label') or getattr(e, '_text', None)
                          for e in user.client.elements.values() if isinstance(e, ui.expansion)}
            expansions |= {getattr(e, 'text', None) for e in user.client.elements.values()
                           if isinstance(e, ui.expansion)}
            assert f"{t('Found only in very short passages')} (1)" in expansions, expansions
            assert f"{t('Further very short passages')} (1)" in expansions, expansions
            assert t('Show') in texts | {getattr(b, 'text', None) for b in
                                         user.find(kind=ui.button).elements}
            # The first list is the first search's: one manuscript, one match.
            assert '1 matches in 1 manuscripts' in texts or language == 'he'

    try:
        run_bounded(_go())
    finally:
        _nicegui_context.slot_stack.clear()
        _nicegui_context.slot_stack.extend(saved_slot_stack)
    assert calls == [0, 1], 'the first search, then the second'
