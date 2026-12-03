# -*- coding: utf-8 -*-
"""Render-smoke: marked words on the /parallels page.

tests/test_parallels_cues_page.py tests the module and pins where the page
calls it. This drives the page itself: the real Run button and handler, with
a stand-in letter-level searcher (no index) that answers with two
manuscripts, one with a marked word found beside its parallel. The visitor
must see the hint in the source box's placeholder, the filter with its count,
the word and its excerpts in the parallel, and, with the filter on, only the
manuscript that has one; turning it off brings the other back.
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
from web.pages.parallels_cues import FILTER_LABEL, HINT
from web.state import state as _web_state
from tests.render_smoke._bounded_run import run_bounded

NL = chr(10) * 2  # the blank line between the paste prompt and the hint
MS_A = '990000000010205171'
MS_B = '990000000020205171'
TEXT = 'ברוך אתה יי אלהינו מלך העולם אשר *קדשנו* במצותיו וצונו על נטילת ידים'
ONLY_B = 'עמוד בלי מילת זיהוי'


def _row(ms, text, words):
    return {'raw_header': f'IE{ms}_1', 'score': 30.0, 'final_score': 30.0,
            'text': text, 'source_ctx': 'ברוך *אתה* יי', 'snippet': '', 'chunk_hits': [],
            'page_windows': ((0, 30),),
            'cue_hits': [{'cue': w, 'ms': f'אשר *{w}* במצותיו', 'src': f'אשר *{w}* במצותיו'}
                         for w in words],
            'cue_pattern': '|'.join(words)}


class _Searcher:
    def __init__(self, calls):
        self.calls = calls

    def search_composition_logic(self, text, **kwargs):
        self.calls.append((text, kwargs.get('mark_cues')))
        return {'main': [_row(MS_A, 'ברוך *אתה* יי', ['קדשנו']), _row(MS_B, ONLY_B, [])],
                'filtered': [], 'truncated_to_200': False, 'cues': ['קדשנו'],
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
        return _Searcher(calls)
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
def test_the_filter_shows_only_the_manuscript_with_a_marked_word(language):
    calls = []
    saved_slot_stack = list(_nicegui_context.slot_stack)

    def t(english):
        return TRANSLATIONS[english] if language == 'he' else english

    async def _go():
        async with _parallels_user(calls, language) as user:
            await user.open('/parallels')
            boxes = [e for e in user.find(kind=ui.textarea).elements
                     if e.props.get('placeholder') == t('Paste your Hebrew text here...') + NL + t(HINT)]
            assert len(boxes) == 1, 'the hint is in the source box, under the paste prompt'
            assert t(HINT) not in _texts(user), 'not a label of its own'
            text_box = boxes[0]
            with user.client:
                text_box.value = TEXT
            user.find(kind=ui.button, content=t('Find Parallels')).click()
            try:
                await user.should_see(t(FILTER_LABEL), retries=200)
            except AssertionError as exc:
                raise AssertionError(f'searches run: {calls}; notifications: '
                                     f'{list(user.notify.messages)}') from exc
            texts = _texts(user)
            assert t('{n} of {m} manuscripts').format(n=1, m=2) in texts
            assert t('Marked word: {word}').format(word='קדשנו') in texts
            assert ONLY_B in texts
            (box,) = [e for e in user.client.elements.values()
                      if isinstance(e, ui.checkbox) and e.text == t(FILTER_LABEL)]
            assert box.value is False, 'off by default'

            user.find(kind=ui.checkbox, content=t(FILTER_LABEL)).click()
            await user.should_not_see(ONLY_B)
            assert t('Marked word: {word}').format(word='קדשנו') in _texts(user)

            (box,) = [e for e in user.client.elements.values()
                      if isinstance(e, ui.checkbox) and e.text == t(FILTER_LABEL)]
            assert box.value is True
            user.find(kind=ui.checkbox, content=t(FILTER_LABEL)).click()
            await user.should_see(ONLY_B)

    try:
        run_bounded(_go())
    finally:
        _nicegui_context.slot_stack.clear()
        _nicegui_context.slot_stack.extend(saved_slot_stack)
    assert calls and all(flag is True for _text, flag in calls), calls
    assert calls[0][0] == TEXT, 'the marked text goes to the searcher, which takes the marks out'
