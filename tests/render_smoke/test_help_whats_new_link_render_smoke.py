"""Render-smoke: the Help Center links to /whats-new, in both languages (2026-12-12).

Every line in the header's New Features! menu carries a date, and once they end the menu is
empty and its button hides (tests/render_smoke/test_whats_new_banner.py). The Help Center's
link, beside the video tour's, keeps every version's news reachable.
"""

from __future__ import annotations

import os
from contextlib import ExitStack, asynccontextmanager
from unittest.mock import AsyncMock, patch

import httpx

import web.main as _web_main  # noqa: F401  -- registers /help on core.app
from nicegui import core
from nicegui.context import context as nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret

from tests.render_smoke._bounded_run import run_bounded

_LABELS = {'en': "What's New in every version", 'he': 'מה חדש בכל גרסה'}


@asynccontextmanager
async def _help_user(lang: str):
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('help-whats-new-render-smoke-secret', {})
        with ExitStack() as stack:
            stack.enter_context(patch('web.main.discovery_methods_noindex', return_value=False))
            stack.enter_context(
                patch('web.main.get_all_band_precision', new=AsyncMock(return_value={})))
            stack.enter_context(
                patch('web.main.get_band_claim_counts', new=AsyncMock(return_value={})))
            stack.enter_context(patch('web.main._resolve_ui_language', return_value=lang))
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


def _seen(lang):
    """For each link marked help-whats-new / help-video-tour: (its href, the text inside it)."""
    found = {}

    async def driver(user):
        await user.open('/help')
        with user._client:
            for element in user._client.elements.values():
                props = getattr(element, '_props', None) or {}
                testid = props.get('data-testid')
                if testid in ('help-whats-new', 'help-video-tour'):
                    texts = ' '.join(str(getattr(e, 'text', '') or '') for e in element.descendants())
                    found[testid] = (props.get('href'), texts.strip())

    async def invoke():
        async with _help_user(lang) as user:
            await driver(user)

    saved_slots = list(nicegui_context.slot_stack)
    try:
        run_bounded(invoke())
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)
    return found


def test_the_help_center_links_to_every_versions_news_in_both_languages():
    for lang in ('en', 'he'):
        found = _seen(lang)
        assert found.get('help-whats-new') == ('/whats-new', _LABELS[lang]), (lang, found)
        assert 'help-video-tour' in found, (lang, found)      # beside the video tour's link
