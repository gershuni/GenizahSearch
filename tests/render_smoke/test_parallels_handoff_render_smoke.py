# -*- coding: utf-8 -*-
"""Render-smoke: /parallels opened with a text a page kept in this browser's storage
(``/parallels?handoff=<id>``, web/parallels_handoff.py).

Browse's "search for parallels" put the page's text in the address, and a long page (Ms. FR
9-002.1, page 16) made a request line nginx refused: 414 Request-URI Too Large. Drives the real
page: a text kept by one page fills the text box of the next whole (far past what any address
holds); an id this browser does not hold opens the page empty and says the text is gone; a text
cut to the handoff's limit says so.
"""
from __future__ import annotations

from unittest.mock import patch

import pytest
from nicegui import ui
from nicegui.context import context as _nicegui_context

from shared.genizah_translations import TRANSLATIONS
from tests.render_smoke._bounded_run import run_bounded
from tests.render_smoke.test_parallels_very_short_render_smoke import _parallels_user
from web import parallels_handoff

STAGE = '/_render_smoke/parallels-handoff-stage'
# Text from the page the report was about, repeated: 3,300 characters, about 18 KB encoded.
LONG = 'שמדליקין בו על גבי דבר שאין מדליקין בו אין מדליקין בו . ' * 60
GONE = ('The text sent to Parallels Search is no longer available in this browser. '
        'Send it again from its page.')
CUT = "Only the first {n} of the text's {total} characters were sent."
_staged = {}


@ui.page(STAGE)
def _stage_page(text: str = 'long'):
    """Keeps a text as Browse's button does, and shows the address it would go to."""
    address = parallels_handoff.stage_parallels_text(LONG if text == 'long' else text)
    _staged['address'] = address
    ui.label(f'staged: {address}')


def _source_box(user, language):
    placeholder = TRANSLATIONS['Paste your Hebrew text here...'] if language == 'he' else \
        'Paste your Hebrew text here...'
    return next(e for e in user.find(kind=ui.textarea).elements
                if (e.props.get('placeholder') or '').startswith(placeholder))


def _drive(driver, language='en'):
    saved_slot_stack = list(_nicegui_context.slot_stack)

    async def _go():
        async with _parallels_user([], language) as user:
            await driver(user)
    try:
        run_bounded(_go())
    finally:
        _nicegui_context.slot_stack.clear()
        _nicegui_context.slot_stack.extend(saved_slot_stack)


@pytest.mark.parametrize('language', ['en', 'he'])
def test_a_kept_text_fills_the_text_box_whole(language):
    async def driver(user):
        await user.open(STAGE)
        address = _staged['address']
        assert address and address.startswith('/parallels?handoff='), address
        await user.open(address)
        assert _source_box(user, language).value == LONG
        assert not [m for m in user.notify.messages if 'no longer' in m or 'כבר אינו' in m]
        # A reload of the same address finds the same text.
        await user.open(address)
        assert _source_box(user, language).value == LONG
    _drive(driver, language)


@pytest.mark.parametrize('language', ['en', 'he'])
def test_an_id_this_browser_does_not_hold_says_the_text_is_gone(language):
    async def driver(user):
        await user.open('/parallels?handoff=abcdefghijkl')
        assert _source_box(user, language).value == ''
        expected = TRANSLATIONS[GONE] if language == 'he' else GONE
        assert expected in list(user.notify.messages), list(user.notify.messages)
    _drive(driver, language)


def test_a_text_cut_to_the_handoff_limit_says_so():
    async def driver(user):
        with patch.object(parallels_handoff, 'HANDOFF_TEXT_MAX', 1000):
            await user.open(STAGE)
        address = _staged['address']
        await user.open(address)
        assert _source_box(user, 'en').value == LONG[:1000]
        message = CUT.format(n='1,000', total=f'{len(LONG):,}')
        assert message in list(user.notify.messages), list(user.notify.messages)
    _drive(driver)


def test_the_text_in_the_address_still_opens_as_before():
    """Old links and the start page's examples carry ``text=``; they are unchanged."""
    async def driver(user):
        await user.open('/parallels?text=' + 'ברוך%20אתה%20יי%20אלהינו')
        assert _source_box(user, 'en').value == 'ברוך אתה יי אלהינו'
        assert not user.notify.messages
    _drive(driver)
