# -*- coding: utf-8 -*-
"""Signing out on the website (web/sign_out.py): what was typed and not saved is kept first, and a reader whose
text could not be kept stays signed in. Browse's own part is tests/test_browse_correction_off_loop.py's; the menu's
Logout, tests/render_smoke/test_user_menu.py's. Nothing here signs anyone out."""
from __future__ import annotations

import asyncio
import itertools

import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation

from web import sign_out as module
from web.translations import tr

_paths = itertools.count()
DONE = ['signed out', tr('Logged out'), 'reload']


@pytest.fixture
def out(monkeypatch):
    """``out(keep)``: signs out on a page that keeps what was typed with *keep*; what happened, in its order."""
    done = []
    monkeypatch.setattr(module, 'do_logout', lambda: done.append('signed out'))
    monkeypatch.setattr(ui, 'notify', lambda text, **_kw: done.append(text))
    monkeypatch.setattr(ui.navigate, 'reload', lambda: done.append('reload'))
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)
    prepare_simulation()

    def go(keep=None):
        async def run():
            core.loop = asyncio.get_running_loop()
            with Client(ui.page(f'/_sign_out_{next(_paths)}')) as client:
                if keep is not None:
                    async def keeping():
                        done.append('kept')
                        return keep()
                    module.keep_before_sign_out(client, keeping)
                await module.sign_out()
        asyncio.run(run())
        return done
    return go


def test_a_page_with_nothing_typed_signs_out(out):
    assert out() == DONE


def test_what_was_typed_is_kept_before_the_account_goes(out):
    assert out(lambda: True) == ['kept', *DONE]


def test_text_that_could_not_be_kept_keeps_the_reader_signed_in(out):
    assert out(lambda: False) == ['kept'], 'the page said why; nothing else happens'


def test_an_error_while_keeping_it_is_said_and_keeps_the_reader_too(out):
    assert out(lambda: 1 / 0) == ['kept', tr('The change could not be saved. Check your connection and try again.')]
