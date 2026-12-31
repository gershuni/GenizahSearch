# -*- coding: utf-8 -*-
"""Signing out, from any page of the website that has a Logout.

The page is then loaded again with no account, so the reader's own drafts are no longer in it. Loading it again
would also lose what was typed and not saved: a page that can hold such text says here how it is kept
(``keep_before_sign_out``), and a reader whose text could not be kept stays signed in, with it on screen.
Tests: tests/test_sign_out.py, tests/test_browse_correction_off_loop.py.
"""
from __future__ import annotations

import logging
from typing import Awaitable, Callable

from nicegui import Client, ui

from web.auth_state import do_logout
from web.translations import tr

logger = logging.getLogger(__name__)

_KEEP = 'keep_before_sign_out'


def keep_before_sign_out(client: Client, keep: Callable[[], Awaitable[bool]]) -> None:
    """*keep* is awaited before the reader of this page signs out. It answers whether all was kept, and says on the
    page what was not."""
    client.storage[_KEEP] = keep


async def sign_out() -> None:
    keep = ui.context.client.storage.get(_KEEP)
    if keep is not None:
        try:
            kept = await keep()
        except Exception as e:
            logger.error('What was typed could not be kept before signing out: %s', e)
            ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
            return
        if not kept:
            return
    do_logout()
    ui.notify(tr('Logged out'), type='info')
    ui.navigate.reload()


__all__ = ['keep_before_sign_out', 'sign_out']
