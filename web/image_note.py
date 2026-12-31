# -*- coding: utf-8 -*-
"""Browse says when the image its address names has no transcription and another page is shown
(shared/image_note.py). Tests: tests/test_image_note.py."""
from __future__ import annotations

from typing import Any

from nicegui import ui

from shared.image_note import shown_instead
from web.client_guard import client_gone
from web.translations import tr


def tell_shown_instead(container: ui.element, asked: Any, shown: Any) -> None:
    """On the page of *container*: a page is loaded by a task, which has no page of its own."""
    if asked is None or client_gone(container):
        return
    with container:
        note = shown_instead(asked, shown, tr)
        if note:
            ui.notify(note, type='info', timeout=8000)


__all__ = ['tell_shown_instead']
