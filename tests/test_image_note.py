# -*- coding: utf-8 -*-
"""An image that has no transcription was asked for, and the page before it is shown: the note that says so
(shared/image_note.py), on the website's Browse (web/image_note.py) and its lists.

The desktop's calls are tests/test_community_open_in_browse_qt.py's. The index and the database are stand-ins."""
from __future__ import annotations

import asyncio

import pytest
from nicegui import ui

from shared.genizah_translations import TRANSLATIONS
from shared.image_note import shown_instead
from tests.test_browse_recents_off_loop import supabase_offline  # noqa: F401  (a fixture)
from tests.test_browse_start import SYS_A, _browse_page
from web.translations import tr

NOTE = 'Image {n} has no transcription; image {shown} is shown.'


@pytest.mark.parametrize('asked, shown, said', [
    (5, 4, 'Image 5 has no transcription; image 4 is shown.'),
    ('5', 4, 'Image 5 has no transcription; image 4 is shown.'),
    (1, 2, 'Image 1 has no transcription; image 2 is shown.'),       # nothing before it: the first page
    (4, 4, ''), ('4', 4, ''),
    (None, 2, ''), ('', 2, ''), ('FL12', 2, ''), (0, 1, ''),         # no image was named
    (5, None, ''), (5, 0, ''),                                       # nothing is shown
])
def test_the_note_is_for_an_image_named_and_not_shown(asked, shown, said):
    assert shown_instead(asked, shown, str) == said


def test_the_note_in_hebrew():
    assert shown_instead(5, 4, TRANSLATIONS.get) == 'לתמונה 5 אין תעתיק; מוצגת תמונה 4.'


@pytest.mark.usefixtures('supabase_offline')
@pytest.mark.parametrize('address, shown', [
    ({'initial_page': 5}, 4),
    ({'initial_page': 1}, 2),
    ({'initial_page': 4}, None),
    ({}, None),                         # no image named: the first page is what was asked for, whatever its number
])
def test_browse_says_that_another_image_than_the_addresss_is_shown(monkeypatch, address, shown):
    import web.pages.browse as browse
    said = []
    monkeypatch.setattr(browse.ui, 'notify', lambda text, *a, **k: said.append(text))
    _browse_page(monkeypatch, initial_sys_id=SYS_A, address=address, transcribed=(2, 3, 4))
    assert said == ([tr(NOTE).format(n=address['initial_page'], shown=shown)] if shown else [])


@pytest.mark.usefixtures('supabase_offline')
def test_turning_the_page_after_it_says_nothing_more(monkeypatch):
    import web.pages.browse as browse
    said = []
    monkeypatch.setattr(browse.ui, 'notify', lambda text, *a, **k: said.append(text))

    def back(elements):
        return [e for e in elements if isinstance(e, ui.button)
                and str(e._props.get('data-action', '')).strip('"') == 'prev'][-1:]
    seen, _remembered = _browse_page(monkeypatch, initial_sys_id=SYS_A, address={'initial_page': 5},
                                     transcribed=(2, 3, 4), act=back)
    assert back(seen['elements']), 'the page has no button to the page before'
    assert said == [tr(NOTE).format(n=5, shown=4)]


def test_a_page_left_meanwhile_is_told_nothing(monkeypatch):
    from web import image_note
    monkeypatch.setattr(image_note, 'client_gone', lambda _container: True)
    image_note.tell_shown_instead(object(), 5, 4)


def test_the_note_is_said_from_a_task_with_no_page_of_its_own(monkeypatch):
    from nicegui import core
    from nicegui.client import Client
    from nicegui.functions.notify import notify
    from nicegui.testing.general import prepare_simulation
    from web import image_note
    monkeypatch.setattr(ui, 'notify', notify)       # a simulated visitor of another test leaves its own there
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)
    prepare_simulation()

    async def go():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page('/_image_note')) as client:
            box = ui.column()

        async def task():
            image_note.tell_shown_instead(box, 5, 4)
        await asyncio.create_task(task())
        return [message for message in client.outbox.messages if message[1] == 'notify']
    (_client, _kind, sent), = asyncio.run(go())
    assert sent['message'] == tr(NOTE).format(n=5, shown=4)
