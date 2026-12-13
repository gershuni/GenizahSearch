# -*- coding: utf-8 -*-
"""Render-smoke: Quick View's lifetime and its moves between results (web/pages/search_results.py).

* It is opened from a result card, and a running search redraws its result list several times, each
  redraw deleting the cards. NiceGUI deletes a dialog with the place it was made in, so Quick View closed
  under the reader. It now survives the redraw, and goes, with all it made, once it has closed.
* Next / Previous result shows the move at once: the previous result's page gives way to a loading sign
  (full screen pressed meanwhile too), never staying under the new result's header.
* An answer belongs to the load it was asked for: after A -> B -> A, A's first, late answer is dropped;
  nothing draws into a dialog closed while it loaded.
* The reader staying on a result reads the next one's library images ahead, in the way they move, and
  moving there uses that read; a result opened on its own reads nothing ahead.
* The search's list changes while Quick View is open (rows coming in): Quick View moves through the new
  list from the hit on screen.
* A version the reader chose stays over a redraw of its page (full screen and back, a late page count),
  and goes with the page.
* Staying on a result asks the browser for the next one's first image, the one Quick View then draws.

Drives the real dialog on a page of its own, opened from a button in a card in a container the tests clear
as the search page's redraw does, over the stubs of
tests/render_smoke/test_quick_view_without_automatic_text_render_smoke.py.
"""
from __future__ import annotations

import asyncio
import gc
import html
import json
import threading
import time

import pytest
from types import SimpleNamespace
from unittest.mock import patch

from unittest.mock import AsyncMock

from nicegui import Client, events, ui

from tests.render_smoke import test_quick_view_without_automatic_text_render_smoke as qv
from web.pages import search_results
from web.services import BrowsePage
from web.translations import using_language

PAGE = '/_render_smoke/quick-view-lifetime'
A, B, C = '990051700010205171', '990051700020205171', '990051700030205171'
SHELFMARKS = {A: 'T-S A 1', B: 'T-S B 2', C: 'T-S C 3'}
_STATE = {}


def _result(sys_id, img='1'):
    return {'display': {'id': sys_id, 'shelfmark': SHELFMARKS[sys_id], 'title': '', 'img': img, 'source': 'V0.8',
                        'library_code': 'CUL'}, 'snippet': '', 'full_text': ''}


def _bp(sys_id, text):
    return BrowsePage(uid=f'u-{sys_id}', p_num=1, text=text, full_header=f'{sys_id}_IE1_P000001_FL1', total_pages=1,
                      current_idx=1, sys_id=sys_id, shelfmark=SHELFMARKS[sys_id], library_code='CUL')


class _Service:
    """Each manuscript's one page reads 'TEXT OF <shelfmark>'; ``slow`` ones take ``delay`` s, the first time
    only when ``first_only``, and that first read says 'FIRST READ'."""

    def __init__(self, slow=(), delay=1.0, first_only=False):
        self.slow, self.delay, self.first_only = set(slow), delay, first_only
        self.reads = {}
        self.lock = threading.Lock()

    def get_browse_page(self, sys_id, p_num=None, direction=0, volume_ie=None, **_kw):
        with self.lock:
            n = self.reads[sys_id] = self.reads.get(sys_id, 0) + 1
        if sys_id in self.slow and (n == 1 or not self.first_only):
            time.sleep(self.delay)
            if self.first_only:
                return _bp(sys_id, 'FIRST READ')
        return _bp(sys_id, f'TEXT OF {SHELFMARKS[sys_id]}')

    def get_full_manuscript(self, sys_id):
        return []


class _Library:
    """quick_view_external_images: answers at once, and notes whom it was asked for."""

    def __init__(self):
        self.asked = []

    def __call__(self, sys_id):
        self.asked.append(sys_id)
        return {'sys_id': sys_id}


@ui.page(PAGE)
def _lifetime_page(case: str = 'abc', start: int = 0, img: str = '1', alone: int = 0, trail: int = 0):
    results = [_result({'a': A, 'b': B, 'c': C}[c], img) for c in case]
    search_state = SimpleNamespace(displayed_results=results, title_translations={}, printed_ids=set(),
                                   translation_data={})
    if trail:   # the bar's list, kept as the results page keeps it (keep_results_trail): A and B only
        search_state.trail_results, search_state.trail_token, search_state.trail_size = results, 'tok', 2
    _STATE['search_state'] = search_state

    def _open():
        with using_language('en'):
            search_results.open_advanced_dialog(search_state, SimpleNamespace(),
                                                None if alone else start, results[start])

    with ui.column() as container:     # the search page's results container
        with ui.card():                 # a result card
            ui.button('Quick View', on_click=_open).props('aria-label="Open Quick View"')
    _STATE['container'] = container


def _dialogs(user):
    return [e for e in qv._elements(user) if isinstance(e, ui.dialog)]


def _text(user):
    return qv._html(user) + ' ' + ' '.join(qv._labels(user))


def _loading_sign(user):
    return [e for e in qv._elements(user) if search_results.QUICK_VIEW_LOADING_ATTR in e.props]


def _fire(user, element, event):
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.type == event and listener.handler is not None:
                events.handle_event(listener.handler, events.GenericEventArguments(
                    sender=element, client=user._client, args={}))


async def _open(user, case='abc', shown='TEXT OF T-S A 1', start=0, img='1', alone=0, trail=0):
    await user.open(f'{PAGE}?case={case}&start={start}&img={img}&alone={alone}&trail={trail}')
    await qv._wait_until(lambda: qv._button(user, 'Open Quick View'))
    [opener] = qv._button(user, 'Open Quick View')
    qv._click(user, opener)
    if shown:
        await qv._wait_until(lambda: shown in _text(user))
        assert shown in _text(user), 'Quick View never drew its first result'


def _run(driver, service=None, library=None):
    async def wrapped(user):
        with patch.object(search_results, 'get_service', lambda: service or _Service()), \
                patch.object(search_results, 'quick_view_external_images', library or _Library()):
            return await driver(user)
    qv._run(wrapped)


def _next(user):
    qv._click(user, qv._button(user, 'Next')[0])


def _previous(user):
    qv._click(user, qv._button(user, 'Previous')[0])


def test_quick_view_survives_a_redraw_of_the_result_list():
    async def driver(user):
        await _open(user)
        [dialog] = _dialogs(user)
        with user._client:
            _STATE['container'].clear()        # the search redraws its list: the card is deleted
        gc.collect()                           # and with it what NiceGUI ties the dialog to
        await asyncio.sleep(0.1)
        assert not dialog.is_deleted, 'the redraw of the result list closed Quick View'
        assert dialog.value, 'the redraw of the result list closed Quick View'
        _next(user)                            # and it still works
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
        assert 'TEXT OF T-S B 2' in _text(user)

    _run(driver)


def test_a_closed_quick_view_leaves_nothing_behind():
    async def driver(user):
        await user.open(f'{PAGE}?case=abc')
        await qv._wait_until(lambda: qv._button(user, 'Open Quick View'))
        before = {e.id for e in qv._elements(user)}
        await _open_again(user)
        [dialog] = _dialogs(user)
        with user._client:
            dialog.close()
        _fire(user, dialog, 'hide')            # Quasar's hide, after the closing transition
        gc.collect()
        await asyncio.sleep(0.1)
        assert dialog.is_deleted, 'a closed Quick View stays in the page'
        left = {e.id for e in qv._elements(user)} - before
        assert not left, f'a closed Quick View left {len(left)} elements behind'

    async def _open_again(user):
        [opener] = qv._button(user, 'Open Quick View')
        qv._click(user, opener)
        await qv._wait_until(lambda: 'TEXT OF T-S A 1' in _text(user))

    _run(driver)


def test_next_shows_a_loading_sign_not_the_previous_page_and_full_screen_keeps_it():
    async def driver(user):
        await _open(user)
        _next(user)
        await qv._wait_until(lambda: _loading_sign(user), timeout=0.8)
        assert _loading_sign(user), 'no loading sign while the next result loads'
        assert 'TEXT OF T-S A 1' not in _text(user), "the previous result's page stayed under the new header"
        assert 'T-S A 1' not in _text(user), "the previous result's info bar (its PGP / FJMS buttons) stayed"
        assert 'T-S B 2' in _text(user), 'the loading sign does not say which result is coming'
        assert 'Result 2 / 3' in qv._labels(user)
        # Full screen pressed while it loads: still the loading sign, not the previous page.
        qv._click(user, qv._button(user, 'Fullscreen')[0])
        await asyncio.sleep(0.05)
        assert _loading_sign(user) and 'TEXT OF T-S A 1' not in _text(user), \
            "full screen drew the previous result's page under the new header"
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=5)
        assert 'TEXT OF T-S B 2' in _text(user) and not _loading_sign(user)

    _run(driver, service=_Service(slow={B}, delay=1.5))


def test_a_quick_answer_draws_without_a_loading_sign():
    async def driver(user):
        await _open(user)
        real_spinner, drawn = ui.spinner, []

        def spinner(*args, **kwargs):          # every sign drawn, however soon it is replaced
            drawn.append(kwargs.get('size'))
            return real_spinner(*args, **kwargs)
        with patch.object(ui, 'spinner', spinner):
            _next(user)
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=3)
            await asyncio.sleep(search_results.QUICK_VIEW_LOADING_SIGN_S + 0.1)
        assert 'TEXT OF T-S B 2' in _text(user)
        assert not drawn, 'an answer within QUICK_VIEW_LOADING_SIGN_S still flashed the loading sign'

    _run(driver)


def test_after_a_b_a_the_first_late_answer_is_dropped():
    async def driver(user):
        await _open(user, shown=None)          # A's first read takes a second
        _next(user)                            # B, at once
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
        _previous(user)                        # A again: its second read is quick
        await qv._wait_until(lambda: 'TEXT OF T-S A 1' in _text(user))
        assert 'TEXT OF T-S A 1' in _text(user)
        await asyncio.sleep(1.5)               # A's first read comes now
        assert 'FIRST READ' not in _text(user), "an earlier load's answer replaced the page on screen"
        assert 'TEXT OF T-S A 1' in _text(user)

    _run(driver, service=_Service(slow={A}, delay=1.0, first_only=True))


def test_nothing_draws_into_a_quick_view_closed_while_it_loaded():
    async def driver(user):
        await _open(user)
        warned = []
        with patch('nicegui.helpers.warn_once', lambda message, **_kw: warned.append(message)):
            _next(user)
            await asyncio.sleep(0.05)
            [dialog] = _dialogs(user)
            with user._client:
                dialog.close()
            _fire(user, dialog, 'hide')
            await asyncio.sleep(1.5)           # B's page comes now
        assert dialog.is_deleted
        assert not warned, warned

    _run(driver, service=_Service(slow={B}, delay=1.0))


def test_staying_on_a_result_reads_the_next_one_ahead_and_moving_there_uses_it():
    library = _Library()

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.05):
            await _open(user)
            await qv._wait_until(lambda: B in library.asked, timeout=2)
            assert library.asked == [A, B], library.asked
            _next(user)
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
            await qv._wait_until(lambda: C in library.asked, timeout=2)
            assert library.asked == [A, B, C], 'moving to B read its library images again'
            _previous(user)                    # back to A: read already, and nothing before it
            await qv._wait_until(lambda: 'TEXT OF T-S A 1' in _text(user))
            await asyncio.sleep(0.3)
            assert library.asked == [A, B, C], library.asked

    _run(driver, library=library)


def test_pressing_on_reads_nothing_ahead_for_the_result_left():
    library = _Library()

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.3):
            await _open(user)
            _next(user)                        # before A's dwell is over; B loads for a second
            await asyncio.sleep(0.6)           # A's dwell is over, B still loading: nothing read ahead
            assert library.asked == [A, B], library.asked
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=3)
            await qv._wait_until(lambda: C in library.asked, timeout=2)   # B stays: C is read ahead
            assert library.asked == [A, B, C], library.asked

    _run(driver, service=_Service(slow={B}, delay=1.0), library=library)


def test_moving_back_reads_the_previous_one_ahead():
    library = _Library()

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.05):
            await _open(user, start=2, shown='TEXT OF T-S C 3')
            await asyncio.sleep(0.3)           # the last result: nothing after it
            assert library.asked == [C], library.asked
            _previous(user)
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
            await qv._wait_until(lambda: A in library.asked, timeout=2)
            assert library.asked == [C, B, A], library.asked

    _run(driver, library=library)


def test_a_manuscript_already_in_memory_is_not_read_ahead():
    library = _Library()

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.05), \
                patch('web.components.image_resolution.cached_external_images',
                      lambda sid, meta_mgr=None: {} if sid == B else None):
            await _open(user)
            await asyncio.sleep(0.3)
            assert library.asked == [A], 'a manuscript whose library images are in memory was read ahead'

    _run(driver, library=library)


def test_a_result_opened_on_its_own_reads_nothing_ahead():
    library = _Library()

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.05):
            await _open(user, case='a', alone=1)
            await asyncio.sleep(0.3)
            assert library.asked == [A], library.asked

    _run(driver, library=library)


class _Pages(_Service):
    """A's three pages, 'PAGE n OF T-S A 1'; page 3 takes a second."""

    def get_browse_page(self, sys_id, p_num=None, direction=0, volume_ie=None, **_kw):
        n = max(1, min(3, (p_num or 1) + direction))
        if n == 3:
            time.sleep(1.0)
        page = _bp(sys_id, f'PAGE {n} OF {SHELFMARKS[sys_id]}')
        page.p_num, page.current_idx, page.total_pages = n, n, 3
        return page


def test_the_last_page_asked_for_is_the_one_shown():
    async def driver(user):
        await _open(user, case='a', img='2', shown='PAGE 2 OF T-S A 1')
        qv._click(user, qv._button(user, 'Next Page')[0])       # page 3, slow
        await asyncio.sleep(0.05)
        qv._click(user, qv._button(user, 'Previous Page')[0])   # page 1, at once
        await qv._wait_until(lambda: 'PAGE 1 OF T-S A 1' in _text(user))
        await asyncio.sleep(1.3)                                # page 3 comes now
        assert 'PAGE 3 OF T-S A 1' not in _text(user), 'an earlier page answer replaced the page asked for last'
        assert 'PAGE 1 OF T-S A 1' in _text(user)

    _run(driver, service=_Pages())


def test_quick_view_moves_through_the_list_the_search_redrew():
    async def driver(user):
        await _open(user, case='ab')
        assert 'Result 1 / 2' in qv._labels(user)
        search_state = _STATE['search_state']
        # The search's list changes while Quick View is open (a row comes in after A); the redraw
        # hands over copies of its rows.
        a_row, b_row = (dict(r) for r in search_state.displayed_results)
        search_state.displayed_results = [a_row, _result(C), b_row]
        _next(user)
        await qv._wait_until(lambda: 'TEXT OF T-S C 3' in _text(user))
        assert 'TEXT OF T-S C 3' in _text(user), 'Next went on in the list Quick View was opened in'
        assert 'Result 2 / 3' in qv._labels(user), sorted(qv._labels(user))
        assert qv._button(user, 'Next')[0].enabled
        _next(user)
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
        assert 'Result 3 / 3' in qv._labels(user), sorted(qv._labels(user))

    _run(driver)


def test_a_hit_the_new_list_lacks_keeps_the_list_quick_view_opened_in():
    async def driver(user):
        await _open(user, case='ab')
        _STATE['search_state'].displayed_results = [_result(C)]
        _next(user)
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
        assert 'Result 2 / 2' in qv._labels(user), sorted(qv._labels(user))

    _run(driver)


def test_more_results_after_the_only_one_enable_next_while_quick_view_is_open():
    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_LIST_WATCH_S', 0.1):
            await _open(user, case='a')        # the search's only result so far
            assert 'Result 1 / 1' in qv._labels(user)
            assert not qv._button(user, 'Next')[0].enabled
            search_state = _STATE['search_state']
            search_state.displayed_results = [dict(search_state.displayed_results[0]), _result(B)]
            await qv._wait_until(lambda: qv._button(user, 'Next')[0].enabled, timeout=2)
            assert qv._button(user, 'Next')[0].enabled, 'Next stayed disabled: more results never reach it'
            assert 'Result 1 / 2' in qv._labels(user), sorted(qv._labels(user))
            _next(user)
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
            assert 'TEXT OF T-S B 2' in _text(user)

    _run(driver)


def test_the_list_watch_goes_with_the_dialog():
    async def driver(user):
        await _open(user)
        timers = [e for e in qv._elements(user) if isinstance(e, ui.timer)]
        assert len(timers) == 1, timers
        [dialog] = _dialogs(user)
        with user._client:
            dialog.close()
        _fire(user, dialog, 'hide')
        assert timers[0].is_deleted, 'the watch of the result list outlived Quick View'

    _run(driver)


def test_a_redrawn_version_chooser_applies_no_default():
    from web.components.version_selector import create_version_selector
    applied = []

    @ui.page('/_render_smoke/quick-view-lifetime-selector')
    def _selector_page(clear: int = 0):
        with ui.column() as column:
            create_version_selector(document_id=A, page_number=1, original_text='V08',
                                    on_version_change=lambda text, info: applied.append(text),
                                    pgp_transcription={'content': 'PGP TEXT', 'attribution': 'PGP'})
        if clear:
            column.clear()     # Next result, another page, Quick View closed: the render is gone

    async def driver(user):
        await user.open('/_render_smoke/quick-view-lifetime-selector?clear=0')
        await qv._wait_until(lambda: applied, timeout=2)
        assert applied == ['PGP TEXT'], 'the control: the chooser applies its default'
        applied.clear()
        await user.open('/_render_smoke/quick-view-lifetime-selector?clear=1')
        await asyncio.sleep(0.5)
        assert applied == [], 'a version chooser no longer on the page applied its default'

    qv._run(driver)


def test_a_version_chooser_redrawn_while_it_read_applies_nothing():
    from web.components import version_selector
    applied = []

    async def slow_versions(document_id, page_number):
        await asyncio.sleep(0.4)
        return {'current_default': {'content': 'USER TEXT', 'id': 'v1', 'user': {'full_name': 'Reader'}}}

    @ui.page('/_render_smoke/quick-view-lifetime-selector-read')
    def _selector_page():
        with ui.column() as column:
            version_selector.create_version_selector(
                document_id=A, page_number=1, original_text='V08',
                on_version_change=lambda text, info: applied.append(text))
        _STATE['selector_column'] = column

    async def driver(user):
        with patch.object(version_selector, 'fetch_page_versions_async', slow_versions):
            await user.open('/_render_smoke/quick-view-lifetime-selector-read')
            await qv._wait_until(lambda: applied, timeout=2)
            assert applied == ['USER TEXT'], 'the control: the chooser applies the reader\'s default'
            applied.clear()
            await user.open('/_render_smoke/quick-view-lifetime-selector-read')
            await asyncio.sleep(0.2)           # its read started
            with user._client:
                _STATE['selector_column'].clear()
            await asyncio.sleep(0.5)           # its read comes now
            assert applied == [], 'a version chooser redrawn while it read applied its default'

    qv._run(driver)


def test_a_chooser_given_the_reader_s_choice_names_it_and_applies_no_default():
    from web.components.version_selector import create_version_selector
    applied, made = [], {}

    @ui.page('/_render_smoke/quick-view-lifetime-selector-choice')
    def _selector_page():
        with ui.column() as column:
            create_version_selector(
                document_id=A, page_number=1, original_text='V08',
                on_version_change=lambda text, info: applied.append(text),
                pgp_transcription={'content': 'PGP TEXT', 'attribution': 'PGP'},
                reader_choice={'text': 'A TRANSLATION', 'info': {
                    'source': 'translation', 'is_translation': True,
                    'label': 'English Translation', 'label_color': 'var(--q-primary)'}})
        made['column'] = column

    async def driver(user):
        await user.open('/_render_smoke/quick-view-lifetime-selector-choice')
        await asyncio.sleep(0.4)               # past the chooser's own default (0.1 s)
        [label] = [e for e in made['column'].descendants()
                   if isinstance(e, ui.button) and e.props.get('data-testid') == 'version-chooser']
        assert label.text == 'English Translation', label.text
        assert label._style.get('color') == 'var(--q-primary)', dict(label._style)
        assert applied == [], 'the chooser applied its default over the reader\'s choice'

    qv._run(driver)


def test_a_read_is_reused_only_with_an_answer():
    async def check():
        loop = asyncio.get_running_loop()
        running, answered, empty, failed = (loop.create_future() for _ in range(4))
        answered.set_result({'sys_id': A})
        empty.set_result(None)            # run.io_bound, the app stopping
        failed.set_exception(OSError('no library'))
        failed.exception()
        cancelled = loop.create_future()
        cancelled.cancel()
        usable = search_results._quick_view_usable_read
        assert usable(running) and usable(answered)
        assert not any(usable(f) for f in (None, empty, failed, cancelled))
        running.cancel()

    asyncio.run(check())


def test_reads_kept_are_every_running_one_and_the_last_finished_ones():
    async def check():
        loop = asyncio.get_running_loop()
        tasks, keep = {}, search_results._quick_view_keep_read

        def done(value):
            f = loop.create_future()
            f.set_result(value)
            return f
        running_a = loop.create_future()
        keep(tasks, A, running_a)            # the current manuscript, still reading
        for sid in ('b1', 'b2', 'b3', 'b4'):
            keep(tasks, sid, done({'sys_id': sid}))
        assert tasks[A] is running_a, 'a running read was dropped: it would be started again'
        assert list(tasks) == [A, 'b2', 'b3', 'b4'], list(tasks)
        keep(tasks, 'b2', tasks['b2'])       # reused: the latest now
        keep(tasks, 'b5', done({'sys_id': 'b5'}))
        assert list(tasks) == [A, 'b4', 'b2', 'b5'], list(tasks)
        running_a.cancel()

    asyncio.run(check())


class _NoCount(_Service):
    """Pages with no count (no automatic text in the index): Quick View counts the images, late."""

    def get_browse_page(self, sys_id, p_num=None, direction=0, volume_ie=None, **_kw):
        page = super().get_browse_page(sys_id, p_num=p_num, direction=direction, volume_ie=volume_ie)
        page.total_pages = 0
        return page


def _with_edition(driver_body):
    """A's page 1 has its FGP edition (the default over its automatic text); no Supabase reads."""
    async def driver(user):
        with patch.object(search_results, 'get_fgp_sources_for_fragment',
                          lambda sys_id: [dict(qv.EDITION)] if sys_id == A else []), \
                patch.object(search_results, 'displayed_folio_label', lambda sys_id, p, total=0: '1r'), \
                patch('web.components.version_selector.fetch_version_menu_data_async',
                      AsyncMock(return_value=([], []))):
            await driver_body(user)
    return driver


def _edition_on_screen(user):
    return 'מְשוך' in qv._html(user)


def _v08_items(user):
    """The chooser menu's V0.8 items (a menu item's text is in its section, ui.item_section)."""
    return [e for e in qv._elements(user) if isinstance(e, ui.menu_item) and not e.is_deleted
            and any('V0.8' in (getattr(d, 'text', '') or '') for d in e.descendants())]


async def _choose_v08(user):
    """The reader opens the version chooser and picks V0.8."""
    await qv._wait_until(lambda: _edition_on_screen(user) and qv._version_label(user) == 'FGP')
    assert qv._version_label(user) == 'FGP', 'the control: the edition is the default'
    qv._click(user, qv._history_buttons(user)[0])
    await qv._wait_until(lambda: _v08_items(user))
    qv._click(user, _v08_items(user)[0])
    await qv._wait_until(lambda: not _edition_on_screen(user) and 'TEXT OF T-S A 1' in qv._html(user))
    assert qv._version_label(user) == 'V0.8' and 'TEXT OF T-S A 1' in qv._html(user)


def test_a_version_chosen_stays_through_full_screen_and_back_and_goes_with_its_page():
    async def body(user):
        await _open(user, shown=None)
        await _choose_v08(user)
        qv._click(user, qv._button(user, 'Fullscreen')[0])
        await asyncio.sleep(0.2)
        assert 'TEXT OF T-S A 1' in qv._html(user) and not _edition_on_screen(user), \
            "full screen's text panel went back to the default version"
        [exit_button] = [b for b in qv._button(user, 'Exit Fullscreen')
                         if search_results.QUICK_VIEW_FULLSCREEN_EXIT_ATTR in b.props]
        qv._click(user, exit_button)
        await asyncio.sleep(0.5)               # past the chooser's own default (0.1 s)
        assert qv._version_label(user) == 'V0.8', qv._version_label(user)
        assert 'TEXT OF T-S A 1' in qv._html(user) and not _edition_on_screen(user), \
            'leaving full screen put the default version back'
        # Another result and back: the choice was that visit's, the default again.
        _next(user)
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
        _previous(user)
        await qv._wait_until(lambda: _edition_on_screen(user) and qv._version_label(user) == 'FGP')
        assert _edition_on_screen(user) and qv._version_label(user) == 'FGP'

    _run(_with_edition(body))


def test_a_version_chosen_in_a_result_already_left_does_not_follow_to_the_next():
    async def body(user):
        await _open(user, shown=None)
        await qv._wait_until(lambda: _edition_on_screen(user) and qv._version_label(user) == 'FGP')
        qv._click(user, qv._history_buttons(user)[0])
        await qv._wait_until(lambda: _v08_items(user))
        old_item = _v08_items(user)[0]
        _next(user)
        await asyncio.sleep(0)                 # the move has begun; A's chooser is still on screen
        assert not old_item.is_deleted, "A's chooser went at once: nothing tested"
        qv._click(user, old_item)
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=4)
        await asyncio.sleep(0.3)
        assert 'TEXT OF T-S B 2' in qv._html(user)
        assert 'TEXT OF T-S A 1' not in qv._html(user), "A's version, chosen as the reader left it, shows on B"

    _run(_with_edition(body), service=_Service(slow={B}, delay=0.8))


def test_a_version_chosen_stays_when_the_page_count_comes_late():
    def slow_count(sys_id, folio_images=None, suffix=1):
        time.sleep(1.0)
        return 3

    async def body(user):
        with patch('web.page_count.manuscript_image_count', slow_count):
            await _open(user, case='a', shown=None)
            await _choose_v08(user)
            assert 'Page 1/3' not in qv._labels(user), 'the count came before the choice: nothing tested'
            await qv._wait_until(lambda: 'Page 1/3' in qv._labels(user), timeout=4)
            assert 'Page 1/3' in qv._labels(user), sorted(qv._labels(user))
            await asyncio.sleep(0.3)
            assert qv._version_label(user) == 'V0.8', qv._version_label(user)
            assert not _edition_on_screen(user), 'the late page count put the default version back'

    _run(_with_edition(body), service=_NoCount())


def test_a_version_chosen_over_the_v08_default_is_named_after_a_redraw():
    """The chooser starts as 'V0.8': a reader's correction chosen is named by what the choice handed over."""
    correction = {'id': 'c1', 'corrected_text': 'CORRECTED TEXT', 'author': {'full_name': 'Reader'},
                  'created_at': '2026-12-01'}

    async def driver(user):
        with patch('web.components.version_selector.fetch_version_menu_data_async',
                   AsyncMock(return_value=([correction], []))):
            await _open(user)
            await asyncio.sleep(0.3)
            assert qv._version_label(user) == 'V0.8', 'the control: V0.8 first'
            qv._click(user, qv._history_buttons(user)[0])

            def correction_item():
                return [e for e in qv._elements(user) if isinstance(e, ui.menu_item) and not e.is_deleted
                        and any((getattr(d, 'text', '') or '') == 'Reader' for d in e.descendants())]
            await qv._wait_until(correction_item)
            qv._click(user, correction_item()[0])
            await qv._wait_until(lambda: 'CORRECTED TEXT' in qv._html(user))
            label = qv._version_label(user)
            assert label.endswith('Reader') and label != 'V0.8', label
            qv._click(user, qv._button(user, 'Fullscreen')[0])
            await asyncio.sleep(0.2)
            assert 'CORRECTED TEXT' in qv._html(user), "full screen's text panel went back to V0.8"
            [exit_button] = [b for b in qv._button(user, 'Exit Fullscreen')
                             if search_results.QUICK_VIEW_FULLSCREEN_EXIT_ATTR in b.props]
            qv._click(user, exit_button)
            await asyncio.sleep(0.5)
            assert 'CORRECTED TEXT' in qv._html(user), 'leaving full screen put V0.8 back'
            assert qv._version_label(user) == label, f'the chooser names it {qv._version_label(user)!r}, not {label!r}'

    _run(driver)


def test_a_preload_for_a_result_left_while_its_page_was_read_is_not_sent():
    sent = []
    real = Client.run_javascript

    def spy(self, code, *args, **kwargs):
        sent.append(code)
        return real(self, code, *args, **kwargs)

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.05), patch.object(Client, 'run_javascript', spy):
            await _open(user)
            await asyncio.sleep(0.25)          # the dwell is over: B's page is being read for its preload
            _next(user)                        # the reader moves on meanwhile (B loads, A is left)
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=4)
            await asyncio.sleep(0.2)
            b_preloads = [c for c in sent if c.startswith('(new Image()).src = ') and B in c]
            assert b_preloads == [], 'a preload went out for a result already left'

    _run(driver, service=_Service(slow={B}, delay=0.8))


def test_staying_on_a_result_preloads_the_image_the_next_one_draws():
    library, sent = _Library(), []
    real = Client.run_javascript

    def spy(self, code, *args, **kwargs):
        sent.append(code)
        return real(self, code, *args, **kwargs)

    def preloads():
        return [code.split(' = ', 1)[1].rstrip(';') for code in sent if code.startswith('(new Image()).src = ')]

    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_PREFETCH_DWELL_S', 0.05), patch.object(Client, 'run_javascript', spy):
            await _open(user)
            await qv._wait_until(preloads, timeout=2)
            urls = [json.loads(u) for u in preloads()]
            assert len(urls) == 1 and B in urls[0] and A not in urls[0] and C not in urls[0], urls
            assert 'width=400' in urls[0], urls
            _next(user)
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
            assert f'src="{html.escape(urls[0], quote=True)}"' in qv._html(user), \
                'the image preloaded is not the one Quick View draws'

    _run(driver, library=library)


def _browse_links(user):
    return sorted({e.props.get('href') for e in qv._elements(user)
                   if isinstance(e, ui.link) and not e.is_deleted and '/browse?' in (e.props.get('href') or '')})


def test_quick_view_s_browse_shows_the_bar_to_the_search_s_other_results():
    """As the card's Browse link: the bar's list code and the result's place in it, on every Browse
    button of Quick View, following the result on screen."""
    async def driver(user):
        await _open(user, trail=1)
        links = _browse_links(user)
        assert links and all(u.endswith('&trail=tok&r=0') and f'sys_id={A}' in u for u in links), links
        _next(user)
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user))
        links = _browse_links(user)
        assert links and all(u.endswith('&trail=tok&r=1') and f'sys_id={B}' in u for u in links), links
        _next(user)                            # C: past the list the bar was kept for
        await qv._wait_until(lambda: 'TEXT OF T-S C 3' in _text(user))
        links = _browse_links(user)
        assert links and not any('trail=' in u for u in links), links

    _run(driver)


def _browse_button_links(user):
    return [e for e in qv._elements(user) if isinstance(e, ui.link) and not e.is_deleted
            and e.props.get(search_results.QUICK_VIEW_KEY_ATTR) == 'browse']


def test_the_header_s_browse_is_one_labelled_button_in_both_layouts():
    """The one Enter presses: labelled, at the result's Browse address, in the header and in full screen."""
    async def driver(user):
        await _open(user, trail=1)
        [link] = _browse_button_links(user)
        assert any(isinstance(d, ui.label) and d.text == 'Browse' for d in link.descendants()), \
            'the header\'s Browse has no label'
        assert link.props['href'].endswith('&trail=tok&r=0') and f'sys_id={A}' in link.props['href']
        qv._click(user, qv._button(user, 'Fullscreen')[0])
        await qv._wait_until(lambda: qv._button(user, 'Exit Fullscreen'))
        await asyncio.sleep(0.1)
        [link] = _browse_button_links(user)
        assert any(isinstance(d, ui.label) and d.text == 'Browse' for d in link.descendants())
        assert link.props['href'].endswith('&trail=tok&r=0')

    _run(driver)


def test_quick_view_opened_on_one_result_finds_its_place_in_the_bar_s_list():
    async def driver(user):
        await _open(user, start=1, alone=1, trail=1, shown='TEXT OF T-S B 2')
        links = _browse_links(user)
        assert links and all(u.endswith('&trail=tok&r=1') for u in links), links

    _run(driver)


def test_quick_view_without_a_kept_list_adds_no_bar():
    async def driver(user):
        await _open(user)
        links = _browse_links(user)
        assert links and not any('trail=' in u for u in links), links

    _run(driver)


@ui.page(PAGE + '-return')
def _return_page(qv: str = '', running: int = 0, later: int = 0, case: str = 'abc', leaves: str = '',
                 then: str = ''):
    """The search page come back to from Browse's bar with ``qv``: its list there at once (drawn
    as a restored page draws it), or (``later``) none yet, and with ``running`` the search the page
    starts at once (search 2); ``leaves``: each result's page (``f<n>``), as quick_view_return_leaf
    reads it (patched in _run_return). A test ends a search as the page does: its list drawn,
    ``list_settled`` set to it. ``then``: what happens before the browser connects (the first
    look): ``failed`` -- the page's search ends with nothing and the reader starts another, which
    lists the result; ``another`` -- the reader starts another search over the restored list."""
    marks = leaves.split(',') if leaves else [''] * len(case)
    results = [dict(_result({'a': A, 'b': B, 'c': C}[c]), leaf=m) for c, m in zip(case, marks)]
    search_state = SimpleNamespace(displayed_results=[] if later else results, title_translations={},
                                   printed_ids=set(), translation_data={}, is_running=False,
                                   search_generation=1, quick_view_opened=0, list_settled=0 if later else 1)
    _STATE['search_state'], _STATE['results'] = search_state, results
    with ui.column(), using_language('en'):
        search_results.reopen_quick_view(search_state, SimpleNamespace(), qv)
    if running:
        search_state.is_running, search_state.search_generation = True, 2
    if then == 'failed':
        search_state.search_generation, search_state.list_settled = 2, 2      # ended: nothing drawn
    if then in ('failed', 'another'):
        search_state.search_generation += 1                                 # the reader's search
        search_state.is_running, search_state.displayed_results = True, results


def _returned(user, qv_value, *, running=0, later=0, case='abc', leaves='', then=''):
    return user.open(f'{PAGE}-return?qv={qv_value}&running={running}&later={later}&case={case}'
                     f'&leaves={leaves}&then={then}')


def _run_return(driver):
    """_run, each result's page read from its ``leaf`` (no metadata in this harness)."""
    async def wrapped(user):
        with patch.object(search_results, 'quick_view_return_leaf', lambda res: res.get('leaf', '')):
            await driver(user)
    _run(wrapped)


def _spy_scripts():
    sent, real = [], Client.run_javascript

    def spy(self, code, *args, **kwargs):
        sent.append(code)
        return real(self, code, *args, **kwargs)
    return sent, patch.object(Client, 'run_javascript', spy)


def test_back_to_quick_view_opens_it_on_the_result_and_drops_qv_from_the_address():
    sent, spy = _spy_scripts()

    async def driver(user):
        with spy:
            await _returned(user, f'1:{B}')
            await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=4)
            assert 'TEXT OF T-S B 2' in _text(user) and len(_dialogs(user)) == 1
            assert any("searchParams.delete('qv')" in code for code in sent), 'qv was left in the address'

    _run(driver)


def test_back_to_quick_view_waits_for_the_search_to_list_the_result():
    async def driver(user):
        await _returned(user, f'2:{C}', running=1, later=1)
        await asyncio.sleep(0.6)
        assert _dialogs(user) == [], 'Quick View opened before the search listed the result'
        search_state = _STATE['search_state']
        search_state.displayed_results = _STATE['results'][:2]       # the search still running
        await asyncio.sleep(0.6)
        assert _dialogs(user) == [], 'Quick View opened on another result'
        search_state.displayed_results = _STATE['results']
        await qv._wait_until(lambda: 'TEXT OF T-S C 3' in _text(user), timeout=4)
        assert 'TEXT OF T-S C 3' in _text(user)

    _run(driver)


def test_back_to_quick_view_waits_for_its_place_though_the_manuscript_came_earlier():
    """A's second hit, the third result: the first (A's first hit) is not it."""
    async def driver(user):
        await _returned(user, f'2:{A}', running=1, later=1, case='aba')
        search_state = _STATE['search_state']
        search_state.displayed_results = _STATE['results'][:2]       # the search still running
        await asyncio.sleep(0.6)
        assert _dialogs(user) == [], 'Quick View opened on the manuscript\'s first hit'
        search_state.displayed_results = _STATE['results']
        await qv._wait_until(lambda: 'Result 3 / 3' in qv._labels(user), timeout=4)
        assert 'Result 3 / 3' in qv._labels(user), sorted(qv._labels(user))

    _run(driver)


def test_back_to_quick_view_opens_on_the_result_itself_in_the_unfiltered_list_and_follows_the_filter():
    """A restored page draws its rows unfiltered first: the bar's place 1 (A's second hit, f2, in the
    filtered list) is B there. Quick View opens on A's f2, not on A's first hit, and stays on it when
    the filtered list comes."""
    async def driver(user):
        with patch.object(search_results, 'QUICK_VIEW_LIST_WATCH_S', 0.1):
            await _returned(user, f'1:{A}:f2', case='aba', leaves='f1,f1,f2')
            await qv._wait_until(lambda: 'Result 3 / 3' in qv._labels(user), timeout=4)
            assert 'Result 3 / 3' in qv._labels(user), sorted(qv._labels(user))
            results = _STATE['results']
            _STATE['search_state'].displayed_results = [results[0], results[2]]   # the saved filter applied
            await qv._wait_until(lambda: 'Result 2 / 2' in qv._labels(user), timeout=4)
            assert 'Result 2 / 2' in qv._labels(user), sorted(qv._labels(user))

    _run_return(driver)


def test_back_to_quick_view_is_overtaken_by_quick_view_opened_meanwhile():
    async def driver(user):
        await _returned(user, f'1:{B}:f1', running=1, later=1, leaves='f1,f1,f1')
        await asyncio.sleep(0.4)
        search_state = _STATE['search_state']
        search_state.quick_view_opened += 1        # the reader opened a result's Quick View
        search_state.displayed_results = _STATE['results']
        await asyncio.sleep(0.8)
        assert _dialogs(user) == [], 'a second Quick View opened over the reader\'s'

    _run_return(driver)


def test_back_to_quick_view_is_overtaken_by_another_search():
    async def driver(user):
        await _returned(user, f'1:{B}:f1', running=1, later=1, leaves='f1,f1,f1')
        await asyncio.sleep(0.4)
        search_state = _STATE['search_state']
        search_state.search_generation += 1        # the reader searched for something else
        search_state.displayed_results = _STATE['results']
        await asyncio.sleep(0.8)
        assert _dialogs(user) == [], 'the other search\'s list opened Quick View'

    _run_return(driver)


def test_back_to_quick_view_waits_for_the_list_of_a_search_that_has_ended():
    """A stopped search says it has ended, then draws its rows after a wait (their titles)."""
    async def driver(user):
        await _returned(user, f'1:{B}:f1', running=1, later=1, leaves='f1,f1,f1')
        search_state = _STATE['search_state']
        search_state.is_running, search_state.progress = False, 1.0     # ended, its list not drawn yet
        await asyncio.sleep(0.8)
        assert _dialogs(user) == []
        search_state.displayed_results, search_state.list_settled = _STATE['results'], 2
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=4)
        assert 'TEXT OF T-S B 2' in _text(user)

    _run_return(driver)


def test_back_to_quick_view_ends_with_a_search_that_failed_or_found_nothing():
    """The page's search ends at once with nothing, before any look, and the reader searches again:
    that search's list opens nothing."""
    async def driver(user):
        await _returned(user, f'1:{B}:f1', later=1, leaves='f1,f1,f1', then='failed')
        await asyncio.sleep(0.8)
        assert _dialogs(user) == []

    _run_return(driver)


def test_back_to_quick_view_over_a_restored_list_is_overtaken_by_a_search_before_the_first_look():
    async def driver(user):
        await _returned(user, f'1:{B}:f1', leaves='f1,f1,f1', then='another')
        await asyncio.sleep(0.8)
        assert _dialogs(user) == [], 'the reader\'s new search opened Quick View'

    _run_return(driver)


def test_back_to_quick_view_with_no_search_coming_ends_at_the_first_look():
    sent, spy = _spy_scripts()

    async def driver(user):
        with spy:
            await _returned(user, f'1:{B}:f1', later=1, leaves='f1,f1,f1')
            await qv._wait_until(lambda: any("searchParams.delete('qv')" in c for c in sent), timeout=3)
            assert any("searchParams.delete('qv')" in code for code in sent), 'still waiting'
            assert _dialogs(user) == []

    _run_return(driver)


def test_back_to_quick_view_finds_the_manuscript_when_the_list_comes_in_another_order():
    async def driver(user):
        await _returned(user, f'0:{B}')                              # place 0 is A now
        await qv._wait_until(lambda: 'TEXT OF T-S B 2' in _text(user), timeout=4)
        assert 'TEXT OF T-S B 2' in _text(user) and 'Result 2 / 3' in qv._labels(user), sorted(qv._labels(user))

    _run(driver)


@pytest.mark.parametrize('value', ['0:990000000000000000', 'abc', '1:', ':990051700020205171', ''])
def test_back_to_quick_view_with_a_result_not_listed_or_a_malformed_value_opens_nothing(value):
    async def driver(user):
        await _returned(user, value)
        await asyncio.sleep(0.8)
        assert _dialogs(user) == []

    _run(driver)


@ui.page(PAGE + '-bar')
def _bar_page(source: str = 'search'):
    """Browse's results bar on result 2 of a search's (or Parallels Search's) list."""
    from web.components import results_trail as rt
    items = tuple(rt.TrailItem(url=f'/browse?sys_id={s}&page=1', shelfmark=SHELFMARKS[s], text='') for s in (A, B, C))
    trail = rt.Trail(token='tok12345', owner='o', items=items, more=False, touched=0.0, source=source)
    with using_language('en'):
        rt.place_results_bar(trail, 1, on_close=lambda: None)


def _by_testid(user, testid):
    return [e for e in qv._elements(user) if e.props.get('data-testid') == testid and not e.is_deleted]


def test_the_results_bar_offers_the_way_back_to_quick_view_for_a_search_only():
    sent, spy = _spy_scripts()

    async def driver(user):
        with spy:
            await user.open(f'{PAGE}-bar?source=search')
            [item] = _by_testid(user, 'results-trail-quick-view')
            assert any(isinstance(d, ui.label) and d.text == 'Back to Quick View' for d in item.descendants())
            assert _by_testid(user, 'results-trail-back'), 'the way back to the search results went'
            with user._client:      # its listener is 'click.prevent' (the link itself is not followed)
                for listener in list(item._event_listeners.values()):
                    if listener.type.split('.')[0] == 'click':
                        events.handle_event(listener.handler, events.GenericEventArguments(
                            sender=item, client=user._client, args={}))
            await asyncio.sleep(0.1)
            assert any(f'url.searchParams.set("qv", "1:{B}:p1")' in code for code in sent), sent[-3:]
            await user.open(f'{PAGE}-bar?source=parallels')
            assert _by_testid(user, 'results-trail-quick-view') == [], 'Parallels Search has no Quick View'
            assert _by_testid(user, 'results-trail-back')

    _run(driver)


def test_the_read_ahead_limit_holds_and_frees_its_place_when_the_thread_ends():
    async def check():
        with patch.object(search_results, 'quick_view_external_images', lambda sid: time.sleep(0.2) or {'sys_id': sid}), \
                patch.object(search_results, 'QUICK_VIEW_PREFETCH_LIMIT', 1):
            first = search_results._quick_view_prefetch(A)
            assert first is not None
            assert search_results._quick_view_prefetch(B) is None, 'the limit let a second read-ahead start'
            assert (await first) == {'sys_id': A}
            await asyncio.sleep(0)
            assert search_results._quick_view_prefetches == 0
            assert search_results._quick_view_prefetch(B) is not None
            await asyncio.sleep(0.3)
            assert search_results._quick_view_prefetches == 0
            # A waiter cancelled: the thread runs on, and keeps its place until it ends.
            running = search_results._quick_view_prefetch(C)
            await asyncio.sleep(0.05)
            running.cancel()
            await asyncio.sleep(0)
            assert search_results._quick_view_prefetches == 1, 'a cancelled waiter freed a running thread\'s place'
            assert search_results._quick_view_prefetch(A) is None
            await asyncio.sleep(0.3)
            assert search_results._quick_view_prefetches == 0

    asyncio.run(check())
