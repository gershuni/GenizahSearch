# -*- coding: utf-8 -*-
"""The search page scrolls as one page, and before a search it offers the mode's example searches.

The results had a scroll box of their own under the form, so a window of ordinary height showed two
scrollbars and a list a few results tall. The page now scrolls as one: the form scrolls away, and
the results bar with the page numbers (``results-sticky``) stays under the header
(web/pages/search.py, common.css). The form no longer folds itself while the list scrolls.

Before a search the results area says what to type in the mode chosen and offers four of the
mode's example searches (``shared/search_mode_examples.py::mode_examples``); a click runs one from
the search box, as Enter there. Tabular Search, the catalogue and Pick from the shelf are offered
under them; choosing the catalogue changes the examples to its own
(web/pages/search_empty_state.py::render_idle_state).
"""
from __future__ import annotations

import asyncio
import re
from concurrent.futures import Future
from pathlib import Path

import pytest

from shared.search_mode_examples import CATALOG_EXAMPLES, LEAD_CATALOG, TEXT_EXAMPLES
from tests.test_search_empty_state import _all_label_texts
from tests.test_web_translations_search import _serve_editions_and_translations, _stub_engine
from tests.test_web_variant_settings_per_visitor import (  # noqa: F401  (server is a fixture)
    run, server, submit, wait_for_payloads,
)
from web.pages.search_empty_state import IDLE_EXAMPLES_LEAD, IDLE_MORE_WAYS, IDLE_TEXT_LEAD

REPO = Path(__file__).resolve().parent.parent
WORD = 'שלום'


def _with_class(user, kind, css_class):
    with user._client:
        return [e for e in user._client.elements.values() if isinstance(e, kind) and css_class in e.classes]


def _example_texts(user):
    from nicegui import ui
    return [b.text for b in _with_class(user, ui.button, 'search-idle-example')]


def _button(user, text):
    from nicegui import ui
    with user._client:
        found = [e for e in user._client.elements.values() if isinstance(e, ui.button) and e.text == text]
    assert found, f'no button {text!r}'
    return found[0]


def _click(user, element):
    """A click, as the page wires it. The listeners are read first: a click that draws the idle
    state again deletes its own button, listeners and all."""
    from nicegui import events
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.type == 'click':
                events.handle_event(listener.handler, events.GenericEventArguments(
                    sender=element, client=user._client, args={}))


def _answer_with_rows(srv, count):
    """The search for WORD finds *count* rows; any other finds nothing."""
    answer = srv.queue.submit

    def submit_answering(payload):
        job = answer(payload)
        if srv.queue.query_of(payload) == WORD:
            rows = [{'uid': f'99{n:06d}_1', 'raw_header': f'99{n:06d}_1',
                     'display': {'id': f'99{n:06d}', 'shelfmark': f'S-{n}', 'title': '', 'source': 'V0.8',
                                 'library': ''},
                     'snippet': WORD, 'full_text': WORD, 'source': 'V0.8'} for n in range(count)]
            job.future = Future()
            job.future.set_result({'value': rows, 'cutoff': {'capped': False, 'interrupted': False}})
        return job
    srv.queue.submit = submit_answering


@pytest.mark.usefixtures('server')
def test_before_a_search_the_modes_examples_show_and_a_click_runs_one_from_the_box(server, monkeypatch):  # noqa: F811
    import web.pages.search as search_page
    from nicegui import ui
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    seen = {}

    async def driver(a):
        await a.open('/search')
        seen['labels'] = _all_label_texts(a)
        seen['examples'] = _example_texts(a)
        seen['idle'] = len(_with_class(a, ui.column, 'search-idle-state'))
        _click(a, _button(a, TEXT_EXAMPLES[1]))
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.4)
        seen['query'] = server.queue.query_of(server.queue.payloads[0])
        with a._client:
            seen['box'] = next(e.value for e in a._client.elements.values()
                               if isinstance(e, ui.input) and 'data-gs-primary-search' in e.props)
        seen['idle_after'] = len(_with_class(a, ui.column, 'search-idle-state'))

    run(driver, count=1)
    assert IDLE_TEXT_LEAD in seen['labels'], seen['labels']
    assert IDLE_EXAMPLES_LEAD.replace('{mode}', 'Exact') in seen['labels'], seen['labels']
    assert IDLE_MORE_WAYS in seen['labels'], seen['labels']
    assert seen['examples'] == list(TEXT_EXAMPLES[:4]), seen['examples']
    assert seen['idle'] == 1
    assert seen['query'] == TEXT_EXAMPLES[1] and seen['box'] == TEXT_EXAMPLES[1], seen
    assert seen['idle_after'] == 0, 'the search replaces the idle state'


@pytest.mark.usefixtures('server')
def test_choosing_the_catalogue_shows_its_own_examples(server, monkeypatch):  # noqa: F811
    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: True)
    seen = {}

    async def driver(a):
        await a.open('/search')
        _click(a, _button(a, 'Search the catalogue'))
        await asyncio.sleep(0.3)
        seen['labels'] = _all_label_texts(a)
        seen['examples'] = _example_texts(a)
        from nicegui import ui
        with a._client:
            seen['offered_again'] = [e for e in a._client.elements.values()
                                     if isinstance(e, ui.button) and e.text == 'Search the catalogue']
            seen['orphans'] = [type(e).__name__ for e in a._client.elements.values() if _orphaned(a, e)]

    run(driver, count=1)
    assert seen['examples'] == list(CATALOG_EXAMPLES[:4]), seen['examples']
    assert LEAD_CATALOG in seen['labels'], seen['labels']
    assert IDLE_EXAMPLES_LEAD.replace('{mode}', 'Catalog') in seen['labels'], seen['labels']
    assert seen['offered_again'] == [], 'in the catalogue\'s mode the catalogue is not offered'
    assert seen['orphans'] == [], seen['orphans']      # its own row was drawn again under it


@pytest.mark.usefixtures('server')
@pytest.mark.parametrize('count,pages_in_bar', [(60, 1), (3, 0)], ids=['two-pages', 'one-page'])
def test_the_page_numbers_sit_in_the_results_bar_that_stays_under_the_header(server, monkeypatch,  # noqa: F811
                                                                            count, pages_in_bar):
    import web.pages.search as search_page
    from nicegui import ui
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    _answer_with_rows(server, count)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(1.0)
        with a._client:
            bar = _with_class(a, ui.column, 'results-sticky')[0]
            pager_row = _with_class(a, ui.row, 'results-top-pager')[0]
            seen['in_bar'] = len([e for e in bar.descendants() if isinstance(e, ui.pagination)])
            seen['pager_shown'] = pager_row.visible
            seen['header_in_bar'] = any('results-header' in e.classes for e in bar.descendants())
            seen['scroll_areas'] = len([e for e in a._client.elements.values() if isinstance(e, ui.scroll_area)
                                        and 'results-area' in e.classes])

    run(driver, count=1)
    assert seen['header_in_bar'], 'the results bar is part of what stays under the header'
    assert seen['in_bar'] == pages_in_bar, seen
    assert seen['pager_shown'] is bool(pages_in_bar), seen
    assert seen['scroll_areas'] == 0, 'the list is part of the page, not a box of its own'


def test_the_form_scrolls_away_and_no_script_folds_it():
    search = (REPO / 'web/pages/search.py').read_text(encoding='utf-8')
    assert 'search_panel_fold' not in search and 'setup_scroll_collapse' not in search
    shell = re.search(r"ui\.column\(\)\.classes\('([^']*search-shell[^']*)'\)", search)
    assert shell and 'h-[' not in shell.group(1), 'the shell has no height of its own: the page scrolls'
    css = (REPO / 'web/static/common.css').read_text(encoding='utf-8')
    assert re.search(r'\.results-sticky \{ position: sticky; top: 64px;', css)
    assert '.search-shell:has(.search-idle-state) .results-sticky { display: none; }' in css


def _orphaned(user, element):
    """Made in a slot since freed: its parent is gone from the page."""
    try:
        slot = element.parent_slot
    except RuntimeError:            # the slot itself is gone
        return True
    return slot is not None and slot.parent.id not in user._client.elements


@pytest.mark.usefixtures('server')
def test_tabular_search_from_the_start_state_opens_its_builder_on_the_page(server, monkeypatch):  # noqa: F811
    """Its click changes the mode, which draws the start state again, the button's own row among
    it. NiceGUI keeps a dialog alive by a hidden element in the slot it was made in: made from that
    freed row, the builder is deleted as soon as the row is collected. It is made from the search
    box's place."""
    import gc

    import web.pages.search as search_page
    from nicegui import ui
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    seen = {}

    async def driver(a):
        await a.open('/search')
        with a._client:
            seen['before'] = {id(e) for e in a._client.elements.values() if isinstance(e, ui.dialog)}
        # the start state's own button, not the form's
        more = _with_class(a, ui.row, 'search-idle-more')
        assert len(more) == 1
        tabular = [b for b in more[0].descendants() if isinstance(b, ui.button) and b.text == 'Tabular Search']
        assert len(tabular) == 1
        _click(a, tabular[0])
        del more, tabular
        await asyncio.sleep(0.3)
        gc.collect()
        await asyncio.sleep(0.1)
        with a._client:
            new = [e for e in a._client.elements.values()
                   if isinstance(e, ui.dialog) and id(e) not in seen['before']]
            seen['new'] = len(new)
            seen['open'] = [d.value for d in new if not d.is_deleted]
            # nothing made in a freed slot: every element's parent is on the page
            seen['orphans'] = [type(e).__name__ for e in a._client.elements.values() if _orphaned(a, e)]
            seen['mode'] = next(e.value for e in a._client.elements.values()
                                if isinstance(e, ui.select) and e.value == 'responsa')

    run(driver, count=1)
    assert seen['new'] >= 1, 'no builder, or it was deleted with the row it was made from'
    assert any(seen['open']), seen
    assert seen['orphans'] == [], seen['orphans']
    assert seen['mode'] == 'responsa'
