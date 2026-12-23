# -*- coding: utf-8 -*-
"""A search run again from an offer, which comes back with an error, ends like any other search:
its message on the status line, and the next search runs.

The offers sit in the results area's empty state and in the notice row, and the new search clears
both. NiceGUI runs a click's handler in its element's slot, so the search's closing message
(``ui.notify``) looked for that deleted slot and raised. The lines after it never ran: the page
stayed "running", with no message, and refused every new search as a double submit
(``web/pages/search_input_notice.py::InputNotice._box_slot``).
"""
from __future__ import annotations

import ast
import asyncio
import gc
import threading
from pathlib import Path

import pytest

from tests.test_search_empty_state import _all_label_texts, _empty_state_parts
from tests.test_web_translations_search import _serve_editions_and_translations, _stub_engine
from tests.test_web_variant_settings_per_visitor import (  # noqa: F401  (server is a fixture)
    _fire, run, server, submit, wait_for_payloads,
)

NOTICE = Path(__file__).resolve().parent.parent / 'web' / 'pages' / 'search_input_notice.py'


def _second_search_fails(server, exc):  # noqa: F811
    """The queue answers every search with no rows, except the second, which raises *exc*
    as the research worker's failure would."""
    from web.research_jobs import Job
    queue = server.queue

    def submit_job(payload):
        with queue.lock:
            queue.payloads.append(payload)
            number = len(queue.payloads)
        job = Job(payload)
        if number == 2:
            # Later, as a real search fails: the page has redrawn its results area meanwhile.
            threading.Timer(1.5, job.future.set_exception, args=(exc,)).start()
        else:
            job.future.set_result({'value': []})
        return job
    server.monkeypatch.setattr(queue, 'submit', submit_job)


def _notify_asks_for_the_client(monkeypatch):
    """The simulation's ui.notify records the message without asking for the slot; the server's
    asks for the current slot's client (``context.client``), which raises once that slot's
    element is gone. Make the simulation's ask first, as the server's does."""
    from nicegui import context
    from nicegui.testing.user_notify import UserNotify
    record = UserNotify.__call__

    def ask_then_record(self, message, **kwargs):
        context.client  # noqa: B018 -- what the server's ui.notify reads first
        return record(self, message, **kwargs)
    monkeypatch.setattr(UserNotify, '__call__', ask_then_record)


def _time_limit():
    from shared.search_regex import SearchBudgetExceeded
    return SearchBudgetExceeded()


@pytest.mark.usefixtures('server')
@pytest.mark.parametrize('error,message', [
    (_time_limit, 'The search exceeded its time limit and was stopped. Try a narrower query or search scope.'),
    (lambda: ValueError('The query matches too many forms; narrow it.'),
     'The query matches too many forms; narrow it.'),
], ids=['time-limit', 'refused'])
def test_a_rerun_that_fails_shows_its_message_and_the_page_searches_again(server, monkeypatch, error,  # noqa: F811
                                                                          message):
    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    _second_search_fails(server, error())
    _notify_asks_for_the_client(monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.4)
        _texts, _html, buttons = _empty_state_parts(a)
        _fire(a, buttons['Fuzzy'], 'click')
        del buttons
        await wait_for_payloads(server.queue, 2)
        # The rerun cleared the empty state, the offer with it; on a busy server the garbage
        # collector frees it while the search runs, and the slot's weak reference to it dies.
        await asyncio.sleep(0.5)
        gc.collect()
        await asyncio.sleep(2.0)
        seen['labels'] = _all_label_texts(a)
        submit(a, 'ברוך')
        try:
            await wait_for_payloads(server.queue, 3, timeout=5.0)
        except AssertionError:
            pass
        seen['searches'] = len(server.queue.payloads)

    run(driver, count=1)
    assert message in seen['labels'], seen['labels']
    assert seen['searches'] == 3, 'the page still took itself for running: the next search was refused'


def _calls_outside_the_box_slot():
    """(line, name) of each call in the notice that runs a search, and whether it sits inside
    ``with self._box_slot():``."""
    tree = ast.parse(NOTICE.read_text(encoding='utf-8'))
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}

    def in_box_slot(node):
        while node in parents:
            node = parents[node]
            if isinstance(node, (ast.With, ast.AsyncWith)) and any(
                    isinstance(item.context_expr, ast.Call)
                    and isinstance(item.context_expr.func, ast.Attribute)
                    and item.context_expr.func.attr == '_box_slot'
                    for item in node.items):
                return True
        return False

    found = []
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name) and node.func.value.id == 'self'
                and node.func.attr in ('_run_search', '_search_with_sources')):
            found.append((node.lineno, node.func.attr, in_box_slot(node)))
    return found


def test_every_search_an_offer_runs_starts_from_the_search_box():
    calls = _calls_outside_the_box_slot()
    # The shelfmark notice, two catalogue links, the other Transcriptions choices, the
    # re-runs in another mode, the layout suggestion.
    assert len(calls) >= 6, calls
    assert all(inside for _line, _name, inside in calls), [c for c in calls if not c[2]]
