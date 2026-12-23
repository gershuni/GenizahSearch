# -*- coding: utf-8 -*-
"""The catalogue line above the results of a short text search
(web/pages/search_input_notice.py::InputNotice.offer_catalogue_also).

Most searches for catalogue information find something in the text, so they never see the
offer that follows an empty search. After a text search of 1-3 words that found rows, the
notice row adds "Also: N shelfmarks whose catalogue records mention <query>" when the
catalogue counts at least as many shelfmarks as the results header. The catalogue file is not
in a fresh checkout: the service is stubbed, and the page's widgets are stand-ins.
"""
from __future__ import annotations

import ast
import asyncio
from contextlib import nullcontext
import os
from types import SimpleNamespace

import pytest

from web.pages.search_state import SearchUIState
from web.translations import using_language

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(autouse=True)
def _english_ui():
    with using_language('en'):
        yield


class _Row:
    """The notice row: a container that records what is added to it."""

    def __init__(self, items=()):
        self.items = list(items)
        self.visible = bool(items)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def set_visibility(self, value):
        self.visible = value

    def clear(self):
        self.items = []


class _Link:
    def __init__(self, text):
        self.text = text
        self.handlers = {}

    def props(self, _props):
        return self

    def on(self, event, handler):
        self.handlers[event] = handler


def _notice(monkeypatch, *, total=40, raises=False, served=True, ready=True, generation=3, on_search=None):
    """An InputNotice over stand-ins, its catalogue counting *total*; returns (notice,
    captured events, catalogue calls, the page's run_search calls)."""
    import shared.catalog_text_service as catalog_text_service
    import web.analytics as analytics
    import web.pages.search_input_notice as module
    from shared.catalog_text_service import CatalogResult
    from web.pages.search_input_notice import InputNotice

    captured, calls, runs = [], [], []

    def _capture(event, properties=None, **kwargs):
        if event == 'search_suggestion':
            captured.append(dict(properties or {}))
    monkeypatch.setattr(analytics, 'posthog_capture', _capture)

    class _Service:
        def search(self, query, **opts):
            calls.append((query, opts))
            if on_search is not None:
                on_search()
            if raises:
                raise RuntimeError('no catalogue')
            return CatalogResult(query=query, terms=(), hits=(), total=total, include_translations=True)
    monkeypatch.setattr(catalog_text_service, 'get_catalog_text_service', lambda: _Service())

    async def _io_bound(fn, *args):
        return fn(*args)
    monkeypatch.setattr(module, 'run', SimpleNamespace(io_bound=_io_bound))
    made = []

    def _link_like(text):
        made.append(_Link(text))
        return made[-1]
    monkeypatch.setattr(InputNotice, 'link_like', staticmethod(_link_like))

    search_state = SearchUIState()
    search_state.search_generation = generation
    search_state.is_running = False
    search_state.last_run = {'query': 'Saadia', 'page_mode': 'exact'}
    mode_select = SimpleNamespace(value='exact')
    # parent_slot: where the notice runs a search from (InputNotice._box_slot).
    query_input = SimpleNamespace(value='Saadia', parent_slot=nullcontext())

    async def _run_search(**kwargs):
        runs.append((query_input.value, mode_select.value, kwargs))

    notice = InputNotice(
        _Row(), page_client=None, search_state=search_state, run_search=_run_search,
        search_url=lambda q, m: '', query_input=query_input, mode_select=mode_select,
        on_mode_change=lambda: None, translations_served=False, catalog_served=served,
        catalog_ready=lambda: ready, catalog_switches=lambda: {'include_translations': True,
                                                               'near_spellings': False},
        sources_offered=lambda: False, search_with_sources=None)
    notice.made = made
    return notice, captured, calls, runs


def _offer(notice, query='Saadia', mode='exact', shelfmarks=40, generation=3):
    """Run the offer; the texts of the links it made."""
    asyncio.run(notice.offer_catalogue_also(query, mode, shelfmarks, generation))
    return [link.text for link in notice.made]


LINE = 'Also: 40 shelfmarks whose catalogue records mention Saadia'


# --- when it shows --------------------------------------------------------------------------

def test_shown_when_the_catalogue_counts_as_many_shelfmarks_as_the_results(monkeypatch):
    notice, captured, calls, _runs = _notice(monkeypatch, total=40)
    assert _offer(notice, shelfmarks=40) == [LINE]
    assert notice.row.visible
    # The visitor's switches, and only the count.
    assert calls == [('Saadia', {'include_translations': True, 'near_spellings': False, 'limit': 0})]


def test_not_shown_one_below_the_results_shelfmarks(monkeypatch):
    notice, captured, _calls, _runs = _notice(monkeypatch, total=40)
    assert _offer(notice, shelfmarks=41) == []
    assert not notice.row.visible and captured == []


def test_the_count_is_written_with_thousands_separators(monkeypatch):
    notice, _captured, _calls, _runs = _notice(monkeypatch, total=1234)
    assert _offer(notice, shelfmarks=5) == ['Also: 1,234 shelfmarks whose catalogue records mention Saadia']


def test_added_to_what_the_row_already_holds(monkeypatch):
    notice, _captured, _calls, _runs = _notice(monkeypatch)
    notice.row = _Row(['something already there'])
    _offer(notice)
    assert notice.row.items == ['something already there'] and notice.row.visible


@pytest.mark.parametrize('query', ['one two three four', '', '   '])
def test_not_for_four_words_or_none(monkeypatch, query):
    notice, captured, calls, _runs = _notice(monkeypatch)
    assert _offer(notice, query=query) == [] and calls == [] and captured == []


@pytest.mark.parametrize('mode', ['Catalog', 'Title', 'Regex', 'Shelfmark'])
def test_not_after_a_mode_that_is_not_text(monkeypatch, mode):
    notice, captured, calls, _runs = _notice(monkeypatch)
    assert _offer(notice, mode=mode) == [] and calls == []


@pytest.mark.parametrize('mode', ['exact', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy'])
def test_every_text_mode(monkeypatch, mode):
    notice, _captured, _calls, _runs = _notice(monkeypatch)
    assert _offer(notice, mode=mode) == [LINE]


@pytest.mark.parametrize('served, ready', [(False, True), (True, False)])
def test_not_where_the_catalogue_is_not_served_or_ready(monkeypatch, served, ready):
    notice, _captured, calls, _runs = _notice(monkeypatch, served=served, ready=ready)
    assert _offer(notice) == [] and calls == []


@pytest.mark.parametrize('narrow', [
    lambda s: setattr(s, 'filter_domains', ['Liturgy']),
    lambda s: setattr(s, 'filter_authors', ['Saadia Gaon']),
    lambda s: setattr(s, 'filter_works', ['Siddur']),
    lambda s: setattr(s, 'library_filter', ['CUL']),
    lambda s: setattr(s, 'domain_exclusions', {'Liturgy'}),
    lambda s: setattr(s, 'word_search_excluded_ids', {'990001'}),
    lambda s: setattr(s, 'exclusion_sources', [object()]),
    lambda s: setattr(s, 'printed_filter', 'manuscript'),
    lambda s: s.last_run.update(exclude_words=['רב']),
    lambda s: s.last_run.update(text_position='start'),
])
def test_not_when_the_rows_are_narrowed(monkeypatch, narrow):
    notice, _captured, calls, _runs = _notice(monkeypatch)
    narrow(notice._search_state)
    assert _offer(notice) == [] and calls == []


def test_not_in_a_search_within_chain(monkeypatch):
    notice, _captured, calls, _runs = _notice(monkeypatch)
    notice._search_state.refinement_chain = [object()]
    assert _offer(notice) == [] and calls == []


def test_not_when_the_results_count_is_capped(monkeypatch):
    notice, _captured, calls, _runs = _notice(monkeypatch, total=10 ** 6)
    notice._search_state.result_count_capped = True
    assert _offer(notice) == [] and calls == []


def test_nothing_when_the_catalogue_fails_or_finds_nothing(monkeypatch):
    notice, captured, _calls, _runs = _notice(monkeypatch, raises=True)
    assert _offer(notice, shelfmarks=0) == [] and captured == []
    notice, captured, _calls, _runs = _notice(monkeypatch, total=0)
    assert _offer(notice, shelfmarks=0) == [] and captured == []


def test_a_stale_generation_shows_nothing(monkeypatch):
    """Another search started while the catalogue counted: its line is dropped."""
    holder = {}

    def _another_search():
        holder['notice']._search_state.search_generation += 1
    notice, captured, calls, _runs = _notice(monkeypatch, on_search=_another_search)
    holder['notice'] = notice
    assert _offer(notice) == [] and len(calls) == 1 and captured == []


def test_a_search_running_meanwhile_shows_nothing(monkeypatch):
    holder = {}

    def _running():
        holder['notice']._search_state.is_running = True
    notice, captured, _calls, _runs = _notice(monkeypatch, on_search=_running)
    holder['notice'] = notice
    assert _offer(notice) == [] and captured == []


# --- the count (PostHog search_suggestion) and the link -------------------------------------

PROPS = {'kind': 'catalogue_also', 'mode': 'Catalog', 'words': 1, 'script': 'other',
         'catalogue_count': 40, 'text_shelfmarks': 12}


def test_shown_is_counted_once_per_search_with_exactly_its_properties(monkeypatch):
    notice, captured, _calls, _runs = _notice(monkeypatch)
    for _redraw in range(3):
        _offer(notice, shelfmarks=12)
    assert captured == [dict(PROPS, taken=False)], captured
    notice._search_state.search_generation = 4
    _offer(notice, shelfmarks=12, generation=4)
    assert captured == [dict(PROPS, taken=False)] * 2, captured


def test_a_hebrew_query_of_two_words(monkeypatch):
    notice, captured, _calls, _runs = _notice(monkeypatch)
    _offer(notice, query='סעדיה גאון', shelfmarks=12)
    assert captured == [dict(PROPS, words=2, script='hebrew', taken=False)], captured
    assert not any('סעדיה' in str(v) for c in captured for v in c.values())


def test_taking_it_runs_the_same_text_in_catalog_and_counts_it(monkeypatch):
    notice, captured, _calls, runs = _notice(monkeypatch)
    _offer(notice, shelfmarks=12)
    link = notice.made[0]
    assert set(link.handlers) == {'click', 'keydown.enter'}
    notice._query_input.value = 'something else typed'
    asyncio.run(link.handlers['click']())
    assert runs == [('Saadia', 'Catalog', {'as_text': True})], runs
    assert captured == [dict(PROPS, taken=False), dict(PROPS, taken=True)], captured
    # Never the query, in any event.
    assert not any('Saadia' in str(v) for c in captured for v in c.values())


def test_the_hebrew_line_exists():
    from shared.genizah_translations import TRANSLATIONS
    key = 'Also: {count} shelfmarks whose catalogue records mention {query}'
    assert TRANSLATIONS[key] == 'וגם: {count} מספרי מדף שרשומות הקטלוג שלהם מזכירות את {query}'
    with using_language('he'):
        from web.translations import tr
        assert tr(key).format(count='155', query='x').startswith('וגם: 155 ')


# --- where the page calls it -----------------------------------------------------------------

def _page_branches():
    """The if/elif chain right after create_search_page's ``render_results(results, page=0,
    settled=True)`` that schedules the empty search's offers."""
    with open(os.path.join(REPO, 'web', 'pages', 'search.py'), encoding='utf-8') as f:
        tree = ast.parse(f.read())
    page = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'create_search_page')
    for node in ast.walk(page):
        if isinstance(node, ast.If) and 'offer_after_empty_text_search' in ast.unparse(node):
            return node
    raise AssertionError('the empty search offer is no longer scheduled from the page')


def test_the_line_is_scheduled_after_the_rows_not_awaited_before_them():
    chain = _page_branches()
    # The chain starts with the typed shelfmark: a typed shelfmark never gets the line.
    assert ast.unparse(chain.test) == '_typed_shelfmark'
    branches, branch = [], chain
    while isinstance(branch, ast.If):
        branches.append(branch)
        branch = branch.orelse[0] if len(branch.orelse) == 1 and isinstance(branch.orelse[0], ast.If) else None
    found = [b for b in branches if 'offer_catalogue_also' in ast.unparse(b.body[0])]
    assert len(found) == 1 and found[0] is not chain, [ast.unparse(b.test) for b in branches]
    found = found[0]
    # Beside the empty search's branch: any rows (the method decides the rest).
    assert ast.unparse(found.test) == 'results'
    call = found.body[0].value
    text = ast.unparse(call)
    assert text.startswith('asyncio.ensure_future(_after_delay(0, _notice.offer_catalogue_also'), text
    assert 'len(result_sys_ids(results))' in text and 'this_generation' in text, text
    # Nothing awaits it.
    assert not any(isinstance(n, ast.Await) for n in ast.walk(found))
    # And it follows render_results in the same block.
    with open(os.path.join(REPO, 'web', 'pages', 'search.py'), encoding='utf-8') as f:
        source = f.read()
    render_at = source.rindex('render_results(results, page=0, settled=True)', 0, source.index(
        '_notice.offer_catalogue_also'))
    assert source.index('_notice.offer_catalogue_also') - render_at < 1200


def test_taking_it_keeps_a_query_that_begins_with_a_sign_character(monkeypatch):
    """``=?abc`` searched Exact for ``?abc``: the link runs ``?abc`` in Catalog, not Variants
    for ``abc`` (the page reads a sign at the start of the box)."""
    from shared.search_engine import SearchEngine
    notice, _captured, _calls, runs = _notice(monkeypatch)
    _offer(notice, query='?abc', shelfmarks=12)
    asyncio.run(notice.made[0].handlers['keydown.enter']())
    box, mode, kwargs = runs[0]
    assert mode == 'Catalog' and kwargs == {'as_text': True}, runs
    parsed_mode, parsed_query = SearchEngine.parse_query_syntax(None, box)[:2]
    assert parsed_query == '?abc' and parsed_mode == 'Catalog', (box, parsed_mode, parsed_query)


def test_the_empty_search_catalogue_link_also_keeps_a_sign_character(monkeypatch):
    """The same for the notice's own catalogue offer after an empty search
    (``_show_catalog_offer``): ``?abc`` runs in Catalog, as text."""
    from shared.search_engine import SearchEngine
    import web.pages.search_input_notice as module
    notice, captured, _calls, runs = _notice(monkeypatch)
    monkeypatch.setattr(module.ui, 'label', lambda text: _Link(text))
    notice._offers = (3, '?abc', ('Catalog',))
    notice._show_catalog_offer('?abc', 7)
    link = notice.made[-1]
    assert link.text == '7 shelfmarks whose catalogue records mention ?abc'
    asyncio.run(link.handlers['click']())
    box, mode, kwargs = runs[0]
    assert mode == 'Catalog' and kwargs == {'as_text': True}, runs
    assert SearchEngine.parse_query_syntax(None, box)[:2] == ('Catalog', '?abc'), box
    assert [c['taken'] for c in captured] == [False, True], captured
