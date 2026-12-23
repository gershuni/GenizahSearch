# -*- coding: utf-8 -*-
"""The Gap field and the Tabular Search button beside the mode list, on the real /search page.

The Gap field shows only in the modes whose search reads the gap
(``shared/search_engine.py::MODES_WITHOUT_GAP``), for a mode set in code too, and keeps its value
while hidden. The Tabular Search button beside the mode list, the only one (the Responsa row has
none), shows in every mode that searches the text (not Title, Shelfmark, Catalog or PGP Tags);
clicked, it switches to Responsa and opens the builder. The
engine is a stub; the harness is the one tests/render_smoke/test_search_url_open_dispatch.py built.
"""
from __future__ import annotations

import asyncio
import time

from nicegui import ui
from nicegui.testing.user_interaction import UserInteraction

from shared.search_engine import MODES_WITHOUT_GAP
from tests.render_smoke.test_search_url_open_dispatch import (
    _app, _connect, _elements, _get_page, _run,
)


class _Engine:
    """Never called: these tests run no search."""

    def parse_query_syntax(self, query, responsa_mode=False):
        return None, query

    def execute_search(self, *args, **kwargs):
        return []

    def words_occur(self, query):
        return False


def _shown(element):
    """The element and every element around it are visible."""
    while element is not None:
        if not element.visible:
            return False
        slot = element.parent_slot
        element = slot.parent if slot is not None else None
    return True


def _mode_select(user):
    return next(e for e in _elements(user, ui.select)
                if isinstance(e.options, dict) and 'Title' in e.options)


def _gap(user):
    return next(e for e in _elements(user, ui.number) if e.props.get('label') == 'Gap')


def _responsa_row(user):
    """The Responsa options row: the innermost row holding its Flex Spacing switch (while the
    builder, which has one too, is closed)."""
    rows = [e for e in _elements(user, ui.row)
            if any(isinstance(c, ui.checkbox) and c.text == 'Flex Spacing' for c in _descendants(e))]
    return min(rows, key=lambda r: len(_descendants(r)))


def _entry(user):
    """The Tabular Search button on the form's second line: the form's only one (before a search
    the results area offers it too, among the ways to start: web/pages/search_empty_state.py)."""
    idle = [d for e in _elements(user, ui.column) if 'search-idle-state' in e.classes for d in _descendants(e)]
    entries = [b for b in _elements(user, ui.button) if b.props.get('label') == 'Tabular Search'
               and b not in idle]
    assert len(entries) == 1, entries
    assert entries[0] not in _descendants(_responsa_row(user))
    return entries[0]


def _descendants(element):
    out = []
    for child in element.default_slot.children:
        out.append(child)
        out.extend(_descendants(child))
    return out


def _builder_open(user):
    return any(d.value for d in _elements(user, ui.dialog)
               if any('builder-dialog-card' in c.classes for c in _descendants(d)))


def test_gap_shows_only_where_the_search_reads_it_and_keeps_its_value():
    seen, shown = {}, {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            select, gap = _mode_select(user), _gap(user)
            with user.client:
                gap.value = 3
            for mode in [m for m in select.options if m != 'Catalog'] + ['exact']:
                with user.client:
                    select.value = mode            # set in code: no change event from the browser
                await asyncio.sleep(0.05)
                shown[mode] = (_shown(gap), _shown(_entry(user)))
            seen['gap_value'] = gap.value

    _run(go)
    for mode, (gap_shown, entry_shown) in shown.items():
        assert gap_shown is (mode not in MODES_WITHOUT_GAP), (mode, shown)
        # No Tabular Search in Regex either (Advanced with its switch on hides the row's other controls).
        assert entry_shown is (mode not in {'Title', 'Shelfmark', 'Catalog', 'pgp_tags', 'Regex'}), (mode, shown)
    for mode in ('Regex', 'Title', 'Shelfmark', 'pgp_tags', 'exact', 'variants', 'fuzzy', 'responsa'):
        assert mode in shown, (mode, shown)    # each rule met in both directions
    assert seen['gap_value'] == 3, seen


def test_the_tabular_search_button_beside_the_mode_list_switches_to_responsa_and_opens_the_builder():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            select = _mode_select(user)
            with user.client:
                select.value = 'fuzzy'
            await asyncio.sleep(0.05)
            # Found before the builder opens: it has a Flex Spacing switch of its own.
            entry, row = _entry(user), _responsa_row(user)
            seen['before'] = (select.value, _shown(entry), _shown(row), _builder_open(user))
            UserInteraction(user, {entry}, None).click()
            await asyncio.sleep(0.3)
            seen['after'] = (select.value, _shown(entry), _shown(row), _builder_open(user))

    _run(go)
    assert seen['before'] == ('fuzzy', True, False, False), seen
    assert seen['after'] == ('responsa', True, True, True), seen


def test_the_builders_question_mark_opens_help_at_tabular_search_in_a_new_tab():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            UserInteraction(user, {_entry(user)}, None).click()
            await asyncio.sleep(0.3)
            card = next(c for d in _elements(user, ui.dialog) if d.value
                        for c in _descendants(d) if 'builder-dialog-card' in c.classes)
            seen['help'] = [(b.props.get('href'), b.props.get('target'), b.props.get('icon'))
                            for b in _descendants(card) if isinstance(b, ui.button) and b.props.get('href')]

    _run(go)
    assert seen['help'] == [('/help#help-tabular', '_blank', 'help_outline')], seen


def test_help_has_the_builders_section_in_both_languages():
    from tests.render_smoke.test_help_shelf_render_smoke import _run as _run_help
    found = {}

    for lang in ('en', 'he'):
        async def driver(user, lang=lang):
            await user.open('/help')
            with user._client:
                props = [getattr(e, '_props', None) or {} for e in user._client.elements.values()]
            found[lang] = sum(p.get('name') == 'help-tabular' for p in props)
        _run_help(lang, driver, shelf_on=True)
    assert found == {'en': 1, 'he': 1}, found


class _Recording(_Engine):
    """Records each search's query and mode."""

    def __init__(self):
        self.calls = []

    def execute_search(self, query_str, mode, gap, **kwargs):
        self.calls.append({'query': query_str, 'mode': mode})
        return []


def test_the_builder_opens_on_its_first_word_box_and_enter_in_a_word_box_searches():
    engine, seen = _Recording(), {}

    async def go():
        async with _app(engine) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            UserInteraction(user, {_entry(user)}, None).click()
            await asyncio.sleep(0.3)
            words = [e for e in _elements(user, ui.input)
                     if str(e.props.get('placeholder', '')).startswith('מילה ')]
            seen['autofocus'] = [w.props['placeholder'] for w in words if w.props.get('autofocus')]
            first = words[0]
            UserInteraction(user, {first}, None).trigger('update:modelValue', 'שלום')
            UserInteraction(user, {first}, None).trigger('keydown.enter')
            deadline = time.perf_counter() + 10
            while not engine.calls and time.perf_counter() < deadline:
                await asyncio.sleep(0.01)
            await asyncio.sleep(0.2)
            seen['calls'] = list(engine.calls)
            seen['open'] = _builder_open(user)

    _run(go)
    assert seen['autofocus'] == ['מילה 1'], seen          # the first component's first box only
    assert seen['calls'] and seen['calls'][-1]['mode'] == 'responsa', seen
    assert 'שלום' in seen['calls'][-1]['query'], seen
    assert seen['open'] is False, seen
