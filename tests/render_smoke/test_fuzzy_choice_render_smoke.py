# -*- coding: utf-8 -*-
"""The website's Fuzzy inside Variants, on the real /search page (web/pages/search_variant_choice.py).

The mode list shows one Variants item; the levels and Fuzzy are chosen beside it, Fuzzy after a
gap. The list keeps the values 'variants_extended', 'variants_maximum' and 'fuzzy' out of its menu
and passed by its arrow keys, so a link, a history item, a saved mode and the signs ??, ??? and ~
still choose them. Under Variants a smaller line says it includes Fuzzy; a line above Title.
Choosing Variants in the list opens the visitor's level, Basic at first, never Fuzzy. The engine
is a stub; the harness is tests/render_smoke/test_search_url_open_dispatch.py's.
"""
from __future__ import annotations

import asyncio
import json

from nicegui import events, ui

from shared import option_help as oh
from tests.render_smoke.test_search_gap_tabular_render_smoke import _Engine, _mode_select, _shown
from tests.render_smoke.test_search_url_open_dispatch import (
    _app, _connect, _elements, _get_page, _run,
)


def _toggle(user, marker):
    return next(e for e in _elements(user, ui.toggle) if marker in e._markers)


def _row(user):
    """The row beside the list: the levels, the × box, Fuzzy and their "?"."""
    return _toggle(user, 'variant-levels').parent_slot.parent


def _changes(user):
    return next(c for c in _row(user).default_slot.children if isinstance(c, ui.select))


def _state(user):
    levels = _toggle(user, 'variant-levels')
    return {'mode': _mode_select(user).value, 'shown': _shown(levels), 'level': levels.value,
            'fuzzy': _toggle(user, 'variant-fuzzy').value, 'changes': _shown(_changes(user))}


def _pick_in_list(user, value):
    """The visitor's own pick in the list: what the browser sends (the item's position), to every
    listener of the list's change, as Quasar's update:model-value does."""
    select = _mode_select(user)
    args = {'value': list(select.options).index(value), 'label': select.options[value]}
    fired = 0
    with user.client:
        for listener in list(select._event_listeners.values()):
            if listener.element_id == select.id and listener.type in ('update:model-value',
                                                                      'update:modelValue'):
                events.handle_event(listener.handler, events.GenericEventArguments(
                    sender=select, client=user.client, args=args))
                fired += 1
    assert fired >= 2, fired     # the list's own and the page's


async def _open(user, path='/search'):
    await _get_page(user, path)
    await _connect(user)
    await asyncio.sleep(0.3)


def test_the_list_shows_one_variants_item_and_a_line_above_title():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _open(user)
            select = _mode_select(user)
            seen['options'] = dict(select.options)
            seen['disable'] = select.props.get(':option-disable')
            seen['slot'] = select.slots['option'].template
            seen['row'] = [type(c).__name__ for c in _row(user).default_slot.children
                           if not isinstance(c, ui.tooltip)]

    _run(go)
    options = seen['options']
    assert list(options) == ['exact', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy',
                             'responsa', 'Regex', 'Title', 'Shelfmark', 'pgp_tags'], options
    assert options['variants_extended'] == options['variants_maximum'] == options['variants'] == 'Variants (?)'
    assert options['fuzzy'] == oh.FUZZY_CHOICE
    hidden = seen['disable'].removeprefix('opt => ').removesuffix('.includes(opt.value)')
    assert json.loads(hidden) == [2, 3, 4, 6], seen['disable']   # the levels, Fuzzy, Regex
    slot = seen['slot']
    assert f'v-if="!{hidden}.includes(props.opt.value)"' in slot
    assert "props.opt.label === 'Title ($)' ? 'border-top" in slot
    assert ("<q-item-label caption v-if=\"props.opt.label === 'Variants (?)'\">"
            "Includes Fuzzy (~)</q-item-label>") in slot
    # Beside the list: the levels, the × box, Fuzzy (after a gap), then the "?".
    assert seen['row'] == ['Toggle', 'Select', 'Toggle', 'Button'], seen['row']


def test_fuzzy_and_the_levels_beside_the_list():
    seen = []

    async def go():
        async with _app(_Engine()) as user:
            await _open(user)
            _pick_in_list(user, 'variants')
            await asyncio.sleep(0.05)
            seen.append(_state(user))                       # Basic, the level at first
            with user.client:
                _toggle(user, 'variant-fuzzy').value = 'fuzzy'
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            with user.client:
                _toggle(user, 'variant-fuzzy').value = None     # cleared: the level again
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            with user.client:
                _toggle(user, 'variant-levels').value = 'variants_maximum'
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            _pick_in_list(user, 'exact')
            await asyncio.sleep(0.05)
            seen.append(_state(user))

    _run(go)
    assert seen[0] == {'mode': 'variants', 'shown': True, 'level': 'variants', 'fuzzy': None,
                       'changes': True}, seen[0]
    assert seen[1] == {'mode': 'fuzzy', 'shown': True, 'level': None, 'fuzzy': 'fuzzy',
                       'changes': False}, seen[1]
    assert seen[2] == seen[0], seen[2]
    assert seen[3] == {'mode': 'variants_maximum', 'shown': True, 'level': 'variants_maximum',
                       'fuzzy': None, 'changes': True}, seen[3]
    assert seen[4]['mode'] == 'exact' and not seen[4]['shown'], seen[4]


def test_variants_in_the_list_opens_the_visitors_level_never_fuzzy():
    seen = []

    async def go():
        async with _app(_Engine()) as user:
            await _open(user)
            _pick_in_list(user, 'variants')
            await asyncio.sleep(0.05)
            with user.client:
                _toggle(user, 'variant-levels').value = 'variants_extended'
            await asyncio.sleep(0.05)
            with user.client:
                _toggle(user, 'variant-fuzzy').value = 'fuzzy'
            await asyncio.sleep(0.05)
            _pick_in_list(user, 'exact')
            await asyncio.sleep(0.05)
            _pick_in_list(user, 'variants')
            await asyncio.sleep(0.05)
            seen.append(_state(user))

    _run(go)
    assert seen[0] == {'mode': 'variants_extended', 'shown': True, 'level': 'variants_extended',
                       'fuzzy': None, 'changes': True}, seen[0]


def test_a_link_to_fuzzy_chooses_it_beside_the_list():
    seen = []

    async def go():
        async with _app(_Engine()) as user:
            await _open(user, '/search?mode=fuzzy')
            seen.append(_state(user))

    _run(go)
    assert seen[0] == {'mode': 'fuzzy', 'shown': True, 'level': None, 'fuzzy': 'fuzzy',
                       'changes': False}, seen[0]
