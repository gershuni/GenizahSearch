# -*- coding: utf-8 -*-
"""The website's Standard / Regex choice, on the real /search page: Regex is the Advanced mode
with Regex chosen (web/pages/search_advanced_row.py).

The mode list keeps the value 'Regex', out of its menu and passed by its arrow keys, so a link,
a history item, a saved mode and the old sign / still choose it; the list then reads
REGEX_CHOICE. Standard and Regex, each with its "?", open the Advanced row and choose Advanced or
Regex; with Regex chosen the rest of the row (a divider, the four switches, their "?"), the Gap
and the Tabular Search button are hidden. The engine is a stub; the harness is
tests/render_smoke/test_search_url_open_dispatch.py's.
"""
from __future__ import annotations

import asyncio
import json

from nicegui import ui
from nicegui.testing.user_interaction import UserInteraction

from shared import option_help as oh
from tests.render_smoke.test_search_gap_tabular_render_smoke import (
    _Engine, _descendants, _entry, _gap, _mode_select, _shown,
)
from tests.render_smoke.test_search_url_open_dispatch import (
    _app, _connect, _elements, _get_page, _run,
)


def _radio(user, value):
    return next(r for r in _elements(user, ui.radio) if list(r.options) == [value])


def _row(user):
    """The Advanced row: the innermost row holding both the Standard choice and the Flex
    Spacing switch."""
    standard = _radio(user, 'responsa')
    rows = [e for e in _elements(user, ui.row) if standard in _descendants(e)
            and any(isinstance(c, ui.checkbox) and c.text == 'Flex Spacing' for c in _descendants(e))]
    return min(rows, key=lambda r: len(_descendants(r)))


def _help(user, name):
    return next(b for b in _elements(user, ui.button) if b.props.get('aria-label') == f'Help: {name}')


def _flex(user):
    return next(c for c in _elements(user, ui.checkbox) if c.text == 'Flex Spacing')


def _state(user):
    return {
        'mode': _mode_select(user).value,
        'row': _shown(_row(user)),
        'standard': _radio(user, 'responsa').value,
        'regex': _radio(user, 'Regex').value,
        'standard_help': _shown(_help(user, 'Standard syntax')),
        'regex_help': _shown(_help(user, 'Regular expressions')),
        'switches': _shown(_flex(user)),
        'advanced_help': _shown(_help(user, 'Advanced search')),
        'gap': _shown(_gap(user)),
        'tabular': _shown(_entry(user)),
    }


ADVANCED = {'mode': 'responsa', 'row': True, 'standard': 'responsa', 'regex': None,
            'standard_help': True, 'regex_help': True, 'switches': True, 'advanced_help': True,
            'gap': True, 'tabular': True}
REGEX = {'mode': 'Regex', 'row': True, 'standard': None, 'regex': 'Regex',
         'standard_help': True, 'regex_help': True, 'switches': False, 'advanced_help': False,
         'gap': False, 'tabular': False}


def test_the_mode_list_keeps_regex_out_of_its_menu():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            select = _mode_select(user)
            seen['label'] = select.options.get('Regex')
            seen['position'] = list(select.options).index('Regex')
            seen['disable'] = select.props.get(':option-disable')
            seen['slot'] = select.slots['option'].template

    _run(go)
    label = oh.REGEX_CHOICE
    # Advanced's item, in the menu, names the modes it took the place of under its name.
    assert ("<q-item-label caption v-if=\"props.opt.label === 'Advanced (&)'\">"
            "Responsa Project style /<br>Regex</q-item-label>") in seen['slot'], seen
    assert seen['label'] == label, seen
    # Out of the menu and passed by the arrow keys, by its position (NiceGUI's option value),
    # with the levels' and Fuzzy's (tests/render_smoke/test_fuzzy_choice_render_smoke.py).
    hidden = seen['disable'].removeprefix('opt => ').removesuffix('.includes(opt.value)')
    assert seen["position"] in json.loads(hidden), seen
    assert f"v-if=\"!{hidden}.includes(props.opt.value)\"" in seen['slot'], seen


def test_the_choice_and_the_mode_list_follow_each_other():
    seen = []

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            select = _mode_select(user)
            with user.client:
                select.value = 'responsa'
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            UserInteraction(user, {_radio(user, 'Regex')}, 'Regex').click()
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            UserInteraction(user, {_radio(user, 'responsa')}, oh.STANDARD_CHOICE).click()
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            with user.client:
                select.value = 'exact'
            await asyncio.sleep(0.05)
            seen.append(_state(user))
            with user.client:
                select.value = 'Regex'     # a link, a history item, a saved mode
            await asyncio.sleep(0.05)
            seen.append(_state(user))

    _run(go)
    assert seen[0] == ADVANCED, seen[0]
    assert seen[1] == REGEX, seen[1]
    assert seen[2] == ADVANCED, seen[2]
    assert seen[3]['mode'] == 'exact' and not seen[3]['row'] and seen[3]['regex'] is None, seen[3]
    assert not seen[3]['standard_help'] and not seen[3]['regex_help'], seen[3]
    assert seen[4] == REGEX, seen[4]


def test_standard_and_regex_open_the_advanced_row():
    """Standard, its "?", Regex, its "?" (each choice's tooltip that "?"'s lead), then a
    divider and the four switches; no legend of the signs."""
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            row = _row(user)
            pair = row.default_slot.children[0]
            standard, regex = _radio(user, 'responsa'), _radio(user, 'Regex')
            seen['pair'] = [type(e).__name__ for e in pair.default_slot.children]
            seen['order'] = [pair.default_slot.children.index(e) for e in (
                standard, _help(user, 'Standard syntax'), regex, _help(user, 'Regular expressions'))]
            seen['next'] = [type(e).__name__ for e in row.default_slot.children[1:3]]
            seen['tips'] = [[t.text for t in _descendants(pair) if isinstance(t, ui.tooltip)
                             and t.props.get('target') == f'#{r.html_id}'] for r in (standard, regex)]
            seen['labels'] = [standard.options, regex.options]
            # The "?" menus' own labels aside (inside a menu).
            menus = [m for m in _descendants(row) if isinstance(m, ui.menu)]
            inside = {id(e) for m in menus for e in _descendants(m)}
            seen['legend'] = [e.text for e in _descendants(row)
                              if isinstance(e, ui.label) and id(e) not in inside]

    _run(go)
    assert seen['pair'] == ['Radio', 'Tooltip', 'Button', 'Radio', 'Tooltip', 'Button'], seen
    assert seen['order'] == [0, 2, 3, 5], seen
    assert seen['next'] == ['Separator', 'Checkbox'], seen
    assert seen['tips'] == [[oh.entry('standard_syntax').lead], [oh.entry('regex').lead]], seen
    assert seen['labels'] == [{'responsa': oh.STANDARD_CHOICE}, {'Regex': 'Regex'}], seen
    assert seen['legend'] == [], seen


def test_a_link_and_the_old_sign_choose_regex():
    from tests.render_smoke.test_search_box_input_render_smoke import (
        _SignParsingEngine, _search_typed, _settle,
    )
    engine, seen = _SignParsingEngine(), {}

    async def go():
        async with _app(engine) as user:
            await _get_page(user, '/search?mode=Regex')
            await _connect(user)
            await asyncio.sleep(0.3)
            await _settle()
            seen['link'] = _state(user)
        async with _app(engine) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            await _settle()
            seen['typed'] = await _search_typed(user, engine, '/ ש.ם')
            seen['after'] = _state(user)

    _run(go)
    assert seen['link'] == REGEX, seen
    assert seen['typed'] == {'query': 'ש.ם', 'mode': 'Regex'}, seen
    assert seen['after'] == REGEX, seen
