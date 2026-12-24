# -*- coding: utf-8 -*-
"""Render-smoke: the Reading Desk's one bar (design review 2026-12, with the manuscript page's bars).

The desk had two bars above its panes: a green heading (its name, how many fragments, Open in
Puzzle, Back to Page View) and an add bar under it (the box, Add, Pick from the shelf, Add from
List, and the count again). Now one bar, ``browse_toolbars.desk_bar``: the name and the count once,
what adds to the desk, then Open in Puzzle and the way back, each group wrapping whole. Each text's
version chooser is on its fragment's row, between the fragment's name and its move and remove
buttons, where it was a row of its own under it.

Harness: ``test_reading_desk_document_render_smoke`` (the real /browse, the desk entered as the
joins dialog enters it). The layout at 1440, 1100 and 390px is measured in the browser (the PR
description).
"""
from __future__ import annotations

from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import _all_elements, _wait_until
from tests.render_smoke.test_reading_desk_document_render_smoke import (
    FRAGMENTS, _ancestors, _fragment_selects, _labels, _run,
)
from web.pages import browse_toolbars as toolbars


def _with_class(user, cls):
    return [e for e in _all_elements(user) if cls in e.classes]


def _in(element, cls):
    return any(cls in p.classes for p in _ancestors(element))


def _named(user, name):
    return [b for b in _all_elements(user) if isinstance(b, ui.button) and b.props.get('aria-label') == name]


def test_the_desk_has_one_bar_with_its_name_and_count_once(tmp_path):
    seen = {}

    async def driver(user, enter):
        enter(FRAGMENTS, None)
        await _wait_until(lambda: _with_class(user, 'rd-desk-bar') and _fragment_selects(user))
        seen['bars'] = len(_with_class(user, 'rd-desk-bar'))
        # the desk's green heading and its add bar are gone: no masthead card around the desk's name
        seen['in_masthead'] = [_in(e, 'browse-masthead') for e in _all_elements(user)
                               if isinstance(e, ui.label) and e.text == 'Reading Desk']
        seen['counts'] = _labels(user).count('2 fragments')
        bar = _with_class(user, 'rd-desk-bar')[0]
        seen['in_bar'] = {name: [_in(b, 'rd-desk-bar') for b in _named(user, name)]
                          for name in ('Add', 'Add from List', 'Open in Puzzle', 'Back to Page View')}
        seen['box'] = [_in(e, 'rd-desk-add') for e in _with_class(user, 'rd-add-box')]
        seen['groups'] = [cls for cls in ('rd-desk-name', 'rd-desk-add', 'rd-desk-leave')
                          if [e for e in _with_class(user, cls) if _in(e, 'rd-desk-bar')]]
        seen['bar_is_card'] = isinstance(bar, ui.card)

    _run(tmp_path, driver)
    assert seen['bars'] == 1 and seen['bar_is_card']
    assert seen['in_masthead'] == [False]
    assert seen['counts'] == 1, 'the count once, where it was in the heading and again in the add bar'
    assert seen['in_bar'] == {'Add': [True], 'Add from List': [True], 'Open in Puzzle': [True],
                              'Back to Page View': [True]}
    assert seen['box'] == [True]
    assert seen['groups'] == ['rd-desk-name', 'rd-desk-add', 'rd-desk-leave']


def test_each_text_s_version_chooser_is_on_its_fragment_s_row(tmp_path):
    seen = {}

    async def driver(user, enter):
        enter(FRAGMENTS, None)
        await _wait_until(lambda: len(_fragment_selects(user)) == 2)
        seen['rows'] = [(_in(s, 'rd-frag-version'), _in(s, 'rd-frag-row')) for s in _fragment_selects(user)]
        row = [p for p in _ancestors(_fragment_selects(user)[0]) if 'rd-frag-row' in p.classes][0]
        seen['order'] = [next((c for c in ('rd-frag-name', 'rd-frag-version', 'rd-frag-tools') if c in e.classes), None)
                         for e in row.default_slot.children]
        seen['shown'] = [s.slots['selected-item'].template for s in _fragment_selects(user)]

    _run(tmp_path, driver)
    # too long for its box, the version shown is cut at the end of its own language, on a Hebrew page too
    assert seen['shown'] == ['<span dir="auto">{{ props.opt.label }}</span>'] * 2
    assert seen['rows'] == [(True, True), (True, True)]
    assert seen['order'] == ['rd-frag-name', 'rd-frag-version', 'rd-frag-tools']


def test_the_count_says_one_fragment():
    from web.translations import using_language
    with using_language('en'):
        assert toolbars.desk_count(1) == '1 fragment'
        assert toolbars.desk_count(3) == '3 fragments'
    with using_language('he'):
        assert toolbars.desk_count(1) == 'קטע אחד'
        assert toolbars.desk_count(2) == '2 קטעים'


def test_the_desk_s_rules_wrap_whole_groups_and_set_a_phone_s_lines():
    css = toolbars.DESK_CSS
    assert '.rd-desk-row { gap: 6px 8px !important; flex-wrap: wrap !important;' in css
    phone = css.split('@media (max-width: 640px) {')[1].split('}\n/*')[0]
    for rule in ('.rd-desk-leave { display: contents; }', '.rd-desk-name { order: 0; flex: 1 1 auto;',
                 '.rd-desk-back { order: 1; }', '.rd-desk-add { order: 2 !important; flex: 1 1 60% !important;',
                 '.rd-desk-puzzle { order: 3; }'):
        assert rule in phone, rule
    # one line while it fits, the tools as icons before the bar takes two lines,
    # for a desk with Open in Puzzle and one without (a single fragment), in either language
    hide = '.rd-desk-label .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }'
    assert len(toolbars.DESK_FIT) == 4
    assert {(lang, puzzle) for lang, puzzle, _n, _i in toolbars.DESK_FIT} == {
        (lang, puzzle) for lang in ('html:not([dir="rtl"])', 'html[dir="rtl"]') for puzzle in (True, False)}
    for lang, puzzle, named, icons in toolbars.DESK_FIT:
        assert icons < named
        row = f'{lang} .rd-desk-row' + (':has(.rd-desk-puzzle)' if puzzle else ':not(:has(.rd-desk-puzzle))')
        assert f'@container (min-width: {icons + 20}px) and (max-width: {named + 19}px) {{\n    {row} {hide}' in css
        two = css.split(f'@container (max-width: {icons + 19}px) {{\n')[1].split('\n}')[0]
        assert f'{row} > .rd-desk-add {{ order: 3; flex: 1 1 100%; }}' in two
        assert f'{row} > .rd-desk-leave {{ order: 2; }}' in two
    assert '@container (max-width: 539px) { .rd-text-frag .rd-frag-version { order: 9; flex-basis: 100%; } }' in css
    assert '.rd-text-frag { container-type: inline-size; align-self: stretch; }' in css
