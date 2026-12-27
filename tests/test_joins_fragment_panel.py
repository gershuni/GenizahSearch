# -*- coding: utf-8 -*-
"""The Joins Lab's fragment panel (web/components/joins_fragment_panel.py): image, text, known joins."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from nicegui import ui

from web.components.joins_fragment_panel import IMAGE, JOINS, TEXT, TEXT_SIZES, FragmentPanel


def _panel():
    changed = []
    with ui.column():
        panel = FragmentPanel(on_change=lambda: changed.append(1), on_write=lambda: changed.append('write'))
    return panel, changed


def _viewer(**kw):
    turned, sizes = [], []

    async def _show(direction):
        turned.append(direction)
    given = dict(heading='T-S 1.1', subheading='CUL', folio=1, folios=2, page_text='aa\nbb',
                 browse_url='/browse?sys_id=990000000000000001&page=1')
    return SimpleNamespace(**{**given, **kw}, show_folio=_show, set_text_size=sizes.append,
                           turned=turned, sizes=sizes)


def _shown(panel):
    return [key for key, pane in panel._panes.items() if pane.visible]


def test_one_tab_at_a_time_the_image_first():
    panel, _changed = _panel()
    assert _shown(panel) == [IMAGE]
    for tab in (TEXT, JOINS, IMAGE):
        next(li for li in panel._tabs[tab]._event_listeners.values() if li.type == 'click').handler(None)
        assert _shown(panel) == [tab] and panel._tabs[tab]._props['aria-selected'] == 'true'


def test_the_number_of_known_joins_is_on_its_tab():
    panel, _changed = _panel()
    assert not panel._count.visible             # not known yet
    panel.set_joins_count(0)
    assert panel._count.visible and panel._count.text == '0' and 'has' not in panel._count._classes
    panel.set_joins_count(3)
    assert panel._count.text == '3' and 'has' in panel._count._classes


def test_the_page_on_show():
    panel, _changed = _panel()
    panel.show_page(_viewer())
    assert (panel._heading.text, panel._line.text, panel._page.text) == ('T-S 1.1', 'CUL', '1 / 2')
    assert not panel._prev.enabled and panel._next.enabled
    panel.show_page(_viewer(folio=2))
    assert panel._prev.enabled and not panel._next.enabled


def test_the_page_on_show_opens_in_browse():
    panel, _changed = _panel()
    assert not panel._browse.visible
    for page in (1, 2):
        url = f'/browse?sys_id=990000000000000001&page={page}'
        panel.show_page(_viewer(folio=page, browse_url=url))
        assert panel._browse.visible and panel._browse.props['href'] == url and panel._browse.props['target'] == '_blank'
    panel.new_fragment()
    assert not panel._browse.visible, 'not the one before'


def test_a_page_without_text_says_so():
    panel, _changed = _panel()
    panel.show_page(_viewer(page_text=' '))
    assert panel._no_text.visible and not panel.text_host.visible and not panel._copy.enabled
    panel.show_page(_viewer())
    assert not panel._no_text.visible and panel.text_host.visible and panel._copy.enabled


def test_the_text_tabs_arrows_turn_the_page_and_the_letters_grow():
    panel, _changed = _panel()
    viewer = _viewer()
    panel.show_page(viewer)
    asyncio.run(panel._step(+1))
    assert viewer.turned == [1]
    for _ in TEXT_SIZES:
        panel._resize(+1)
    assert viewer.sizes[-1] == TEXT_SIZES[-1] and not panel._larger.enabled and panel._smaller.enabled


def test_another_fragment_clears_what_was_there():
    panel, _changed = _panel()
    panel.show_page(_viewer())
    panel.set_joins_count(3)
    panel.show(JOINS)
    with panel.joins_host:
        ui.label('a join')
    panel.new_fragment()
    assert _shown(panel) == [IMAGE] and not panel._count.visible and panel._heading.text == ''
    assert not panel.joins_host.default_slot.children
