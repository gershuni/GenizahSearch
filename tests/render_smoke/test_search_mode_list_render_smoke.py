# -*- coding: utf-8 -*-
"""Render-smoke: the search-mode list on /search, on the real page in a NiceGUI User simulation.

* With the catalogue search served, its Catalog item reads "Catalog (%)" and says what it searches
  in its tooltip (web/components/mode_list.py); the list's own tooltip is its "?"'s lead. Nothing is
  highlighted and nothing is written for later visits: the one-time "New" the release announced it
  with was removed on 2026-12-12. Where the catalogue is not served, no Catalog item.
* New Search hides the Title / Catalog switches.
"""
from __future__ import annotations

from nicegui import events, ui
from nicegui.context import context as nicegui_context

from tests.render_smoke._bounded_run import run_bounded
from tests.render_smoke.test_search_measurement_filters_render_smoke import _user

import web.pages.search as search_page
from shared import fjms_service
from shared import option_help as oh
from shared.fjms_service import FjmsService
from tests.criteria_sidecar import build_criteria_sidecar
from web.components.mode_list import CATALOG_MODE_TIP

#: What the removed "New" kept per reader; nothing writes them now.
_OLD_NEW_KEYS = ('ui.catalog_search_used', 'ui.title_fuzzy_used')


def _mode_list(user):
    with user._client:
        return next(e for e in user._client.elements.values()
                    if isinstance(e, ui.select) and 'Title' in (e.options or {}))


def _fuzzy_switch(user):
    with user._client:
        return next(e for e in user._client.elements.values()
                    if 'catalog-near-switch' in (getattr(e, '_markers', None) or []))


def _reader_sets(user, element, args):
    """What the reader's own pick sends: update:model-value, to every listener."""
    ran = 0
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.type == 'update:modelValue':          # NiceGUI keeps the camelCase name
                events.handle_event(listener.handler, events.GenericEventArguments(
                    sender=element, client=user._client, args=args))
                ran += 1
    assert ran, element


def _choose(user, mode):
    select = _mode_list(user)
    _reader_sets(user, select, {'value': list(select.options).index(mode)})


def _state(user):
    mode, near = _mode_list(user), _fuzzy_switch(user)
    slot = mode.slots.get('option')
    template = (slot.template or '') if slot else ''
    with user._client:
        # element.tooltip() puts a ui.tooltip in the page aimed at the element (props target).
        tips = [e.text for e in user._client.elements.values()
                if isinstance(e, ui.tooltip) and e.props.get('target') == f'#{mode.html_id}']
    return {'catalog': mode.options.get('Catalog'),
            'item tip': CATALOG_MODE_TIP in template,
            'list tip': tips,
            'highlighted': any('gs-new' in c for c in [*mode.classes, *near.classes]) or 'gs-new' in template,
            'switch': near.text}


def _open(monkeypatch, tmp_path, saved, *, served=True, steps=()):
    monkeypatch.setattr(fjms_service, '_default_service',
                        FjmsService(db_path=build_criteria_sidecar(tmp_path / 's.db')))
    monkeypatch.setattr(search_page, 'catalog_available', lambda: served)
    facts, written = {}, {}
    saved_slots = list(nicegui_context.slot_stack)

    async def run():
        async with _user(saved, written) as user:
            await user.open('/search')
            facts['shown'] = _state(user)
            for name, step in steps:
                step(user)
                facts[name] = _state(user)

    try:
        run_bounded(run())
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)
    return facts, written


def _plain(catalog='Catalog (%)'):
    return {'catalog': catalog, 'item tip': catalog is not None, 'list tip': [oh.entry('search_tab_mode').lead],
            'highlighted': False, 'switch': 'Fuzzy search'}


def test_the_list_is_plain_and_its_catalog_item_says_what_it_searches(monkeypatch, tmp_path):
    facts, written = _open(monkeypatch, tmp_path, {'search_mode': 'exact'},
                           steps=[('title', lambda u: _choose(u, 'Title')), ('exact', lambda u: _choose(u, 'exact'))])
    assert facts['shown'] == _plain(), facts
    assert facts['title'] == _plain() and facts['exact'] == _plain(), facts
    assert not set(_OLD_NEW_KEYS) & set(written), written


def test_no_catalog_item_where_the_catalogue_is_not_served(monkeypatch, tmp_path):
    facts, written = _open(monkeypatch, tmp_path, {'search_mode': 'exact'}, served=False)
    assert facts['shown'] == _plain(catalog=None), facts
    assert not set(_OLD_NEW_KEYS) & set(written), written


def _new_search(user):
    with user._client:
        button = next(e for e in user._client.elements.values()
                      if isinstance(e, ui.button) and 'restart_alt' in str(e.props.get('icon')))
    _reader_sets_click(user, button)


def _reader_sets_click(user, element):
    ran = 0
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.type == 'click':
                events.handle_event(listener.handler, events.ClickEventArguments(
                    sender=element, client=user._client))
                ran += 1
    assert ran, element


def test_new_search_hides_the_title_and_catalog_switches(monkeypatch, tmp_path):
    """New Search puts the mode back to Exact in code, which fires no change event: the
    Fuzzy search / Automatic translations switches must go with Title or Catalog mode."""
    for mode in ('Title', 'Catalog'):
        seen = {}
        (tmp_path / mode).mkdir()

        def look(user, key):
            near = _fuzzy_switch(user)
            seen[key] = (_mode_list(user).value, near.parent_slot.parent.visible)

        _open(monkeypatch, tmp_path / mode, {'search_mode': mode},
              steps=[('before', lambda u: look(u, 'before')),
                     ('reset', lambda u: (_new_search(u), look(u, 'after')))])
        assert seen == {'before': (mode, True), 'after': ('exact', False)}, (mode, seen)
