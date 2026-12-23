# -*- coding: utf-8 -*-
"""The result badges' menus on the real /search page (web/pages/search_badge_menus.py): a badge
opens its menu and not the card, a choice reaches the page's own filter, and the list, the
filter's button and the kept choice follow. What each menu offers is in
tests/test_search_badge_menus.py; the engine and the FJMS sidecar are stand-ins."""
from __future__ import annotations

import asyncio
import os
import re

os.environ.setdefault('GENIZAH_STORAGE_SECRET', 'badge-menus-test-secret-0123456789abcdef')

import pytest  # noqa: E402
from nicegui import events, ui  # noqa: E402

from tests.test_scholarly_transcription_filter import ED, NONE, TRANS, _answer_with_rows  # noqa: E402
from tests.test_web_variant_settings_per_visitor import (  # noqa: E402,F401  (server is a fixture)
    _element, run, server, store, submit, wait_for_payloads,
)

WORD = 'שלום'
_LIBRARY = {ED: 'CUL', NONE: 'JTS', TRANS: 'CUL'}
_HIERARCHY = {'Liturgy': {'parent_domain_heb': '', 'count': 2, 'children': []},
              'Letters': {'parent_domain_heb': '', 'count': 1, 'children': []}}
_DOMAINS = {ED: ['Liturgy', 'Letters'], NONE: ['Liturgy'], TRANS: ['Letters']}


def _rows():
    return [{'uid': f'r{i}', 'raw_header': '', 'full_text': 'נוסח', 'snippet': '*שלום*',
             'display': {'id': sys_id, 'img': '1', 'source': 'V0.8', 'shelfmark': f'T-S {i}',
                         'library_code': _LIBRARY[sys_id]}}
            for i, sys_id in enumerate((ED, NONE, TRANS), 1)]


def _sidecar(monkeypatch):
    import shared.fjms_service as fjms_service
    service = fjms_service.get_fjms_service()
    answers = {
        'is_available': lambda: True, 'get_catalog_source_counts': lambda ids: {},
        'get_printed_sys_ids': lambda ids: set(), 'get_measurement_summaries_batch': lambda ids: {},
        'get_domain_hierarchy': lambda: _HIERARCHY,
        'get_domains_for_sys_ids': lambda ids: {
            s: [{'domain': d, 'domain_heb': d, 'parent_domain': None, 'parent_domain_heb': None}
                for d in _DOMAINS[s]] for s in ids if s in _DOMAINS},
    }
    for name, answer in answers.items():
        monkeypatch.setattr(service, name, answer)


def _badges(user, kind):
    with user._client:
        return [e for e in user._client.elements.values() if f'result-badge-{kind}' in e.classes]


def _shown(user):
    """The shelfmarks of the cards on the page."""
    with user._client:
        shown = [e for e in user._client.elements.values() if 'result-shelfmark' in e.classes]
        return sorted(re.search(r'T-S \d', getattr(e, 'content', None) or e.text).group() for e in shown)


async def _click(user, element, event='click'):
    with user._client:
        listeners = [li for li in element._event_listeners.values() if li.type == event]
        assert listeners, (event, [li.type for li in element._event_listeners.values()])
        for listener in listeners:
            events.handle_event(listener.handler, events.GenericEventArguments(
                sender=element, client=user._client, args={}))
    await asyncio.sleep(0.4)


def _items(badge):
    """{text: menu item} of the badge's menu."""
    return {section.text: item for item in badge.descendants() if isinstance(item, ui.menu_item)
            for section in item.descendants() if getattr(section, 'text', None)}


def _menu(badge):
    return next(e for e in badge.descendants() if isinstance(e, ui.menu))


def _on_results(server, monkeypatch, driver, kept=None):  # noqa: F811
    """*kept*: what the visitor's session holds from before."""
    _sidecar(monkeypatch)
    _answer_with_rows(server, monkeypatch, scholarly_uids=set(), rows=_rows())

    async def go(user):
        await user.open('/search')
        if kept:
            store(user, **kept)
            await user.open('/search')
            await asyncio.sleep(0.5)
        submit(user, WORD)
        await wait_for_payloads(server.queue, 1)
        for _ in range(60):
            await asyncio.sleep(0.05)
            if _badges(user, 'domain'):
                break
        await asyncio.sleep(0.4)
        await driver(user)
    run(go, count=1)


def test_a_library_badge_filters_the_list_and_gives_the_way_back(server, monkeypatch):  # noqa: F811
    seen = {}

    async def driver(user):
        seen['before'] = _shown(user)
        badge = next(b for b in _badges(user, 'library') if b.text == 'CUL')
        seen['stops'] = [li.type for li in badge._event_listeners.values()]
        await _click(user, badge, 'click.stop')
        seen['open'] = (_menu(badge).value, badge.props.get('aria-expanded'))
        seen['link'] = [i.props.get('href') for i in _items(badge).values() if i.props.get('href')]
        await _click(user, _items(badge)['Show only this library'])
        seen['only'] = _shown(user)
        seen['button'] = _element(user, ui.button, lambda e: str(e.text).startswith('Showing ')).text
        badge = _badges(user, 'library')[0]
        await _click(user, badge, 'click.stop')
        seen['then'] = list(_items(badge))
        await _click(user, _items(badge)['Clear this filter'])
        seen['cleared'] = _shown(user)

    _on_results(server, monkeypatch, driver)
    assert seen['before'] == ['T-S 1', 'T-S 2', 'T-S 3']
    assert seen['stops'] == ['click.stop']      # a plain click would open the card too
    assert seen['open'] == (True, 'true')
    assert seen['link'] == ['/catalog-browse?library=CUL']
    assert seen['only'] == ['T-S 1', 'T-S 3']
    assert seen['button'] == 'Showing 1/2 libraries'
    assert seen['then'] == ['Clear this filter', 'Open in Browse by Identification']
    assert seen['cleared'] == ['T-S 1', 'T-S 2', 'T-S 3']


def test_a_domain_badge_filters_under_the_panels_own_fields_too(server, monkeypatch):  # noqa: F811
    """With a field of the filter panel set, the list is drawn through the panel: it held the
    domain filter for nothing there (part of GS-293)."""
    seen = {}

    async def driver(user):
        badge = _badges(user, 'domain')[0]
        await _click(user, badge, 'click.stop')
        await _click(user, _items(badge)['Show only this domain'])
        seen['only'] = _shown(user)
        seen['button'] = _element(user, ui.button, lambda e: str(e.text) == 'Liturgy only').text
        field = _element(user, ui.input, lambda e: 'Filter by shelfmark' in (
            e.props.get('placeholder'), e.props.get('label'), e.props.get('aria-label')))
        with user._client:
            field.value = 'T-S 1'
        badge = _badges(user, 'domain')[0]
        await _click(user, badge, 'click.stop')
        await _click(user, _items(badge)['Clear this filter'])
        seen['panel'] = _shown(user)
        with user._client:
            field.value = 'T-S'
        badge = next(b for b in _badges(user, 'domain-more'))
        await _click(user, badge, 'click.stop')
        seen['others'] = list(_items(badge))
        await _click(user, _items(badge)['Letters'])
        await _click(user, _items(badge)['Show only this domain'])
        seen['panel and domain'] = _shown(user)

    _on_results(server, monkeypatch, driver)
    assert seen == {'only': ['T-S 1', 'T-S 2'], 'button': 'Liturgy only', 'panel': ['T-S 1'],
                    'others': ['Letters'], 'panel and domain': ['T-S 1', 'T-S 3']}, seen


@pytest.mark.parametrize('kept, section', [
    ({'search_exclusion_sources': [{'label': 'Mine', 'source_type': 'list', 'source_id': 'l1', 'sys_ids': [TRANS]}]},
     'Excluded shelfmarks (1)'),
    ({'word_search_excluded_ids': [TRANS]}, 'Excluded Results (1)'),
])
def test_an_excluded_manuscript_stays_out_under_the_panels_fields(kept, section, server, monkeypatch):  # noqa: F811
    """A choice on a badge with a field of the filter panel set is drawn through the panel, which
    started from every row: the manuscripts the reader had excluded came back."""
    seen = {}

    async def driver(user):
        seen['before'] = _shown(user)
        field = _element(user, ui.input, lambda e: 'Filter by shelfmark' in (
            e.props.get('placeholder'), e.props.get('label'), e.props.get('aria-label')))
        with user._client:
            field.value = 'T-S'
        badge = next(b for b in _badges(user, 'library') if b.text == 'CUL')
        await _click(user, badge, 'click.stop')
        await _click(user, _items(badge)['Show only this library'])
        seen['library'] = _shown(user)
        badge = _badges(user, 'library')[0]
        await _click(user, badge, 'click.stop')
        await _click(user, _items(badge)['Clear this filter'])
        badge = next(b for b in _badges(user, 'domain') if b.text == 'Liturgy')
        await _click(user, badge, 'click.stop')
        await _click(user, _items(badge)['Hide this domain'])
        seen['domain'] = _shown(user)
        with user._client:
            seen['listed'] = section in [e.text for e in user._client.elements.values()
                                         if isinstance(e, ui.expansion)]

    _on_results(server, monkeypatch, driver, kept=kept)
    assert seen == {'before': ['T-S 1', 'T-S 2'], 'library': ['T-S 1'], 'domain': ['T-S 1'],
                    'listed': True}, seen
