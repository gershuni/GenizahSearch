# -*- coding: utf-8 -*-
"""Render-smoke: Browse's one visible link to the manuscript's plain record.

A small ordinary text link in the green card, always in the page, much smaller
than the card's text and taking the place of nothing, the title above all: it
is placed in the card's corner, out of the card's rows. The card is rebuilt on every navigation
(``update_content``), so the link is built with it and names the manuscript shown: asserted after
the page loads, and again after moving to another manuscript. What the corner placement does on
screen is measured in the browser (the PR description).

Harness: ``test_browse_button_icons_render_smoke`` (the real ``/browse`` over a stubbed service).
"""
from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from nicegui import ui

import web.components.plain_record_link as plain_record_link
from shared.genizah_translations import TRANSLATIONS
from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE,
    SID,
    _all_elements,
    _buttons,
    _click,
    _external_images,
    _open_browse,
    _wait_until,
)
from tests.render_smoke.test_browse_phone_top_render_smoke import _entries, _testid
from tests.render_smoke.test_home_teaser_render_smoke import _run_home_smoke
from web.pages import browse

SID2 = '990000000000000002'
FIRST = replace(OPEN_PAGE, title='A letter of the Gaon to the community of Fustat')
SECOND = replace(OPEN_PAGE, sys_id=SID2, shelfmark='T-S 12.002', title='A second letter')
LINK_TEXT = 'Plain record'
TIP = "The manuscript's details on one plain page in English, made for AI assistants and easy for people to read"


def _catalogue(*sys_ids, loaded=True):
    return SimpleNamespace(meta_mgr=SimpleNamespace(catalogue_loaded=lambda: loaded,
                                                    csv_bank={sid: {} for sid in sys_ids}))


def _run(pages, driver, lang='en', catalogue=None):
    """``/browse`` over a service that answers each manuscript's own page; previous / next in the
    service's order (no shelf tree)."""
    svc = MagicMock()
    svc.is_ready.return_value = True
    svc.get_browse_page.side_effect = lambda sys_id, *a, **k: pages[sys_id]
    svc.get_browse_page_by_fl.side_effect = lambda sys_id, *a, **k: pages[sys_id]
    svc.get_adjacent_shelfmark.return_value = SID2
    crossref = MagicMock()
    crossref.is_available.return_value = False
    with patch.object(browse, 'get_service', return_value=svc), \
            patch.object(browse, 'shelf_tree_service', return_value=None), \
            patch.object(plain_record_link, 'state', catalogue or _catalogue(*pages)), \
            patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref), \
            patch('web.components.image_resolution.resolve_external_images', side_effect=_external_images(FIRST)), \
            patch.object(browse, 'load_connected_fragments_into', AsyncMock()), \
            patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=True), \
            patch.object(browse.GlobalAuthState, 'get_user_id', return_value=None):
        _run_home_smoke(driver, lang=lang)


def _links(user):
    return [e for e in _all_elements(user)
            if isinstance(e, ui.link) and e.props.get('data-testid') == plain_record_link.TESTID]


def _card(user):
    [card] = [e for e in _all_elements(user) if 'browse-header-card' in e.classes]
    return card


def _seen(user, link):
    """What a reader and the tests need of the link: its address, its words, its place."""
    rows = [d for d in _card(user).descendants() if isinstance(d, ui.row)]
    tips = [t for t in _all_elements(user) if isinstance(t, ui.tooltip) and t.props.get('target') == f'#{link.html_id}']
    return {
        'href': link.props.get('href'),
        'text': link.text,
        'language': (link.props.get('lang'), link.props.get('dir')),
        'tip_language': [(t.props.get('lang'), t.props.get('dir'), t.style.get('direction')) for t in tips],
        'parent_is_the_card': link.parent_slot.parent is _card(user),
        'parent_classes': set(link.parent_slot.parent.classes),
        'in_a_row_of_the_card': any(link in row.descendants() for row in rows),
        'position': link.style.get('position'),
        'font_size': link.style.get('font-size'),
        'hidden_anywhere': [c for c in link.classes if 'only' in c or 'hide' in c],
        'tips': [t.text for t in tips],
    }


def _next_button(user):
    [button] = [b for b in _buttons(user) if b.props.get('data-action') == 'next-manuscript']
    return button


def _phone_entries(user):
    """The card's ⋮ menu (a phone's): its plain-record entries, (words, a phone's only, address, where
    it opens, language)."""
    [more] = _testid(user, 'browse-header-more')
    return [(text, 'browse-phone-only' in cls, props.get('href'), props.get('target'), props.get('lang'))
            for text, cls, _js, props in _entries(more) if (props.get('href') or '').startswith('/manuscript/')]


def test_the_link_names_the_manuscript_shown_and_follows_it_to_the_next():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        await _wait_until(lambda: _links(user))
        seen['first'] = [_seen(user, link) for link in _links(user)]
        seen['first_menu'] = _phone_entries(user)
        _click(user, _next_button(user))
        await _wait_until(lambda: [link for link in _links(user) if link.props.get('href') == f'/manuscript/{SID2}'])
        seen['second'] = [_seen(user, link) for link in _links(user)]
        seen['second_menu'] = _phone_entries(user)

    _run({SID: FIRST, SID2: SECOND}, driver)
    [first] = seen['first']
    assert first['href'] == f'/manuscript/{SID}' and first['text'] == LINK_TEXT
    assert seen['first_menu'] == [(LINK_TEXT, True, f'/manuscript/{SID}', '_blank', 'en')]
    [second] = seen['second']                   # one link, the second manuscript's: the first's is gone
    assert second['href'] == f'/manuscript/{SID2}' and second['text'] == LINK_TEXT
    assert seen['second_menu'] == [(LINK_TEXT, True, f'/manuscript/{SID2}', '_blank', 'en')]


def test_the_link_ends_the_cards_last_line_after_the_place_on_the_shelf():
    """Design review 2026-12: the go-to box now ends the shelfmark's line, where the link had the
    card's corner; the link ends the card's last line, after the place on the shelf."""
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        await _wait_until(lambda: _links(user))
        seen['links'] = [_seen(user, link) for link in _links(user)]

    _run({SID: FIRST}, driver)
    [link] = seen['links']
    assert 'browse-card-foot' in link['parent_classes'] and not link['parent_is_the_card']
    assert link['position'] is None                 # in the line's flow, no longer laid over the card
    assert link['font_size'] == '12px'
    assert link['hidden_anywhere'] == ['browse-wide-only']   # a phone has it in the card's ⋮ menu
    assert link['tips'] == [TIP]


def test_no_link_to_a_manuscript_the_whole_catalogue_does_not_have():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        seen['links'] = _links(user)
        seen['menu'] = _phone_entries(user)

    # read to the end without it: the record page would answer "No such manuscript"
    _run({SID: FIRST}, driver, catalogue=_catalogue(SID2))
    assert seen['links'] == [] and seen['menu'] == []
    # still loading: a missing row is not a missing manuscript
    _run({SID: FIRST}, driver, catalogue=_catalogue(loaded=False))
    assert [link.props.get('href') for link in seen['links']] == [f'/manuscript/{SID}']


@pytest.mark.parametrize('lang, edit', [('en', 'Edit'), ('he', 'עריכה')])
def test_the_words_are_english_in_both_interfaces(lang, edit):
    """English in the Hebrew interface too: the link, its tooltip and the phone's
    ⋮ entry, marked as English. The tooltip is set left to right; the link takes no direction, which
    would move its corner to the Hebrew title's side (its words' order in the browser: the PR)."""
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: edit in texts)      # the page speaks ``lang``
        await _wait_until(lambda: _links(user))
        [link] = _links(user)
        seen['link'] = _seen(user, link)
        seen['menu'] = _phone_entries(user)

    _run({SID: FIRST}, driver, lang=lang)
    assert seen['link']['text'] == LINK_TEXT and seen['link']['tips'] == [TIP]
    assert seen['link']['language'] == ('en', None)
    assert seen['link']['tip_language'] == [('en', 'ltr', 'ltr')]
    assert seen['menu'] == [(LINK_TEXT, True, f'/manuscript/{SID}', '_blank', 'en')]
    assert LINK_TEXT not in TRANSLATIONS and TIP not in TRANSLATIONS
