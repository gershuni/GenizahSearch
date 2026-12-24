# -*- coding: utf-8 -*-
"""Small things a reader sees on Community, Joins Lab, My Edits and the pages that ask for a sign-in.

- Community: an item's title is laid out in the language it is written in (a Hebrew title that opens
  with a shelfmark had its quotation marks and colon misplaced on the English page); a join's badge
  reads "Join", not the dictionary key that tells the noun from the verb; "Details" opens an item with
  one arrow.
- A heading its page centres is centred in Hebrew too, over the Hebrew pages' own rule.
- Joins Lab with no anchor: the start block takes the page's middle.
- A library code's chip has the theme's own ground (``gs-chip-primary``); --primary-100 stays pale in
  the dark theme, under light text.
"""
from __future__ import annotations

import asyncio
import itertools
import re
from pathlib import Path

import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation

from web.components import shelfmark_picker
from web.pages import corrections, discoveries, profile

ROOT = Path(__file__).resolve().parents[1]
CSS = (ROOT / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')
HEBREW_TITLE = 'Ms. VI B 137 (כי"ח פריס): נתן העזתי, "ספר הבריאה"'
_paths = itertools.count()


def _elements(draw):
    """What ``draw`` (a function or a coroutine function) puts on a page of its own."""
    prepare_simulation()
    seen = {}

    async def _go():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_page_details_{next(_paths)}')) as client:
            out = draw()
            if asyncio.iscoroutine(out):
                await out
        seen['all'] = list(client.elements.values())

    asyncio.run(_go())
    return seen['all']


def _heading(elements, tag):
    return [e.content for e in elements if getattr(e, 'tag_name', '') == tag]


@pytest.fixture(params=[False, True], ids=['en', 'he'])
def hebrew(request, monkeypatch):
    """The page in English and in Hebrew (``tr`` and ``is_rtl`` both read ``get_language``)."""
    monkeypatch.setattr('web.translations.get_language', lambda: 'he' if request.param else 'en')
    return request.param


@pytest.mark.parametrize('title, direction', [
    (HEBREW_TITLE, 'rtl'), ('T-S AS 172.83: a leaf of the Aleppo style', 'ltr'), ('', 'ltr')])
def test_a_title_runs_in_its_own_language_at_the_pages_side(hebrew, title, direction):
    heading, = _heading(_elements(lambda: discoveries._title(title)), 'h3')
    side = 'right' if hebrew else 'left'
    assert f'direction: {direction} !important; text-align: {side} !important;' in heading


def test_a_joins_badge_reads_join(hebrew):
    assert discoveries._join_noun() == ('צירוף' if hebrew else 'Join')


def test_an_items_details_open_with_one_arrow():
    item = {'id': 'discovery_1', 'item_type': 'identification', 'title': HEBREW_TITLE, 'content_preview': 'x',
            'author': {}, 'created_at': '2026-12-20T00:00:00'}
    details = [e for e in _elements(lambda: discoveries.create_feed_item(item)) if isinstance(e, ui.expansion)]
    assert len(details) == 1 and 'discovery-details' in details[0].classes
    assert not details[0].props.get('icon'), "Quasar draws an arrow of its own"
    assert details[0].props.get('label')


@pytest.mark.parametrize('draw', [profile.create_profile_page, corrections.create_corrections_page],
                         ids=['profile', 'corrections'])
def test_a_page_that_asks_for_a_sign_in_centres_its_heading(draw, monkeypatch):
    for page in (profile, corrections):
        monkeypatch.setattr(page.GlobalAuthState, 'is_logged_in', staticmethod(lambda: False))
        monkeypatch.setattr(page, 'create_login_dialog', lambda: ui.dialog())
    heading, = _heading(_elements(draw), 'h2')
    assert 'text-center' in heading


def _rule(selector):
    found = re.findall(r'^' + re.escape(selector) + r'\s*\{([^}]*)\}', CSS, re.M)
    assert len(found) == 1, (selector, len(found))
    return found[0]


def test_a_centred_heading_is_centred_in_hebrew_after_the_rule_that_puts_headings_right():
    assert 'text-align: center !important' in _rule('.hebrew-mode :is(h1, h2, h3).text-center')
    assert CSS.index('.hebrew-mode h2,') < CSS.index('.hebrew-mode :is(h1, h2, h3).text-center')


def test_with_no_anchor_the_joins_labs_start_block_has_the_whole_width():
    assert 'display: none' in _rule('.joins-lab-layout:has(.joins-lab-empty:not(.hidden)) > .joins-lab-anchor')
    page = (ROOT / 'web' / 'pages' / 'joins_lab.py').read_text(encoding='utf-8')
    for name in ('joins-lab-layout', 'joins-lab-anchor', 'joins-lab-empty'):
        assert re.search(r"classes\(\s*f?'[^']*\b" + name + r"(?![\w-])", page), name


def test_a_library_chip_brings_no_ground_of_its_own():
    """``ui.badge`` paints itself in the primary colour with !important, over the chip's class."""
    items = [{'sys_id': '990051225190205171', 'shelfmark': 'Ms. 412.2', 'title': '', 'library_code': 'JTS'}]
    drawn = _elements(lambda: shelfmark_picker.open_shelfmark_picker(ui.column(), items, lambda i: None, '412'))
    chip, = [e for e in drawn if isinstance(e, ui.badge)]
    assert 'gs-chip-primary' in chip.classes and not chip.props.get('color')


def test_no_page_puts_the_pale_green_under_the_themes_green_text():
    pale = re.compile(r'background(?:-color)?:\s*var\(--primary-100\);\s*color:\s*var\(--primary-700\)')
    found = [str(p.relative_to(ROOT)) for p in (ROOT / 'web').rglob('*.py') if pale.search(p.read_text(encoding='utf-8'))]
    assert not found, found
