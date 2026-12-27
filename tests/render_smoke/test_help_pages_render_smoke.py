# -*- coding: utf-8 -*-
"""The Help Center as the site draws it: the list of topics and its box, a page for each topic, all on one page,
and only what this site has (each text waits for its own switch)."""
from __future__ import annotations

import os
import re
from contextlib import ExitStack, asynccontextmanager
from unittest.mock import AsyncMock, patch

import httpx
import pytest

import web.main  # noqa: F401  -- registers the pages on core.app
from nicegui import core, ui
from nicegui.context import context as nicegui_context
from nicegui.elements.markdown import Markdown
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret

from shared import help_source
from tests.render_smoke._bounded_run import run_bounded
from web.components.typography import SemanticHeading
from web.pages import help as help_pages

pytestmark = pytest.mark.render_smoke

ALL_ON = dict.fromkeys(help_source.SWITCHES, True)
BLAU_AND_LANE = {'blau': True, 'friedman': False, 'lane': True}


@asynccontextmanager
async def _site(lang: str, on: dict, dictionaries: dict):
    saved = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('help-pages-render-smoke-secret', {})
        with ExitStack() as stack:
            for patched in (
                    patch('web.pages.help._on', side_effect=lambda name: on.get(name, False)),
                    patch('web.pages.help._catalog_served', return_value=on.get('catalog', False)),
                    patch('web.keyboard_shortcuts.served_dictionaries', return_value=dictionaries),
                    patch('web.main.discovery_methods_noindex', return_value=False),
                    patch('web.main.get_all_band_precision', new=AsyncMock(return_value={})),
                    patch('web.main.get_band_claim_counts', new=AsyncMock(return_value={})),
                    patch('web.main._resolve_ui_language', return_value=lang)):
                stack.enter_context(patched)
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                async with core.app.router.lifespan_context(core.app):
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(core.app),
                                                 base_url='http://test') as client:
                        yield User(client)
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved)


def _on_the_web(topic, section=None) -> bool:
    return all(head.app in ('', 'web') for head in (topic, section) if head)


def _run(lang, driver, on=None, dictionaries=BLAU_AND_LANE):
    saved = list(nicegui_context.slot_stack)

    async def invoke():
        async with _site(lang, ALL_ON if on is None else on, dictionaries) as user:
            await driver(user)
    try:
        run_bounded(invoke())
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved)


def _page(user) -> list:
    """What stands in the page itself, without the header and the side menu."""
    with user._client:
        root = next(e for e in user._client.elements.values() if 'help-page' in e._classes)
        return [root, *root.descendants()]


def _hrefs(elements) -> list:
    return [str(e._props['href']) for e in elements if e._props.get('href')]


def _sections(elements) -> set:
    """The names an address can lead to on this page."""
    named = {str(e._props.get(key, '')) for e in elements for key in ('id', 'name')}
    return {name[5:] for name in named if name.startswith('help-')}


def _headings(elements, level='') -> list:
    return [e.content for e in elements if isinstance(e, SemanticHeading) and f'<h{level}' in e.content]


def _shown(lang, path, on=None, dictionaries=BLAU_AND_LANE) -> dict:
    found = {}

    async def driver(user):
        await user.open(path)
        elements = _page(user)
        found.update(sections=_sections(elements), hrefs=_hrefs(elements), headings=_headings(elements),
                     text='\n'.join(e.content for e in elements if isinstance(e, Markdown)),
                     extras=[e.extras for e in elements if isinstance(e, Markdown)])
    _run(lang, driver, on, dictionaries)
    return found


@pytest.mark.parametrize('lang', help_source.LANGUAGES)
def test_the_list_of_topics_leads_to_every_topic_and_section(lang):
    shown = _shown(lang, '/help')
    suffix = '?lang=he' if lang == 'he' else ''
    links = {href.replace(suffix, '') if suffix else href for href in shown['hrefs']}
    for topic in help_source.source():
        if not _on_the_web(topic):
            assert f'/help/{topic.name}' not in links
            continue
        assert f'/help/{topic.name}' in links, topic.name
    assert {'/whats-new', '/help/all'} <= links
    assert any(href.startswith('/help/search') and '#help-regex' in href for href in shown['hrefs'])


@pytest.mark.parametrize('lang', help_source.LANGUAGES)
def test_the_box_finds_a_section_and_gives_the_topics_back(lang):
    word = {'en': 'shelfmark', 'he': 'מדף'}[lang]

    async def driver(user):
        await user.open('/help')
        elements = _page(user)
        box = next(e for e in elements if isinstance(e, ui.input))
        found = next(e for e in elements if 'help-found' in e._markers)
        topics = next(e for e in elements if 'help-topics' in e._classes)
        with user._client:
            box.value = word
            hits = _hrefs(found.descendants())
            assert hits and all(href.startswith('/help/') for href in hits)
            assert not topics.visible
            box.value = 'qqqq'
            assert not _hrefs(found.descendants())
            box.value = ''
            assert topics.visible and not list(found.descendants())
    _run(lang, driver)


@pytest.mark.parametrize('lang', help_source.LANGUAGES)
def test_the_box_finds_what_the_site_draws_itself(lang):
    """Two sections have no text in the source: their words are those their pages show."""
    asked = {'en': {'novelty': 'confidence', 'adjudicated': 'computed-identifications',
                    'misattributed': 'computed-identifications'},
             'he': {'החידוש': 'confidence', 'הוכרע': 'computed-identifications',
                    'משויך בטעות': 'computed-identifications'}}[lang]

    async def driver(user):
        await user.open('/help')
        elements = _page(user)
        box = next(e for e in elements if isinstance(e, ui.input))
        found = next(e for e in elements if 'help-found' in e._markers)
        with user._client:
            for words, section in asked.items():
                box.value = words
                inside = list(found.descendants())
                assert any(href.endswith(f'#help-{section}') for href in _hrefs(inside)), words
                shown = ' '.join(e.text for e in inside if isinstance(e, ui.label))
                assert not any('discovery-' in name for e in inside for name in e._classes), 'the drawing was taken away'
                assert list(asked)[-1] not in shown, 'that sentence is not quoted without its context'
    _run(lang, driver)


@pytest.mark.parametrize('lang', help_source.LANGUAGES)
def test_every_topic_has_its_page_and_all_of_them_are_on_one(lang):
    topics = [t for t in help_source.source() if _on_the_web(t)]

    async def driver(user):
        seen = set()
        for topic in topics:
            await user.open(f'/help/{topic.name}')
            elements = _page(user)
            assert any(f'>{topic.title[lang]}</h1>' in h for h in _headings(elements, 1)), topic.name
            here = {n for s in topic.sections if _on_the_web(topic, s) for n in (s.name, *s.also)}
            assert here <= _sections(elements), topic.name
            contents = [href for href in _hrefs(elements) if href.startswith('#help-')]
            assert sum(_on_the_web(topic, s) for s in topic.sections) == 1 or contents, topic.name
            assert {href[6:] for href in contents} <= _sections(elements), topic.name
            seen |= here
        await user.open('/help/all')
        assert seen <= _sections(_page(user))
    _run(lang, driver)


@pytest.mark.parametrize('path', ['/help/catalog', '/help/all'])
def test_what_a_site_does_not_have_is_not_told_of(path):
    on, off = _shown('en', path), _shown('en', path, on={}, dictionaries=dict.fromkeys(BLAU_AND_LANE, False))
    waits = {n for t in help_source.source() for s in t.sections if _on_the_web(t, s)
             and (t.when or s.when) for n in (s.name, *s.also)}
    assert waits & on['sections'], 'the page has something that waits for a switch'
    assert not waits & off['sections']
    assert off['sections'], 'and something that does not'


@pytest.mark.parametrize('lang', help_source.LANGUAGES)
def test_the_dictionaries_are_told_of_as_they_are_served(lang):
    from web.keyboard_shortcuts import expression_dictionaries
    bullets = help_pages.dictionary_bullets(lang, BLAU_AND_LANE, expression_dictionaries())
    assert bullets.strip() in _shown(lang, '/help/reading')['text']
    assert bullets.strip() not in _shown(lang, '/help/reading', dictionaries=dict.fromkeys(BLAU_AND_LANE, False))['text']


def test_a_list_under_a_line_is_read_as_a_list():
    import markdown2
    extras = _shown('en', '/help/all')['extras']
    assert len(extras) > 20 and all('cuddled-lists' in x for x in extras)
    assert '<li>' in markdown2.markdown('**Features:**\n- one\n- two\n', extras=extras[0])


@pytest.mark.parametrize('lang', help_source.LANGUAGES)
def test_a_picture_opens_in_a_window_of_its_own_and_the_site_has_it(lang):
    async def driver(user):
        await user.open('/help/search')
        [text] = [e for e in _page(user) if f'web-result-{lang}.jpg' in str(e.props.get('innerHTML', ''))]
        found = re.search(r'<a href="([^"]+)" target="_blank"><img src="([^"]+)" alt="[^"]+" width="\d+" height="\d+"', text.props['innerHTML'])
        assert found and found.group(1) == found.group(2)
        assert not text.props['sanitize'], 'the browser would drop the link\'s target'
        given = await user.http_client.get(found.group(1))
        assert given.status_code == 200 and given.headers['content-type'] == 'image/jpeg'
    _run(lang, driver)


def test_a_sections_name_as_an_address_goes_to_its_topic():
    async def driver(user):
        for path, target in (('/help/puzzle', '/help/joins#help-puzzle'), ('/help/no-such-thing', '/help')):
            response = await user.http_client.get(path, follow_redirects=False)
            assert response.status_code == 307 and response.headers['location'] == target, path
    _run('en', driver)
