"""Render-smoke: What's New since the reader's version, on the real pages (web/whats_new.py,
web/components/whats_new_sign.py, web/pages/whats_new.py, web/components/whats_new_tour.py).

* **The sign**: none on a first visit; the home page's line, the header's button and the dot for a
  returning reader; closing the line, opening /whats-new or a tour page ends them; /whats-new itself
  has none; a reader the server forgot gets them from the browser's copy.
* **/whats-new**: every release is in the page whatever ``since`` says, the newest open, each
  anchor on the content inside its ``<details>``; the cards; an unknown version falls back quietly.
* **The tour**: only a tour's address adds the script and the steps; the page it opens restores and
  saves nothing of the reader's; every stop whose control needs no data has it on the page.
* **Hebrew** says all of it in Hebrew.

The coming release's stops are shown here as 12.7.0's.
"""

from __future__ import annotations

import asyncio
import html
import json
import os
import re
import threading
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from unittest.mock import patch

import httpx
import pytest
from nicegui import Client, app, core
from nicegui.context import context as nicegui_context
from nicegui.storage import request_contextvar
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.testing.user_interaction import UserInteraction
from nicegui.ui_run import set_storage_secret

import version
from shared import whats_new_stops
from shared.whats_new_history import releases, version_key
from shared.whats_new_tour import NEXT_WEB, TOUR_STOPS, first_state
from tests.render_smoke import test_browse_page_count_render_smoke as browse_pages
from tests.render_smoke._bounded_run import run_user_driver
from tests.render_smoke.test_search_url_open_dispatch import _app as _search_app, _run as _run_app
from web import search_runs, whats_new
from web.components.whats_new_sign import GIVE_BACK_EVENT
from web.pages.browse_start import GUEST_RECENT_KEY
from web.whats_new import OLD_KEY, STATE_KEY

VERSION = '12.7.0'
#: The newest release's stops, whether or not the release has its number yet, as this version's.
STOPS = tuple(replace(stop, version=VERSION) if stop.version == NEXT_WEB or version_key(stop.version) > version_key(VERSION)
              else stop for stop in whats_new_stops.WEB)
READY = [stop for stop in STOPS if not stop.needs]


@pytest.fixture(autouse=True)
def _news(monkeypatch):
    """The site at 12.7.0, with the coming release's stops as its news, and none of the data."""
    monkeypatch.delenv(whats_new.rules.PREVIEW_ENV, raising=False)
    monkeypatch.setattr(whats_new_stops, 'WEB', STOPS)
    monkeypatch.setattr(version, 'APP_VERSION', VERSION)
    monkeypatch.setattr(whats_new, 'BEFORE_STATES', '12.6.0')
    for gate in whats_new.GATES:
        monkeypatch.setitem(whats_new.GATES, gate, lambda: False)


@asynccontextmanager
async def _user(lang: str):
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('whats-new-render-smoke-secret', {})
        async with AsyncExitStack() as stack:
            stack.enter_context(patch('web.main._resolve_ui_language', return_value=lang))
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                await stack.enter_async_context(core.app.router.lifespan_context(core.app))
                client = await stack.enter_async_context(httpx.AsyncClient(
                    transport=httpx.ASGITransport(core.app), base_url='http://test'))
                yield User(client)
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)


def _run(driver, *, lang='en'):
    saved_slots = list(nicegui_context.slot_stack)
    try:
        run_user_driver(lambda: _user(lang), driver)
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)


def _elements(user):
    with user._client:
        return list(user._client.elements.values())


def _classes(element):
    return set(getattr(element, '_classes', None) or [])


def _marked(user, mark):
    return [e for e in _elements(user) if mark in (getattr(e, '_markers', None) or [])]


def _with_class(user, name):
    return [e for e in _elements(user) if name in _classes(e)]


def _text(elements):
    said = []
    for element in elements:
        props = getattr(element, '_props', None) or {}
        said += [str(getattr(element, 'text', '') or ''), re.sub('<[^>]*>', ' ', str(props.get('innerHTML') or '')),
                 str(props.get('label') or ''), str(props.get('aria-label') or '')]
    return html.unescape(' '.join(said))


def _storage(user):
    with user._client:
        return app.storage.user


async def _return(user, remembered=None, path='/'):
    """Open *path* as a reader who was here before states were kept."""
    await user.open('/start')
    stored = _storage(user)
    stored.pop(STATE_KEY, None)
    if remembered:
        stored[OLD_KEY] = remembered
    await user.open(path)


def _sign(user):
    return bool(_marked(user, 'whats-new-line')), bool(_with_class(user, 'whats-new-dot')), bool(
        _marked(user, 'whats-new-button'))


ALL, BUTTON, NONE = (True, True, True), (False, False, True), (False, False, False)


# --- the sign ---------------------------------------------------------------------------

def test_a_first_visit_has_no_sign_on_any_page():
    seen = []

    async def driver(user):
        for path in ('/', '/start', '/'):
            await user.open(path)
            seen.append(_sign(user))

    _run(driver)
    assert seen == [NONE] * 3


@pytest.mark.parametrize('path, active', [('/', False), ('/help', False), ('/whats-new', True)])
def test_a_first_visit_finds_the_news_in_the_side_menu(path, active):
    """Under Help Center, on every page, with no sign that something waits."""
    seen = {}

    async def driver(user):
        await user.open(path)
        [row] = _marked(user, 'nav-whats-new')
        seen['row'] = (row.props.get('href'), row.props.get('aria-label'), 'active' in _classes(row))
        rows = [e.props.get('href') for e in _with_class(user, 'nav-item')]
        seen['above'] = rows[rows.index('/whats-new') - 1]
        seen['dots'] = _with_class(user, 'whats-new-dot')

    _run(driver)
    assert seen == {'row': ('/whats-new', "What's new", active), 'above': '/help', 'dots': []}


def test_a_returning_reader_has_the_line_the_button_and_the_dot():
    seen = {}

    async def driver(user):
        await _return(user)
        seen['sign'] = _sign(user)
        [line] = _marked(user, 'whats-new-line')
        inside = list(line.descendants())
        seen['line'] = _text(inside)
        seen['links'] = [e.props.get('href') for e in inside if e.props.get('href')]
        [button] = _marked(user, 'whats-new-button')
        seen['button'] = (button.props.get('href'), button.props.get('aria-label'), 'whats-new-btn-header' in _classes(button))
        seen['days'] = _storage(user)[STATE_KEY]['days']
        await user.open('/start')
        seen['elsewhere'] = _sign(user)

    _run(driver)
    assert seen['sign'] == ALL
    named = [stop.title[0] for stop in READY[:2]]
    assert all(title in seen['line'] for title in named) and f'and {sum(s.version == VERSION for s in READY) - 2} more' in seen['line']
    assert 'tour=' in seen['links'][0] and 'since=12.6.0' in seen['links'][0] and seen['links'][1] == '/whats-new'
    assert seen['button'] == ('/whats-new', "What's new, not opened yet", True)
    assert seen['days'] == 1
    assert seen['elsewhere'] == (False, True, True), 'the line is the home page\'s'


def test_closing_the_line_takes_the_line_and_the_dots_off_the_open_page():
    seen, scripts = [], []

    async def driver(user):
        await _return(user)
        user._client.run_javascript = scripts.append
        user.find(marker='whats-new-line-close').click()
        del user._client.run_javascript
        seen.append(_sign(user))
        [button] = _marked(user, 'whats-new-button')
        seen.append(button.props.get('aria-label'))
        await user.open('/')
        seen.append(_sign(user))

    _run(driver)
    assert seen == [BUTTON, "What's new", BUTTON]
    # The button that was pressed is gone by then: the focus moves, and the browser's copy is written.
    assert any('main-content' in script for script in scripts) and any(f'"{VERSION}"' in script for script in scripts)


@pytest.mark.parametrize('path', ['/whats-new', '/help?tour=shortcuts', '/help?tour=goto-box&since=9.0.0'])
def test_opening_the_news_ends_the_sign(path):
    seen = []

    async def driver(user):
        await _return(user)
        await user.open(path)
        await user.open('/')
        seen.append(_sign(user))

    _run(driver)
    assert seen == [BUTTON]


def test_the_page_itself_has_no_button_and_no_dot():
    seen = {}

    async def driver(user):
        await _return(user, path='/whats-new')
        seen['sign'] = _sign(user)
        [row] = _marked(user, 'nav-whats-new')
        seen['row'] = row.props.get('aria-label')

    _run(driver)
    assert seen == {'sign': NONE, 'row': "What's new"}


def test_the_browsers_copy_brings_the_sign_to_the_open_page():
    seen = []

    async def driver(user):
        await user.open('/')
        seen.append(_sign(user))
        with user._client:
            token = request_contextvar.set(user._client.request)
            try:
                from web.components.whats_new_sign import page_signs
                page_signs()._restore(first_state('12.1.0').to_dict())
            finally:
                request_contextvar.reset(token)
        seen.append(_sign(user))
        await user.open('/')
        seen.append(_sign(user))

    _run(driver)
    assert seen == [NONE, ALL, ALL]


def test_what_a_reader_opened_in_the_earlier_menu_is_not_news_again():
    seen = []

    async def driver(user):
        await _return(user, '11.6.0-very-short+12.0.0+12.3.0+12.7.0')
        seen.append(_sign(user))

    _run(driver)
    assert seen == [NONE]


def test_a_gated_change_is_never_named(monkeypatch):
    """With only a gated change as news and its data missing there is no sign; with the data, there is."""
    [gated] = [stop for stop in STOPS if stop.key == 'word-places']
    monkeypatch.setattr(whats_new_stops, 'WEB', (gated,))
    seen = []

    async def driver(user):
        await _return(user)
        seen.append((_sign(user), gated.title[0] in _text(_elements(user))))
        await user.open('/whats-new')
        seen.append(gated.title[0] in _text(_with_class(user, 'gs-home-tool-name')))
        monkeypatch.setitem(whats_new.GATES, gated.needs, lambda: True)
        await user.open('/')
        seen.append((_sign(user), gated.title[0] in _text(_elements(user))))

    _run(driver)
    assert seen == [(NONE, False), False, (ALL, True)], 'its data arriving is news'


# --- /whats-new ----------------------------------------------------------------------------

def _releases(user):
    """(version by its anchor, is-open) per release, in page order."""
    found = []
    for block in _with_class(user, 'gs-wn-release'):
        assert block.tag == 'details' and 'id' not in block.props
        [body] = [e for e in block.descendants() if 'gs-wn-body' in _classes(e)]
        found.append((body.props['id'], 'open' in block.props))
    return found


def _since_line(user):
    """The version and its two steps, as HTML."""
    [line] = [e.props['innerHTML'] for e in _elements(user) if 'gs-wn-since' in str(e.props.get('innerHTML'))]
    return line


@pytest.mark.parametrize('query, chosen', [
    ('', '12.6.0'), ('?since=12.4.0', '12.4.0'), ('?since=12.5.2', '12.5.1'), ('?since=9.0.0', '9.0.0'),
    ('?since=1.0.0', '9.0.0'), ('?since=99.0.0', '12.7.0'), ('?since=nonsense', '12.6.0'), ('?since=', '12.6.0'),
])
def test_every_release_is_in_the_page_whatever_the_version(query, chosen):
    seen = {}

    async def driver(user):
        await _return(user, path='/whats-new' + query)
        seen['releases'] = _releases(user)
        seen['line'] = _since_line(user)
        seen['nothing'] = _with_class(user, 'gs-wn-nothing')
        seen['cards'] = [e for e in _elements(user) if 'gs-wn-card' in _classes(e)]

    _run(driver)
    listed = [release['version'] for release in releases()]
    assert seen['releases'] == [(f'v{version}', version == listed[0]) for version in listed]
    assert f'<b>Since version {chosen} · ' in seen['line']
    assert bool(seen['nothing']) is (chosen == '12.7.0')
    assert seen['cards'], 'with nothing newer, the latest changes'


def test_earlier_and_later_are_links_a_step_away():
    """Each to the nearest version since which more, or less, is shown; the reader's own among them."""
    seen = {}

    async def driver(user):
        await _return(user, path='/whats-new')
        for path in ('/whats-new', '/whats-new?since=9.0.0'):
            await user.open(path)
            line = _since_line(user)
            seen[path] = (re.findall(r'<a class="gs-wn-step" rel="nofollow" href="([^"]+)" title="([^"]+)"', line),
                          re.findall(r'aria-disabled="true">([^<]+)<', line))

    _run(driver)
    versions = [release['version'] for release in releases()]
    earlier, _none = whats_new.rules.steps(READY, versions, '12.6.0', '12.6.0')
    assert seen['/whats-new'] == ([(f'/whats-new?since={earlier}', f'Earlier: Since version {earlier}')], ['Later\u00a0→'])
    _none, later = whats_new.rules.steps(READY, versions, '9.0.0', '12.6.0')
    assert seen['/whats-new?since=9.0.0'] == ([(f'/whats-new?since={later}', f'Later: Since version {later}')], ['←\u00a0Earlier'])


def test_a_reader_nothing_is_known_about_sees_the_newest_news():
    seen = {}

    async def driver(user):
        await user.open('/whats-new')                      # a first visit, as a crawler's
        seen['cards'] = [e for e in _elements(user) if 'gs-wn-card' in _classes(e)]
        seen['line'] = _since_line(user)

    _run(driver)
    assert seen['cards'] and 'Since version 12.6.0 · ' in seen['line']


def test_a_card_leads_to_its_place_and_the_tour_to_its_first_stop():
    seen = {}

    async def driver(user):
        await _return(user, path='/whats-new?since=9.0.0')
        links = [e.props for e in _elements(user) if 'tour=' in str(e.props.get('href'))]
        seen['links'] = [(props['href'], props.get('rel')) for props in links]
        seen['spoken'] = [props.get('aria-label') for props in links]
        seen['stretched'] = [_classes(e.parent_slot.parent) for e in _with_class(user, 'gs-home-tool-main')]

    _run(driver)
    assert {rel for _href, rel in seen['links']} == {'nofollow'}
    tour, *cards = [href for href, _rel in seen['links']]
    assert tour.endswith('&since=9.0.0')
    assert sorted(re.search('tour=([a-z-]+)', href)[1] for href in cards) == sorted(
        stop.key for stop in READY if stop.version != '9.0.0')
    assert all(href.endswith('&since=9.0.0&tour_all=1') for href in cards), 'the others are before and after it'
    # A link over the whole of its card, which so has to be a card that holds it: else it lies over the page.
    assert seen['stretched'] and all('gs-home-tool' in card for card in seen['stretched'])
    assert all(name.startswith('Show me: ') for name in seen['spoken'][1:])


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_main_item_is_over_the_cards_with_its_figures_and_its_line(lang, monkeypatch):
    """Where its data is served; the names of the two texts whole, each in its own direction."""
    monkeypatch.setitem(whats_new.GATES, 'readings', lambda: True)
    gains = whats_new.whats_new_gains
    monkeypatch.setattr(gains, 'COUNTS', {key: lambda: 40_000 for key in gains.COUNTS})
    monkeypatch.setattr(gains, 'HAS_PAGE', {key: lambda uid: True for key in gains.HAS_PAGE})
    [stop], of, seen = [stop for stop in STOPS if stop.main], 1 if lang == 'he' else 0, {}

    async def driver(user):
        await _return(user, path='/whats-new?since=12.4.0')
        [card] = _with_class(user, 'gs-wn-main')
        seen['order'] = [e.id for e in _elements(user) if e is card or 'gs-wn-card' in _classes(e)][0] == card.id
        [seen['html']] = [e.props['innerHTML'] for e in _elements(user) if 'gs-wn-figures' in str(e.props.get('innerHTML'))]
        seen['cards'] = len(_marked(user, f'whats-new-card-{stop.key}'))
        seen['shows'] = [e.props['href'] for e in _elements(user) if f'tour={stop.key}' in str(e.props.get('href'))]
        seen['stretched'] = [_classes(e.parent_slot.parent) for e in _with_class(user, 'gs-home-tool-main')]

    _run(driver, lang=lang)
    assert seen['order'] and seen['cards'] == 1 and seen['shows']
    assert all('gs-home-tool' in card for card in seen['stretched']), 'the main item covers nothing but itself'
    said = html.unescape(re.sub('<[^>]*>', '', seen['html']))
    main = stop.main
    for pair in (stop.text, main.more, main.example, main.meaning, *sum(main.figures, ()), *sum(main.notes, ())):
        assert pair[of] in said
    assert re.findall('<mark>(.*?)</mark>', seen['html']) == [
        piece for _name, line in main.lines for piece, differs in whats_new.rules.marked(line) if differs]
    assert '<bdi>MiDRASH-v0.8</bdi>' in seen['html'] and 'dir="rtl" lang="he"' in seen['html']
    for gain in main.gains:             # all that was improved, each with its number and its examples
        assert gain.title[of].format(count='40,000') in said and gain.text[of] in said, gain.key
    links = re.findall(r'<a rel="nofollow" href="([^"]+)"><span dir="auto">([^<]*)</span>', seen['html'])
    looks = [look for gain in main.gains for look in gain.looks]
    assert [html.unescape(label) for href, label in links if 'tour_look=' in href] == [look.label[of] for look in looks]
    assert all(f'tour={stop.key}' in href and 'since=12.4.0' in href for href, _l in links if 'tour_look=' in href)


# --- the tour ---------------------------------------------------------------------------------

def _head(user):
    return user._client._head_html + user._client._body_html


def test_only_a_tours_address_adds_the_script_and_the_steps(monkeypatch):
    seen = {}
    older = [replace(READY[-1], key=f'older-{at}') for at in range(whats_new.rules.TOUR_STOPS)]
    monkeypatch.setattr(whats_new_stops, 'WEB', (*READY, *older))
    alone = whats_new.stop_href(older[-1], '9.0.0')

    async def driver(user):
        await _return(user)
        for path in ('/', '/help', '/help?tour=nothing', '/whats-new', '/help?tour=shortcuts', alone):
            await user.open(path)
            head = _head(user)
            steps = re.search('id="gs-tour-data">(.*?)</script>', head, re.S)
            assert bool(steps) == ('whats_new_tour.js' in head) == ('.gs-tour-ring' in head), path
            seen[path] = json.loads(steps[1]) if steps else None

    _run(driver)
    one, tour = seen.pop('/help?tour=shortcuts'), seen.pop(alone)
    assert set(seen.values()) == {None}
    assert [step['key'] for step in one['steps']] == ['shortcuts'] and one['page'] == '/whats-new'
    assert one['steps'][0]['count'] == ''
    # Older than the first ones, it is not in that range's tour: shown alone.
    assert [step['key'] for step in tour['steps']] == [older[-1].key]


def test_a_tours_steps_are_the_same_whichever_stop_is_open():
    seen = []

    async def driver(user):
        await _return(user)
        for path in ('/catalog-browse?library=JTS&tour=identification-list', '/discoveries?tour=community-page'):
            await user.open(path + '&since=12.6.0')
            seen.append(json.loads(re.search('id="gs-tour-data">(.*?)</script>', _head(user), re.S)[1]))

    _run(driver)
    first, second = seen
    keys = [step['key'] for step in first['steps']]
    assert first['steps'] == second['steps'] and len(keys) <= TOUR_STOPS
    for data, key in ((first, 'identification-list'), (second, 'community-page')):
        assert data['steps'][data['index']]['key'] == key
    assert first['page'] == '/whats-new?since=12.6.0'


def test_the_joins_lab_is_noindex_in_a_tour_only():
    seen = []

    async def driver(user):
        for path in ('/joins-lab', '/joins-lab?tour=joins-three-ways'):
            await user.open(path)
            seen.append('content="noindex"' in _head(user))

    _run(driver)
    assert seen == [False, True]


#: On the page only with data or a result.
_NOT_HERE = {'result-badges', 'joins-three-ways'}


@pytest.mark.parametrize('stop', [stop for stop in READY if stop.key not in _NOT_HERE], ids=lambda stop: stop.key)
def test_the_control_is_on_the_page(stop):
    seen = []

    async def driver(user):
        await user.open(whats_new.stop_href(stop))
        seen.extend(e for e in _elements(user) if stop.key in str((getattr(e, '_props', None) or {}).get('data-tour', '')).split())

    _run(driver)
    assert seen, f'{stop.show} has no control marked {stop.key}'


_LEFT = {
    'browse_position': {'sys_id': '990000000010205171', 'page': 3},
    'search_last_run': {'query': 'theirs'}, 'search_history': [{'query': 'theirs'}],
    'joins_lab': {'anchor_sys_id': '990000000010205171'}, 'parallels_source_text': 'theirs',
}


@pytest.mark.parametrize('stop', [stop for stop in STOPS if stop.key in (
    'word-places', 'result-badges', 'joins-three-ways')], ids=lambda stop: stop.key)
def test_a_tour_page_neither_restores_nor_saves_what_the_reader_did(monkeypatch, stop):
    if stop.needs:
        monkeypatch.setitem(whats_new.GATES, stop.needs, lambda: True)
    seen = {}

    async def driver(user):
        await user.open('/start')
        _storage(user).update(json.loads(json.dumps(_LEFT)))
        before = {key: json.dumps(value) for key, value in dict(_storage(user)).items()}
        await user.open(whats_new.stop_href(stop))
        await user.should_see('Dicta Genizah Search')
        await asyncio.sleep(1.5)        # what the page saves once it is open, a search it ran included
        after = {key: json.dumps(value) for key, value in dict(_storage(user)).items()}
        seen['changed'] = {key for key in {*before, *after} if before.get(key) != after.get(key)}

    _run(driver)
    assert seen['changed'] <= {'current_page', STATE_KEY}, seen


class _HeldEngine:
    """A search that ends when it is let go."""

    def __init__(self):
        self.asked, self.go = threading.Event(), threading.Event()

    def parse_query_syntax(self, query, responsa_mode=False):
        return None, query

    def execute_search(self, *args, **kwargs):
        self.asked.set()
        self.go.wait(20)
        return []

    def words_occur(self, query):
        return False


def _the_reader_acts(user):
    """What the tour's script sends at the reader's first act on the page, or when the tour is closed."""
    [told] = [listener for listener in user._client.layout._event_listeners.values() if listener.type == GIVE_BACK_EVENT]
    with user._client:
        user._client.layout._handle_event({'listener_id': told.id, 'args': None})


def test_clearing_the_histories_on_a_tours_page_clears_them(monkeypatch):
    monkeypatch.setattr(whats_new_stops, 'WEB', (*STOPS, replace(READY[0], key='of-settings', show='/settings')))
    seen = {}

    async def driver(user):
        await user.open('/start')
        _storage(user).update({'search_history': [{'query': 'theirs'}], 'composition_history': [{'text': 'theirs'}]})
        await user.open('/settings?tour=of-settings')
        _the_reader_acts(user)
        user.find(marker='settings-clear-history').click()
        user.find('Clear History').click()
        await asyncio.sleep(0.2)
        seen.update({key: _storage(user).get(key) for key in ('search_history', 'composition_history')})

    _run(driver)
    assert seen == {'search_history': [], 'composition_history': []}


def test_a_readers_own_search_on_a_tours_page_is_kept():
    [stop] = [stop for stop in READY if stop.key == 'result-badges']
    seen = {}

    async def go():
        engine = _HeldEngine()
        engine.go.set()
        async with _search_app(engine) as user:
            await user.open('/start')
            await user.open(whats_new.stop_href(stop))
            assert await asyncio.to_thread(engine.asked.wait, 15)
            await asyncio.sleep(1)
            _the_reader_acts(user)
            engine.asked.clear()
            box = next(e for e in _elements(user) if 'data-gs-primary-search' in e.props)
            with user._client:
                box.value = 'שלום'
            button = next(e for e in _elements(user) if e.props.get('label') == 'Search' and 'px-8' in _classes(e))
            UserInteraction(user, {button}, None).click()
            assert await asyncio.to_thread(engine.asked.wait, 15)
            await asyncio.sleep(1)
            seen['history'] = [entry['query'] for entry in _storage(user).get('search_history', [])]

    search_runs.clear()
    try:
        _run_app(go)
    finally:
        search_runs.clear()
    assert seen['history'] == ['שלום']


_TOUR_ROW = {'sys_id': '990001394270205171', 'uid': '990001394270205171_1', 'raw_header': '990001394270205171',
             'snippet': '*a*', 'full_text': 'a', 'score': 1,
             'display': {'id': '990001394270205171', 'shelfmark': 'T-S TOUR', 'title': 'x', 'img': '1', 'source': ''}}


#: What a later search page would show as the reader's last search, and what it would filter it by.
_LAST_SEARCH = ('search_results', 'search_last_run', 'search_query', 'search_history', 'search_snapshot_schema_version',
                'search_printed_filter', 'search_pgp_filter', 'search_scholarly_filter', 'search_matched_in_filter',
                'search_library_filter', 'domain_exclusions', 'search_exclusion_sources')


@pytest.mark.parametrize('back', [False, True])
def test_filtering_the_rows_a_tour_found_does_not_make_them_the_readers_last_search(back):
    """On the tour's page, and on an ordinary page that Back brought to the search while it still ran."""
    [stop] = [stop for stop in READY if stop.key == 'result-badges']
    seen = {}

    async def go():
        engine = _HeldEngine()
        held = engine.execute_search
        engine.execute_search = lambda *args, **kwargs: held() or [json.loads(json.dumps(_TOUR_ROW))]
        if not back:
            engine.go.set()
        async with _search_app(engine) as user:
            await user.open('/start')
            _storage(user).update(json.loads(json.dumps(_LEFT)))
            _storage(user)['search_library_filter'] = {'mode': 'hide', 'codes': ['JTS']}
            before = {key: json.dumps(_storage(user).get(key)) for key in _LAST_SEARCH}
            await user.open(whats_new.stop_href(stop))
            if back:
                assert await asyncio.to_thread(engine.asked.wait, 15)
                [run] = search_runs._runs.values()
                await user.open(f'{stop.show}&run={run.stamp}')
                engine.go.set()
            await asyncio.sleep(2)
            if not back:
                # The export files are another request's: the reader's own rows till they act, then the page's.
                exported = [(_storage(user).get('export_search_payload') or {}).get('query')]
                _the_reader_acts(user)
                assert [*exported, _storage(user)['export_search_payload']['query']] == [None, 'כדת משה וישראל']
            resets = [e for e in _elements(user) if 'Reset' in str(e.props.get('label') or getattr(e, 'text', '') or '')
                      and e._event_listeners]
            for reset in resets:
                UserInteraction(user, {reset}, None).click()
            await asyncio.sleep(0.5)
            seen['resets'] = len(resets)
            seen['changed'] = [key for key in _LAST_SEARCH if json.dumps(_storage(user).get(key)) != before[key]]
            [run] = search_runs._runs.values()
            seen['kept'] = [row['display']['shelfmark'] for row in run.snapshot['results']]

    search_runs.clear()
    try:
        _run_app(go)
    finally:
        search_runs.clear()
    assert seen['resets'] and seen['kept'] == ['T-S TOUR']
    assert seen['changed'] == []


@pytest.mark.parametrize('key, address, find, kept', [
    ('search_query', '/search?tour=hebrew-keyboard', lambda e: 'data-gs-primary-search' in e.props, 'theirs'),
    ('search_gap', '/search?tour=hebrew-keyboard', lambda e: 'label="Gap"' in str(e.props) or e.props.get('label') == 'Gap', 4),
    ('parallels_source_text', '/parallels?tour=passage-length', lambda e: e.props.get('rows') == '8', 'theirs')])
def test_a_box_a_tours_page_drew_empty_saves_only_what_the_reader_writes(monkeypatch, key, address, find, kept):
    """A press in it and out of it is an act, and the box saves when it is left: the reader's own text,
    which the page does not show, would be gone."""
    monkeypatch.setitem(whats_new.GATES, 'passage', lambda: True)
    seen = []

    async def driver(user):
        await user.open('/start')
        _storage(user)[key] = kept
        await user.open(address)
        box = next(e for e in _elements(user) if find(e))
        assert not box.value
        await asyncio.sleep(0.5)
        _the_reader_acts(user)
        wrote = 2 if isinstance(kept, int) else 'שלום'
        for value in (box.value, wrote, box.value):
            with user._client:
                box.value = value
            UserInteraction(user, {box}, None).trigger('blur')
            await asyncio.sleep(0.1)
            seen.append(_storage(user).get(key))

    _run(driver)
    assert seen == [kept, *((2, 0) if isinstance(kept, int) else ('שלום', ''))]


def test_a_manuscript_a_tours_page_is_still_opening_is_not_the_readers_and_the_page_they_turn_to_is(monkeypatch):
    [stop] = [stop for stop in STOPS if stop.key == 'word-places']
    monkeypatch.setitem(whats_new.GATES, stop.needs, lambda: True)
    sent, seen = [], {}
    run_javascript = Client.run_javascript
    monkeypatch.setattr(Client, 'run_javascript', lambda self, code, **more: (
        sent.append(code), run_javascript(self, code, **more))[1])
    page, acted = browse_pages._page, threading.Event()
    monkeypatch.setattr(browse_pages, '_page', lambda *args: (acted.wait(10), page(*args))[1])

    async def driver(user):
        for path in (stop.show, whats_new.stop_href(stop)):
            acted.clear()
            await user.open('/start')
            _storage(user)['browse_position'] = dict(_LEFT['browse_position'])
            sent.clear()
            await user.open(path)
            if 'tour=' in path:
                _the_reader_acts(user)
            acted.set()
            await browse_pages._wait_until(lambda: '/ 4' in browse_pages._labels(user))
            await asyncio.sleep(0.5)
            seen[path == stop.show] = (_storage(user)['browse_position']['sys_id'],
                                       any(GUEST_RECENT_KEY in code and 'setItem' in code for code in sent))
        browse_pages._click(user, browse_pages._next(user))
        await browse_pages._wait_until(lambda: _storage(user)['browse_position'].get('p_num') == 2)
        seen['turned'] = _storage(user)['browse_position']['sys_id']

    browse_pages._run([4], driver)
    assert seen == {True: (browse_pages.SID, True), False: (_LEFT['browse_position']['sys_id'], False),
                    'turned': browse_pages.SID}


def test_a_fragment_a_tours_page_is_still_opening_is_not_the_readers_when_they_act():
    [stop] = [stop for stop in READY if stop.key == 'joins-three-ways']
    seen = {}

    async def driver(user):
        await user.open('/start')
        _storage(user).update(json.loads(json.dumps(_LEFT)))
        before = {name: json.dumps(value) for name, value in dict(_storage(user)).items()}
        await user.open(whats_new.stop_href(stop))
        _the_reader_acts(user)
        await asyncio.sleep(2)
        after = {name: json.dumps(value) for name, value in dict(_storage(user)).items()}
        seen['changed'] = {name for name in {*before, *after} if before.get(name) != after.get(name)}

    _run(driver)
    assert seen['changed'] <= {'whats_new', 'current_page'}


def test_a_list_a_tours_page_is_still_reading_is_not_the_readers_when_they_act(monkeypatch):
    [stop] = [stop for stop in READY if stop.key == 'manuscript-features']
    sent, seen = [], []
    run_javascript = Client.run_javascript
    monkeypatch.setattr(Client, 'run_javascript', lambda self, code, **more: (
        sent.append(code), run_javascript(self, code, **more))[1])

    async def driver(user):
        for path in (stop.show, whats_new.stop_href(stop)):
            sent.clear()
            await user.open(path)
            if 'tour=' in path:
                _the_reader_acts(user)
            await asyncio.sleep(2)
            [address] = [code for code in sent if 'history.replaceState' in code and '/catalog-browse' in code]
            seen.append('Storage' in address)

    _run(driver)
    assert seen == [True, False]


def _still_theirs(user):
    stored = dict(_storage(user))
    return {key for key in ('search_history', 'search_last_run') if stored.get(key) == _LEFT[key]}


@pytest.mark.parametrize('of_the_tour', [True, False])
def test_a_search_the_tour_started_is_never_the_readers_even_once_the_tour_is_closed(of_the_tour):
    [stop] = [stop for stop in READY if stop.key == 'result-badges']
    seen = {}

    async def go():
        engine = _HeldEngine()
        async with _search_app(engine) as user:
            await user.open('/start')
            _storage(user).update(json.loads(json.dumps(_LEFT)))
            await user.open(whats_new.stop_href(stop) if of_the_tour else stop.show)
            try:
                assert await asyncio.to_thread(engine.asked.wait, 15)
                if of_the_tour:
                    _the_reader_acts(user)
            finally:
                engine.go.set()
            await asyncio.sleep(1.5)
            [run] = search_runs._runs.values()
            assert run.done, 'kept for Back, and its job let go'
            seen['after'] = _still_theirs(user)
            # Back to it from a result: an ordinary page now, at the run's address.
            await user.open(f'{stop.show}&run={run.stamp}')
            await asyncio.sleep(1)
            seen['back'] = _still_theirs(user)

    search_runs.clear()
    try:
        _run_app(go)
    finally:
        search_runs.clear()
    kept = {'search_history', 'search_last_run'} if of_the_tour else set()
    assert seen == {'after': kept, 'back': kept}


# --- Hebrew ---------------------------------------------------------------------------------------

def test_the_news_is_hebrew_in_the_hebrew_site():
    seen = {}

    async def driver(user):
        await _return(user)
        [line] = _marked(user, 'whats-new-line')
        seen['line'] = _text(line.descendants())
        await user.open('/whats-new?since=9.0.0')
        cards = _with_class(user, 'gs-wn-card')
        seen['cards'] = _text(e for card in cards for e in card.descendants())
        seen['since'] = re.sub('<[^>]*>', ' ', _since_line(user))
        await user.open('/help?tour=shortcuts')
        data = json.loads(re.search('id="gs-tour-data">(.*?)</script>', _head(user), re.S)[1])
        step = data['steps'][0]
        seen['tour'] = ' '.join([*data['words'].values(), data['more'], step['title'], step['text'], step['name'],
                                 step['area'], step['missing']])

    _run(driver, lang='he')
    for part, words in seen.items():
        assert re.search('[א-ת]', words), part
        left = set(re.findall('[A-Za-z]{2,}', words)) - {'close', 'PGP', 'AI', 'FGP'}
        assert not left, (part, left)
