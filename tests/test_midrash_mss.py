# -*- coding: utf-8 -*-
"""Links to MiDRASH's Hebrew Manuscripts Search (shared/midrash_mss.py, web/components/midrash_link.py).

First the addresses, read back the way the site's own page reads them (``URLSearchParams`` over
the fragment); then the real /, /search and /parallels pages in the NiceGUI User simulation of
tests/test_web_variant_settings_per_visitor.py (no browser, no index, no network: nothing here,
or in the code, ever calls the site).
"""
from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from urllib.parse import parse_qs, urlsplit

import pytest

from shared import midrash_mss
from shared.genizah_translations import TRANSLATIONS
from shared.search_box_input import TEXT_MODES
from web.components import midrash_link
from web.translations import tr, using_language

WORD = 'שלום'


def _fragment(url):
    """The fragment as the site's page reads it: ``new URLSearchParams(location.hash.slice(1))``."""
    return parse_qs(urlsplit(url).fragment, keep_blank_values=True)


# --- the addresses ---------------------------------------------------------------------------

def test_an_exact_search_is_the_address_the_site_itself_writes():
    """The address the site itself writes for this search (its own share link)."""
    assert midrash_mss.search_address('מלך מחיה כל', 'exact') == (
        'https://mssearch.midrash.eu/#q=%D7%9E%D7%9C%D7%9A+%D7%9E%D7%97%D7%99%D7%94+%D7%9B%D7%9C&m=exact')


@pytest.mark.parametrize('mode,preset', [
    ('exact', 'exact'), ('literal', 'exact'),
    ('variants', 'tolerant'), ('variants_extended', 'broad'), ('variants_maximum', 'broad'),
    ('fuzzy', 'fuzzy'),
])
def test_each_text_mode_becomes_the_sites_nearest_mode(mode, preset):
    url = midrash_mss.search_address(f'  {WORD}   עולם ', mode)
    assert _fragment(url) == {'q': [f'{WORD} עולם'], 'm': [preset]}


def test_only_modes_the_site_has_are_written():
    """The site reads an unknown ``m=`` as ``broad`` without a word: a misspelt one would
    quietly change the search."""
    assert set(midrash_mss.PRESETS.values()) <= midrash_mss.SITE_PRESETS
    assert midrash_mss.SITE_PRESETS == {'exact', 'tolerant', 'broad', 'fuzzy'}


def test_the_addresses_are_the_ones_the_site_writes_for_each_of_its_modes():
    """The site's own links for one query in Exact, Tolerant and Flexible."""
    q = '#q=%D7%90%D7%9E%D7%95%D7%A8+%D7%90%D7%9E%D7%A8%D7%AA%D7%99'
    for mode, m in (('exact', 'exact'), ('variants', 'tolerant'), ('variants_maximum', 'broad')):
        assert midrash_mss.search_address('אמור אמרתי', mode) == f'https://mssearch.midrash.eu/{q}&m={m}'


def test_every_text_mode_of_the_search_page_has_a_counterpart():
    assert set(TEXT_MODES) <= set(midrash_mss.PRESETS)


@pytest.mark.parametrize('mode', ['responsa', 'Regex', 'Title', 'Shelfmark', 'Catalog', 'pgp_tags', None, ''])
def test_a_mode_whose_query_does_not_carry_over_gets_no_address(mode):
    assert midrash_mss.search_address(WORD, mode) is None


@pytest.mark.parametrize('query', ['', '   ', None, 'Maimonides', 'T-S 12.123', '123', 'é ü'])
def test_a_query_without_a_hebrew_letter_gets_no_address(query):
    """The site searches Hebrew letters only: such a query would open an empty search there."""
    assert midrash_mss.search_address(query, 'exact') is None


def test_a_line_position_goes_as_the_word_alone():
    assert _fragment(midrash_mss.search_address('L1:שלום L3:עליכם', 'exact'))['q'] == ['שלום עליכם']


@pytest.mark.parametrize('query,gap,between', [
    ('אמור אמרתי', 0, None), ('אמור אמרתי', 2, ['2']), ('אמור אמרתי', 7, ['3']),
    ('מלך מחיה כל', 1, ['2']),   # here between each two words; there in all
    ('אמור', 3, None), ('אמור אמרתי', 'x', None), ('אמור אמרתי', None, None),
])
def test_the_gap_goes_as_the_sites_words_between(query, gap, between):
    assert _fragment(midrash_mss.search_address(query, 'exact', gap=gap)).get('between') == between


def test_excluded_words_go_as_the_sites_without_the_words_on_the_page():
    words = ['abc'] + [f'מלה{n}' for n in range(12)]
    fragment = _fragment(midrash_mss.search_address(WORD, 'exact', without=words))
    assert fragment['without'] == [' '.join(f'מלה{n}' for n in range(10))]
    assert fragment['without_in'] == ['page']
    assert 'without' not in _fragment(midrash_mss.search_address(WORD, 'exact', without=['abc']))


@pytest.mark.parametrize('mode,pairs,preset', [
    ('variants', 30, 'tolerant'), ('variants', 69, 'tolerant'), ('variants', 70, 'broad'),
    ('variants', 150, 'broad'), ('variants', None, 'tolerant'),
    ('variants_maximum', 30, 'tolerant'),   # the pair count is what ran
    ('fuzzy', 150, 'fuzzy'), ('exact', 150, 'exact'),
])
def test_a_variants_search_goes_by_its_level_as_the_slider_set_it(mode, pairs, preset):
    """With the level slider every level runs as page mode 'variants'."""
    assert midrash_mss.preset_for(mode, pairs) == preset


def test_a_searchs_record_becomes_its_offer():
    run = {'query': 'אמור אמרתי', 'page_mode': 'variants', 'mode': 'variants', 'gap': 1,
           'exclude_words': ['שלום'], 'variant_settings': {'variant_pairs_count': 150}}
    offer = midrash_mss.run_offer(run, 'he')
    assert offer.preset == 'broad'
    assert offer.url == midrash_mss.search_address('אמור אמרתי', 'variants', 'he', gap=1,
                                                   without=['שלום'], pairs_count=150)
    assert _fragment(offer.url) == {'q': ['אמור אמרתי'], 'm': ['broad'], 'between': ['1'],
                                    'without': ['שלום'], 'without_in': ['page']}


@pytest.mark.parametrize('run', [
    None, 'text', {}, {'query': WORD, 'page_mode': 'Regex'}, {'query': WORD, 'page_mode': 'responsa'},
    {'query': 'Maimonides', 'page_mode': 'exact'}, {'query': ['list'], 'page_mode': 'exact'},
])
def test_a_search_with_no_counterpart_gets_no_offer(run):
    assert midrash_mss.run_offer(run) is None


def test_a_passage_length_query_goes_to_find_parallels():
    """As this site offers Parallels Search for one: as a phrase there it would have to stand
    word for word."""
    passage = 'ויאמר משה אל העם זכור את היום הזה אשר יצאתם'
    offer = midrash_mss.run_offer({'query': f'  {passage} ', 'page_mode': 'exact', 'gap': 2})
    assert offer == (midrash_mss.parallels_address(passage), None)
    seven = ' '.join(passage.split()[:7])
    assert midrash_mss.run_offer({'query': seven, 'page_mode': 'exact'}).preset == 'exact'
    # Eight words, too few letters for Find parallels (15): the words, as a search.
    assert midrash_mss.run_offer({'query': 'א ב ג ד ה ו ז ח', 'page_mode': 'exact'}).preset == 'exact'


def test_the_language_is_the_readers_and_comes_before_the_fragment():
    url = midrash_mss.search_address(WORD, 'fuzzy', 'he')
    parts = urlsplit(url)
    assert (parts.scheme, parts.netloc, parts.path) == ('https', 'mssearch.midrash.eu', '/')
    assert parse_qs(parts.query) == {'lang': ['he']}
    assert _fragment(url) == {'q': [WORD], 'm': ['fuzzy']}
    # English is the site's own default, and it keeps a ?lang= as the reader's choice there: an
    # English page asks for nothing, so a reader of the site in Hebrew stays in Hebrew there.
    assert midrash_mss.home_address('he') == 'https://mssearch.midrash.eu/?lang=he'
    assert midrash_mss.home_address('en') == midrash_mss.home_address('fr') == midrash_mss.SITE_URL
    assert '?' not in midrash_mss.search_address(WORD, 'exact', 'en')


def test_the_parallels_page_takes_the_text_with_its_lines():
    url = midrash_mss.parallels_address('  ויאמר משה  \n\n   אל העם \n', 'he')
    assert urlsplit(url).query == 'lang=he'
    assert urlsplit(url).fragment.startswith('parallels&text=')
    assert _fragment(url) == {'parallels': [''], 'text': ['ויאמר משה\nאל העם']}


@pytest.mark.parametrize('text', [None, '', ' \n '])
def test_without_a_text_the_parallels_page_opens_empty(text):
    assert midrash_mss.parallels_address(text) == 'https://mssearch.midrash.eu/#parallels'


@pytest.mark.parametrize('box', [
    'tagName: "TEXTAREA", value: TEXT',                                  # NiceGUI 3: the id is the textarea's
    'tagName: "LABEL", querySelector: () => ({tagName: "TEXTAREA", value: TEXT})',  # a wrapper holding one
])
def test_the_browser_fills_in_the_text_as_the_server_would(box):
    """PARALLELS_JS's text rule (run by node) gives what parallels_address gives."""
    node = shutil.which('node')
    if node is None:
        pytest.skip('node is not installed')
    text = '  ויאמר משה  \r\n\n   אל העם (א) & ? # \n'
    script = (
        f'const TEXT = {json.dumps(text)};'
        'const elements = {1: {href: "https://mssearch.midrash.eu/?lang=he#parallels"},'
        f' 2: {{{box}}}}};'
        'const getHtmlElement = id => elements[id];'
        f'{midrash_link.PARALLELS_JS.format(link=1, box=2)}'
        'process.stdout.write(elements[1].href);')
    href = subprocess.run([node, '-e', script], capture_output=True, text=True, check=True).stdout
    assert href == midrash_mss.parallels_address(text, 'he')


def test_a_left_or_middle_click_is_counted_and_a_right_click_is_not():
    """``auxclick`` fires for the right button too, which opens a menu and goes nowhere."""
    node = shutil.which('node')
    if node is None:
        pytest.skip('node is not installed')
    handler = f'(e) => {{ {midrash_link._count_js("home")} }}'
    script = (
        'const seen = []; const window = {posthog: 1};'
        'const posthog = {capture: (name, props) => seen.push(props.where)};'
        f'const handler = {handler};'
        'for (const e of [{type: "click", button: 0}, {type: "auxclick", button: 1},'
        ' {type: "auxclick", button: 2}]) handler(e);'
        'process.stdout.write(JSON.stringify(seen));')
    out = subprocess.run([node, '-e', script], capture_output=True, text=True, check=True).stdout
    assert json.loads(out) == ['home', 'home']


def test_the_x_is_counted_then_sent_to_the_server():
    """The X's click counts in the browser, then asks the server to hide the notes."""
    node = shutil.which('node')
    if node is None:
        pytest.skip('node is not installed')
    script = (
        'const seen = []; const window = {posthog: 1};'
        'const posthog = {capture: (name, props) => seen.push([name, props.site, props.where])};'
        'const emit = (...args) => seen.push(["emit", args.length]);'
        f'({midrash_link._hide_js("home")})();'
        'process.stdout.write(JSON.stringify(seen));')
    out = subprocess.run([node, '-e', script], capture_output=True, text=True, check=True).stdout
    assert json.loads(out) == [[midrash_link.HIDE_EVENT, 'midrash_mss', 'home'], ['emit', 0]]


def test_both_events_lose_the_page_address_query_in_posthog():
    """PostHog adds the page's address to every event, and on /search it holds the query: both
    events are among the scrubber's query-free ones (tests/test_posthog_scrub.py runs it)."""
    import re
    from pathlib import Path
    js = (Path(__file__).resolve().parents[1] / 'web' / 'static' / 'js' / 'posthog_scrub.js').read_text(
        encoding='utf-8')
    registry = re.search(r'QUERY_FREE_EVENTS = \{(.*?)\};', js, re.S).group(1)
    for event in (midrash_link.EVENT, midrash_link.HIDE_EVENT):
        assert re.search(rf'\b{event}: true\b', registry), event


def test_once_search_within_narrows_the_search_the_note_offers_none():
    """The last run is then the last step's alone; its words are not the search on screen."""
    from types import SimpleNamespace
    run = {'query': WORD, 'page_mode': 'exact'}
    for chain, offered in ((None, run), ([], run), (['first'], run), (['first', 'within'], None)):
        assert midrash_link.run_on_screen(SimpleNamespace(last_run=run, refinement_chain=chain)) is offered


# --- the switch ------------------------------------------------------------------------------

@pytest.mark.parametrize('value,on', [(None, True), ('1', True), ('true', True), ('On', True),
                                      ('0', False), ('false', False), ('off', False), ('', False)])
def test_the_switch(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv(midrash_mss.FLAG, raising=False)
    else:
        monkeypatch.setenv(midrash_mss.FLAG, value)
    assert midrash_mss.links_enabled() is on
    assert (midrash_link.search_offer_for({'query': WORD, 'page_mode': 'exact'}) is not None) is on


def test_switched_off_nothing_is_drawn(monkeypatch):
    monkeypatch.setenv(midrash_mss.FLAG, '0')
    assert midrash_link.search_offer({'query': WORD, 'page_mode': 'exact'}, where='search_results') is None
    assert midrash_link.idle_line() is None
    assert midrash_link.parallels_link(object()) is None
    assert midrash_link.home_line() is None


# --- the words -------------------------------------------------------------------------------

def test_every_string_has_its_hebrew_with_its_placeholders():
    for key in midrash_link.STRINGS:
        hebrew = TRANSLATIONS.get(key)
        assert hebrew and hebrew != key, key
        assert ('{manuscripts}' in hebrew) == ('{manuscripts}' in key), key


def test_the_hebrew_link_reads_as_one_phrase():
    with using_language('he'):
        text = tr('Search these words in {manuscripts}').format(manuscripts=midrash_link.manuscripts())
        assert text == 'חפשו את המילים האלה בכתבי יד שלמים מפריז, מהוותיקן ומאוקספורד'
        offer = midrash_link.search_offer_for({'query': WORD, 'page_mode': 'exact'})
        assert urlsplit(offer.url).query == 'lang=he'


# --- the pages -------------------------------------------------------------------------------

from tests.test_web_translations_search import _stub_engine  # noqa: E402
from tests.test_web_search_within_cutoff import page as search_within_page  # noqa: E402,F401  (a fixture)
from tests.test_web_variant_settings_per_visitor import (  # noqa: E402,F401  (server is a fixture)
    _element, _fire, run, server, submit, wait_for_payloads,
)


def _links(user, marker):
    """(href, target, rel, aria-label) of each link marked *marker*, and the links."""
    from nicegui import ui
    with user._client:
        found = [e for e in user._client.elements.values()
                 if isinstance(e, ui.link) and marker in e._markers]
    return [(e.props.get('href'), e.props.get('target'), e.props.get('rel'), e.props.get('aria-label'))
            for e in found], found


def _ready(user):
    """Whether the results area shows its state before a search (what to type, the examples:
    web/pages/search_empty_state.py::render_idle_state)."""
    from nicegui import ui
    from web.pages.search_empty_state import IDLE_TEXT_LEAD
    with user._client:
        return any(isinstance(e, ui.label) and e.text == IDLE_TEXT_LEAD
                   for e in user._client.elements.values())


def _under_the_search_box(user, link):
    """Whether *link* is in the note right under the search line (the box's line), before the
    line of the Gap and Tabular Search, and not in the results area."""
    from nicegui import ui
    line = _element(user, ui.row, lambda e: 'search-main-row' in e._classes)
    with user._client:
        form = line.parent_slot.parent
        parents = _ancestors(user, link)
        if form not in parents or any(isinstance(e, ui.scroll_area) for e in parents):
            return False
        order = list(form.default_slot.children)
        return order.index(parents[parents.index(form) - 1]) == order.index(line) + 1


def _counted_where(link):
    """The ``where`` each click handler counts (PostHog external_search_link), by event type."""
    found = {}
    for listener in link._event_listeners.values():
        assert listener.handler is None, 'a click must not wait for the server'
        if 'posthog.capture' in (listener.js_handler or ''):
            payload = json.loads(listener.js_handler.split('"external_search_link", ', 1)[1].rsplit(')', 1)[0])
            found[listener.type] = payload
    return found


def _answer_with_rows(srv, rows):
    """The search for WORD finds *rows*; any other finds nothing."""
    from concurrent.futures import Future
    answer = srv.queue.submit

    def submit_answering(payload):
        job = answer(payload)
        if srv.queue.query_of(payload) == WORD:
            job.future = Future()
            job.future.set_result({'value': [dict(r) for r in rows],
                                   'cutoff': {'capped': False, 'interrupted': False}})
        return job
    srv.queue.submit = submit_answering


def _row(sys_id):
    return {'uid': f'{sys_id}_1', 'raw_header': f'{sys_id}_1',
            'display': {'id': sys_id, 'shelfmark': f'S-{sys_id}', 'title': '', 'source': 'V0.8', 'library': ''},
            'snippet': WORD, 'full_text': WORD, 'source': 'V0.8'}


@pytest.mark.usefixtures('server')
def test_the_search_page_links_to_the_site_before_a_search_and_to_the_same_words_after(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        seen['idle'], idle = _links(a, 'midrash-mss-idle')
        seen['ready'] = _ready(a)
        seen['idle_placed'] = bool(idle) and _under_the_search_box(a, idle[0])
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['idle_after'], _ = _links(a, 'midrash-mss-idle')
        seen['ready_after'] = _ready(a)
        seen['offer'], links = _links(a, 'midrash-mss-search')
        seen['counted'] = _counted_where(links[0]) if links else {}
        seen['offer_placed'] = bool(links) and _under_the_search_box(a, links[0])
        from nicegui import ui
        _fire(a, _element(a, ui.button, lambda e: e.props.get('icon') == 'restart_alt'), 'click')  # New Search
        await asyncio.sleep(0.2)
        seen['after_new'] = (_links(a, 'midrash-mss-idle')[0], _links(a, 'midrash-mss-search')[0])

    run(driver, count=1)
    name = ('Search full manuscripts from Paris, the Vatican and Oxford '
            "(opens MiDRASH's site in a new tab)")
    assert seen['idle'] == [(midrash_mss.home_address('en'), '_blank', 'noopener noreferrer', name)], seen
    # This site's own state in the results area; MiDRASH's search a small note under the box,
    # which after a search becomes the same search there.
    assert seen['ready'] is True and seen['idle_placed'] is True, seen
    assert seen['idle_after'] == [] and seen['ready_after'] is False, seen
    assert seen['offer_placed'] is True, seen
    (href, target, rel, _aria), = seen['offer']
    assert href == midrash_mss.search_address(WORD, 'exact', 'en'), seen
    assert (target, rel) == ('_blank', 'noopener noreferrer')
    assert seen['counted'] == {
        kind: {'site': 'midrash_mss', 'where': 'search_empty', 'mode': 'exact', 'preset': 'exact'}
        for kind in ('click', 'auxclick')}, seen
    # New Search: the note names the site again, not the cleared search.
    assert seen['after_new'] == (seen['idle'], []), seen


@pytest.mark.usefixtures('server')
def test_under_a_searchs_results_the_same_words_on_the_site(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    _answer_with_rows(server, [_row('990000000000000001'), _row('990000000000000002')])
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['offer'], links = _links(a, 'midrash-mss-search')
        seen['counted'] = _counted_where(links[0]) if links else {}

    run(driver, count=1)
    assert [entry[0] for entry in seen['offer']] == [midrash_mss.search_address(WORD, 'exact', 'en')], seen
    assert seen['counted']['click']['where'] == 'search_results', seen


@pytest.mark.usefixtures('server')
def test_each_kind_of_search_gets_its_offer_or_none(server, monkeypatch):  # noqa: F811
    """Maximum variants opens the site's Flexible; Regex (this site's syntax) and an English query
    (the site searches Hebrew letters only) get no offer."""
    _stub_engine(monkeypatch)
    queries = [f'??? {WORD}', f'/ {WORD}', 'Maimonides']
    seen = {}

    async def driver(a):
        await a.open('/search')
        for n, query in enumerate(queries, 1):
            submit(a, query)
            await wait_for_payloads(server.queue, n)
            await asyncio.sleep(0.5)
            seen[query] = [href for href, *_ in _links(a, 'midrash-mss-search')[0]]

    run(driver, count=1)
    assert seen == {queries[0]: [midrash_mss.search_address(WORD, 'variants_maximum', 'en')],
                    queries[1]: [], queries[2]: []}, seen
    assert _fragment(seen[queries[0]][0])['m'] == ['broad']


_NOTES = ('midrash-mss-idle', 'midrash-mss-search', 'midrash-mss-home', 'midrash-mss-parallels')


def _click(user, element):
    """A click as NiceGUI dispatches one: its listener alone, by its id (the X deletes itself)."""
    with user._client:
        listener_id, = [key for key, listener in element._event_listeners.items() if listener.type == 'click']
        element._handle_event({'listener_id': listener_id, 'args': []})


def _notes(user):
    """The MiDRASH notes on the page, by marker."""
    return sorted(marker for marker in _NOTES if _links(user, marker)[0])


@pytest.mark.usefixtures('server')
def test_the_x_hides_the_notes_on_every_page_until_settings_shows_them(server, monkeypatch):  # noqa: F811
    """The X on a note: that note goes at once, with a word on where it comes back from, and no
    page draws one again -- not after a search, not home, not Parallels Search -- until the switch
    in Settings shows them again."""
    from nicegui import ui
    from web.state import state
    _stub_engine(monkeypatch)
    monkeypatch.setattr(state, 'is_ready', lambda: True)
    seen = {}

    async def driver(a):
        await a.open('/search')
        x = _element(a, ui.button, lambda e: 'midrash-mss-hide' in e._markers)
        link = _links(a, 'midrash-mss-idle')[1][0]
        seen['x'] = (x.props.get('aria-label'), x.props.get('icon'),
                     _ancestors(a, x)[0] is _ancestors(a, link)[0])
        seen['x_js'] = [listener.js_handler for listener in x._event_listeners.values()
                        if listener.type == 'click']
        _click(a, x)
        seen['said'] = list(a.notify.messages)
        seen['after_x'] = _notes(a)
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['after_search'] = _notes(a)
        for page in ('/', '/parallels'):
            await a.open(page)
            seen[page] = _notes(a)
        await a.open('/settings')
        switch = _element(a, ui.switch, lambda e: 'settings-midrash-links' in e._markers)
        seen['switch'] = switch.value
        _fire(a, switch, 'update:modelValue', True)
        await a.open('/')
        seen['shown_again'] = _notes(a)

    run(driver, count=1)
    # The X is in the note's own line, named for a screen reader, and counted in the browser.
    assert seen['x'] == ("Hide the links to MiDRASH's site", 'close', True), seen
    assert seen['x_js'] == [midrash_link._hide_js('search_idle')], seen
    assert seen['said'] == [midrash_link.HIDDEN], seen
    assert seen['after_x'] == seen['after_search'] == seen['/'] == seen['/parallels'] == [], seen
    assert seen['switch'] is False and seen['shown_again'] == ['midrash-mss-home'], seen


def test_after_search_within_the_results_offer_no_search_there(search_within_page):  # noqa: F811
    """Under the results of a search, the same search there; once Search within has narrowed
    it, the site's own page: the last step's words alone are not the search on screen."""
    from tests.test_web_search_within_cutoff import (
        WORD as FIRST, WORD2 as WITHIN, _click_search_within, _label_texts, _row, _wait_for,
    )
    queue = search_within_page({(FIRST, False): ([_row('M1')], None), (WITHIN, False): ([_row('M1')], None)})
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, FIRST)
        await wait_for_payloads(queue, 1)
        await _wait_for(lambda: any(t.startswith('1 Result,') for t in _label_texts(a)), user=a)
        seen['searched'] = [href for href, *_ in _links(a, 'midrash-mss-search')[0]]
        await _click_search_within(a)
        await _wait_for(lambda: any(t.endswith('Searching within 1 shelfmark') for t in _label_texts(a)), user=a)
        submit(a, WITHIN)
        await wait_for_payloads(queue, 2)
        await asyncio.sleep(1.0)
        seen['narrowed'] = [href for href, *_ in _links(a, 'midrash-mss-search')[0]]
        seen['site'] = [href for href, *_ in _links(a, 'midrash-mss-idle')[0]]

    run(driver, count=1)
    assert set(queue.payloads[1]['arguments']['restrict_sys_ids']) == {'M1'}, 'Search within did not run'
    assert seen['searched'] == [midrash_mss.search_address(FIRST, 'exact', 'en')], seen
    assert seen['narrowed'] == [] and seen['site'] == [midrash_mss.home_address('en')], seen


@pytest.mark.usefixtures('server')
def test_the_filters_hiding_a_narrowed_search_bring_back_no_offer(server, monkeypatch):  # noqa: F811
    """The empty state "The filters hide all results" offers the search there as the results
    did -- and, as they did, not once Search within has narrowed it."""
    from types import SimpleNamespace

    from nicegui import ui
    from web.pages.search_empty_state import render_empty_state
    seen = {}

    def hidden_state(a, chain):
        """The empty state for a finished search whose 2 rows the filters all hide; the offer
        in its note."""
        state = SimpleNamespace(last_run={'query': WORD, 'page_mode': 'exact'}, results=[{}, {}],
                                refinement_chain=chain, search_finished=lambda: True,
                                _zero_result_refine=False)
        with a._client:
            refs = SimpleNamespace(results_container=ui.column(), midrash_note=ui.element('div'),
                                   empty_state_actions=None)
            render_empty_state(state, refs)
            return [(e.props.get('href'), _counted_where(e)['click']['where'])
                    for e in refs.midrash_note.descendants()
                    if isinstance(e, ui.link) and 'midrash-mss-search' in e._markers]

    async def driver(a):
        await a.open('/search')
        seen['searched'] = hidden_state(a, ['first'])
        seen['narrowed'] = hidden_state(a, ['first', 'within'])

    run(driver, count=1)
    assert seen['searched'] == [(midrash_mss.search_address(WORD, 'exact', 'en'), 'search_results')], seen
    assert seen['narrowed'] == [], seen


@pytest.mark.usefixtures('server')
def test_switched_off_the_search_page_has_no_link(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    monkeypatch.setenv(midrash_mss.FLAG, '0')
    seen = {}

    async def driver(a):
        await a.open('/search')
        seen['idle'], _ = _links(a, 'midrash-mss-idle')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['offer'], _ = _links(a, 'midrash-mss-search')

    run(driver, count=1)
    assert seen == {'idle': [], 'offer': []}, seen


@pytest.mark.usefixtures('server')
def test_the_parallels_page_links_to_the_sites_find_parallels_with_the_text_box(server, monkeypatch):  # noqa: F811
    from nicegui import ui
    from web.state import state
    monkeypatch.setattr(state, 'is_ready', lambda: True)
    seen = {}

    async def driver(a):
        await a.open('/parallels')
        seen['links'], links = _links(a, 'midrash-mss-parallels')
        box = _element(a, ui.textarea, lambda e: e.props.get('placeholder') == 'Paste your Hebrew text here...')
        fills = [listener for listener in links[0]._event_listeners.values()
                 if 'getHtmlElement' in (listener.js_handler or '')]
        seen['fill'] = sorted(listener.type for listener in fills)
        seen['fill_js'] = {listener.js_handler for listener in fills}
        seen['expected_js'] = midrash_link.PARALLELS_JS.format(link=int(links[0].id), box=int(box.id))
        seen['counted'] = _counted_where(links[0])

    run(driver, count=1)
    (href, target, rel, _aria), = seen['links']
    assert (href, target, rel) == (midrash_mss.parallels_address(None, 'en'), '_blank', 'noopener noreferrer')
    assert seen['fill'] == ['click', 'contextmenu', 'pointerdown'], seen
    assert all(seen['expected_js'] in js for js in seen['fill_js']), seen
    assert seen['counted']['click'] == {'site': 'midrash_mss', 'where': 'parallels'}, seen


@pytest.mark.usefixtures('server')
def test_the_home_page_has_a_line_under_its_tools_not_under_the_search_box_and_not_a_card(server, monkeypatch):  # noqa: F811
    """MiDRASH's search is MiDRASH's, on its own site. On the home page it is a line that says so
    before the link, right after the cards of this site's tools: never a card among them, and
    not in the hero, whose search box is this site's own (the line was under that box until
    2026-12, where it read as the box's second action)."""
    from nicegui import ui
    seen = {}

    async def driver(a):
        await a.open('/')
        seen['line'], links = _links(a, 'midrash-mss-home')
        seen['counted'] = _counted_where(links[0]) if links else {}
        with a._client:
            parents = _ancestors(a, links[0]) if links else []
            seen['in_a_card'] = any(isinstance(e, ui.card) for e in parents)
            markers = {m for e in parents for m in e._markers}
            seen['in_the_hero'] = 'home-hero' in markers
            seen['among_the_tools'] = 'home-tools' in markers
            # Right after the cards, in the page's own column.
            row = next((e for e in parents if 'midrash-mss-home-line' in e._markers), None)
            tools = _element(a, ui.element, lambda e: 'home-tools' in e._markers)
            order = list(row.parent_slot.parent.default_slot.children) if row is not None else []
            seen['after_the_tools'] = (tools in order and row in order
                                       and order.index(row) == order.index(tools) + 1)
            seen['says_whose'] = [e.text for e in (row.default_slot.children if row is not None else [])
                                  if isinstance(e, ui.label)]
            # The X is beside the link, in one piece with it (a phone keeps them on one line).
            seen['hides'] = [e for e in (parents[0].default_slot.children if parents else [])
                             if 'midrash-mss-hide' in e._markers] != []

    run(driver, count=1)
    (href, target, rel, aria), = seen['line']
    assert (href, target, rel) == (midrash_mss.home_address('en'), '_blank', 'noopener noreferrer'), seen
    assert aria == ("Search full manuscripts from Paris, the Vatican and Oxford "
                    "(opens MiDRASH's site in a new tab)")
    assert seen['counted']['click'] == {'site': 'midrash_mss', 'where': 'home'}, seen
    assert seen['in_a_card'] is False and seen['in_the_hero'] is False, seen
    assert seen['among_the_tools'] is False and seen['after_the_tools'] is True, seen
    assert seen['says_whose'] == ["On MiDRASH's site:"] and seen['hides'] is True, seen


def _ancestors(user, element):
    """*element*'s parents, nearest first."""
    out, parent = [], element.parent_slot.parent if element.parent_slot else None
    while parent is not None and parent is not user._client.layout:
        out.append(parent)
        parent = parent.parent_slot.parent if parent.parent_slot else None
    return out
