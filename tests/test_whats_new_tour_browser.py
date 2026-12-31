# -*- coding: utf-8 -*-
"""The tour of What's New (web/static/js/whats_new_tour.js and its styles) in a real browser:
Chromium through Python's Playwright, skipped where it is missing. Two pages play the site: a fixed
header, a control in the flow, a field, a side menu that is closed and the button that opens it.

* the address loses the tour's parameters, so a reload is the plain page;
* the ring is round the control, follows it, never takes a click, and finds it again when the page
  draws it anew; without the control the strip says why, until it appears;
* Next stays on the page when the next stop is on it and goes to its address when it is not; the last
  step leads back to where the tour started;
* the strip is a labelled dialog whose heading has the focus at each step; closing it ends the tour, and the
  focus goes to the control;
* minimized, or by Esc from inside it only, it is a small tab, which the pages the reader goes on to have too,
  and which leads back to the same stop;
* what PostHog is sent holds the stop's key and the action, nothing of the reader's.
"""
from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest

_SCRIPTS = Path(__file__).resolve().parents[1] / 'web' / 'static' / 'js'
_JS = '\n'.join((_SCRIPTS / name).read_text(encoding='utf-8') for name in ('whats_new_tab.js', 'whats_new_tour.js'))
_SITE = 'http://tour.test'


def _step(key, page, index):
    joined = '&' if '?' in page else '?'
    return {'key': key, 'page': page, 'href': f'{page}{joined}tour={key}&since=9.0.0', 'area': 'Search', 'icon': '<svg></svg>',
            'title': f'Title {key}', 'text': f'Text {key}', 'was': 'Before: there' if key == 'field' else '',
            'tab': {lang: {'text': f'{news} \u00b7 {index}/4', 'name': f'{news}: Title {key}', 'close': close}
                    for lang, news, close in (('en', "What's new", 'Close'), ('he', 'מה חדש', 'סגירה'))},
            'missing': 'Run a search to see this.', 'count': f'{index} of 4', 'name': f"What's new, {index} of 4: Title {key}"}


_STEPS = [_step('low', '/a?q=1', 1), _step('field', '/a?q=1', 2), _step('late', '/a?q=1', 3), _step('menu', '/b', 4)]
#: One "Show me" each.
_ALONE = [_step('key', '/a?q=1', 1), _step('end', '/a?q=1', 1),
          {**_step('looks', '/a?q=1', 1), 'ring': 'low', 'missing': '', 'looks': [
              {'label': 'T-S 1', 'href': ''}, {'label': 'חיפוש: abc', 'href': '/b?tour=menu'}]}]
_WORDS = {'previous': 'Previous', 'next': 'Next', 'close': 'Close', 'back': 'Back to where you were',
          'later': 'Minimize', 'looks': 'Examples:'}

_PAGE = """<!DOCTYPE html><html lang="{lang}"><head><style>
:root {{ --bg-card: #fff; --primary-600: #059669; --primary-700: #047857; --border-light: #ddd; --text-primary: #111;
  --text-secondary: #444; --text-muted: #666; --text-inverse: #fff; --shadow-lg: none; }}
* {{ box-sizing: border-box; }} body {{ margin: 0; }} .q-header {{ position: fixed; top: 0; left: 0; right: 0; height: 64px; background: #047857; }}
.main-content {{ padding: 80px 20px; height: 2400px; }} #low {{ margin-top: 1300px; }}
#menu {{ position: fixed; top: 100px; width: 200px; left: -240px; }}
</style>{styles}<script>window.did_handshake = true; window.sent = []; window.posthog = {{ capture: (name, props) => window.sent.push([name, props]) }};</script></head>
<body><header class="q-header"><button id="opener" data-tour-opener="menu">Menu</button></header>
<div id="menu" data-tour="menu">Shortcuts</div>
<div class="main-content"><h1>Page</h1>
<div class="q-field" id="field" style="width:300px;height:40px"><input data-tour="field" style="width:60px">
<button id="key" data-tour="key" style="width:24px;height:24px"></button></div>
<div id="inner" style="position:fixed;left:20px;top:200px;width:120px;height:480px;overflow:auto"><div style="height:560px"></div>
<button id="end" data-tour="end" style="height:30px">End</button></div>
<div id="slot"></div><button id="low" data-tour="low" onclick="window.pressed = true">Low</button></div>{tour}</body></html>"""


@pytest.fixture(scope='module')
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        try:
            chromium = p.chromium.launch()
        except Exception as exc:  # noqa: BLE001 - no browser installed for Playwright
            pytest.skip(f'Chromium cannot start: {exc}')
        yield chromium
        chromium.close()


@pytest.fixture
def page(browser):
    """A page whose site answers: a tour's script where the address asks for one, as the server's does."""
    from web.components.whats_new_tour import STYLES, tab_head_html

    def answer(route):
        address = urlsplit(route.request.url)
        if address.path.startswith('/static/js/'):
            route.fulfill(content_type='text/javascript', body=(_SCRIPTS / Path(address.path).name).read_text(encoding='utf-8'))
            return
        query = dict(part.partition('=')[::2] for part in address.query.split('&'))
        asked = [step for step in _ALONE if step['key'] == query.get('tour')] or _STEPS
        keys = [step['key'] for step in asked]
        tour = ''
        if query.get('tour') in keys:
            data = {'steps': asked, 'index': keys.index(query['tour']), 'page': '/whats-new?since=9.0.0',
                    'more': "2 more in What's new", 'words': _WORDS}
            tour = f'<script type="application/json" id="gs-tour-data">{json.dumps(data)}</script><script>{_JS}</script>'
        route.fulfill(content_type='text/html', body=_PAGE.format(lang=query.get('lang', 'en'), styles=tab_head_html() + (STYLES if tour else ''), tour=tour))

    context = browser.new_context(viewport={'width': 1000, 'height': 700}, reduced_motion='reduce')
    context.route(f'{_SITE}/**', answer)
    opened = context.new_page()
    opened.goto(f'{_SITE}/start?x=1')
    yield opened
    context.close()


def _tour(page, key='low'):
    step = next(step for step in _STEPS + _ALONE if step['key'] == key)
    page.evaluate('address => { location.href = address }', step['href'])
    page.wait_for_selector('.gs-tour-title')


def _boxes(page, control):
    """The ring's box and the control's, once the ring is drawn."""
    page.wait_for_function("() => !document.querySelector('.gs-tour-ring').hidden")
    page.wait_for_timeout(150)
    try:            # the ring follows a scroll a frame or more later; where it never comes, the numbers tell
        page.wait_for_function("""control => {
            const [r, c] = ['.gs-tour-ring', control].map((s) => document.querySelector(s).getBoundingClientRect());
            return ['left', 'top', 'right', 'bottom'].every((k) => Math.abs(Math.abs(r[k] - c[k]) - 4) < 1); }""",
                               arg=control, timeout=3000)
    except Exception:   # noqa: BLE001 -- the caller's assertion says what is wrong
        pass
    return page.evaluate("""control => ['.gs-tour-ring', control, '.gs-tour', '.q-header'].map(sel => {
        const b = document.querySelector(sel).getBoundingClientRect();
        return [b.left, b.top, b.right, b.bottom].map(Math.round); })""", control)


def _around(ring, control):
    return all(abs(r - c) == 4 for r, c in zip(ring, control, strict=True))


def test_the_ring_is_round_the_control_between_the_header_and_the_strip(page):
    _tour(page)
    ring, control, strip, header = _boxes(page, '#low')
    assert _around(ring, control)
    assert header[3] < ring[1] and ring[3] < strip[1]
    assert strip[2] - strip[0] <= 384 and strip[3] - strip[1] <= 170 and 1000 - strip[2] <= 30      # with the scroll bar
    page.evaluate("window.scrollBy(0, 60)")
    page.wait_for_timeout(200)
    ring, control, *_ = _boxes(page, '#low')
    assert _around(ring, control)


def test_the_ring_stays_when_the_next_stops_control_is_the_same(page):
    """On a phone both are in the image's one menu."""
    _tour(page)
    page.evaluate("""() => { document.querySelector('#field input').removeAttribute('data-tour');
        document.querySelector('#low').setAttribute('data-tour', 'low field'); }""")
    _boxes(page, '#low')
    page.click('.gs-tour button:has-text("Next")')
    page.wait_for_function("() => document.querySelector('.gs-tour-title').textContent === 'Title field'")
    page.wait_for_timeout(300)
    ring, control, *_ = _boxes(page, '#low')
    assert _around(ring, control)


def test_the_address_is_cleaned_so_a_reload_does_not_replay(page):
    _tour(page)
    assert page.evaluate('location.pathname + location.search') == '/a?q=1'
    page.reload()
    assert page.query_selector('.gs-tour') is None


def test_the_ring_takes_no_click(page):
    _tour(page)
    _boxes(page, '#low')
    page.click('#low')
    assert page.evaluate('window.pressed') is True
    assert page.query_selector('.gs-tour'), 'using the page does not end the tour'


def test_a_field_is_marked_whole_and_next_stays_on_the_page(page):
    _tour(page)
    page.evaluate('window.stayed = true')
    page.click('.gs-tour button:has-text("Next")')
    ring, field, *_ = _boxes(page, '#field')
    assert _around(ring, field) and page.evaluate('window.stayed') is True
    assert page.inner_text('.gs-tour-was') == 'Before: there'
    assert [button.inner_text() for button in page.query_selector_all('.gs-tour-actions .gs-tour-btn')] == ['Previous', 'Next']


def test_a_button_inside_a_field_is_marked_itself(page):
    _tour(page, 'key')
    ring, button, *_ = _boxes(page, '#key')
    assert _around(ring, button) and button[2] - button[0] == 24


def test_a_control_at_the_end_of_its_own_scroller_is_shown_and_the_page_rests(page):
    """The control cannot come to the centre: one try, and no frame is asked for again and again."""
    page.add_init_script("""window.frames_asked = 0; const ask = window.requestAnimationFrame;
        window.requestAnimationFrame = (f) => { window.frames_asked += 1; return ask.call(window, f); };""")
    _tour(page, 'end')
    ring, control, *_ = _boxes(page, '#end')
    assert _around(ring, control)
    page.wait_for_timeout(2500)                             # past the look for a control that is missing
    asked = page.evaluate('window.frames_asked')
    page.wait_for_timeout(1000)
    assert page.evaluate('window.frames_asked') - asked <= 2


def test_closed_before_the_sites_script_has_loaded_the_server_is_told_when_it_has(page):
    _tour(page, 'low')
    page.click('.gs-tour-close')
    page.wait_for_timeout(400)
    page.evaluate("window.emitted = []; window.emitEvent = (name) => window.emitted.push(name); 0")
    page.wait_for_function('window.emitted.length === 1')
    page.wait_for_timeout(600)
    assert page.evaluate('window.emitted') == ['whats_new_give_back']


def test_closed_before_the_page_is_up_the_server_is_told_when_it_is(page):
    """The site's script is there and its page is not mounted yet: emitting raises."""
    _tour(page, 'low')
    page.evaluate("""() => { window.emitted = [];
        window.emitEvent = (name) => { if (!window.mounted) throw new TypeError('$refs'); window.emitted.push(name); }; }""")
    page.click('.gs-tour-close')
    page.wait_for_timeout(400)
    page.evaluate('window.mounted = true; 0')
    page.wait_for_function('window.emitted.length === 1')
    page.wait_for_timeout(600)
    assert page.evaluate('window.emitted') == ['whats_new_give_back']


_LISTEN = "window.emitted = []; window.emitEvent = (name) => window.emitted.push(name); 0"


def test_the_readers_first_act_gives_them_the_page_before_the_page_hears_it(page):
    """Not the page's own doing, a scroll, a hover, Tab or Esc; a click on the control does, once, and
    the strip stays."""
    _tour(page, 'low')
    _boxes(page, '#low')
    page.evaluate(_LISTEN)
    page.evaluate("""() => { const low = document.querySelector('#low');
        low.addEventListener('pointerdown', () => window.emitted.push('page'));
        low.click(); low.dispatchEvent(new PointerEvent('pointerdown', {bubbles: true, pointerType: 'mouse'}));
        window.emitted.length = 0; low.focus(); }""")
    page.mouse.wheel(0, 40)
    page.hover('#low')
    for key in ('Escape', 'Shift', 'Tab'):
        page.keyboard.press(key)
    page.click('.gs-tour-title')
    page.wait_for_timeout(300)
    assert page.evaluate('window.emitted') == []
    page.click('#low')
    page.click('#low')
    assert page.evaluate('window.emitted') == ['whats_new_give_back', 'page', 'page']
    assert page.query_selector('.gs-tour')


def test_a_key_in_the_page_gives_the_reader_the_page(page):
    _tour(page, 'field')
    page.evaluate(_LISTEN)
    page.focus('#field input')
    page.keyboard.press('a')
    page.click('.gs-tour-close')
    assert page.evaluate('window.emitted') == ['whats_new_give_back']


def test_the_strip_waits_for_a_page_that_is_still_loading(page):
    _tour(page, 'late')
    page.evaluate("""document.querySelector('#slot').innerHTML = '<i class="q-spinner" style="display:block;width:9px;height:9px"></i>'""")
    page.wait_for_timeout(3000)
    assert page.is_hidden('.gs-tour-missing')
    page.evaluate("document.querySelector('#slot').innerHTML = ''")
    page.wait_for_selector('.gs-tour-missing', state='visible', timeout=5000)


@pytest.mark.parametrize('height', [340, 300])
def test_on_a_short_screen_the_buttons_show_and_the_words_scroll(page, height):
    page.set_viewport_size({'width': 740, 'height': height})
    _tour(page, 'field')
    page.evaluate("document.querySelector('.gs-tour-text p').textContent = 'Many words. '.repeat(90)")
    page.wait_for_timeout(200)
    strip, close, last = page.evaluate("""() => ['.gs-tour', '.gs-tour-close', '.gs-tour-actions'].map(sel => {
        const b = document.querySelector(sel).getBoundingClientRect(); return [b.top, b.bottom]; })""")
    assert 0 <= strip[0] <= close[0] and last[1] <= strip[1] <= height
    assert page.evaluate("(e => e.scrollHeight > e.clientHeight && e.clientHeight > 10)(document.querySelector('.gs-tour-text'))")


def test_the_way_back_stays_on_this_site(page):
    page.goto(f'{_SITE}//evil.test/x')
    _tour(page, 'key')
    assert page.evaluate("document.querySelector('.gs-tour-main').href") == f'{_SITE}//evil.test/x'


def test_an_example_is_a_link_and_the_open_one_is_not(page):
    """Its ring is round what shows it, which need not be the stop's own; the way back is still where the tour began."""
    _tour(page, 'looks')
    ring, control, *_ = _boxes(page, '#low')
    assert _around(ring, control)
    assert page.text_content('.gs-tour-looks b') == 'Examples:'
    assert page.eval_on_selector_all('.gs-tour-look', 'all => all.map(e => [e.tagName, e.textContent, e.getAttribute("aria-current"), e.dir])') == [
        ['SPAN', 'T-S 1', 'true', 'auto'], ['A', 'חיפוש: abc', None, 'auto']]
    page.click('a.gs-tour-look')
    page.wait_for_url('**/b')
    page.wait_for_selector('.gs-tour-title')
    assert page.text_content('.gs-tour-title') == 'Title menu'
    assert page.evaluate("document.activeElement.className") == 'gs-tour-title', 'the focus is on the new step'
    page.click('text=Back to where you were')
    page.wait_for_url('**/start?x=1')


def test_the_browsers_copy_is_written_asked_for_and_never_goes_down(page):
    from shared.whats_new_tour import first_state
    from web.whats_new import KEPT_KEY, ask_copy_js, keep_copy_js

    def seen():
        return json.loads(page.evaluate('key => localStorage.getItem(key)', KEPT_KEY))['seen']

    page.evaluate("window.emitted = []; window.emitEvent = (name, copy) => window.emitted.push([name, copy.seen]); 0")
    page.evaluate(ask_copy_js(first_state('12.7.0'), 'kept'))                  # nothing there: written
    assert seen() == '12.7.0'
    page.evaluate(keep_copy_js(first_state('12.10.0')))
    page.evaluate(keep_copy_js(first_state('12.9.0')))                         # a page left open: not lower
    assert seen() == '12.10.0'
    page.evaluate(ask_copy_js(first_state('12.9.0'), 'kept'))                  # an older server: not asked
    page.evaluate(ask_copy_js(first_state('12.10.0'), 'kept'))                 # the same: not asked
    assert page.evaluate('window.emitted') == []
    page.evaluate(ask_copy_js(first_state('13.0.0'), 'kept'))
    assert page.evaluate('window.emitted') == [['kept', '12.10.0']] and seen() == '12.10.0'
    for unreadable in ('9.1.0', '{', '{"seen": "x"}', 'null'):
        page.evaluate('([key, text]) => localStorage.setItem(key, text)', [KEPT_KEY, unreadable])
        page.evaluate(ask_copy_js(first_state('13.0.0'), 'kept'))
        assert seen() == '13.0.0', unreadable
    assert len(page.evaluate('window.emitted')) == 1


def test_without_the_control_the_strip_says_why_until_it_appears_and_again_when_redrawn(page):
    _tour(page, 'late')
    assert page.is_hidden('.gs-tour-missing') and page.is_hidden('.gs-tour-ring')
    page.wait_for_selector('.gs-tour-missing', state='visible', timeout=5000)
    for _ in range(2):                                     # it comes, and the page draws it anew
        page.evaluate("""document.querySelector('#slot').innerHTML = '<button id="late" data-tour="late">Late</button>'""")
        page.wait_for_selector('.gs-tour-missing', state='hidden')
        ring, control, *_ = _boxes(page, '#late')
        assert _around(ring, control)


def test_a_control_in_a_closed_menu_is_shown_by_the_button_that_opens_it(page):
    _tour(page, 'menu')
    ring, opener, *_ = _boxes(page, '#opener')
    assert ring[2] - opener[2] == 4 and page.is_hidden('.gs-tour-missing')


def test_a_control_in_a_pane_of_browse_out_of_sight_is_shown_with_its_pane_once(page):
    _tour(page, 'late')
    page.evaluate('''() => {
      document.querySelector('.main-content').insertAdjacentHTML('beforeend',
        '<div class="browse-text-card" hidden><button data-tour="late" id="paned">Words</button></div>');
      window.shown = [];
      window.browsePanes = { show: (part) => { window.shown.push(part); document.querySelector('.browse-text-card').hidden = false; } };
    }''')
    page.wait_for_function("window.shown.length === 1 && !document.querySelector('.gs-tour-ring').hidden")
    page.evaluate("document.querySelector('.browse-text-card').hidden = true")     # the reader turns to another
    page.wait_for_timeout(600)
    assert page.evaluate('window.shown') == ['text'] and page.is_hidden('#paned')


def test_a_pane_the_reader_turns_away_from_is_not_brought_back(page):
    _tour(page, 'late')
    page.evaluate('''() => {
      document.querySelector('.main-content').insertAdjacentHTML('beforeend',
        '<div class="browse-text-card"><button data-tour="late" id="paned">Words</button></div>');
      window.shown = [];
      window.browsePanes = { show: (part) => window.shown.push(part) };
    }''')
    page.wait_for_function("!document.querySelector('.gs-tour-ring').hidden")
    page.evaluate("document.querySelector('.browse-text-card').hidden = true")
    page.wait_for_timeout(600)
    assert page.evaluate('window.shown') == []


def test_the_last_step_leads_back_to_where_the_tour_started(page):
    _tour(page, 'late')
    page.click('.gs-tour button:has-text("Next")')
    page.wait_for_url(f'{_SITE}/b')
    page.wait_for_selector('.gs-tour-title')
    links = {link.inner_text(): link.get_attribute('href') for link in page.query_selector_all('.gs-tour a')}
    assert links == {'Back to where you were': f'{_SITE}/start?x=1', "2 more in What's new": '/whats-new?since=9.0.0'}
    page.click('.gs-tour button:has-text("Previous")')
    page.wait_for_url(f'{_SITE}/a?q=1')
    page.wait_for_selector('.gs-tour-title')
    assert page.inner_text('.gs-tour-title') == 'Title late'


def test_the_strip_is_a_labelled_dialog_and_its_heading_has_the_focus(page):
    _tour(page)
    strip = page.locator('.gs-tour')
    assert (strip.get_attribute('role'), strip.get_attribute('aria-modal')) == ('dialog', None)
    assert strip.get_attribute('aria-label') == "What's new, 1 of 4: Title low"
    assert page.locator('#' + strip.get_attribute('aria-describedby')).inner_text().startswith('Text low')
    assert page.query_selector('[aria-live]') is None
    focused = "document.activeElement.textContent"
    page.wait_for_function(f"{focused} === 'Title low'")
    page.click('.gs-tour button:has-text("Next")')
    page.wait_for_function(f"{focused} === 'Title field'")


def _put_aside(page):
    return page.evaluate("JSON.parse(sessionStorage.getItem('gs-tour-later'))")


def test_minimized_it_is_a_small_tab_that_opens_the_same_stop(page):
    _tour(page, 'field')
    _boxes(page, '#field')
    page.click('.gs-tour-later')
    assert page.inner_text('.gs-tour-tab-open') == "What's new · 2/4"
    assert page.is_hidden('.gs-tour') and page.is_hidden('.gs-tour-ring')
    assert page.evaluate("document.activeElement.className") == 'gs-tour-tab-open'
    page.wait_for_timeout(200)
    assert page.is_hidden('.gs-tour-ring'), 'nothing is pointed at while it is aside'
    page.click('.gs-tour-tab-open')
    ring, control, *_ = _boxes(page, '#field')
    assert _around(ring, control) and page.inner_text('.gs-tour-title') == 'Title field'
    assert page.query_selector('.gs-tour-tab') is None and _put_aside(page) is None
    assert page.evaluate('window.sent.map(e => e[1].action)') == ['shown', 'later', 'again']


def test_the_tab_goes_on_with_the_reader_and_leads_back_to_the_stop(page):
    _tour(page, 'field')
    page.click('.gs-tour-later')
    page.goto(f'{_SITE}/elsewhere')
    page.wait_for_selector('.gs-tour-tab')
    assert page.query_selector('.gs-tour') is None
    assert page.get_attribute('.gs-tour-tab-open', 'aria-label') == "What's new: Title field"
    page.click('.gs-tour-tab-open')
    page.wait_for_selector('.gs-tour-title')
    assert page.inner_text('.gs-tour-title') == 'Title field'
    assert page.query_selector('.gs-tour-tab') is None and _put_aside(page) is None


def _switch(page, lang):
    from web.language_address import switch_language_js
    page.evaluate(f'() => {{ {switch_language_js(lang)} }}')
    page.wait_for_url(f'**lang={lang}**')


def test_switching_the_language_keeps_the_stop_and_where_the_tour_began(page):
    _tour(page, 'field')
    page.click('.gs-tour button:has-text("Next")')                       # a stop the address never named
    _switch(page, 'he')
    page.wait_for_selector('.gs-tour-title')
    assert page.inner_text('.gs-tour-title') == 'Title late'
    assert page.evaluate('location.pathname + location.search') == '/a?q=1&lang=he'
    page.click('.gs-tour button:has-text("Next")')
    page.wait_for_url(f'{_SITE}/b')
    page.wait_for_selector('.gs-tour-title')
    assert page.get_attribute('.gs-tour-main', 'href') == f'{_SITE}/start?x=1'


def test_put_aside_the_tab_is_in_the_language_of_the_page(page):
    _tour(page, 'field')
    page.click('.gs-tour-later')
    _switch(page, 'he')
    page.wait_for_selector('.gs-tour-tab')
    assert page.query_selector('.gs-tour') is None
    assert page.inner_text('.gs-tour-tab-open') == 'מה חדש · 2/4'
    assert page.get_attribute('.gs-tour-tab-close', 'aria-label') == 'סגירה'


def test_a_closed_tour_is_not_brought_back_by_the_language(page):
    _tour(page, 'field')
    page.click('.gs-tour-close')
    _switch(page, 'he')
    page.wait_for_timeout(200)
    assert page.query_selector('.gs-tour, .gs-tour-tab') is None


def test_the_tab_closed_is_closed_everywhere(page):
    _tour(page, 'field')
    page.click('.gs-tour-later')
    page.goto(f'{_SITE}/elsewhere')
    page.click('.gs-tour-tab-close')
    assert page.query_selector('.gs-tour-tab') is None and _put_aside(page) is None
    page.goto(f'{_SITE}/another')
    page.wait_for_timeout(200)
    assert page.query_selector('.gs-tour-tab') is None
    _tour(page, 'field')
    page.click('.gs-tour-later')
    page.click('.gs-tour-tab-close')                    # on the tour's own page too
    assert page.query_selector('.gs-tour, .gs-tour-ring, .gs-tour-tab') is None and _put_aside(page) is None


def test_escape_minimizes_only_from_inside_the_strip_and_closing_ends_the_tour(page):
    _tour(page)
    _boxes(page, '#low')
    page.evaluate("window.emitted = []; window.emitEvent = (name) => window.emitted.push(name); 0")
    page.focus('#field input')
    page.keyboard.press('Escape')
    assert page.query_selector('.gs-tour')
    page.focus('.gs-tour-close')
    page.keyboard.press('Escape')
    assert page.is_visible('.gs-tour-tab') and page.is_hidden('.gs-tour')
    page.click('.gs-tour-tab-open')
    page.click('.gs-tour-close')
    assert page.query_selector('.gs-tour, .gs-tour-ring, .gs-tour-tab') is None
    assert page.evaluate('document.activeElement.id') == 'low'
    assert page.evaluate('window.emitted') == ['whats_new_give_back'], 'the server saves for the reader again'
    assert not page.evaluate("document.body.classList.contains('gs-tour-on')")


def test_the_reader_who_scrolls_away_is_not_pulled_back(page):
    _tour(page)
    _boxes(page, '#low')
    page.mouse.move(500, 300)
    page.mouse.wheel(0, -900)
    page.wait_for_timeout(300)
    page.evaluate("document.querySelector('#slot').textContent = 'the page changed'")
    page.wait_for_timeout(300)
    before = page.evaluate('scrollY')
    page.wait_for_timeout(300)
    assert page.evaluate('scrollY') == before < 700


def test_analytics_hold_the_stop_and_the_action(page):
    _tour(page)
    page.click('.gs-tour button:has-text("Next")')
    page.click('.gs-tour button:has-text("Previous")')
    page.click('.gs-tour-close')
    assert page.evaluate('window.sent') == [['whats_new_step', {'key': key, 'action': action}] for key, action in (
        ('low', 'shown'), ('low', 'next'), ('field', 'shown'), ('field', 'back'), ('low', 'shown'), ('low', 'end'))]


def test_with_no_storage_the_tour_still_goes(browser, page):
    page.add_init_script("Object.defineProperty(window, 'sessionStorage', { get() { throw new Error('blocked') } })")
    _tour(page, 'menu')
    assert page.inner_text('.gs-tour-title') == 'Title menu'
    page.click('.gs-tour-later')
    page.click('.gs-tour-tab-open')
    assert page.is_visible('.gs-tour')
