# -*- coding: utf-8 -*-
"""Browse's green card between a phone and a wide window: nothing on it lies over anything else, the shelf's path
is one line, and each thing is said once."""
from pathlib import Path

import pytest

from web.pages.browse import _SHELFMARK_TAP_JS, VIEWER_STYLES

_COMMON = (Path(__file__).resolve().parents[1] / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')
_SEP = '<div class="browse-card-sep">\u203a</div>'
_SHELFMARK = 'T-S 8J20.2'


def _link(words, attributes='data-node="n"'):
    return f'<a role="button" {attributes}>{words}</a>'


def _button(words, cls=''):
    name = f'<span class="block">{words}</span>' if words else ''
    return f'<button class="q-btn {cls}"><span class="q-btn__content"><i class="q-icon">#</i>{name}</button>'


def _html(shelfmark=_SHELFMARK, repeats=' repeats-library repeats-number', direction='ltr'):
    """The card as ``create_browse_page`` and ``browse_toolbars`` draw it, without the framework."""
    return f"""<!DOCTYPE html><html data-theme="light" dir="{direction}"><head><meta name="viewport" content="width=device-width"><style>{_COMMON}</style>{VIEWER_STYLES}<style>
* {{ box-sizing: border-box; }} body {{ margin: 0; font: 14px Arial; }} h2 {{ margin: 0; }} button {{ font: inherit; border: 0; background: none; }}
.q-btn__content {{ display: inline-flex; gap: 6px; }} .q-icon {{ display: inline-block; width: 18px; height: 18px; overflow: hidden; }}
.browse-header-titlebox, .browse-card-links, .browse-card-acts {{ display: flex; }}
.browse-header-title {{ overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }} input {{ width: 100%; min-width: 0; }}</style></head><body>
<div class="browse-header-card browse-masthead" id="card"><div class="browse-card-row"><div class="browse-header-center">
<div class="browse-card-main"><div class="browse-card-foot"><nav class="browse-shelf-place{repeats}">
{_link("Browse by Shelfmark", 'data-testid="shelf-place-start"')}{_SEP}{_link("Cambridge, University Library", 'data-node="l" data-testid="shelf-place-library"')}
{_SEP}{_link("T-S 6F - 8K")}{_SEP}{_link("T-S 8J20")}{_SEP}<div data-testid="shelf-place-number">{shelfmark}</div></nav>
<div class="browse-card-foot-dot">\u00b7</div><a id="record">Plain record</a></div>
<div class="browse-card-head"><div class="browse-header-h2"><h2><span class="browse-h2-lib">Cambridge University Library, </span><span
class="browse-h2-sm">{shelfmark}</span></h2></div><div class="browse-card-pager">{_button("")}<div class="browse-card-position">2 of 33</div>{_button("")}</div></div>
<div class="browse-header-titlebox"><div class="browse-header-title">{"Letters: business. Place of sender: Alexandria; " * 4}</div></div></div>
<div class="browse-card-side"><div class="browse-card-goto"><div class="browse-card-goto-field"><input class="q-field__native"></div>
{_button("Pick from the shelf", "browse-card-shelf")}{_button("", "browse-card-recent")}{_button("Start over", "browse-card-start-over")}</div>
<div class="browse-card-end"><span class="browse-card-links">{_button("Parallels Search", "browse-icon-collapse")}<a>Ktiv</a><span><a>PGP</a></span></span>
<span class="browse-card-acts">{_button("")}{_button("")}{_button("")}</span></div></div>
</div></div></div></body></html>"""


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


def _on_page(browser, width, script, touch=False, page_html=None):
    context = browser.new_context(viewport={'width': width, 'height': 500}, has_touch=touch, is_mobile=touch)
    page = context.new_page()
    page.set_content(page_html or _html())
    seen = page.evaluate(script)
    context.close()
    return seen


_WORDS = """() => {
    const shown = (e) => e.getClientRects().length && e.getBoundingClientRect().width > 2;
    const words = (e) => { const r = document.createRange(); r.selectNodeContents(e); const b = r.getBoundingClientRect(); return b.top + b.height / 2; };
    const path = [...document.querySelector('.browse-shelf-place').children].filter(shown);
    return { path: path.map((e) => e.innerText), middles: path.map(words), library: !!shown(document.querySelector('.browse-h2-lib')) }; }"""

# Each piece's box: what lies over another, what is past the card's edges, and how many columns there are.
_BOXES = """() => {
    const box = (s) => { const b = document.querySelector(s).getBoundingClientRect(); return { l: b.left, r: b.right, t: b.top, b: b.bottom }; };
    const names = ['.browse-card-foot', '.browse-h2-sm', '.browse-card-pager', '.browse-header-titlebox', '.browse-card-goto',
                   '.browse-card-links', '.browse-card-acts'];
    const boxes = names.map((n) => [n, box(n)]), card = box('#card'), over = [], out = [];
    boxes.forEach(([n, a], i) => {
        if (a.l < card.l || a.r > card.r + 0.5 || a.b > card.b) out.push(n);
        for (const [m, c] of boxes.slice(i + 1))
            if (Math.min(a.r, c.r) - Math.max(a.l, c.l) > 1 && Math.min(a.b, c.b) - Math.max(a.t, c.t) > 1) over.push([n, m]); });
    return { over, out, sideways: document.documentElement.scrollWidth > window.innerWidth,
             beside: box('.browse-card-goto').t < box('.browse-h2-sm').t, height: card.b - card.t,
             path: document.querySelector('.browse-shelf-place').getBoundingClientRect().height }; }"""


@pytest.mark.parametrize('direction', ['ltr', 'rtl'])
@pytest.mark.parametrize('shelfmark', [_SHELFMARK, 'Ms. Genizah 82.313.1.19a-b (f. 27)'])
def test_nothing_on_the_card_lies_over_anything_else_at_any_width(browser, shelfmark, direction):
    # the go-to box lay over a long shelfmark on a narrow window
    page_html = _html(shelfmark, direction=direction)
    for width in (641, 660, 700, 740, 780, 820, 900, 960, 1024, 1100, 1240, 1400, 1920):
        seen = _on_page(browser, width, _BOXES, page_html=page_html)
        assert (seen['over'], seen['out'], seen['sideways']) == ([], [], False), (width, seen)
        assert seen['path'] < 30, (width, 'the path is one line', seen)


def test_a_wide_card_has_the_controls_beside_the_shelfmark_and_a_narrow_one_under_it(browser):
    narrow, wide = (_on_page(browser, width, _BOXES) for width in (700, 1300))
    assert (narrow['beside'], wide['beside']) == (False, True)
    assert wide['height'] < narrow['height']


def _tapped(browser, shelfmark, taps=1):
    """The shelfmark on a phone after so many taps on it: is it cut, is it inside the card, is it open."""
    return _on_page(browser, 375, """() => {
        const box = document.querySelector('.browse-header-h2'), tap = %s, card = document.getElementById('card').getBoundingClientRect();
        for (let i = 0; i < %d; i++) tap({ currentTarget: box });
        const h = box.querySelector('h2'), words = document.createRange(); words.selectNodeContents(document.querySelector('.browse-h2-sm'));
        const b = words.getBoundingClientRect();
        return { cut: h.scrollWidth > h.clientWidth, inside: b.left >= card.left && b.right <= card.right && b.bottom <= card.bottom,
                 open: box.classList.contains('is-open'), sideways: document.documentElement.scrollWidth > window.innerWidth }; }"""
                    % (_SHELFMARK_TAP_JS, taps), page_html=_html(shelfmark))


@pytest.mark.parametrize('shelfmark', ['Ms. Genizah 82.313.1.19a-b (f. 27), the second of two', 'Ms. ' + '82.313.1.19a-b/' * 6])
def test_a_tap_shows_the_whole_of_a_shelfmark_that_a_phone_cuts_and_another_cuts_it_again(browser, shelfmark):
    assert _tapped(browser, shelfmark, 0)['cut']
    assert _tapped(browser, shelfmark) == {'cut': False, 'inside': True, 'open': True, 'sideways': False}
    assert _tapped(browser, shelfmark, 2) == _tapped(browser, shelfmark, 0)


def test_a_tap_on_a_shelfmark_that_is_whole_changes_nothing(browser):
    assert _tapped(browser, 'T-S 8') == _tapped(browser, 'T-S 8', 0) and not _tapped(browser, 'T-S 8')['cut']


def test_a_shelfmark_longer_than_the_card_breaks_and_a_shorter_one_does_not(browser):
    lines = """() => Math.round(document.querySelector('.browse-h2-sm').getBoundingClientRect().height / 32)"""
    assert _on_page(browser, 700, lines, page_html=_html('Ms. Genizah 82.313.1.19a-b (f. 27)')) == 1
    long = _html('A former owner of many manuscripts, the second collection, Ms. 82.313.1.19a-b')
    assert _on_page(browser, 660, lines, page_html=long) == 2
    seen = _on_page(browser, 660, _BOXES, page_html=long)
    assert (seen['over'], seen['out'], seen['sideways']) == ([], [], False)


@pytest.mark.parametrize('width, touch', [(700, False), (700, True), (760, True), (1300, False)])
def test_the_links_of_the_path_are_in_line_with_the_signs_between_them(browser, width, touch):
    middles = _on_page(browser, width, _WORDS, touch)['middles']
    assert len(middles) >= 4 and max(middles) - min(middles) < 2, middles


def test_a_narrow_card_says_each_thing_once_and_a_wide_one_has_the_whole_path(browser):
    narrow, wide = _on_page(browser, 700, _WORDS), _on_page(browser, 1300, _WORDS)
    assert narrow['path'] == ['Cambridge, University Library', '\u203a', 'T-S 6F - 8K', '\u203a', 'T-S 8J20']
    assert wide['path'][0] == 'Browse by Shelfmark' and wide['path'][-1] == _SHELFMARK
    # the library is the path's first step, so the heading is the shelfmark alone, at every width
    assert (narrow['library'], wide['library']) == (False, False)


def test_at_a_former_owners_place_the_card_keeps_the_library_and_the_number(browser):
    for width in (700, 1300):
        seen = _on_page(browser, width, _WORDS, page_html=_html(repeats=''))
        assert seen['library'] and _SHELFMARK in seen['path']
