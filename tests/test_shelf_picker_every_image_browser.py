# -*- coding: utf-8 -*-
"""The web shelf picker's thumbnails with every image, in a real browser: which manuscripts' image lists
are asked for as the reader scrolls (``_THUMBS_JS`` on the tiles ``_others_html`` draws and the picker's own
CSS; the server's part is tests/render_smoke/test_shelf_picker_every_image_render_smoke.py).

A manuscript is asked for once one of its tiles stays in sight, its own or a grey place of its others: a
reader who stops below its own tile would otherwise look at grey places for good.
"""
from __future__ import annotations

import pytest

from web.components.shelfmark_tree_picker import (_CSS, _IMAGE_CLICK_JS, _IMAGE_DOUBLE_JS, _KEYS_JS, _THUMBS_JS,
                                                  _others_html)

MANUSCRIPTS = 12
PIXEL = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=='


def _tile(n: int) -> str:
    return (f'<div class="stp-tile" data-sys-id="s{n}"><div class="stp-thumb">'
            f'<img class="stp-lazy" data-src="{PIXEL}"></div><div class="stp-tcap">s{n}</div></div>')


def _page(every: bool) -> str:
    """Twelve manuscripts of nine images each at the largest size, one tile a row."""
    others = _others_html({'label': 'T-S 1.1'}, None, 9)
    tiles = ''.join(_tile(n) + (f'<div class="stp-others"><div>{others}</div></div>' if every else '')
                    for n in range(MANUSCRIPTS))
    return (f'<!doctype html><html><head><meta charset="utf-8"><style>{_CSS}</style></head><body>'
            f'<div id="grid" class="stp-list stp-gallery stp-size-xl{" stp-every" if every else ""}" '
            f'style="height:600px;width:480px;overflow-y:auto">{tiles}</div>'
            '<script>window.asked = []; document.getElementById("grid").addEventListener("stp-seen", '
            '(e) => window.asked.push(e.detail));</script></body></html>')


#: A tile of a manuscript (0: its own, 1-8: its grey places) brought to the top of the list.
_GO = """([n, k]) => {
  const grid = document.getElementById('grid'), own = document.querySelector(`[data-sys-id="s${n}"]`);
  const tile = k ? own.nextElementSibling.querySelectorAll('.stp-tile')[k - 1] : own;
  grid.scrollTop += tile.getBoundingClientRect().top - grid.getBoundingClientRect().top;
}"""


@pytest.fixture(scope='module')
def browser():
    sync = pytest.importorskip('playwright.sync_api')
    with sync.sync_playwright() as playwright:
        try:
            found = playwright.chromium.launch()
        except Exception as exc:   # noqa: BLE001 -- no browser on this machine
            pytest.skip(f'no browser: {exc}')
        yield found
        found.close()


@pytest.fixture
def opened(browser):
    pages = []

    def go(every=True):
        page = browser.new_page(viewport={'width': 800, 'height': 700})
        pages.append(page)
        page.set_content(_page(every))
        page.evaluate(_THUMBS_JS)
        if every:                               # the first one in sight: a browser just started takes its time
            page.wait_for_function('window.asked.length > 0')
        page.wait_for_timeout(500)
        return page
    yield go
    for page in pages:
        page.close()


def _asked(page) -> list:
    page.wait_for_timeout(500)
    return [sid for detail in page.evaluate('window.asked') for sid in detail]


def test_the_manuscript_in_sight_at_the_start_is_asked_for_once(opened):
    page = opened()
    assert _asked(page) == ['s0']               # its own tile and its first grey place are both in sight
    page.evaluate(_GO, [0, 3])                  # on among its places: not asked again
    assert _asked(page) == ['s0']


def test_a_reader_who_stops_below_a_manuscript_s_own_tile_has_its_images_asked_for(opened):
    page = opened()
    page.evaluate(_GO, [6, 4])
    own, grid = (page.locator(s).bounding_box() for s in ('[data-sys-id="s6"]', '#grid'))
    assert own['y'] + own['height'] < grid['y'] - 400, 'its own tile is far above'
    assert _asked(page) == ['s0', 's6']


def test_what_is_only_passed_is_not_asked_for(opened):
    page = opened()
    page.evaluate(_GO, [4, 4])
    page.wait_for_timeout(60)                   # seen by the browser, gone before the moment is up
    page.evaluate(_GO, [9, 4])
    assert _asked(page) == ['s0', 's9']


def test_its_own_tile_still_in_sight_asks_when_its_place_has_gone(opened):
    page = opened()
    page.evaluate(_GO, [5, 0])                  # its own tile and its first place in sight together
    page.wait_for_timeout(60)
    page.evaluate("() => document.querySelector('[data-sys-id=\"s5\"]').nextElementSibling.remove()")
    assert 's5' in _asked(page)


def test_places_drawn_again_ask_too(opened):
    """The text index's page counts come after the tiles: the grey places are drawn again for them."""
    page = opened()
    page.evaluate("""() => { document.querySelector('[data-sys-id="s7"]').nextElementSibling.innerHTML = ''; }""")
    page.evaluate("""(html) => {
      document.querySelector('[data-sys-id="s7"]').nextElementSibling.innerHTML = '<div>' + html + '</div>'; }""",
                  _others_html({'label': 'T-S 1.7'}, None, 9))
    page.evaluate(_THUMBS_JS)
    page.evaluate(_GO, [7, 5])
    assert _asked(page) == ['s0', 's7']


def _images(count: int, whole: bool) -> str:
    shown = range(1, count if whole else 8)
    return _others_html({'label': 'T-S 1.1'}, {
        'total': count, 'next': 8, 'left': 0 if whole else count - 8,
        'others': [(n, PIXEL) for n in shown]}, 1)


@pytest.fixture
def clickable(browser):
    """Four manuscripts of thirty images, eight shown, in the picker's card with its keyboard; the tiles' clicks
    are told to ``window.said``, and "+22 more" is answered as the server does: every image, a moment later."""
    page = browser.new_page(viewport={'width': 800, 'height': 700})
    tiles = ''.join(
        _tile(n).replace('class="stp-tile"', f'class="stp-tile" role="option" tabindex="-1" data-leaf="l{n}"')
        + f'<div class="stp-others"><div>{_images(30, False)}</div></div>' for n in range(4))
    page.set_content(
        f'<!doctype html><html><head><meta charset="utf-8"><style>{_CSS}</style></head><body><div class="stp-card">'
        '<div class="stp-leaves"><div id="grid" class="stp-list stp-gallery stp-size-m stp-every" '
        f'style="height:600px;width:640px;overflow-y:auto">{tiles}</div></div><p id="pane"></p></div></body></html>')
    page.evaluate(_KEYS_JS)
    page.evaluate("""([click, double, whole]) => {
      window.said = [];
      const as = (js, answer) => new Function('emit', 'return ' + js)(answer);
      document.querySelectorAll('.stp-others').forEach((others) => {
        others.addEventListener('click', as(click, (x) => {
          window.said.push(['click', x]);
          setTimeout(() => {
            if (x.more) { others.firstElementChild.innerHTML = whole; }
            document.getElementById('pane').innerHTML = '<b>' + x.image + '</b>';    // the details drawn
          }, 50);
        }));
        others.addEventListener('dblclick', as(double, () => window.said.push(['double'])));
      });
      window.__stpKeys.fix();
    }""", [_IMAGE_CLICK_JS, _IMAGE_DOUBLE_JS, _images(30, True)])
    page.wait_for_timeout(200)
    yield page
    page.close()


def _place(page, tile) -> tuple:
    box = tile.bounding_box()
    return round(box['x']), round(box['y']), page.evaluate("document.getElementById('grid').scrollTop")


def test_the_rest_come_where_the_reader_clicked(clickable):
    page = clickable
    more = page.locator('.stp-others').nth(1).locator('[data-more]')
    more.scroll_into_view_if_needed()
    page.wait_for_timeout(200)
    where = _place(page, more)
    more.click()
    page.wait_for_timeout(500)
    images = page.locator('.stp-others').nth(1).locator('[data-image]')
    assert images.count() == 29 and page.locator('[data-more]').count() == 3
    assert _place(page, images.nth(7)) == where, 'the ninth image is not where "+22 more" was'
    assert page.evaluate("document.activeElement.dataset.leaf") == 'l1'       # the arrows go on from there
    assert page.evaluate("document.getElementById('grid').style.overflowAnchor") == ''


def test_a_click_on_a_later_image_leaves_the_list_where_it_is(clickable):
    page = clickable
    page.evaluate("document.getElementById('grid').style.height = '200px'")   # its own tile out of sight
    image = page.locator('.stp-others').nth(2).locator('[data-image="7"]')
    image.scroll_into_view_if_needed()
    page.wait_for_timeout(200)
    where = _place(page, image)
    image.click()
    page.wait_for_timeout(500)
    assert page.evaluate('window.said') == [['click', {'image': '7', 'more': False}]]
    assert _place(page, image) == where
    assert page.evaluate("document.activeElement.dataset.leaf") == 'l2'


def test_a_double_click_on_the_rest_is_one_click_on_it(clickable):
    """By the second click an image stands where "+22 more" was: it is neither chosen again nor opened."""
    page = clickable
    others = page.locator('.stp-others').nth(1)
    others.locator('[data-more]').dblclick(delay=60)
    page.wait_for_timeout(900)
    assert page.evaluate('window.said') == [['click', {'image': '8', 'more': True}]]
    others.locator('[data-image="8"]').dblclick()                              # later: an image as any other
    assert [said[0] for said in page.evaluate('window.said')[1:]] == ['click', 'click', 'double']


def test_one_image_each_asks_for_no_list(opened):
    page = opened(every=False)
    page.evaluate(_GO, [6, 0])
    assert _asked(page) == []
    assert page.evaluate("""() => document.querySelector('[data-sys-id="s6"] img').getAttribute('src')""") == PIXEL
