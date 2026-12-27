# -*- coding: utf-8 -*-
"""The mark on a new control in a real browser (web/new_controls.py): what has it, that using the control
ends it for good, and that it takes no room."""
from __future__ import annotations

import pytest

from shared.whats_new_tour import Stop
from web import new_controls

pytestmark = pytest.mark.browser
_SITE = 'http://new.test/'
_BODY = """<!DOCTYPE html><html><head>{head}</head><body>
<div id="row" style="display:flex;width:max-content"><button id="a" class="q-btn" data-tour="a"><i class="q-icon">x</i></button>
<button id="b" class="q-btn" data-tour="b">B</button><button id="c" class="q-btn" data-tour="c">C</button>
<button id="d" class="q-btn" data-tour="d">D</button><button id="more" data-tour-opener="a d">More</button></div>
<div id="entry" class="q-item" data-new="a">A in the menu</div></body></html>"""
_DOT = "id => getComputedStyle(document.getElementById(id), '::after').content !== 'none'"


def _stop(key):
    return Stop(key, '99.0.0', 'browse', '/x', ('T', 'כ'), ('Text.', 'טקסט.'), mark=(key,))


@pytest.fixture(scope='module')
def browser():
    sync = pytest.importorskip('playwright.sync_api')
    with sync.sync_playwright() as playwright:
        found = playwright.chromium.launch()
        yield found
        found.close()


def _open(context, head):
    page = context.new_page()
    page.route('**/*', lambda route: route.fulfill(content_type='text/html', body=_BODY.format(head=head)))
    page.goto(_SITE)
    return page


def test_a_mark_goes_with_the_first_use_and_the_next_ones_turn_comes(browser):
    head, context = new_controls.head_html([_stop(key) for key in 'abcd']), browser.new_context()
    page = _open(context, head)

    def marked(page=page):
        return [name for name in ('a', 'b', 'c', 'd', 'more', 'entry') if page.evaluate(_DOT, name)]
    assert marked() == ['a', 'b', 'c', 'more', 'entry']
    page.click('#entry')                            # the menu's line is the same control
    assert marked() == ['b', 'c']
    page.click('#more')                             # opening the menu uses nothing in it
    again = _open(context, head)
    assert marked(again) == ['b', 'c', 'd', 'more']
    again.evaluate(new_controls.DROP_JS)
    assert marked(_open(context, head)) == ['a', 'b', 'c', 'more', 'entry']
    context.close()


def test_what_is_used_in_two_open_tabs_is_kept_of_both(browser):
    head, context = new_controls.head_html([_stop(key) for key in 'ab']), browser.new_context()
    one, two = _open(context, head), _open(context, head)
    one.click('#a')
    two.click('#b')
    assert [name for name in 'ab' if _open(context, head).evaluate(_DOT, name)] == []
    context.close()


def test_a_mark_takes_no_room(browser):
    context = browser.new_context()
    widths = [_open(context, head).evaluate("document.getElementById('row').getBoundingClientRect().width")
              for head in ('', new_controls.head_html([_stop('a')]))]
    assert widths[0] == widths[1]
    context.close()
