# -*- coding: utf-8 -*-
"""Browse's results bar, its ways back (web/components/results_trail.py::_back_js) in a real browser:
Chromium through Python's Playwright, skipped where it is missing. A routed origin stands in for the
site, its search page's address kept in localStorage as the search page keeps it.

* back to the search results: the address kept for the list, without ``qv`` (one kept in it would
  open Quick View again);
* back to Quick View: that address with ``qv=<place>:<sys_id>``;
* nothing kept (another browser, an old list): the bar's own page, with ``qv`` for Quick View.
"""
from __future__ import annotations

import pytest

from web.components import results_trail as rt

ORIGIN = 'http://gs.test'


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


def _went(browser, js, kept=None):
    """Where ``js`` sends Browse, with ``kept`` as the search page's kept address."""
    page = browser.new_page()
    page.route(f'{ORIGIN}/**', lambda route: route.fulfill(status=200, content_type='text/html',
                                                          body='<!doctype html><html><body></body></html>'))
    page.goto(f'{ORIGIN}/browse?sys_id=1&trail=tok12345&r=1')
    if kept is not None:
        page.evaluate("v => localStorage.setItem('gs-trail-back', JSON.stringify({tok12345: v}))", kept)
    with page.expect_navigation():
        page.evaluate(js)
    url = page.url
    page.close()
    return url[len(ORIGIN):]


def test_back_to_the_search_results_drops_a_kept_qv(browser):
    assert _went(browser, rt._back_js('tok12345'), '/search?q=abc&mode=exact&qv=0%3A5') == '/search?q=abc&mode=exact'
    assert _went(browser, rt._back_js('tok12345'), '/search?q=abc') == '/search?q=abc'


def test_back_to_quick_view_adds_its_result_to_the_kept_address(browser):
    js = rt._back_js('tok12345', '/search', '1:990051700020205171')
    assert _went(browser, js, '/search?q=abc&mode=exact&qv=0%3A5') == \
        '/search?q=abc&mode=exact&qv=1%3A990051700020205171'


def test_with_nothing_kept_it_is_the_bar_s_own_page(browser):
    assert _went(browser, rt._back_js('tok12345', '/search', '1:99')) == '/search?qv=1%3A99'
    assert _went(browser, rt._back_js('tok12345')) == '/search'
    # an address kept for another page is not taken
    assert _went(browser, rt._back_js('tok12345', '/parallels'), '/search?q=abc') == '/parallels'
