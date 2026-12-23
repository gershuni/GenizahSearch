# -*- coding: utf-8 -*-
"""The words of the search shown stay at the top while its results scroll
(web/pages/search_words_bar.py): in the page-number row of the results bar, or, on a phone, in that
row alone. They are the search's own words, not what is typed in the box since; a click goes back to
the box. Where the row stands and when the words show is common.css with the watching script."""
from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest

from tests.test_search_one_scroll import _answer_with_rows, _click, _with_class
from tests.test_web_translations_search import _serve_editions_and_translations, _stub_engine
from tests.test_web_variant_settings_per_visitor import (  # noqa: F401  (server is a fixture)
    run, server, submit, wait_for_payloads,
)

REPO = Path(__file__).resolve().parent.parent
WORD = 'שלום'


@pytest.mark.parametrize('last_run,box,mode,shown', [
    ({'query': WORD, 'page_mode': 'variants'}, 'typed since', 'exact', (WORD, 'Variants')),
    ({'query': WORD, 'mode': 'literal'}, '', 'fuzzy', (WORD, 'Exact')),
    (None, ' restored ', 'Title', ('restored', 'Title')),       # an old history entry: its run is unknown
    (None, None, None, ('', '')),
])
def test_the_words_are_those_of_the_search_shown(last_run, box, mode, shown, monkeypatch):
    from web.pages import search_words_bar
    monkeypatch.setattr(search_words_bar, 'tr', lambda text: text)
    assert search_words_bar.shown_words(last_run, box, mode) == shown


def _bar(user):
    """(words, mode, shown, aria-label) of the words in the bar, and the button itself."""
    from nicegui import ui
    with user._client:
        button = next(e for e in user._client.elements.values() if 'search-words' in e.classes)
        words, mode = [e.text for e in button.descendants() if isinstance(e, ui.label)][:2]
    return (words, mode, button.visible, button.props.get('aria-label')), button


@pytest.mark.usefixtures('server')
def test_the_bar_shows_the_search_that_ran_and_a_click_opens_the_folded_form(server, monkeypatch):  # noqa: F811
    import web.pages.search as search_page
    from nicegui import ui
    from nicegui.client import Client
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    _answer_with_rows(server, 60)
    seen, scripts, focused = {}, [], []
    real_js, real_method = Client.run_javascript, ui.input.run_method

    def scripted(self, code, *args, **kwargs):
        scripts.append(code)
        return real_js(self, code, *args, **kwargs)

    def method(self, name, *args, **kwargs):
        focused.append((name, 'data-gs-primary-search' in self.props))
        return real_method(self, name, *args, **kwargs)
    monkeypatch.setattr(Client, 'run_javascript', scripted)
    monkeypatch.setattr(ui.input, 'run_method', method)

    async def driver(a):
        await a.open('/search')
        seen['before'] = _bar(a)[0][2]
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(1.0)
        with a._client:
            box = next(e for e in a._client.elements.values()
                       if isinstance(e, ui.input) and 'data-gs-primary-search' in e.props)
            box.value = 'typed "since"'
            row = _with_class(a, ui.element, 'results-top-row')[0]
            seen['in_bar'] = 'results-sticky' in row.parent_slot.parent.classes
            seen['pager_beside'] = any(isinstance(e, ui.pagination) for e in row.descendants())
        seen['after'], button = _bar(a)
        seen['translate'] = {name: _with_class(a, ui.label, f'search-words-{name}')[0].props.get('translate')
                             for name in ('text', 'mode')}
        fold = [b for b in a._client.elements.values() if isinstance(b, ui.button)
                and b._props.get('icon') == 'expand_less'][0]
        _click(a, fold)
        seen['folded'] = _with_class(a, ui.card, 'search-panel-expanded')[0].style.get('display')
        del scripts[:], focused[:]
        _click(a, button)
        await asyncio.sleep(0.1)
        seen['open'] = _with_class(a, ui.card, 'search-panel-expanded')[0].style.get('display')
        seen['scripts'], seen['focused'] = list(scripts), list(focused)

    run(driver, count=1)
    assert seen['before'] is False, 'no search yet: no words'
    assert seen['after'] == (WORD, 'Exact', True, f'Edit search: {WORD}'), seen['after']
    assert seen['in_bar'] and seen['pager_beside'], seen
    # a browser's translation leaves the query as typed; the mode's name is interface
    assert seen['translate'] == {'text': 'no', 'mode': None}, seen['translate']
    assert 'none' in seen['folded'] and 'block' in seen['open'], seen
    assert any('scrollTo(0, 0)' in s for s in seen['scripts']), seen['scripts']
    assert ('focus', True) in seen['focused'], seen['focused']


def _rule(css, selector, start=0):
    """The declarations of the rule for exactly *selector*."""
    found = re.search(r'(?:^|\n)\s*' + re.escape(selector) + r' \{([^}]*)\}', css[start:])
    assert found, selector
    return found.group(1)


def test_the_words_show_once_the_form_is_away_and_the_phone_keeps_their_row():
    from web.pages.search_words_bar import WATCH_FORM_JS
    css = (REPO / 'web/static/common.css').read_text(encoding='utf-8')
    for name in ('search-form-away', 'search-count-away'):
        assert f"'{name}'" in WATCH_FORM_JS and f'html.{name} ' in css, name
    for watched in ('search-panel-container', 'results-header'):
        assert f"'.{watched}'" in WATCH_FORM_JS
        assert watched in (REPO / 'web/pages/search.py').read_text(encoding='utf-8')
    assert 'visibility: hidden' in _rule(css, '.search-words'), 'they keep their room while hidden'
    assert 'visibility: visible' in _rule(css, 'html.search-form-away .search-words')
    # one page of results: the row takes no room of its own
    assert 'margin-bottom: calc(-1 * var(--row))' in _rule(css, '.results-top-row:has(.results-top-pager.hidden)')
    phone = css.index(".results-sticky { display: contents; }")
    assert css.rfind('@media (max-width: 640px)', 0, phone) > css.rfind('\n}\n', 0, phone), 'on a phone only'
    row = _rule(css, '.results-top-row', phone)
    assert 'position: sticky' in row and 'top: 64px' in row
    assert '.q-layout:has(.q-header--hidden) .results-top-row { top: 0; }' in css, 'the header hides, the row goes up'


def test_the_space_key_pages_by_what_shows_under_the_last_row():
    search = (REPO / 'web/pages/search.py').read_text(encoding='utf-8')
    assert "var bar = document.querySelector('.results-top-row');" in search
