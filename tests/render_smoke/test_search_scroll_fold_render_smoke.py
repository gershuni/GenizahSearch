# -*- coding: utf-8 -*-
"""The search form folds on scroll through the server, never by script in the page.

Scrolling the results down folds the form into its one-line strip. The fold was
done by the page's script, writing ``display`` on the form and on the strip,
while the server's own styles for both still said "form shown, strip hidden".
The next redraw of that part of the page (another search, say) put the strip
back to the server's ``display: none`` and left the form under the script's:
neither the form nor the strip, until a reload (seen in production 2026-12-13;
the page's inline styles showed exactly that pair). The scroll now only asks
(``search_panel_fold``), and the server folds with the same ``collapse_panel``
the strip's own controls use, so its styles say what is shown.

In tests/render_smoke/ because it enters the app lifespan (the harness is
tests/render_smoke/test_search_url_open_dispatch.py's).
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from nicegui import ui
from nicegui.testing.user_interaction import UserInteraction

from tests.render_smoke.test_search_url_open_dispatch import (
    _app, _connect, _elements, _get_page, _run,
)

REPO = Path(__file__).resolve().parents[2]
QUERY = 'שבת קודש'


class _Engine:
    """Finds nothing: the fold does not depend on results."""

    def parse_query_syntax(self, query, responsa_mode=False):
        return None, query

    def execute_search(self, query_str, mode, gap, **kwargs):
        return []

    def words_occur(self, query):
        return False


def _panel(user, marker):
    return next(e for e in _elements(user, ui.card) if marker in e.classes)


def _shown(card) -> bool:
    """What the server's own style says (a redraw puts exactly this back)."""
    return not str(card.style.get('display', '')).startswith('none')


def test_the_scroll_fold_is_done_by_the_server():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)   # the page's deferred loaders
            form = _panel(user, 'search-panel-expanded')
            strip = _panel(user, 'search-panel-collapsed')
            box = next(e for e in _elements(user, ui.input) if 'data-gs-primary-search' in e.props)
            with user.client:
                box.value = QUERY
            seen['before'] = (_shown(form), _shown(strip))
            page = UserInteraction(user, {user.client.layout}, None)
            page.trigger('search_panel_fold')
            await asyncio.sleep(0.05)
            seen['folded'] = (_shown(form), _shown(strip))
            with user.client:
                seen['strip_text'] = [e.text for e in strip.descendants() if isinstance(e, ui.label)]
            # The scroll goes on and asks again: nothing changes.
            page.trigger('search_panel_fold')
            await asyncio.sleep(0.05)
            seen['asked_again'] = (_shown(form), _shown(strip))
            # The strip's own button opens the form; a later scroll folds it again.
            expand = next(b for b in strip.descendants()
                          if isinstance(b, ui.button) and b.props.get('icon') == 'expand_more')
            UserInteraction(user, {expand}, None).click()
            await asyncio.sleep(0.05)
            seen['opened'] = (_shown(form), _shown(strip))
            page.trigger('search_panel_fold')
            await asyncio.sleep(0.05)
            seen['folded_again'] = (_shown(form), _shown(strip))

    _run(go)
    assert seen['before'] == (True, False), seen
    assert seen['folded'] == (False, True), 'the scroll must fold the form in the server\'s styles'
    assert QUERY in seen['strip_text'], 'the strip names the query it folded'
    assert seen['asked_again'] == (False, True), seen
    assert seen['opened'] == (True, False), seen
    assert seen['folded_again'] == (False, True), seen


def test_the_scroll_script_asks_and_writes_no_display():
    """A display written by the page's script lasts only until the next redraw."""
    search = (REPO / 'web/pages/search.py').read_text(encoding='utf-8')
    script = search[search.index('async def setup_scroll_collapse('):search.index('async def setup_space_scroll(')]
    assert "emitEvent('search_panel_fold')" in script
    assert 'cssText' not in script, 'the script must not set the panels\' styles'
    assert '.style.display' not in script, 'the script must not set the panels\' display'
