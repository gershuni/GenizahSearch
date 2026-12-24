# -*- coding: utf-8 -*-
"""Browse by Identification: the window that goes through the manuscripts listed, one at a time.

It is the search page's Quick View (``web/pages/search_results.py::open_advanced_dialog``): the image and
the text side by side, the arrow keys, full screen, the details. What a list adds (``WindowHost``):

* the header says where in the list the reader is ("4 of 8,424 shelfmarks"), and has a box to select
  the manuscript;
* under the image and the text, a strip of the manuscripts around it, each with its own box; a press
  shows that one (not on a phone, whose screen the text needs);
* after the last manuscript of the list's page comes the next page, which the list behind turns to.
"""
from __future__ import annotations

import html
import json
from types import SimpleNamespace
from typing import Callable, Optional

from nicegui import ui

from web.components.shelfmark_tree_picker import _THUMB_WIDTH as THUMB_WIDTH
from web.components.shelfmark_tree_picker import _THUMBS_JS as THUMBS_JS
from web.pages.catalog_rows import PRESS_JS, TICK_JS, ManuscriptList, image_html, tick_html
from web.translations import is_rtl, tr
from web.verbatim import ATTR as VERBATIM_ATTR


def prepare_page():
    """What the window needs in the page's head, from the page's build: its image viewer and the
    dictionaries of this reader (``web/components/dictionary_lookup.py``), which it returns."""
    from shared.arabic_service import get_arabic_service
    from shared.blau_service import get_blau_service
    from shared.friedman_service import get_friedman_service
    from web.analytics import posthog_capture
    from web.auth_state import GlobalAuthState
    from web.components.dictionary_lookup import DictionaryLookup
    from web.pages.quick_view_bars import viewer_head_html
    ui.add_head_html(viewer_head_html())
    dictionaries = DictionaryLookup(get_blau_service(), get_arabic_service(), get_friedman_service(),
                                    editor=GlobalAuthState.is_editor(), capture=posthog_capture)
    dictionaries.head()
    return dictionaries


def _result(row: dict) -> dict:
    """The row as Quick View takes a search result."""
    return {'display': {'id': row['sys_id'], 'shelfmark': row['shelfmark'], 'title': row['about'], 'img': '1',
                        'library_code': row['library'], 'source': ''},
            'snippet': '', 'full_text': ''}


def strip_html(rows: list, chosen) -> str:
    return ''.join(
        f'<div class="cat-strip-item" data-id="{html.escape(row["sys_id"], quote=True)}">'
        f'{tick_html(row, row["sys_id"] in chosen)}'
        f'<button type="button" data-act="open">{image_html(row, THUMB_WIDTH["s"])}'
        f'<bdi dir="ltr" {VERBATIM_ATTR}>{html.escape(row["shelfmark"])}</bdi></button></div>' for row in rows)


class WindowHost:
    """What Quick View asks of the page whose list it goes through."""

    surface = 'catalog'

    def __init__(self, listed: ManuscriptList, rows: list, *, place: Callable, more: Optional[Callable] = None,
                 turn: Optional[Callable] = None, dictionaries=None):
        """``rows``: the ones to go through. ``place(idx)``: what the header says of one.
        ``more(direction)``: whether the list goes on past its end; ``turn(direction)`` then turns the
        list's page and answers the new page's rows (awaited)."""
        self._listed, self.rows, self._place, self._more, self._turn = listed, rows, place, more, turn
        self._at = 0
        self._count = self._tick = self._strip = None
        # What Quick View keeps of a search, for a list that is none.
        self.search = SimpleNamespace(
            displayed_results=[_result(row) for row in rows], dictionaries=dictionaries, quick_view_opened=0,
            trail_results=None, trail_token=None, trail_size=None, title_translations={}, printed_ids={
                row['sys_id'] for row in rows if row['printed']}, translation_data={})

    def open(self, index: int) -> None:
        from web.pages.search_results import open_advanced_dialog
        self._at = index
        open_advanced_dialog(self.search, None, index, self.search.displayed_results[index], host=self)

    # -- asked by the window --------------------------------------------------------------------

    def label(self, idx: int) -> str:
        return self._place(idx)

    def more(self, direction: int) -> bool:
        return self._more is not None and self._more(direction)

    async def turn(self, direction: int) -> Optional[list]:
        """The list's next page (or the one before), as the window's results."""
        rows = await self._turn(direction)
        if not rows:
            return None
        self.rows = rows
        self.search.displayed_results = [_result(row) for row in rows]
        self.search.printed_ids |= {row['sys_id'] for row in rows if row['printed']}
        self._draw_strip()
        return self.search.displayed_results

    def draw_head(self) -> None:
        with ui.element('label').classes('cat-win-tick'):
            self._tick = ui.html('', sanitize=False).mark('catalog-window-tick')
            self._tick.on('change', self._ticked, js_handler=TICK_JS)
            ui.label(tr('Select this one')).classes('cat-win-words')
        self._count = ui.label('').classes('cat-win-count')

    def draw_foot(self, *, go: Callable, step: Callable) -> None:
        before, after = ('chevron_right', 'chevron_left') if is_rtl() else ('chevron_left', 'chevron_right')

        def pressed(event):
            sid = (event.args or {}).get('id') if isinstance(event.args, dict) else None
            at = next((i for i, row in enumerate(self.rows) if row['sys_id'] == sid), None)
            return go(at) if at is not None else None

        with ui.element('div').classes('cat-strip'):
            ui.button(icon=before, on_click=lambda: step(-1)).props(f'flat round dense aria-label="{tr("Previous")}"')
            self._strip = ui.html('', sanitize=False).classes('cat-strip-row').mark('catalog-window-strip')
            self._strip.on('click', pressed, js_handler=PRESS_JS)
            self._strip.on('change', self._ticked, js_handler=TICK_JS)
            ui.button(icon=after, on_click=lambda: step(1)).props(f'flat round dense aria-label="{tr("Next")}"')
        self._draw_strip()

    def shown(self, idx: int) -> None:
        """The window shows the manuscript at *idx*."""
        self._at = idx
        row = self.rows[idx]
        self._tick.set_content(tick_html(row, row['sys_id'] in self._listed.chosen))
        self._say_count()
        # the strip's row is drawn after this message when the window opens or its page turns
        self._strip.client.run_javascript(
            f"setTimeout(() => {{ const strip = document.getElementById('{self._strip.html_id}'); if (!strip) return;"
            f" strip.querySelectorAll('.is-now').forEach(e => e.classList.remove('is-now'));"
            f" const now = strip.querySelector('[data-id={json.dumps(row['sys_id'])}]:not(input)'); if (!now) return;"
            f" now.classList.add('is-now'); const box = strip.getBoundingClientRect(), at = now.getBoundingClientRect();"
            f" strip.scrollBy({{left: at.left + at.width / 2 - box.left - box.width / 2, behavior: 'smooth'}}); }}, 60)")

    def closed(self) -> None:
        self._listed.bring_into_view(self.rows[self._at]['sys_id'])

    # -- its own --------------------------------------------------------------------------------

    def _draw_strip(self) -> None:
        self._strip.set_content(strip_html(self.rows, self._listed.chosen))
        self._strip.client.run_javascript(THUMBS_JS)

    def _ticked(self, event) -> None:
        args = event.args if isinstance(event.args, dict) else {}
        row = next((row for row in self.rows if row['sys_id'] == args.get('id')), None)
        if row is not None:
            self._listed.tick([row], bool(args.get('on')), shown=True)
            self._say_count()

    def _say_count(self) -> None:
        n = len(self._listed.chosen)
        self._count.set_text(tr('({n} selected)').format(n=f'{n:,}') if n else '')
