# -*- coding: utf-8 -*-
"""Browse by Identification: the window that goes through the manuscripts listed, one at a time.

It is the search page's Quick View (``web/pages/search_results.py::open_advanced_dialog``): the image and
the text side by side, the arrow keys, full screen, the details. What a list adds (``WindowHost``):

* the header says where in the list the reader is ("4 of 8,424 shelfmarks") and what the list is of
  ("Domain: Letters, Library: Cambridge University Library"), has a box to select the manuscript, and
  how many are selected, which opens what they are and what can be done with them
  (``catalog_selection.ChosenButton``);
* under it, on the same ground, a strip of the manuscripts around this one, each with its own box, the
  selected ones marked; a press shows that one (not on a phone, whose screen the text needs). What is of
  the manuscript itself, its pages among it, is all below;
* a button of the header gives the manuscript more room: the strip goes, and the manuscript's own bars
  become one line, its name and its pages (``.cat-less``, common.css). So it stays until they are asked for;
* a manuscript opens on the image that its picture in the list shows (``opens_on``);
* after the last manuscript of the list's page comes the next page, which the list behind turns to.
"""
from __future__ import annotations

import html
import json
from types import SimpleNamespace
from typing import Callable, Optional

from nicegui import ui

from shared.shelfmark_tree_details import is_microfilm, opening_image
from web.components.shelfmark_tree_picker import _opening
from web.components.shelfmark_tree_picker import _THUMB_WIDTH as THUMB_WIDTH
from web.components.shelfmark_tree_picker import _THUMBS_JS as THUMBS_JS
from web.pages.catalog_rows import PRESS_JS, TICK_JS, ManuscriptList, image_html, tick_html
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import tr
from web.verbatim import ATTR as VERBATIM_ATTR


#: Whether the reader has put the strip and the bars away.
LESS_KEY = 'catalog_window_less'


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


def opens_on(service, sys_id: str, library: str) -> dict:
    """Which page the window opens a manuscript on, as ``get_browse_page`` is asked for one: that of the
    image its picture in the list shows, the first but for a microfilm (``opening_image``: its middle
    one, past the START target). By the image's number, not its place among the pages: an image without
    a text, as a START target often is, has no page. Blocking."""
    if not is_microfilm(library):
        return {'p_num': 1}
    from genizah_core import get_volumes_for_sys_id
    known, at = _opening(sys_id)
    if not known:                              # NLI does not say how many: as many as the index has
        at = opening_image(library, service.page_count(sys_id) or 0)
    if not at:
        return {'p_num': 1}
    volumes = get_volumes_for_sys_id(sys_id)   # the picture is of the first one
    return {'p_num': at + 1, 'volume_ie': next((v['ie_id'] for v in volumes if v['suffix'] == 1), None)}


def strip_html(rows: list, chosen) -> str:
    return ''.join(
        f'<div class="cat-strip-item" data-id="{html.escape(row["sys_id"], quote=True)}">'
        f'{tick_html(row, row["sys_id"] in chosen)}'
        f'<button type="button" data-act="open">{image_html(row, THUMB_WIDTH["s"])}'
        f'<bdi dir="ltr" {VERBATIM_ATTR}>{html.escape(row["shelfmark"])}</bdi></button></div>' for row in rows)


class WindowHost:
    """What Quick View asks of the page whose list it goes through."""

    surface = 'catalog'

    def __init__(self, listed: ManuscriptList, rows: list, *, place: Callable, title: str, draw_chosen: Callable,
                 open_chosen: Callable, on_closed: Callable, more: Optional[Callable] = None,
                 turn: Optional[Callable] = None, dictionaries=None):
        """``rows``: the ones to go through; ``title``: what they are. ``place(idx)``: what the header
        says of one. ``draw_chosen(on_open=)`` draws the ``ChosenButton``; ``open_chosen(sys_id)`` opens
        the window of the selected ones instead, at that one.
        ``more(direction)``: whether the list goes on past its end; ``turn(direction)`` then turns the
        list's page and answers the new page's rows (awaited)."""
        self._listed, self._place, self._more, self._turn = listed, place, more, turn
        self._title, self._draw_chosen, self._open_chosen, self._on_closed = title, draw_chosen, open_chosen, on_closed
        self._at = 0
        self._chosen = self._tick = self._strip = self._go = self._close = self._card = None
        # What Quick View keeps of a search, for a list that is none.
        self.search = SimpleNamespace(dictionaries=dictionaries, quick_view_opened=0, title_translations={},
                                      printed_ids=set(), translation_data={})
        self._take(rows)

    def _take(self, rows: list) -> None:
        """These are the ones to go through now."""
        self.rows = rows
        self._listed.elsewhere = [] if rows is self._listed.rows else rows
        self.search.displayed_results = self.search.trail_results = [_result(row) for row in rows]
        self.search.printed_ids |= {row['sys_id'] for row in rows if row['printed']}
        # Browse's bar to the list (web/components/results_trail.py)
        self.search.trail_token, self.search.trail_first = rows[0].get('trail') or (None, 0)
        self.search.trail_size = len(rows)

    def open(self, index: int) -> None:
        from web.pages.search_results import open_advanced_dialog
        self._at = index
        open_advanced_dialog(self.search, None, index, self.search.displayed_results[index], host=self)

    # -- asked by the window --------------------------------------------------------------------

    def label(self, idx: int) -> str:
        return self._place(idx)

    def opens_on(self, service, sys_id: str) -> dict:
        return opens_on(service, sys_id, next((row['library'] for row in self.rows if row['sys_id'] == sys_id), ''))

    def more(self, direction: int) -> bool:
        return self._more is not None and self._more(direction)

    async def turn(self, direction: int) -> Optional[list]:
        """The list's next page (or the one before), as the window's results."""
        rows = await self._turn(direction)
        if not rows:
            return None
        self._take(rows)
        self._draw_strip()
        return self.search.displayed_results

    def draw_head(self, *, close: Callable, card: ui.element) -> None:
        self._close, self._card = close, card
        ui.label(self._title).classes('cat-win-title').mark('catalog-window-title').props['title'] = self._title
        with ui.element('label').classes('cat-win-tick') as self._tick_box:
            self._tick = ui.html('', sanitize=False).mark('catalog-window-tick')
            self._tick.on('change', self._ticked, js_handler=TICK_JS)
            ui.label(tr('Select this one')).classes('cat-win-words')
        self._chosen = self._draw_chosen(on_open=self._chosen_pressed)
        self._chosen.button.classes('cat-win-chosen')
        self._less = ui.button(on_click=lambda: self._put_away(not safe_user_get(LESS_KEY, False))).props(
            'flat round dense color=white size=sm').classes('cat-win-less').mark('catalog-window-less')

    def _put_away(self, less: bool) -> None:
        """The strip and the bars out of the way, or back."""
        safe_user_set(LESS_KEY, less)
        self._say_less(less)

    def _say_less(self, less: bool) -> None:
        self._card.classes(**{'add' if less else 'remove': 'cat-less'})
        self._strip_box.set_visibility(not less)
        words = tr('Show the toolbars') if less else tr('Hide the toolbars')
        self._less.props(f'icon=keyboard_arrow_{"down" if less else "up"} title="{words}" aria-label="{words}" '
                         f'aria-expanded={"false" if less else "true"}')
        if not less:
            self._strip.client.run_javascript(THUMBS_JS)
            self._now_in_strip()

    def _chosen_pressed(self, sys_id: str):
        """A shelfmark's name pressed in the panel: the window shows it."""
        at = next((i for i, row in enumerate(self.rows) if row['sys_id'] == sys_id), None)
        if at is not None:
            return self._go(at)
        self._close()
        return self._open_chosen(sys_id)

    def draw_strip(self, *, go: Callable) -> None:
        def pressed(event):
            sid = (event.args or {}).get('id') if isinstance(event.args, dict) else None
            at = next((i for i, row in enumerate(self.rows) if row['sys_id'] == sid), None)
            return go(at) if at is not None else None

        self._go = go
        with ui.element('div').classes('cat-strip') as self._strip_box:
            self._strip = ui.html('', sanitize=False).classes('cat-strip-row').props(
                f'role=group aria-label="{tr("The manuscripts around this one")}"').mark('catalog-window-strip')
            self._strip.on('click', pressed, js_handler=PRESS_JS)
            self._strip.on('change', self._ticked, js_handler=TICK_JS)
        self._draw_strip()
        self._say_less(bool(safe_user_get(LESS_KEY, False)))

    def shown(self, idx: int) -> None:
        """The window shows the manuscript at *idx*."""
        self._at = idx
        row = self.rows[idx]
        self._tick.set_content(tick_html(row, row['sys_id'] in self._listed.chosen))
        self._tick_box.set_visibility(True)
        self.say_chosen()
        self._now_in_strip()

    def left(self) -> None:
        """The window shows a manuscript of the shelf beside the list's (quick_view_shelf.py): it has no box."""
        self._tick_box.set_visibility(False)

    def _now_in_strip(self) -> None:
        """The strip has the manuscript shown in its middle, marked."""
        row = self.rows[self._at]
        # its row is drawn after this message when the window opens or its page turns
        self._strip.client.run_javascript(
            f"setTimeout(() => {{ const strip = document.getElementById('{self._strip.html_id}'); if (!strip) return;"
            f" strip.querySelectorAll('.is-now').forEach(e => e.classList.remove('is-now'));"
            f" const now = strip.querySelector('[data-id={json.dumps(row['sys_id'])}]:not(input)'); if (!now) return;"
            f" now.classList.add('is-now'); const box = strip.getBoundingClientRect(), at = now.getBoundingClientRect();"
            f" strip.scrollBy({{left: at.left + at.width / 2 - box.left - box.width / 2, behavior: 'smooth'}}); }}, 60)")

    def closed(self) -> None:
        self._listed.elsewhere = []
        self._listed.bring_into_view(self.rows[self._at]['sys_id'])
        self._on_closed()

    def say_chosen(self) -> None:
        """How many are selected, in the header."""
        if self._chosen is not None and not self._chosen.button.is_deleted:
            self._chosen.show()

    # -- its own --------------------------------------------------------------------------------

    def _draw_strip(self) -> None:
        self._strip.set_content(strip_html(self.rows, self._listed.chosen))
        self._strip.client.run_javascript(THUMBS_JS)

    def _ticked(self, event) -> None:
        args = event.args if isinstance(event.args, dict) else {}
        row = next((row for row in self.rows if row['sys_id'] == args.get('id')), None)
        if row is not None:
            self._listed.tick(row, bool(args.get('on')), shown=True)
