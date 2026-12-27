# -*- coding: utf-8 -*-
"""The Joins Lab's fragment: its image, its text and its known joins, one place, three tabs.

They used to stand one under another in the column beside the search, so the text and the known joins
were below the screen's foot and few saw them. The tabs share one box of a fixed height, with the
number of known joins on its tab.

* ``image_host`` holds the viewer (web/components/anchor_viewer.py), built again for each fragment
  with ``text_host=panel.text_host``: its transcription is the Text tab.
* ``joins_host`` holds the known joins (web/components/known_joins_group.py).
* ``show_page(viewer)`` follows the page on show: the heading, its link to Browse, the Text tab's arrows
  and page number.

The panel fetches nothing and keeps nothing between visits. Styles: ``.jl-frag`` in
web/static/common.css. Tests: tests/test_joins_fragment_panel.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from nicegui import ui

from web.clipboard import copy_text_to_clipboard
from web.translations import is_rtl, tr
from web.verbatim import PROPS as VERBATIM_PROPS

IMAGE, TEXT, JOINS = 'image', 'text', 'joins'
TABS = ((IMAGE, 'image', 'Image'), (TEXT, 'notes', 'Text'), (JOINS, 'link', 'Known joins'))
#: The transcription's sizes, in rem: the middle one first shown.
TEXT_SIZES = (0.95, 1.1, 1.25, 1.45, 1.7)
NO_TEXT = 'This page has no transcription here.'


class FragmentPanel:
    """Builds itself into the current slot. ``on_change``: the reader wants another fragment.
    ``on_write``: a comment on it, or a question about it to the other readers."""

    def __init__(self, *, on_change: Callable[[], Any], on_write: Callable[[], Any]) -> None:
        self.viewer: Optional[Any] = None
        self.tab = IMAGE
        self.joins_count: Optional[int] = None
        self._size = 2
        self._tabs: dict = {}
        self._panes: dict = {}
        rtl = is_rtl()
        with ui.element('div').classes('jl-frag').mark('joins-fragment-panel') as self.box:
            with ui.element('div').classes('jl-frag-head'):
                with ui.element('div').classes('jl-frag-names'):
                    self._heading = ui.label('').classes('jl-frag-shelfmark').props(f'dir=ltr {VERBATIM_PROPS}')
                    self._line = ui.label('').classes('jl-frag-line').props('dir=auto')
                # A real link to a new tab, as on the results' cards: Ctrl- and middle-click work.
                self._browse = ui.link(target='', new_tab=True).classes('no-underline').mark('joins-fragment-browse')
                with self._browse:
                    self._icon('menu_book', 'View in Browse')
                self._browse.set_visibility(False)
                self._icon('comment', 'Comment or ask', on_write).mark('joins-comment-or-ask')
                self.change_btn = ui.button(tr('Change'), icon='swap_horiz', on_click=on_change).props(
                    'flat dense no-caps').classes('jl-link').mark('joins-change-fragment').tooltip(
                    tr('Choose another fragment'))
            with ui.element('div').classes('jl-tabs').props('role=tablist'):
                for key, icon, label in TABS:
                    tab = ui.element('button').classes('jl-tab').props(
                        f'type=button role=tab data-testid=joins-tab-{key}').mark(f'joins-tab-{key}')
                    with tab:
                        ui.icon(icon).classes('jl-tab-icon')
                        ui.label(tr(label))
                        if key == JOINS:
                            self._count = ui.label('').classes('jl-count')
                            self._count.set_visibility(False)
                    tab.on('click', lambda _e=None, k=key: self.show(k))
                    self._tabs[key] = tab
            with ui.element('div').classes('jl-pane jl-pane-image') as pane:
                self.image_host = ui.column().classes('w-full gap-0')
            self._panes[IMAGE] = pane
            with ui.element('div').classes('jl-pane jl-pane-text') as pane:
                with ui.element('div').classes('jl-text-scroll'):
                    self.text_host = ui.element('div').classes('w-full')
                    self._no_text = ui.label(tr(NO_TEXT)).classes('jl-none')
                    self._no_text.set_visibility(False)
                with ui.element('div').classes('jl-text-bar'):
                    self._prev = self._icon('chevron_right' if rtl else 'chevron_left', 'Previous folio',
                                            lambda: self._step(-1))
                    self._page = ui.label('').classes('jl-page').props('dir=ltr')
                    self._next = self._icon('chevron_left' if rtl else 'chevron_right', 'Next folio',
                                            lambda: self._step(+1))
                    ui.element('span').classes('jl-grow')
                    self._smaller = self._icon('text_decrease', 'Smaller text', lambda: self._resize(-1))
                    self._larger = self._icon('text_increase', 'Larger text', lambda: self._resize(+1))
                    self._copy = self._icon('content_copy', 'Copy text', self._copy_text)
            self._panes[TEXT] = pane
            with ui.element('div').classes('jl-pane jl-pane-joins') as pane:
                self.joins_host = ui.column().classes('w-full gap-3')
            self._panes[JOINS] = pane
        self.show(IMAGE)

    @staticmethod
    def _icon(icon: str, label: str, on_click: Optional[Callable[[], Any]] = None):
        return ui.button(icon=icon, on_click=on_click, color=None).props(
            f'flat dense round aria-label="{tr(label)}"').classes('jl-icon').tooltip(tr(label))

    def show(self, tab: str) -> None:
        """Bring *tab* to the front. The others stay as they are: the image keeps its zoom."""
        self.tab = tab if tab in self._panes else IMAGE
        for key, pane in self._panes.items():
            on = key == self.tab
            pane.set_visibility(on)
            self._tabs[key].classes(add='is-on' if on else None, remove=None if on else 'is-on')
            self._tabs[key].props(f'aria-selected={"true" if on else "false"}')

    def new_fragment(self) -> None:
        """Another fragment is on its way: the image first, and nothing of the one before."""
        self.viewer = None
        self._browse.set_visibility(False)
        self._heading.set_text('')
        self._line.set_text('')
        self.set_joins_count(None)
        self.joins_host.clear()
        self.text_host.clear()
        self._no_text.set_visibility(False)
        self.show(IMAGE)

    def show_page(self, viewer: Any) -> None:
        """The page the viewer has just drawn: its names, and the Text tab's arrows."""
        self.viewer = viewer
        self._browse.props['href'] = viewer.browse_url
        self._browse.update()
        self._browse.set_visibility(True)
        self._heading.set_text(viewer.heading)
        self._line.set_text(viewer.subheading)
        self._page.set_text(f'{viewer.folio} / {viewer.folios}' if viewer.folios else str(viewer.folio or ''))
        self._prev.set_enabled(viewer.folio > 1)
        self._next.set_enabled(not viewer.folios or viewer.folio < viewer.folios)
        has_text = bool((viewer.page_text or '').strip())
        self._no_text.set_visibility(not has_text)
        self.text_host.set_visibility(has_text)
        self._copy.set_enabled(has_text)

    def set_joins_count(self, count: Optional[int]) -> None:
        """The number on the Known joins tab: green when there are some; none while it is not known."""
        self.joins_count = count
        self._count.set_text('' if count is None else str(count))
        self._count.set_visibility(count is not None)
        self._count.classes(add='has' if count else None, remove=None if count else 'has')

    def text_size(self) -> float:
        return TEXT_SIZES[self._size]

    async def _step(self, direction: int) -> None:
        if self.viewer is not None:
            await self.viewer.show_folio(direction)

    def _resize(self, step: int) -> None:
        self._size = max(0, min(len(TEXT_SIZES) - 1, self._size + step))
        self._smaller.set_enabled(self._size > 0)
        self._larger.set_enabled(self._size < len(TEXT_SIZES) - 1)
        if self.viewer is not None:
            self.viewer.set_text_size(self.text_size())

    async def _copy_text(self) -> None:
        if self.viewer is not None and self.viewer.page_text:
            await copy_text_to_clipboard(self.viewer.page_text, success_message=tr('Text copied'))


__all__ = ['FragmentPanel', 'IMAGE', 'JOINS', 'TABS', 'TEXT', 'TEXT_SIZES']
