# -*- coding: utf-8 -*-
"""Browse by Shelfmark with nothing open: how to start (``window.browse_empty``; the website's is
``web/pages/browse_start.py``).

What to type in the box above, with three shelfmarks that open on a click; the manuscripts opened last,
which the reader can hide (``desktop/start_page.py``); and the ways for a reader with no shelfmark: from
the shelf, from a list, by identification or at random. The box, what is beside it and the lists' panel stay; everything that acts on a manuscript,
some thirty greyed buttons over two empty panes, comes with one (``EmptyPage.leave``).

It is left when a record is shown (``browse_bars.show_record``) or the Reading Desk opens
(``reading_desk_bar.show_desk``), and comes back when a manuscript asked for was not found
(``follows``, on ``GenizahGUI.browse_load``) or a desk opened from here is closed.

Tests: tests/test_desktop_browse_idle_qt.py.
"""
from __future__ import annotations

import functools
import html

from PyQt6.QtCore import Qt

from desktop import all_pages, browse_bars
from desktop.browse_bars import QuietLabel
from desktop.data_wording import FSI, PDI
from desktop.start_page import StartPage, link, pill, row
from genizah_core import tr
from shared.search_mode_examples import SHELFMARK_EXAMPLES
from shared.tool_drawings import RANDOM_FRAGMENT_ICON

RECENT_SHOWN, EXAMPLES_SHOWN = 6, 3
#: The text's share of the room beside the image, until the reader moves the divider.
TEXT_SHARE = 0.58


class EmptyPage(StartPage):
    """The page, in the text's pane."""

    def __init__(self, window):
        super().__init__(window)
        self._key, self._share, self._waits = None, TEXT_SHARE, False

    def _parts(self):
        """What acts on a manuscript."""
        win = self._window
        return (win.browse_row2, win.browse_nav_row.parentWidget(), win.browse_text_head,
                win.browse_text)

    def sync(self) -> None:
        """The page while nothing is open, else Browse as it is."""
        win = self._window
        if getattr(win, 'current_browse_sid', None) or getattr(win, 'browse_reading_desk_active', False):
            self.leave()
        elif self.isHidden():
            self._enter()

    def _enter(self) -> None:
        win = self._window
        if all_pages.is_open(win):                   # its images are a pane of their own beside the text
            win.btn_b_all.setChecked(False)
            all_pages.close(win)
        win.browse_info.away(win.browse_info.IDLE, True)
        sizes = win.browse_splitter.sizes()
        if len(sizes) == 3 and sizes[1] and sizes[2]:
            self._share = sizes[1] / (sizes[1] + sizes[2])
        for gone in (win.browse_name_row, win.browse_named, win.browse_info_lbl, win.browse_found_view, win.browse_viewer,
                     *self._parts()):
            gone.setVisible(False)
        self.refresh()
        self.setVisible(True)

    def leave(self) -> None:
        """Something is open: Browse's bars and panes again, divided as they were."""
        if self.isHidden():
            return
        win = self._window
        win._recent_searches_gone = False            # the Undo was for that moment
        self.setVisible(False)
        for part in self._parts():
            part.setVisible(True)
        win._browse_show_image_side()
        lists, *rest = win.browse_splitter.sizes()
        room = sum(rest)
        if len(rest) == 2 and room:
            text = round(room * self._share)
            win.browse_splitter.setSizes([lists, text, room - text])
        if (win.browse_lists_panel_sizes or [1])[-1] == 0:
            win.browse_lists_panel_sizes = None      # kept with no image in sight: it would come back shut
        win.browse_info.away(win.browse_info.IDLE, False)

    def showEvent(self, event):  # noqa: N802 - Qt API
        self.refresh()                               # what was opened meanwhile elsewhere
        super().showEvent(event)

    def refresh(self, again=False) -> None:
        win = self._window
        # Until the catalogue is read a manuscript's name is its number: they come with it.
        if not self._waits:
            self._waits = browse_bars.when_catalogue_read(win, self._read)
        recent = [] if self._waits else browse_bars.recent_entries(win, lambda _sid: False)[:RECENT_SHOWN]
        said, shelf = getattr(win, '_browse_go_waits', None), not win.btn_browse_shelf.isHidden()
        key = (recent, said, shelf, self._waits)
        if key == self._key and not again:
            return
        self._key = key
        rows = [row(QuietLabel(tr("For example") + ":", whole=True), *[
            pill(shelfmark, "auto_stories", lambda s=shelfmark: self._open(s))
            for shelfmark in SHELFMARK_EXAMPLES[:EXAMPLES_SHOWN]])]
        rows += self.recent_rows(tr("Recently Viewed"), tr("Hide what was viewed recently"),
                                 lambda: [self._recent(label, item) for label, _sid, item in recent])
        ways = [link(tr("Pick from the shelf"), "tool:shelf", win.btn_browse_shelf.click)] if shelf else []
        ways += [link(tr("Browse by List"), "tool:lists", win.btn_browse_by_list.click),
                 link(tr("Browse by Identification"), "tool:identification",
                      lambda: win._set_active_tab(win.catalog_browse_tab))]
        # Offer the whole catalogue, even when Browse is the first tab opened at startup.
        random_link = link(tr("Open a random fragment"), RANDOM_FRAGMENT_ICON, win.btn_browse_random.click)
        random_link.setEnabled(not self._waits)
        ways.append(random_link)
        rows.append(row(QuietLabel(tr("More ways to start:"), whole=True), *ways))
        lead = (tr("Enter a shelfmark to browse the manuscript"), tr("or an NLI system number (99…)"))
        if said:
            lead = (tr("The catalogue is still loading. {shelfmark} will open in a moment.").format(
                shelfmark=f"{FSI}{said.strip()}{PDI}"),)
        self.put("auto_stories", "<br>".join(map(html.escape, lead)), rows)

    def _read(self) -> None:
        self._waits = False
        self.refresh()

    def _recent(self, label, item):
        """A manuscript opened lately, by its shelfmark; its title is in the tooltip."""
        shelfmark, _dash, title = label.partition(" \u2014 ")
        return pill(shelfmark, "history", lambda: self._window._open_recent_item(item), tip=label if title else None)

    def _open(self, shelfmark) -> None:
        self._window.browse_go_box.setText(shelfmark)
        browse_bars.go(self._window)

    def _focus(self) -> None:
        self._window.browse_go_box.setFocus(Qt.FocusReason.OtherFocusReason)


def shown(window) -> bool:
    """Whether Browse shows the page: nothing is open there."""
    page = getattr(window, 'browse_empty', None)
    return page is not None and not page.isHidden()


def sync(window) -> None:
    """The page as things are now; nothing on a window without one (a test's stand-in)."""
    page = getattr(window, 'browse_empty', None)
    if page is not None:
        page.sync()


def redraw(window) -> None:
    """The page's ways to start again, where one came: the shelf opens in the background."""
    if shown(window):
        window.browse_empty.refresh()


def follow(window) -> None:
    """The page in the text's pane, once Browse's bars and panes are made."""
    window.browse_empty = page = EmptyPage(window)
    window.browse_text.parentWidget().layout().addWidget(page, 1)
    page.sync()


def follows(load):
    """*load*, a way to open a manuscript, with the page after it where nothing opened."""
    @functools.wraps(load)
    def loaded(window, *args, **kwargs):
        try:
            return load(window, *args, **kwargs)
        finally:
            sync(window)
    return loaded
