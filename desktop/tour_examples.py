# -*- coding: utf-8 -*-
"""What the What's New tour opens by itself for a control that waits for a manuscript, for a search's
results or for a list of Browse by Identification: one of each, chosen because they have what the stops
point at.

What the user has is not lost. A search is run only when there are no results and nothing is typed in the
box. A manuscript is opened when none is, when the one that is open does not have the control, or when the
control has an example of its own (``OF_CONTROL``); that one is opened again when the tour ends. One of
the main item's examples (``Look``: a page, or a search) is opened because the user pressed it, so its search
takes the place of what is in the box. Its own search is run once more when the scholarly transcriptions, which the
new results are told by, were not ready for the first. A list is made only where nothing is chosen, and the page to choose in
comes back at the next stop. An edit, a Reading Desk and a file of My Library are never left: there
the strip says what to do, as it does when the program has no data.

None is the user's own doing, so none is recorded: not in Recently Viewed (``opening``), not among
the recent searches (``searched``), not as the last list (``listed``), not in the usage counts.
"""
from __future__ import annotations

from PyQt6.QtCore import QObject, QTimer, pyqtSignal

from desktop import catalog_browse
from desktop.result_filters import PREPARING, SEARCH_AGAIN
from desktop.show_me import Place
from shared.whats_new_tour import Look

#: T-S 18J3.2, a letter of two pages, with both automatic texts and words that have places.
MANUSCRIPT = '990051252020205171'
#: The controls that show what they do on another one, by the window's name for them. What fits in a gap: T-S NS 121.32,
#: which lost a word of the Amida in a hole; the website's is the same (shared/whats_new_stops.py).
OF_CONTROL = {'btn_b_gap': '990051482210205171'}
#: The marriage formula: results in every kind of text, the new ones among them.
WORDS = 'כדת משה וישראל'
#: The letters, in Browse by Identification.
LIST = {'domain': 'Letters'}
#: How often it looks whether the program has loaded, or the search has ended, in ms.
LOOK_MS = 200


def opening(window) -> bool:
    """Whether the manuscript being opened now is the tour's."""
    return bool(getattr(window, '_tour_opens', False))


def searched(window, query: str) -> bool:
    """Whether the search that has just ended was the tour's; asked once, so the same words searched
    again are the user's."""
    ours = getattr(window, '_tour_search', None) == query
    window._tour_search = None
    return ours


def listed(window) -> bool:
    """Whether what Browse by Identification lists now is the tour's."""
    return bool(getattr(window, '_tour_lists', False)) and catalog_browse.filters_of(window) == LIST


def _loading(window) -> bool:
    stack = getattr(window, 'results_stack', None)
    return (not getattr(window, 'startup_complete', False) and stack is not None
            and stack.currentWidget() is window.results_placeholder)


class Examples(QObject):
    """The examples of one window. ``bring`` a place; ``coming`` says whether its example is on the way."""

    #: ``coming`` has changed.
    changed = pyqtSignal()

    def __init__(self, whats_new):
        super().__init__(whats_new)
        self._window, self._place, self._asked, self._again = whats_new._window, None, False, False
        self._chosen: Look | None = None            # the example the user pressed, in place of the control's own
        self._theirs: tuple | None = None           # the manuscript that was open: its number, page and volume
        self._opened = ''                           # the one the tour opened last
        self._modes: tuple | None = None            # the search mode that was chosen, and the search's own
        self.coming = False
        self._timer = QTimer(self, interval=LOOK_MS)
        self._timer.timeout.connect(self._look)

    def bring(self, place: Place | None, chosen: Look | None = None) -> None:
        """Open what *place* waits for, or *chosen*, the example the user pressed: now, or when the program has
        loaded."""
        if place is None or place.state != 'list':
            self._unlist()
        self._place, self._chosen, self._asked, self._again = place, chosen, False, False
        self._look()

    def chosen(self) -> bool:
        """Whether what is asked for is an example the user pressed."""
        return self._chosen is not None

    def leave(self) -> None:
        self._place = self._chosen = None
        self._timer.stop()
        self.coming = False

    def keep(self) -> None:
        """The tour's example stays with the user, and what it took the place of is not opened again."""
        self._theirs, self._opened, self._modes, self._window._tour_lists = None, '', None, False

    def put_back(self) -> bool:
        """The search mode and the manuscript the user had, again, if the tour's are still in their place;
        whether the manuscript is."""
        self._unlist()
        window, theirs, ours, modes = self._window, self._theirs, self._opened, self._modes
        self._theirs, self._opened, self._modes = None, '', None
        if modes and window.mode_combo.currentIndex() == modes[1]:
            window.mode_combo.setCurrentIndex(modes[0])
        if theirs is None or window.current_browse_sid != ours or window.browse_reading_desk_active:
            return False
        sys_id, page, volume = theirs
        self._open(sys_id)
        if window.current_browse_sid == sys_id and (volume or (page or 1) > 1):
            window.current_browse_p, window.current_browse_volume_ie = page, volume
            window.browse_load_page()
        return True

    def _unlist(self) -> None:
        """The page to choose in, again, if the tour's list is still in its place."""
        window = self._window
        if listed(window):
            catalog_browse.set_filters(window, {})
        window._tour_lists = False

    # -- what is missing ------------------------------------------------------------------------

    def _wanted(self) -> bool:
        window, place = self._window, self._place
        if place is None:
            return False
        if self._chosen is not None:
            return place.state == 'results' or not (
                getattr(window, 'browse_edit_mode', False) or window.browse_reading_desk_active)
        if place.state == 'results':
            return place.missing() and not window.query_input.text().strip() or self._lacks(SEARCH_AGAIN)
        if place.state == 'list':
            return place.missing()
        if place.state != 'page' or getattr(window, 'browse_edit_mode', False) or window.browse_reading_desk_active:
            return False
        if place.missing():
            return True
        if window.current_browse_sid == self._example() or window._is_browsing_local():
            return False
        # The tour's own gives way to the one of this control, as does theirs where the control has its own.
        return window.current_browse_sid == self._opened or place.name in OF_CONTROL or not place.usable()

    def _example(self) -> str:
        return self._chosen.sys_id if self._chosen is not None else OF_CONTROL.get(self._place.name, MANUSCRIPT)

    def _words(self) -> str:
        return self._chosen.words if self._chosen is not None else WORDS

    def _lacks(self, why: str) -> bool:
        """The results of the tour's own words are there without "Matched in", because of *why*."""
        return (self._place is not None and self._place.state == 'results' and self._place.not_offered() == why
                and self._window.query_input.text().strip() == self._words())

    def _look(self) -> None:
        window = self._window
        searching = bool(getattr(window, 'is_searching', False))
        if self._asked and not self._again and not searching and self._lacks(SEARCH_AGAIN):
            self._asked, self._again = False, True
        if self._asked:
            coming = self._place is not None and searching and bool(self._place.missing() or self._place.not_offered())
        elif not self._wanted():
            coming = False
        elif (_loading(window) or (self._place.state == 'list' and catalog_browse.domains_come(window))
              or (self._chosen is not None and self._place.state == 'results' and searching)):    # another's, first
            coming = True
        else:
            self._asked = True
            coming = window.searcher is not None and self._bring()
        looking = coming or self._lacks(PREPARING)
        if looking != self._timer.isActive():
            self._timer.start() if looking else self._timer.stop()
        if coming != self.coming:
            self.coming = coming
            self.changed.emit()

    def _bring(self) -> bool:
        """Open the example; whether it is still on its way after that."""
        window = self._window
        if self._place.state == 'page':
            if window.current_browse_sid and self._theirs is None and window.current_browse_sid != self._opened:
                self._theirs = (window.current_browse_sid, window.current_browse_p, window.current_browse_volume_ie)
            self._opened = self._example()
            self._open(self._opened)
            if self._chosen is not None and window.current_browse_sid == self._opened and (
                    self._chosen.volume or self._chosen.page > 1):
                window.current_browse_p, window.current_browse_volume_ie = self._chosen.page, self._chosen.volume or None
                window.browse_load_page()
            return False
        if self._place.state == 'list':
            if catalog_browse.has_domain(window, LIST['domain']):       # else there is no catalogue here
                window._tour_lists = True
                catalog_browse.set_filters(window, LIST)
            return False
        chosen = window.mode_combo.currentIndex()
        window.query_input.setText(self._words())
        window._go_to_word_mode()
        ours = window.mode_combo.currentIndex()
        window._tour_search = self._words()
        window.toggle_search()
        if not window.is_searching:                 # refused: the user's filters, or a file being replaced
            window.query_input.clear()
            window.mode_combo.setCurrentIndex(chosen)
            return False
        if chosen != ours:
            self._modes = chosen, ours
        window._current_search_run['emitted'] = True
        window._focus_at_search_start = None        # the cursor stays in the strip when the results come
        return True

    def _open(self, sys_id: str) -> None:
        self._window._tour_opens = True
        try:
            self._window._browse_open_field('sys_id', sys_id)
        finally:
            self._window._tour_opens = False
