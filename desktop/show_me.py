# -*- coding: utf-8 -*-
"""Pointing at a part of the main window: the ring that a startup tip's Show me and the What's New
tour (``desktop/whats_new_tour.py``) both draw.

``open_place`` opens the tab a place is in and names the control there, without using it.
``run_tip`` is what a tip's Show me does: a place, or one of the tips' own actions (a search mode,
Settings, Help), which do more than point.

``Ring`` is one widget laid over the window, transparent to the mouse and painted (no stylesheet).
While it is up it looks again every ``FOLLOW_MS``, so it follows scrolling, a splitter, the window's
size, the text size and the menu's place, and it goes when its control does.

What is ringed is what the reader sees (``where``):

* only the part of the control that is in sight: ``isVisible()`` is true for a control scrolled out
  of its area, or in a pane pushed shut;
* the More button for a control that did not fit its row;
* the side menu's own entry for a corner button, while the menu is at the side;
* a table's headings for a table: what can be done with it starts there;
* the way there, for a control that waits for a search's results, a manuscript or a list of them: the
  search box, Browse's Go to box, or the page where a subject is chosen, until there are some;
* the way there too for "Matched in" over results that do not offer it (``result_filters.why_not_offered``);
* nothing for a control that is disabled. ``why_not`` is what to say of it.
"""
from __future__ import annotations

from PyQt6 import sip
from PyQt6.QtCore import QRect, QRectF, Qt, QTimer, pyqtSignal
from PyQt6.QtGui import QColor, QPainter, QPen
from PyQt6.QtWidgets import QScrollArea, QTableView, QWidget

from desktop import result_filters, theme
from desktop.catalog_search import MODE_INDEX_CATALOG
from desktop.widgets.overflow_row import OverflowRow
from genizah_core import tr

#: The tab each kind of place is in, as the window's attribute.
TABS = {'search': 'search_tab', 'responsa': 'search_tab', 'composition': 'composition_tab',
        'browse': 'browse_tab', 'catalog': 'catalog_browse_tab', 'lists': 'lists_tab', 'community': 'community_tab'}
#: Places on the window itself, over every tab.
WINDOW = 'window'
#: The side menu's entry for each corner button that has one.
SIDE_ENTRIES = {'corner_text_larger_btn': 'nav_text_larger_btn', 'corner_settings_btn': 'nav_settings_btn',
                'corner_shortcuts_btn': 'nav_shortcuts_btn', 'corner_sections_btn': 'nav_go_to_btn',
                'corner_go_to_box': 'nav_go_to_btn',
                'corner_joins_btn': 'nav_joins_btn', 'corner_puzzle_btn': 'nav_puzzle_btn'}

#: How often a ring looks where its control is, and how long a tip's ring stays, in ms.
FOLLOW_MS = 100
TIP_MS = 2500
#: The room between a control and its ring, and the ring's two lines, in pixels.
ROOM, LINE, EDGE = 2, 3, 1
#: A control with less of it than this in sight, either way, is not in sight.
LEAST_SEEN = 6


#: What a control may wait for (a stop's ``state``): what is said while that is missing, and the
#: control that brings it.
OPEN_FIRST = {'page': "Open a manuscript to see this.", 'results': "Run a search to see this.",
              'list': "Choose a subject to see this."}
WAY_THERE = {'page': 'browse_go_box', 'results': 'query_input', 'list': '_catalog_start'}
#: The same for "Matched in / What's new" over results without it.
NOT_OFFERED = {
    result_filters.OTHER_SEARCH: "To see this, search the texts with All chosen in Transcriptions.",
    result_filters.PREPARING: "This will be here in a few minutes, when the scholarly transcriptions are ready for search.",
    result_filters.SEARCH_AGAIN: "To see this, search again.",
    result_filters.NOT_SEARCHED: "The scholarly transcriptions cannot be searched now, so this is not shown.",
}
THE_WAY_TO_IT = {result_filters.OTHER_SEARCH: 'sources_combo', result_filters.SEARCH_AGAIN: 'btn_search'}
#: All that is said of a control until what it waits for is there.
WAITS = (*OPEN_FIRST.values(), *NOT_OFFERED.values())
#: What is said of a control that waits for none of them: it is out of sight, or it is there but off.
NOT_IN_SIGHT = "This is not on the screen right now."
NOT_NOW = "This cannot be used right now."
#: The tips' places that wait for a search's results.
WITH_RESULTS = ('results_table', 'search_within_btn', 'btn_exp_xlsx', 'matched_in_combo')


def _gone(widget) -> bool:
    return widget is None or sip.isdeleted(widget)


class Place:
    """A control of the main window, found by name each time: the menu may move meanwhile. *state*:
    what it waits for, "" for nothing."""

    def __init__(self, window, name: str, tab: QWidget | None = None, state: str = ''):
        self._window, self.name, self._tab, self.state = window, name, tab, state
        self._no_results = state == 'results' and not getattr(window, 'last_results', None)
        self._not_offered = ''

    def missing(self) -> bool:
        """What the control waits for is not there."""
        if self.state == 'page':
            return not (getattr(self._window, 'current_browse_sid', None)
                        or getattr(self._window, 'browse_reading_desk_active', False))
        if self.state == 'list':        # Browse by Identification, until something is chosen in it
            start = getattr(self._window, WAY_THERE['list'], None)
            return not _gone(start) and not start.isHidden()
        # A search empties the results it had: until it ends, the answer is the one before it.
        if self.state == 'results' and not getattr(self._window, 'is_searching', False):
            self._no_results = not getattr(self._window, 'last_results', None)
        return self._no_results

    def not_offered(self) -> str:
        """Why the results that are there do not have "Matched in", where that is the control; '' for the rest."""
        if self.name == 'matched_in_combo' and not getattr(self._window, 'is_searching', False):
            self._not_offered = result_filters.why_not_offered(self._window)
        return self._not_offered

    def shown_by(self) -> Place:
        """What is ringed for it: itself, or the way there until what it waits for is there."""
        if self.missing():
            name = WAY_THERE[self.state]
            if self.state == 'results' and getattr(self._window, name).isHidden():
                name = 'tag_search_combo'       # PGP Tags has a search box of its own
        else:
            name = THE_WAY_TO_IT.get(self.not_offered())
        return Place(self._window, name, self._tab) if name else self

    def control(self) -> QWidget | None:
        """The control that is meant, None when it is gone."""
        name = self.name
        if getattr(self._window, 'nav_layout', 'tabs') == 'side':
            name = SIDE_ENTRIES.get(name, name)
        found = getattr(self._window, name, None)
        return None if _gone(found) else found

    def on_its_tab(self) -> bool:
        return self._tab is None or (not _gone(self._tab) and self._tab.isVisible())

    def usable(self) -> bool:
        """The control is shown and enabled, whether or not it is in sight."""
        control = self.control()
        return control is not None and control.isVisible() and control.isEnabled()


def _more_button(control: QWidget) -> QWidget:
    """The menu button *control* is in while its row has no room for it, else *control*."""
    inside, row = control, control.parentWidget()
    while row is not None:
        if isinstance(row, OverflowRow):
            return row.menu_button_for(inside) or control
        inside, row = row, row.parentWidget()
    return control


def where(window: QWidget, place: Place) -> QRect | None:
    """The part of *place* that is in sight, in the window's coordinates; None for none."""
    if not place.usable():
        return None
    widget = _more_button(place.control())
    if isinstance(widget, QTableView) and widget.horizontalHeader().isVisible():
        widget = widget.horizontalHeader()
    if not widget.isVisible():
        return None
    # Clipped by every widget it is inside. Not visibleRegion(): that also leaves out what the
    # control's own children cover.
    seen, inside = widget.rect(), widget
    while inside is not window:
        parent = inside.parentWidget()
        if parent is None:
            return None
        seen = seen.translated(inside.pos()).intersected(parent.rect())
        inside = parent
    return seen if min(seen.width(), seen.height()) >= LEAST_SEEN else None


def why_not(place: Place) -> str:
    """What to say of a *place* that is not in sight (a key of the translations)."""
    if not place.on_its_tab():
        return NOT_IN_SIGHT
    if place.missing():
        return OPEN_FIRST[place.state]
    if place.not_offered():
        return NOT_OFFERED[place.not_offered()]
    control = place.control()
    return NOT_NOW if control is not None and control.isVisible() and not control.isEnabled() else NOT_IN_SIGHT


def scroll_to(place: Place) -> None:
    """Bring *place* into sight in the areas that scroll around it."""
    control = place.control()
    if control is None or not control.isVisible():
        return
    area = control.parentWidget()
    while area is not None:
        if isinstance(area, QScrollArea) and area.widget() is not None:
            area.ensureWidgetVisible(control)
        area = area.parentWidget()


class Ring(QWidget):
    """The ring: two lines, the main green inside and a line that stands out from the window's
    ground outside it, so that it reads over any part of a light or a dark window."""

    #: "" when the control itself is in sight, else what to say of it (``why_not``): once for each
    #: place, and each time it changes.
    told = pyqtSignal(str)

    def __init__(self, window: QWidget):
        super().__init__(window)
        self.setObjectName("show_me_ring")
        self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.setAttribute(Qt.WidgetAttribute.WA_NoSystemBackground)
        self.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self.hide()
        self._place: Place | None = None
        self._said: str | None = None
        self._settling = 0
        self._follow = QTimer(self, interval=FOLLOW_MS)
        self._follow.timeout.connect(self._look)
        self._leave = QTimer(self, singleShot=True)
        self._leave.timeout.connect(self.leave)

    def point_at(self, place: Place, ms: int = 0) -> None:
        """Ring *place*, in place of what was ringed; for *ms*, or until ``leave``."""
        self.leave()
        self._place, self._said = place, None
        self._settling = 2          # scrolled to now, and once more when the tab has its layout
        self._follow.start()
        if ms:
            self._leave.start(ms)
        self._look()

    def leave(self) -> None:
        self._place = None
        self._follow.stop()
        self._leave.stop()
        self.hide()

    def _look(self) -> None:
        place, window = self._place, self.parentWidget()
        if place is None or window is None:
            return
        # Until what the control waits for is there, the way to it is shown in its place.
        # The empty results table is in sight before the first search: what is missing decides.
        shown = place.shown_by() if place.on_its_tab() else place
        if self._settling:
            self._settling -= 1
            scroll_to(shown)
        seen = where(window, shown)
        said = '' if seen is not None and shown is place else why_not(place)
        if self._said in WAITS and said not in WAITS:
            self._settling = 2                  # what it waited for has come: into sight, once
        if seen is None:
            self.hide()
        else:
            out = ROOM + LINE + EDGE
            around = seen.adjusted(-out, -out, out, out).intersected(window.rect())
            if around != self.geometry():
                self.setGeometry(around)
            self.show()
            self.raise_()
        if said != self._said:
            self._said = said
            self.told.emit(said)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        tones = theme.shades(theme.dark_now())
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setBrush(Qt.BrushStyle.NoBrush)
        for color, width, inset in ((tones.focus_ring, EDGE, EDGE / 2),
                                    (tones.primary_border, LINE, EDGE + LINE / 2)):
            painter.setPen(QPen(QColor(color), width))
            radius = theme.RADIUS + ROOM + LINE + EDGE - inset
            painter.drawRoundedRect(QRectF(self.rect()).adjusted(inset, inset, -inset, -inset), radius, radius)
        painter.end()


def ring_of(window) -> Ring:
    """The window's one ring."""
    ring = getattr(window, '_show_me_ring', None)
    if _gone(ring):
        ring = window._show_me_ring = Ring(window)
    return ring


def open_place(window, action: str, state: str = '') -> Place | None:
    """Open the tab of *action* ("<tab>:<control>") and return the place, which waits for *state*;
    None when the window has no such control. A place on the window itself opens nothing."""
    kind, _, name = action.partition(':')
    if not hasattr(window, name) or (kind != WINDOW and kind not in TABS):
        return None
    if kind == WINDOW:
        return Place(window, name)
    tab = getattr(window, TABS[kind])
    window._set_active_tab(tab)
    return Place(window, name, tab, state)


def _point(window, action: str) -> None:
    kind, _, name = action.partition(':')
    waits = ('results' if name in WITH_RESULTS else 'page' if kind == 'browse' and name != WAY_THERE['page']
             else 'list' if name == '_catalog_views' else '')
    place = open_place(window, action, waits)
    if place is not None:
        ring_of(window).point_at(place, TIP_MS)
        if place.missing() or not place.usable():
            window.statusBar().showMessage(tr(why_not(place)), 2 * TIP_MS)


def run_tip(window, action: str | None) -> None:
    """What a tip's Show me does: open the section and ring the control ("search:btn_search"),
    switch the search mode first ("responsa:..."), open a section ("tab:lists_tab"), Help at a
    section ("help:responsa"), or one of the named actions below."""
    if not action:
        return
    kind, _, target = action.partition(':')
    if kind in TABS:
        if kind == 'responsa':
            window.mode_combo.setCurrentIndex(window._MODE_INDEX_RESPONSA)
        if target:
            _point(window, action)
        else:
            window._set_active_tab(getattr(window, TABS[kind]))
    elif kind == WINDOW:
        _point(window, action)
    elif kind == 'tab':
        window._set_active_tab(getattr(window, target))
    elif kind == 'help':
        window.open_help_center(anchor=target or None)
    elif kind == 'query':
        _point(window, 'search:query_input')
        window.query_input.setFocus(Qt.FocusReason.OtherFocusReason)
    elif kind == 'history':
        window._set_active_tab(window.search_tab)
        QTimer.singleShot(80, window._show_search_history_menu)
    elif kind == 'go_to':
        window.open_go_to()
    elif kind == 'pgp_tags':
        window._set_active_tab(window.search_tab)
        window.mode_combo.setCurrentIndex(window._MODE_INDEX_PGP_TAGS)
    elif kind == 'catalog_mode':
        if getattr(window, '_catalog_offered', False):
            window.mode_combo.setCurrentIndex(MODE_INDEX_CATALOG)
        _point(window, 'search:mode_combo')
    elif kind == 'title_fuzzy':
        window.mode_combo.setCurrentIndex(window._MODE_INDEX_TITLE)
        _point(window, 'search:chk_catalog_near')
    elif kind == 'witness_dialog':
        if window._comp_method() == 'passage':
            window._set_active_tab(window.composition_tab)
            window._open_witness_dialog()
        else:
            _point(window, 'composition:comp_method_combo')
    elif kind == 'joins_lab':
        window.open_join_workbench()
    elif kind == 'settings':
        window._open_settings_dialog()
    elif kind == 'search_settings':
        window.open_search_settings()
    elif kind == 'menu':
        if window.nav_layout == 'tabs':
            window.corner_sections_btn.click()
        else:
            _point(window, 'window:side_nav')
    elif kind == 'recent_list':
        window._set_active_tab(window.lists_tab)
        window._select_recent_list()
