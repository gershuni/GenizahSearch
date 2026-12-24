# -*- coding: utf-8 -*-
"""What the Search tab's table shows while it has no rows (``EmptyPage``, over the table's own
place; the website's is ``web/pages/search_empty_state.py``).

* ``IDLE``, before a search: what to type in the mode chosen, the last searches, examples of the mode
  that run on a click, and the other ways to start: Tabular Search, the catalogue, Pick from the shelf.
* ``NOTHING``, after a search that found nothing: what was searched and in which mode, and the offers
  of ``desktop/empty_search_offers.py`` as buttons, under "Did you mean <Hebrew>?" where it is asked.
* ``FILTERED``, where the filters on the results hide every one of them, and ``EXCLUDED``, where the
  shelfmarks left out do: a button that takes those away.

``state_of`` says which; the page follows the results' line (``search_results_line.refresh``).

Recent searches may be private, so they have an x: "Hide for now" (until the program is next opened)
and "Don't show again", which Settings, General takes back (``SHOW_RECENT``). The history itself is
kept: the arrow beside the search button still opens it.

Tests: tests/test_desktop_search_idle_qt.py.
"""
from __future__ import annotations

import html

from PyQt6.QtCore import QPoint, Qt
from PyQt6.QtGui import QPalette
from PyQt6.QtWidgets import QLabel, QMenu, QPushButton, QVBoxLayout, QWidget

from desktop import empty_search_offers as offers
from desktop import result_filters, search_bars, search_results_line, theme
from desktop.browse_bars import QuietLabel, flat
from desktop.catalog_search import MODE_INDEX_CATALOG, MODE_VALUES
from desktop.data_wording import FSI, PDI
from desktop.search_chips import STEP_MODES, plain
from desktop.widgets import ElidingButton
from desktop.widgets.flow_layout import FlowText, FlowWidget, ScrollPane
from desktop.widgets.icons import set_icon
from genizah_core import load_app_config, save_app_config, tr
from shared.empty_search_offers import CATALOG, PARALLELS
from shared.search_box_input import TEXT_MODES
from shared.search_mode_examples import mode_examples, mode_lead

#: What the page shows; '' where the table's rows, or a running search, take its place.
IDLE, NOTHING, FILTERED, EXCLUDED = 'idle', 'nothing', 'filtered', 'excluded'
#: The setting: recent searches shown before a search. On unless turned off.
SHOW_RECENT = 'show_recent_searches'
RECENT_SHOWN, EXAMPLES_SHOWN = 4, 4
#: The longest search a button says whole, in characters; its tooltip says the rest.
LONGEST = 40
ICON_SIDE, CLOSE_SIDE = 40, 14
#: The modes' names (keys of shared/genizah_translations.py), by their MODE_VALUES value.
MODE_NAMES = {**STEP_MODES, 'Catalog': 'Catalog', 'pgp_tags': 'PGP Tags'}


def state_of(window) -> str:
    """What there is to say in the place of the table's rows, or ''."""
    if getattr(window, 'searcher', None) is None or search_results_line.running(window):
        return ''
    if getattr(window, '_tag_search_on', False):
        return ''
    results = getattr(window, 'last_results', None)
    if results:
        view = getattr(window, '_result_view', None)
        if view is None or view.results is not results or view.count or view.pending:
            return ''
        return EXCLUDED if view.excluded == len(results) else FILTERED
    if window.results_table.rowCount():
        return ''
    return NOTHING if getattr(window, '_nothing_found', None) else IDLE


def refresh(window, again=False) -> None:
    """The page as things are now; nothing on a window without one (a test's stand-in)."""
    page = getattr(window, 'search_empty', None)
    if page is not None and not search_results_line._gone(page):
        page.refresh(again)


def nothing_found(window, query, mode, partial=False) -> None:
    """A search for *query* in *mode* (its ``MODE_VALUES`` index) ended with nothing; *partial*: it
    was stopped, or did not read everything."""
    window._nothing_found = {'query': query, 'mode': MODE_VALUES[mode], 'partial': partial}


def recent_searches() -> list:
    """The last searches in the Search tab's history, newest first, each text and mode once."""
    from shared.session_persistence import get_history  # noqa: PLC0415 - its file's place is read then
    found, seen = [], set()
    for entry in get_history('regular'):
        query = (entry.get('query') or '').strip()
        key = (query, (entry.get('search_params') or {}).get('mode_index'))
        if query and key not in seen:
            seen.add(key)
            found.append(entry)
        if len(found) == RECENT_SHOWN:
            break
    return found


def pill(text, icon, pressed, tip=None):
    """A rounded button that runs a search."""
    short = text if len(text) <= LONGEST else text[:LONGEST].rstrip() + '…'
    button = ElidingButton(plain(short), whole=text if short != text else None)
    set_icon(button, icon, label=True)
    theme.set_role(button, theme.PILL_ROLE)
    button.setCursor(Qt.CursorShape.PointingHandCursor)
    if tip:
        button.setToolTip(tip)
    button.clicked.connect(lambda _checked=False: pressed())
    return button


def _link(text, icon, pressed):
    button = flat(ElidingButton(plain(text)), icon)
    button.clicked.connect(lambda _checked=False: pressed())
    return button


def _row(*widgets, gap=8):
    row = FlowWidget(margin=0, h_spacing=gap, v_spacing=6)
    row.flow.centred = True
    for widget in widgets:
        row.add_widget(widget)
    return row


class EmptyPage(ScrollPane):
    """The page, in a layout of the table's viewport; ``window.search_empty``."""

    def __init__(self, window):
        inner = QWidget()
        inner.setForegroundRole(QPalette.ColorRole.WindowText)     # not the table's, which no muted label sets
        column = QVBoxLayout(inner)
        column.setContentsMargins(12, 28, 12, 12)
        column.setSpacing(12)
        self._window, self._state, self._key, self._rows = window, '', None, []
        self._icon = QPushButton()
        self._icon.setEnabled(False)
        self._icon.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self._lead, self._offer = QLabel(), QLabel()
        for label in (self._lead, self._offer):
            label.setTextFormat(Qt.TextFormat.RichText)
            label.setWordWrap(True)
            label.setAlignment(Qt.AlignmentFlag.AlignHCenter | Qt.AlignmentFlag.AlignTop)
            theme.follow_text_size(label, 1)
        self._offer.setTextInteractionFlags(Qt.TextInteractionFlag.LinksAccessibleByMouse
                                            | Qt.TextInteractionFlag.LinksAccessibleByKeyboard)
        self._offer.setVisible(False)
        self._offer.linkActivated.connect(window._take_layout_suggestion)
        column.addWidget(self._icon, 0, Qt.AlignmentFlag.AlignHCenter)
        column.addWidget(self._lead)
        column.addWidget(self._offer)
        column.addStretch(1)
        super().__init__(inner)
        self.setVisible(False)

    @property
    def offer_label(self) -> QLabel:
        """The rich-text line of "Did you mean" and of the other Transcriptions choices
        (``window.layout_suggestion_label``)."""
        return self._offer

    def state(self) -> str:
        return self._state

    def refresh(self, again=False) -> None:
        """Show what ``state_of`` says, built again where it changed (*again*: in any case)."""
        window, state = self._window, state_of(self._window)
        if state != self._state:
            if self._state == IDLE:
                window._recent_searches_gone = False       # its Undo was for that moment
            self._state, self._key = state, None
            # No columns to name over a page that has no results at all.
            window.results_table.horizontalHeader().setVisible(state not in (IDLE, NOTHING))
            self.setVisible(bool(state))
        if not state:
            return
        key = self._what(state)
        if key != self._key or again:
            self._key = key
            self._fill(state)

    def _what(self, state):
        """What the page's words depend on."""
        window = self._window
        if state == IDLE:
            return (window.mode_combo.currentIndex(), _scope(window), _catalog(window), _shelf() is not None)
        if state == NOTHING:
            found = getattr(window, '_empty_offers', None)
            return (repr(window._nothing_found), found and (offers.shown_targets(found), found['catalog']))
        return len(window.last_results)

    def _fill(self, state) -> None:
        column = self.widget().layout()
        for row in self._rows:
            column.removeWidget(row)
            row.hide()
            row.deleteLater()
        icon, lead, self._rows = getattr(self, '_' + state)()
        flat(self._icon, icon, side=ICON_SIDE)
        self._lead.setText(lead)
        for row in self._rows:
            column.insertWidget(column.count() - 1, row)
        self.verticalScrollBar().setValue(0)
        search_bars.chain_tab(self._window)

    # -- before a search ------------------------------------------------------------------------

    def _idle(self):
        window = self._window
        mode, own = MODE_VALUES[window.mode_combo.currentIndex()], _scope(window) == 'local'
        rows = []
        if mode == 'pgp_tags':
            lead = tr("Ready to search.")
        elif mode in TEXT_MODES:
            lead = tr("Type words or a phrase to search My Library") if own else tr(
                "Type words or a phrase to search the transcriptions")
        else:
            lead = mode_lead(mode, tr)
        if load_app_config().get(SHOW_RECENT, True):
            rows += self._recent()
        elif getattr(window, '_recent_searches_gone', False):
            undo = _link(tr("Undo"), "undo", self._show_again)
            rows.append(_row(FlowText(tr("Recent searches will not be shown here. You can turn them back on "
                                         "in Settings.")), undo))
        if mode != 'pgp_tags' and not own:          # the examples are of the Genizah's texts
            rows.append(_row(QuietLabel(tr("Or try an example search ({mode}):").format(mode=tr(MODE_NAMES[mode])))))
            rows.append(_row(*[pill(text, "search", lambda t=text: offers.run_query(window, t, mode))
                               for text in mode_examples(mode, EXAMPLES_SHOWN)]))
        ways = [_link(tr("Tabular Search"), "grid_view", window.btn_query_builder.click)]
        if _catalog(window) and mode != CATALOG:
            ways.append(_link(tr("Search the catalogue"), "library_books", self._to_catalog))
        if _shelf() is not None:
            ways.append(_link(tr("Pick from the shelf"), "tool:shelf", window.open_shelf_picker))
        rows.append(_row(QuietLabel(tr("More ways to start:"), whole=True), *ways))
        return "search", html.escape(lead), rows

    def _recent(self) -> list:
        window = self._window
        entries = [] if getattr(window, '_recent_hidden_now', False) else recent_searches()
        if not entries:
            return []
        self._close = flat(QPushButton(), "close", tip=tr("Hide the recent searches"), side=CLOSE_SIDE)
        self._close.clicked.connect(lambda _checked=False: self._ask_to_hide())
        pills = [pill(entry['query'].strip(), "history", lambda e=entry: run_again(window, e),
                      tip=_mode_of(entry)) for entry in entries]
        return [_row(QuietLabel(tr("Recent searches") + ":", whole=True), self._close, gap=2), _row(*pills)]

    def hide_menu(self) -> QMenu:
        """The x's two choices."""
        menu = QMenu(self)
        menu.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        menu.addAction(tr("Hide for now")).triggered.connect(lambda _checked=False: self._hide_recent(False))
        menu.addAction(tr("Don't show again")).triggered.connect(lambda _checked=False: self._hide_recent(True))
        return menu

    def _ask_to_hide(self) -> None:
        menu, at = self.hide_menu(), QPoint(0, self._close.height())
        if self.layoutDirection() == Qt.LayoutDirection.RightToLeft:
            at.setX(self._close.width() - menu.sizeHint().width())
        menu.popup(self._close.mapToGlobal(at))

    def _hide_recent(self, for_good) -> None:
        if for_good:
            save_app_config({SHOW_RECENT: False})
            self._window._recent_searches_gone = True
        else:
            self._window._recent_hidden_now = True
        self._window.query_input.setFocus()
        self.refresh(again=True)

    def _show_again(self) -> None:
        self._window._recent_searches_gone = False
        save_app_config({SHOW_RECENT: True})
        self._window.query_input.setFocus()
        self.refresh(again=True)

    def _to_catalog(self) -> None:
        self._window.mode_combo.setCurrentIndex(MODE_INDEX_CATALOG)
        self._window.query_input.setFocus()

    # -- after one ------------------------------------------------------------------------------

    def _nothing(self):
        window, found = self._window, self._window._nothing_found
        said = html.escape(tr("No results for {query} in {mode}."))
        said = said.replace("{mode}", html.escape(tr(MODE_NAMES[found['mode']])))
        said = said.replace("{query}", f"<b>{FSI}{html.escape(found['query'])}{PDI}</b>")
        if found['partial']:
            said += html.escape(f" ({tr('Partial results')})")
        rows, again, links = [], [], []
        shown = getattr(window, '_empty_offers', None)
        for target in offers.shown_targets(shown) if shown else ():
            text = offers.offer_text(target, shown['query'], shown['catalog'])
            take = lambda t=target: window._take_layout_suggestion(f'offer:{t}')  # noqa: E731
            if target in (CATALOG, PARALLELS):
                links.append(_link(text, "library_books" if target == CATALOG else "tool:parallels", take))
            else:
                again.append(pill(text, "search", take))
            if len(links) + len(again) == 1:
                first = links or again
        for widgets in ((links, again) if (links or again) and first is links else (again, links)):
            if widgets:
                name = (QuietLabel(tr("Search again in:"), whole=True),) if widgets is again else ()
                rows.append(_row(*name, *widgets))
        return "search_off", said, rows

    def _filtered(self):
        count, window = len(self._window.last_results), self._window
        said = (tr("The filters hide the only result.") if count == 1
                else tr("The filters hide all {count} results.").format(count=f"{count:,}"))
        return "filter_alt", html.escape(said), [_row(pill(
            tr("Clear the filters"), "close", lambda: result_filters.clear_result_filters(window)))]

    def _excluded(self):
        count, window = len(self._window.last_results), self._window
        said = (tr("The only result is in a shelfmark that is left out.") if count == 1
                else tr("All {count} results are in shelfmarks that are left out.").format(count=f"{count:,}"))
        return "block", html.escape(said), [_row(pill(
            tr("Stop leaving them out"), "close", lambda: result_filters.clear_exclusions(window)))]


def _scope(window) -> str:
    return window.corpus_scope_combo.currentData() or 'genizah'


def _catalog(window) -> bool:
    return bool(getattr(window, '_catalog_offered', False))


def _shelf():
    """The shelf tree, where the program has it (it opens in the background, a moment after start)."""
    from desktop.widgets.shelfmark_tree_picker import shelf_tree_service  # noqa: PLC0415 - heavy; Browse's
    return shelf_tree_service()


def _mode_of(entry) -> str:
    index = (entry.get('search_params') or {}).get('mode_index')
    return tr(MODE_NAMES[MODE_VALUES[index]]) if isinstance(index, int) and 0 <= index < len(MODE_VALUES) else ''


def run_again(window, entry) -> None:
    """A recent search, clicked: its text and settings put back, and run, as from the history."""
    if not window.is_searching:
        window._restore_regular_search_from_state(entry.get('state') or {}, entry)


def follow(window) -> EmptyPage:
    """The page over *window*'s results table, as ``window.search_empty``; it follows the mode and
    where to search."""
    window.search_empty = page = EmptyPage(window)
    over = QVBoxLayout(window.results_table.viewport())
    over.setContentsMargins(0, 0, 0, 0)
    over.addWidget(page)
    for combo in (window.mode_combo, window.corpus_scope_combo):
        combo.currentIndexChanged.connect(lambda _index: page.refresh())
    return page
