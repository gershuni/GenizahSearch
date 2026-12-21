# -*- coding: utf-8 -*-
"""The Search tab's results line: right above the results table, how many results there are
and the filters that work on the results already found -- Domains, Measurements, Search within
the results, the My Library filter and "Matched in".

The line above it (``search_row2``) keeps what decides the search itself: Transcriptions, Gap,
Tabular Search, Focus Search, the mode's own controls and Exclude Shelfmarks. Together they
were too wide for one line below about 1,700 px, and the last filter wrapped onto a line of its
own. The website splits them the same way: its results row holds the count and the result
filters.

The line shows while there is a result list -- even one whose every row a filter hides, so the
filter can always be undone -- and hides with it (``refresh``). The count is written by the
window's status composer (``GenizahGUI._search_status_summary``), so it never says more than the
status line does.

The filter widgets themselves are the window's (made in ``create_search_tab``); this module
only places them. Moved out of genizah_app.py, which may not grow (tests/test_size_ratchet.py).
"""
from __future__ import annotations

from PyQt6 import sip
from PyQt6.QtCore import QObject, QTimer
from PyQt6.QtGui import QFont
from PyQt6.QtWidgets import QLabel

from desktop import result_filters
from desktop.widgets.flow_layout import FlowWidget
from desktop.widgets.tab_order import chain_tab_order, widgets_in_layout_order
from genizah_core import tr

#: The window's result filters, in the order the line shows them after the count.
FILTERS = ('btn_domain_filter', 'lbl_domain_filter', 'btn_measurement_filter',
           'search_within_btn', 'local_filter_btn_search', 'local_filter_inactive_lbl_search')


def build(window) -> FlowWidget:
    """The line, as ``window.search_results_line``, with the count first
    (``window.results_line_count``), then the window's result filters and "Matched in"
    (``result_filters.add_matched_in_filter``). Hidden until there are results."""
    line = FlowWidget(margin=0)
    count = QLabel('')
    font = count.font()
    font.setWeight(QFont.Weight.DemiBold)
    count.setFont(font)
    line.flow.addWidget(count)
    for name in FILTERS:
        line.flow.addWidget(getattr(window, name))
    result_filters.add_matched_in_filter(window, line.flow)
    line.setVisible(False)
    window.search_results_line = line
    window.results_line_count = count
    return line


def attach(window):
    """The line, to put at the top of the results table's container: it follows the table's
    rows from now on (``refresh``), once the change that moved them is over. A new search, New
    and an error clear the table's rows before the list (``last_results``): refreshed at once,
    the line saw the old list and kept the previous search's count above the empty table.
    The timer is the line's, so it goes with it: a window torn down deletes the line before
    the table, whose model still says its rows are removed, so the timer is checked first."""
    timer = QTimer(window.search_results_line, singleShot=True, interval=0,
                   timeout=lambda: refresh(window))
    model = window.results_table.model()
    for signal in (model.rowsInserted, model.rowsRemoved, model.modelReset):
        signal.connect(lambda *_args: None if _gone(timer) else timer.start())
    return window.search_results_line


def chain_tab(window) -> list:
    """Tab goes from the end of line 2 to the results line: once both are in one window."""
    before = widgets_in_layout_order(window.search_row2.flow)[-1:]
    return chain_tab_order(before + widgets_in_layout_order(window.search_results_line.flow))


def _gone(obj) -> bool:
    """*obj* is missing, or a Qt object already destroyed: the table's model still says its
    rows are removed while the window is torn down, after the table itself is gone."""
    return obj is None or (isinstance(obj, QObject) and sip.isdeleted(obj))


def has_results(window) -> bool:
    """A result list to filter: the list, or rows in the table (a preview while it runs)."""
    table = getattr(window, 'results_table', None)
    return bool(getattr(window, 'last_results', None)) or bool(not _gone(table) and table.rowCount())


def refresh(window) -> None:
    """Show the line while there are results, hide it and its count without them."""
    line = getattr(window, 'search_results_line', None)
    if _gone(line) or _gone(getattr(window, 'results_line_count', None)):
        return
    shown = has_results(window)
    if not shown:
        window.results_line_count.setText('')
    line.setVisible(shown)


def count_text(visible: int, total: int, capped: bool = False) -> str:
    """'52 results', '1 result', or 'Showing 12 of 52 results' while filters hide some;
    a list that was cut off shows its total as '25,000+'."""
    if visible == total and not capped:
        return tr("1 result") if total == 1 else tr("{} results").format(f"{total:,}")
    total_text = f"{total:,}" + ("+" if capped else "")
    if total_text == "1":
        return tr("Showing {} of 1 result").format(visible)
    return tr("Showing {} of {} results").format(f"{visible:,}", total_text)


def _count_label(window):
    """The window's count label, or None: a window built without the line (a test's stand-in),
    or one being torn down."""
    count = getattr(window, 'results_line_count', None)
    return count if isinstance(count, QLabel) and not sip.isdeleted(count) else None


def show_count(window, visible: int, total: int, capped: bool = False) -> None:
    """Write the count (from the status composer), and show the line if there are results."""
    count = _count_label(window)
    if count is None:
        return
    count.setText(count_text(visible, total, capped) if total else '')
    refresh(window)


def update_count(window) -> None:
    """The count from the window's own result view, for the moments no status line is composed:
    a new search whose every result a kept filter hides adds no row, and ``load_next_batch``
    returns before composing one -- the count would stay blank. Then show or hide the line."""
    if _count_label(window) is None:
        return
    results = getattr(window, 'last_results', None) or []
    if results:
        show_count(window, window._current_result_view().count, len(results),
                   window._shown_results_capped())
    else:
        refresh(window)
