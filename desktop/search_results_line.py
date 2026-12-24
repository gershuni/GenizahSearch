# -*- coding: utf-8 -*-
"""The Search tab's results line, between the search's own controls and the table: one status text,
the filters that work on the results already found, and what is done with them.

* The status (``StatusText``, the window's ``status_label``): "14 results, in 13 shelfmarks", or how
  far a running search has come, with its progress bar beside it. What a status says after a " \u00b7 "
  lasts as long as the results and stands on a quiet line of its own under it (transcriptions that
  were not searched). A message that passes (a list was exported) is ``tell``'s: the window's status
  bar, so it never takes the count's place.
* The filters: Domains and Measurements, each marked while it hides something, My Library, "Matched
  in", and Search within the results.
* At the far end, Add to list and the exports, which act on the ticked results.

Everything but the status shows over results that stand still: not while a search runs, nor with
none (``Over``). What the search did by itself is said on a line of its own under it
(``desktop/search_hints.py``). The line itself shows while there is something to say (``refresh``): before the
first search there is not, and the page under it says how to start (``desktop/search_idle.py``).

The controls are the window's, made in ``create_search_tab``; this module places them. Tests:
tests/test_desktop_search_results_line_qt.py.
"""
from __future__ import annotations

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QTimer
from PyQt6.QtWidgets import QLabel, QVBoxLayout, QWidget

from desktop import result_filters, search_hints, theme
from desktop.browse_bars import LINE_GAP, Group, QuietLabel, _tinted, flat, line
from desktop.widgets import FittedLabel
from desktop.widgets.icons import set_icon, show_star
from genizah_core import tr

#: What the status says while there is nothing to say: the page under the line does.
AT_REST = ("", "Ready.", "Components loaded. Ready.", "Initializing components... Please wait.")
#: How long a passing message stays, in milliseconds.
PASSING_MS = 8000
#: Between what a status says of the results and what it says beside it.
BESIDE = " \u00b7 "


def tell(window, text: str) -> None:
    """A message that passes, in the window's status bar."""
    window.statusBar().showMessage(text, PASSING_MS)


class Note(QLabel):
    """A muted line that wraps, in light and dark; hidden while it says nothing."""

    def __init__(self):
        super().__init__()
        self.setWordWrap(True)
        self.setVisible(False)
        _tinted(self)

    def setText(self, text):  # noqa: N802 - Qt API
        super().setText(text)
        self.setVisible(bool(text))

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.ApplicationPaletteChange:
            _tinted(self)


class StatusText(FittedLabel):
    """The status, bold, up to its first " \u00b7 "; the rest goes to *note*. ``text()`` is all of
    it. *said* is called after each change."""

    def __init__(self, note, said):
        self._whole, self._note, self._said = "", note, said
        super().__init__("")
        font = self.font()
        font.setBold(True)
        self.setFont(font)

    def text(self):
        return self._whole

    def setText(self, text):  # noqa: N802 - Qt API
        self._whole = text or ""
        first, _dot, rest = self._whole.partition(BESIDE)
        super().setText(first)
        self._note.setText(rest)
        self._said()


class Over(Group):
    """A group over the results: shown while they stand still (``allow``), and then only while one
    of *watch* is, where some are given."""

    def __init__(self, *widgets, gap=2, watch=()):
        self._over = False
        super().__init__(*widgets, gap=gap, watch=watch)
        self.setVisible(False)

    def _any_shown(self):
        return self._over and (not self._watched or super()._any_shown())

    def allow(self, over: bool) -> None:
        self._over = over
        self._sync()


class _Follows(QObject):
    """Calls *then* when the widget it watches is shown or hidden."""

    def __init__(self, widget, then):
        super().__init__(widget)
        self._then = then
        widget.installEventFilter(self)

    def eventFilter(self, _watched, event):  # noqa: N802 - Qt API
        if event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            self._then()
        return False


def status(window) -> StatusText:
    """The window's status text, as ``window.status_label``, and its note under the line."""
    window.search_note = Note()
    window.status_label = StatusText(window.search_note, lambda: refresh(window))
    return window.status_label


def build(window) -> QWidget:
    """The line and the note under it, as ``window.search_results_box``."""
    w = window
    # Not role buttons: marked while the filter hides something (``theme.set_marked``).
    for button, icon in ((w.btn_domain_filter, "category"), (w.btn_measurement_filter, "straighten"),
                         (w.local_filter_btn_search, None)):
        if icon:
            set_icon(button, icon, label=True)
        theme.set_marked(button, False, flat=True)
    filters = Over(QuietLabel(tr("Filter:"), whole=True), w.btn_domain_filter, w.btn_measurement_filter,
                   w.local_filter_btn_search, w.local_filter_inactive_lbl_search, gap=4)
    matched = Over(gap=4)
    result_filters.add_matched_in_filter(w, matched.flow)
    matched.watch(w.matched_in_combo)
    within = Over(flat(w.search_within_btn, "tool:search"), watch=(w.search_within_btn,))
    back = Group(flat(w._zero_result_back_btn), watch=(w._zero_result_back_btn,))
    w.btn_add_to_list.setText(tr("Add to list"))
    show_star(w.btn_add_to_list, False)
    to_list = Over(flat(w.btn_add_to_list))
    w.lbl_search_export = QuietLabel(tr("Export") + ":", whole=True)
    w.search_export_row = Over(w.lbl_search_export, *map(flat, w.export_buttons), gap=0)
    w.search_results_line = row = line(
        w.status_label, back, filters, matched, within, after=(to_list, w.search_export_row),
        ruled=(filters, within, w.search_export_row))
    row.flow.insertWidget(1, w.search_progress, 1)
    w._results_groups = (filters, matched, within, to_list, w.search_export_row)
    w.search_results_box = box = QWidget()
    column = QVBoxLayout(box)
    column.setContentsMargins(0, 0, 0, 0)
    column.setSpacing(LINE_GAP)
    column.addWidget(row)
    column.addWidget(w.search_note)
    column.addWidget(search_hints.build(w))
    _follow(w)
    refresh(w)
    return box


def _follow(window) -> None:
    """The line follows the table's rows and the progress bar, once the change that moved them is
    over: a new search, New and an error clear the rows before the list (``last_results``), and
    asked at once the line saw the old list. The timer is the line's, so it goes with it: a window
    torn down deletes the line before the table, whose model still says its rows are removed, so the
    timer is checked first."""
    timer = QTimer(window.search_results_line, singleShot=True, interval=0, timeout=lambda: refresh(window))
    soon = lambda *_args: None if _gone(timer) else timer.start()  # noqa: E731
    model = window.results_table.model()
    for signal in (model.rowsInserted, model.rowsRemoved, model.modelReset):
        signal.connect(soon)
    _Follows(window.search_progress, soon)


def _gone(obj) -> bool:
    """*obj* is missing (a test's stand-in window), or a Qt object already destroyed: the table's
    model still says its rows are removed while the window is torn down."""
    return obj is None or (isinstance(obj, QObject) and sip.isdeleted(obj))


def has_results(window) -> bool:
    """A result list to filter: the list, or rows in the table (a preview while it runs)."""
    table = getattr(window, 'results_table', None)
    return bool(getattr(window, 'last_results', None)) or bool(not _gone(table) and table.rowCount())


def running(window) -> bool:
    """A search runs, or something else that has the progress bar (a session put back)."""
    progress = getattr(window, 'search_progress', None)
    return bool(getattr(window, 'is_searching', False)) or not (_gone(progress) or progress.isHidden())


def refresh(window) -> None:
    """The line as things are now: shown while a search runs, over results, and while the status
    says something; the filters marked while they hide something."""
    if _gone(getattr(window, 'search_results_line', None)):
        return
    busy, results = running(window), has_results(window)
    said = window.status_label.text()
    window.search_results_box.setVisible(busy or results or said not in {tr(rest) for rest in AT_REST})
    for group in window._results_groups:
        group.allow(results and not busy)
    if results:
        mark_filters(window)
    from desktop import search_idle  # noqa: PLC0415 - it imports this module
    search_idle.refresh(window)


def mark_filters(window) -> None:
    """Domains says how many it hides; each filter in use has the look of a toggle that is on."""
    hidden = len(getattr(window, '_domain_exclusions', None) or ())
    window.btn_domain_filter.setText(
        tr("Domains") if not hidden else tr("Domains (1 hidden)") if hidden == 1
        else tr("Domains ({} hidden)").format(hidden))
    for button, on in ((window.btn_domain_filter, hidden),
                       (window.btn_measurement_filter, getattr(window, '_post_criteria', None)),
                       (window.local_filter_btn_search, getattr(window, '_local_filter_state_search', 'all') != 'all')):
        theme.set_marked(button, bool(on))


def count_text(visible: int, total: int, capped: bool = False) -> str:
    """'52 results', '1 result', or 'Showing 12 of 52 results' while filters hide some;
    a list that was cut off shows its total as '25,000+'."""
    if visible == total and not capped:
        return tr("1 result") if total == 1 else tr("{} results").format(f"{total:,}")
    total_text = f"{total:,}" + ("+" if capped else "")
    if total_text == "1":
        return tr("Showing {} of 1 result").format(visible)
    return tr("Showing {} of {} results").format(f"{visible:,}", total_text)


def export_text(ticked: int) -> str:
    """What the export buttons write: every result shown, or the ticked ones."""
    return tr("Export selected ({}):").format(f"{ticked:,}") if ticked else tr("Export") + ":"
