# -*- coding: utf-8 -*-
"""The Search tab's result filters added with the translations (the owner, 2026-11-29): the
"Matched in" combo -- which kind of text a result matched in -- and the counts the Printed
filter's toast shows.

GenizahGUI keeps only the wiring. Its methods of these names ARE these functions
(``_refresh_matched_in_counts = result_filters.refresh_matched_in_counts``), so each takes the
window first and reaches the window's other methods through it, as the tests' stand-ins borrow
them (tests/test_desktop_matched_in_filter.py's ``_Search``). Moved out of genizah_app.py whole,
which may not grow (tests/test_size_ratchet.py). Their effect on the kept rows is
desktop/result_view.py's.
"""
from __future__ import annotations

from PyQt6.QtWidgets import QComboBox, QLabel

from genizah_core import tr
from shared.editions_search import MATCH_KINDS, matched_in, offers_matched_in

#: The "Matched in" filter's values and labels: which kind of text a result matched in --
#: shared.editions_search.MATCH_KINDS -- plus 'all' for no filter. Shown only over results
#: that offer it (shared.editions_search.offers_matched_in): a search that read the scholarly
#: editions, grouped by page.
MATCHED_IN_CHOICES = (('all', "All"), ('automatic', "Automatic transcription"),
                      ('scholarly', "Scholarly transcription"), ('translation', "Translation"))
MATCHED_IN_LABELS = dict(MATCHED_IN_CHOICES)
MATCHED_IN_KEYS = frozenset(MATCHED_IN_LABELS)


def restore_matched_in_choice(window, choice):
    """Put a saved "Matched in" choice in place (session JSON) on *window*, without saving it
    again, and show/hide the control to match its current results. Anything but a known value
    (an older file, a damaged one, or New's reset) falls back to 'all' -- never left on a row
    the combo does not offer. A function, not a method: restore_sources_choice's pattern
    (desktop/search_sources.py)."""
    window._matched_in_state_search = choice if choice in MATCHED_IN_KEYS else 'all'
    combo = getattr(window, 'matched_in_combo', None)
    if combo is not None:
        idx = combo.findData(window._matched_in_state_search)
        combo.blockSignals(True)
        combo.setCurrentIndex(idx if idx >= 0 else 0)
        combo.blockSignals(False)
    update = getattr(window, '_update_matched_in_visibility_search', None)
    if callable(update):
        update()


def add_matched_in_filter(window, row):
    """The "Matched in" label and combo, added to the results toolbar *row* (create_search_tab)
    as ``window.lbl_matched_in`` / ``window.matched_in_combo``: hidden until the results offer
    it (update_matched_in_visibility)."""
    window.lbl_matched_in = QLabel(tr("Matched in") + ":")
    window.matched_in_combo = QComboBox()
    for key, label in MATCHED_IN_CHOICES:
        window.matched_in_combo.addItem(tr(label), key)
    tip = tr("Show only the results that matched in this kind of text")
    window.matched_in_combo.setToolTip(tip)
    window.lbl_matched_in.setToolTip(tip)
    window.matched_in_combo.currentIndexChanged.connect(window._on_matched_in_changed)
    window.lbl_matched_in.setVisible(False)
    window.matched_in_combo.setVisible(False)  # hidden until the results offer it
    row.addWidget(window.lbl_matched_in)
    row.addWidget(window.matched_in_combo)


def matched_in_status_note(choice):
    """' (Automatic transcription)' etc. on the results line while the filter narrows them,
    else ''."""
    if choice not in (None, 'all') and choice in MATCHED_IN_LABELS:
        return f" ({tr(MATCHED_IN_LABELS[choice])})"
    return ''


# -- GenizahGUI's methods (the window first) -----------------------------------------------

def set_matched_in_choice(window, choice):
    """Put a saved choice in place (restore_matched_in_choice)."""
    restore_matched_in_choice(window, choice)


def on_matched_in_changed(window, _index=None):
    """Apply the chosen "Matched in" filter to the shown results, and remember it."""
    combo = getattr(window, 'matched_in_combo', None)
    choice = combo.currentData() if combo is not None else None
    window._matched_in_state_search = choice if choice in MATCHED_IN_KEYS else 'all'
    window._apply_results_table_filters()
    window._schedule_session_save()


def update_matched_in_visibility(window):
    """Show/hide the "Matched in" filter based on whether the results offer it (a search
    that read the scholarly editions, grouped by page: shared.editions_search.offers_matched_in)."""
    shown = offers_matched_in(getattr(window, 'last_results', None) or [])
    window._refresh_matched_in_counts()
    for name in ('lbl_matched_in', 'matched_in_combo'):
        widget = getattr(window, name, None)
        if widget is not None:
            widget.setVisible(shown)


def matched_in_counts(window):
    """``{'automatic': n, 'scholarly': n, 'translation': n}`` over the whole result list
    (shared.editions_search.matched_in) -- the same base as the Domains filter's own counts
    (``_result_domain_counts``): the whole list, not narrowed by the other active result
    filters. Each row's own 'sources'/'members' decide its kinds; nothing here is fetched
    asynchronously, so a count is never partial once there are results to count."""
    results = getattr(window, 'last_results', None) or []
    return {kind: sum(1 for r in results if matched_in(r, kind)) for kind in MATCH_KINDS}


def refresh_matched_in_counts(window):
    """Write each "Matched in" choice's count into the combo (the owner, 2026-11-29): how
    many of the whole result list it would leave. 'All' carries none, as the website leaves
    its own 'All' bare. Called whenever the results or another result filter change
    (_apply_results_table_filters), so a stale count never survives a new search."""
    combo = getattr(window, 'matched_in_combo', None)
    if combo is None:
        return
    counts = window._matched_in_counts()
    for i in range(combo.count()):
        key = combo.itemData(i)
        label = MATCHED_IN_LABELS.get(key, key)
        if key in (None, 'all'):
            combo.setItemText(i, tr(label))
        else:
            combo.setItemText(i, f"{tr(label)} ({counts.get(key, 0)})")


# -- The Printed filter's counts (the owner, 2026-11-29) ------------------------------------

def printed_filter_counts(window):
    """``{'all': total, 'hide_printed': n, 'only_printed': m}``: how many of the whole
    result list each Printed state would leave (the same base as the Domains filter's own
    counts), or None while PrintedBadgeWorker has not answered for these results yet
    (_printed_badges_ready) -- never shown as 0 for "not known yet"."""
    if not getattr(window, '_printed_badges_ready', False):
        return None
    results = getattr(window, 'last_results', None) or []
    printed_ids = getattr(window, '_printed_sys_ids', None) or set()
    printed = sum(1 for r in results if window._result_sid(r) in printed_ids)
    return {'all': len(results), 'hide_printed': len(results) - printed, 'only_printed': printed}


def printed_filter_message(window):
    """The status bar's word for the Printed filter's new state, with how many results it
    leaves -- left off while PrintedBadgeWorker has not answered yet (printed_filter_counts),
    as on 'all' itself (nothing narrowed to count)."""
    state = window._printed_filter_state
    message = {'all': tr('Showing all'), 'hide_printed': tr('Hiding printed'),
               'only_printed': tr('Only printed')}.get(state, '')
    counts = window._printed_filter_counts()
    if counts is not None and state != 'all':
        message = f"{message} ({counts[state]})"
    return message
