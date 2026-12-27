# -*- coding: utf-8 -*-
"""The Search tab's result filters added with the translations: the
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

import genizah_core
from genizah_core import tr
from shared import new_readings
from shared.editions_search import MATCH_KINDS, matched_in, offers_matched_in

#: The "Matched in" filter's values and labels: which kind of text a result matched in --
#: shared.editions_search.MATCH_KINDS -- plus 'all' for no filter. Shown only over results
#: that offer it (shared.editions_search.offers_matched_in): a search that read the scholarly
#: editions, grouped by page.
MATCHED_IN_CHOICES = (('all', "All"), ('automatic', "Automatic transcription"),
                      ('scholarly', "Scholarly transcription"), ('translation', "Translation"))
MATCHED_IN_LABELS = dict(MATCHED_IN_CHOICES)
MATCHED_IN_KEYS = frozenset(MATCHED_IN_LABELS)


def _known(choice):
    """Is *choice* a value of the filter: one of the kinds, or the new results of the second automatic
    transcription (shared/new_readings.py), "new" or "new:2026-12"?"""
    if choice in MATCHED_IN_KEYS or choice == new_readings.FILTER_NEW:
        return True
    try:
        return str(choice).startswith(new_readings.FILTER_NEW + ':') and bool(
            new_readings.month_name(new_readings.filter_since(str(choice)), 'en'))
    except ValueError:
        return False


def _label(key):
    if key in MATCHED_IN_LABELS:
        return tr(MATCHED_IN_LABELS[key])
    since = new_readings.filter_since(key)
    if since is None:
        return tr("New results only")
    return tr("New results since {month}").format(month=new_readings.month_name(since, genizah_core.CURRENT_LANG))


def _choices(window):
    """The combo's values now: All, the new results where there is a second automatic transcription
    (open, or in the results: a restored search's), the kinds."""
    new = new_readings.filter_values(new_readings.row_months(getattr(window, 'last_results', None) or ()))
    return ['all', *new, *(key for key, _label_ in MATCHED_IN_CHOICES if key != 'all')]


def _offer_choices(window):
    """Put ``_choices`` in the combo when they are others than it holds, keeping the one chosen."""
    combo = getattr(window, 'matched_in_combo', None)
    if combo is None:
        return
    keys, chosen = _choices(window), getattr(window, '_matched_in_state_search', 'all')
    if keys != [combo.itemData(i) for i in range(combo.count())]:
        combo.blockSignals(True)
        combo.clear()
        for key in keys:
            combo.addItem(_label(key), key)
        combo.blockSignals(False)
        window.lbl_matched_in.setText((tr("Matched in") + (" / " + tr("What's new") if len(keys) > len(MATCHED_IN_KEYS)
                                                           else "")) + ":")
    at = combo.findData(chosen)
    if at < 0:                       # a month no batch was added in: nothing is hidden behind it
        window._matched_in_state_search, at = 'all', 0
    if at != combo.currentIndex():
        combo.blockSignals(True)
        combo.setCurrentIndex(at)
        combo.blockSignals(False)


def restore_matched_in_choice(window, choice):
    """Put a saved "Matched in" choice in place (session JSON) on *window*, without saving it
    again, and show/hide the control to match its current results. Anything but a known value
    (an older file, a damaged one, or New's reset) falls back to 'all' -- never left on a row
    the combo does not offer. A function, not a method: restore_sources_choice's pattern
    (desktop/search_sources.py)."""
    window._matched_in_state_search = choice if _known(choice) else 'all'
    combo = getattr(window, 'matched_in_combo', None)
    if combo is not None:
        idx = combo.findData(window._matched_in_state_search)
        combo.blockSignals(True)
        combo.setCurrentIndex(idx if idx >= 0 else 0)
        combo.blockSignals(False)
    update = getattr(window, '_update_matched_in_visibility_search', None)
    if callable(update):
        update()


def clear_result_filters(window):
    """Take away everything that hides results but the exclusions: Domains, Measurements, My
    Library's, "Matched in", the columns', the lists', Printed and "Only results with all terms"."""
    w = window
    w._domain_exclusions = set()
    if w._post_criteria:
        w._post_criteria = {}
        w._recompute_post_criteria()
    w._printed_filter_state = 'all'
    w.results_filters = {}
    w.list_filter_state['active'] = False
    w._local_filter_state_search = 'all'
    w._update_local_filter_btn_search()
    restore_matched_in_choice(w, 'all')
    if w._all_terms_filter:
        w._all_terms_filter, w._all_terms_applied = False, None
        w._update_refinement_strip()
    header = w.chk_search_header
    header.set_filter_active(w.COL_PRINTED, False)
    header.set_star_active(w.COL_ACTIONS, False)       # the lists'
    header.set_filter_active(w.COL_ACTIONS, False)
    w._update_results_filter_indicators()
    _show_again(w)


def clear_exclusions(window):
    """Leave no shelfmark out of the results: Exclude shelfmarks' list and the ones excluded from
    a result's menu."""
    window.word_excluded_sys_ids = set()
    window._clear_exclusions('search')
    _show_again(window)


def _show_again(window):
    window._apply_results_table_filters()
    window.status_label.setText(window._search_status_summary())
    window._schedule_session_save()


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
    if choice not in (None, 'all') and _known(choice):
        return f" ({_label(choice)})"
    return ''


# -- GenizahGUI's methods (the window first) -----------------------------------------------

def set_matched_in_choice(window, choice):
    """Put a saved choice in place (restore_matched_in_choice)."""
    restore_matched_in_choice(window, choice)


def on_matched_in_changed(window, _index=None):
    """Apply the chosen "Matched in" filter to the shown results, and remember it."""
    combo = getattr(window, 'matched_in_combo', None)
    choice = combo.currentData() if combo is not None else None
    window._matched_in_state_search = choice if _known(choice) else 'all'
    window._apply_results_table_filters()
    window._schedule_session_save()


def update_matched_in_visibility(window):
    """Show/hide the "Matched in" filter based on whether the results offer it (a search
    that read the scholarly editions, grouped by page: shared.editions_search.offers_matched_in)."""
    shown = offers_matched_in(getattr(window, 'last_results', None) or [])
    if shown:
        _offer_choices(window)
    window._refresh_matched_in_counts()
    for name in ('lbl_matched_in', 'matched_in_combo'):
        widget = getattr(window, name, None)
        if widget is not None:
            widget.setVisible(shown)


#: Why the results do not offer "Matched in": the search was not one of all the texts; the scholarly
#: transcriptions' index is not ready yet; it has become ready since; it cannot be used now.
OTHER_SEARCH, PREPARING, SEARCH_AGAIN, NOT_SEARCHED = 'other', 'preparing', 'again', 'not searched'


def why_not_offered(window):
    """One of the four above for results that are there without the filter, '' for the rest. What is new is
    known only where the scholarly transcriptions were searched too (shared.new_readings.is_new), and after
    an update of their data the desktop builds their index again, for some minutes."""
    combo = getattr(window, 'matched_in_combo', None)
    if combo is None or not combo.isHidden() or not getattr(window, 'last_results', None):
        return ''
    if window._search_sources() in (None, 'automatic'):
        return OTHER_SEARCH
    ready = getattr(getattr(window, 'searcher', None), 'editions_ready', None)
    if callable(ready) and ready():
        return SEARCH_AGAIN
    index = getattr(window, '_editions_index', None)
    return PREPARING if index is not None and index.preparing() else NOT_SEARCHED


def matched_in_counts(window):
    """``{'automatic': n, 'scholarly': n, 'translation': n}`` over the whole result list
    (shared.editions_search.matched_in) -- the same base as the Domains filter's own counts
    (``_result_domain_counts``): the whole list, not narrowed by the other active result
    filters. Each row's own 'sources'/'members' decide its kinds; nothing here is fetched
    asynchronously, so a count is never partial once there are results to count."""
    results = getattr(window, 'last_results', None) or []
    return {kind: sum(1 for r in results if matched_in(r, kind)) 
            for kind in (*MATCH_KINDS, *(k for k in _choices(window) if k.startswith(new_readings.FILTER_NEW)))}


def refresh_matched_in_counts(window):
    """Write each "Matched in" choice's count into the combo: how
    many of the whole result list it would leave. 'All' carries none, as the website leaves
    its own 'All' bare. Called whenever the results or another result filter change
    (_apply_results_table_filters), so a stale count never survives a new search."""
    combo = getattr(window, 'matched_in_combo', None)
    if combo is None:
        return
    counts = window._matched_in_counts()
    for i in range(combo.count()):
        key = combo.itemData(i)
        if key in (None, 'all'):
            combo.setItemText(i, tr(MATCHED_IN_LABELS['all']))
        else:
            combo.setItemText(i, f"{_label(key)} ({counts.get(key, 0)})")


# -- The Printed filter's counts ------------------------------------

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
