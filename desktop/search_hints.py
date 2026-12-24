# -*- coding: utf-8 -*-
"""What the Search tab adds to a search by itself, said on a line under the results' own
(the website's: ``web/pages/search_input_notice.py``).

* A shelfmark typed as words (``shared/search_box_input.py``) runs in Shelfmark mode, the mode list
  left as it was: "Searched as a shelfmark.", with "Search as text instead". A system number opens its
  manuscript in Browse.
* After a short text search: "Also: N shelfmarks whose catalogue records mention ...", where the
  catalogue has at least as many as the results do. It runs the words in Catalog.
* After a catalogue search with near spellings: the spellings that were searched too.

Functions take the window. Tests: tests/test_desktop_search_hints_qt.py.
"""
from __future__ import annotations

from PyQt6.QtWidgets import QPushButton

from desktop import empty_search_offers as offers
from desktop.browse_bars import Group, QuietLabel, flat, line
from desktop.catalog_search import MODE_INDEX_CATALOG, MODE_VALUES
from desktop.search_chips import plain
from desktop.widgets import ElidingButton
from desktop.widgets.icons import set_icon
from genizah_core import tr
from shared.empty_search_offers import CATALOG, word_count
from shared.search_box_input import TEXT_MODES, search_box_input_kind

#: A text search of this many words or fewer is followed by the catalogue's count.
MOST_WORDS = 3
#: The near spellings named; more are " …".
MOST_FORMS = 8


def build(window):
    """The line, as ``window.search_hint_line``; hidden while it says nothing."""
    w = window
    w._hint_as_text = flat(QPushButton(tr("Search as text instead")), "search")
    w._hint_as_text.clicked.connect(lambda _checked=False: search_as_text(w))
    w._hint_typed = Group(QuietLabel(tr("Searched as a shelfmark."), whole=True), w._hint_as_text)
    w._hint_also = flat(ElidingButton())
    set_icon(w._hint_also, "library_books", label=True)
    w._hint_also.clicked.connect(lambda _checked=False: _to_catalog(w))
    w._hint_forms = QuietLabel()
    w.search_hint_line = line(w._hint_typed, w._hint_also, w._hint_forms)
    clear(w)
    return w.search_hint_line


def _show(window, *widgets) -> None:
    for widget in widgets:
        widget.setVisible(True)
    window.search_hint_line.setVisible(True)


def clear(window) -> None:
    """Nothing to say: a new search, New Search."""
    window._catalog_also = None
    if getattr(window, 'search_hint_line', None) is None:
        return
    for widget in (window._hint_typed, window._hint_also, window._hint_forms, window.search_hint_line):
        widget.setVisible(False)


def mode_for(window, query, mode_index, plain_run=True):
    """The mode *query* runs in, typed without a mode's sign while the list shows *mode_index*:
    Shelfmark's for a shelfmark in a text mode. None for a system number, which is opened in Browse
    here. *plain_run*: a search of the Genizah outside Lab Mode; the files of My Library may
    hold a shelfmark as text."""
    as_text = getattr(window, '_as_text_query', None) == query
    window._as_text_query = query if as_text else None
    if as_text or not plain_run or MODE_VALUES[mode_index] not in TEXT_MODES:
        return mode_index
    kind = search_box_input_kind(query)
    if kind == 'sys_id':
        window._browse_open_field('sys_id', query)
        return None
    if kind == 'shelfmark':
        window._typed_shelfmark = query
        return MODE_VALUES.index('Shelfmark')
    return mode_index


def search_as_text(window) -> None:
    """The shelfmark just searched, again as words, in the mode the list shows."""
    query = getattr(window, '_typed_shelfmark', None)
    if not query or window.is_searching:
        return
    window._as_text_query = query
    offers.run_query(window, query, MODE_VALUES[window.mode_combo.currentIndex()])


def finished(window, results, stopped=False) -> None:
    """The run ended with *results*: what there is to add to them."""
    if getattr(window, 'search_hint_line', None) is None:
        return
    if getattr(window, '_typed_shelfmark', None):
        _show(window, window._hint_typed)
    if not results:
        return
    if window._history_mode_index() == MODE_INDEX_CATALOG:
        forms = (results[0].get('catalogue_search') or {}).get('near_forms') or []
        if forms:
            said = ', '.join(forms[:MOST_FORMS]) + (' …' if len(forms) > MOST_FORMS else '')
            window._hint_forms.setText(tr("Also searched: {forms}").format(forms=said))
            _show(window, window._hint_forms)
    elif not stopped and _catalogue_wanted(window):
        run_id, query, _mode = window._layout_offer
        window._catalog_also = {'run': run_id, 'query': query,
                                'shelfmarks': len({r['display']['id'] for r in results})}
        offers.count_catalog(window, run_id, query)


def _catalogue_wanted(window) -> bool:
    """A text search of a few words, over all of the Genizah, with every result it found shown:
    narrowed, its shelfmarks would not be what the catalogue's count is compared with."""
    offer, params = getattr(window, '_layout_offer', None), getattr(window, '_last_search_params', None) or {}
    if not offer or not getattr(window, '_catalog_offered', False) or not 1 <= word_count(offer[1]) <= MOST_WORDS:
        return False
    if window.refinement_chain or window._shown_results_capped() or window.pre_search_restrict_sys_ids is not None:
        return False
    if params.get('exclude_words') or params.get('text_position'):
        return False
    return window._current_result_view().count == len(window.last_results)


def on_counted(window, run_id, query, total) -> bool:
    """The catalogue's count for "Also:", if it was asked for here (else False)."""
    asked = getattr(window, '_catalog_also', None)
    if not asked or asked['run'] != run_id:
        return False
    if run_id == window._run_seq and not window.is_searching and total and total >= asked['shelfmarks']:
        window._hint_also.setText(plain(tr("Also: {count} shelfmarks whose catalogue records mention {query}").format(
            count=f"{total:,}", query=query)))
        _show(window, window._hint_also)
    return True


def _to_catalog(window) -> None:
    asked = getattr(window, '_catalog_also', None)
    if asked and not window.is_searching:
        offers.run_query(window, asked['query'], CATALOG)
