# -*- coding: utf-8 -*-
"""The Search tab's offers after a text search that found nothing (the desktop's side of
``shared/empty_search_offers.py``; the website's is ``web/pages/search_input_notice.py``).

They are buttons on the page in the results' place (``desktop/search_idle.py``), under its line
(``layout_suggestion_label``) of "Did you mean <Hebrew>?" and of the other Transcriptions choices,
where the search read fewer than all: "Search again in:" Fuzzy, Variants, Advanced with ``#`` before
the first word, the catalogue with its count (only once counted, and only when it holds the
words), and "Search as a passage in Parallels Search", in the order ``offer_order`` gives for
the query.

A re-run (``run_query``) sets the Search tab's controls through one helper (``set_target``) and runs the
search's own query again, with every other control as it is. The Parallels link fills the
Parallels Search text and chooses letter-level search; it runs nothing.

Functions take the window (``GenizahGUI``), which wires them in as methods. Tests:
``tests/test_desktop_empty_search_offers.py``.
"""
from __future__ import annotations

import html

from genizah_core import tr
from shared.empty_search_offers import (
    ADVANCED, CATALOG, PARALLELS, advanced_query, offer_order, rerun_box_text,
)

from desktop.catalog_search import MODE_VALUES, CatalogCountWorker, catalog_options

#: The links' names (keys of shared/genizah_translations.py).
OFFER_NAMES = {'variants': 'Variants', 'fuzzy': 'Fuzzy', ADVANCED: 'Advanced', CATALOG: 'Catalog'}


def _passage_offered() -> bool:
    """Letter-level parallels are searchable here (the Genizah index is loaded)."""
    try:
        from desktop import passage_lifecycle
        return bool(passage_lifecycle.passage_available())
    except Exception:
        return False


def begin(window, run_id, query, mode_value):
    """After the run *run_id* (a text search in the mode *mode_value*, a ``MODE_VALUES``
    value) found nothing: work out its offers, show them, and count the catalogue off the UI
    thread when it is among them."""
    targets = offer_order(mode_value, query, catalog_offered=bool(getattr(window, '_catalog_offered', False)),
                          parallels_offered=_passage_offered())
    window._empty_offers = {'run': run_id, 'query': query, 'targets': targets, 'catalog': None}
    render(window)
    if CATALOG in targets:
        count_catalog(window, run_id, query)


def count_catalog(window, run_id, query):
    """How many manuscripts' catalogue records hold the words (desktop/catalog_search.py,
    off the UI thread)."""
    options = catalog_options(window.chk_catalog_near.isChecked(), window.chk_catalog_translations.isChecked())
    worker = CatalogCountWorker(query, options, run_id, window)
    worker.counted.connect(window._on_catalog_counted)
    if not hasattr(window, '_catalog_count_workers'):
        window._catalog_count_workers = set()
    window._catalog_count_workers.add(worker)
    worker.finished.connect(lambda w=worker: catalog_count_worker_done(window, w))
    worker.start()


def catalog_count_worker_done(window, worker):
    getattr(window, '_catalog_count_workers', set()).discard(worker)
    worker.deleteLater()


def on_catalog_counted(window, run_id, query, total):
    """The count arrived: for the line under the results (``search_hints``), or written on the
    catalogue's button, unless another search has started meanwhile or the page was cleared; at 0
    the button stays away."""
    from desktop import search_hints  # noqa: PLC0415 - it imports this module
    if search_hints.on_counted(window, run_id, query, total):
        return
    offers = getattr(window, '_empty_offers', None)
    if (not offers or offers['run'] != run_id or run_id != window._run_seq or window.is_searching
            or run_id <= getattr(window, '_layout_cleared_run', 0)):
        return
    offers['catalog'] = total
    render(window)


def shown_targets(offers) -> tuple:
    """The offers on the page now: the catalogue only once counted, with something to find."""
    return tuple(t for t in offers['targets'] if t != CATALOG or offers['catalog'])


def _link(href, text):
    return f'<a href="{html.escape(href)}">{html.escape(text)}</a>'


def offer_text(target, query, catalog_count=None) -> str:
    """A button's text: the mode's name; Advanced with what it runs (the first word, a
    right-to-left mark before the sign so it stays beside its Hebrew word); the catalogue
    with its count; Parallels Search as a sentence."""
    if target == PARALLELS:
        return tr('Search as a passage in Parallels Search')
    if target == CATALOG:
        return tr('{count} shelfmarks whose catalogue records mention {query}').format(
            count=f'{catalog_count:,}', query=query)
    name = tr(OFFER_NAMES[target])
    if target != ADVANCED:
        return name
    words = query.split()
    return f"{name}: ‏#{words[0]}{' …' if len(words) > 1 else ''}"


def render(window):
    """"Did you mean <Hebrew>?" when it is asked, after the other Transcriptions choices
    (``_with_narrowed_sources_prefix``), and the page they stand on with the offers."""
    hebrew = getattr(window, '_layout_suggestion', None)
    if hebrew:
        # One run of text: in Hebrew the preposition is glued to the word.
        asked = html.escape(tr("Did you mean {query}?")).replace('{query}', _link('layout', hebrew))
        window.layout_suggestion_label.setText(window._with_narrowed_sources_prefix(asked))
        window.layout_suggestion_label.setVisible(True)
    from desktop import search_idle  # noqa: PLC0415 - it imports this module
    search_idle.refresh(window)


def set_target(window, target):
    """Set the Search tab's controls for an offer's *target* (``'variants'``, ``'fuzzy'``,
    ``'responsa'``, ``'Catalog'``): the one place an offer sets them, through the mode list's
    row. Fuzzy is a choice inside Variants since 12.0, and ``'fuzzy'`` the list's hidden Fuzzy
    row, which the Variants row shows as Variants with Fuzzy chosen (desktop/variant_choice.py)."""
    window.mode_combo.setCurrentIndex(MODE_VALUES.index(target))


def take(window, href):
    """A link ``offer:<target>``, clicked: the same query again in *target* (Advanced with
    ``#`` before its first word), or, for Parallels Search, its text filled in."""
    offers = getattr(window, '_empty_offers', None)
    target = href[len('offer:'):]
    if not offers or window.is_searching or target not in shown_targets(offers):
        return
    query = offers['query']
    if target == PARALLELS:
        open_parallels(window, query)
        return
    run_query(window, advanced_query(query) if target == ADVANCED else query, target)


def run_query(window, query, target):
    """*query* in the mode *target* (as ``set_target``'s), every other control as it is."""
    if window.is_searching:
        return
    window._hide_layout_suggestion()
    set_target(window, target)
    # Signals blocked: the box's live handler (_on_query_text_changed) would take away the sign
    # rerun_box_text puts first (``~ ?abc``), and the search would then read the query's own.
    window.query_input.blockSignals(True)
    try:
        window.query_input.setText(rerun_box_text(query, target))
    finally:
        window.query_input.blockSignals(False)
    window.toggle_search()


def open_parallels(window, query):
    """Parallels Search with *query* as its text and letter-level search chosen, where it can
    be; nothing runs until the reader presses its button."""
    window.comp_text_area.setPlainText(query)
    combo = getattr(window, 'comp_method_combo', None)
    if combo is not None:
        index = combo.findData('passage')
        item = combo.model().item(index) if index >= 0 and hasattr(combo.model(), 'item') else None
        if index >= 0 and (item is None or item.isEnabled()):
            combo.setCurrentIndex(index)
    window._set_active_tab(window.composition_tab)
    window.comp_text_area.setFocus()
