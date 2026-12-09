# -*- coding: utf-8 -*-
"""The Search tab's offers after a text search that found nothing (the desktop's side of
``shared/empty_search_offers.py``; the website's is ``web/pages/search_input_notice.py``).

They are links on the line inside the empty results box (``layout_suggestion_label``), under
"Did you mean <Hebrew>?" when that is shown and after the other Transcriptions choices when
the search read fewer than all: "Search again in:" Fuzzy, Variants, Advanced with ``#`` before
the first word, the catalogue with its count (only once counted, and only when it holds the
words), and "Search as a passage in Parallels Search", in the order ``offer_order`` gives for
the query.

A re-run sets the Search tab's controls through one helper (``set_target``) and runs the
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
    """The count arrived: written on the catalogue's link, unless another search has started
    meanwhile or the line was cleared; at 0 the link stays away."""
    offers = getattr(window, '_empty_offers', None)
    if (not offers or offers['run'] != run_id or run_id != window._run_seq or window.is_searching
            or run_id <= getattr(window, '_layout_cleared_run', 0)):
        return
    offers['catalog'] = total
    render(window)


def shown_targets(offers) -> tuple:
    """The offers on the line now: the catalogue only once counted, with something to find."""
    return tuple(t for t in offers['targets'] if t != CATALOG or offers['catalog'])


def _link(href, text):
    return f'<a href="{html.escape(href)}">{html.escape(text)}</a>'


def offer_text(target, query, catalog_count=None) -> str:
    """A link's text: the mode's name; Advanced with what it runs (the first word, a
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


def offers_html(window) -> str:
    """"Search again in:" and the links, or '' when there are none."""
    offers = getattr(window, '_empty_offers', None)
    if not offers:
        return ''
    targets = shown_targets(offers)
    if not targets:
        return ''
    links = [_link(f'offer:{t}', offer_text(t, offers['query'], offers['catalog'])) for t in targets]
    return html.escape(tr('Search again in:')) + ' ' + ' · '.join(links)


def render(window):
    """The line: "Did you mean <Hebrew>?" when shown, then the offers, after the other
    Transcriptions choices (``_with_narrowed_sources_prefix``)."""
    parts = []
    hebrew = getattr(window, '_layout_suggestion', None)
    if hebrew:
        link = _link('layout', hebrew)
        # One run of text: in Hebrew the preposition is glued to the word.
        parts.append(html.escape(tr("Did you mean {query}?")).replace('{query}', link))
    offers = offers_html(window)
    if offers:
        parts.append(offers)
    if not parts:
        return
    window.layout_suggestion_label.setText(window._with_narrowed_sources_prefix('<br>'.join(parts)))
    window.layout_suggestion_label.setVisible(True)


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
    window._hide_layout_suggestion()
    set_target(window, target)
    # Signals blocked: the box's live handler (_on_query_text_changed) would take away the sign
    # rerun_box_text puts first (``~ ?abc``), and the search would then read the query's own.
    window.query_input.blockSignals(True)
    try:
        window.query_input.setText(rerun_box_text(advanced_query(query) if target == ADVANCED else query, target))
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
