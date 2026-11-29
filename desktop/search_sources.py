# -*- coding: utf-8 -*-
"""The Search tab's Transcriptions choice: which texts a search reads -- the automatic
transcriptions, the scholarly ones (the FGP and PGP editions: editions plan D1) and, once the
scholarly transcriptions' index holds them, their translations (translations plan).

GenizahGUI keeps only the wiring. Its methods of these names ARE these functions
(``_refresh_sources_combo = search_sources.refresh_sources_combo``), so each takes the window
first and reaches the window's other methods through it, as the tests' stand-ins borrow them
(tests/test_desktop_editions_ui.py's ``_Search``). Moved out of genizah_app.py whole, which may
not grow (tests/test_size_ratchet.py).
"""
from __future__ import annotations

import html

from PyQt6.QtGui import QColor, QPalette
from PyQt6.QtWidgets import QMessageBox

from genizah_core import tr

#: The choice's values and labels (the website's: web/pages/search_editions.py), in the order
#: the combo lists them (the owner, 2026-11-29): the two that read the translations
#: (shared.editions_search.TRANSLATION_SOURCES) are shown only while ``translations_ready()``
#: (visible_source_choices, refresh_sources_combo).
SOURCE_CHOICES = (('all', "All"), ('editions', "Scholarly"),
                  ('editions_translations', "Scholarly and translations"),
                  ('translations', "Translations only"), ('automatic', "Automatic only"))
#: The two choices offered only once the scholarly transcriptions' index holds the
#: translations -- shared.editions_search.TRANSLATION_SOURCES, spelled out here so this module
#: need not import it just to filter SOURCE_CHOICES.
TRANSLATION_SOURCE_CHOICE_KEYS = frozenset({'editions_translations', 'translations'})

#: ' · Search restricted to ...' for a run whose Transcriptions choice reads only some of the
#: texts (the combo's own choice, or the owner's English-query question run with 'translations'
#: for that search alone: should_ask_english_query_destination). Never for 'editions' or
#: 'automatic' alone: the desktop named no such restriction before the translations, and the
#: owner asked for these two only.
SOURCES_RESTRICTION_NOTES = {
    'editions_translations': "Search restricted to the scholarly transcriptions and their translations",
    'translations': "Search restricted to the translations (FGP and PGP)",
}


def visible_source_choices(translations_ready):
    """The Transcriptions combo's rows for this moment: all five while the scholarly
    transcriptions' index holds the translations, else the three that read none of them."""
    if translations_ready:
        return SOURCE_CHOICES
    return tuple((key, label) for key, label in SOURCE_CHOICES
                 if key not in TRANSLATION_SOURCE_CHOICE_KEYS)


def sources_combo_tooltip(translations_ready):
    """The Transcriptions combo's (and its label's) tooltip, matching what it offers now."""
    if translations_ready:
        return tr("Search the automatic transcriptions, the scholarly transcriptions (FGP and PGP), "
                  "their translations, or some of them")
    return tr("Search the automatic transcriptions, the scholarly transcriptions (FGP and PGP), "
              "or both")


def sources_restriction_note(sources):
    key = SOURCES_RESTRICTION_NOTES.get(sources)
    return f" · {tr(key)}" if key else ''


def narrowed_sources_try_links(choice, translations_ready):
    """'No matches with this choice of transcriptions. Try: <link> <link> ...' (the owner,
    2026-11-29): a text search run with a Transcriptions choice other than All that found
    nothing offers every other choice the combo offers now (visible_source_choices; All first,
    as that tuple orders them), each a link that re-runs the search with it (take_sources_link).
    '' for 'all' (nothing was narrowed) or an unrecognized value -- never for a choice the
    combo would not offer anyway, with nothing left to try."""
    if choice in (None, '', 'all'):
        return ''
    others = [(key, label) for key, label in visible_source_choices(translations_ready) if key != choice]
    if not others:
        return ''
    links = ' '.join(f'<a href="sources:{key}">{html.escape(tr(label))}</a>' for key, label in others)
    return (html.escape(tr("No matches with this choice of transcriptions.")) + ' '
            + html.escape(tr("Try:")) + ' ' + links)


def narrowed_combo_style(widget):
    """The Transcriptions combo's stylesheet while its choice is not All (the owner,
    2026-11-29): framed and tinted in the app's own primary colour, bold text -- the same effect
    as the website's '.sources-narrowed' (web/static/common.css), with Qt's own palette instead
    of a hardcoded colour. QPalette.ColorRole.Highlight is this app's primary colour already
    (desktop/ui_widgets.py::CheckBoxHeader._draw_filter_icon draws an active filter with it the
    same way); mixed into the field's own Base so the tint reads in light and dark alike."""
    palette = widget.palette()
    primary = palette.color(QPalette.ColorRole.Highlight)
    base = palette.color(QPalette.ColorRole.Base)
    tint = QColor(
        round(primary.red() * 0.22 + base.red() * 0.78),
        round(primary.green() * 0.22 + base.green() * 0.78),
        round(primary.blue() * 0.22 + base.blue() * 0.78),
    )
    return (f"QComboBox {{ border: 2px solid {primary.name()}; "
            f"background-color: {tint.name()}; font-weight: bold; }}")


def restore_sources_choice(window, choice):
    """Put a saved Transcriptions choice in place (session JSON, a history entry) on *window*,
    without saving it again, and show the choice where it applies. Anything but a known value
    (an older file, a damaged one) leaves the current choice. A function, not a method: the
    session-restore methods that call it are borrowed by stand-ins in the tests."""
    if choice in {key for key, _label in SOURCE_CHOICES}:
        window._search_sources_choice = choice
        combo = getattr(window, 'sources_combo', None)
        if combo is not None:
            idx = combo.findData(choice)
            if idx >= 0:
                combo.blockSignals(True)
                combo.setCurrentIndex(idx)
                combo.blockSignals(False)
    update = getattr(window, '_update_sources_visibility', None)
    if callable(update):
        update()


# -- GenizahGUI's methods (the window first) -----------------------------------------------

def set_sources_choice(window, choice):
    """Put a saved choice in place (restore_sources_choice)."""
    restore_sources_choice(window, choice)


def on_sources_changed(window, _index):
    """Remember the choice (session JSON, as the corpus scope)."""
    choice = window.sources_combo.currentData()
    if choice in {key for key, _label in window._SOURCE_CHOICES}:
        window._search_sources_choice = choice
        window._save_session()
    window._update_sources_narrowed_style()


def translations_ready(window):
    """The scholarly transcriptions' index open beside the main one (or this engine's own
    leaf) holds the translations (shared.search_engine.SearchEngine.translations_ready)."""
    ready = getattr(getattr(window, 'searcher', None), 'translations_ready', None)
    return bool(ready()) if callable(ready) else False


def refresh_sources_combo(window):
    """The Transcriptions combo's rows, kept to what the scholarly transcriptions' index can
    answer right now (visible_source_choices): the two translation choices only while
    ``_translations_ready()``. A no-op when the rows already match (most calls: this runs on
    every mode/corpus change, not only when a generation with the translations installs).
    The current choice is kept when it is still offered, else 'all' -- never left selected on
    a choice the combo no longer lists; ``_search_sources`` refuses to search with one anyway
    (a saved choice from a session where they were ready). Wired as desktop/editions_index.py's
    ``EditionsIndex(on_ready=...)``, so installing a generation with the translations shows the
    two new rows while the window is open, not only at the next restart."""
    combo = getattr(window, 'sources_combo', None)
    if combo is None:
        return
    ready = window._translations_ready()
    wanted = visible_source_choices(ready)
    if tuple(combo.itemData(i) for i in range(combo.count())) == tuple(key for key, _label in wanted):
        return
    # The saved choice wins over the combo's own current row: a session restored before
    # the translations were ready keeps asking for them, and is shown them once they are
    # (_search_sources_choice is the authoritative choice; _search_sources reads it, not
    # the combo).
    current = (getattr(window, '_search_sources_choice', None)
               or (combo.currentData() if combo.count() else None) or 'all')
    combo.blockSignals(True)
    combo.clear()
    for key, label in wanted:
        combo.addItem(tr(label), key)
    idx = combo.findData(current)
    combo.setCurrentIndex(idx if idx >= 0 else 0)
    combo.blockSignals(False)
    tip = sources_combo_tooltip(ready)
    combo.setToolTip(tip)
    if hasattr(window, 'sources_label'):
        window.sources_label.setToolTip(tip)


def sources_apply(window):
    """Whether the choice decides anything for the next search: the Genizah corpus is read
    (not My Library alone), in a text mode, outside Lab Mode -- the searches the scholarly
    transcriptions take part in (shared/search_engine.py::execute_search)."""
    if getattr(window, '_search_corpus_scope', 'genizah') == 'local':
        return False
    lab = getattr(window, 'btn_lab_mode_toggle', None)
    if lab is not None and lab.isChecked():
        return False
    mode = getattr(window, 'mode_combo', None)
    return not (mode is not None and mode.currentIndex() in window._NO_SOURCES_MODE_INDEXES)


def update_sources_visibility(window):
    """The choice is shown only where it applies (sources_apply), its rows kept current
    (refresh_sources_combo)."""
    window._refresh_sources_combo()
    shown = window._sources_apply()
    for name in ('sources_label', 'sources_combo'):
        widget = getattr(window, name, None)
        if widget is not None:
            widget.setVisible(shown)
    window._update_sources_narrowed_style()


def update_sources_narrowed_style(window):
    """Frame and tint the combo while its choice is not All (narrowed_combo_style; the
    owner, 2026-11-29), plain again on All. Called on every change -- the user's own, a
    restore (restore_sources_choice), New (always 'all') -- never left stale."""
    combo = getattr(window, 'sources_combo', None)
    if combo is None:
        return
    narrowed = getattr(window, '_search_sources_choice', 'all') != 'all'
    combo.setStyleSheet(narrowed_combo_style(combo) if narrowed else '')


def search_sources(window):
    """The source choice a search runs with (editions plan D1, translations plan: 'all' /
    'editions' / 'editions_translations' / 'translations' / 'automatic'), or None where it
    does not apply (sources_apply): My Library alone, Title / Shelfmark, Lab Mode --
    today's search. Until the scholarly transcriptions' index is open (desktop/editions_index.py
    builds it in the background) a search with them reads the automatic ones and its result
    line says so; a choice that reads the translations falls back to 'all' until the index
    holds them (a session saved while it did, reopened before it does again)."""
    if not window._sources_apply():
        return None
    choice = getattr(window, '_search_sources_choice', 'all')
    if choice not in {key for key, _label in window._SOURCE_CHOICES}:
        return 'all'
    from shared.editions_search import TRANSLATION_SOURCES
    if choice in TRANSLATION_SOURCES and not window._translations_ready():
        return 'all'
    return choice


# -- An English query: the catalogue records or the translations? (the owner, 2026-11-29) --

def should_ask_english_query_destination(window, query):
    """Whether start_search should ask "the catalogue records or the translations?" for
    *query* (shared/search_box_input.py::asks_where_to_search_english), given this window's
    live state: a mode that reads the transcriptions, outside My Library alone and Lab Mode
    (sources_apply -- the same gate the Transcriptions choice itself applies under), the
    desktop's Catalog mode offered (desktop/catalog_search.py::catalog_offered, read once at
    startup into ``_catalog_offered``), and the scholarly transcriptions' index holding the
    translations. False whenever the combo already reads a translation choice: that search
    is left to run as asked."""
    if not window._sources_apply():
        return False
    from shared.search_box_input import asks_where_to_search_english
    return asks_where_to_search_english(
        query, text_mode=True, sources=getattr(window, '_search_sources_choice', 'all'),
        translations_ready=window._translations_ready(),
        catalog_ready=bool(getattr(window, '_catalog_offered', False)))


def ask_english_query_destination(window):
    """The owner's question for an English query the catalogue and the translations could
    both answer (should_ask_english_query_destination): 'catalog', 'translations', or None
    when the reader cancelled."""
    box = QMessageBox(window)
    box.setWindowTitle(tr("Search"))
    box.setIcon(QMessageBox.Icon.Question)
    box.setText(tr("This search is in English. Search the catalogue records or the translations?"))
    btn_catalog = box.addButton(tr("Search the catalogue records"), QMessageBox.ButtonRole.AcceptRole)
    btn_translations = box.addButton(tr("Search the translations"), QMessageBox.ButtonRole.ActionRole)
    box.addButton(tr("Cancel"), QMessageBox.ButtonRole.RejectRole)
    box.setDefaultButton(btn_catalog)
    box.exec()
    clicked = box.clickedButton()
    if clicked is btn_catalog:
        return 'catalog'
    if clicked is btn_translations:
        return 'translations'
    return None


def route_english_query(window, query, catalog_mode_index):
    """start_search's first step for an English (Latin-letter) query the catalogue and the
    translations could both answer (shared/search_box_input.py::asks_where_to_search_english):
    ask which, rather than search it as the words of the transcriptions -- the desktop never
    routed an English query before the translations (asks_where_to_search_english is False
    when either cannot answer it, or the Transcriptions choice is one of the two made for the
    translations; "All" reads them too and still asks).

    Returns whether start_search goes on with this run. 'translations' goes on, for this run
    only (``_pending_sources_override``, which start_search has just reset to None; the saved
    Transcriptions choice is untouched); 'catalog' switches to Catalog mode
    (*catalog_mode_index*) and searches the same words there instead; Cancel stops."""
    if not window._should_ask_english_query_destination(query):
        return True
    destination = window._ask_english_query_destination()
    if destination is None:
        return False
    if destination == 'catalog':
        window.mode_combo.setCurrentIndex(catalog_mode_index)
        window.query_input.setText(query)
        window.start_search()
        return False
    window._pending_sources_override = 'translations'
    return True


# -- A narrowed choice that found nothing offers the others (the owner, 2026-11-29) ---------

def offer_narrowed_sources(window):
    """_offer_layout_suggestion's first step: a run with a Transcriptions choice other than
    All offers the other choices too (narrowed_sources_try_links) -- known right away (no
    worker needed), and kept once a "Did you mean" / catalogue-count offer, if any, follows
    (with_narrowed_sources_prefix): both show together."""
    run_sources = (getattr(window, '_last_search_params', None) or {}).get('sources', 'all')
    window._narrowed_sources_prefix = narrowed_sources_try_links(run_sources, window._translations_ready())
    if window._narrowed_sources_prefix:
        window.layout_suggestion_label.setText(window._narrowed_sources_prefix)
        window.layout_suggestion_label.setVisible(True)


def with_narrowed_sources_prefix(window, html_text):
    """*html_text* (a "Did you mean" / catalogue-count offer) after the narrowed-Transcriptions
    offer, when this run had one (offer_narrowed_sources sets it): both show together
    (2026-11-29), the catalogue offer kept beside the other choices."""
    prefix = getattr(window, '_narrowed_sources_prefix', '')
    return f"{prefix}<br>{html_text}" if prefix else html_text


def take_sources_link(window, href):
    """One of the narrowed-choice offer's links ('sources:<choice>'), clicked: that choice,
    and the search runs again with it (_take_layout_suggestion)."""
    key = href[len('sources:'):]
    combo = getattr(window, 'sources_combo', None)
    if window.is_searching or combo is None:
        return
    idx = combo.findData(key)
    if idx < 0:
        return
    window._hide_layout_suggestion()
    combo.setCurrentIndex(idx)         # fires _on_sources_changed: saved, styled
    window.toggle_search()
