# -*- coding: utf-8 -*-
"""The desktop Reading Desk's text side: what the text pane shows, and the texts to choose from.

Two ways to show a desk's text:

* **Per fragment** -- every fragment's text, one under another (or, with one image on show, that
  image's fragment alone, and of its automatic transcription that image's page alone). Over each is
  one line: its shelfmark, which opens it in Browse, and at the far end its version, which opens the
  list of its versions (``version_menu``).
* **The document** -- on a PGP document's desk (``shared/reading_desk_document.py``, the
  website's document mode): the document's own edition or translation, once, never another
  document's, with a switch between Edition, Translation and By fragment (GS-307). Its version
  is chosen in the line over it, as a fragment's. By fragment opens each fragment on a transcription of its own (its FGP
  edition, else the automatic one): the PGP sources it lists are the document's.

The window's Version chooser is not in sight on the desk; it holds what is on show all the same, and
the Cite bar credits its item. ``genizah_app.py`` keeps the desk's state and calls in here; nothing here imports it.
"""
from __future__ import annotations

import html as _html_mod
from typing import Any, Callable, Dict, List, Optional, Tuple

from PyQt6.QtCore import Qt
from PyQt6.QtGui import QActionGroup, QCursor
from PyQt6.QtWidgets import QApplication, QMenu

from desktop import theme
from genizah_core import CURRENT_LANG
from shared.new_readings import page_note
from shared.transcription_credits import MIDRASH_V08_NAME
from shared.reading_desk_document import (
    VIEW_FRAGMENTS, VIEW_TRANSLATION, chosen_source, document_view, source_labels, text_direction,
    view_sources, views_on_offer,
)

# The links of the text (genizah_app.py: _on_browse_link_clicked).
LINK_VIEW = 'genizah://rd-doc-view/'
LINK_SOURCE = 'genizah://rd-doc-source'
LINK_OPEN = 'genizah://rd-navigate/'
LINK_VERSION = 'genizah://rd-version/'

_VIEW_LABELS = {'edition': 'Edition', 'translation': 'Translation', VIEW_FRAGMENTS: 'By fragment'}

#: A version's name in the line over its text is cut at this many letters; the list has it whole.
VERSION_LETTERS = 48


def theme_colours(widget=None) -> Dict[str, Any]:
    """The lines' colours, those of Browse's card in ``widget``'s theme, and their letters: the
    program's own font and size (light and the application's font without a widget)."""
    tones = theme.shades(widget is not None and theme.is_dark(widget.palette()))
    return {'row': tones.card_bg, 'link': tones.primary_text, 'muted': tones.muted_text,
            'family': QApplication.font().family(), 'size': theme.text_pt()}


# -- one fragment's texts ----------------------------------------------------------------------

def source_key(src: Dict[str, Any], position: int) -> str:
    """A source's key for the reader's choice (``ReadingDeskEntry.chosen``): its provider and
    id (PGP and FGP ids may collide), else its place in the list."""
    from shared.fgp_service import namespaced_source_id
    return namespaced_source_id(src) or f"#{position}"


def fragment_scope(state, document: Dict[str, Any]) -> Optional[int]:
    """The desk's PGP document while its text is By fragment, else None. Each fragment's texts are
    then that document's PGP sources and the fragment's own: a fragment's sources hold those of
    every document it belongs to, and another document's edition is not this desk's (GS-307)."""
    return state.pgpid if desk_view(state, document) == VIEW_FRAGMENTS else None


def _offered(src: Dict[str, Any], pgpid: Optional[int]) -> bool:
    """A fragment's source is on offer: always, except another document's PGP source while the
    desk is a document's (``fragment_scope``)."""
    from shared.fgp_service import source_provider
    if pgpid is None or source_provider(src) == 'fgp':
        return True
    return str(src.get('pgpid') or '') == str(pgpid)


def source_options(entry, tr: Callable[[str], str], pgpid: Optional[int] = None) -> List[Tuple[str, str]]:
    """(label, key) for each text of a fragment that has one: its sources, then the automatic
    transcription (key 'v08'). ``pgpid``: ``fragment_scope``, which leaves out another document's
    PGP sources."""
    from shared.fgp_service import number_repeated_labels, source_provider, source_relation_kind
    options = []
    for position, src in enumerate(entry.sources or []):
        if not (src.get('content') or '').strip() or not _offered(src, pgpid):
            continue
        relation = src.get('doc_relation', '') or ''
        scholar = src.get('source_scholar', 'Unknown')
        language = src.get('language', '')
        if source_provider(src) == 'fgp':       # named as Browse's chooser names it
            label = (f"FGP {language} {tr('Translation')}".replace('  ', ' ')
                     if source_relation_kind(src) == 'translation' else tr('FGP Transcription'))
        elif 'Edition' in relation:
            label = f"{tr('Edition')}: {scholar}"
        elif 'Translation' in relation:
            label = (f"{tr('Translation')} ({language}): {scholar}" if language
                     else f"{tr('Translation')}: {scholar}")
        else:
            label = f"{relation}: {scholar}"
        options.append((label, source_key(src, position)))
    options = list(zip(number_repeated_labels([label for label, _key in options]), [key for _label, key in options]))
    options.append((f"{MIDRASH_V08_NAME} (HTR)", 'v08'))
    return options


def entry_text(entry, pgpid: Optional[int] = None) -> Tuple[str, str, str]:
    """(text, direction, key) the desk shows for a fragment: the reader's choice, else its
    first edition, else its first source with text; ('', 'rtl', 'v08') for the automatic
    transcription, shown page by page.

    ``pgpid``: ``fragment_scope``, the desk is that PGP document's, in By fragment. Its PGP
    sources are then the document's, the same text under every fragment, so the fragment opens on
    what it has of its own: its FGP transcription, else the automatic one. The document's PGP
    sources stay on offer, and the reader's choice among them is kept; another document's is
    neither offered nor shown, even when chosen before (``source_options``)."""
    from shared.fgp_service import source_provider
    own_only = pgpid is not None

    def direction(src):
        return 'ltr' if src.get('language', '') == 'English' else 'rtl'

    sources = entry.sources or []
    chosen = getattr(entry, 'chosen', '') or ''
    if chosen == 'v08':
        return '', 'rtl', 'v08'
    if chosen:
        for position, src in enumerate(sources):
            if source_key(src, position) == chosen and src.get('content') and _offered(src, pgpid):
                return src['content'], direction(src), chosen
    candidates = [(position, src) for position, src in enumerate(sources)
                  if not own_only or source_provider(src) == 'fgp']
    for position, src in candidates:
        if 'Edition' in (src.get('doc_relation') or '') and src.get('content'):
            return src['content'], 'rtl', source_key(src, position)
    for position, src in candidates:
        if src.get('content'):
            return src['content'], direction(src), source_key(src, position)
    return '', 'rtl', 'v08'


def version_data(entry, key: str, lang: str) -> Dict[str, Any]:
    """A desk chooser item's data: the fragment and its text's key (``desk``, ``sys_id``,
    ``key``), in the browse chooser's own vocabulary as well, so that whatever reads the chosen
    item -- the Cite bar's credit (genizah_app.py::_credit_version_info) -- credits the right
    provider rather than falling through to the automatic transcription's."""
    data = {"source": "original", "desk": True, "sys_id": entry.sys_id, "key": key}
    for position, src in enumerate(entry.sources or []):
        if key == 'v08' or source_key(src, position) != key:
            continue
        data.update(_credit_fields(src, lang))
        break
    return data


def _credit_fields(src: Dict[str, Any], lang: str) -> Dict[str, Any]:
    """A source in the browse chooser's vocabulary (what the Cite bar credits)."""
    from shared.fgp_service import pick_fgp_credit, source_provider, source_relation_kind
    translation = source_relation_kind(src) == 'translation'
    fgp = source_provider(src) == 'fgp'
    return {
        "source": (("fgp_translation" if translation else "fgp_edition") if fgp
                   else ("pgp_translation" if translation else "pgp_edition")),
        "content": src.get('content', ''),
        "scholar": src.get('source_scholar', 'FGP' if fgp else 'Unknown'),
        "language": src.get('language') or '',
        "attribution": src.get('attribution'),
        "source_credit": pick_fgp_credit(src, lang) if fgp else None,
        "source_id": src.get('id'),
        "pgpid": src.get('pgpid'),
    }


# -- the document's text -----------------------------------------------------------------------

def desk_view(state, document: Dict[str, Any]) -> Optional[str]:
    """The text view of the desk: an edition, a translation, By fragment, or None (not a
    document's desk, or no document text: one text per fragment)."""
    return document_view(document or {}, getattr(state, 'text_view', '') or None)


def _wanted(state, view: str) -> str:
    return getattr(state, 'translation' if view == VIEW_TRANSLATION else 'edition', '') or ''


def shown_source(state, document: Dict[str, Any], view: str) -> Optional[Dict[str, Any]]:
    """The edition or translation on show: the reader's, if still one of the document's."""
    return chosen_source(document, view, _wanted(state, view))


def choose_view(state, view: str) -> bool:
    """The reader chose a view. True when it changed."""
    if view not in _VIEW_LABELS or (state.text_view or '') == view:
        return False
    state.text_view = view
    return True


def choose_source(state, view: str, source_id: Any) -> bool:
    """The reader chose the edition (or translation) on show. True when it changed."""
    name = 'translation' if view == VIEW_TRANSLATION else 'edition'
    value = '' if source_id is None else str(source_id)
    if getattr(state, name, '') == value:
        return False
    setattr(state, name, value)
    return True


def document_options(state, document: Dict[str, Any], view: str,
                     tr: Callable[[str], str], lang: str) -> Tuple[List[Tuple[str, Dict[str, Any]]], int]:
    """The Version chooser's items in a document view: the document's editions (or
    translations), each in the browse chooser's vocabulary, and the index of the one on show."""
    sources = view_sources(document, view)
    shown = shown_source(state, document, view)
    items = []
    for src, label in zip(sources, source_labels(sources, view, tr)):
        data = {"desk": True, "document": True, "view": view}
        data.update(_credit_fields(src, lang))
        items.append((label, data))
    current = next((i for i, src in enumerate(sources) if shown is not None and src is shown), 0)
    return items, current


def version_menu(parent, options: List[Tuple[str, Any]], current: Any, chosen: Callable[[Any], Any]):
    """The versions of one text in a list at the pointer, the one on show marked: ``options`` as
    (label, key), ``chosen(key)`` called for the one picked."""
    menu = QMenu(parent)
    menu.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
    group = QActionGroup(menu)
    for label, key in options:
        action = menu.addAction(label.replace('&', '&&'))
        action.setCheckable(True)
        action.setChecked(key == current)
        action.triggered.connect(lambda _on=False, one=key: chosen(one))
        group.addAction(action)
    menu.popup(QCursor.pos())
    return menu


def _ask_source(parent, state, document: Dict[str, Any], tr: Callable[[str], str], changed: Callable[[], Any]):
    """The versions of the document's text: its editions (or translations)."""
    view = desk_view(state, document)
    sources = view_sources(document, view) if view not in (None, VIEW_FRAGMENTS) else []
    if len(sources) < 2:
        return None
    shown = shown_source(state, document, view)

    def picked(index):
        if choose_source(state, view, sources[index].get('id')):
            changed()
    return version_menu(parent, [(label, i) for i, label in enumerate(source_labels(sources, view, tr))],
                        next((i for i, src in enumerate(sources) if src is shown), 0), picked)


def follow_link(parent, state, document: Dict[str, Any], url: str, tr: Callable[[str], str],
                changed: Callable[[], Any]) -> None:
    """A link of the document text: a view, or its version. ``changed()`` is called when the text is
    another one."""
    if url.startswith(LINK_VIEW):
        if choose_view(state, url[len(LINK_VIEW):]):
            changed()
    elif url == LINK_SOURCE:
        _ask_source(parent, state, document, tr, changed)


def _document_head(state, document: Dict[str, Any], view: str, tr: Callable[[str], str],
                   c: Dict[str, Any]) -> List[str]:
    """The switch between the views, and how much of the document is on the desk."""
    parts = []
    for name in views_on_offer(document):
        label = _html_mod.escape(tr(_VIEW_LABELS[name]))
        parts.append(f"<b>{label}</b>" if name == view else
                     f"<a href='{LINK_VIEW}{name}' style='color: {c['link']}; text-decoration: none;'>{label}</a>")
    side = 'right' if CURRENT_LANG == 'he' else 'left'
    html = [f"<p align='{side}' style='margin-top: 2px; margin-bottom: 6px; font-family: {c['family']}; "
            f"font-size: {c['size']:g}pt;'>" + ' &nbsp;|&nbsp; '.join(parts) + "</p>"]
    if document['fragments_on_desk'] < document['fragments_total']:
        html.append(_note_html(c, tr("{on} of this document's {total} fragments are on the desk").format(
            on=document['fragments_on_desk'], total=document['fragments_total'])))
    return html


def _document_text(state, document: Dict[str, Any], view: str, tr: Callable[[str], str], c: Dict[str, Any],
                   html_parts: List[str], raw_text_parts: List[str], texts: List[tuple]) -> None:
    """The document's edition (or translation), once: whose it is, then the text."""
    source = shown_source(state, document, view)
    if source is None:
        html_parts.append(_note_html(c, tr('No text available'), above=6))
        return
    sources = view_sources(document, view)
    label = source_labels(sources, view, tr)[next(i for i, s in enumerate(sources) if s is source)]
    html_parts.append(_line_html(c, f"<b>{_isolated(f'PGP {state.pgpid}')}</b>", _version_html(
        c, label, LINK_SOURCE if len(sources) > 1 else '', tr), True))
    html_parts.append(_text_div(source['content'], text_direction(source)))
    raw_text_parts.append(source['content'])
    texts.append((None, None, source))


# -- the text pane -----------------------------------------------------------------------------

def _line_html(c: Dict[str, Any], start: str, end: str, first: bool) -> str:
    """The line over a text: *start* at the reading side, *end* at the far one, in the program's own
    letters and size (the text under it is in the reader's). A table, whose cells Qt lays out from the
    left in either language."""
    left, right = (end, start) if CURRENT_LANG == 'he' else (start, end)
    return (f"<table width='100%' cellpadding='5' cellspacing='0' style='background: {c['row']}; "
            f"margin-top: {0 if first else 16}px; font-family: {c['family']}; font-size: {c['size']:g}pt;'>"
            f"<tr><td align='left' valign='middle'>{left}</td><td align='right' valign='middle'>{right}</td></tr></table>")


def text_marks(text) -> Tuple[List[int], int]:
    """Where each text's line stands in the pane *text*, and its scroll bar's greatest value
    (``reading_desk_images.in_step``)."""
    document = text.document()
    layout = document.documentLayout()
    return ([round(layout.frameBoundingRect(frame).y()) for frame in document.rootFrame().childFrames()],
            text.verticalScrollBar().maximum())


def _isolated(text: str) -> str:
    return f"\u2068{_html_mod.escape(text)}\u2069"


def _version_html(c: Dict[str, Any], label: str, link: str, tr: Callable[[str], str]) -> str:
    """"Version: ... \u25be", a link to the list of versions; plain words when there is one alone (*link* '')."""
    shown = label if len(label) <= VERSION_LETTERS else label[:VERSION_LETTERS - 1].rstrip() + '\u2026'
    said = f"{_html_mod.escape(tr('Version:'))} {_isolated(shown)}"
    if not link:
        return f"<span style='color: {c['muted']};'>{said}</span>"
    return f"<a href='{link}' style='color: {c['link']}; text-decoration: none;'>{said} \u25be</a>"


def _text_div(body: str, direction: str) -> str:
    """A text, in the pane's own font and size, which A\u2212 and A+ change. Escaped: a PGP edition's
    ``<...>`` added letters would vanish."""
    from desktop.widgets import text_lines_to_html
    return f"<div dir='{direction}'>{text_lines_to_html(body)}</div>"


def _note_html(c: Dict[str, Any], text: str, above: int = 0) -> str:
    side = 'right' if CURRENT_LANG == 'he' else 'left'
    return (f"<p align='{side}' style='margin-top: {above}px; margin-bottom: 2px; color: {c['muted']}; "
            f"font-family: {c['family']}; font-size: {c['size']:g}pt;'>{_html_mod.escape(text)}</p>")


def desk_text_html(state, *, shown: Optional[Dict[str, Any]], document: Dict[str, Any], tr: Callable[[str], str],
                   theme_of=None, texts: Optional[List[tuple]] = None) -> Tuple[str, List[str]]:
    """The text pane's HTML, and each text's raw lines for the line-number gutter (one entry per
    text: per page of an automatic transcription, so its numbering restarts at each page).

    ``shown``: the image on show in "One at a time" (None in the other views); ``document``: the
    desk's PGP document (``document_desk``), or {} when it is not one; ``theme_of``: the widget
    whose theme the pane is drawn in (``theme_colours``). ``texts``: a list that gets what each of
    those texts is, (its fragment's entry, None for the document's; the page of an automatic
    transcription; the source)."""
    from shared.browse_map_utils import _extract_ie_from_header
    from shared.reading_desk_views import text_page_for_image
    c = theme_colours(theme_of)
    view = desk_view(state, document)
    html_parts: List[str] = []
    raw_text_parts: List[str] = []
    texts = [] if texts is None else texts

    if view is not None:
        html_parts.extend(_document_head(state, document, view, tr, c))
        if view != VIEW_FRAGMENTS:
            _document_text(state, document, view, tr, c, html_parts, raw_text_parts, texts)
            return "\n".join(html_parts), raw_text_parts

    scope = fragment_scope(state, document)
    first = True
    for idx, entry in enumerate(state.entries):
        if shown is not None and idx != shown['frag_idx']:
            continue  # one image on show: its fragment's text alone
        # The text to show: the reader's choice, else an edition, else V0.8
        display_text, direction, key = entry_text(entry, scope)
        # Fallback to V0.8 text from pages: ONE `<div>` (and ONE raw_text_parts entry) per page,
        # so the gutter restarts numbering at each page. A PGP or FGP source has no pages.
        text_pages = [p for p in entry.pages if p.get('text')] if (not display_text and entry.pages) else []
        # One image on show: its page alone (none, when that image has no text page),
        # never every page of the fragment together.
        beside = shown
        if shown is not None and shown.get('in_volume'):        # its volume's pages, each volume's numbered from 1
            ie, place = shown['in_volume']
            text_pages = [p for p in text_pages if _extract_ie_from_header(p.get('full_header') or '') == ie]
            beside = {**shown, 'index': place}
        shown_page = text_page_for_image(beside, text_pages) if (shown is not None and text_pages) else None
        if shown is not None and text_pages:
            text_pages = [text_pages[shown_page]] if shown_page is not None else []

        name = (f"<a href='{LINK_OPEN}{entry.sys_id}' style='color: {c['link']}; text-decoration: none;'>"
                f"<b>{_isolated(entry.shelfmark)}</b></a>")
        if shown_page is not None and shown.get('label'):       # the page this text is of
            name += f" <span style='color: {c['muted']};'>\u00b7 {_isolated(shown['label'])}</span>"
        options = source_options(entry, tr, scope)
        label = next((text for text, one in options if one == key), options[-1][0])
        html_parts.append(_line_html(c, name, _version_html(
            c, label, f"{LINK_VERSION}{entry.sys_id}" if len(options) > 1 else '', tr), first))
        first = False

        if display_text:
            html_parts.append(_text_div(display_text, direction))
            raw_text_parts.append(display_text)
            texts.append((entry, None, next((src for position, src in enumerate(entry.sources or [])
                                             if source_key(src, position) == key), None)))
        for number, page in enumerate(text_pages):
            if number > 0 or page_note(page):      # where the gutter restarts; a text that is not MiDRASH-v0.8's
                html_parts.append(_note_html(c, f"{tr('Page')} {number + 1}{page_note(page, tr)}", above=12 if number else 6))
            html_parts.append(_text_div(page.get('text', ''), 'rtl'))
            raw_text_parts.append(page.get('text', ''))
            texts.append((entry, page, None))
        if not display_text and not text_pages:
            html_parts.append(_note_html(c, tr('No text available'), above=6))
    return "\n".join(html_parts), raw_text_parts
