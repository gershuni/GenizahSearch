# -*- coding: utf-8 -*-
"""Browse's Info: what is known about the manuscript on screen, in a pane beside its text.

It was a panel above the page and four buttons of its bar, three of which opened windows. One switch of the
page's bar -- Image, Info, Text -- shows and hides the three panes, one at least in sight; Info stays as the
reader left it, on the next manuscript and the next visit (``OPEN_KEY``). Where the window has no room for
three it takes the image's place; a phone shows one pane at a time. What is in sight is the browser's to say
(``web/static/js/browse_panes.js``, with the pane's tabs, filters and what is open in it); here the pane is
filled, and only while it is wanted: nothing is read for a reader who never opens it.

The pane is drawn again with the page. What was read for a manuscript is kept while it is on screen, so a page
turned reads nothing; it is read again once the page's own records have arrived (``BrowseState.enrichment_loaded``).
"""
from __future__ import annotations

import logging
import re
from dataclasses import replace
from typing import Any, Callable, Optional

from nicegui import background_tasks, run, ui

from shared import codex_contents
from shared.manuscript_info import Field, Info, Text, gather
from shared.synthetic_sys_id import is_synthetic_sys_id
from web.clipboard import COPY_TEXT_HEAD_HTML, say_copied
from web.components import info_pane
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import get_language, in_visitor_language, tr, using_language

logger = logging.getLogger(__name__)

#: The reader left Info open.
OPEN_KEY = 'ui.browse_info_open'
#: The script's calls, for the buttons that show and hide the image.
HIDE_IMAGE_JS = "() => { if (window.browsePanes) window.browsePanes.hide('image'); }"
SHOW_IMAGE_JS = "() => { if (window.browsePanes) window.browsePanes.show('image'); }"


def _princeton_more(info: Info, document: Optional[dict]) -> None:
    """Of Princeton's record also its languages, and the date as the document has it and why it is so dated."""
    source = next((one for one in info.sources if one.key == 'princeton'), None)
    if source is None or not document:
        return
    def words(key: str) -> str:
        return str(document.get(key) or '').strip()
    fields = source.records[0].fields
    languages = [Text(one) for one in (words('languages_primary'), words('languages_secondary')) if one]
    if languages:
        fields.append(Field('Language', tuple(languages)))
    original, why = words('doc_date_original'), words('inferred_date_rationale')
    for at, field in enumerate(fields):
        if field.label == 'Date' and original and original not in [one.text for one in field.texts]:
            fields[at] = replace(field, texts=(*field.texts, Text(f'({original})')), between=' ')
            break
    else:
        if original:
            fields.append(Field('Date', (Text(original),)))
    if why:
        fields.append(Field('Notes', (Text(why),)))


def _records_of(sys_id: str) -> tuple:
    """(the catalogue's records, what is held of this one)."""
    from web.state import state as app_state
    records = app_state.meta_mgr
    meta: dict = {}
    if records is not None and not is_synthetic_sys_id(sys_id):
        meta = dict((getattr(records, 'nli_cache', None) or {}).get(sys_id) or {})
    return records, meta


def ask_contents(sys_id: str) -> Optional[codex_contents.Contents]:
    """What the library knows of a codex's works and is not kept here. Blocking, by the network."""
    records, meta = _records_of(sys_id)
    return codex_contents.ask(records, sys_id, meta.get('marc')) if records is not None else None


def read(sys_id: str, title: str, part_id: Optional[str], document: Optional[dict], crossref: Optional[dict],
         contents: Optional[codex_contents.Contents] = None) -> Info:
    """All that is known of the manuscript, from the site's own files and the records already fetched for the
    page. Blocking: off the event loop, in the visitor's language."""
    records, meta = _records_of(sys_id)
    for key in ('physical_metadata', 'collection_storage'):
        if not meta.get(key) and (crossref or {}).get(key):
            meta[key] = crossref[key]
    part, part_name = None, ''
    if part_id and hasattr(records, 'get_part_metadata'):
        part = records.get_part_metadata(part_id)
        if part and hasattr(records.codico_mgr, 'get_part_display_name'):
            part_name = records.codico_mgr.get_part_display_name(part_id) or ''
    info = gather(sys_id, title=title, meta=meta, part=part, part_name=part_name, princeton=document,
                  contents=contents, hebrew=get_language() == 'he')
    _princeton_more(info, document)
    return info


class BrowseInfo:
    """The page's Info pane. *address*: the page's own, for the exported file."""

    def __init__(self, state: Any, *, address: Callable[[], str]) -> None:
        self.state, self._address = state, address
        self.is_open = bool(safe_user_get(OPEN_KEY, False))
        self._known: Optional[tuple] = None         # (what it was read for, Info)
        self._reading: Optional[tuple] = None
        self._body = None
        self._pane: Optional[info_pane.Pane] = None
        ui.on('browse_info', self._heard)

    def head_html(self) -> str:
        text_first = bool(self.state.highlight_terms or self.state.edition_target)
        return COPY_TEXT_HEAD_HTML + info_pane.head_html(info_open=self.is_open, text_first=text_first)

    def draw(self) -> None:
        """The pane, at the caller's place among the page's panes."""
        with ui.card().classes('browse-info-card print-hide').props(
                f'role="region" aria-label="{tr("Info")}" data-testid="browse-info"'):
            self._body = ui.html('', sanitize=False)
        self._fill()

    # -- filled -------------------------------------------------------------------------------------

    def _wanted(self) -> tuple:
        page, state = self.state.current_page, self.state
        return (page.sys_id, get_language(), bool(state.enrichment_loaded), page.oxford_part_id or '')

    def _fill(self) -> None:
        page = self.state.current_page
        if not self.is_open or page is None or not page.sys_id or self._body is None or self._body.is_deleted:
            return
        wanted = self._wanted()
        known = self._known if self._known and self._known[0][:2] == wanted[:2] else None
        if known:
            self._show(known[1])
        else:
            self._body.set_content(info_pane.waiting_html())
        if (not known or known[0] != wanted) and self._reading != wanted:
            self._reading = wanted
            background_tasks.create(self._read(wanted, page), name='browse-info')

    async def _read(self, wanted: tuple, page: Any) -> None:
        """Read from what is at hand and shown; then, where the library may know more of a codex's works, asked
        for and shown again. What it does not answer changes nothing."""
        info = await self._read_once(wanted, page)
        if info is None or not wanted[2] or not info.ask_contents:
            return
        contents = None
        try:
            contents = await run.io_bound(ask_contents, page.sys_id)
        except Exception:  # noqa: BLE001 -- the list is there without its links
            logger.warning('browse info: the works of %s could not be asked for', page.sys_id, exc_info=True)
        if contents is not None and self._known is not None and self._known[1] is info and (
                contents.works or contents.lines and not info.contents):
            await self._read_once(wanted, page, contents)

    async def _read_once(self, wanted: tuple, page: Any, contents: Any = None) -> Optional[Info]:
        """The ``Info`` that is now in the pane; None where it is not, or another manuscript is on screen by now."""
        state = self.state
        try:
            with using_language(wanted[1]):
                reading = in_visitor_language(read)
            info = await run.io_bound(reading, page.sys_id, page.title or '', page.oxford_part_id,
                                      state.pgp_metadata if wanted[2] else None,
                                      state.crossref_data if wanted[2] else None, contents)
        except Exception:  # noqa: BLE001 -- the page stays without the pane's text, said in it and in the log
            logger.warning('browse info: %s could not be read', page.sys_id, exc_info=True)
            info = None
        if self._reading == wanted:
            self._reading = None
        with using_language(wanted[1]):
            if state.current_page is None or self._body is None or self._body.is_deleted or self._wanted() != wanted:
                return None
            if info is not None:
                self._known = (wanted, info)
                self._show(info)
            elif self._known is None or self._known[0][0] != wanted[0]:
                self._body.set_content(info_pane.waiting_html(tr('The information could not be loaded. Try again.')))
        return info

    def _show(self, info: Info) -> None:
        page = self.state.current_page
        self._pane = info_pane.Pane(info, page=(page.p_num, page.total_pages),
                                    translate=bool(safe_user_get('show_translations', False)))
        self._body.set_content(self._pane.html(self._foot()))

    def _foot(self) -> list:
        page = self.state.current_page
        return [(tr('System ID'), page.sys_id), ('FL ID', page.fl_id),
                (tr('Catalog'), (self.state.crossref_data or {}).get('catalog_entry') or '')]

    # -- heard --------------------------------------------------------------------------------------

    async def _heard(self, event: Any) -> None:
        """What the browser cannot do alone: open and be filled, a window, a file."""
        said = event.args if isinstance(event.args, dict) else {}
        does = said.get('does')
        if does == 'open':
            self.is_open = said.get('on') is True
            if said.get('keep') is True:            # a phone looks at one pane, and leaves no choice behind
                safe_user_set(OPEN_KEY, self.is_open)
            self._fill()
        elif does == 'copied':
            say_copied(said.get('ok'))
        elif does == 'word':
            await self._word()
        elif does == 'compare':
            self._compare()
        elif does == 'report':
            self._report(said.get('which'))

    def _compare(self) -> None:
        page = self.state.current_page
        if page is None or self._pane is None or self._pane.info.sys_id != page.sys_id:
            return
        from web.components.catalog_dialog import show_catalog_dialog
        show_catalog_dialog(page.sys_id, page.shelfmark or '', catalog_detail=self._pane.info.detail)

    async def _word(self) -> None:
        """All that Info says, as a Word file."""
        page, pane = self.state.current_page, self._pane
        if page is None or pane is None or pane.info.sys_id != page.sys_id:
            return
        from genizah_core import get_library_display
        from web.info_docx import info_docx
        library = get_library_display(page.library_code, short=False, lang=get_language()) if page.library_code else ''
        shelfmark = page.shelfmark or page.sys_id
        made = await run.io_bound(in_visitor_language(info_docx), pane, title=page.title or '', foot=self._foot(),
                                  heading=', '.join(filter(None, (library, shelfmark))), address=self._address())
        if made:
            name = re.sub(r'[^\w.\-]+', '_', shelfmark).strip('._') or page.sys_id
            ui.download(made, f'{name}_info.docx')

    def _report(self, which: Any) -> None:
        pane = self._pane
        try:
            written, translated = pane.translations[int(which)]
        except (AttributeError, IndexError, TypeError, ValueError):
            return
        from web.components.translation_report import open_report_dialog
        open_report_dialog(dataset='browse_info', record_id=pane.info.sys_id, field_name='info',
                           direction='en2he' if pane.hebrew else 'he2en', source_text=written,
                           translated_text=translated)
