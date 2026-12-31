# -*- coding: utf-8 -*-
"""The best text there is of a page, and whose it is: what the lists show of a manuscript before it is
opened (Browse by Identification, the shelf picker) and what their Excel file has.

It is the text the page itself opens on, by the version chooser's own rule: a scholarly edition of
the page (``shared/fgp_service.py::choose_default_source``: PGP's, else FGP's where it covers enough
of the page), else the newer automatic transcription, MiDRASH-Dicta, where the page has one
(``shared/new_readings.py``), else MiDRASH-v0.8, the text index's own. Every text comes with its
``TextCredit``, so that no edition is ever shown as the automatic text, nor the other way round.

``BestTexts`` reads them: ``beginnings`` for many manuscripts at once, ``manuscript`` for one, page by
page. Its ``engine`` is asked for each time (the desktop's is there only once the index has opened).
A source that fails is logged, and the next one's text is shown under its own name. Blocking (SQLite
and index reads): call it off the UI thread / event loop.

``page_of_image`` and ``BestTexts.of_image`` are one image's: the shelf picker's pane shows the text of the
image on show, and hands the image chosen on to Browse, the Puzzle or a list.

Pure: no Qt, no NiceGUI.
"""
from __future__ import annotations

import logging
from typing import Any, Callable, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence

from shared.new_pages import NAME as DICTA
from shared.new_readings import SOURCES, name_of, open_readings
from shared.shelfmark_tree_details import TEXT_BOX_CHARS, as_is, readable
from shared.transcription_credits import KIND_FGP, KIND_PGP, shown_source_name

logger = logging.getLogger(__name__)

#: The text index's own text (``version_info['source']``).
V08 = 'V0.8'
#: What an edition is called in words, as the search results call it.
_EDITIONS = {KIND_PGP: 'PGP edition', KIND_FGP: 'FGP edition'}


class TextCredit(NamedTuple):
    """Whose a text is."""
    source: str           # KIND_PGP, KIND_FGP, one of SOURCES or V08: the version chooser's names
    who: str = ''         # an edition: its editor, as the source names them
    added: str = ''       # one of SOURCES: the month the text was added ('2026-11')

    @property
    def edition(self) -> bool:
        """A scholarly edition's, not an automatic text's."""
        return self.source in _EDITIONS

    @property
    def name(self) -> str:
        """Its short name, as in the search results' Src column: "PGP", "MiDRASH-v0.8"."""
        return self.source.upper() if self.source in _EDITIONS else shown_source_name(self.source)

    def in_words(self, tr: Callable[[str], str], *, on_screen: bool = False) -> str:
        """"PGP edition (S. D. Goitein)", "Automatic transcription (MiDRASH-v0.8)": as the search
        results' Excel file has it. *on_screen*: what is in the brackets keeps its own direction (an
        editor named in English, in the Hebrew interface), by marks that a file does not need."""
        what, who = tr(_EDITIONS.get(self.source, 'Automatic transcription')), self.who
        if self.source not in _EDITIONS:
            who = self.name
        return (f"{what} (\u2068{who}\u2069)" if on_screen else f"{what} ({who})") if who else what


class BestText(NamedTuple):
    text: str
    credit: TextCredit


class Beginning(NamedTuple):
    """What the text index has of a manuscript's beginning (``shelfmark_tree_rows.beginning``)."""
    texts: Sequence[str]            # its first pages
    at: Optional[int]               # the first of them that reads; None: none has text
    tried: Sequence[int]            # the pages where a better text would come before it, in order
    floor: int                      # how many letters read as text there
    edited: Optional[bool] = None   # whether it has a scholarly edition at all; None: not known


class Manuscript:
    """One manuscript's texts, page by page (*at*: a page's place in the text index, 0 the first;
    *text*: what the index has there)."""

    def __init__(self, engine: Any, sys_id: str, lang: str, *, include_fgp: bool = True, edited: Optional[bool] = None):
        self._engine, self.sys_id, self._lang = engine, sys_id, lang
        self._include_fgp, self._whole, self._images = include_fgp, None, None
        self._sources: Optional[list] = [] if edited is False else None

    def place(self, at: int) -> dict:
        """The page's ``uid``, number and how many pages there are, as the viewers have them."""
        page = self._engine.page_at(self.sys_id, at) if self._engine is not None else None
        return page or {'uid': None, 'p_num': at + 1, 'total_pages': 0}

    def _editions(self) -> list:
        """Its PGP and FGP texts, read once: one project's failure leaves the other's."""
        if self._sources is None:
            from shared.document_service import get_all_sources_for_fragment
            from shared.fgp_service import get_fgp_sources_for_fragment
            self._sources = []                     # a failure is not tried again on every page
            for kind, read in ((KIND_PGP, get_all_sources_for_fragment), (KIND_FGP, get_fgp_sources_for_fragment)):
                if kind == KIND_FGP and not self._include_fgp:
                    continue
                try:
                    self._sources += [s for s in read(self.sys_id, strict=True) or [] if s.get('content')]
                except Exception:   # noqa: BLE001 -- the next source's text is shown, under its own name
                    logger.warning("best text: the %s editions of %s could not be read", kind, self.sys_id, exc_info=True)
        return self._sources

    def _all_of_it(self) -> str:
        """The index's text of the whole manuscript, which an edition of the whole is weighed against."""
        if self._whole is None:
            self._whole = '\n'.join(t for t in self._engine.page_texts(self.sys_id) if t) if self._engine is not None else ''
        return self._whole

    def edition(self, at: int, text: str) -> Optional[BestText]:
        """The scholarly edition the page opens on, or None."""
        try:
            sources = self._editions()
            if not sources:
                return None
            from shared.fgp_service import (
                choose_default_source, displayed_images, fgp_image_number_for_displayed_page, filter_sources_for_page,
                folio_label_for_displayed_page, pick_fgp_credit, source_provider,
            )
            page = self.place(at)
            if self._images is None:
                self._images = displayed_images(self.sys_id)
            where = (self._images, page['p_num'], page['total_pages'])
            # The filter narrows a text to the page in place: it gets copies.
            shown = filter_sources_for_page([dict(s) for s in sources], page['p_num'], folio_label_for_displayed_page(*where),
                                            fgp_image_number_for_displayed_page(*where), page_text=text)
            chosen = choose_default_source(shown, text, full_htr_getter=self._all_of_it)
            source = chosen['source'] if chosen['eligible'] else None
            if source is None or not (source.get('content') or '').strip():
                return None
            provider = source_provider(source)
            who = pick_fgp_credit(source, self._lang) if provider == KIND_FGP else source.get('source_scholar')
            return BestText(source['content'], TextCredit(provider, who=' '.join(str(who or '').split())))
        except Exception:   # noqa: BLE001 -- the automatic text is shown, under its own name
            logger.warning("best text: the editions of %s could not be read", self.sys_id, exc_info=True)
            return None

    def reading(self, at: int) -> Optional[BestText]:
        """The page's MiDRASH-Dicta text, or None."""
        uid = self.place(at)['uid'] if open_readings() is not None else None
        return _readings([uid]).get(uid) if uid else None

    def page(self, at: int, text: str) -> Optional[BestText]:
        """The best text of a page; None where it has none."""
        found = self.edition(at, text) or self.reading(at)
        return found or (BestText(text, TextCredit(V08)) if text.strip() else None)

    def better(self, at: int, text: str, floor: int) -> bool:
        """Is there more of the page than what the index has: an edition, or a newer transcription that
        reads as text?"""
        if self.edition(at, text):
            return True
        found = self.reading(at)
        return found is not None and readable(found.text, floor)


def _readings(uids: Iterable[str]) -> Dict[str, BestText]:
    """The MiDRASH-Dicta texts of the pages that have one, in one read."""
    readings = open_readings()
    if readings is None:
        return {}
    try:
        return {uid: BestText(one['text'], TextCredit(name_of(one), added=one['added']))
                for uid, one in readings.get_many(uids).items() if (one['text'] or '').strip()}
    except Exception:   # noqa: BLE001 -- MiDRASH-v0.8 is shown, under its own name
        logger.warning("best text: the readings could not be read", exc_info=True)
        return {}


def first_volume(sys_id: str) -> Optional[str]:
    """The first volume of a manuscript of several (its ``ie_id``), whose images the shelf picker shows; None:
    it is in one."""
    from genizah_core import get_volumes_for_sys_id
    volumes = get_volumes_for_sys_id(sys_id)
    return min(volumes, key=lambda v: v.get('suffix') or 1).get('ie_id') if len(volumes) > 1 else None


def page_of_image(engine: Any, sys_id: str, image: int) -> Optional[dict]:
    """The text index's page of the manuscript's image *image* (from 1), as ``get_browse_page`` gives it: as
    Browse pairs them, page n of the first volume. None: that image has no page of its own (the index answers
    with a neighbour's), or there is no index."""
    if engine is None:
        return None
    volume = first_volume(sys_id)
    page = engine.get_browse_page(sys_id, p_num=image, volume_ie=volume) or {}
    here = page.get('uid') and page.get('p_num') == image and (volume is None or page.get('volume_ie') == volume)
    return page if here else None


class BestTexts:
    """See the module docstring. ``engine()``: the search engine, or None while there is none.
    ``include_fgp``: the app's own FGP switch, where it has one beside the shared one."""

    def __init__(self, engine: Callable[[], Any], *, include_fgp: bool = True):
        self._engine, self._include_fgp = engine, include_fgp

    def manuscript(self, sys_id: str, lang: str, edited: Optional[bool] = None) -> Manuscript:
        return Manuscript(self._engine(), sys_id, lang, include_fgp=self._include_fgp, edited=edited)

    def of_image(self, sys_id: str, image: int, lang: str) -> Optional[List[dict]]:
        """The text of one image (from 1), for the shelf picker's text box (``read_pages``' ``text``: one page of
        it, under its number and with its credit); [] when the image has none. None: there is no index yet."""
        engine = self._engine()
        if engine is None:
            return None
        page, at, text = page_of_image(engine, sys_id, image), image - 1, ''
        if page is not None:
            text = page.get('text') or ''
            places = range(engine.page_count(sys_id))      # its place among every volume's pages
            at = next((i for i in places if (engine.page_at(sys_id, i) or {}).get('uid') == page['uid']), at)
        elif engine.page_count(sys_id):
            return []                                      # other images of it have a page, this one has none
        found = self.manuscript(sys_id, lang).page(at, text)
        shown = as_is(found.text) if found is not None else ''
        if not shown:
            return []
        shown = shown if len(shown) <= TEXT_BOX_CHARS else shown[:TEXT_BOX_CHARS].rstrip() + '\u2026'
        return [{'page': image, 'text': shown, 'credit': found.credit}]

    def beginnings(self, read: Mapping[str, Beginning], lang: str) -> Dict[str, BestText]:
        """The best text each manuscript begins with: of the first page that has an edition, else that
        reads in the newer transcription, up to the page that reads in the index; else that page's.
        A manuscript with no text at all is left out."""
        out: Dict[str, BestText] = {}
        pages: Dict[str, List[tuple]] = {}         # the pages to look up in the newer transcription
        newer = open_readings() is not None
        for sid, it in read.items():
            one = self.manuscript(sid, lang, it.edited)
            if it.edited is not False:
                found = next(filter(None, (one.edition(at, it.texts[at] if at < len(it.texts) else '') for at in it.tried)), None)
                if found:
                    out[sid] = found
                    continue
            if it.at is not None:
                out[sid] = BestText(it.texts[it.at], TextCredit(V08))
            if newer:
                pages[sid] = [(at, one.place(at)['uid']) for at in it.tried]
        texts = _readings([uid for some in pages.values() for _at, uid in some if uid])
        for sid, some in pages.items():
            it, found = read[sid], [(at, texts[uid]) for at, uid in some if uid in texts]
            best = next((one for _at, one in found if readable(one.text, it.floor)), None) \
                or next((one for at, one in found if at == it.at or it.at is None), None)
            if best:
                out[sid] = best
        return out


def credit_lines(credits: Iterable[Optional[TextCredit]], lang: str, tr: Callable[[str], str], app_name: str) -> List[str]:
    """The credits of a file whose texts are *credits*' (one each, None where there is no text): the
    program's, MiDRASH's where a text is an automatic one, and each edition project with how many of
    the texts are its own."""
    from shared.export_dossier import credits_lines
    from shared.transcription_credits import _reading_lines, resolve_transcription_credit
    every = [c for c in credits if c is not None]
    automatic = not every or any(c.source not in (*_EDITIONS, DICTA) for c in every)
    out = credits_lines(lang, local_only=not automatic, app_name=app_name)
    out += _reading_lines({name: sorted({c.added for c in every if c.source == name}) for name in SOURCES}, lang)
    counts = [(kind, sum(c.source == kind for c in every)) for kind in _EDITIONS]
    named = [f"{resolve_transcription_credit({'source': kind}, lang=lang).heading} ({n:,})" for kind, n in counts if n]
    if named:
        out += [*named, tr('Whose edition each text is stands beside it, under "Source".')]
    return out
