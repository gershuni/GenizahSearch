# -*- coding: utf-8 -*-
"""The scholarly texts of a manuscript, every version, and what each one is the text of.

For the plain pages: one page's texts (web/transcription_page.py) and the whole manuscript's
(web/manuscript_text_page.py). Pure data: no web framework and no event loop. The pages run
the readers below on the record page's bounded pool and render what comes back.

- **Which texts a page has is the version chooser's own rule**
  (``shared/fgp_service.py::filter_sources_for_page``, with the displayed folio and image
  number as Quick View resolves them), so the plain page, Browse and Quick View offer the
  same versions: the Princeton Geniza Project's editions and translations and the Friedberg
  Genizah Project's. The automatic transcription is the index's own text; the pages add it.
- **A scholarly text is often not the text of one page.** PGP edits documents: a document
  can be made of several fragments (a join), and its text can cover both sides. FGP has
  texts of a whole manuscript beside its texts of one image. ``Version`` says which
  (``fragments``, ``whole``, ``part``), so a page never passes a document's text off as
  its own.
- **Strict,** as shared/manuscript_record.py: a failed query raises, and a source that is
  not open raises ``SourceUnavailable``, so the page says the texts could not be read and
  never reads a failure as "no edition". FGP switched off, or its sidecar not installed, is
  no failure: FGP has no texts there, as the chooser shows none.
- **The text is never changed** here: not normalized, not re-ordered. A page's text is
  narrowed to the page only as the chooser narrows it.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, List

from shared.manuscript_record import SourceUnavailable, document_fragments, edition_credit

PGP, FGP = 'pgp', 'fgp'
PROVIDERS = (PGP, FGP)

#: The groups of ``group_transcription_sources`` in the order the pages show them: the
#: editions, then the translations; PGP before FGP in each.
_GROUP_ORDER = ('pgp_editions', 'fgp_editions', 'pgp_translations', 'fgp_translations')
_ONE_SIDE = ('recto', 'verso')


@dataclass
class Version:
    """One scholarly text as a page shows it."""
    key: str                 # 'pgp:1738' / 'fgp:24557' (namespaced_source_id)
    provider: str            # PGP or FGP
    translation: bool
    credit: Any              # shared/transcription_credits.py::TranscriptionCredit
    text: str
    #: The source's own word for its place: PGP's side of the fragment ('recto'), FGP's
    #: image label ('1r'); '' when it names none.
    where: str = ''
    #: The fragments of PGP's document when it is made of several (a join), in PGP's
    #: order: [{'shelfmark', 'sys_id' (None when the catalogue here has no such record)}].
    fragments: List[dict] = field(default_factory=list)
    #: The text of the whole document (PGP) or the whole manuscript (FGP), not of one side
    #: or image. A page says so when the manuscript has several pages.
    whole: bool = False
    #: Part of a longer text: what the source gives for this page.
    part: bool = False


def pgp_join_scope(names: List[str]) -> str:
    """What a PGP text is when its document is made of several fragments (*names*, in PGP's
    order, rendered by the caller): the plain pages say it (web/transcription_page.py), and the
    MCP tool's ``how_to_cite.scope`` in the same words (web/mcp_server.py)."""
    return (f'The Princeton Geniza Project gives this text for one document made of '
            f'{len(names)} fragments: {" + ".join(names)}. It is the text of the document, '
            'and may include what is written on the other fragments.')


def cut_text(text: str, cap: int) -> tuple:
    """(text, whether it was cut): the API's own cut at *cap* characters
    (shared/search_serializer.py), so a page and /api/browse cut a text alike."""
    from shared.search_serializer import _truncate_text_at_word_boundary
    return _truncate_text_at_word_boundary(text or '', cap)


# ---------------------------------------------------------------- the readers (blocking)

def read_pgp_sources(sys_id: str) -> list:
    """PGP's editions and translations of the manuscript's documents, with their texts, as
    the chooser reads them; each with its document's PGP address (``pgp_url``) and the
    document's fragments (``fragments``)."""
    from shared.document_service import get_pgp_service
    service = get_pgp_service(thread_safe=True)
    if not service or not service.is_available():
        raise SourceUnavailable('pgp')
    rows = list(service.get_all_sources_for_fragment(sys_id, strict=True) or [])
    pgpids = sorted({row['pgpid'] for row in rows if row.get('pgpid') is not None})
    urls = service.get_pgp_urls_for_pgpids(pgpids, strict=True) if pgpids else {}
    fragments = {pgpid: document_fragments(service, pgpid) for pgpid in pgpids}
    for row in rows:
        row['pgp_url'] = urls.get(row.get('pgpid'))
        row['fragments'] = fragments.get(row.get('pgpid')) or []
    return rows


def read_fgp_sources(sys_id: str, *, enabled: bool = True) -> list:
    """FGP's texts of the manuscript, as the chooser reads them. *enabled*: the caller's own
    FGP switch (the website has one beside the shared one); off, FGP has no texts here. Nor
    where its sidecar is not installed: the switch serves FGP only where the file is. A
    sidecar that is there and did not open is a failure, and raises."""
    from shared.fgp_service import _fgp_enabled, get_fgp_service
    if not enabled or not _fgp_enabled():
        return []
    service = get_fgp_service(thread_safe=True)
    if not service or not service.is_available():
        path = getattr(service, '_db_path', None)
        if not path or not os.path.isfile(path):
            return []
        raise SourceUnavailable('fgp')
    return list(service.get_fgp_sources_for_fragment(sys_id, strict=True) or [])


def read_sources(sys_id: str, provider: str, *, fgp_enabled: bool = True) -> list:
    if provider == PGP:
        return read_pgp_sources(sys_id)
    if provider == FGP:
        return read_fgp_sources(sys_id, enabled=fgp_enabled)
    raise ValueError(f'unknown provider {provider!r}')


# ---------------------------------------------------------------- the versions

def _version(source: dict, whole_text=None) -> Version:
    """*whole_text*: the source's text before the page filter narrowed it; None for a text
    shown whole (the whole manuscript's page)."""
    from shared.fgp_service import (
        _fgp_is_whole_doc, namespaced_source_id, source_provider, source_relation_kind,
    )
    provider = source_provider(source)
    text = source.get('content') or ''
    fragments = list(source.get('fragments') or []) if provider == PGP else []
    side = (source.get('page_info') or '').strip() if provider == PGP else ''
    part = whole_text is not None and text.strip() != (whole_text or '').strip()
    if provider == FGP:
        whole = _fgp_is_whole_doc(source)
        where = (source.get('folio_label') or '').strip()
    else:
        whole = side not in _ONE_SIDE and not part
        where = side
    return Version(
        key=namespaced_source_id(source) or provider, provider=provider,
        translation=source_relation_kind(source) == 'translation',
        credit=edition_credit(source, provider), text=text, where=where,
        fragments=fragments if len(fragments) > 1 else [],
        whole=whole, part=part)


def _ordered(sources: list) -> list:
    from shared.fgp_service import group_transcription_sources
    groups = group_transcription_sources(sources)
    return [source for name in _GROUP_ORDER for source in groups[name]]


def read_page_versions(sys_id: str, provider: str, *, p_num: int, total_pages: int, page_text: str,
                       fgp_enabled: bool = True) -> List[Version]:
    """One provider's texts of one page, by the chooser's rule: editions, then translations.

    *p_num*, *total_pages* (the pages of the page's volume) and *page_text* (the automatic
    transcription, which FGP's editions are matched against) are the page as the index
    gives it."""
    from shared.fgp_service import (
        displayed_fgp_image_number, displayed_folio_label, filter_sources_for_page,
    )
    # The filter narrows a text to the page in place: it gets copies, each with its whole text.
    copies = []
    for source in read_sources(sys_id, provider, fgp_enabled=fgp_enabled):
        copy = dict(source)
        copy['_whole_text'] = source.get('content') or ''
        copies.append(copy)
    if not copies:
        return []
    # The displayed folio and image number place FGP's texts only; PGP's go by their side.
    folio = displayed_folio_label(sys_id, p_num, total_pages) if provider == FGP else ''
    image = displayed_fgp_image_number(sys_id, p_num, total_pages) if provider == FGP else ''
    shown = filter_sources_for_page(copies, p_num, folio, image, page_text=page_text or '')
    return [_version(source, source['_whole_text']) for source in _ordered(shown)]


def read_manuscript_versions(sys_id: str, provider: str, *, fgp_enabled: bool = True) -> List[Version]:
    """One provider's texts of the manuscript, each once and whole: editions, then
    translations, in the provider's own order (FGP's by leaf)."""
    return [_version(source) for source in _ordered(read_sources(sys_id, provider, fgp_enabled=fgp_enabled))]


def in_reading_order(pgp: List[Version], fgp: List[Version]) -> List[Version]:
    """Both providers' versions as the pages show them: the editions (PGP's, then FGP's),
    then the translations."""
    both = list(pgp) + list(fgp)
    return [v for v in both if not v.translation] + [v for v in both if v.translation]
