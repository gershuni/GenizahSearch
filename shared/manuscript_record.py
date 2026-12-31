# -*- coding: utf-8 -*-
"""One manuscript's record from the local sources, for the plain record page (AI traffic PR 3a).

Pure data: no web framework and no event loop. ``web/record_page.py`` runs each reader below
on its bounded pool under one deadline, and renders what comes back.

Every reader uses the strict form of its source's reader, so a failed query raises instead of
answering "none"; a source that is not open raises ``SourceUnavailable``. The page then says
the part could not be read, and never reads a failure as an absence: "the catalogue records
give no date of copying" is said only after a read of the catalogue that succeeded.

The holding library's own links (its IIIF manifests, record files and, for Oxford, its
pages and images; NLI's aside) are read by shared/library_manifests.py.

The transcribed pages (the search index's browse map) and the recorded images (the NLI
cross-reference) are two lists. Nothing here maps one to the other, so they are never paired;
a page gets an image id only when its own locator holds one.
"""
from __future__ import annotations

import functools
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from shared.heading_shelfmark import heading_for

# The parts every record has.
PART_NAMES = ('domains', 'catalogue', 'catalogue_refs', 'bibliography', 'document', 'pgp_editions',
              'fgp_editions', 'pages', 'images', 'library_links')
# A part only an Oxford manuscript has: its part in the Bodleian's catalogue (read_oxford_part).
OXFORD_PART = 'oxford_part'
OXFORD_LIBRARY = 'Oxford'

# The PGP document's fields the page shows. Never its transcription: a page's text is on
# its own page.
DOCUMENT_FIELDS = ('pgpid', 'document_type', 'doc_date_original', 'doc_date_standard',
                   'inferred_date_display', 'description', 'pgp_url')

# A page locator as /api/browse takes it, IE{n}_P{m}_FL{k}: the FL number is the library's
# image id for that page (web/search_api.py::_UID_PATTERN).
_UID_IMAGE_RE = re.compile(r'^IE\d+_P\d+_FL(\d+)$')


class SourceUnavailable(RuntimeError):
    """The source is not open on this server, so nothing can be said from it."""


# ---------------------------------------------------------------- the readers (blocking)

def _fjms():
    from shared.fjms_service import get_fjms_service
    service = get_fjms_service(thread_safe=True)
    if not service or not service.is_available():
        raise SourceUnavailable('fjms')
    return service


def _section(sys_id, section):
    from shared.manuscript_details import load_section
    rows, availability = load_section(sys_id, section, strict=True)
    if availability == 'unavailable':
        raise SourceUnavailable(section)
    return rows


def read_domains(sys_id: str) -> list:
    return _fjms().get_domains(sys_id, strict=True)


def read_catalogue(sys_id: str) -> dict:
    return _fjms().get_catalog_detail(sys_id, strict=True)


def read_catalogue_refs(sys_id: str) -> list:
    """The manuscript's numbers in the printed catalogues (Neubauer - Cowley, Davis and the
    others): [{cat_acronym, catalog_author, catalog_title, catalog_entry, is_source}]."""
    return _fjms().get_catalog_refs(sys_id, strict=True)


def read_bibliography(sys_id: str) -> list:
    return _section(sys_id, 'fjms_bibliography')


def read_document(sys_id: str) -> Optional[dict]:
    """The one PGP document ``get_document_for_fragment`` selects, not every document of the
    manuscript; None when there is none."""
    from shared.document_service import get_pgp_service
    service = get_pgp_service(thread_safe=True)
    if not service or not service.is_available():
        raise SourceUnavailable('pgp')
    doc = service.get_document_for_fragment(sys_id, strict=True)
    if not doc:
        return None
    found = {key: doc.get(key) for key in DOCUMENT_FIELDS}
    # A document can be made of several fragments (a join): the record names them.
    found['fragments'] = document_fragments(service, doc.get('pgpid'))
    return found


def document_fragments(service, pgpid) -> list:
    """A PGP document's fragments in PGP's order, each once: [{'shelfmark', 'sys_id' (None when
    PGP's fragment has no record in the catalogue here)}]. Strict."""
    found, seen = [], set()
    for row in service.get_fragments_for_document(pgpid, strict=True) if pgpid else ():
        shelfmark = (row.get('shelfmark') or '').strip()
        key = row.get('sys_id') or shelfmark
        if not key or key in seen:
            continue
        seen.add(key)
        found.append({'shelfmark': shelfmark, 'sys_id': row.get('sys_id') or None})
    return found


def read_pgp_editions(sys_id: str) -> list:
    """PGP's editions and translations of the manuscript, each with its document's PGP
    address (``pgp_url``) where pgp.db has one: the address is part of PGP's credit."""
    rows = _section(sys_id, 'pgp_sources')
    pgpids = sorted({row['pgpid'] for row in rows if row.get('pgpid') is not None})
    if pgpids:
        from shared.document_service import get_pgp_service
        # Strict: a failed lookup makes the part unread, never credits without their addresses.
        urls = get_pgp_service(thread_safe=True).get_pgp_urls_for_pgpids(pgpids, strict=True)
        for row in rows:
            if urls.get(row.get('pgpid')):
                row['pgp_url'] = urls[row['pgpid']]
    return rows


def read_fgp_editions(sys_id: str) -> list:
    return _section(sys_id, 'fgp_sources')


def read_images(sys_id: str) -> list:
    """The labels of the images the NLI cross-reference records, in page order."""
    from shared.nli_crossref_service import get_nli_crossref_service
    service = get_nli_crossref_service(thread_safe=True)
    if not service or not service.is_available():
        raise SourceUnavailable('nli_crossref')
    return [row.get('folio_label') or '' for row in service.get_folio_images(sys_id, strict=True)]


def page_image_id(uid: str) -> Optional[str]:
    """The library's image id held in a page's own locator, or None."""
    match = _UID_IMAGE_RE.match(uid or '')
    return match.group(1) if match else None


def read_pages(sys_id: str, load_browse_map: Optional[Callable[[], dict]]) -> list:
    """The manuscript's transcribed pages in the search index (its browse map), in Browse's
    order: each page's locator, number, volume and, when its locator holds one, image id.

    An empty or missing map is no answer (the index is not there), never "no pages"."""
    if load_browse_map is None:
        raise SourceUnavailable('browse_map')
    browse_map = load_browse_map()
    if not browse_map:
        raise SourceUnavailable('browse_map')
    pages = []
    for entry in browse_map.get(sys_id) or ():
        uid = str(entry.get('uid') or '')
        pages.append({'uid': uid, 'p_num': entry.get('p_num'), 'volume': entry.get('ie_id') or '',
                      'image_id': page_image_id(uid)})
    return pages


def read_library_links(sys_id: str, meta_mgr) -> list:
    """The holding library's own links (shared/library_manifests.py)."""
    from shared.library_manifests import read_library_links as read
    return read(sys_id, meta_mgr)


def read_oxford_part(sys_id: str, meta_mgr) -> Optional[dict]:
    """An Oxford leaf's part in the Bodleian's catalogue (``shared/codicological.py``), or None
    when the catalogue data assigns the leaf to no part.

    At the Bodleian each leaf of a volume has its own shelfmark (``MS heb. e.25/5`` is leaf 5
    of the volume), and the catalogue describes a text that runs over several leaves once, as
    a part of the volume (part 1 of ``MS. Heb. e. 25`` is leaves 1 to 40). So a leaf's own
    record says little about what it belongs to; this does: the part's name and description,
    and the part's leaves that have a record here, in leaf order."""
    from shared.codicological import _oxford_volume_and_folio
    bank = getattr(meta_mgr, 'csv_bank', None) or {}
    row = bank.get(sys_id)
    if row is None:
        raise SourceUnavailable('catalogue row')
    codico = getattr(meta_mgr, 'codico_mgr', None)
    if codico is None or getattr(codico, '_loaded', False) is not True:
        raise SourceUnavailable('oxford_parts')
    part_id = codico.get_part_for_folio(sys_id)
    if not part_id:
        return None
    meta = codico.get_part_metadata(part_id) or {}
    volume, leaf = _oxford_volume_and_folio(row.get('shelfmark') or '')
    number = part_id.rpartition('/')[2] if '/' in part_id else ''
    leaves = [{'sys_id': other, 'shelfmark': ((bank.get(other) or {}).get('shelfmark') or '').strip()}
              for other in codico.get_folios_for_part(part_id)]
    return {'part_id': part_id, 'volume': volume or part_id.partition('/')[0], 'number': number,
            'leaf': leaf, 'title': meta.get('title') or '', 'contents': meta.get('contents') or '',
            'languages': meta.get('languages') or '', 'provenance': meta.get('provenance') or '',
            'link': meta.get('direct_link') or '', 'leaves': leaves}


def is_oxford(sys_id: str, meta_mgr) -> bool:
    row = (getattr(meta_mgr, 'csv_bank', None) or {}).get(sys_id) or {}
    return (row.get('library_code') or '').strip() == OXFORD_LIBRARY


def readers(sys_id: str, load_browse_map=None, meta_mgr=None) -> dict:
    """{part name: a call with no arguments that reads it}, in PART_NAMES order, and for an
    Oxford manuscript OXFORD_PART after them. *meta_mgr*: the MetadataManager. The module's
    functions are looked up when this runs, so a test may replace one."""
    calls = {
        'domains': functools.partial(read_domains, sys_id),
        'catalogue': functools.partial(read_catalogue, sys_id),
        'catalogue_refs': functools.partial(read_catalogue_refs, sys_id),
        'bibliography': functools.partial(read_bibliography, sys_id),
        'document': functools.partial(read_document, sys_id),
        'pgp_editions': functools.partial(read_pgp_editions, sys_id),
        'fgp_editions': functools.partial(read_fgp_editions, sys_id),
        'pages': functools.partial(read_pages, sys_id, load_browse_map),
        'images': functools.partial(read_images, sys_id),
        'library_links': functools.partial(read_library_links, sys_id, meta_mgr),
    }
    found = {name: calls[name] for name in PART_NAMES}
    if is_oxford(sys_id, meta_mgr):
        found[OXFORD_PART] = functools.partial(read_oxford_part, sys_id, meta_mgr)
    return found


# ---------------------------------------------------------------- the record

@dataclass
class Part:
    """One part of the record. ``read`` False: the read failed, was late, or found no
    place; ``value`` is then None and says nothing about the manuscript."""
    name: str
    read: bool
    value: Any = None


@dataclass
class ManuscriptRecord:
    sys_id: str
    shelfmark: str
    title: str
    library_code: str
    other_call_numbers: list = field(default_factory=list)
    parts: dict = field(default_factory=dict)

    @property
    def complete(self) -> bool:
        """Every part was read (its value may still be empty)."""
        return (all(self.parts.get(name) is not None for name in PART_NAMES)
                and all(part.read for part in self.parts.values()))


def record_from_row(sys_id: str, row: dict, parts: dict) -> ManuscriptRecord:
    """The record from its libraries.csv row (always in memory) and the parts that were read.

    Its shelfmark is what the record's pages are headed with: the catalogue's, or for a record
    whose catalogue shelfmark has no number its heading (shared/heading_shelfmark.py), with the
    catalogue's then among the other call numbers."""
    shelfmark = heading_for(row, (row.get('shelfmark') or '').strip())
    others = [c for c in (row.get('call_numbers_raw') or []) if c and c.strip() != shelfmark]
    return ManuscriptRecord(sys_id=sys_id, shelfmark=shelfmark, title=(row.get('title') or '').strip(),
                            library_code=(row.get('library_code') or '').strip(),
                            other_call_numbers=list(dict.fromkeys(others)), parts=dict(parts))


# ---------------------------------------------------------------- the catalogue part

# The catalogue's field categories, in the words the page uses.
FIELD_LABELS = {
    'FragmentMaterial': 'Material',
    'TypeOfVocalization': 'Vocalization',
    'TypeOfScript': 'Script',
    'TypeOfScriptStyle': 'Script style',
    'TypeOfScriptPlace': 'Script, by region',
    'GenizahLanguages': 'Language',
    'FragmentStatus': 'Condition',
}


def _filled(value) -> bool:
    return value is not None and str(value).strip() != ''


def copying_gaps(detail: dict) -> tuple:
    """(no date, no place): whether no catalogue record gives a date, or a place, of copying.
    Only for a catalogue part that was read; the placeholder dates are already None
    (FjmsService.get_catalog_records)."""
    records = detail.get('records') or []
    return (not any(_filled(r.get('copy_date')) for r in records),
            not any(_filled(r.get('copy_place')) for r in records))


def catalogue_units(detail: dict) -> list:
    """The catalogue detail grouped by catalogue record: [{rec_id, record (or None), fields
    {label: [values]}, sizes, frames, running_titles, mentions}], records first in their own order, then
    any record id that only the child tables name."""
    keyed = ('fields', 'sizes', 'textual_frames', 'running_titles')

    def unit(rec_id, record, with_children):
        def child(name):
            return (detail.get(name) or {}).get(rec_id) if with_children else None
        fields = {}
        for category, values in (child('fields') or {}).items():
            label = FIELD_LABELS.get(category, category)
            fields.setdefault(label, []).extend(
                v.get('value') or v.get('value_heb') for v in values if _filled(v.get('value') or v.get('value_heb')))
        return {'rec_id': rec_id, 'record': record,
                'fields': {label: values for label, values in fields.items() if values},
                'sizes': list(child('sizes') or []), 'frames': list(child('textual_frames') or []),
                'running_titles': list(child('running_titles') or []), 'mentions': list(child('mentions') or [])}

    units, seen = [], set()
    for record in detail.get('records') or []:
        rec_id = record.get('unit_catalog_rec_id')
        # The child tables are keyed by record id: given to the first record that has it.
        units.append(unit(rec_id, record, rec_id is not None and rec_id not in seen))
        seen.add(rec_id)
    for name in keyed:
        for rec_id in (detail.get(name) or {}):
            if rec_id not in seen:
                seen.add(rec_id)
                units.append(unit(rec_id, None, True))
    return units


def number_text(value) -> str:
    """2.0 -> '2'; other values as they are."""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip() if value is not None else ''


def size_text(size: dict) -> str:
    """'23.3 x 17.3 cm', with the written area when the catalogue gives it."""
    outer = [number_text(size.get(k)) for k in ('size_x', 'size_y') if _filled(size.get(k))]
    inner = [number_text(size.get(k)) for k in ('inner_size_x', 'inner_size_y') if _filled(size.get(k))]
    text = ' x '.join(outer) + ' cm' if outer else ''
    if inner:
        text += ('; ' if text else '') + 'written area ' + ' x '.join(inner) + ' cm'
    return text


# ---------------------------------------------------------------- credits

def automatic_transcription_credit(uid=None):
    """The credit of the search index's texts, the MiDRASH automatic transcriptions, as every
    surface gives it (shared/transcription_credits.py: heading and citation rows, never
    translated). *uid*: of that page's text alone, whose correction it states."""
    from shared.transcription_credits import resolve_transcription_credit, shown_info
    return resolve_transcription_credit(shown_info(None, uid), lang='en')


def edition_credit(row: dict, provider: str):
    """One PGP or FGP edition or translation's credit, from the same rule and the same
    fields as the version chooser (web/components/version_selector.py): the provider's
    heading, then the scholar or FGP's own credit, and PGP's address where it is known."""
    from shared.fgp_service import pick_fgp_credit, source_relation_kind
    from shared.transcription_credits import resolve_transcription_credit
    translation = source_relation_kind(row) == 'translation'
    if provider == 'fgp':
        attribution = row.get('attribution') or row.get('source_scholar') or 'FGP'
        info = {'source': 'fgp', 'attribution': attribution, 'is_translation': translation,
                'source_credit': pick_fgp_credit(row, 'en') or attribution, 'language': row.get('language')}
    else:
        info = {'source': 'translation' if translation else 'pgp',
                'attribution': row.get('source_scholar') or row.get('attribution') or '',
                'language': row.get('language'), 'pgp_url': row.get('pgp_url')}
    return resolve_transcription_credit(info, lang='en')


def citation_text(row: dict) -> str:
    """One bibliography row as a line of text: author, article, publication, volume, year,
    pages, and how it treats the manuscript."""
    parts = []
    author = row.get('article_author_eng') or row.get('article_author_heb')
    for value in (author, row.get('article_name'), row.get('running_title') or row.get('running_title_heb')):
        if _filled(value):
            parts.append(str(value).strip())
    acronym = row.get('title_acronym') or row.get('title_acronym_heb')
    if _filled(acronym):
        parts.append(f'({str(acronym).strip()})')
    year = row.get('title_year') or row.get('journal_date')
    for value in (row.get('volume'), year):
        if _filled(value):
            parts.append(str(value).strip())
    pages = '-'.join(str(p).strip() for p in (row.get('from_page'), row.get('to_page'))
                     if _filled(p) and str(p).strip() != '0')
    if pages:
        parts.append('pp. ' + pages)
    if _filled(row.get('mention_page')):
        parts.append('at ' + str(row['mention_page']).strip())
    text = ', '.join(parts)
    kind = row.get('mention_type')
    if _filled(kind) and str(kind).strip().lower() != 'none':
        text += f' [{str(kind).strip()}]'
    return text
