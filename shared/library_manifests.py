# -*- coding: utf-8 -*-
"""The holding library's own links for one manuscript: its IIIF manifests, the catalogue
record file a library publishes for each item, and, for Oxford, the volume's catalogue page
and the leaf's images. NLI's are not here (the plain record page links them itself).

For the plain record page (``web/record_page.py``, AI traffic). Local reads only: every
address is built from the local data and never fetched here, so the page's one deadline
holds. Each address is THIS manuscript's by the app's own rule, never by a keyword search
or by a guess from position:

- **Cambridge** (CUL and Mosseri records): the app's record-level decision,
  ``MetadataManager.resolve_cambridge`` (``shared/cudl_identity.py``). A record the decision
  finds to be several CUDL items gets each of them; the items its other names name are never
  added otherwise. Its manifest, and the TEI record the manifest names as its ``seeAlso``.
  Decided without the NLI catalogue's own link (that needs the network), so a record only
  that link decides gets nothing here.
- **JTS** (in Princeton's digital library): the Figgy manifest whose shelfmark is exactly
  the shelfmark of one of the record's own images in the cross-reference. Never with a
  leaf suffix stripped (``ENA 2555`` is the box, not ``ENA 2555.1``).
- **Manchester**: LUNA's manifest of each of the record's images, by the image's own file
  name. LUNA gives one manifest per image.
- **Penn** (Katz records): the manifest of the item, or of each named item,
  ``shared/katz_images.csv`` gives the record.
- **Oxford**: what Browse links (``shared/codicological.py::get_bodleian_links``): the images
  of the leaf the shelfmark names, recto and verso, and the volume's page in the Bodleian's
  catalogue. Its site shows a browser check first (``BROWSER_CHECK``): a script that fetches
  the addresses gets the check page (measured 2026-11-28).

Nothing else: the local data holds no address for the British Library's items, and the
other libraries' images are NLI's. Measured 2026-11-28 and left out: Penn's per-item XML
records (.xml, .dc_xml) were empty, and Figgy's JSON-LD record of a JTS item holds only its
title and ark, no description.

Strict, as shared/manuscript_record.py's readers: a source that is not open (or not loaded
yet) raises ``SourceUnavailable`` and a failed read raises, so the page says the links
could not be read and never reads a failure as "no link".
"""
from __future__ import annotations

from shared.manuscript_record import SourceUnavailable

CAMBRIDGE = 'Cambridge Digital Library'
PRINCETON = 'Princeton Digital Library'
MANCHESTER = 'University of Manchester Library'
PENN = 'Penn Libraries'
BODLEIAN = 'Bodleian Libraries'

#: The libraries whose site checks that a browser is asking before it answers.
BROWSER_CHECK = frozenset({BODLEIAN})

#: What a link is: an IIIF manifest, a catalogue record file (in ``format``), an image,
#: or a library's catalogue page of the volume the manuscript is in.
KINDS = ('manifest', 'record', 'image', 'volume')

_CUDL_TEI = 'https://services.cudl.lib.cam.ac.uk/v1/metadata/tei/'
_LUNA_MANIFEST = 'https://luna.manchester.ac.uk/luna/servlet/iiif/m/{}/manifest'
_PENN_MANIFEST = 'https://digitalrepository.library.upenn.edu/iiif/items/{}/manifest'


def _link(library: str, kind: str, url: str, part: str = '', format: str = '') -> dict:
    """``part``: what of the record it covers, '' for the whole of it."""
    return {'library': library, 'kind': kind, 'part': part, 'format': format, 'url': url}


def _crossref():
    from shared.nli_crossref_service import get_nli_crossref_service
    service = get_nli_crossref_service(thread_safe=True)
    if not service or not service.is_available():
        raise SourceUnavailable('nli_crossref')
    return service


def _cambridge(sys_id: str, meta_mgr) -> list:
    from shared.cudl_identity import manifest_url_for
    decided = meta_mgr.resolve_cambridge(sys_id, crossref_svc=_crossref())
    if decided.get('status') == 'unavailable':
        raise RuntimeError('the Cambridge decision could not be made (cambridge_manifests unread)')
    if decided.get('status') != 'match' or not decided.get('label'):
        return []
    items = [(decided['label'], decided.get('matched_name') or '')]
    if decided.get('several_items'):
        # Every one is a verified part of this record (cudl_identity._resolve_record).
        items += [(alt['label'], alt.get('name') or '') for alt in decided.get('alternatives') or ()]
    out = []
    for label, name in items:
        part = name if len(items) > 1 else ''
        out.append(_link(CAMBRIDGE, 'manifest', manifest_url_for(label), part))
        out.append(_link(CAMBRIDGE, 'record', _CUDL_TEI + label, part, 'TEI XML'))
    return out


def _jts(sys_id: str) -> list:
    service = _crossref()
    shelfmarks = []
    for image in service.get_images(sys_id, strict=True):
        shelfmark = (image.get('shelfmark') or '').strip()
        if shelfmark and shelfmark not in shelfmarks:
            shelfmarks.append(shelfmark)
    found = [(shelfmark, service.get_jts_manifest_exact(shelfmark, strict=True)) for shelfmark in shelfmarks]
    found = [(shelfmark, url) for shelfmark, url in found if url]
    return [_link(PRINCETON, 'manifest', url, shelfmark if len(found) > 1 else '') for shelfmark, url in found]


def _manchester(sys_id: str) -> list:
    from shared.nli_crossref_service import parse_folio_label
    service = _crossref()
    out = []
    for image in service.get_folio_images(sys_id, strict=True):
        source = (image.get('image_source_name') or '').strip().lower()
        luna_id = service.get_manchester_luna_id(source, strict=True) if source else None
        if luna_id:
            label = parse_folio_label(image.get('image_name') or '')
            out.append(_link(MANCHESTER, 'manifest', _LUNA_MANIFEST.format(luna_id),
                             f'image {label}' if label else 'one image'))
    return out


def _penn(sys_id: str) -> list:
    from shared.nli_crossref_service import katz_items
    return [_link(PENN, 'manifest', _PENN_MANIFEST.format(item), part) for part, item in katz_items(sys_id)]


def _oxford(sys_id: str, meta_mgr, row: dict) -> list:
    """Browse's Bodleian links for the record (``web/services.py::bodleian_links_for_page``),
    at the record's level: the leaf its shelfmark names."""
    from shared.codicological import get_bodleian_links
    codico = getattr(meta_mgr, 'codico_mgr', None)
    if codico is None or getattr(codico, '_loaded', False) is not True:
        raise SourceUnavailable('oxford_parts')
    shelfmark = row.get('shelfmark') or ''
    part_id = codico.get_part_for_folio(sys_id)
    part_meta = codico.get_part_metadata(part_id) if part_id else None
    if not part_meta:
        part_meta = {'volume_url': codico.get_bodleian_volume_url(shelfmark)}
    links = get_bodleian_links(part_meta, shelfmark)
    labels = {image.get('full_url'): image.get('label') or '' for image in part_meta.get('images') or ()}
    out = []
    for side in ('recto', 'verso'):
        if links.get(side):
            leaf = labels.get(links[side], '')[:-1]
            out.append(_link(BODLEIAN, 'image', links[side], f'leaf {leaf}, {side}' if leaf else side))
    if links.get('volume'):
        out.append(_link(BODLEIAN, 'volume', links['volume']))
    return out


def read_library_links(sys_id: str, meta_mgr) -> list:
    """The record's links at its holding library, as ``_link`` gives them: [] when the local
    data names none exactly. ``meta_mgr``: the MetadataManager (its csv_bank and Oxford parts)."""
    row = (getattr(meta_mgr, 'csv_bank', None) or {}).get(sys_id)
    if row is None:
        raise SourceUnavailable('catalogue row')
    code = (row.get('library_code') or '').strip()
    from shared.cudl_identity import CAMBRIDGE_LIBRARY_CODES
    if code in CAMBRIDGE_LIBRARY_CODES:
        return _cambridge(sys_id, meta_mgr)
    if code == 'JTS':
        return _jts(sys_id)
    if code == 'Manchester':
        return _manchester(sys_id)
    if code == 'Katz':
        return _penn(sys_id)
    if code == 'Oxford':
        return _oxford(sys_id, meta_mgr, row)
    return []
