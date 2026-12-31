# -*- coding: utf-8 -*-
"""Which images the Puzzle shows of a manuscript when they are another library's own, not NLI's.

One answer for both sides of the Puzzle: the page, which picks the image a fragment comes in with
(``web/pages/puzzle.py::_resolve_folios``), and ``/api/puzzle_folios``, the list its pages are turned by.
They were two, and differed for the private collections in Cambridge's library (Mosseri and others): a
fragment came in with Cambridge's image, was turned by NLI's list, and showed the same image under the next
page's label.
"""
from __future__ import annotations

import re
from typing import Any, Optional


def _oxford_part(meta_mgr: Any, sys_id: str) -> list:
    """Oxford, no image of the manuscript's own: those of the part its shelfmark names, this folio's if any is."""
    codico = getattr(meta_mgr, 'codico_mgr', None)
    if not codico or not getattr(codico, '_loaded', False):
        return []
    shelfmark = (meta_mgr.get_meta_for_id(sys_id) or ('',))[0]
    part_id = codico.get_part_for_folio(sys_id)
    if not part_id and shelfmark:
        part_id, is_part = codico.parse_part_identifier(shelfmark)
        if not is_part:
            part_id = None
    images = (codico.get_part_images(part_id) or []) if part_id else []
    from shared.codicological import current_oxford_shelfmark
    folio = re.search(r'/(\d+)', current_oxford_shelfmark(shelfmark) or '')        # "d.41/10" -> folio 10
    if folio:
        images = [img for img in images if img.get('folio_num') == int(folio.group(1))] or images
    return [{'label': img.get('label', ''), 'url': img.get('full_url', '')} for img in images]


def _entries(images: list, provider: str) -> list[dict]:
    return [{'fl_id': '', 'label': img.get('label', '') or str(i + 1), 'image_url': img.get('url', ''),
             'page_index': i, 'external_provider': provider} for i, img in enumerate(images)]


def library_folios(meta_mgr: Any, sys_id: str, metadata: Optional[dict], suffix: int = 1) -> Optional[list[dict]]:
    """The library's own images in order, or None where the Puzzle shows NLI's.

    Manchester's, Oxford's and JTS's ids at NLI are catalogue stubs (503), and so are those of the private
    collections at Cambridge; the University Library's own are real images there. ``metadata``: the record's
    ``enrich_metadata``. ``suffix``: the volume; Manchester's list runs through all of them, so a later one
    starts at its first canvas, and is empty where an earlier volume's page count is not known.
    """
    images = (metadata or {}).get('images_ext') or []
    provider = (metadata or {}).get('external_provider') or ''
    library = meta_mgr.get_library_for_id(sys_id) or ''
    if library == 'Oxford':
        if images:
            provider = provider or 'oxford'
        else:
            images, provider = _oxford_part(meta_mgr, sys_id), 'oxford'
    if not images or not provider or (provider == 'cambridge' and library == 'CUL'):
        return None
    folios = _entries(images, provider)
    if suffix > 1 and provider == 'manchester':
        from genizah_core import get_volumes_for_sys_id
        from shared.search_serializer import canvas_offset
        offset = canvas_offset(get_volumes_for_sys_id(sys_id), suffix)
        return folios[offset:] if offset is not None else []
    return folios


def place_of_page(meta_mgr: Any, sys_id: str, page: int, folios: list[dict]) -> int:
    """Where a page of Browse's (from 0) is in ``folios``. By its number, but for Cambridge's images: their list
    may have a cover, or another order, so there by leaf and side, as Browse finds it."""
    if page < 0 or not folios or folios[0].get('external_provider') != 'cambridge':
        return page
    from shared.library_images import image_place
    place = image_place(sys_id, page + 1, (meta_mgr.enrich_metadata(sys_id) or {}).get('images_ext') or [], 'cambridge')
    return page if place is None else place


def folios_of_last_resort(metadata: Optional[dict]) -> list[dict]:
    """The library's images where NLI gave no list, whoever serves them."""
    return _entries((metadata or {}).get('images_ext') or [], (metadata or {}).get('external_provider') or '')
