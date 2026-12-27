# -*- coding: utf-8 -*-
"""The holding library's own image of a page, for where the National Library's does not load.

``library_page_image(meta_mgr, sys_id, page, width)`` is its address, '' when the library has none of that page
or it cannot be told which one it is: another page's image is never given. Asked only after the National
Library's failed (``desktop/image_loader.py::ImageLoaderThread``, *instead*), and never on the window's thread:
Cambridge's and Princeton's lists of images are read from their servers, once for a while.

- **Cambridge** (CUDL): the item the record is linked to, its image by leaf and side.
- **Manchester**: the image of the page's own photograph.
- **JTS (Princeton), Penn**: the image at the page's place, where the list has one for every page.
- **Oxford**: the leaf the shelfmark names. The address is the Bodleian's, which is asked through the website
  alone (``shared/bodleian_images.py::via_website``).
"""
from __future__ import annotations

import logging
from typing import Any, Iterable, Optional, Sequence

logger = logging.getLogger(__name__)

#: Up to this width the Bodleian's thumbnail will do.
OXFORD_THUMB_WIDTH = 400


def page_index(sys_id: str, p_num: int, images: Sequence[dict], whose: Optional[str]) -> Optional[int]:
    """Where page *p_num* is in *images*, the list of *whose* ("nli", or a library); None when it is
    not there, or cannot be told."""
    if not whose or whose == "oxford":      # its list is the whole part's: a place in it is no page
        return None
    if whose == "cambridge":
        from shared.nli_crossref_service import resolve_cambridge_canvas_for_page
        at = (resolve_cambridge_canvas_for_page(sys_id, p_num - 1, images) or {}).get("canvas_index")
    elif whose == "manchester":
        at = _manchester_place(sys_id, p_num, images)
    else:
        at = p_num - 1
    if at is None or not 0 <= at < len(images) or images[at].get("is_nli_fallback"):
        return None
    return at


def _manchester_place(sys_id: str, p_num: int, images: Sequence[dict]) -> Optional[int]:
    """The photograph's place in the list. The pages go by leaf and side, as ``get_folio_images`` has them."""
    service = _crossref()
    photos = service.get_folio_images(sys_id) if service is not None else []
    if not 0 < p_num <= len(photos):
        return None
    luna = service.get_manchester_luna_id((photos[p_num - 1].get("image_source_name") or "").lower())
    return next((at for at, image in enumerate(images)
                 if luna and (image.get("url") or "").rsplit("/", 1)[-1] == luna), None)


def places_now(fragments: Iterable[Any]) -> list:
    """Saved puzzle fragments (``PuzzleFragment``, or a browser tab's dicts of the same names) with an image of
    Manchester's: their ``page_index`` as its list is now, by the image's own address. The list was in the order of the images' names, L10 before L2, and is in the
    leaves' order now. Those that changed. BLOCKING, a short read of a local file."""
    changed = []
    for frag in fragments:
        record = frag if isinstance(frag, dict) else vars(frag)
        address, sys_id = record.get("image_url"), record.get("sys_id")
        if record.get("external_provider") != "manchester" or not address:
            continue
        try:
            service = _crossref()
            images = service.get_manchester_canvases(sys_id) if service is not None else []
        except Exception as exc:  # noqa: BLE001 - the place stays as it was saved
            logger.debug("the list of Manchester's images of %s: %s", sys_id, exc)
            continue
        at = next((n for n, image in enumerate(images) if image.get("url") == address), None)
        if at is not None and at != record.get("page_index"):
            record["page_index"] = at
            changed.append(frag)
    return changed


def _of_leaves(images: Sequence[dict]) -> list[int]:
    """The places of Cambridge's images that are of a leaf: a cover is no page. All, where none says its leaf."""
    return [at for at, image in enumerate(images) if image.get("folio_num") is not None] or list(range(len(images)))


def image_place(sys_id: str, page: int, images: Sequence[dict], whose: Optional[str]) -> Optional[int]:
    """``page_index``; and for a Cambridge record whose own leaves are not known, the image of that many leaves and
    sides. None where they are known and the page is not among the library's images."""
    at = page_index(sys_id, page, images, whose)
    if at is None and whose == "cambridge" and page > 0:
        from shared.nli_crossref_service import resolve_cambridge_canvas_for_page
        if (resolve_cambridge_canvas_for_page(sys_id, page - 1, images) or {}).get("degraded"):
            return next(iter(_of_leaves(images)[page - 1:page]), None)
    return at


def _crossref() -> Any:
    from shared.nli_crossref_service import get_nli_crossref_service
    service = get_nli_crossref_service(thread_safe=True)
    return service if service is not None and service.is_available() else None


def library_images(meta_mgr: Any, sys_id: str) -> tuple[list, Optional[str]]:
    """(the library's own images of the manuscript, whose they are), as ``MetadataManager.enrich_metadata``
    chooses them; ([], None) where it has none. Oxford's are ``oxford_page_image``."""
    from shared.cudl_identity import resolution_is_current
    service = _crossref()
    # What was decided when the record's details were read, which has the National Library's own link as well.
    cambridge = ((getattr(meta_mgr, "nli_cache", None) or {}).get(sys_id) or {}).get("cambridge_resolution")
    if not resolution_is_current(cambridge):
        cambridge = meta_mgr.resolve_cambridge(sys_id, crossref_svc=service)
    if cambridge.get("status") == "match":
        return meta_mgr.fetch_external_iiif_data(cambridge["viewer_url"]).get("canvases") or [], "cambridge"
    if service is None:
        return [], None
    pages = len(service.get_images(sys_id))
    images = service.get_manchester_canvases(sys_id)
    if images:
        return (images if len(images) == pages else []), "manchester"
    jts = service.get_jts_urls_for_sys_id(sys_id) or {}
    if jts.get("manifest_url"):
        images = meta_mgr.fetch_external_iiif_data(jts["manifest_url"]).get("canvases") or []
        return (images if len(images) == pages else []), "jts"
    from shared.nli_crossref_service import katz_canvases, katz_viewer_url
    if katz_viewer_url(sys_id):
        # Penn's are paired with the National Library's list, which may be a copy kept on this computer.
        return katz_canvases(sys_id, meta_mgr.fetch_volume_manifest(sys_id, 1).get("images_nli") or []), "katz"
    return [], None


def page_count(sys_id: str, images: Sequence[dict], whose: Optional[str]) -> int:
    """How many pages of the record have an image in *images*, the list of *whose*. Oxford's is of the leaf's whole
    part, and Cambridge's may have a cover as well: theirs are counted by the record's own leaves and sides."""
    if whose not in ("oxford", "cambridge"):
        return len(images)
    service = _crossref()
    own = len(service.get_folio_images(sys_id)) if service is not None else 0
    return own or (1 if whose == "oxford" else len(_of_leaves(images)))


def oxford_page_image(meta_mgr: Any, sys_id: str, page: int) -> str:
    """The Bodleian's own address of the image of a page of an Oxford leaf, '' when it cannot be told."""
    from shared.codicological import get_bodleian_links
    wait = getattr(meta_mgr, "wait_for_oxford_parts", None)
    if wait is not None:
        wait()
    codico, service = meta_mgr.codico_mgr, _crossref()
    part = codico.get_part_for_folio(sys_id)
    folios = service.get_folio_images(sys_id) if service is not None else []
    return get_bodleian_links(
        codico.get_part_metadata(part) if part else {}, (meta_mgr.csv_bank.get(sys_id) or {}).get("shelfmark"),
        page_num=page, total_pages=len(folios), folio_images=folios).get("current") or ""


def library_page_image(meta_mgr: Any, sys_id: str, page: int, width: int = 400) -> str:
    """See the module docstring."""
    if not sys_id or meta_mgr is None:
        return ""
    try:
        if ((getattr(meta_mgr, "csv_bank", None) or {}).get(sys_id) or {}).get("library_code") == "Oxford":
            url = oxford_page_image(meta_mgr, sys_id, page)
            return url.replace("/fragments/full/", "/fragments/thumbs/", 1) if width <= OXFORD_THUMB_WIDTH else url
        images, whose = library_images(meta_mgr, sys_id)
        at = image_place(sys_id, page, images, whose)
        url = images[at].get("url") or "" if at is not None else ""
    except Exception as exc:  # noqa: BLE001 - no image, never a crash
        logger.debug("no library image of %s, page %s: %s", sys_id, page, exc)
        return ""
    return f"{url}/full/{int(width)},/0/default.jpg" if url and not url.endswith(".jpg") else url


__all__ = ["image_place", "library_images", "library_page_image", "oxford_page_image", "page_count", "page_index",
           "places_now"]
