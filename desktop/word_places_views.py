# -*- coding: utf-8 -*-
"""A word's place on the image where a pane has several texts and several images: the Reading Desk and
Browse's All pages. What each text and each image is, for ``desktop/word_places.py``, which looks the
places up and marks them, and for the scale bar on each image (``desktop/image_scale.py``). Browse's own
button, beside "#", serves these views too.

A page's automatic transcription is that page's. An edition covers a whole fragment, or every fragment
of a PGP document, so it is cut where it says its pages begin, and each part goes to the page whose
words it has (``word_places.find_places``). A translation has no words in common with the page: none.
"""
from __future__ import annotations

from PyQt6 import sip

from desktop import image_scale
from desktop.viewers import detect_external_provider
from desktop.word_places import PaneText, page_index
from genizah_core import get_volumes_for_sys_id
from shared.browse_map_utils import _extract_ie_from_header


def _key(sys_id, volume, p_num):
    """A page as the places are asked for: its volume is named only where there are several."""
    return sys_id, volume if get_volumes_for_sys_id(sys_id) else None, int(p_num or 0)


# -- All pages ---------------------------------------------------------------------------------------

def show_all_pages(win, view):
    """The pages *view* (``all_pages.AllPages``) has just opened, each a text of its own."""
    from desktop.all_pages import chosen_image
    places = getattr(win, "browse_word_places", None)
    if places is None:
        return
    keys = [_key(page["sid"], page["ie"], page["p_num"]) for page in view.pages]
    blocks = dict(zip(keys, view.pane.blocks))

    def image(key):
        block = blocks.get(key)
        if block is None or sip.isdeleted(block):
            return None
        if block.viewer is None:
            return None, None
        address, _credit, whose = chosen_image(win, block.page)
        return block.viewer, whose if address == block.url else None    # else NLI's, in its place
    places.show_texts([PaneText(page["text"], [key]) for page, key in zip(view.pages, keys)],
                      image, view.still, view.pane)
    image_scale.bars(win, view.pane, keys, image, lambda key: blocks[key].url)


# -- the Reading Desk --------------------------------------------------------------------------------

def edition_parts(source, pages=()):
    """An edition cut where it says its pages begin, each part with the one of *pages* it is on by the
    edition's own count, or None: its sections, else its Recto and Verso headings, else the whole.
    FGP's is one page's, by its folio, and its own places are kept for the whole of it."""
    from shared.document_service import parse_transcription_sections
    from shared.fgp_service import source_provider, source_relation_kind
    content = source.get("content") or ""
    if not content.strip() or source_relation_kind(source) == "translation":
        return []

    def own(number):
        return next((page for page in pages if page[2] == number), None)
    if source_provider(source) == "fgp":
        folio, side = source.get("folio_num"), str(source.get("image_side") or "")[-1:]
        return [(content, own(2 * folio - (side == "r")) if folio and side in ("r", "v") else None)]
    have = {" ".join(line.split()) for line in content.split("\n")}
    parts, inside, lines = [], 0, 0
    for section in source.get("sections") or []:
        text = (section.get("text") or "") if isinstance(section, dict) else ""
        if text.strip():
            parts.append((text, own(section.get("canvas_num"))))
            said = [" ".join(line.split()) for line in text.split("\n") if line.strip()]
            inside, lines = inside + sum(line in have for line in said), lines + len(said)
    if parts and 2 * inside >= lines:       # else they are another edition's of the same document
        return parts
    sides = parse_transcription_sections(content)
    parts = [("\n".join(sides[side]), own(number)) for number, side in ((1, "recto"), (2, "verso")) if sides[side]]
    return parts if len(parts) > 1 else [(content, pages[0] if len(pages) == 1 else None)]


def show_desk(win, texts):
    """The Reading Desk has drawn *texts* (``reading_desk_text.desk_text_html``)."""
    from desktop.reading_desk_images import fragment_image_list, image_key, shows_library_images
    places, pane = getattr(win, "browse_word_places", None), win._browse_rd_image_scroll
    if places is None or pane is None or sip.isdeleted(pane):
        return

    def key(entry, page):
        return _key(entry.sys_id, _extract_ie_from_header(page.get("full_header") or ""), page.get("p_num"))
    shown = []
    for entry, page, source in texts:
        if page is not None:
            shown.append(PaneText(page.get("text") or "", [key(entry, page)]))
        elif source is not None:
            pages = [key(one, its) for one in (win.browse_reading_desk_state.entries if entry is None else [entry])
                     for its in one.pages]
            parts = edition_parts(source, pages if entry is not None else ())
            if pages and parts:
                shown.append(PaneText(source["content"], pages, parts))

    def place(sys_id, p_num):
        """The images of a page's manuscript, where the page's is among them (or None), and whose they are."""
        meta = win.meta_mgr.nli_cache.get(sys_id) or {}
        whose = detect_external_provider(meta) if shows_library_images(meta) else "nli"
        images = fragment_image_list(meta)
        return images, page_index(sys_id, p_num, images, whose), whose

    def image(page):
        sys_id, _volume, p_num = page
        # Of several volumes, the list does not say which one's images it has.
        if not p_num or sip.isdeleted(pane) or get_volumes_for_sys_id(sys_id):
            return None
        _images, at, whose = place(sys_id, p_num)
        viewer = pane.viewer_of(image_key(sys_id, at)) if at is not None else None
        return None if viewer is None else (viewer, whose)

    def still(move):
        win._browse_rd_syncing = True
        try:
            move()
        finally:
            win._browse_rd_syncing = False
    places.show_texts(shown, image, still, pane)

    def address(page):
        images, at, _whose = place(page[0], page[2])
        return images[at].get("url") or "" if at is not None else ""
    image_scale.bars(win, pane, [key(entry, page) for entry in win.browse_reading_desk_state.entries for page in entry.pages],
                     image, address)
