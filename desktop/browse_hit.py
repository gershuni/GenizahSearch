"""Desktop Browse's search hit: the folio a search or parallels result opened Browse on, where
on it the result's hit stands, and bringing it into sight.

A result opens Browse (``GenizahGUI.open_result_in_browse``): its search is kept for that one
load (``browse_load`` starts afresh otherwise), its hits are marked, and on the folio it opened
on the text scrolls to the hit (``desktop/widgets::scroll_to_first_match``) and the default
transcription is one holding it. Reaching another manuscript drops the search, as the
website's Browse does. The state is the window's own Browse attributes; these functions read
and set it, so the main window keeps only the calls (tests/test_size_ratchet.py).
"""
from __future__ import annotations

import re
from contextlib import contextmanager

from desktop.search_results_line import tell
from desktop.widgets import scroll_to_first_match
from genizah_core import tr
from shared.best_text import first_volume, page_of_image
from shared.image_note import shown_instead
from shared.snippet_hit import snippet_hit_span


def init_state(window) -> None:
    """The window's Browse hit state before any result has opened Browse."""
    window.browse_hit_snippet = None   # the result's snippet: where its hit stands (shared/snippet_hit.py)
    window.browse_hit_found_in = None   # which automatic text a second one's result was found in
    window.browse_hit_crossing = False  # ... and whether the hit runs on to the next page
    window.browse_hit_page_uid = None   # ... and the page it stands on (result_hit_page)
    window.browse_page_uid = None       # the page Browse draws (claim_hit_folio)
    # The folio a result opened Browse on, whose hit is scrolled to (claim_hit_folio):
    # None, True until a folio is shown, then its _browse_page_key().
    window._browse_hit_folio = None
    window._browse_keep_search = False


def drop_search(window) -> None:
    """Forget the result's search: its pattern and spans, its hit, its scholarly transcription
    and the folio it opened on."""
    window.browse_highlight_pattern = None
    window.browse_highlight_data = []
    window.browse_hit_snippet = None
    window.browse_hit_crossing = False
    window._browse_edition_target = None
    window._browse_hit_folio = None


def arm(window) -> None:
    """A result opens Browse: ``browse_load`` keeps its search this once, and the folio it opens
    on scrolls to the hit -- when there is a search, or a scholarly transcription's hit."""
    window._browse_keep_search = True
    window._browse_hit_folio = True if (window.browse_highlight_pattern
                                        or window._browse_edition_target) else None
    if window._browse_hit_folio:
        window.browse_info.show_text()


def take_keep_search(window) -> bool:
    """Does this ``browse_load`` keep a result's search? Once: the next load starts afresh."""
    keep = getattr(window, '_browse_keep_search', False)
    window._browse_keep_search = False
    return keep


@contextmanager
def opening_at(window, image):
    """While Browse is being opened: the *image* to start on (counted from 1; None = the first), for a
    manuscript whose pages have no header to name it: one without a transcription."""
    window._browse_open_image = image
    try:
        yield
    finally:
        window._browse_open_image = None


def image_to_open(window):
    """The image ``browse_load`` starts on, or None. An open Reading Desk takes a manuscript, not an image."""
    return None if window.browse_reading_desk_active else getattr(window, '_browse_open_image', None)


def volume_to_open(window, sys_id):
    """The volume the image to open is counted in (the first, where there are several), as a page names it;
    None when no image is named."""
    return {'volume_ie': first_volume(sys_id)} if image_to_open(window) else None


def tell_shown_instead(window, sys_id, image) -> None:
    """Browse was opened at an *image* named elsewhere: say in the status bar when that image has no
    transcription and Browse shows another. Nothing where Browse did not go there (a reader who stays
    with an edit), nor on an open Reading Desk, which took the whole manuscript."""
    if (getattr(window, 'browse_edit_mode', False) or getattr(window, 'browse_reading_desk_active', False)
            or getattr(window, 'current_browse_sid', None) != sys_id):
        return
    note = shown_instead(image, window.current_browse_p, tr)
    if note:
        tell(window, note)


def open_shelf_pick(window, sys_id, selection) -> str:
    """The shelf picker's pick opens in Browse (``_browse_open_field``), at the image chosen in it."""
    image = selection.get('image')
    window._browse_shelf_want = (sys_id, selection.get('placement_id'))
    with opening_at(window, image):
        kind = window._browse_open_field('sys_id', sys_id)
    if image:
        tell_shown_instead(window, sys_id, image)
    return kind


def list_entries(window, sys_ids, entries) -> list:
    """What the list menu is given of the picker's *entries* that fit (*sys_ids*): each manuscript; the image
    chosen as Browse's own Add to List names a page, where it has one."""
    images, found = {e['sys_id']: e.get('image') for e in entries}, []
    for sys_id in sys_ids:
        page = page_of_image(getattr(window, 'searcher', None), sys_id, images[sys_id]) if images.get(sys_id) else None
        header = window.meta_mgr.parse_full_id_components(page['full_header']) if page else {}
        found.append({'sys_id': sys_id, **({'fl_id': window._normalize_fl_id(header.get('fl_id')),
                                            'img': images[sys_id]} if page else {})})
    return found


def tell_viewer_shown_instead(viewer, image, shown) -> None:
    """The same of a list entry's *image* in the Manuscript *viewer* (None: it was not opened), in the line
    that names the page's system number and file, which every page writes anew."""
    note = shown_instead(image, shown, tr)
    if note and viewer is not None:
        viewer.lbl_info.setText(f'{viewer.lbl_info.text()} | {note}')


def spans_on_page(highlight_data, uid) -> list:
    """A result's own spans (its ``page_highlights``) on the page *uid*, for ``mark_hits``."""
    if not uid:
        return []
    return [tuple(ph['span']) for ph in highlight_data or []
            if isinstance(ph, dict) and ph.get('uid') == uid
            and isinstance(ph.get('span'), (list, tuple)) and len(ph['span']) == 2]


def on_hit_page(window) -> bool:
    """Is the page Browse draws the one a search result's hit stands on? The folio a result
    opened Browse on may show another: an Oxford verso opens on its recto (_browse_load_part),
    and two volumes may share a page number. Off it, the result's snippet is no guide to the
    hit, nor the pattern's first match a hit to choose a transcription by. A scholarly
    transcription's hit claims its folio by the edition (an edition row's uid may name the
    edition)."""
    if getattr(window, '_browse_edition_target', None) is not None:
        return True
    hit_uid = getattr(window, 'browse_hit_page_uid', None)
    page_uid = getattr(window, 'browse_page_uid', None)
    return hit_uid is None or page_uid is None or hit_uid == page_uid


def claim_hit_folio(window, page_uid) -> None:
    """Browse draws the page *page_uid*. The folio a search or parallels result opened Browse on
    is the one whose hit is brought into sight. Reaching another manuscript drops the search
    and its marks, as the website's Browse does (_clear_search_scope_for_new_manuscript)."""
    window.browse_page_uid = page_uid
    folio = getattr(window, '_browse_hit_folio', None)
    if folio is True:
        window._browse_hit_folio = window._browse_page_key()
    elif folio is not None and folio[0] != window.current_browse_sid:
        drop_search(window)


def _on_hit_folio(window) -> bool:
    """Is Browse on the folio the result opened it on?"""
    folio = getattr(window, '_browse_hit_folio', None)
    return folio is not None and folio is not True and folio == window._browse_page_key()


def reveal_hit(window, exact=None) -> None:
    """Scroll Browse's text to its first search hit (desktop/widgets::scroll_to_first_match),
    on the folio the result opened on only: the marks stay on the manuscript's other folios,
    and a reader paging on starts each at its top. The hit is where the result's snippet
    places it, else the first one drawn; *exact*: where an edition's exact mark stands,
    the occurrence its hit resolved to (desktop/widgets::exact_hit_at), first."""
    if not _on_hit_folio(window):
        return
    # The snippet places the hit on the page it stands on only (on_hit_page).
    on_page = on_hit_page(window)
    scroll_to_first_match(window.browse_text, window.browse_highlight_pattern,
                          getattr(window, 'browse_hit_snippet', None) if on_page else None,
                          on_page and getattr(window, 'browse_hit_crossing', False),
                          exact=exact)


def reading_page(window) -> dict:
    """The page Browse draws and the search it shows, for its second automatic transcription
    (desktop/readings_view.py::set_page)."""
    return {'uid': getattr(window, 'browse_page_uid', None), 'snippet': getattr(window, 'browse_hit_snippet', None),
            'pattern': window.browse_highlight_pattern, 'found': getattr(window, 'browse_hit_found_in', None),
            'on_hit': _on_hit_folio(window) and on_hit_page(window)
            and getattr(window, '_browse_edition_target', None) is None}


def hit_text(window):
    """The result's hit in the page's own text, on the folio the result opened Browse on,
    for the transcription chooser's ``must_contain``, as the Manuscript Viewer does
    (_rd_search_match_text); None on any other folio. The hit where the result places it:
    by its snippet (shared/snippet_hit.py), else by its own span on this page, else the
    search's first match -- which may be another alternative's, inside a longer word
    (Variants `(אמר|אמד)` matches `אמר` in `ויאמר` lines before the hit `אמד`). A hit
    that runs on to the next page matches no page alone, and the pattern's first match on
    it may be another, inside a longer word: then None, and the default choice."""
    page = getattr(window, 'browse_original_page_text', '') or ''
    if not page or not _on_hit_folio(window):
        return None
    # Another page than the hit's (on_hit_page): its first match is no hit.
    if getattr(window, 'browse_hit_crossing', False) or not on_hit_page(window):
        return None
    span = snippet_hit_span(page, getattr(window, 'browse_hit_snippet', None))
    if span is None:
        spans = sorted((s, min(e, len(page))) for s, e in spans_on_page(
            getattr(window, 'browse_highlight_data', None), getattr(window, 'browse_page_uid', None))
            if isinstance(s, int) and isinstance(e, int) and 0 <= s < min(e, len(page)))
        span = spans[0] if spans else None
    if span is not None:
        return page[span[0]:span[1]]
    pattern = window.browse_highlight_pattern
    if not pattern:
        return None
    flags = re.IGNORECASE
    if '\\n' in pattern or pattern.startswith('^') or '^\\' in pattern:
        flags |= re.MULTILINE
    try:
        found = re.search(pattern, page, flags)
    except re.error:
        return None
    return found.group(0) if found else None
