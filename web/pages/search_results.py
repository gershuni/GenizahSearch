# -*- coding: utf-8 -*-
"""
Search Results Rendering Functions

Extracted from web/pages/search.py.
Contains the four main rendering functions (toggle_expansion, render_results,
create_result_card, open_advanced_dialog) plus two standalone helpers
(copy_result_text, show_add_to_list_dialog).

Each function that was a closure in create_search_page() now takes explicit
search_state and refs parameters instead of capturing them via closure.
"""
from __future__ import annotations

from nicegui import background_tasks, ui, run
from web.safe_storage import safe_user_get as _safe_get
from web.state import state
from web.pages.search_helpers import selection_key
from web.pages.search_empty_state import render_empty_state
from web.components import midrash_link, word_positions
from web.pages.browse_editions import keep_target
from shared.edition_target import parallels_text
from shared.text_corrections import published_text
from web.parallels_handoff import open_parallels
from web.components.version_selector import decision_for_version, reading_leads
from web.pages.search_editions import (render_reading_note, matched_members, matched_source_names, browse_url as editions_browse_url, edition_text, matched_in,
                                       member_label, page_not_identified, snippet_is_ltr)
from web.translations import tr, is_rtl, get_language, in_visitor_language
from web.verbatim import ATTR as VERBATIM_ATTR, verbatim
from shared.editions_search import is_translation as _is_translation
from web.ux_timing import ux_done
from web.feature_flags import WEB_PUZZLE_ENABLED, web_fgp_enabled
from web.puzzle_add_link import puzzle_add_param
from web.components.image_resolution import failure_label_attrs, katz_place
from web.components.filter_panel import persist_value
from web.components.result_keys import (RESULT_KEY_ATTR as QUICK_VIEW_KEY_ATTR,
                                        RESULT_KEYS_OFF_JS as _QUICK_VIEW_KEYS_OFF_JS,
                                        result_key_hint as _quick_view_key_hint, result_keys_js as _quick_view_keys_js)
from web.components.bodleian_links import render_bodleian_links
from web.components.results_trail import (MAX_ITEMS as TRAIL_MAX_ITEMS, SEARCH_PAGE_JS as TRAIL_SEARCH_PAGE_JS,
                                         QUICK_VIEW_PARAM as TRAIL_QUICK_VIEW_PARAM,
                                         TrailItem, keep_trail, short_text, short_title, trail_params)
from web.pages.browse_state import (page_has_reading_view, normalize_rotation, clamp_rotation,
                                    ROTATION_MIN, ROTATION_MAX)
from web.pages.search_state import (
    AdvancedViewState, domain_display_name, save_post_filters_with_run,
)
from web.services import (
    bodleian_links_for_page,
    get_service,
    is_oxford_manuscript,
)
from web.page_count import apply_page_count, count_pages
from shared.synthetic_sys_id import is_synthetic_sys_id
from shared.metadata_manager import OXFORD_IMAGE_CREDIT_EN, nli_image_credit, own_server_image_credit
from shared.refinement import compute_all_terms_filter, enrich_snippet_with_chain_terms
from genizah_core import SearchEngine, get_library_display, resolve_volume_suffix
from shared.document_service import (
    get_all_sources_for_fragment, get_document_for_fragment, get_section_for_page,
)
from shared.fgp_service import (
    get_fgp_sources_for_fragment, filter_sources_for_page, displayed_folio_label,
    displayed_fgp_image_number, fgp_needs_full_htr, choose_default_source, decode_stored_entities,
)
from web.components.joins_panel import fetch_connected_fragments, create_joins_dialog
from urllib.parse import quote
from web.tool_icons import tool_icon
from web.pages import quick_view_bars as qv, quick_view_shelf, search_badge_menus
from web.components import image_scale
from web.clipboard import copy_text_to_clipboard
from shared.new_readings import as_written, found_in, has_points, result_text
from shared.transcription_credits import shown_source_name
from shared.snippet_hit import snippet_hit_span, snippet_marks_hit
from web.first_hit import place_hit_anchor, reveal_first_hit_js
from web.image_note import tell_shown_instead
from web.hit_marks import marked_html, merge_spans, pattern_spans, phrase_spans, with_pointed
import logging
import re
from shared.search_regex import compile as compile_search_regex, SearchBudgetExceeded, search_budget
import html
import json
import asyncio
import threading
import time

logger = logging.getLogger(__name__)

# Sentinels around a match while the text is still raw (as shared/joins_lab.py marks it):
# the pattern must see the text's own quotes, which escaping would turn into entities.
_HL_START, _HL_END = '\x01', '\x02'


def highlight_full_text_html(text, pattern, phrases=()):
    """(html, stopped): *text* HTML-escaped, every match of *pattern* in a highlight span.

    The pattern runs over the RAW text and the result is escaped around the marks: run
    over escaped text, ``"`` and ``'`` were ``&quot;`` / ``&#x27;`` when matched, so the
    mark-tolerant pattern for ``רת`` never marked ``ר"ת`` -- *stopped*:
    the highlighting hit its time limit; the text is then shown unmarked. Where the pattern marks
    nothing or is stopped, and in a text with points, which it does not see past, the result's own
    matched *phrases* are marked (web/hit_marks.py)."""
    html_text, stopped = _pattern_marked_html(text, pattern)
    raw = text.replace(_HL_START, '').replace(_HL_END, '')
    if phrases and ('"highlight-match"' not in html_text or has_points(raw)):
        spans = with_pointed(raw, pattern_spans(raw, pattern), phrases)
        if spans:
            return marked_html(raw, spans, 'span'), False
    return html_text, stopped


def _pattern_marked_html(text, pattern):
    raw = text.replace(_HL_START, '').replace(_HL_END, '')
    if not pattern:
        return html.escape(raw), False
    flags = re.IGNORECASE
    if '\\n' in pattern or pattern.startswith('^'):
        flags |= re.MULTILINE
    try:
        with search_budget(seconds=0.25):
            marked = compile_search_regex(pattern, flags).sub(
                lambda m: _HL_START + m.group(0) + _HL_END if m.group(0) else '', raw)
    except SearchBudgetExceeded:
        return html.escape(raw), True
    except re.error:
        return html.escape(raw), False
    return (html.escape(marked).replace(_HL_START, '<span class="highlight-match">')
            .replace(_HL_END, '</span>')), False


# ---------------------------------------------------------------------------
# Search-scoped source selection
# ---------------------------------------------------------------------------
_SNIPPET_MATCH_RE = re.compile(r'\*([^*]+)\*')


def _browse_match_params(result, snippet: str) -> str:
    """The Browse address's part that carries what the search matched: a catalogue search's
    result carries that search, so Browse shows where it found the manuscript
    (web/components/catalog_found.py); any other result its matched phrase."""
    from web.components.catalog_found import browse_params
    catalogue = browse_params(result)
    if catalogue:
        return catalogue
    if isinstance(result, dict) and 'metadata_only' in result:
        return ''      # a title or shelfmark row: its snippet is the page's opening, its *note* no hit
    phrase = _snippet_match_phrase(snippet)
    return f'&highlight={quote(phrase)}' if phrase else ''


def result_page_ids(result, meta_mgr) -> tuple:
    """(fl_id, ie_id, p_num) of the page a result matched, each None when unknown: from its
    raw_header, else its uid."""
    fl_id = ie_id = p_num = None
    if meta_mgr:
        for id_src in (result.get('raw_header'), result.get('uid')):
            if not id_src or (fl_id and ie_id and p_num):
                continue
            try:
                parsed = meta_mgr.parse_full_id_components(id_src)
            except Exception:
                continue  # unparseable source; try the next one
            fl_id = fl_id or parsed.get('fl_id')
            ie_id = ie_id or parsed.get('ie_id')
            p_num = p_num or parsed.get('p_num')
    return fl_id, ie_id, p_num


def result_browse_url(result, meta_mgr) -> str:
    """A search result's Browse address ('' without a sys_id): the page that matched, what the
    search matched (``_browse_match_params``), or the scholarly edition that leads the result.

    Page identity for the browse deep-link. A bare /browse?sys_id= is NOT a harmless
    degradation: browse then resolves the first p_num==1 page of the FIRST volume, which for a
    multi-IE manuscript is a different folio than the one that matched. So derive each
    component independently, and fall back from raw_header to uid -- the uid
    ('IE..._P..._FL...') carries ie_id/p_num/fl_id on its own even when raw_header is missing,
    empty, or unparseable."""
    sys_id = (result.get('display') or {}).get('id')
    if not sys_id:
        return ''
    url = page_browse_url(sys_id, result, meta_mgr, result.get('snippet', ''))
    if result.get('edition'):
        # A scholarly transcription leads this result: open that edition, its match mapped
        # from the search (editions plan section 3.4).
        url = editions_browse_url(result, meta_mgr) or url
    return url


def page_browse_url(sys_id, result, meta_mgr, snippet: str = '') -> str:
    """``/browse`` for the page ``result`` matched in manuscript ``sys_id``: its fl_id, volume
    and page (``result_page_ids``), and the phrase ``*marked*`` in ``snippet``, so the browse
    page's version chooser defaults to whichever source actually contains it. Shared by the
    Search cards and the Parallels cards; with no page known it is the bare manuscript."""
    fl_id, ie_id, p_num = result_page_ids(result, meta_mgr)
    url = f'/browse?sys_id={sys_id}'
    if fl_id:
        url += f'&fl_id={fl_id}'
    if ie_id:
        url += f'&volume_ie={ie_id}'
    if p_num:
        url += f'&page={p_num}'
    return url + _browse_match_params(result, snippet)


def keep_results_trail(search_state, results) -> None:
    """Keep the list the page shows for the bar Browse shows to its other results
    (web/components/results_trail.py): once for each list (a filter makes a new one), its code
    on ``search_state`` for the cards' Browse links."""
    if search_state.trail_results is results:
        return
    search_state.trail_results = results
    search_state.trail_token, search_state.trail_size = None, 0
    if not results:
        return
    from web.safe_storage import get_persisted_session_uuid
    items = []
    for res in results[:TRAIL_MAX_ITEMS]:
        url = result_browse_url(res, state.meta_mgr)
        if not url:
            break  # the list stops at a result Browse cannot open: next / previous never skip one
        display = res.get('display') or {}
        items.append(TrailItem(url=url, shelfmark=display.get('shelfmark', '') or '',
                               text=short_text(res.get('snippet', '')), title=short_title(display.get('title'))))
    token = keep_trail(items, owner=get_persisted_session_uuid(),
                       more=bool(search_state.result_count_capped) or len(items) < len(results))
    if token:
        search_state.trail_token, search_state.trail_size = token, len(items)


def quick_view_trail_params(search_state, results, index, result) -> str:
    """The part Quick View's Browse address gains to show the bar to the search's other results,
    as the card's Browse link does (keep_results_trail): the result's place in the list the bar
    was kept for. Quick View may still hold an older list (or this result alone): then its place
    is found in the kept one; a result not in it shows no bar. ``trail_first``: the place of the first
    of them in a host's longer list."""
    kept, token = getattr(search_state, 'trail_results', None), getattr(search_state, 'trail_token', None)
    if not token or not kept:       # no list kept (a host without the bar)
        return ''
    if results is not kept or not 0 <= index < len(kept) or kept[index] is not result:
        index = next((i for i, other in enumerate(kept) if other is result), -1)
    if not 0 <= index < search_state.trail_size:
        return ''
    return trail_params(token, getattr(search_state, 'trail_first', 0) + index)


def _snippet_match_phrase(snippet: str) -> str:
    """The first ``*...*``-marked matched phrase in a search ``snippet``,
    whitespace-collapsed, for the ``/browse?highlight=`` deep-link param.

    Lets the browse page's version chooser prefer whichever source (PGP/FGP
    edition, or V0.8) actually CONTAINS what the user searched for, instead of
    silently defaulting to a transcription that never mentions it.
    Empty when the snippet carries no match markers.
    """
    if not snippet or '*' not in snippet:
        return ''
    m = _SNIPPET_MATCH_RE.search(snippet)
    if not m:
        return ''
    # A match spanning a line break carries the UI's line-break sentinel
    # (SearchEngine.highlight renders '\n' as ' \u2016 ' for the results table).
    # Source texts have no such character, so leaving it in guarantees the
    # `must_contain` lookup misses -- on exactly the multi-line hits that most
    # need it. Restore it to a plain space.
    phrase = m.group(1).replace('\u2016', ' ')
    return re.sub(r'\s+', ' ', phrase).strip()



def _hit_scope_phrase(snippet, adv_state, page):
    """The snippet's matched phrase, but only on the page the hit belongs to.

    Advanced View's Next/Previous re-renders the SAME search result, so ``snippet``
    still describes the original hit page. Passing its phrase on every folio let a
    whole-document source containing the old hit become the default on an unrelated
    one. The first page rendered for a result claims the
    scope; any other page gets None.
    """
    phrase = _snippet_match_phrase(snippet)
    if not phrase or page is None:
        return None
    current = (getattr(page, 'sys_id', None),
               getattr(adv_state, 'volume_ie', None),
               getattr(page, 'p_num', None))
    if getattr(adv_state, 'hit_scope', None) is None:
        adv_state.hit_scope = current
        return phrase
    return phrase if adv_state.hit_scope == current else None


def _hit_scope_version(result, adv_state, page):
    """The scholarly transcription leading *result* (its edition's version), on the page the
    hit belongs to only -- the same scope as _hit_scope_phrase: Next/Previous browse on as
    usual (editions plan section 3.4). A hit whose page could not be identified claims the
    page Quick View opens on, as Browse and the desktop's viewer do: the reader searched that
    edition and sees it, with the page the manuscript opens on, and the header says the page
    is not identified (_quick_view_result_label). Until 10.0.0 such a hit showed that page's
    automatic text, empty on many manuscripts, never the edition that matched."""
    version = (result.get('edition') or {}).get('version')
    if not version or page is None:
        return None
    current = (getattr(page, 'sys_id', None),
               getattr(adv_state, 'volume_ie', None),
               getattr(page, 'p_num', None))
    if getattr(adv_state, 'hit_scope', None) is None:
        adv_state.hit_scope = current
    return version if adv_state.hit_scope == current else None


def _page_of_pages(p_num, total_pages) -> str:
    """'Page 2/4'; just 'Page 2' while the count is not known (0) -- never 'Page 1/0'."""
    return f"{tr('Page')} {p_num}/{total_pages}" if total_pages else f"{tr('Page')} {p_num}"


def _quick_view_result_label(idx: int, total: int, result) -> str:
    """Quick View's header: "Result 3 / 50", and "Page not identified" for a scholarly
    transcription's hit whose page could not be named (the dialog then browses the
    manuscript as usual)."""
    label = f"{tr('Result')} {idx + 1} / {total}"
    return f"{label} · {tr('Page not identified')}" if page_not_identified(result) else label


def _quick_view_hit_key(result) -> tuple:
    display = (result.get('display') or {}) if isinstance(result, dict) else {}
    return (display.get('id'), display.get('img'), result.get('raw_header') if isinstance(result, dict) else None,
            result.get('snippet') if isinstance(result, dict) else None)


def _quick_view_hit_index(results, hit):
    """Where ``hit`` stands in ``results``: the same row, else the first with its manuscript, page,
    header and snippet (a redraw may hand over copies); None when it is not there."""
    for i, row in enumerate(results):
        if row is hit:
            return i
    key = _quick_view_hit_key(hit)
    for i, row in enumerate(results):
        if _quick_view_hit_key(row) == key:
            return i
    return None


def source_chip_text(sources, shown) -> str:
    """Quick View's source chip while the chooser beside it names *shown*: every version the search
    found the hit in, or the others where *shown* is one of them; '' with no other to name (the
    same name twice read as a doubled label, owner's UAT, 2026-12-22)."""
    now = (shown or '').strip().casefold()
    others = [s for s in sources if s.casefold() != now]
    return f"{tr('Source:') if len(others) == len(sources) else tr('Also found in:')} {', '.join(others)}" if others else ''


def _source_chip_follows(chip, label, chooser_box, sources) -> None:
    """The chip follows the chooser's name as the reader or its default changes it. No chooser
    (none drawn, or no chip): nothing to follow, the chip stays."""
    if chip is None or chooser_box is None:
        return
    chooser = next((e for e in chooser_box.descendants() if e.props.get('data-testid') == 'version-chooser'), None)
    if chooser is None:
        return
    lang_text = {}

    def text(shown):
        return lang_text.setdefault(shown, source_chip_text(sources, shown))
    label.bind_text_from(chooser, 'text', backward=text)
    chip.bind_visibility_from(chooser, 'text', backward=lambda shown: bool(text(shown)))


def _quick_view_text_is_rtl(version_info, text) -> bool:
    """Is the text Quick View shows right-to-left? Every transcription is; a translation
    (``is_translation`` in the chooser's ``version_info``) only when it holds Hebrew or Arabic
    letters -- an English one, which a search hit now opens on (translations plan), reads left
    to right, as Browse shows it."""
    from shared.search_box_input import has_hebrew_or_arabic_letter
    if not (version_info or {}).get('is_translation'):
        return True
    return has_hebrew_or_arabic_letter(text or '')


def _quick_view_has_reading_view(sys_id, page, current_text) -> bool:
    """Whether Quick View offers its version chooser, Edit, Comment and Joins for ``page``.

    As Browse (``web.pages.browse_state.page_has_reading_view``): a page without an automatic transcription gets
    them too, its automatic text taken as empty, so an FGP or PGP edition of the page shows with the chooser;
    a synthetic catalogue-only record does not. ``current_text`` is the result's own text
    when the page could not be fetched (``page`` is None), as before.
    """
    return bool(sys_id) and (bool(current_text) or page_has_reading_view(page))


# ---------------------------------------------------------------------------
# Quick View full screen: the whole window, and the browser's own full screen
# ---------------------------------------------------------------------------

#: The card's class while Quick View is in full screen. The server lays the dialog out; the class
#: tells the browser's click handler (``_QUICK_VIEW_FULLSCREEN_JS``) which way a click goes.
QUICK_VIEW_FULLSCREEN_CLASS = 'qv-fullscreen'
#: The content's width cap, dropped in full screen so the panels take the whole window.
_QUICK_VIEW_CONTENT_CAP = 'max-w-6xl'
_QUICK_VIEW_FULLSCREEN_WINDOW = '__gsQuickViewFullscreen'

#: The header's Full screen button's click, in the browser: as Fragment Puzzle's full screen
#: (web/pages/puzzle.py, toggleFullscreen), the browser's own full screen is asked for where it is
#: allowed -- within the click, which the browser requires -- and left with Quick View's. Leaving
#: it otherwise (Esc) presses that button (Exit Fullscreen by then), so the layout follows. Where it
#: is refused, the layout alone. Full screen has no Exit of its own: one beside the header's read
#: as two (owner's UAT, 2026-12-22).
_QUICK_VIEW_FULLSCREEN_JS = r'''() => {
  const card = document.getElementById('__QV_ROOT__');
  const slot = '__QV_FS_WINDOW__';
  const state = window[slot] || (window[slot] = {asked: false, onChange: null});
  const leaving = !!card && card.classList.contains('__QV_FS_CLASS__');
  try {
    if (!leaving) {
      if (!state.onChange) {
        state.onChange = () => {
          if (!document.fullscreenElement && state.asked) {
            state.asked = false;
            // The header's button, Exit Fullscreen while it is on (drawn while a result loads too).
            const exit = document.querySelector('[__QV_KEY_ATTR__="fullscreen"]');
            if (exit) exit.click();
          }
        };
        document.addEventListener('fullscreenchange', state.onChange);
      }
      if (!document.fullscreenElement && document.documentElement.requestFullscreen) {
        document.documentElement.requestFullscreen().then(() => { state.asked = true; }).catch(() => {});
      }
    } else if (state.asked) {
      state.asked = false;
      if (document.fullscreenElement) document.exitFullscreen().catch(() => {});
    }
  } catch (e) { /* the window-filling layout works without it */ }
}'''

#: The dialog's ``hide``: Quick View closed in full screen leaves the browser's full screen too.
_QUICK_VIEW_FULLSCREEN_OFF_JS = r'''() => {
  const state = window['__QV_FS_WINDOW__'];
  if (!state) return;
  if (state.onChange) document.removeEventListener('fullscreenchange', state.onChange);
  window['__QV_FS_WINDOW__'] = null;
  try {
    if (state.asked && document.fullscreenElement) document.exitFullscreen().catch(() => {});
  } catch (e) { /* nothing to leave */ }
}'''.replace('__QV_FS_WINDOW__', _QUICK_VIEW_FULLSCREEN_WINDOW)


def _quick_view_fullscreen_js(root_id: str) -> str:
    """The Full screen button's click handler for the card ``root_id`` (its html id)."""
    return (_QUICK_VIEW_FULLSCREEN_JS.replace('__QV_ROOT__', root_id)
            .replace('__QV_FS_WINDOW__', _QUICK_VIEW_FULLSCREEN_WINDOW)
            .replace('__QV_FS_CLASS__', QUICK_VIEW_FULLSCREEN_CLASS)
            .replace('__QV_KEY_ATTR__', QUICK_VIEW_KEY_ATTR))


# ---------------------------------------------------------------------------
# Quick View image: the one Browse shows first
# ---------------------------------------------------------------------------

#: How long Quick View waits for the manuscript's library images before it shows the
#: NLI image; a later answer that changes the image swaps it in.
QUICK_VIEW_EXTERNAL_WAIT_S = 2.5
#: How long a result is on screen before the next one's library images are read ahead (the reader
#: pressing on quickly fetches nothing ahead), and how many such reads run at once in the process.
QUICK_VIEW_PREFETCH_DWELL_S = 0.4
QUICK_VIEW_PREFETCH_LIMIT = 4
#: How long the previous result may stay on screen under the new header before the loading sign
#: replaces it (an answer from memory comes sooner, and then nothing flickers).
QUICK_VIEW_LOADING_SIGN_S = 0.15
#: Marks Quick View's loading sign (data-qv-loading).
QUICK_VIEW_LOADING_ATTR = 'data-qv-loading'
#: The read-aheads running now, in all dialogs: each counted until its thread has finished.
_quick_view_prefetches = 0
_quick_view_prefetch_lock = threading.Lock()
#: Library-image reads a Quick View keeps once finished (the current manuscript, the one read
#: ahead, the last one); reads still running are all kept, so none is started twice.
QUICK_VIEW_DONE_READS_KEPT = 3
#: How often an open Quick View looks for the search's redrawn result list (Next enabled once
#: more results came in after the only one).
QUICK_VIEW_LIST_WATCH_S = 1.0
#: Back to Quick View from Browse's results bar (``?qv=<place>:<sys_id>``,
#: web/components/results_trail.py): how often the search page looks for the result in its list,
#: and for how long at most (the search may run again first).
QUICK_VIEW_RETURN_POLL_S = 0.25
QUICK_VIEW_RETURN_WAIT_S = 120.0
_QUICK_VIEW_RETURN_RE = re.compile(r'(\d{1,6}):(\d{6,30})(?::([fp]\d{1,15}))?')
#: The address without ``qv`` once it has been used: a reload does not open Quick View again,
#: nor does the way back the search page keeps for Browse (results_trail.SEARCH_PAGE_JS).
_QUICK_VIEW_RETURN_DROP_JS = ('(() => { try { const u = new URL(location.href);'
                              f" if (u.searchParams.has('{TRAIL_QUICK_VIEW_PARAM}')) {{"
                              f" u.searchParams.delete('{TRAIL_QUICK_VIEW_PARAM}');"
                              " history.replaceState(history.state, '', u.pathname + u.search + u.hash); }"
                              ' } catch (err) {} })()')


def _quick_view_retrieve(future):
    """A read's failure, retrieved: it is only a missed read, already logged where awaited."""
    if not future.cancelled():
        future.exception()


def _quick_view_prefetch(sys_id: str):
    """Read ``sys_id``'s library images ahead, in a thread, unless QUICK_VIEW_PREFETCH_LIMIT are
    running: the task, or None. The count falls when the thread ends (or when it is cancelled before
    it started), never when a caller stops waiting: a running thread cannot be cancelled
    (web/bounded_io.py)."""
    global _quick_view_prefetches
    with _quick_view_prefetch_lock:
        if _quick_view_prefetches >= QUICK_VIEW_PREFETCH_LIMIT:
            return None
        _quick_view_prefetches += 1
    released = []

    def _release():
        global _quick_view_prefetches
        with _quick_view_prefetch_lock:
            if not released:
                released.append(True)
                _quick_view_prefetches -= 1

    def _work():
        try:
            return quick_view_external_images(sys_id)
        finally:
            _release()

    try:
        work = run.thread_pool.submit(_work)
    except RuntimeError:        # the executor is shutting down
        _release()
        return None
    work.add_done_callback(lambda w: _release() if w.cancelled() else None)   # never ran
    future = asyncio.wrap_future(work)
    future.add_done_callback(_quick_view_retrieve)
    return future


def _quick_view_usable_read(task) -> bool:
    """A library-image read still running, or finished with an answer: not failed, cancelled or
    empty (``run.io_bound`` gives None when the app stops)."""
    if task is None:
        return False
    if not task.done():
        return True
    return not task.cancelled() and task.exception() is None and bool(task.result())


def _quick_view_keep_read(tasks: dict, sys_id: str, task) -> None:
    """Keep ``task`` as ``sys_id``'s read in ``tasks``, as the latest: every read still running (so
    none is started twice), and of the finished ones the last QUICK_VIEW_DONE_READS_KEPT."""
    tasks.pop(sys_id, None)
    tasks[sys_id] = task
    done = [key for key, kept in tasks.items() if kept.done()]
    for key in done[:-QUICK_VIEW_DONE_READS_KEPT]:
        tasks.pop(key)
#: The credit under an NLI image in Quick View (non-empty: switchImageCredit() skips a falsy value).
QUICK_VIEW_NLI_CREDIT = 'הספרייה הלאומית / National Library of Israel'


def quick_view_external_images(sys_id: str) -> dict:
    """The manuscript's library images for Quick View, tagged with ``sys_id``. BLOCKING:
    ``resolve_external_images`` may fetch from the libraries; call it off the loop."""
    from web.components.image_resolution import resolve_external_images
    ext = dict(resolve_external_images(sys_id) or {})
    ext['sys_id'] = sys_id
    try:
        cached = (state.meta_mgr.nli_cache.get(sys_id, {}) if state.meta_mgr else {}) or {}
    except Exception:
        cached = {}
    ext['attribution'] = cached.get('attribution', '') or ''
    # What the credits are made of (quick_view_credits, on the page's own thread: its language)
    ext['credit_entry'] = {
        'images_ext': cached.get('images_ext') or ext.get('cambridge_images') or [],
        'external_provider': cached.get('external_provider') or ext.get('external_provider') or '',
        'attribution': cached.get('attribution', '') or '',
        'attribution_nli': cached.get('attribution_nli', '') or '',
        'marc': {'attribution': (cached.get('marc') or {}).get('attribution', '') or ''},
    }
    return ext


def quick_view_credits(ext: dict, library_code: str) -> tuple:
    """(the credit under the library's own image, under NLI's) for Quick View, by the rule both apps keep
    (shared/metadata_manager.py): Cambridge's and JTS's own images their library alone (a
    JTS manifest has no credit: its label, the shelfmark, stood there), NLI's the catalogue's credit (the
    library and Ktiv). The NLI one is '' while unknown."""
    ext = ext or {}
    entry = ext.get('credit_entry') or {'attribution': ext.get('attribution', '') or ''}
    own = own_server_image_credit(entry, library_code=library_code or '', lang=get_language())
    return own or entry.get('attribution', '') or '', nli_image_credit(entry)


def _quick_view_browse_page(service, sys_id, **navigation):
    """Load the page and its local library links off the UI thread."""
    page = service.get_browse_page(sys_id, **navigation)
    if page is None:
        return None
    if page.library_code == 'Katz':
        from shared.nli_crossref_service import katz_component_links, katz_viewer_url
        page.library_viewer_url = katz_viewer_url(page.sys_id)
        page.katz_component_links = katz_component_links(page.sys_id)
    elif page.is_oxford:
        from shared.nli_crossref_service import get_nli_crossref_service
        svc = get_nli_crossref_service(thread_safe=True)
        page.bodleian_links = bodleian_links_for_page(
            page, getattr(state.meta_mgr, 'codico_mgr', None), svc.get_folio_images(page.sys_id) if svc.is_available() else [],
        )
    return page


def _quick_view_library_links(page):
    if not page:
        return
    if page.library_code == 'Katz':
        links = page.katz_component_links or ([page.library_viewer_url] if page.library_viewer_url else [])
        for link in links:
            ui.link(tr(link['label']), link['url'], new_tab=True).classes('text-xs').style('color: #9ecbff;')
    elif page.is_oxford:
        render_bodleian_links(page.bodleian_links)


def quick_view_image(sys_id, page_idx, *, page=None, fl_id=None, is_oxford=False, shelfmark='',
                     volume_suffix=1, external=None) -> dict:
    """Quick View's image, chosen as Browse chooses it (``resolve_image_url``): an aligned
    Cambridge image, or Manchester / JTS / Oxford, before NLI.

    Quick View used to build the NLI URL itself, so T-S 12.782 opened on NLI's image
    in Quick View and on Cambridge's in Browse. ``external``: from
    :func:`quick_view_external_images`, used only for the same ``sys_id``; ``page``: the
    BrowsePage, for its volumes and page count. Returns ``resolve_image_url``'s dict.
    """
    from web.components.image_resolution import resolve_image_url
    if is_synthetic_sys_id(sys_id or ''):
        # A catalogue-only record keeps Quick View's metadata-only view: Browse
        # pages through its library images, Quick View could show only the first.
        return {'img_url': '', 'has_image': False, 'active_source': 'nli'}
    ext = external if external and external.get('sys_id') == sys_id else {}
    alignment = ext.get('cambridge_alignment')
    if alignment is None and page is not None:
        alignment = page.cambridge_alignment
    return resolve_image_url(
        sys_id=sys_id or '',
        p_num=page_idx + 1,
        fl_id=fl_id,
        catalogue_folios=(page.folio_images or ext.get('folio_images') or []) if getattr(page, 'metadata_only', False) else None,
        is_oxford=is_oxford,
        oxford_image_url=page.bodleian_links.get('current', '') if page and page.is_oxford else None,
        shelfmark=shelfmark or '',
        volume_suffix=volume_suffix or 1,
        cambridge_images=ext.get('cambridge_images') or (page.cambridge_images if page else None),
        external_provider=ext.get('external_provider') or (page.external_provider if page else ''),
        cambridge_alignment=alignment,
        volumes=page.volumes if page else None,
        total_pages=page.total_pages if page else 0,
    )


def _quick_view_image_inputs(result, page, p_num, fl_id=None):
    """What :func:`quick_view_image` takes for ``result`` on its page ``p_num`` (``page``: that
    BrowsePage, or None; ``fl_id``: the page's), as Quick View draws it and reads it ahead:
    ``(page_idx, keyword arguments, the volume's IE id)``."""
    display = result.get('display') or {}
    sys_id = display.get('id', '')
    shelfmark = display.get('shelfmark', 'Unknown')
    library_code = display.get('library_code', '')
    ie_id = None
    if 'raw_header' in result and state.meta_mgr:
        try:
            parsed = state.meta_mgr.parse_full_id_components(result['raw_header'])
            if not fl_id and not getattr(page, 'metadata_only', False):
                fl_id = parsed.get('fl_id')
            ie_id = parsed.get('ie_id')
        except Exception:
            pass  # an unparsable header: the page's own identity
    # A search hit may still carry an older catalogue label. Use the
    # browsed page's identity for both the image and its error handler.
    is_oxford = page.is_oxford if page else is_oxford_manuscript(shelfmark, library_code)
    # The volume suffix of a multi-IE manuscript: the page's, else (a page that could not be read) the result's. A
    # result without a header (the catalogue's) names none, and its pages go on from one volume to the next.
    vol_suffix = 1
    if getattr(page, 'volume_ie', None):
        ie_id, vol_suffix = page.volume_ie, page.volume_suffix or 1
    elif ie_id and sys_id:
        from genizah_core import get_volumes_for_sys_id
        for vol in get_volumes_for_sys_id(sys_id) or []:
            if vol['ie_id'] == ie_id:
                vol_suffix = vol['suffix']
                break
    return (max(0, p_num - 1),
            dict(page=page, fl_id=fl_id, is_oxford=is_oxford, shelfmark=shelfmark, volume_suffix=vol_suffix),
            ie_id)


def _quick_view_thumb_url(img_url: str) -> str:
    """The 400-px image Quick View draws first (initProgressiveImages loads the full one after)."""
    # Every library proxy takes width= (web/api.py) but the Bodleian's: its files come as they
    # are, so a second address for the same file would only load it twice.
    if img_url.startswith('/api/') and not img_url.startswith('/api/bodleian_image/'):
        return f"{img_url}{'&' if '?' in img_url else '?'}width=400"
    return img_url


def _quick_view_preload_js(url: str) -> str:
    """Asks the browser for ``url`` now, into its cache (an image proxy's good answer is kept a
    week, a provisional one not: web/api.py)."""
    return f'(new Image()).src = {json.dumps(url)};'


def quick_view_img_html(img_url: str, sys_id: str, page_idx: int, *, is_oxford: bool,
                        credit_falls_back_to_nli: bool = False, rotation: int = 0, nli_fl=None, page=None,
                        volume_suffix=None) -> str:
    """Quick View's ``<img>``: a 400-px image first, the full one from ``data-full-src``
    (initProgressiveImages), and handleImageError's NLI fallback on error.

    ``credit_falls_back_to_nli``: a library's image (Cambridge, ...) whose credit must turn
    to NLI's when the viewer falls back to NLI (manuscript_viewer.js ``data-credit-fallback``).

    ``rotation``: the angle the image is drawn at (the viewer adopts it on init), so an image
    swapped in under a turned rotation slider stays turned.
    """
    safe_img_url = html.escape(img_url, quote=True)
    safe_sys_id = (sys_id or '').replace("'", "\\'").replace('"', '\\"')
    thumb = html.escape(_quick_view_thumb_url(img_url), quote=True)
    fallback = ' data-credit-fallback="nli"' if credit_falls_back_to_nli else ''
    if is_oxford and page and page.is_oxford:
        direct = page.bodleian_links.get('current', '')
        is_oxford = bool(direct)
        fallback += f' data-oxford-direct="{html.escape(direct, quote=True)}"'
        # Not the locator's FL id (page.fl_id): NLI renumbered its ids, and /api/nli_image/<it>
        # is dead. Without data-nli-fl, handleImageError asks NLI by place.
    # The page's own volume (_quick_view_image_inputs): the fallbacks ask NLI for the image at its place in that
    # volume's list.
    fallback += f' data-volume-suffix="{int(volume_suffix or getattr(page, "volume_suffix", None) or 1)}"'
    if nli_fl:
        fallback += f' data-nli-fl="{html.escape(str(nli_fl).removeprefix("FL"), quote=True)}"'
    # what handleImageError says when no source's image loads, in the reader's language
    fallback += ' ' + failure_label_attrs()
    fallback += ' ' + image_scale.image_attr(page if getattr(page, 'p_num', None) else None)
    return (
        f'<img src="{thumb}" data-full-src="{safe_img_url}" class="adv-zoomable-image"{fallback}'
        f' style="transform: translate(0px, 0px) rotate({clamp_rotation(rotation)}deg) scale(1); cursor: grab; max-height: 100%;"'
        ' draggable="false" onload="if(window.advViewer) window.advViewer.init()"'
        f''' onerror="handleImageError(this, '{safe_sys_id}', {int(page_idx)}, {'true' if is_oxford else 'false'}, 'advViewer')"/>'''
    )


# ---------------------------------------------------------------------------
# Quick View text -> HTML (escaped by construction)
# ---------------------------------------------------------------------------

def _apply_highlight_marks(text: str, terms: list, pattern: str | None = None,
                           snippet: str | None = None, crossing: bool = False) -> str:
    """Quick View text as HTML: escaped, search hits marked, newlines as <br>.

    The result goes to ``ui.html(..., sanitize=False)``, so the only markup in it
    is what this function writes itself. Transcription notation such as
    ``<upside down>`` or ``al-Ṣa<y>dalānī`` stays visible text.

    The hits are the matches of the search's own *pattern* (the result's
    ``highlight_pattern``), as the desktop marks them; without a pattern, or where it
    finds nothing on this text, the *terms* (the snippet's ``*...*`` stretches), each
    word by word across any whitespace: a snippet shows a line break inside a hit as
    ``‖``, so a hit over a line break, looked for literally, was never marked
    (web/hit_marks.py). Matched on the RAW text, all at once, longest first, so
    nothing matches inside markup and marks never nest. A mark that crosses a line
    break is closed and reopened on each line, so every row of the line-numbered grid
    (render_line_numbered_html) has balanced tags. Marks are ``highlight-match``
    (common.css: readable in light AND dark).

    The pattern matches more than the hit (inside a longer word, off the line a position
    search asked for), so the hit itself is found by the result's *snippet*, the words
    around it (shared/snippet_hit.py): it is marked too -- a hit that runs on to the next
    page (*crossing*, the row's ``cross_page``), as far as this page goes -- and the scroll
    goes to it (web/first_hit.py's anchor). Not on another version's text, whose words differ.
    Pure function: no ui.* calls (it runs from version_selector's deferred path).
    """
    if not text:
        return ''
    hit = snippet_hit_span(text, snippet, crossing)
    spans = with_pointed(text, pattern_spans(text, pattern) or phrase_spans(text, terms or []), terms)
    marked = marked_html(text, merge_spans([*spans, hit] if hit else spans), 'mark', 'highlight-match')
    if hit:
        marked = place_hit_anchor(marked, hit[0])
    return marked.replace('\n', '<br>')


def _reveal_first_match(element, text_html) -> None:
    """Scroll Quick View's text so its first match (``_apply_highlight_marks``'s first mark) is
    in sight, once *element*, which holds the text, is drawn (web/first_hit.py). Nothing is
    sent for a text without a match."""
    if text_html and 'class="highlight-match"' in text_html:
        element.client.run_javascript(reveal_first_hit_js(element.id))


def _fgp_text_for_display(text) -> str:
    """Decode the HTML entities FGP sidecar text stores ('&deg;' and a few others).

    Quick View used to hand FGP text to the browser unescaped, which decoded
    them; now that the text is escaped, decode them ONCE here so '&deg;' keeps
    showing as a degree sign. Since GS-60 `shared.fgp_service` decodes FGP text
    for every surface when it reads a row, so for sidecar text this is a no-op
    kept as a guard; the desktop no longer renders FGP text as Qt HTML (GS-275).
    It uses the service's own rule, one layer: a bare `html.unescape` also read
    the semicolon-less `&deg&` of row 26994, which no other surface does.
    """
    return decode_stored_entities(text, layers=1) if text else ''

# ---------------------------------------------------------------------------
# Bidi isolation (Finding #15)
# ---------------------------------------------------------------------------
# Shelfmarks ("T-S NS 192.21") and mixed Hebrew/Latin titles must be bidi-
# isolated so their Latin letters / digits don't reorder against the
# surrounding RTL UI. We render them as a <bdi> element (which carries an
# implicit unicode-bidi: isolate + dir=auto), and ALSO set dir="auto" +
# unicode-bidi: isolate explicitly so the contract is visible to tests and
# robust across browsers. Text is HTML-escaped because it is user/corpus data.
_BIDI_ISOLATE_STYLE = "unicode-bidi: isolate;"


def _isolated_label(text, *, classes='', style='', as_written=False):
    """Render `text` as a bidi-isolated <bdi> via ui.html (text is escaped).

    *as_written* (a shelfmark): marked ``translate="no"``, so a browser translating the page
    leaves it alone (web/verbatim.py); a title stays translatable.

    Returns the created ui.html element so callers can chain .tooltip()/.style().
    """
    safe = html.escape(str(text if text is not None else ''))
    extra = (style + ' ' if style else '') + _BIDI_ISOLATE_STYLE
    no_translate = f' {VERBATIM_ATTR}' if as_written else ''
    el = ui.html(f'<bdi dir="auto"{no_translate}>{safe}</bdi>', sanitize=False)
    if classes:
        el.classes(classes)
    el.style(extra)
    return el


# ---------------------------------------------------------------------------
# Standalone helpers (zero closure dependencies)
# ---------------------------------------------------------------------------

async def copy_result_text(text):
    """Copy text to the clipboard exactly; the toast reports the browser's answer.

    Async: the button lambdas return this coroutine and NiceGUI awaits it.
    """
    await copy_text_to_clipboard(text)

def show_add_to_list_dialog(result):
    from web.components import show_add_to_list_dialog as show_dialog
    display = result.get('display', {})
    sys_id = display.get('id')
    if not sys_id:
        ui.notify(tr('Cannot add: missing system ID'), type='warning')
        return
    if not state.lists_mgr:
        ui.notify(tr('Lists manager not available'), type='warning')
        return
    shelfmark = display.get('shelfmark', 'Unknown')
    show_dialog(
        sys_id=sys_id,
        shelfmark=shelfmark,
        lists_mgr=state.lists_mgr,
        note_default='',  # Empty by default
        fl_id=None
    )



# ---------------------------------------------------------------------------
# Core rendering functions (take search_state + refs as parameters)
# ---------------------------------------------------------------------------

def _set_expansion_aria(search_state, index, expanded):
    """Reflect accordion open/closed state on the clickable toggle (#26).

    The toggle element carries role=button + aria-expanded; keep that in sync
    so screen-reader users hear "expanded"/"collapsed".
    """
    toggle_refs = getattr(search_state, 'expansion_toggle_refs', {})
    el = toggle_refs.get(index)
    if el is not None and not getattr(el, 'is_deleted', False):
        el.props(f'aria-expanded={"true" if expanded else "false"}')


def toggle_expansion(search_state, refs, index):
    """Toggle inline accordion expansion for a result card.

    #25: visibility is driven through NiceGUI state (set_visibility) instead of
    imperative inline display:none/block, and aria-expanded is kept in sync (#26).
    """
    def _mark_card(ref, expanded: bool):
        # `is-expanded` on the card: common.css hides the snippet while the
        # full text is open in its place.
        card = getattr(getattr(ref, 'parent_slot', None), 'parent', None)
        if card is not None and not card.is_deleted:
            if expanded:
                card.classes(add='is-expanded')
            else:
                card.classes(remove='is-expanded')

    if search_state.expanded_index == index:
        # Collapse current
        ref = search_state.expansion_refs.get(index)
        if ref and not ref.is_deleted:
            ref.set_visibility(False)
            _mark_card(ref, False)
        _set_expansion_aria(search_state, index, False)
        search_state.expanded_index = None
    else:
        # Collapse old if any
        if search_state.expanded_index is not None:
            old_ref = search_state.expansion_refs.get(search_state.expanded_index)
            if old_ref and not old_ref.is_deleted:
                old_ref.set_visibility(False)
                _mark_card(old_ref, False)
            _set_expansion_aria(search_state, search_state.expanded_index, False)
        # Expand new
        ref = search_state.expansion_refs.get(index)
        if ref and not ref.is_deleted:
            ref.set_visibility(True)
            _mark_card(ref, True)
        _set_expansion_aria(search_state, index, True)
        search_state.expanded_index = index
        # Trigger lazy text loading if registered for this card
        lazy_loaders = getattr(search_state, '_lazy_loaders', {})
        if index in lazy_loaders:
            async def _run_lazy(fn=lazy_loaders[index]):
                with refs.page_client:
                    await fn()
            # Cat-2: client context re-entry required - _run_lazy uses `with refs.page_client:`.
            asyncio.ensure_future(_run_lazy())


def render_results(search_state, refs, results, page=None, scroll_to_top=False, reset_expansion=True,
                   settled=False):
    """``settled``: the search's own list, drawn once it has ended (or restored with the page),
    which a way back to Quick View still waiting ends on (reopen_quick_view); never a redraw."""
    refs.results_container.clear()
    _clear_top_pager(refs)
    # Apply "all terms" post-filter if active
    if search_state._all_terms_filter and search_state.refinement_chain:
        common_uids = compute_all_terms_filter(search_state.refinement_chain)
        if common_uids is not None:
            results = [r for r in results if (r.get('uid') or r.get('display', {}).get('id')) in common_uids]
    search_state.displayed_results = results  # Track full filtered set for Advanced View navigation
    if settled:
        search_state.list_settled = getattr(search_state, 'search_generation', 0)
    # Sync per-session export payload with displayed (post-filter) results (singleton mirror removed).
    from web.export_state import update_search_export_results
    update_search_export_results(results)

    # Handle expansion state
    _was_expanded = None
    if reset_expansion:
        search_state.expanded_index = None
        search_state.expansion_refs = {}
    else:
        _was_expanded = search_state.expanded_index
        search_state.expansion_refs = {}
        search_state.expanded_index = None

    # Use provided page or keep stored page
    if page is not None:
        search_state.current_page = page
    # Clamp page to valid range
    total = len(results)
    total_pages = max(1, (total + refs.page_size - 1) // refs.page_size)
    if search_state.current_page >= total_pages:
        search_state.current_page = 0

    # Show loading spinner when search is running - prominent so user knows it's working
    if search_state.is_running:
        with refs.results_container:
            with ui.column().classes('w-full h-64 items-center justify-center'):
                ui.spinner('bars', size='xl', color='primary').classes('mb-4')
                ui.label(tr("Searching...")).classes('text-xl font-bold animate-pulse').style('color: var(--primary-600);')
        return

    if not results:
        # Nothing searched yet, a search that found nothing, every row filtered out, or a
        # search within results that found nothing (web/pages/search_empty_state.py).
        render_empty_state(search_state, refs)
        refs.update_search_within_btn()
        refs.update_refinement_strip()
        return

    # Calculate page slice
    page_idx = search_state.current_page
    start = page_idx * refs.page_size
    end = min(start + refs.page_size, total)
    page_results = results[start:end]
    # The bar Browse shows to this list's other results (web/components/results_trail.py).
    keep_results_trail(search_state, results)

    # The page numbers over the list: in the results bar, which stays under the header while the
    # list scrolls (web/pages/search.py `results-sticky`); nothing there while there is one page.
    top_pager = getattr(refs, 'top_pager', None)
    if total_pages > 1 and top_pager is not None:
        with top_pager:
            ui.label(f"{start + 1}-{end} {tr('of')} {total}{'+' if search_state.result_count_capped else ''}"
                     ).classes('text-sm').style('color: var(--text-muted);')
            def on_page_change_top(e, _ss=search_state, _r=refs):
                _ss.current_page = e.value - 1  # ui.pagination is 1-indexed
                render_results(_ss, _r, results, page=_ss.current_page, scroll_to_top=True)
            ui.pagination(1, total_pages, value=page_idx + 1,
                on_change=on_page_change_top).props('max-pages=7 boundary-numbers')
        top_pager.set_visibility(True)

    with refs.results_container:
        ui.run_javascript(TRAIL_SEARCH_PAGE_JS)

        # Render only this page of results. `density-compact` / `density-comfortable`
        # (common.css) is this visitor's row density, toggled live from the toolbar.
        _density = _safe_get('search_density', 'compact') or 'compact'
        with ui.column().classes(f'w-full gap-2 p-4 results-list density-{_density}') as _results_list:
            refs.results_list = _results_list
            for i, res in enumerate(page_results):
                create_result_card(search_state, refs, start + i, res)

        # Re-expand previously open card after enrichment rerender
        if not reset_expansion and _was_expanded is not None and _was_expanded in search_state.expansion_refs:
            toggle_expansion(search_state, refs, _was_expanded)

        # Pagination controls at bottom (always reserve space to prevent CLS)
        if total_pages > 1:
            with ui.row().classes('w-full justify-center items-center px-4 pb-2'):
                def on_page_change_bottom(e, _ss=search_state, _r=refs):
                    _ss.current_page = e.value - 1
                    render_results(_ss, _r, results, page=_ss.current_page, scroll_to_top=True)
                ui.pagination(1, total_pages, value=page_idx + 1,
                    on_change=on_page_change_bottom).props('max-pages=7 boundary-numbers')
        else:
            ui.element('div').classes('pagination-placeholder').style('height: 40px; visibility: hidden;')

        # The note under the search box: the same search in MiDRASH's search of full manuscripts
        # (web/components/midrash_link.py); not once Search within has narrowed it.
        midrash_link.search_note(getattr(refs, 'midrash_note', None),
                                 midrash_link.run_on_screen(search_state), where='search_results')

        # Collapsible excluded results section (domain-excluded)
        excluded = search_state.domain_excluded_results
        if excluded:
            with ui.expansion(
                text=f"{tr('Excluded Results')} ({len(excluded)})",
                icon='filter_alt',
                value=False  # collapsed by default
            ).classes('w-full').style(
                'border: 1px solid var(--accent-amber); border-radius: 8px; margin-top: 16px; overflow: hidden;'
            ).props('dense header-class="text-amber-8 text-subtitle1 text-weight-medium"'):
                # Show up to 50 excluded results with their reasons
                EXCLUDED_DISPLAY_LIMIT = 50
                for i, excl_item in enumerate(excluded[:EXCLUDED_DISPLAY_LIMIT]):
                    excl_result = excl_item['result']
                    excl_reason = excl_item.get('reason', '')
                    excl_display = excl_result.get('display', {})
                    excl_shelfmark = excl_display.get('shelfmark', 'Unknown')
                    excl_title = excl_display.get('title', '')
                    with ui.row().classes('w-full items-center gap-2 py-1 px-2 cursor-pointer').style(
                        'border-bottom: 1px solid var(--border-light); overflow: hidden; max-width: 100%;'
                    ).props('data-ux=result_quick_view').on('click', lambda r=excl_result, _ss=search_state, _r=refs: open_advanced_dialog(_ss, _r, None, r)):
                        _isolated_label(excl_shelfmark, classes='text-sm font-medium truncate shrink-0', as_written=True, style=(
                            'color: var(--text-secondary); max-width: 200px;'
                        ))
                        if excl_title:
                            title_short = (excl_title[:60] + '...') if len(excl_title) > 60 else excl_title
                            _isolated_label(title_short, classes='text-xs truncate', style=(
                                'color: var(--text-muted); min-width: 0; flex: 1 1 0;'
                            ))
                        ui.label(excl_reason).classes('text-xs px-2 py-0.5 rounded shrink-0').style(
                            'background: #fff3cd; color: #856404; white-space: nowrap;'
                        )
                if len(excluded) > EXCLUDED_DISPLAY_LIMIT:
                    ui.label(
                        f"... {tr('and')} {len(excluded) - EXCLUDED_DISPLAY_LIMIT} {tr('more')}"
                    ).classes('text-sm py-2 px-2').style('color: var(--text-muted);')

        # Collapsible word search excluded results section
        ws_excluded = search_state.word_search_excluded_results
        if ws_excluded:
            with ui.expansion(
                text=f"{tr('Excluded Results')} ({len(ws_excluded)})",
                icon='remove_circle_outline',
                value=False  # collapsed by default
            ).classes('w-full').style(
                'border: 1px solid var(--accent-amber); border-radius: 8px; margin-top: 8px; overflow: hidden;'
            ).props('dense header-class="text-amber-8 text-subtitle1 text-weight-medium"'):
                WS_EXCLUDED_LIMIT = 50
                for i, excl_item in enumerate(ws_excluded[:WS_EXCLUDED_LIMIT]):
                    excl_result = excl_item['result']
                    excl_display = excl_result.get('display', {})
                    excl_shelfmark = excl_display.get('shelfmark', 'Unknown')
                    excl_title = excl_display.get('title', '')
                    excl_sys_id = excl_display.get('id')
                    with ui.row().classes('w-full items-center gap-2 py-1 px-2').style(
                        'border-bottom: 1px solid var(--border-light); overflow: hidden; max-width: 100%;'
                    ):
                        # Restore button
                        def _restore_word_result(sid=excl_sys_id):
                            search_state.word_search_excluded_ids.discard(sid)
                            persist_value('word_search_excluded_ids', list(search_state.word_search_excluded_ids))
                            save_post_filters_with_run(search_state)
                            refs.apply_word_search_exclusions_and_render()
                        ui.button(icon='add_circle_outline', on_click=_restore_word_result).props(
                            f'flat round dense size=xs aria-label="{tr("Restore")}"'
                        ).style('color: var(--text-muted);').tooltip(tr('Restore'))
                        with ui.row().classes('items-center gap-2 flex-grow min-w-0 cursor-pointer').props('data-ux=result_quick_view').on(
                            'click', lambda r=excl_result, _ss=search_state, _r=refs: open_advanced_dialog(_ss, _r, None, r)
                        ):
                            _isolated_label(excl_shelfmark, classes='text-sm font-medium truncate shrink-0', as_written=True, style=(
                                'color: var(--text-secondary); max-width: 200px;'
                            ))
                            if excl_title:
                                title_short = (excl_title[:60] + '...') if len(excl_title) > 60 else excl_title
                                _isolated_label(title_short, classes='text-xs truncate', style=(
                                    'color: var(--text-muted); min-width: 0; flex: 1 1 0;'
                                ))
                if len(ws_excluded) > WS_EXCLUDED_LIMIT:
                    ui.label(
                        f"... {tr('and')} {len(ws_excluded) - WS_EXCLUDED_LIMIT} {tr('more')}"
                    ).classes('text-sm py-2 px-2').style('color: var(--text-muted);')
                # Clear all word search exclusions button
                with ui.row().classes('w-full justify-end py-2 px-2'):
                    def _clear_word_exclusions():
                        search_state.word_search_excluded_ids.clear()
                        persist_value('word_search_excluded_ids', [])
                        save_post_filters_with_run(search_state)
                        refs.apply_word_search_exclusions_and_render()
                    ui.button(tr('Clear All Exclusions'), icon='clear_all',
                              on_click=_clear_word_exclusions).props('flat dense no-caps size=sm')

        # Collapsible manuscript excluded results section
        ms_excluded = search_state.manuscript_excluded_results
        if ms_excluded:
            with ui.expansion(
                text=f"{tr('Excluded shelfmarks')} ({len(ms_excluded)})",
                icon='person_remove',
                value=False
            ).classes('w-full').style(
                'border: 1px solid var(--accent-red, #ef4444); border-radius: 8px; margin-top: 8px; overflow: hidden;'
            ).props('dense header-class="text-red-8 text-subtitle1 text-weight-medium"'):
                MS_EXCL_LIMIT = 50
                for i, excl_item in enumerate(ms_excluded[:MS_EXCL_LIMIT]):
                    excl_result = excl_item['result']
                    excl_reason = excl_item.get('reason', '')
                    excl_display = excl_result.get('display', {})
                    excl_shelfmark = excl_display.get('shelfmark', 'Unknown')
                    excl_title = excl_display.get('title', '')
                    with ui.row().classes('w-full items-center gap-2 py-1 px-2 cursor-pointer').style(
                        'border-bottom: 1px solid var(--border-light); overflow: hidden; max-width: 100%;'
                    ).props('data-ux=result_quick_view').on('click', lambda r=excl_result, _ss=search_state, _r=refs: open_advanced_dialog(_ss, _r, None, r)):
                        _isolated_label(excl_shelfmark, classes='text-sm font-medium truncate shrink-0', as_written=True, style=(
                            'color: var(--text-secondary); max-width: 200px;'
                        ))
                        if excl_title:
                            title_short = (excl_title[:60] + '...') if len(excl_title) > 60 else excl_title
                            _isolated_label(title_short, classes='text-xs truncate', style=(
                                'color: var(--text-muted); min-width: 0; flex: 1 1 0;'
                            ))
                        ui.label(excl_reason).classes('text-xs px-2 py-0.5 rounded shrink-0').style(
                            'background: var(--accent-red, #fecaca); color: var(--text-on-accent, #991b1b); white-space: nowrap;'
                        )
                if len(ms_excluded) > MS_EXCL_LIMIT:
                    ui.label(
                        f"... {tr('and')} {len(ms_excluded) - MS_EXCL_LIMIT} {tr('more')}"
                    ).classes('text-sm py-2 px-2').style('color: var(--text-muted);')

    # Update refinement UI after rendering results
    refs.update_search_within_btn()
    refs.update_refinement_strip()

    # After a change of page: the page scrolled back to the list's first result, the results bar
    # where it stays (under the header), if it was scrolled past it.
    if scroll_to_top:
        with refs.results_container:
            ui.run_javascript(SCROLL_TO_LIST_JS)



#: Scrolls the page back to where the results bar meets the header, if it is scrolled past there:
#: the list's first result shows under the bar. The bar heads its column, so the column's top is
#: where the bar stands unscrolled; the header's own bottom (0 while a phone hides it).
SCROLL_TO_LIST_JS = """(function () {
  var bar = document.querySelector('.results-sticky');
  if (!bar || !bar.parentElement) return;
  var head = document.querySelector('.q-header');
  var under = head ? Math.max(head.getBoundingClientRect().bottom, 0) : 0;
  var y = bar.parentElement.getBoundingClientRect().top + window.scrollY - under;
  if (window.scrollY > y) window.scrollTo({top: Math.max(y, 0)});
})();"""


def _clear_top_pager(refs):
    """Empty the page numbers over the list (a new search, its waiting, its empty state)."""
    top_pager = getattr(refs, 'top_pager', None)
    if top_pager is not None:
        top_pager.clear()
        top_pager.set_visibility(False)


def render_preview_results(search_state, refs, rows):
    """Show the rows found so far while the search is still running.

    *rows* are the start of the final list, in its order (the engine's preview
    contract; the page asks for them only when no filter could hide one), so
    card numbers and selections keep their meaning when the completed search
    renders the whole list. The export payload, filters and pagination are left
    to that render.
    """
    refs.results_container.clear()
    _clear_top_pager(refs)
    search_state.displayed_results = rows
    search_state.expanded_index = None
    search_state.expansion_refs = {}
    with refs.results_container:
        with ui.row().classes('w-full items-center gap-2 px-4 pt-3'):
            ui.spinner(size='sm', color='primary')
            ui.label(tr('Still searching. The first results:')).classes('text-sm').style(
                'color: var(--text-muted);')
        with ui.column().classes('w-full gap-2 p-4'):
            for i, res in enumerate(rows[:refs.page_size]):
                create_result_card(search_state, refs, i, res)


def catalogue_source_text(result) -> str:
    """Where a catalogue search's row found its words, in the reader's language: "FJMS Catalog ·
    Free Description · automatic translation", "PGP description", "Library catalogue title",
    and "Fuzzy" when it was found only through a near spelling. '' for
    any other row. The desktop's Source column says the same (shared/catalog_text_rows.py)."""
    from shared.catalog_text_rows import source_label
    return source_label(result, tr)


def _render_catalogue_source(result):
    """The source line under a catalogue search's snippet; nothing for any other row."""
    text = catalogue_source_text(result)
    if text:
        ui.label(text).classes('text-xs result-catalogue-source').style('color: var(--text-tertiary);')


def _render_matched_in(result):
    """A result found with the scholarly transcriptions (editions plan section 3.4): every text
    of its page that matched, each edition a link to it; and a hit whose page could not be named
    says so. Nothing for today's rows."""
    if page_not_identified(result):
        ui.label(tr('Page not identified')).classes('text-xs result-page-unknown').style(
            'color: var(--text-tertiary);')
    also_in = result.get('also_in') or []
    if also_in:
        # The same text found in other manuscripts, folded into this result
        # (shared/editions_search.py::fold_same_text).
        with ui.row().classes('items-center gap-1 text-xs flex-wrap result-also-in').style(
                'color: var(--text-tertiary);'):
            ui.label(f"{tr('Other parts of this document')}:")
            for i, other in enumerate(also_in):
                name = str(other.get('shelfmark') or '')
                if (not name or name == 'Unknown') and state.meta_mgr is not None:
                    try:
                        name = state.meta_mgr.get_meta_for_id(str(other.get('sys_id')))[0]
                    except Exception:
                        name = ''
                if not name or name == 'Unknown':
                    name = str(other.get('sys_id'))
                label = name + (',' if i < len(also_in) - 1 else '')
                ui.link(label, f"/browse?sys_id={quote(str(other.get('sys_id')))}").classes('result-member-link')
    if not matched_in(result):
        return
    with ui.row().classes('items-center gap-1 text-xs flex-wrap result-matched-in').style(
            'color: var(--text-tertiary);'):
        ui.label(f"{tr('Matched in')}:")
        members = matched_members(result)
        for i, member in enumerate(members):
            label = member_label(member) + (',' if i < len(members) - 1 else '')
            url = editions_browse_url(member, state.meta_mgr, result) if member.get('edition') else None
            if url:
                ui.link(label, url).classes('result-member-link')
            else:
                ui.label(label)


def _page_index(img) -> int:
    """The 0-based image index of a result's page number (``display['img']``): 0 when it is
    missing or not a number, so one odd row never stops the page's cards from rendering."""
    try:
        return max(0, int(img) - 1) if img else 0
    except (TypeError, ValueError):
        return 0


def create_result_card(search_state, refs, index, result):
    display = result.get('display', {})
    shelfmark = display.get('shelfmark', 'Unknown')
    title = display.get('title', '')
    snippet = result.get('snippet', '')
    library_code = display.get('library_code', '')
    sys_id = display.get('id')

    # Truncate title for display
    title_short = (title[:60] + '...') if title and len(title) > 60 else title

    # `result-card` / `result-snippet` (common.css): the compact density is one
    # header line -- checkbox, shelfmark, badges, the title cut to the width, the
    # actions -- over a two-line snippet (three on a phone); the comfortable
    # density is the older card. The top row never wraps, so the checkbox stays
    # beside the badges instead of taking a line of its own.
    with ui.card().classes(
        'w-full p-4 cursor-pointer transition-all hover:shadow-md result-card'
    ).style('border-radius: 10px;') as card:
        with ui.row(wrap=False).classes('w-full items-start justify-between'):
            # Checkbox for selection
            with ui.column().classes('justify-center'):
                # By the result's identity, not its card number: the numbers count the
                # rows the filters leave. update_selection_ui also mirrors
                # the selection to the export payload.
                def toggle_card_selection(e, key=selection_key(result)):
                    if e.value:
                        search_state.selected_keys.add(key)
                    else:
                        search_state.selected_keys.discard(key)
                    refs.update_selection_ui()

                result_checkbox = ui.checkbox(
                    value=selection_key(result) in search_state.selected_keys,
                    on_change=toggle_card_selection
                ).props('dense')

            # Main content (clickable — toggles inline accordion).
            # M3 + #26: expose button semantics so keyboard + screen-reader users can
            # operate the accordion. role=button + tabindex make it focusable/activatable;
            # aria-expanded reflects state; aria-controls points at the expansion panel.
            # The expansion panel below uses the matching id (see _expand_panel_id).
            _expand_panel_id = f'result-expand-{index}'
            # `result-head`: on wide screens in the compact density this column
            # lays out as ONE line (badges, then the title cut to the width).
            _content_col = ui.column().classes('flex-grow min-w-0 gap-1 cursor-pointer result-head')
            _content_col.props(
                f'role=button tabindex=0 aria-expanded=false aria-controls="{_expand_panel_id}" '
                f'aria-label="{tr("Toggle full text and image")}"'
            )
            search_state.expansion_toggle_refs = getattr(search_state, 'expansion_toggle_refs', {})
            search_state.expansion_toggle_refs[index] = _content_col
            _content_col.on('click', lambda idx=index, _ss=search_state, _r=refs: toggle_expansion(_ss, _r, idx))
            # Enter / Space activate, matching native button behavior. keydown.space.prevent
            # stops the page from scrolling on Space. The `.self` modifier
            # gates the handler on the wrapper being the event TARGET, so
            # Enter/Space on a nested control (visual-similarity / title-swap button) does
            # NOT bubble up and toggle the card -- click is already shielded via click.stop
            # on those children, but keydown was not.
            _content_col.on('keydown.enter.self', lambda idx=index, _ss=search_state, _r=refs: toggle_expansion(_ss, _r, idx))
            _content_col.on('keydown.space.self.prevent', lambda idx=index, _ss=search_state, _r=refs: toggle_expansion(_ss, _r, idx))
            with _content_col:
                with ui.row().classes('items-center gap-2 flex-wrap result-badges').props('data-tour=result-badges'):
                    # Shelfmark first; the index chip
                    # goes last through CSS order (`result-index`).
                    _isolated_label(shelfmark, classes='font-bold break-all result-shelfmark', style='color: var(--primary-700);',
                                    as_written=True)
                    ui.label(f"#{index + 1}").classes('text-xs px-2 py-0.5 rounded shrink-0 result-index').style(
                        'background: var(--bg-tertiary); color: var(--text-muted);'
                    )
                    # Library badge (if available)
                    if library_code:
                        from genizah_core import get_library_display
                        full_name = get_library_display(library_code, short=False, lang=get_language())
                        search_badge_menus.library_badge(search_state, refs, library_code, full_name)
                    # PGP transcription indicator
                    if sys_id and sys_id in search_state.transcription_sys_ids:
                        search_badge_menus.pgp_badge(search_state, refs)
                    # Source-agnostic manual-transcription indicator (icon +
                    # tooltip). Additive; sits beside the PGP badge with a distinct
                    # (amber) hue. Shown when the mss has any readable manual
                    # transcription/translation (PGP text ∪ FGP).
                    if sys_id and sys_id in getattr(search_state, 'manual_transcription_sys_ids', set()):
                        search_badge_menus.scholarly_badge(search_state, refs, result.get('uid'))
                    # Domain indicator
                    if sys_id and search_state.result_domains:
                        domains_for_result = search_state.result_domains.get(sys_id, [])
                        if domains_for_result:
                            search_badge_menus.domain_badges(
                                search_state, refs, domains_for_result,
                                lambda name: domain_display_name(search_state, name), sys_id)
                    # Printed material indicator
                    if sys_id and sys_id in search_state.printed_ids:
                        from shared.fjms_service import PRINTED_LABEL_EN, PRINTED_LABEL_HE
                        search_badge_menus.printed_badge(
                            search_state, refs, PRINTED_LABEL_HE if get_language() == 'he' else PRINTED_LABEL_EN)
                    # Visual Similarity icon in badge row
                    _has_vs = sys_id and search_state.vs_availability.get(sys_id)
                    if _has_vs:
                        _vs_expanded_state = {'value': False, 'loaded': False}
                        # Define toggle function -- container will be set below
                        _vs_container_ref = [None]

                        async def _toggle_vs_partners(s_id=sys_id, exp=_vs_expanded_state, cref=_vs_container_ref):
                            container = cref[0]
                            if container is None:
                                return
                            exp['value'] = not exp['value']
                            if exp['value']:
                                container.classes(remove='hidden')
                                if not exp['loaded']:
                                    exp['loaded'] = True
                                    try:
                                        from shared.visual_similarity_service import get_vs_service
                                        _svc = get_vs_service(thread_safe=True)
                                        _top3 = await run.io_bound(_svc.get_suggestions, s_id, 3)
                                        with container:
                                            ui.label(tr('Visual similarity partners')).classes('text-xs font-semibold').style('color: #ef6c00;')
                                            for _p in _top3:
                                                _cb = state.meta_mgr.csv_bank if state.meta_mgr else None
                                                _p_meta = _cb.get(_p['alma_id']) if _cb else None
                                                _p_sm = _p_meta.get('shelfmark', _p['alma_id']) if _p_meta else _p['alma_id']
                                                with ui.row().classes('items-center gap-1'):
                                                    ui.badge(f'#{_p["rank"]}').props('color=deep-orange-1 text-color=deep-orange-9').classes('text-xs')
                                                    ui.link(_p_sm, f'/browse?sys_id={_p["alma_id"]}').classes('text-xs')
                                    except Exception:
                                        with container:  # Visual similarity lookup failed; continue
                                            ui.label(tr('Could not load visual similarity data. Try again later.')).classes('text-xs').style('color: var(--text-muted);')
                            else:
                                container.classes(add='hidden')

                        ui.button(icon='compare', on_click=_toggle_vs_partners).props(
                            f'flat dense round size=xs aria-label="{tr("Visual similarity partners")}"'
                        ).style('color: #ef6c00;').tooltip(tr('Visual similarity partners'))

                    # Page/image number chip after shelfmark for desktop parity.
                    # Source: display['img'] — same field desktop COL_IMG renders (genizah_app.py:16111).
                    # Just the number, no prefix, no separator char; falsy → render nothing.
                    # Chip styling IS allowed, but position stays after
                    # the shelfmark — must NOT be moved into the left-side colored-pill cluster.
                    # Theme-aware via existing CSS vars — adapts to light / parchment / dark modes.
                    # A descriptive tooltip is
                    # allowed; still no click handler and no link.
                    _img_num = display.get('img')
                    if _img_num:
                        ui.label(str(_img_num)).classes('text-xs px-2 py-0.5 rounded shrink-0').style(
                            'background: var(--bg-tertiary); color: var(--text-muted); '
                            'min-width: 2.4em; text-align: center;'
                        ).tooltip(tr('Image number'))

                # Partner container placed outside badge row, inside content column
                if _has_vs:
                    _vs_partner_container = ui.column().classes('hidden w-full gap-0 py-1 px-2').style(
                        'background: #fff3e0; border-radius: 6px; margin-top: 4px;'
                    )
                    _vs_container_ref[0] = _vs_partner_container

                # Title and optional translated description
                _show_trans = _safe_get('show_translations', False)
                _title_info = search_state.title_translations.get(sys_id) if sys_id else None
                if _title_info:
                    _lang = get_language()
                    _he = _title_info.get('hebrew_title') or ''
                    _en = _title_info.get('english_title') or ''
                    _en_he = _title_info.get('english_title_he') or ''
                    if _lang == 'he':
                        if _he.strip():
                            if _en_he.strip() and len(_he) < 15:
                                _resolved_title = f"{_he} — {_en_he}"
                            else:
                                _resolved_title = _he
                        else:
                            _resolved_title = _en_he or _en or title
                    else:
                        _resolved_title = _en or _he or title
                    _resolved_short = (_resolved_title[:60] + '...') if _resolved_title and len(_resolved_title) > 60 else (_resolved_title or '')
                else:
                    _resolved_title = title
                    _resolved_short = title_short
                _trans_info = search_state.translation_data.get(sys_id) if sys_id and _show_trans else None
                _ui_lang = get_language()
                if _trans_info and _trans_info.get('description_he') and _ui_lang == 'he':
                    _desc_he = _trans_info['description_he']
                    _desc_short = (_desc_he[:80] + '...') if len(_desc_he) > 80 else _desc_he
                    _orig = _resolved_short if _resolved_short else ''
                    _ts = {'showing_original': False}
                    with ui.row().classes('items-center gap-1 result-title'):
                        _tl = ui.label(_desc_short).classes('text-xs').style(
                            'color: var(--text-tertiary); direction: rtl; word-wrap: break-word;'
                        )
                        def _make_compact_toggle(label_el, badge_el_ref, orig_text, trans_text, flag):
                            def handler():
                                flag['showing_original'] = not flag['showing_original']
                                if flag['showing_original']:
                                    label_el.text = orig_text
                                    label_el.style('color: var(--text-tertiary); direction: ltr; word-wrap: break-word;')
                                    badge_el_ref[0].text = tr('Original')
                                else:
                                    label_el.text = trans_text
                                    label_el.style('color: var(--text-tertiary); direction: rtl; word-wrap: break-word;')
                                    badge_el_ref[0].text = tr('Translated')
                            return handler
                        _tb_ref = [None]
                        _toggle_fn = _make_compact_toggle(_tl, _tb_ref, _orig, _desc_short, _ts)
                        _tb = ui.button(tr('Translated')).props(
                            'flat dense no-caps size=xs'
                        ).classes('text-xs px-1 py-0 rounded shrink-0').style(
                            'background: #e0f2fe !important; color: #0369a1 !important; font-style: italic; font-size: 0.65rem; min-height: 0; line-height: 1.2;'
                        )
                        _tb.on('click.stop', _toggle_fn)
                        _tb_ref[0] = _tb
                        from web.components.translation_report import create_report_button
                        create_report_button(
                            dataset='pgp', record_id=str(search_state.translation_data.get(sys_id, {}).get('pgpid', sys_id)),
                            field_name='description', direction='en2he',
                            source_text=_orig, translated_text=_desc_short,
                        )
                elif _resolved_short:
                    _dir = 'ltr' if (_title_info and get_language() != 'he' and _title_info.get('english_title')) else 'rtl'
                    _orig_title = title
                    _orig_short = (title[:60] + '...') if title and len(title) > 60 else (title or '')
                    if _title_info and _orig_short and _orig_short != _resolved_short:
                        _tt_st = {'showing_original': False}
                        with ui.row().classes('items-center gap-0 result-title'):
                            _tt_lbl = ui.label(_resolved_short).classes('text-xs').props('dir="auto"').style(
                                f'color: var(--text-tertiary); direction: {_dir}; unicode-bidi: isolate; word-wrap: break-word;'
                            )
                            def _make_title_toggle(lbl, orig, resolved, orig_dir, res_dir, flag):
                                def handler():
                                    flag['showing_original'] = not flag['showing_original']
                                    if flag['showing_original']:
                                        lbl.text = orig
                                        lbl.style(f'color: var(--text-tertiary); direction: {orig_dir}; unicode-bidi: isolate; word-wrap: break-word;')
                                    else:
                                        lbl.text = resolved
                                        lbl.style(f'color: var(--text-tertiary); direction: {res_dir}; unicode-bidi: isolate; word-wrap: break-word;')
                                return handler
                            ui.button(icon='swap_horiz').props(
                                f'flat dense round size=xs aria-label="{tr("Show original title")}"'
                            ).style(
                                'min-width: 18px; min-height: 18px; padding: 0; opacity: 0.4;'
                            ).tooltip(tr('Show original title')).on(
                                'click.stop', _make_title_toggle(_tt_lbl, _orig_short, _resolved_short, 'rtl', _dir, _tt_st)
                            )
                    else:
                        ui.label(_resolved_short).classes('text-xs result-title').props('dir="auto"').style(
                            f'color: var(--text-tertiary); direction: {_dir}; unicode-bidi: isolate; word-wrap: break-word;'
                        )

        # Action buttons row (on the card, always visible)
            with ui.row().classes('gap-1 result-actions'):
                # Browse
                if sys_id:
                    _card_browse_url = result_browse_url(result, state.meta_mgr)
                    # The bar to the search's other results on Browse (web/components/results_trail.py).
                    if search_state.trail_token and index < search_state.trail_size:
                        _card_browse_url += trail_params(search_state.trail_token, index)
                    with ui.link(target=_card_browse_url).classes('no-underline'):
                        ui.button(icon='menu_book').props(f'flat round dense size=sm color=green aria-label="{tr("Browse the shelfmark")}"').tooltip(tr('Browse the shelfmark'))

                # Quick View (was Advanced View)
                ui.button(
                    icon='open_in_full',
                    on_click=lambda idx=index, r=result, _ss=search_state, _r=refs: open_advanced_dialog(_ss, _r, idx, r)
                ).props(f'flat round dense size=sm data-ux=result_quick_view aria-label="{tr("Quick View")}"').tooltip(tr('Quick View'))

                # Add to List
                def make_star_handler(r):
                    def handler():
                        show_add_to_list_dialog(r)
                    return handler
                result_sys_id = result.get('display', {}).get('id')
                result_in_list = state.lists_mgr and result_sys_id and state.lists_mgr.is_item_in_any_list(result_sys_id)
                ui.button(
                    icon='star' if result_in_list else 'star_border',
                    on_click=make_star_handler(result)
                ).props(f'flat round dense size=sm aria-label="{tr("In List") if result_in_list else tr("Add to List")}"').style('color: var(--accent-amber);').tooltip(tr('In List') if result_in_list else tr('Add to List'))

                # Catalog Records
                if sys_id:
                    cat_count = search_state.catalog_source_counts.get(sys_id, 0)
                    from web.components.catalog_dialog import show_catalog_dialog
                    cat_btn = ui.button(
                        icon='description',
                        on_click=lambda s=sys_id, sm=shelfmark: show_catalog_dialog(s, sm),
                    ).props(f'flat round dense size=sm aria-label="{tr("Catalog Records")}"').tooltip(f'{tr("Catalog Records")} ({cat_count})')
                    if cat_count == 0:
                        cat_btn.disable()

                # Joins icon
                if sys_id:
                    # Build deep link — reuse _card_ie_id parsed above (guarded inside Browse block at :587-598)
                    _joins_url = f'/joins-lab?sys_id={sys_id}'
                    # Re-parse _card_ie_id here in case Browse block was not entered (e.g. no sys_id in Browse)
                    _joins_ie_id = None
                    if 'raw_header' in result and state.meta_mgr:
                        try:
                            _joins_parsed = state.meta_mgr.parse_full_id_components(result['raw_header'])
                            _joins_ie_id = _joins_parsed.get('ie_id')
                        except Exception:
                            pass
                    if _joins_ie_id:
                        _joins_url += f'&volume_ie={_joins_ie_id}'

                    # Thread the result's pgpid through to create_joins_dialog
                    # so fetch_connected_fragments does not have to resolve it from
                    # document_id via an extra Supabase round-trip on every open. Use
                    # the same translation_data lookup the rest of this module uses
                    # (e.g. the PGP report button at :548). None when unavailable —
                    # the dialog then falls back to the document_id resolution path.
                    _joins_pgpid = None
                    try:
                        _td = search_state.translation_data.get(sys_id, {}) if sys_id else {}
                        _joins_pgpid = _td.get('pgpid')
                    except Exception:
                        _joins_pgpid = None

                    async def _open_joins_for_card(s=sys_id, sm=shelfmark, url=_joins_url,
                                                    pid=_joins_pgpid):
                        """Fetch optional joins only after a visitor requests this card."""
                        try:
                            data = await run.io_bound(
                                fetch_connected_fragments,
                                shelfmark=sm,
                                document_id=s,
                                pgpid=pid,
                            )
                        except Exception:
                            # The Lab remains useful when the optional lookup is unavailable.
                            ui.navigate.to(url, new_tab=True)
                            return
                        if data is None:
                            return  # cancelled or app stopping
                        if data.get('total_joins', 0) > 0:
                            create_joins_dialog(
                                shelfmark=sm,
                                document_id=s,
                                pgpid=pid,
                                find_joins_url=url,
                            )
                        else:
                            ui.navigate.to(url, new_tab=True)

                    joins_btn = ui.button(
                        icon='link',
                        on_click=_open_joins_for_card,
                    ).props(f'flat round dense size=sm aria-label="{tr("Find Joins in the Joins Lab")}"').style(
                        'color: var(--neutral-400);'
                    ).tooltip(tr('Find Joins in the Joins Lab'))

            # Snippet — enrich with earlier chain terms if refinement is active
        if snippet:
            if search_state.refinement_chain:
                snippet = enrich_snippet_with_chain_terms(snippet, search_state.refinement_chain, refs.query_input.value)
            snippet_html = SearchEngine.format_snippet(
                as_written(snippet, result['snippet_shown'].replace('*', '')) if result.get('snippet_shown') else snippet)
            # A catalogue record may be English: its own direction (dir=auto), not the
            # transcriptions' right-to-left. A result led by a non-Hebrew translation (its
            # snippet is the translation's own text, decision 3) reads the same way; a Hebrew
            # translation stays right-to-left, as the page's own text does.
            _snippet_ltr = bool(result.get('catalogue')) or snippet_is_ltr(result)
            _snippet_dir = 'text-align: start;' if _snippet_ltr else 'direction: rtl; text-align: right;'
            _snippet_box = ui.element('div').classes('mt-3 p-3 rounded-lg text-sm result-snippet').style(
                f'background: var(--bg-tertiary); {_snippet_dir} line-height: 1.8;'
            )
            if _snippet_ltr:
                _snippet_box.props('dir="auto"')
            # The manuscript's words, which a browser translating the page leaves alone; a
            # catalogue record's or a translation's text stays translatable (web/verbatim.py).
            verbatim(_snippet_box, not (result.get('catalogue') or _is_translation(result.get('edition'))))
            with _snippet_box:
                ui.html(snippet_html, sanitize=False)
        _render_catalogue_source(result)
        render_reading_note(result)
        _render_matched_in(result)

        # === Inline accordion expansion (image + full text only) ===
        # #25: use NiceGUI visibility/state instead of imperative display:none/block.
        # #26: id + role=region let the toggle's aria-controls target a labeled region.
        expand_container = ui.column().classes('w-full result-inline-expand')
        expand_container.props(f'id="{_expand_panel_id}" role=region aria-label="{tr("Full text and image")}"')
        expand_container.set_visibility(False)
        search_state.expansion_refs[index] = expand_container

        # Build the URL now, but defer the hidden accordion's image request.
        _img_url = None
        if sys_id:
            page_idx = _page_index(display.get('img'))
            # Add volume suffix for multi-IE manuscripts
            _thumb_suffix = ''
            _card_ie_id = result_page_ids(result, state.meta_mgr)[1]
            if _card_ie_id:
                from genizah_core import get_volumes_for_sys_id as _get_vols
                _tvols = _get_vols(sys_id)
                if _tvols:
                    for _tv in _tvols:
                        if _tv['ie_id'] == _card_ie_id:
                            if _tv['suffix'] > 1:
                                _thumb_suffix = f'&suffix={_tv["suffix"]}'
                            break
            # Synthetic sys_ids skip the NLI image proxy URL
            # so the search-result thumbnail doesn't try to load a 204 endpoint.
            if is_synthetic_sys_id(sys_id):
                _img_url = None
            else:
                _img_url = f"/api/nli_image_by_sysid/{sys_id}?page={page_idx}&width=300{_thumb_suffix}"
            is_oxford = False
            try:
                from web.pages.browse import is_oxford_manuscript
                is_oxford = is_oxford_manuscript(display.get('shelfmark', ''), display.get('library_code', ''))
            except Exception:
                pass  # NLI enrichment failed; continue without
            if is_oxford:
                try:
                    from web.services import get_oxford_image_src
                    _ox_url = get_oxford_image_src(display.get('shelfmark', ''), page_idx, thumbnail=True)
                    if _ox_url:
                        _img_url = _ox_url
                    else:
                        _img_url = f"/api/oxford_image/{sys_id}?page={page_idx}"
                except Exception:
                    _img_url = f"/api/oxford_image/{sys_id}?page={page_idx}"  # Enrichment failed; continue with available data

        with expand_container:
            # The full text takes the snippet's place (common.css hides the
            # snippet while the card `is-expanded`), a 150px thumbnail beside it
            # opens the quick view, and the actions sit on one line under them;
            # on a phone the thumbnail drops under the text.
            # The old layout kept the snippet, spent a line on
            # Collapse alone and put a 250px thumbnail beside a 250px text box.
            # The region still carries an aria-label for screen readers (#26).
            _expand_row = ui.row().classes('w-full flex-wrap expand-row')
            with _expand_row:
                if _img_url:
                    with ui.element('div').classes('cursor-pointer expand-thumb').props('data-ux=result_quick_view').on(
                        'click', lambda idx=index, r=result, _ss=search_state, _r=refs: open_advanced_dialog(_ss, _r, idx, r)
                    ):
                        ui.html(
                            f'<img src="{_img_url}" loading="lazy" decoding="async" alt="" '
                            f'onerror="this.style.display=\'none\'" />',
                            sanitize=False
                        )
                        _img_num = display.get('img')
                        ui.label(
                            (f"{tr('Page')} {_img_num} · " if _img_num else '') + tr('Quick View')
                        ).classes('expand-caption')

                # Right: full text container (populated immediately or lazy-loaded)
                _text_col = ui.column().classes('flex-1 min-w-[200px] gap-2')

            with ui.row().classes('w-full items-center expand-actions'):
                ui.button(
                    tr('Quick View'), icon='open_in_full',
                    on_click=lambda idx=index, r=result, _ss=search_state, _r=refs: open_advanced_dialog(_ss, _r, idx, r),
                ).props('outline dense no-caps size=sm color=primary data-ux=result_quick_view')
                if sys_id:
                    # The same deep link as the card's menu_book icon: fl_id,
                    # volume_ie, page and the matched phrase. A bare sys_id
                    # opens the first folio of the first volume, which in a
                    # multi-IE manuscript is not the one that matched (see
                    # the comment at _card_browse_url).
                    with ui.link(target=_card_browse_url).classes('no-underline'):
                        ui.button(tr('Browse the shelfmark'), icon='menu_book').props(
                            'outline dense no-caps size=sm color=primary'
                        )
                ui.space()
                ui.button(
                    tr('Collapse'), icon='expand_less',
                    on_click=lambda idx=index, _ss=search_state, _r=refs: toggle_expansion(_ss, _r, idx),
                ).props(f'flat dense no-caps size=sm aria-label="{tr("Collapse")}"')

            def _render_full_text(text_col, text, pattern):
                """Render highlighted full text into the given column."""
                text_col.clear()
                with text_col:
                    if text:
                        escaped, stopped = highlight_full_text_html(
                            text, pattern, _SNIPPET_MATCH_RE.findall(snippet or ''))
                        if stopped:
                            ui.label('ההדגשה הופסקה מפני שחרגה ממגבלת הזמן.' if is_rtl()
                                     else 'Highlighting stopped because it exceeded the time limit.')
                        with ui.scroll_area().classes('w-full').style('max-height: 250px;'):
                            # The text a translation leads with stays translatable (web/verbatim.py).
                            with verbatim(ui.element('div'), not _is_translation(result.get('edition'))).classes(
                                    'p-3 rounded-lg text-sm whitespace-pre-wrap expand-text').style(
                                'background: var(--bg-tertiary); direction: rtl; text-align: right; line-height: 2; font-size: 0.95rem;'
                            ):
                                ui.html(escaped, sanitize=False)
                    else:
                        ui.label(tr('Full text not available')).style('color: var(--text-muted);')

            # Populate text: immediately if available, lazy-load if not
            # A result led by a scholarly transcription shows that edition's own text, read
            # from its sidecar (its indexed search text has the apparatus taken out).
            full_text = '' if result.get('edition') else result.get('full_text', '')
            highlight_pattern = result.get('highlight_pattern', '')
            if full_text:
                _render_full_text(_text_col, full_text, highlight_pattern)
            elif sys_id:
                # Lazy-load: fetch full text when accordion first expands
                _lazy_state = {'loaded': False}
                _orig_toggle = None

                async def _lazy_load_text(idx=index, r=result, tc=_text_col, hp=highlight_pattern, sid=sys_id, ls=_lazy_state):
                    if ls['loaded']:
                        return
                    ls['loaded'] = True
                    # #11: per-op pending feedback — show a spinner in this card's
                    # text column while the page fetch runs (does not block the page).
                    tc.clear()
                    with tc:
                        with ui.row().classes('items-center gap-2'):
                            ui.spinner(size='sm').props('aria-hidden=true')
                            ui.label(tr('Loading full text…')).classes('text-sm').style('color: var(--text-muted);')
                    try:
                        # Parse the page number INSIDE the guarded block: a missing
                        # or non-numeric img must surface the error/Retry UI below
                        # (and reset `loaded`), not raise after the spinner renders.
                        try:
                            p_num = int(r.get('display', {}).get('img', '1'))
                        except (ValueError, TypeError):
                            p_num = 1
                        from web.services import get_service
                        found_text = None if r.get('edition') else await run.io_bound(result_text, r)
                        if found_text == '':        # its text cannot be read now: no other under its name
                            _render_full_text(tc, (r.get('snippet_shown') or r.get('snippet') or '').replace('*', ''), hp)
                            return
                        if r.get('edition') or found_text:
                            from types import SimpleNamespace
                            _ed_text = found_text or await run.io_bound(edition_text, r)
                            page_data = SimpleNamespace(text=_ed_text) if _ed_text else None
                        else:
                            page_data = await run.io_bound(in_visitor_language(
                                lambda: get_service().get_browse_page(
                                    sid, p_num=p_num, volume_ie=result_page_ids(r, state.meta_mgr)[1])
                            ))
                        _text = page_data.text if page_data else None
                        if _text:
                            r['full_text'] = _text
                            _render_full_text(tc, _text, hp)
                        else:
                            logger.warning("Lazy load: no page data for sys_id=%s p_num=%d", sid, p_num)
                            _render_full_text(tc, '', hp)  # shows "Full text not available"
                    except Exception as e:
                        logger.error("Lazy load error for sys_id=%s: %s", sid, e, exc_info=True)
                        # #11: per-op failure feedback + retry, scoped to this card.
                        ls['loaded'] = False
                        tc.clear()
                        with tc:
                            with ui.column().classes('gap-2'):
                                ui.label(tr('Could not load full text. Try again later.')).classes('text-sm').style(
                                    'color: var(--accent-red, #ef4444);'
                                )
                                ui.button(
                                    tr('Retry'), icon='refresh',
                                    on_click=lambda: _lazy_load_text(),  # the coroutine: NiceGUI runs it in this page
                                ).props('flat dense no-caps size=sm')

                # Hook into toggle: load text on first expand
                _orig_toggle_fn = lambda i, _ss=search_state, _r=refs: toggle_expansion(_ss, _r, i)

                def _make_lazy_toggle(idx, load_fn, orig_fn):
                    def _toggle(i):
                        orig_fn(i)
                        if search_state.expanded_index == idx:
                            # Cat-2: lazy toggle client-context re-entry - sync toggle helper
                            # cannot await; load_fn hits run.io_bound under its own context.
                            asyncio.ensure_future(load_fn())
                    return _toggle

                # Patch the click handler for this card to also trigger lazy load
                # We do this by wrapping the card's click — find the content column and re-bind
                # Simpler: just trigger lazy load whenever this card expands
                search_state._lazy_loaders = getattr(search_state, '_lazy_loaders', {})
                search_state._lazy_loaders[index] = _lazy_load_text



def parse_quick_view_return(value) -> tuple | None:
    """``(place, sys_id, leaf)`` of the result Browse's bar came back to Quick View for; ``leaf``
    is its page (``f<fl_id>``, else ``p<page>``, as quick_view_return_leaf), '' when unknown.
    None if malformed."""
    match = _QUICK_VIEW_RETURN_RE.fullmatch((value or '').strip()) if isinstance(value, str) else None
    return (int(match.group(1)), match.group(2), match.group(3) or '') if match else None


def quick_view_return_leaf(result) -> str:
    """The page a result matched, as its Browse address names it (page_browse_url): ``f<fl_id>``,
    else ``p<page>``; '' when unknown."""
    fl_id, _ie_id, p_num = result_page_ids(result, state.meta_mgr)
    return f'f{fl_id}' if fl_id else (f'p{p_num}' if p_num else '')


def quick_view_return_index(results, index, sys_id, leaf='', *, finished: bool, leaf_of=None) -> int | None:
    """Where that result is in the search's list. With its page known (``leaf``): its place when
    the place holds it, else wherever it is -- in any list that holds it, the unfiltered one a
    restored page draws first included (Quick View then follows the list as it changes). Without:
    its place when the place holds its manuscript, waiting while the list has not reached it.
    Once the search has finished and the result is not found: the manuscript's first result. None
    meanwhile, and when the manuscript is not in the list."""
    leaf_of = leaf_of or quick_view_return_leaf

    def same(res, exact):
        display = (res or {}).get('display') or {} if isinstance(res, dict) else {}
        return str(display.get('id') or '') == sys_id and (not exact or leaf_of(res) == leaf)
    if 0 <= index < len(results) and same(results[index], bool(leaf)):
        return index
    if leaf:
        found = next((i for i, res in enumerate(results) if same(res, True)), None)
        if found is not None:
            return found
    if not finished:
        return None
    return next((i for i, res in enumerate(results) if same(res, False)), None)


def reopen_quick_view(search_state, refs, value) -> None:
    """Back to Quick View from Browse's results bar: once the search's list holds the result
    (restored with the page, or as the search runs again), Quick View opens on it; the address
    then drops ``qv``. Nothing for a malformed value, a manuscript not in the list, a search that
    never comes (QUICK_VIEW_RETURN_WAIT_S), or a return overtaken: the reader opened Quick View
    or started another search meanwhile.

    The search it waits for: the list the page came back with (drawn before this is called), or
    the first search started after it -- the page starts it before the browser connects, so
    nothing started by the first look means none is coming. ``search_generation`` names a search,
    and ``list_settled`` the search whose own list render_results drew once it had ended (a search
    that stopped, failed or found nothing included; ``settled``): the return ends then, not when
    the search says it has ended, which may come before its list is drawn."""
    target = parse_quick_view_return(value)
    if target is None:
        return
    index, sys_id, leaf = target
    deadline = time.monotonic() + QUICK_VIEW_RETURN_WAIT_S
    opened = getattr(search_state, 'quick_view_opened', 0)
    came_back = getattr(search_state, 'search_generation', 0)
    # the list the page came back with, already drawn; else the search it starts
    seen = {'search': came_back if getattr(search_state, 'list_settled', -1) == came_back else None}

    def look() -> None:
        generation = getattr(search_state, 'search_generation', 0)
        settled = getattr(search_state, 'list_settled', -1)
        if seen['search'] is None:
            if generation > came_back:
                seen['search'] = came_back + 1     # the first search after the page came back
            elif not getattr(search_state, 'is_running', False):
                seen['search'] = came_back         # no search started: none is coming, nothing to wait for
                settled = came_back
        search = seen['search']
        overtaken = (getattr(search_state, 'quick_view_opened', 0) != opened
                     or search not in (None, generation))
        finished = search is not None and settled == search
        results = list(search_state.displayed_results or []) if search is not None else []
        at = None if overtaken else quick_view_return_index(results, index, sys_id, leaf, finished=finished)
        if at is None and not overtaken and not finished and time.monotonic() < deadline:
            return
        timer.cancel()
        ui.run_javascript(_QUICK_VIEW_RETURN_DROP_JS)
        if at is not None:
            open_advanced_dialog(search_state, refs, at, results[at])

    timer = ui.timer(QUICK_VIEW_RETURN_POLL_S, look)


def open_advanced_dialog(search_state, refs, index, result, host=None):
    """Open an enhanced Advanced View dialog with in-place navigation and IIIF image viewer.

    When index is None, operates in standalone mode: wraps the single result in a list,
    uses index=0, and disables navigation. This is used for excluded results and tag search.

    ``host``: another page's list to go through (web/pages/catalog_window.py::WindowHost): what the
    header says, what is added to it and under it, the page a manuscript opens on, and the way past
    the list's ends.
    """
    standalone = (index is None)
    # A way back to Quick View still waiting (reopen_quick_view) is overtaken.
    search_state.quick_view_opened = getattr(search_state, 'quick_view_opened', 0) + 1
    # ux_timing: from here (the click) until the content is shown; the fetch runs
    # in a task with no page of its own, so keep the page's client.
    _ux_t0 = time.perf_counter()
    try:
        _ux_client = ui.context.client
    except RuntimeError:
        _ux_client = None
    # PostHog: track result clicks
    from web.analytics import posthog_capture
    display = result.get('display', {}) if isinstance(result, dict) else {}
    posthog_capture('result_opened', {
        'shelfmark': display.get('shelfmark', '')[:80],
        'sys_id': display.get('id', ''),
        'result_index': index if not standalone else 0,
        **({'surface': host.surface} if host is not None else {}),
    })

    service = get_service()
    adv_state = AdvancedViewState()
    if standalone:
        adv_state.current_result_idx = 0
        adv_state.hit_scope = None
        adv_state.results = [result]
    else:
        adv_state.current_result_idx = index
        adv_state.hit_scope = None
        adv_state.results = search_state.displayed_results

    # NiceGUI deletes a dialog with the place it was made in, and the click comes from a result card,
    # which every redraw of the result list deletes (a running search redraws it several times): the
    # dialog closed under the reader. It is made in a holder of its own in the page's layout instead,
    # and both are deleted once it has closed.
    with ui.context.client.layout:
        qv_holder = ui.element().classes('hidden')
    with qv_holder, ui.dialog().props('maximized') as dialog:
        with ui.card().classes('w-full h-full flex flex-col qv-card').style('background: var(--bg-secondary);') as qv_card:
            # === Header Bar (compact: close, shelfmark, result nav, fullscreen) ===
            adv_state.header_container = ui.row().classes('w-full px-4 py-2 items-center justify-between shrink-0 qv-head').style(
                'background: var(--bg-header); color: white;'
            )
            with adv_state.header_container:
                # Left: Close and result counter
                with ui.row().classes('items-center gap-2'):
                    ui.button(icon='close', on_click=dialog.close).props(f'flat round color=white size=sm aria-label="{tr("Close")}"').tooltip(tr('Close'))
                    if standalone:
                        _sm = display.get('shelfmark', 'Unknown')
                        adv_state.result_label = ui.label(_sm).classes('text-sm font-medium')
                    else:
                        adv_state.result_label = ui.label(
                            f"{tr('Result')} {index + 1} / {len(adv_state.results)}"
                        ).classes('text-sm font-medium')
                    adv_state.back_btn = quick_view_shelf.back_button(lambda: _back_to_result())
                    if host is not None:
                        host.draw_head(close=dialog.close, card=qv_card)

                # Center: Score badge (will be updated in-place)
                adv_state.score_badge = ui.element('div').classes('flex items-center gap-2')

                # Right: Navigation and Fullscreen
                with ui.row().classes('items-center gap-2'):
                    # The arrow keys press these two, with Shift the page buttons (web/components/result_keys.py).
                    adv_state.prev_btn = ui.button(
                        icon='chevron_right' if is_rtl() else 'chevron_left',
                        on_click=lambda: navigate_result(-1)
                    ).props(f'flat round color=white size=sm aria-label="{tr("Previous")}" '
                            f'{QUICK_VIEW_KEY_ATTR}=prev-result').tooltip(
                        f'{tr("Previous")} ({_quick_view_key_hint(is_rtl(), forward=False, page=False)})')

                    adv_state.next_btn = ui.button(
                        icon='chevron_left' if is_rtl() else 'chevron_right',
                        on_click=lambda: navigate_result(1)
                    ).props(f'flat round color=white size=sm aria-label="{tr("Next")}" '
                            f'{QUICK_VIEW_KEY_ATTR}=next-result').tooltip(
                        f'{tr("Next")} ({_quick_view_key_hint(is_rtl(), forward=True, page=False)})')

                    if standalone:
                        adv_state.prev_btn.set_enabled(False)
                        adv_state.next_btn.set_enabled(False)

                    ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-400')

                    # Full screen: the panels take the whole window (no width cap), the browser's
                    # own full screen asked for in the click (_QUICK_VIEW_FULLSCREEN_JS); this
                    # button, Exit Fullscreen while it is on, leaves both (full screen has no other).
                    fullscreen_btn = ui.button(
                        icon='fullscreen',
                        on_click=lambda: set_fullscreen(not adv_state.is_fullscreen)
                    ).props(f'flat round color=white size=sm aria-label="{tr("Fullscreen")}" '
                            f'{QUICK_VIEW_KEY_ATTR}=fullscreen')
                    fullscreen_btn.on('click', js_handler=_quick_view_fullscreen_js(qv_card.html_id))
                    with fullscreen_btn:   # its key named, as on /browse
                        fullscreen_tip = ui.tooltip(f'{tr("Fullscreen")} (F)')

                    def set_fullscreen(on: bool):
                        adv_state.is_fullscreen = on
                        if on:
                            qv_card.classes(add=QUICK_VIEW_FULLSCREEN_CLASS)
                            adv_state.content_container.classes(remove=_QUICK_VIEW_CONTENT_CAP)
                        else:
                            qv_card.classes(remove=QUICK_VIEW_FULLSCREEN_CLASS)
                            adv_state.content_container.classes(add=_QUICK_VIEW_CONTENT_CAP)
                        label = tr('Exit Fullscreen') if on else tr('Fullscreen')
                        fullscreen_btn.props(f'icon={"fullscreen_exit" if on else "fullscreen"} aria-label="{label}"')
                        fullscreen_tip.text = f'{label} (F)'
                        render_content(adv_state.shown_result())

            if host is not None:
                host.draw_strip(go=lambda idx: _go_to(idx))

            # === Info Bar (shelfmark, buttons, chips — rendered in render_content) ===
            adv_state.info_bar_container = ui.element('div').classes('w-full shrink-0 adv-info-bar').style(
                'background: var(--bg-primary); border-bottom: 1px solid var(--border-light);'
            )

            # === Main Content (refreshable container) ===
            # `adv-scroll`: the scroll area's content box takes the dialog's
            # width (common.css); Quasar sizes it to its content otherwise, and
            # on a phone the panels ran 48px past the right edge.
            with ui.scroll_area().classes('flex-grow adv-scroll'):
                adv_state.content_container = ui.column().classes(
                    f'w-full {_QUICK_VIEW_CONTENT_CAP} mx-auto px-4 py-2 gap-2 adv-content adv-tab-text')

            # The dictionary popover (web/components/dictionary_lookup.py): once per dialog, in the
            # card beside the scroll area. Not inside it: Quasar's scroll area has `contain: strict`,
            # which clips a fixed child and places it against the area, while the click script
            # places the popover in window coordinates. It outlives `render_content`, which hides it.
            dictionaries = getattr(search_state, 'dictionaries', None)
            dict_popover = dictionaries.popover() if dictionaries is not None and dictionaries.on else None

    def _dict_hide():
        """The dictionary panel's word is no longer on screen: hide the panel and make a lookup in
        flight stale. At the START of a change (another result or page while it loads, another tab,
        the dialog closing), not when its content is drawn: an answer arriving between the two would
        open the panel over what the reader moved to. A lookup of
        selected words leaves no marked word, so the click script sends no close for it."""
        if dict_popover is not None:
            dict_popover.hide()

    if dict_popover is not None:
        # Closing the dialog makes a lookup in flight stale, as soon as the close starts: the dialog
        # and its elements outlive the close (NiceGUI keeps them; Quasar emits `hide` only after the
        # closing transition), so neither the deletion check nor the request counter would stop it.
        dialog.on_value_change(lambda e: None if e.value else _dict_hide())

    # The arrow keys, in the browser only while the dialog is shown: added by its `show`, taken off by its `hide`.
    dialog.on('show', js_handler=_quick_view_keys_js(qv_card.html_id, is_rtl()))
    dialog.on('hide', js_handler=_QUICK_VIEW_KEYS_OFF_JS)
    dialog.on('hide', js_handler=_QUICK_VIEW_FULLSCREEN_OFF_JS)

    def _closing(e):
        # As soon as the close starts (`hide` comes after Quasar's closing transition): what is
        # still loading for the dialog draws nothing.
        if not e.value:
            adv_state.closed = True
    dialog.on_value_change(_closing)

    def _closed():
        # Nothing deletes the dialog with a result card any more: it goes with its holder (and the
        # holder's canary, which keeps the dialog object alive), once closed.
        adv_state.closed = True
        _drop_word_places()
        for element in (dialog, qv_holder):
            if not element.is_deleted:
                element.delete()
        if host is not None:
            host.closed()
    dialog.on('hide', _closed)

    def _dialog_gone() -> bool:
        container = adv_state.content_container
        return adv_state.closed or container is None or container.is_deleted

    def _update_result_nav():
        idx, results = adv_state.current_result_idx, adv_state.results
        if adv_state.result_label is None or adv_state.result_label.is_deleted or not 0 <= idx < len(results):
            return
        adv_state.result_label.set_text(host.label(idx) if host is not None else
                                        _quick_view_result_label(idx, len(results), results[idx]))
        # An edit is of the page it was begun on: every way to another manuscript waits for its end (the
        # arrows along the shelf and the pager are not drawn on, or off, as well).
        may_leave = not adv_state.edit_mode
        adv_state.prev_btn.set_enabled(may_leave and (idx > 0 or (host is not None and host.more(-1))))
        adv_state.next_btn.set_enabled(may_leave and (idx < len(results) - 1 or (host is not None and host.more(1))))
        adv_state.back_btn.set_enabled(may_leave)
        quick_view_shelf.say_back(adv_state.back_btn, adv_state.result_label,
                                  (results[idx].get('display') or {}).get('shelfmark', '') if adv_state.off_list else None)

    def _follow_result_list():
        """The search redraws its list while Quick View is open (rows coming in, its enrichment):
        Quick View moves through the new list, from the hit on screen. A hit the new list does not
        hold leaves Quick View in the list it was opened in."""
        if standalone:
            return
        current = getattr(search_state, 'displayed_results', None)
        if not isinstance(current, list) or current is adv_state.results:
            return
        idx = adv_state.current_result_idx
        if not 0 <= idx < len(adv_state.results):
            return
        new_idx = _quick_view_hit_index(current, adv_state.results[idx])
        if new_idx is None:
            return
        adv_state.results, adv_state.current_result_idx = current, new_idx
        _update_result_nav()

    def navigate_result(direction: int):
        """Navigate to prev/next result with in-place update (no dialog close/reopen)."""
        if adv_state.edit_mode:            # the editor would stand over the other one, and Save file it there
            return
        _follow_result_list()
        new_idx = adv_state.current_result_idx + direction
        if 0 <= new_idx < len(adv_state.results):
            adv_state.current_result_idx = new_idx
            adv_state.travel = 1 if direction > 0 else -1
            # A different hit owns a different page: let it claim the scope.
            adv_state.hit_scope = None
            load_result(new_idx)
        elif host is not None and host.more(direction):
            return _turn_host_list(direction)

    def _go_to(idx: int):
        """The result at *idx*, chosen by the host's strip."""
        if adv_state.edit_mode and not _dialog_gone():      # the strip stays as it is: its press says why
            ui.notify(tr('Finish editing before you go to another manuscript'), type='info')
        elif (idx != adv_state.current_result_idx or adv_state.off_list) and not _dialog_gone():
            return navigate_result(idx - adv_state.current_result_idx)

    def _step_shelf(leaf):
        """The manuscript at a place on the shelf, in place; the result's own as its result opens it, at
        the hit. The list and the place in it stay."""
        if leaf is None or adv_state.loading or adv_state.edit_mode or _dialog_gone():
            return
        adv_state.hit_scope = None
        adv_state.shelf_want = (leaf.sys_id, leaf.id)
        idx = adv_state.current_result_idx
        own = (adv_state.results[idx].get('display') or {}).get('id') == leaf.sys_id
        load_result(idx, None if own else quick_view_shelf.result_of(leaf, state.meta_mgr))

    def _back_to_result():
        if not (adv_state.edit_mode or _dialog_gone()):      # an edit is of the page it was begun on
            adv_state.hit_scope = None
            load_result(adv_state.current_result_idx)

    async def _turn_host_list(direction: int):
        """Past the end of what the host has listed: its next page and that one's first (or the
        page before and its last). No edit begins meanwhile: the list has turned under it."""
        adv_state.turning = True
        try:
            results = await host.turn(direction)
        finally:
            adv_state.turning = False
        if not results or _dialog_gone():
            return
        adv_state.results = results
        adv_state.current_result_idx = 0 if direction > 0 else len(results) - 1
        adv_state.travel = 1 if direction > 0 else -1
        load_result(adv_state.current_result_idx)

    async def count_pages_without_text(page):
        """A manuscript without any automatic text comes with no page count (0): "Page 1/0", and no
        paging. Its pages are its images (``web.page_count``, as in Browse). A count that needs the NLI
        manifest does not hold the dialog up: the page renders without a total, and again with it."""
        if page is None or page.total_pages:
            return

        seq = (adv_state.result_seq, adv_state.page_seq)

        def late(count):
            # Still the load the count was asked under (Next/Previous result or page counts a new one
            # before its own page arrives), in a dialog still open: the page takes its count. On
            # screen already, it is rendered again with it; still loading, its load draws it with it.
            if ((adv_state.result_seq, adv_state.page_seq) != seq or _dialog_gone()
                    or not apply_page_count(page, count)):
                return
            if adv_state.current_page is page and not adv_state.loading:
                adv_state.current_p_num, adv_state.total_pages = page.p_num, page.total_pages
                render_content(adv_state.shown_result())

        # the volume whose images render_content shows (its _vol_suffix, from the same IE)
        suffix = resolve_volume_suffix(page.sys_id, adv_state.volume_ie)
        apply_page_count(page, await count_pages(page.sys_id, suffix=suffix, on_late=late))

    async def _apply_late_external_images(task, result_seq):
        """The library images came after Quick View drew its image (QUICK_VIEW_EXTERNAL_WAIT_S):
        if they change the image, swap the image and its credit in place. Only those two: a
        full render_content would also rebuild the text and put back the default edition
        the reader may have changed meanwhile. For any page of the same result (``result_seq``)."""
        try:
            ext = await asyncio.shield(task)   # shared (read ahead, a later visit): not cancelled with this
        except Exception:
            return
        if not ext or adv_state.result_seq != result_seq or adv_state.loading or _dialog_gone():
            return
        adv_state.external_images = ext
        choice, image_el = adv_state.image_choice, adv_state.image_el
        if not choice or choice[0] != ext.get('sys_id') or image_el is None or image_el.is_deleted:
            return
        sys_id, page_idx, img_args, shown = choice
        chosen = quick_view_image(sys_id, page_idx, external=ext, **img_args)
        new_url = chosen.get('img_url') or None
        _page = img_args.get('page')
        own_credit, nli_credit = quick_view_credits(ext, getattr(_page, 'library_code', '') or '')
        _nli_shown = chosen.get('active_source') == 'nli' or bool(chosen.get('nli_stand_in'))
        credit = own_credit if chosen.get('active_source') not in ('nli', 'oxford') and not _nli_shown else ''
        credit_el = adv_state.image_credit_el
        if credit_el is not None and credit_el.is_deleted:
            credit_el = None
        # The credit first, even for the same image: NLI's, kept (misaligned library images), now has the
        # catalogue's credit.
        shown_credit = credit or (nli_credit if _nli_shown else '')
        if shown_credit and credit_el is not None:
            credit_el.text = shown_credit
            if credit:
                credit_el.props['data-role'] = 'image-credit'
                credit_el.props['data-credit-oxford'] = credit
                credit_el.props['data-credit-nli'] = nli_credit or QUICK_VIEW_NLI_CREDIT
            elif 'data-credit-nli' in credit_el.props:
                credit_el.props['data-credit-nli'] = nli_credit
            credit_el.update()
        if not new_url or new_url == shown:
            return
        # The NLI fallback asks by place: a Katz scan's own, never a cached id (image_resolution.katz_place)
        image_el.content = quick_view_img_html(new_url, sys_id, katz_place(chosen, page_idx), is_oxford=img_args['is_oxford'],
                                              credit_falls_back_to_nli=bool(credit), rotation=adv_state.rotation,
                                              page=img_args.get('page'), volume_suffix=img_args.get('volume_suffix'))
        adv_state.image_choice = (sys_id, page_idx, img_args, new_url)
        with image_el.client:
            image_scale.show(_page, adv_state.scale_root)
        if adv_state.word_places is not None:
            adv_state.word_places.image(chosen)
        # A new image to try: its credit back in sight, if the last image's failure hid it (manuscript_viewer.js
        # sets `hidden` in the browser, where it is taken off too).
        unhide = ''
        if credit_el is not None and credit_el.parent_slot is not None:
            row_id = credit_el.parent_slot.parent.html_id
            unhide = f"(document.getElementById('{row_id}') || {{removeAttribute() {{}}}}).removeAttribute('hidden'); "
        try:
            image_el.client.run_javascript(
                unhide + 'setTimeout(() => { if(window.advViewer) window.advViewer.init(); initProgressiveImages(); }, 200);')
        except Exception:
            pass  # the dialog is gone

    def _adv_live_rotation_slider():
        slider = adv_state.rotation_sl
        return slider if slider is not None and not slider.is_deleted else None

    def _adv_slider_rotation(e):
        """The slider moved: the dialog keeps the angle (`adv_state.rotation`, which
        its redraws draw the image with) and the image turns."""
        if e.value is None:
            return
        adv_state.rotation = clamp_rotation(e.value)
        ui.run_javascript(f'if(window.advViewer) window.advViewer.setRotation({adv_state.rotation})')

    def _adv_set_rotation(angle: int):
        """Quick View's angle. Through the slider where there is one: its on_change
        keeps the angle and turns the image, so it never shows another angle than
        the image's. The full-screen Quick View has none."""
        slider = _adv_live_rotation_slider()
        if slider is not None and slider.value != angle:
            slider.value = angle
            return
        adv_state.rotation = angle
        ui.run_javascript(f'if(window.advViewer) window.advViewer.setRotation({int(angle)})')

    def _adv_rotate_by(delta: int):
        _adv_set_rotation(normalize_rotation(adv_state.rotation + delta))

    def _adv_reset_view():
        """Reset View: zoom, pan, rotation and the image adjustments, the sliders with them."""
        adv_state.rotation = 0
        for name, neutral in (('rotation_sl', 0), ('brightness_sl', 0), ('contrast_sl', 0), ('gamma_sl', 100)):
            slider = getattr(adv_state, name, None)
            if slider is not None and not slider.is_deleted:
                slider.value = neutral
        ui.run_javascript('if(window.advViewer) window.advViewer.reset()')

    def _drop_word_places():
        """The text or the image is about to be another."""
        if adv_state.word_places is not None:
            adv_state.word_places.clear()
            adv_state.word_places = None

    def load_result(idx: int, off_list: dict | None = None):
        """Load a result into the dialog, updating UI in-place. ``off_list``: a manuscript reached along the
        shelf from it, shown in its stead (``_step_shelf``)."""
        _dict_hide()
        _drop_word_places()
        # A new load: what an earlier one still has on the way is dropped when it comes.
        adv_state.result_seq += 1
        adv_state.page_seq += 1
        seq = (adv_state.result_seq, adv_state.page_seq)
        adv_state.loading = True
        adv_state.reader_choice = None
        adv_state.off_list = off_list
        adv_state.shelf_beside = None
        result = adv_state.shown_result()
        display = result.get('display', {})
        adv_state.current_sys_id = display.get('id', '')
        adv_state.current_fl_id = None
        # The previous result's page and image are not this one's: nothing draws them under its header.
        adv_state.current_page = None
        adv_state.image_choice = None

        # Reset enrichment data for new result
        adv_state.fjms_data = None
        adv_state.crossref_data = None
        adv_state.rotation = 0  # another manuscript starts upright

        # Update header label and navigation button states
        _update_result_nav()
        if host is not None:
            host.shown(idx) if off_list is None else host.left()

        # Update score badge
        adv_state.score_badge.clear()
        sort_score = result.get('sort_score')
        if sort_score is not None:
            score_pct = min(100, max(0, int(sort_score)))
            with adv_state.score_badge:
                with ui.element('div').classes('flex items-center gap-2 px-3 py-1 rounded-full').style(
                    'background: rgba(255,255,255,0.15);'
                ):
                    ui.icon('insights').classes('text-sm')
                    ui.label(f"{tr('Score')}: {score_pct}").classes('text-sm font-medium')

        # Load browse page data for this result
        page_num_str = display.get('img', '1')
        try:
            initial_p_num = int(page_num_str) if page_num_str else 1
        except (ValueError, TypeError):
            initial_p_num = 1

        adv_state.current_p_num = initial_p_num

        # Extract volume IE from result header for multi-IE manuscripts
        adv_state.volume_ie = None
        if 'raw_header' in result and state.meta_mgr:
            try:
                _parsed_hdr = state.meta_mgr.parse_full_id_components(result['raw_header'])
                adv_state.volume_ie = _parsed_hdr.get('ie_id')
            except Exception:
                pass  # Browse enrichment failed; continue with available data

        # What this load reads, taken now: the reader may move on before its reads start.
        sys_id, p_num, volume_ie = adv_state.current_sys_id, adv_state.current_p_num, adv_state.volume_ie
        shelf_want = adv_state.shelf_want
        background_tasks.create(_loading_sign_soon(seq), name='quick-view-loading-sign')

        # Fetch page data asynchronously
        async def fetch_and_render():
            # Next/Previous result (or page) may start another load while this one reads, or the
            # dialog close: then this one stops, and that one's own load renders it.
            def superseded():
                return (adv_state.result_seq, adv_state.page_seq) != seq or _dialog_gone()

            # The library images, fetched beside the page so the image is Browse's
            # (quick_view_image); not again for another page of the same manuscript.
            ext_task = None
            ext_deadline = 0.0
            _ext = adv_state.external_images
            if (sys_id and not is_synthetic_sys_id(sys_id)
                    and not (_ext and _ext.get('sys_id') == sys_id)):
                adv_state.external_images = None
                # Read ahead while the reader was on the previous result, or read now.
                ext_task = _external_images_task(sys_id)
                # The wait counts from here, not from the end of the reads below: they would
                # add their own time to it.
                ext_deadline = asyncio.get_running_loop().time() + QUICK_VIEW_EXTERNAL_WAIT_S

            if sys_id:
                def first_page():
                    at = dict(p_num=p_num, volume_ie=volume_ie) if host is None else host.opens_on(service, sys_id)
                    return _quick_view_browse_page(service, sys_id, **at), at.get('volume_ie')
                page, opened_ie = await run.io_bound(in_visitor_language(first_page)) or (None, None)
                await count_pages_without_text(page)
                if superseded():
                    return
                if host is not None and page:
                    adv_state.current_p_num, adv_state.volume_ie = page.p_num, opened_ie
                adv_state.current_page = page
                if page:
                    adv_state.total_pages = page.total_pages
                    adv_state.current_fl_id = page.fl_id
            else:
                adv_state.current_page = None
                adv_state.total_pages = 1

            # Fetch FJMS + crossref enrichment (kept only while this result is still the one chosen)
            fjms_data = crossref_data = None
            if sys_id:
                sid = sys_id
                try:
                    from shared.fjms_service import get_fjms_service
                    fjms = get_fjms_service(thread_safe=True)
                    if fjms.is_available():
                        fjms_data = await run.io_bound(lambda: {
                            'catalog_records': fjms.get_catalog_records(sid),
                            'domains': fjms.get_domains(sid),
                            'bibliography': fjms.get_bibliography(sid),
                            'source_names': fjms.get_source_names(sid),
                            'catalog_refs': fjms.get_catalog_refs(sid),
                        })
                except Exception:
                    pass  # Enrichment failed for this item; continue with available data
                try:
                    from shared.nli_crossref_service import get_nli_crossref_service
                    svc = get_nli_crossref_service(thread_safe=True)
                    if svc.is_available():
                        crossref_data = await run.io_bound(
                            lambda: svc.get_crossref_metadata(sid)
                        )
                except Exception:
                    pass  # Enrichment failed for this item; continue with available data
            shelf_beside = await quick_view_shelf.beside(sys_id, shelf_want)
            external = None
            if ext_task is not None:
                try:
                    left = max(0.0, ext_deadline - asyncio.get_running_loop().time())
                    external = await asyncio.wait_for(asyncio.shield(ext_task), left)
                except asyncio.TimeoutError:
                    background_tasks.create(_apply_late_external_images(ext_task, seq[0]),
                                            name='quick-view-external-images')
                except Exception:
                    logger.debug('Quick View: library images not read', exc_info=True)
            if superseded():
                return
            adv_state.fjms_data, adv_state.crossref_data = fjms_data, crossref_data
            adv_state.shelf_beside = shelf_beside
            if external:
                adv_state.external_images = external

            adv_state.loading = False
            render_content(result)
            ux_done(_ux_client, 'result_quick_view', 'ok' if adv_state.current_page else 'error',
                    server_ms=(time.perf_counter() - _ux_t0) * 1000,
                    img_selector='img.adv-zoomable-image')
            _follow_result_list()
            background_tasks.create(_prefetch_after_dwell(seq[0]), name='quick-view-prefetch')

        async def load():
            try:
                await fetch_and_render()
            except Exception:
                logger.exception('Quick View: result %s not loaded', sys_id)
                # Not the loading sign for ever: what there is, if this is still the load on screen.
                if (adv_state.result_seq, adv_state.page_seq) == seq and not _dialog_gone():
                    adv_state.loading = False
                    render_content(result)

        # Cat-2: deferred enrichment fetch after dialog mount - sync UI builder cannot await.
        asyncio.ensure_future(load())

    async def _loading_sign_soon(seq):
        """The loading sign, if the load ``seq`` has not drawn its result within
        QUICK_VIEW_LOADING_SIGN_S."""
        await asyncio.sleep(QUICK_VIEW_LOADING_SIGN_S)
        if adv_state.loading and (adv_state.result_seq, adv_state.page_seq) == seq and not _dialog_gone():
            _render_loading()

    def _render_loading():
        container = adv_state.content_container
        if container is None or container.is_deleted:
            return
        _dict_hide()
        container.clear()
        adv_state.image_el = adv_state.image_credit_el = None
        # The previous result's info bar goes too: its PGP / FJMS buttons open sections no longer drawn.
        info_bar = adv_state.info_bar_container
        if info_bar is not None and not info_bar.is_deleted:
            info_bar.clear()
        idx, results = adv_state.current_result_idx, adv_state.results
        display = (adv_state.shown_result().get('display') or {}) if 0 <= idx < len(results) else {}
        library_code = display.get('library_code', '')
        library_name = get_library_display(library_code, short=False, lang=get_language()) if library_code else ''
        with container:
            with ui.column().classes('w-full items-center justify-center py-16 gap-2').props(
                    f'{QUICK_VIEW_LOADING_ATTR} role=status aria-live=polite'):
                if display.get('shelfmark'):   # the result coming
                    _isolated_label(f"{library_name}, {display['shelfmark']}" if library_name else display['shelfmark'],
                                    classes='text-sm font-bold', style='color: var(--primary-700);', as_written=True)
                ui.spinner(size='lg')
                ui.label(tr('Loading...')).classes('text-sm').style('color: var(--text-secondary);')

    def _external_images_task(sys_id):
        """The read of ``sys_id``'s library images: the one already running or answered (read ahead,
        or an earlier visit in this dialog), else a new one."""
        task = adv_state.external_tasks.get(sys_id)
        if not _quick_view_usable_read(task):
            task = asyncio.ensure_future(run.io_bound(quick_view_external_images, sys_id))
            task.add_done_callback(_quick_view_retrieve)   # a load moved on before it awaited it
        _quick_view_keep_read(adv_state.external_tasks, sys_id, task)   # the latest, reused or new
        return task

    async def _prefetch_after_dwell(result_seq):
        """The reader stays on a result: read the library images of the next one, in the way they
        move, ahead, so moving there does not wait for them (QUICK_VIEW_EXTERNAL_WAIT_S). A result opened
        on its own has none (its list is itself)."""
        await asyncio.sleep(QUICK_VIEW_PREFETCH_DWELL_S)
        if adv_state.result_seq != result_seq or adv_state.loading or _dialog_gone():
            return
        idx = adv_state.current_result_idx + adv_state.travel
        if not 0 <= idx < len(adv_state.results):
            return
        nxt = adv_state.results[idx]
        sys_id = (nxt.get('display') or {}).get('id', '')
        if not sys_id or is_synthetic_sys_id(sys_id):
            return
        from web.components.image_resolution import cached_external_images
        # Another manuscript's library images, unless read already or in memory.
        if (sys_id != adv_state.current_sys_id
                and not _quick_view_usable_read(adv_state.external_tasks.get(sys_id))
                and cached_external_images(sys_id) is None):
            task = _quick_view_prefetch(sys_id)
            if task is not None:
                _quick_view_keep_read(adv_state.external_tasks, sys_id, task)
        await _preload_image(result_seq, nxt, sys_id)

    async def _preload_image(result_seq, nxt, sys_id):
        """The next result's first image -- its 400-px one, what Quick View draws first -- asked of the
        browser now, chosen as render_content will choose it, so moving there draws it from the
        browser's cache."""
        def stale():
            return adv_state.result_seq != result_seq or adv_state.loading or _dialog_gone()
        from web.components.image_resolution import cached_external_images
        if sys_id == adv_state.current_sys_id:
            ext = adv_state.external_images
        else:
            task = adv_state.external_tasks.get(sys_id)
            if _quick_view_usable_read(task):
                try:
                    ext = await asyncio.shield(task)
                except Exception:
                    return   # no library images: the image would be chosen without them
            else:
                cached = cached_external_images(sys_id)
                ext = {**cached, 'sys_id': sys_id} if cached is not None else None
        if stale():
            return
        display = nxt.get('display') or {}
        try:
            p_num = int(display.get('img') or 1)
        except (TypeError, ValueError):
            p_num = 1
        volume_ie = None
        if 'raw_header' in nxt and state.meta_mgr:
            try:
                volume_ie = state.meta_mgr.parse_full_id_components(nxt['raw_header']).get('ie_id')
            except Exception:
                pass  # its first volume
        try:
            page = await run.io_bound(lambda: _quick_view_browse_page(service, sys_id, p_num=p_num,
                                                                      volume_ie=volume_ie))
        except Exception:
            return
        if stale():
            return
        page_idx, img_args, _ie = _quick_view_image_inputs(nxt, page, page.p_num if page else p_num,
                                                           page.fl_id if page else None)
        url = quick_view_image(sys_id, page_idx, external=ext, **img_args).get('img_url')
        if url and not qv_holder.is_deleted:
            qv_holder.client.run_javascript(_quick_view_preload_js(_quick_view_thumb_url(url)))

    async def load_page(direction: int = 0, p_num: int = None):
        """Load a specific page within the current manuscript."""
        # Not while a result loads (its previous page's buttons may still be on screen).
        if not adv_state.current_sys_id or adv_state.loading or _dialog_gone():
            return
        _dict_hide()

        adv_state.page_seq += 1
        seq = (adv_state.result_seq, adv_state.page_seq)
        sys_id, volume_ie = adv_state.current_sys_id, adv_state.volume_ie
        target_p_num = p_num if p_num is not None else adv_state.current_p_num
        page = await run.io_bound(in_visitor_language(lambda: _quick_view_browse_page(
            service, sys_id, p_num=target_p_num, direction=direction,
            volume_ie=volume_ie
        )))

        if page:
            await count_pages_without_text(page)
            if (adv_state.result_seq, adv_state.page_seq) != seq or adv_state.edit_mode or _dialog_gone():
                return  # another result or page was chosen, or an edit of this one begun, or the dialog closed
            adv_state.current_page = page
            adv_state.reader_choice = None   # the version chosen was the previous page's
            adv_state.current_p_num = page.p_num
            adv_state.total_pages = page.total_pages
            adv_state.current_fl_id = page.fl_id
            render_content(adv_state.shown_result())
            tell_shown_instead(adv_state.content_container, p_num, page.p_num)

    # === Edit Mode Functions ===
    def toggle_edit_mode(current_text: str):
        """Enter edit mode with the current text."""
        from web.auth_state import GlobalAuthState
        if not GlobalAuthState.is_logged_in():
            ui.notify(tr('Please login to edit'), type='warning')
            return
        # On the way to another manuscript (the one left may still be on screen for a moment).
        if adv_state.turning or adv_state.loading:
            return

        adv_state.edit_mode = True
        adv_state.edit_text = current_text
        adv_state.original_edit_text = current_text
        adv_state.edit_notes = ""
        adv_state.draft_saved = False
        adv_state.draft_id = None
        render_content(adv_state.shown_result())

    def cancel_edit(result):
        """Cancel edit mode and return to view mode."""
        adv_state.edit_mode = False
        adv_state.edit_text = ""
        adv_state.edit_notes = ""
        adv_state.draft_saved = False
        adv_state.draft_id = None
        render_content(result)

    def save_draft(sys_id: str, shelfmark: str, page_num: int, original_text: str):
        """Save current edit as draft."""
        from web.auth_state import GlobalAuthState
        from web.supabase_client import create_correction, update_correction

        if not GlobalAuthState.is_logged_in():
            ui.notify(tr('Please login to save'), type='warning')
            return

        user_id = GlobalAuthState.get_user_id()
        text = adv_state.edit_text
        notes = adv_state.edit_notes

        try:
            if adv_state.draft_id:
                # Update existing draft
                result = update_correction(adv_state.draft_id, {
                    'corrected_text': text,
                    'notes': notes
                })
            else:
                # Create new draft
                result = create_correction(
                    author_id=user_id,
                    sys_id=sys_id,
                    shelfmark=shelfmark or '',
                    page_number=page_num,
                    original_text=original_text,
                    corrected_text=text,
                    notes=notes,
                    status='draft'
                )
                if result.get('success') and result.get('correction'):
                    adv_state.draft_id = result['correction'].get('id')

            adv_state.draft_saved = True
            ui.notify(tr('Draft saved'), type='positive')
            render_content(adv_state.shown_result())
        except Exception as e:
            ui.notify(f"{tr('Error')}: {str(e)}", type='negative')

    def submit_correction(sys_id: str, shelfmark: str, page_num: int, original_text: str, result):
        """Submit correction for review or publish directly."""
        from web.auth_state import GlobalAuthState
        from web.supabase_client import create_correction, update_correction

        if not GlobalAuthState.is_logged_in():
            ui.notify(tr('Please login to submit'), type='warning')
            return

        user_id = GlobalAuthState.get_user_id()
        text = adv_state.edit_text
        notes = adv_state.edit_notes

        # Determine status based on role
        if GlobalAuthState.is_admin() or GlobalAuthState.is_editor():
            status = 'approved'
        else:
            status = 'pending'

        try:
            if adv_state.draft_id:
                # Update existing draft to submitted
                update_correction(adv_state.draft_id, {
                    'corrected_text': text,
                    'notes': notes,
                    'status': status
                })
            else:
                # Create new correction
                create_correction(
                    author_id=user_id,
                    sys_id=sys_id,
                    shelfmark=shelfmark or '',
                    page_number=page_num,
                    original_text=original_text,
                    corrected_text=text,
                    notes=notes,
                    status=status
                )

            # Exit edit mode
            adv_state.edit_mode = False
            adv_state.edit_text = ""
            adv_state.edit_notes = ""
            adv_state.draft_saved = False
            adv_state.draft_id = None

            if status == 'approved':
                ui.notify(tr('Correction published'), type='positive')
            else:
                ui.notify(tr('Correction submitted for review'), type='positive')

            render_content(result)
        except Exception as e:
            ui.notify(f"{tr('Error')}: {str(e)}", type='negative')

    def render_content(result):
        """Render the main content area."""
        if adv_state.loading:
            # Full screen pressed between Next/Previous result and its content: the loading sign,
            # never the previous result's page under this result's header.
            _render_loading()
            return
        # Another result, page, edit mode or fullscreen: the dictionary panel's word is gone.
        _dict_hide()
        # This drawing's result and page: a control drawn now and used after the reader moved on (or
        # closed Quick View) changes nothing (handle_version_change).
        drawn_for = (adv_state.result_seq, adv_state.page_seq)
        _drop_word_places()
        _update_result_nav()                                   # off while this page is edited
        adv_state.content_container.clear()
        adv_state.image_el = adv_state.image_credit_el = None  # set again below when drawn

        # The PGP and FJMS sections are collapsed bars at the foot of the
        # text (`adv-info`), filled in below; the info bar's PGP / FJMS
        # buttons open them. On a phone those bars are the Info tab, so the
        # shortcut selects that tab first -- under 640px the old JS click
        # toggled a hidden section and seemed to do nothing.
        _info_sections = {}

        async def _open_info_section(key):
            section = _info_sections.get(key)
            if section is None:
                return
            switched = False
            try:
                width = await ui.run_javascript('window.innerWidth', timeout=1.0)
            except Exception:
                width = None  # no answer in time: behave as on a wide screen
            if section.is_deleted or _dialog_gone():
                return  # another result, page or full screen meanwhile, or Quick View closed
            if isinstance(width, (int, float)) and width <= 640 and adv_tabs.value != 'info':
                adv_tabs.value = 'info'  # fires _set_adv_tab
                switched = True
            # Switching to the tab shows the section open; on the tab already,
            # or on a wide screen, the button toggles it as it always did.
            section.value = True if switched else not section.value

        def _info_section_in_sight(key, section):
            """An info section opened comes into sight: on a wide screen it is under the text and the
            image, which fill the screen, and its button seemed to do nothing (owner's UAT, 2026-12-22).
            On Quasar's after-show, once it has slid open: sooner, its foot stays under the fold.
            'nearest': on a phone's Info tab, already in sight, it does not move under the tabs."""
            _info_sections[key] = section
            section.on('after-show', js_handler=(
                f"() => document.getElementById('{section.html_id}')"
                f"?.scrollIntoView({{behavior: 'smooth', block: 'nearest'}})"))

        display = result.get('display', {})
        shelfmark = display.get('shelfmark', 'Unknown')
        title = display.get('title', '')
        sys_id = display.get('id', '')
        snippet = result.get('snippet', '')
        full_text = result.get('full_text', '')
        source = display.get('source', '')
        page_num = display.get('img', '')
        library_code = display.get('library_code', '')
        # A catalogue search's result: where the search found it, its records whole, first (the
        # lookup runs off the event loop: web/components/catalog_found.py).
        from web.components.catalog_found import lookup_for_result
        _catalogue_lookup = lookup_for_result(result)

        # Use current page data if available
        page = adv_state.current_page
        current_text = page.text if page else full_text
        current_p_num = page.p_num if page else adv_state.current_p_num
        total_pages = page.total_pages if page else 1
        place, last_number = (page.place, page.last_number) if page else (current_p_num, 1)
        # The version chooser, Edit, Comment and Joins -- also on a page without an
        # automatic transcription, whose text is then empty (as in Browse).
        reading_view = _quick_view_has_reading_view(sys_id, page, current_text)

        # Fetch PGP transcription data for Advanced View
        pgp_transcription = None
        pgp_metadata = None
        all_sources = None
        _fgp_full_htr = None  # whole-MS HTR (set below only when needed)
        if sys_id:
            try:
                all_sources_raw = get_all_sources_for_fragment(sys_id) or []
                # Merge FGP transcriptions as additional, distinct sources.
                if web_fgp_enabled():
                    all_sources_raw = all_sources_raw + (get_fgp_sources_for_fragment(sys_id) or [])
                # Centralized per-page filter: preserves PGP behavior;
                # FGP rows are aligned to the displayed image by the EXACT FGP
                # image number (c_number ↔ fgp_image_number_id), falling back to
                # the folio label. Both multi-IE aware via total_pages.
                _folio = displayed_folio_label(sys_id, current_p_num, total_pages)
                _img_num = displayed_fgp_image_number(sys_id, current_p_num, total_pages)
                # Pass the V0.8 page text so FGP editions align to it by textual
                # similarity (robust where folio/positional matching can't).
                all_sources = filter_sources_for_page(
                    all_sources_raw, current_p_num, _folio, _img_num,
                    page_text=current_text or '') or None
                # A result led by a scholarly transcription keeps that edition on its page
                # even where the page filter would leave it out.
                all_sources = keep_target(all_sources_raw, all_sources,
                                          _hit_scope_version(result, adv_state, page)) or None

                # Whole-MS HTR for the FGP coverage check — only when a
                # whole-document FGP edition is present (protects the hot path).
                _fgp_full_htr = None
                if all_sources and fgp_needs_full_htr(all_sources):
                    try:
                        _mpages = get_service().get_full_manuscript(sys_id) or []
                        _fgp_full_htr = "\n".join((getattr(p, 'text', '') or '') for p in _mpages)
                    except Exception:
                        _fgp_full_htr = None

                pgp_doc = get_document_for_fragment(sys_id, current_p_num)
                if pgp_doc:
                    pgpid = pgp_doc.get('pgpid')
                    pgp_metadata = {
                        'document_type': pgp_doc.get('document_type'),
                        'tags': pgp_doc.get('tags', []),
                        'description': pgp_doc.get('description'),
                        'languages_primary': pgp_doc.get('languages_primary'),
                        'languages_secondary': pgp_doc.get('languages_secondary'),
                        'inferred_date_display': pgp_doc.get('inferred_date_display'),
                        'doc_date_standard': pgp_doc.get('doc_date_standard'),
                        'doc_date_original': pgp_doc.get('doc_date_original'),
                        'inferred_date_rationale': pgp_doc.get('inferred_date_rationale'),
                        'pgp_url': pgp_doc.get('pgp_url'),
                        'pgpid': pgpid,
                    }
                    doc_relation = pgp_doc.get('doc_relation') or ''
                    is_edition = 'Edition' in doc_relation or not doc_relation
                    page_content = get_section_for_page(pgp_doc['transcription'], current_p_num) if pgp_doc.get('transcription') else None
                    if is_edition and page_content:
                        pgp_transcription = {
                            'full_content': pgp_doc['transcription'],
                            'content': page_content,
                            'attribution': pgp_doc.get('transcription_source', 'PGP'),
                            'pgp_url': pgp_doc.get('pgp_url'),
                            'pgpid': pgpid
                        }
            except Exception as pgp_err:
                logger.error(f"Advanced View: Failed to fetch PGP transcription: {pgp_err}")

        # The FL id, the volume (IE id) and the image's inputs (with the volume suffix of a
        # multi-IE manuscript), as the next result's preload takes them (_quick_view_image_inputs).
        page_idx, _img_args, ie_id = _quick_view_image_inputs(result, page, current_p_num,
                                                             adv_state.current_fl_id)
        fl_id, is_oxford, _vol_suffix = _img_args['fl_id'], _img_args['is_oxford'], _img_args['volume_suffix']

        def _browse_url() -> str:
            """Browse at the page on screen, with the matched phrase and the bar to the search's
            other results (as the card's Browse link)."""
            url = f'/browse?sys_id={sys_id}'
            if fl_id:
                url += f'&fl_id={fl_id}'
            if ie_id:
                url += f'&volume_ie={ie_id}'
            if current_p_num:
                url += f'&page={current_p_num}'
            # Carry the matched phrase.
            url += _browse_match_params(result, snippet)
            # A scholarly transcription leading this result, on its own page: that
            # edition, its exact match marked (as the card's link).
            if _hit_scope_version(result, adv_state, page):
                url = editions_browse_url(result, state.meta_mgr) or url
            return url + quick_view_trail_params(search_state, adv_state.results,
                                                 adv_state.current_result_idx, result)

        def _browse_button(url: str) -> None:
            """The header's Browse: a labelled button, its name on a phone too (the manuscript row's
            first line has room for it), the one Enter presses. A link, so that Browse is a page of its
            own (PGP data and all)."""
            label = tr('Browse the shelfmark')
            with ui.link(target=url).classes('no-underline').props(
                    f'{QUICK_VIEW_KEY_ATTR}=browse').tooltip(f'{label} (Enter)'):
                with ui.button(icon='menu_book').props(
                        f'unelevated no-caps size=sm color=primary aria-label="{label}"'):
                    ui.label(tr('Browse')).classes('q-ml-xs')
        # The image Browse shows first (quick_view_image): an aligned Cambridge image
        # before NLI's, Oxford's own; a synthetic record only a library's image.
        _img = quick_view_image(sys_id, page_idx, external=adv_state.external_images,
                                **_img_args) if sys_id else {}
        img_url = _img.get('img_url') or None
        fl_id = _img.get('katz_fl_id') or fl_id
        has_image = bool(img_url)
        image_source = _img.get('active_source', 'nli')
        adv_state.image_choice = (sys_id, page_idx, _img_args, img_url)

        def _word_places(pane, text=None):
            """A word of the text in *pane* and its place on the image beside it, as on Browse;
            *text*: what the pane has already (else ``render_text_section`` says)."""
            if page is not None and has_image and (adv_state.is_fullscreen or adv_state.show_image_panel):
                adv_state.word_places = word_positions.WordPlaces(page, _img, pane, word_positions.QUICK_VIEW)
                if text:
                    adv_state.word_places.show(text)

        _ext_images = adv_state.external_images or {}
        _own_credit, _nli_credit = (quick_view_credits(_ext_images, library_code)
                                    if _ext_images.get('sys_id') == sys_id else ('', ''))
        # (a page CUDL lacks: the Cambridge proxy serves NLI's image, under NLI's credit)
        library_image_credit = (_own_credit if image_source not in ('nli', 'oxford') and not _img.get('nli_stand_in')
                                else '')

        # Get library display name
        library_name = ''
        if library_code:
            library_name = get_library_display(library_code, short=False, lang=get_language())
        display_shelfmark = f"{library_name}, {shelfmark}" if library_name else shelfmark

        # The result's snippet stands in for a missing text only on the result's own page
        # (or when no page was fetched): on another page of the manuscript it is the hit
        # page's text, not this one's -- there Browse says "No text available".
        _on_result_page = page is None or str(page.p_num) == str(page_num)
        snippet_text = snippet.replace('*', '') if (snippet and _on_result_page) else ''

        # Use PGP transcription content if available, otherwise fall back to original.
        # PGP-first; then FGP only if it clears the coverage bar (a partial
        # /selected FGP excerpt must not default over the V0.8/HTR — same policy as
        # the browse version chooser).
        if all_sources:
            # RENDER-ONLY: PGP-first, the FGP
            # coverage/text-match rules and the search-scoped override all live
            # in ``choose_default_source``. The matched phrase IS known here (the
            # ``*...*`` snippet markers), so pass it -- this inline reader must
            # never show a transcription that lacks the hit while the card right
            # above it highlights that very hit.
            _dec = decision_for_version(all_sources, _hit_scope_version(result, adv_state, page)) or \
                choose_default_source(
                    all_sources, current_text or '',
                    full_htr_getter=lambda: _fgp_full_htr,
                    must_contain=_hit_scope_phrase(snippet, adv_state, page))
            if _dec.get('eligible') and _dec.get('source'):
                display_text = _dec['source'].get('content', current_text or '')
                if _dec['source'].get('is_fgp'):
                    display_text = _fgp_text_for_display(display_text)
            else:
                display_text = current_text or snippet_text
        elif pgp_transcription and pgp_transcription.get('content'):
            display_text = pgp_transcription['content']
        else:
            display_text = current_text or snippet_text
        reading = found_in(getattr(page, 'reading', None), result)
        if reading_leads(reading, current_text, all_sources and _dec, pgp_transcription,
                         _hit_scope_phrase(snippet, adv_state, page)):
            display_text = reading['text']
        # A redraw of the page the reader chose a version on (full screen, a late page count):
        # that version, not the default again (version_selector's reader_choice).
        reader_choice = adv_state.reader_choice
        if reader_choice is not None:
            display_text = reader_choice['text']
        shown_version = reader_choice['info'] if reader_choice is not None else None

        # The hits: the search's own pattern, else the snippet's *...* match markers.
        # A title, shelfmark or catalogue row's snippet is the page's opening, not a hit: a
        # `*note*` of its own is no search mark.
        hit_snippet = snippet if 'metadata_only' not in result and snippet_marks_hit(snippet) else None
        if hit_snippet and display_text:
            adv_state.highlight_terms = _SNIPPET_MATCH_RE.findall(hit_snippet)
        else:
            adv_state.highlight_terms = []
        adv_state.highlight_pattern = result.get('highlight_pattern') or None
        # Where its hit stands: on the result's own page, or the page a scholarly transcription's
        # hit whose page is not identified opens on (_hit_scope_version).
        adv_state.highlight_snippet = (hit_snippet
                                       if _on_result_page or _hit_scope_version(result, adv_state, page)
                                       else None)
        adv_state.highlight_crossing = bool(result.get('cross_page'))
        text_html = _apply_highlight_marks(display_text or '', adv_state.highlight_terms,
                                           adv_state.highlight_pattern, adv_state.highlight_snippet,
                                           adv_state.highlight_crossing)

        with adv_state.content_container:
            if _catalogue_lookup:
                from web.components.catalog_found import place_found_panel
                place_found_panel(_catalogue_lookup)

            # ============================================================
            # FULLSCREEN MODE - Compact layout with text and image only
            # ============================================================
            def _draw_image_card(card, on_hide=None):
                """The image's card, in the normal layout and in full screen alike (full screen had only
                zoom, one turn and reset, and no credit, until the design review of 2026-12): its head
                (zoom, turn either way, reset, the adjustments behind `tune`; ``on_hide``: Hide image at
                its end), the image and its credit."""
                # A late size for an earlier page must not attach to a redrawn card.
                adv_state.scale_root = f'qv-scale-{card.id}'
                card.classes(adv_state.scale_root)
                with ui.row().classes('w-full items-center p-3 adv-image-head').style(
                    'background: #1a1a1a; border-radius: 8px 8px 0 0;'
                ):
                    ui.label(tr('Manuscript Image')).classes('text-white font-semibold adv-image-title')
                    _quick_view_library_links(page)
                    with ui.row().classes('gap-1') as _adv_tools_row:
                        ui.button(icon='remove', on_click=lambda: ui.run_javascript('if(window.advViewer) window.advViewer.zoomOut()')).props(f'flat round size=sm text-color=white aria-label="{tr("Zoom out")}"').tooltip(tr('Zoom out'))
                        ui.label('100%').classes('adv-zoom-label text-white text-sm px-2')
                        ui.button(icon='add', on_click=lambda: ui.run_javascript('if(window.advViewer) window.advViewer.zoomIn()')).props(f'flat round size=sm text-color=white aria-label="{tr("Zoom in")}"').tooltip(tr('Zoom in'))
                        ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-600')
                        ui.button(icon='rotate_left', on_click=lambda: _adv_rotate_by(-90)).props(f'flat round size=sm text-color=white aria-label="{tr("Rotate Left")}"').tooltip(tr('Rotate Left'))
                        ui.button(icon='rotate_right', on_click=lambda: _adv_rotate_by(90)).props(f'flat round size=sm text-color=white aria-label="{tr("Rotate Right")}"').tooltip(tr('Rotate Right'))
                        ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-600')
                        ui.button(icon='restart_alt', on_click=_adv_reset_view).props(f'flat round size=sm text-color=white aria-label="{tr("Reset View")}"').tooltip(tr('Reset View'))
                    # Hide image at the head's end (it was in the manuscript row); Show image
                    # comes back at the text's head's end, where the image was. A phone's is
                    # in the ⋮. Not in full screen, which is the text and its image.
                    if on_hide is not None:
                        ui.element('div').classes('flex-grow')
                        ui.button(icon='hide_image', on_click=on_hide).props(
                            f'flat round size=sm text-color=white aria-label="{tr("Hide image")}" '
                            f'data-testid="qv-image-hide"').classes(qv.WIDE).tooltip(tr('Hide image'))

                # Image adjustment controls (hidden until `tune`)
                with ui.row().classes('w-full items-center gap-1.5 px-3 py-1 adv-image-adjust').style(
                    'background: #1a1a1a; border-top: 1px solid #333;'
                ) as _adv_adjust_row:
                    # Free rotation, whole degrees either way.
                    ui.icon('crop_rotate').classes('text-white text-sm').tooltip(tr('Rotation'))
                    adv_state.rotation_sl = ui.slider(
                        min=ROTATION_MIN, max=ROTATION_MAX, step=1, value=adv_state.rotation,
                        on_change=_adv_slider_rotation,
                    ).props(f'dark dense aria-label="{tr("Rotation")}"').classes('w-24 adv-rotate-slider').style('transition: none;')
                    # The image turns in the browser while the slider moves.
                    adv_state.rotation_sl.on('update:model-value', js_handler=(
                        '(angle) => { if (window.advViewer) window.advViewer.setRotation(angle); }'))
                    ui.label().bind_text_from(
                        adv_state.rotation_sl, 'value', backward=lambda v: f'{clamp_rotation(v)}°'
                    ).classes('text-white text-xs').style('min-width: 2.8em; direction: ltr; unicode-bidi: isolate;')
                    ui.icon('brightness_6').classes('text-white text-sm').tooltip(tr('Brightness'))
                    adv_state.brightness_sl = ui.slider(
                        min=-100, max=100, step=1, value=0,
                        on_change=lambda e: ui.run_javascript(f'if(window.advViewer) window.advViewer.setBrightness({e.value})')
                    ).props('dark dense').classes('w-20')
                    ui.icon('contrast').classes('text-white text-sm').tooltip(tr('Contrast'))
                    adv_state.contrast_sl = ui.slider(
                        min=-100, max=100, step=1, value=0,
                        on_change=lambda e: ui.run_javascript(f'if(window.advViewer) window.advViewer.setContrast({e.value})')
                    ).props('dark dense').classes('w-20')
                    ui.icon('timeline').classes('text-white text-sm').tooltip(tr('Gamma'))
                    adv_state.gamma_sl = ui.slider(
                        min=20, max=300, step=1, value=100,
                        on_change=lambda e: ui.run_javascript(f'if(window.advViewer) window.advViewer.setGamma({e.value / 100})')
                    ).props('dark dense').classes('w-20')
                    ui.button(
                        icon='exposure',
                        on_click=lambda: ui.run_javascript('if(window.advViewer) window.advViewer.toggleInvert()')
                    ).props(f'flat round size=sm text-color=white aria-label="{tr("Invert Colors")}"').tooltip(tr('Invert Colors'))
                    def _adv_reset_adj():
                        if hasattr(adv_state, 'brightness_sl'): adv_state.brightness_sl.value = 0
                        if hasattr(adv_state, 'contrast_sl'): adv_state.contrast_sl.value = 0
                        if hasattr(adv_state, 'gamma_sl'): adv_state.gamma_sl.value = 100
                        ui.run_javascript('if(window.advViewer) window.advViewer.resetAdjustments()')
                        _adv_set_rotation(0)  # the row's rotation too, the zoom kept
                    ui.button(
                        icon='restart_alt',
                        on_click=_adv_reset_adj
                    ).props(f'flat round size=sm text-color=white aria-label="{tr("Reset Image")}"').tooltip(tr('Reset Image'))
                with _adv_tools_row:
                    qv.measure_button(adv_state.scale_root)
                    ui.button(
                        icon='tune', on_click=lambda: _adv_adjust_row.classes(toggle='is-open'),
                    ).props(f'flat round size=sm text-color=white aria-label="{tr("Image adjustments")}"').tooltip(tr('Image adjustments'))

                # Image display
                # its height: common.css (beside the text, both in sight under the bars)
                image_scale.row(named=True)
                with ui.element('div').classes('adv-image-container image-container img-loading-container w-full'):
                    adv_state.image_el = ui.html(quick_view_img_html(
                        img_url, sys_id, katz_place(_img, page_idx), is_oxford=is_oxford,
                        credit_falls_back_to_nli=bool(library_image_credit),
                        rotation=adv_state.rotation, page=page, volume_suffix=_vol_suffix), sanitize=False)
                    image_scale.show(page, adv_state.scale_root)
                    ui.run_javascript('setTimeout(() => { if(window.advViewer) window.advViewer.init(); initProgressiveImages(); }, 200);')

                # Attribution footer. The image above can fall back to NLI
                # (handleImageError: Oxford proxy -> NLI manifest -> NLI
                # proxy), so the credit must be switchable, exactly as on the
                # browse page -- otherwise an NLI image keeps the Bodleian
                # credit. `switchImageCredit()` looks these attributes up by
                # `data-role="image-credit"`; there is
                # no link element here, and the helper tolerates its absence.
                _adv_credit_nli = QUICK_VIEW_NLI_CREDIT
                if _nli_credit:  # NLI's image: the catalogue's credit once known
                    _adv_credit_nli = _nli_credit
                attribution = ''
                if is_oxford:
                    attribution = OXFORD_IMAGE_CREDIT_EN if image_source == 'oxford' else _adv_credit_nli
                elif library_image_credit:  # the library's own image (Cambridge, ...)
                    attribution = library_image_credit
                elif _nli_credit:
                    attribution = _nli_credit
                elif page and page.attribution:
                    attribution = page.attribution
                else:
                    attribution = _adv_credit_nli
                # `browse-image-credit`: manuscript_viewer.js hides it (`hidden`, common.css) when no
                # source's image loads -- no image, no credit
                with ui.row().classes('w-full items-center justify-center gap-2 py-2 browse-image-credit').style(
                    'background: #2a2a2a; border-radius: 0 0 8px 8px;'
                ):
                    ui.icon('photo_library', size='xs').style('color: #888; font-size: 14px;')
                    _adv_credit_lbl = ui.label(attribution).classes('text-xs').style(
                        'color: #aaa; font-style: italic;')
                    # A library's image (Cambridge, ...) falls back to NLI's in the
                    # browser as Oxford's does: its credit must switch with it.
                    if is_oxford or library_image_credit:
                        # set directly, not escaped into a props string (which keeps `&quot;` as
                        # text): the catalogue's credits quote "Ktiv"
                        _adv_credit_lbl.props['data-role'] = 'image-credit'
                        _adv_credit_lbl.props['data-credit-oxford'] = attribution
                        _adv_credit_lbl.props['data-credit-nli'] = _adv_credit_nli
                    adv_state.image_credit_el = _adv_credit_lbl

            if adv_state.is_fullscreen:
                # Hide the info bar in fullscreen mode (common.css hides its box: .qv-fullscreen)
                adv_state.info_bar_container.clear()
                # Compact info bar
                with ui.row().classes('w-full items-center justify-between px-3 py-1 rounded-lg qv-fs-bar').style(
                    'background: var(--bg-tertiary);'
                ):
                    # Left: Shelfmark and page info (a phone: the shelfmark alone, as the manuscript row's)
                    with ui.row().classes('items-center gap-3 min-w-0 qv-fs-name'):
                        _isolated_label(display_shelfmark,
                                        classes=f'font-bold text-sm {qv.WIDE if display_shelfmark != shelfmark else ""}',
                                        style='color: var(--primary-700);', as_written=True)
                        if display_shelfmark != shelfmark:
                            _isolated_label(shelfmark, classes=f'font-bold text-sm {qv.PHONE}',
                                            style='color: var(--primary-700);', as_written=True)
                        if title:
                            # Resolve title by language
                            _bar_title = title
                            if sys_id and search_state.title_translations:
                                _bar_tt = search_state.title_translations.get(sys_id)
                                if _bar_tt:
                                    _bar_lang = get_language()
                                    _bar_title = (_bar_tt.get('english_title') or _bar_tt.get('hebrew_title') or title) if _bar_lang != 'he' else (_bar_tt.get('hebrew_title') or _bar_tt.get('english_title') or title)
                            _bar_dir = 'ltr' if get_language() != 'he' else 'rtl'
                            ui.label(f"| {_bar_title[:50]}{'...' if len(_bar_title) > 50 else ''}").classes(f'text-xs {qv.WIDE}').props('dir="auto"').style(
                                f'color: var(--text-muted); direction: {_bar_dir}; unicode-bidi: isolate;'
                            )

                    # Center: Page navigation
                    with ui.row().classes('items-center gap-2'):
                        if total_pages > 1:
                            prev_pg_btn = ui.button(
                                icon='chevron_right' if is_rtl() else 'chevron_left',
                                on_click=lambda: load_page(direction=-1)
                            ).props(f'flat round size=sm aria-label="{tr("Previous Page")}" '
                                    f'{QUICK_VIEW_KEY_ATTR}=prev-page').tooltip(
                                f'{tr("Previous Page")} ({_quick_view_key_hint(is_rtl(), forward=False, page=True)})')
                            prev_pg_btn.set_enabled(place > 1)

                            ui.label(_page_of_pages(current_p_num, last_number)).classes('text-sm font-medium')

                            next_pg_btn = ui.button(
                                icon='chevron_left' if is_rtl() else 'chevron_right',
                                on_click=lambda: load_page(direction=1)
                            ).props(f'flat round size=sm aria-label="{tr("Next Page")}" '
                                    f'{QUICK_VIEW_KEY_ATTR}=next-page').tooltip(
                                f'{tr("Next Page")} ({_quick_view_key_hint(is_rtl(), forward=True, page=True)})')
                            next_pg_btn.set_enabled(place < total_pages)
                        else:
                            ui.label(f"{tr('Page')} 1").classes('text-sm')

                    # Right: Action buttons
                    with ui.row().classes('items-center gap-1'):
                        if sys_id:
                            _browse_button(_browse_url())

                        if display_text:
                            ui.button(icon='content_copy', on_click=lambda t=display_text: copy_result_text(t)).props(f'flat round size=sm aria-label="{tr("Copy")}"').tooltip(tr('Copy'))

                        # no Exit here: the header's button above leaves full screen (and Esc presses it)

                # Two-panel layout for fullscreen
                # their height: common.css (.qv-fs-panes), under the bar; a phone's text over its image
                with ui.row().classes('w-full gap-4 flex-nowrap qv-fs-panes'):
                    # Text panel; `adv-text-scroll`: the text fills its pane (common.css), as in the normal layout
                    with ui.card().classes('flex-1 h-full overflow-hidden qv-fs-text').style('border-radius: 12px;'):
                        with ui.scroll_area().classes('w-full h-full adv-text-scroll'):
                            # an English translation chosen reads left to right, as in the normal layout
                            _fs_dir = ('direction: rtl; text-align: right; '
                                       if _quick_view_text_is_rtl(shown_version, display_text)
                                       else 'direction: ltr; text-align: left; ')
                            with ui.element('div').classes('p-6 qv-text-pad').style(
                                _fs_dir
                                + 'line-height: 2.4; font-size: 1.3rem; font-family: "SBL Hebrew", "David", serif;'
                            ) as _fs_text:
                                # The dictionary works here too; its switch is in the normal layout.
                                if dict_popover is not None:
                                    dictionaries.mark_pane(_fs_text)
                                if text_html:
                                    ui.html(text_html, sanitize=False).classes('word-places-text')
                                    _reveal_first_match(_fs_text, text_html)
                                    _word_places(_fs_text, display_text)
                                else:
                                    ui.label(tr('No text available')).style('color: var(--text-muted);')

                    # The image, with the normal layout's tools and its credit
                    if has_image and img_url:
                        with ui.card().classes('flex-1 h-full overflow-hidden qv-fs-image qv-image-card').style('border-radius: 12px;') as card:
                            _draw_image_card(card)

                return  # Exit early for fullscreen mode

            # ============================================================
            # NORMAL MODE - Compact info bar + text/image panels
            # ============================================================

            # --- Prepare enrichment data ---
            fjms_data = adv_state.fjms_data or {}
            from shared.fjms_service import get_fjms_service, merge_catalog_records, parse_textual_frame
            fjms = get_fjms_service(thread_safe=True)
            from web.components.bibliography_dialog import create_fjms_bibliography_dialog, create_nli_bibliography_dialog
            from web.components.catalog_dialog import show_catalog_dialog

            fjms_bib = fjms_data.get('bibliography', [])
            marc_bib = []
            try:
                from web.state import state as app_state
                if app_state.meta_mgr and hasattr(app_state.meta_mgr, 'nli_cache'):
                    cached = app_state.meta_mgr.nli_cache.get(sys_id, {})
                    marc_bib = cached.get('marc', {}).get('bibliography', [])
            except Exception:
                pass  # Enrichment failed for this item; continue with available data
            catalog_source_count = len(fjms_data.get('source_names', []))

            # The bars' handlers (design review 2026-12, web item 7): the manuscript row, the page's row,
            # the image's head and the phone's ⋮ share them.
            # View mode: the version on screen -- a scholarly transcription the hit opened on or the
            # reader chose, not the page's automatic text; a translation sends the page's text
            # (parallels_text). Edit mode: the page text the editor shows.
            text_for_parallels = current_text or snippet.replace('*', '') or display_text

            def _find_parallels(page_text, on_screen):
                if on_screen:
                    text = parallels_text(page_text, current_display_text.get('value'),
                                          current_display_text.get('version'))
                else:
                    # Editing: the editor's text as typed (its textarea is bound to
                    # adv_state.edit_text), not the page it started from.
                    text = parallels_text(page_text, getattr(adv_state, 'edit_text', None))
                dialog.close()
                # Kept in this browser's storage, not put in the address: a long page made
                # an address nginx refused (web/parallels_handoff.py).
                open_parallels(text)

            def _open_parallels(t=text_for_parallels, on_screen=not adv_state.edit_mode):
                _find_parallels(t, on_screen)

            adv_result_sys_id = result.get('display', {}).get('id')

            def _add_to_puzzle(sid=adv_result_sys_id, p_num=current_p_num, suffix=_vol_suffix):
                # By its place, not the locator's FL id (web/puzzle_add_link.py).
                ui.navigate.to(f'/puzzle?add={puzzle_add_param(sid, p_num, suffix)}')

            def toggle_image():
                adv_state.show_image_panel = not adv_state.show_image_panel
                render_content(result)

            # The joins, in view mode, as the version chooser and Send comment
            joins_here = bool(shelfmark) and reading_view and not adv_state.edit_mode
            _qv_joins_url = f'/joins-lab?sys_id={sys_id}'
            if adv_state.volume_ie:
                _qv_joins_url += f'&volume_ie={adv_state.volume_ie}'

            def navigate_to_join(target_shelfmark: str):
                dialog.close()
                ui.navigate.to(f'/browse?shelfmark={target_shelfmark}')

            def _open_joins():
                # in the content, not in the ⋮ menu: a dialog made in a closed menu is never shown
                with adv_state.content_container:
                    create_joins_dialog(shelfmark=shelfmark, document_id=sys_id, on_navigate=navigate_to_join,
                                        find_joins_url=_qv_joins_url)

            # === Info Bar (outside scroll area) ===
            adv_state.info_bar_container.clear()
            with adv_state.info_bar_container:
                with ui.column().classes('w-full max-w-6xl mx-auto px-4 py-2 gap-1'):
                    # The manuscript's row (design review 2026-12, web item 7): its name and title;
                    # Browse and Parallels Search (it was at the foot, as Find Parallels); the list's
                    # star; what is known of it and the joins (they were under the text). A phone: the
                    # shelfmark, Browse, the star and ⋮, then the title and what is known (common.css).
                    with ui.row().classes('w-full items-center qv-ms-row'):
                        with ui.row().classes('items-center no-wrap min-w-0 qv-ms-name'):
                            if not adv_state.edit_mode:      # as the pager: not while this page is edited
                                quick_view_shelf.draw_arrows(adv_state.shelf_beside, _step_shelf)
                            _name_style = 'color: var(--primary-700);'
                            if display_shelfmark != shelfmark:
                                # the library's name too where there is room; on a phone the shelfmark
                                # alone, never "C..."
                                _isolated_label(display_shelfmark, classes=f'text-sm font-bold truncate {qv.WIDE}',
                                                as_written=True, style=_name_style)
                                _isolated_label(shelfmark, classes=f'text-sm font-bold truncate {qv.PHONE}',
                                                as_written=True, style=_name_style)
                            else:
                                _isolated_label(display_shelfmark, classes='text-sm font-bold truncate',
                                                as_written=True, style=_name_style)
                        with ui.row().classes('items-center no-wrap gap-0 min-w-0 qv-ms-sub') as _sub:
                            # Resolve translated title for info bar — always language-aware
                            _adv_title = title
                            if sys_id and search_state.title_translations:
                                _adv_tt = search_state.title_translations.get(sys_id)
                                if _adv_tt:
                                    _lang = get_language()
                                    if _lang == 'he':
                                        _adv_title = _adv_tt.get('hebrew_title') or _adv_tt.get('english_title') or title
                                    else:
                                        _adv_title = _adv_tt.get('english_title') or _adv_tt.get('hebrew_title') or title
                            if _adv_title:
                                _adv_t_short = f'\u2014 {_adv_title[:60]}{"..." if _adv_title and len(_adv_title) > 60 else ""}'
                                _adv_orig = f'\u2014 {title[:60]}{"..." if title and len(title) > 60 else ""}' if title else ''
                                _adv_tt_resolved = search_state.title_translations.get(sys_id) if sys_id else None
                                _adv_dir = 'ltr' if (get_language() != 'he' and _adv_tt_resolved and _adv_tt_resolved.get('english_title')) else 'rtl'
                                if _adv_orig and _adv_orig != _adv_t_short:
                                    _ib_st = {'showing_original': False}
                                    with ui.row().classes('items-center gap-0 min-w-0'):
                                        _ib_lbl = ui.label(_adv_t_short).classes('text-xs truncate').props('dir="auto"').style(
                                            f'color: var(--text-muted); direction: {_adv_dir}; unicode-bidi: isolate; max-width: 350px;'
                                        )
                                        def _make_ib_toggle(lbl, orig, resolved, flag, resolved_dir):
                                            def handler():
                                                flag['showing_original'] = not flag['showing_original']
                                                _dir = 'rtl' if flag['showing_original'] else resolved_dir
                                                lbl.text = orig if flag['showing_original'] else resolved
                                                lbl.style(f'color: var(--text-muted); direction: {_dir}; unicode-bidi: isolate; max-width: 350px;')
                                            return handler
                                        ui.button(icon='swap_horiz').props(
                                            f'flat dense round size=xs aria-label="{tr("Show original title")}"'
                                        ).style(
                                            'min-width: 18px; min-height: 18px; padding: 0; opacity: 0.4;'
                                        ).tooltip(tr('Show original title')).on(
                                            'click.stop', _make_ib_toggle(_ib_lbl, _adv_orig, _adv_t_short, _ib_st, _adv_dir)
                                        )
                                else:       # one title: its own letters say which way it runs
                                    ui.label(_adv_t_short).classes(
                                        'text-xs truncate'
                                    ).props('dir="auto"').style('color: var(--text-muted); unicode-bidi: isolate; max-width: 350px;')

                        qv.drop_if_empty(_sub)
                        ui.element('div').classes('qv-ms-grow')

                        with ui.row().classes('items-center no-wrap qv-ms-go'):
                            if sys_id:
                                _browse_button(_browse_url())
                            if text_for_parallels:
                                ui.button(tr('Parallels Search'), icon=tool_icon('parallels'), on_click=_open_parallels).props(
                                    f'outline dense no-caps size=sm color=primary aria-label="{tr("Parallels Search")}" '
                                    f'data-testid="qv-parallels"').classes(qv.WIDE).tooltip(tr('Search for Parallels'))

                            def make_add_handler(r):
                                def handler():
                                    show_add_to_list_dialog(r)
                                return handler
                            adv_result_in_list = state.lists_mgr and adv_result_sys_id and state.lists_mgr.is_item_in_any_list(adv_result_sys_id)
                            ui.button(icon='star' if adv_result_in_list else 'star_border', on_click=make_add_handler(result)).props(
                                f'flat round size=sm aria-label="{tr("In List") if adv_result_in_list else tr("Add to List")}"'
                            ).style('color: var(--accent-amber);').tooltip(tr('In List') if adv_result_in_list else tr('Add to List'))

                            # A phone's ⋮: what a wider screen has in sight on this row, the page's row
                            # and the image's head
                            _more = []
                            if text_for_parallels:
                                _more.append((tr('Parallels Search'), tool_icon('parallels'), _open_parallels))
                            if WEB_PUZZLE_ENABLED:
                                _more.append((tr('Add to Puzzle'), tool_icon('puzzle'), _add_to_puzzle))
                            if has_image:
                                _more.append((tr('Hide image'), 'hide_image', toggle_image) if adv_state.show_image_panel
                                             else (tr('Show image'), 'image', toggle_image))
                            if joins_here:
                                _more.append((tr('Joined Fragments'), tool_icon('joins'), _open_joins))
                            qv.more_menu(_more)

                        with ui.row().classes('items-center qv-ms-facts') as _facts:
                            # Bibliography / Catalog buttons
                            if fjms_bib:
                                fjms_dlg = create_fjms_bibliography_dialog(
                                    fjms_bib, sys_id, shelfmark=shelfmark or '',
                                )
                                ui.button(
                                    f'{tr("Bib")} ({len(fjms_bib)})',
                                    icon='menu_book', on_click=fjms_dlg.open,
                                ).props('outline dense no-caps size=sm').classes('text-xs').tooltip(tr('Bibliography FJMS'))
                            if marc_bib:
                                nli_dlg = create_nli_bibliography_dialog(
                                    marc_bib, sys_id, shelfmark=shelfmark or '',
                                )
                                ui.button(
                                    f'{tr("Ktiv")} ({len(marc_bib)})',
                                    icon='menu_book', on_click=nli_dlg.open,
                                ).props('outline dense no-caps size=sm').classes('text-xs').tooltip(tr('Bibliography Ktiv'))
                            if catalog_source_count > 0:
                                ui.button(
                                    f'{tr("Catalog rec.")} ({catalog_source_count})',
                                    icon='description',
                                    on_click=lambda s=sys_id, sm=shelfmark or '': show_catalog_dialog(s, sm, fjms),
                                ).props('outline dense no-caps size=sm').classes('text-xs').tooltip(tr('Catalog Records'))

                            # PGP expander button
                            if pgp_metadata:
                                ui.button(
                                    'PGP', icon='verified',
                                    on_click=lambda: _open_info_section('pgp'),
                                ).props('outline dense no-caps size=sm color=green').classes('text-xs')

                            # FJMS expander button
                            catalog_records = fjms_data.get('catalog_records')
                            if catalog_records:
                                ui.button(
                                    'FJMS', icon='library_books',
                                    on_click=lambda: _open_info_section('fjms'),
                                ).props('outline dense no-caps size=sm color=purple').classes('text-xs')

                            # The joins with this manuscript (a phone: in the ⋮)
                            if joins_here:
                                from web.components import create_joins_button
                                create_joins_button(
                                    shelfmark=shelfmark,
                                    document_id=sys_id,
                                    on_navigate=navigate_to_join,
                                    find_joins_url=_qv_joins_url,
                                    label=tr('Joins'),
                                ).classes(f'text-xs {qv.WIDE}').props(remove='flat').props(
                                    'outline data-testid="qv-joins"')
                        qv.drop_if_empty(_facts)

                    # The page's line (design review 2026-12, web item 7): previous, the page, next (they
                    # turn the image too), its words, Add to Puzzle (this page among its fragments; a
                    # phone's is in the ⋮); then the subjects and the printed mark. The pager and the words
                    # were the text's head's, the puzzle the manuscript row's; the source is the text's
                    # head's now, the result's number the green bar's. No pager while editing: the page's
                    # own text is being edited.
                    domains = fjms_data.get('domains')
                    printed = bool(adv_state.current_sys_id and adv_state.current_sys_id in search_state.printed_ids)
                    with ui.row().classes('w-full items-center qv-page-row'):
                        if total_pages > 1 and not adv_state.edit_mode:
                            with ui.row().classes('items-center no-wrap qv-pager').props('role="group"'):
                                prev_page_btn = ui.button(
                                    icon='chevron_right' if is_rtl() else 'chevron_left',
                                    on_click=lambda: load_page(direction=-1)
                                ).props(f'flat round dense aria-label="{tr("Previous Page")}" '
                                        f'{QUICK_VIEW_KEY_ATTR}=prev-page').tooltip(
                                    f'{tr("Previous Page")} '
                                    f'({_quick_view_key_hint(is_rtl(), forward=False, page=True)})')
                                prev_page_btn.set_enabled(place > 1)

                                page_input = ui.number(value=current_p_num, min=1, max=last_number).classes(
                                    'qv-page-input').props(f'dense outlined aria-label="{tr("Page")}"')
                                ui.label(f"/ {last_number}").classes('text-sm').style('color: var(--text-secondary);')

                                async def go_to_page():
                                    try:
                                        p = int(page_input.value) if page_input.value else 1
                                        p = max(1, min(last_number, p))
                                        await load_page(p_num=p)
                                    except (ValueError, TypeError):
                                        pass
                                page_input.on('keydown.enter', lambda: go_to_page()).props('enterkeyhint=go')

                                next_page_btn = ui.button(
                                    icon='chevron_left' if is_rtl() else 'chevron_right',
                                    on_click=lambda: load_page(direction=1)
                                ).props(f'flat round dense aria-label="{tr("Next Page")}" '
                                        f'{QUICK_VIEW_KEY_ATTR}=next-page').tooltip(
                                    f'{tr("Next Page")} '
                                    f'({_quick_view_key_hint(is_rtl(), forward=True, page=True)})')
                                next_page_btn.set_enabled(place < total_pages)
                        else:
                            ui.label(f"{tr('Page')} {current_p_num}").classes('text-sm font-medium qv-page-name')
                        if display_text:
                            word_count = len(display_text.split())
                            ui.label(f"{word_count} {tr('words')}").classes('text-xs qv-page-words')
                        if WEB_PUZZLE_ENABLED:
                            ui.button(tr('Puzzle'), icon=tool_icon('puzzle'), on_click=_add_to_puzzle).props(
                                f'flat dense no-caps size=sm aria-label="{tr("Add to Puzzle")}" data-testid="qv-puzzle"'
                            ).classes(f'text-primary {qv.WIDE}').tooltip(tr('Add to Puzzle'))
                        if domains or printed:
                            ui.element('div').classes('qv-page-grow')
                            with ui.row().classes('items-center gap-2 flex-wrap qv-ms-tags'):
                                if domains:
                                    lang = get_language()
                                    all_domain_names = {d['domain'] for d in domains}
                                    _shown_names = set()
                                    for dom in domains:
                                        parent = dom.get('parent_domain')
                                        if parent and parent in all_domain_names and parent != dom['domain']:
                                            continue
                                        display_name = dom['domain_heb'] if lang == 'he' else dom['domain']
                                        if dom['domain'] in _shown_names:
                                            continue   # one subject twice (Piyyut, with two Hebrew names): once
                                        _shown_names.add(dom['domain'])
                                        ui.link(
                                            display_name,
                                            f'/search?domain={quote(dom["domain"])}'
                                        ).classes('text-xs px-2 py-0.5 rounded-full no-underline').style(
                                            'background: #f3e8ff; color: #7c3aed;'
                                        )

                                # Printed material indicator in advanced view
                                if printed:
                                    from shared.fjms_service import PRINTED_BADGE_COLORS, PRINTED_LABEL_EN, PRINTED_LABEL_HE
                                    from web.translations import get_language as _get_lang
                                    _bg, _fg = PRINTED_BADGE_COLORS
                                    _plabel = PRINTED_LABEL_HE if _get_lang() == 'he' else PRINTED_LABEL_EN
                                    with ui.element('div').classes('flex items-center gap-1 px-2 py-0.5 rounded-full').style(
                                        f'background: {_bg}; color: {_fg};'
                                    ):
                                        ui.icon('print').classes('text-xs')
                                        ui.label(_plabel).classes('text-xs font-medium')

            # Phone: one panel at a time -- Text,
            # Image, Info -- from tabs that common.css shows under 640px only;
            # wider screens keep text and image side by side and never see them.
            _active_tab = getattr(adv_state, 'active_tab', 'text') or 'text'
            if _active_tab == 'image' and not (adv_state.show_image_panel and has_image and img_url):
                _active_tab = 'text'
            # The Info tab: PGP's and FJMS's details (its Browse, Find Parallels and Copy Text are in the
            # bars now, design review 2026-12): none, no tab
            _has_info = bool(pgp_metadata or fjms_data.get('catalog_records'))
            if _active_tab == 'info' and not _has_info:
                _active_tab = 'text'

            def _set_adv_tab(value):
                _dict_hide()   # another tab: the text, and the word looked up, are out of sight
                adv_state.active_tab = value
                adv_state.content_container.classes(
                    remove='adv-tab-text adv-tab-image adv-tab-info', add=f'adv-tab-{value}')

            adv_state.content_container.classes(
                remove='adv-tab-text adv-tab-image adv-tab-info', add=f'adv-tab-{_active_tab}')
            with ui.tabs(value=_active_tab, on_change=lambda e: _set_adv_tab(e.value)).classes(
                'w-full adv-tabs'
            ).props('dense inline-label no-caps active-color=primary indicator-color=primary align=justify') as adv_tabs:
                ui.tab('text', label=tr('Text'), icon='notes')
                if adv_state.show_image_panel and has_image and img_url:
                    ui.tab('image', label=tr('Image'), icon='image')
                if _has_info:
                    ui.tab('info', label=tr('Info'), icon='info')

            # === Two-Panel Layout: Text + Image ===
            with ui.row().classes('w-full gap-4 flex-wrap lg:flex-nowrap'):
                # Left Panel: Text content with inline editing
                text_panel_classes = 'flex-1 min-w-[300px]' if adv_state.show_image_panel and has_image else 'w-full'

                # Edit mode border styling
                panel_border = ''
                if adv_state.edit_mode:
                    panel_border = 'border: 3px solid #27ae60;' if adv_state.draft_saved else 'border: 3px solid #f39c12;'

                with ui.column().classes(text_panel_classes + ' gap-4 adv-text-col'):

                    # Define text container and render function at this scope for version switching
                    text_content_container = None
                    dict_pane_on = False   # the reader's dictionary switch, once the pane is marked
                    # 'version': the chooser's choice once the reader (or its loader) makes one,
                    # for Find Parallels (shared/edition_target.py::parallels_text).
                    current_display_text = {'value': display_text, 'html': text_html, 'version': shown_version}
                    async def _copy_page_text():
                        # View mode: the version on screen (handle_version_change updates
                        # current_display_text['value']). Edit mode: the editor's text as typed (its
                        # textarea is bound to adv_state.edit_text). The text's head has the one, the
                        # edit bar the other (they were Copy Text at the foot, design review 2026-12).
                        # Nothing on screen (a page without text, an editor cleared) copies nothing,
                        # "No text to copy": never the hit's snippet, another page's text.
                        on_screen = adv_state.edit_text if adv_state.edit_mode else current_display_text.get('value')
                        await copy_result_text(on_screen or '')

                    def render_text_section(html_to_render: str):
                        """Render pre-formatted HTML text content + optional line-number gutter.

                        Quick View always passes pre-built highlight HTML from the
                        module-level _apply_highlight_marks (escaped by construction); the line
                        count is taken from the SOURCE text (current_display_text['value']),
                        not from the rendered HTML.
                        """
                        from web.safe_storage import safe_user_get
                        from web.pages.browse import _render_line_numbered_html
                        nonlocal text_content_container
                        if text_content_container is None:
                            return
                        # Every redraw of the text (a version, the line-number toggle) removes the word
                        # the dictionary panel looked up: hide it and make its lookup stale.
                        _dict_hide()
                        # Line numbers ON by default; coerced to bool against type drift.
                        show_ln = bool(safe_user_get('ui.show_line_numbers', True))
                        source_text = current_display_text.get('value') or ''
                        text_content_container.clear()
                        with text_content_container:
                            # As tall as the screen allows beside the image (common.css): a scroll
                            # area is 16rem tall unless told otherwise.
                            with ui.scroll_area().classes('w-full adv-text-scroll'):
                                if source_text or html_to_render:
                                    html_str = _render_line_numbered_html(
                                        text=source_text,
                                        highlight_html=html_to_render or '',
                                        line_height="2.4",
                                        font_size="1.2rem",
                                        show_line_numbers=show_ln,
                                        rtl=_quick_view_text_is_rtl(current_display_text.get('version'),
                                                                    source_text),
                                        # A translation stays translatable; a transcription not.
                                        verbatim=not (current_display_text.get('version') or {}).get(
                                            'is_translation'),
                                    )
                                    with ui.element('div').classes('p-6 qv-text-pad'):
                                        ui.html(html_str, sanitize=False)
                                else:
                                    # a page with no automatic text and no edition (or that text chosen)
                                    ui.label(tr('No text available')).classes('p-6').style('color: var(--text-muted);')
                        text_content_container.update()
                        # Drawn anew, the pane is back at its top: the first match in sight instead.
                        if adv_state.word_places is not None:
                            adv_state.word_places.show(source_text)
                        _reveal_first_match(text_content_container, html_to_render)

                    # Page Text Section with inline editing. Built on a page with a reading view
                    # even when nothing is shown yet: the chooser's default renders into it.
                    if display_text or adv_state.edit_mode or reading_view:
                        with ui.card().classes('w-full qv-text-card').style(f'border-radius: 16px; {panel_border}'):

                            if adv_state.edit_mode:
                                # === EDIT MODE ===
                                # Edit toolbar
                                with ui.row().classes('w-full items-center justify-between p-3 bg-gray-100 border-b'):
                                    with ui.row().classes('items-center gap-2'):
                                        ui.icon('edit').classes('text-primary')
                                        ui.label(tr('Edit Mode')).classes('font-bold')
                                        if adv_state.draft_saved:
                                            ui.label(tr('Saved')).classes('text-green-600 text-sm font-bold')
                                        else:
                                            ui.label(tr('Unsaved')).classes('text-orange-600 text-sm')

                                    with ui.row().classes('gap-2'):
                                        ui.button(icon='content_copy', on_click=_copy_page_text).props(
                                            f'flat round dense aria-label="{tr("Copy Text")}"').tooltip(tr('Copy Text'))
                                        ui.button(tr('Cancel'), icon='close', on_click=lambda: cancel_edit(result)).props('flat dense color=grey')
                                        ui.button(tr('Save'), icon='save', on_click=lambda: save_draft(sys_id, shelfmark, current_p_num, current_text or '')).props('flat dense color=primary')
                                        ui.button(tr('Submit'), on_click=lambda: submit_correction(sys_id, shelfmark, current_p_num, current_text or '', result)).props('unelevated dense color=green')

                                # Editable textarea
                                textarea = ui.textarea(value=adv_state.edit_text).classes('w-full').props(
                                    'borderless autofocus'
                                ).style(
                                    'direction: rtl; text-align: right; resize: none; min-height: 400px; padding: 16px; '
                                    'font-family: "SBL Hebrew", "David", serif; font-size: 1.2rem; line-height: 2;'
                                )
                                textarea.bind_value(adv_state, 'edit_text')

                                def on_edit_change():
                                    if adv_state.draft_saved:
                                        adv_state.draft_saved = False
                                textarea.on('input', on_edit_change)

                                # Notes field
                                with ui.expansion(tr('Add Notes'), icon='note_add').classes('w-full border-t'):
                                    ui.textarea(value=adv_state.edit_notes, placeholder=tr('Notes about your correction')).bind_value(adv_state, 'edit_notes').classes('w-full').props('outlined dense').style('direction: rtl;')

                            else:
                                # === VIEW MODE ===
                                # The text's head (design review 2026-12, web item 7), as Browse's: the
                                # version (the source, the chooser and its help) and the dictionaries, then
                                # what is done with the text (copy, Edit, Send comment), and the line numbers'
                                # button above the numbers. The chooser, the dictionaries and Send comment
                                # were in a row under the text, the page's name and pager here: they are the
                                # page's row now.
                                with ui.row().classes('w-full items-center qv-text-head'):
                                    version_g, display_g, acts_g, lines_g = qv.text_head_groups()
                                    # The image hidden, the way back where it was: at this head's end, on
                                    # the image's side (the image is after the text), its name in words
                                    if has_image and not adv_state.show_image_panel:
                                        ui.button(tr('Show image'), icon='image', on_click=toggle_image).props(
                                            f'flat dense no-caps size=sm aria-label="{tr("Show image")}" '
                                            f'data-testid="qv-text-show-image"'
                                        ).classes('text-primary qv-text-show-image').tooltip(tr('Show image'))
                                # While the dictionaries are on, what a click on a word does and "type a
                                # word": a small row under the head, above the text
                                dict_hint_row = None
                                if dict_popover is not None and reading_view:
                                    from web.components.blau_panel import HINT_ROW_CLASS
                                    dict_hint_row = ui.row().classes(f'w-full items-center no-wrap {HINT_ROW_CLASS}')

                                source_chip = source_chip_label = None
                                with version_g:
                                    # the result's source, the version the search found the hit in (it was a
                                    # chip under the shelfmark); beside the chooser only where it is not the
                                    # version on screen (below)
                                    if source:
                                        # its colours: common.css (.qv-source), legible in every theme
                                        with ui.element('div').classes(
                                                'flex items-center gap-1 px-2 py-0.5 rounded-full qv-source') as source_chip:
                                            ui.icon('source').classes('text-xs')
                                            source_chip_label = ui.label(source_chip_text(
                                                matched_source_names(result), '')).classes('text-xs font-medium')

                                with lines_g:
                                    def _toggle_quick_view_line_numbers():
                                        from web.safe_storage import safe_user_get, safe_user_set
                                        current = bool(safe_user_get('ui.show_line_numbers', True))
                                        safe_user_set('ui.show_line_numbers', not current)
                                        render_text_section(current_display_text.get('html', ''))

                                    ui.button(
                                        icon='format_list_numbered',
                                        on_click=_toggle_quick_view_line_numbers,
                                    ).props(f'flat round dense aria-label="{tr("Toggle line numbers")}"').tooltip(tr('Toggle line numbers'))

                                with acts_g:
                                    ui.button(icon='content_copy', on_click=_copy_page_text).props(
                                        f'flat round dense aria-label="{tr("Copy Text")}"').tooltip(tr('Copy Text'))
                                    # Edit starts from the automatic text -- empty on a page without
                                    # one -- and is saved as the reader's version, as in Browse (GS-277).
                                    # Edit and Comment or ask keep their words where there is room; a phone
                                    # has their icons, each keeping its name.
                                    if reading_view:
                                        ui.button(tr('Edit'), icon='edit', on_click=lambda: toggle_edit_mode(current_text or '')).props(
                                            f'flat dense no-caps size=sm aria-label="{tr("Edit")}"'
                                        ).classes(f'text-primary {qv.ICON_COLLAPSE}').tooltip(tr('Edit Transcription'))

                                # Text content - create container (same scope as outer text_content_container)
                                text_content_container = ui.element('div').classes('w-full qv-text-body')
                                # The dictionary lookup's marks (they survive the text's redraws).
                                if dict_popover is not None:
                                    dict_pane_on = dictionaries.mark_pane(text_content_container)

                                # A word of the text and its place on the image, as on Browse
                                _word_places(text_content_container)

                                # Initial render (use highlighted HTML)
                                render_text_section(text_html)

                                # The version chooser, Send comment and the dictionaries: drawn into the head
                                # once the text is (the chooser's default renders into it)
                                if reading_view:
                                    from web.components import create_version_selector, create_comment_button
                                    def handle_version_change(new_text: str, version_info: dict):
                                        """Handle version selection - update displayed text."""
                                        if (adv_state.result_seq, adv_state.page_seq) != drawn_for or _dialog_gone():
                                            # The chooser of a page or result already left (its controls stay
                                            # until the next one is drawn): its choice is not the new page's.
                                            return
                                        if version_info.get('is_fgp') or version_info.get('source') == 'fgp':
                                            new_text = _fgp_text_for_display(new_text)
                                        current_display_text['value'] = new_text
                                        current_display_text['version'] = version_info
                                        if not version_info.get('is_default'):
                                            # The reader's own: a redraw of this page keeps it (full screen, a
                                            # late page count); the chooser's default is not kept.
                                            adv_state.reader_choice = {'text': new_text, 'info': version_info}
                                        # Re-apply search term highlighting to new version text
                                        new_html = _apply_highlight_marks(new_text or '', adv_state.highlight_terms,
                                                                          adv_state.highlight_pattern,
                                                                          adv_state.highlight_snippet,
                                                                          adv_state.highlight_crossing)
                                        current_display_text['html'] = new_html
                                        render_text_section(new_html)
                                        source = version_info.get('source', 'unknown')

                                        if source == 'pgp':
                                            attribution = version_info.get('attribution', 'PGP')
                                            ui.notify(f"{tr('PGP Transcription')} - {attribution}", type='positive')
                                        elif source == 'translation':
                                            attribution = version_info.get('attribution', '')
                                            language = version_info.get('language', '')
                                            ui.notify(f"{language} {tr('Translation')} - {attribution}", type='info')
                                        elif source == 'user' and version_info.get('author'):
                                            ui.notify(f"{tr('Showing version by')} {version_info.get('author')}", type='info')
                                        elif source in ('V0.7', 'V0.8'):
                                            ui.notify(f"{tr('Showing')} {shown_source_name(source)}", type='info')

                                    with version_g:
                                        _chooser_box = create_version_selector(
                                            document_id=sys_id,
                                            page_number=current_p_num,
                                            original_text=current_text or '',
                                            on_version_change=handle_version_change,
                                            pgp_transcription=pgp_transcription,
                                            all_sources=all_sources,
                                            full_original_text=_fgp_full_htr,
                                            # The SAME
                                            # phrase the initial `display_text` decision above used.
                                            # Without it the selector's delayed loader re-ran the
                                            # chooser under plain PGP-first precedence and, ~0.1 s
                                            # later, replaced the hit-containing text with a
                                            # transcription that does not contain the hit.
                                            must_contain=_hit_scope_phrase(snippet, adv_state, page),
                                            prefer_version=_hit_scope_version(result, adv_state, page),
                                            reader_choice=adv_state.reader_choice,
                                            reading=reading,
                                            published=published_text(getattr(page, 'uid', None)),
                                        )
                                    _source_chip_follows(source_chip, source_chip_label, _chooser_box, matched_source_names(result))

                                    with acts_g:
                                        create_comment_button(
                                            document_id=sys_id,
                                            page_number=current_p_num,
                                            shelfmark=shelfmark,
                                            size='sm'
                                        ).classes(qv.ICON_COLLAPSE).props('no-caps')

                                    if adv_state.word_places is not None:
                                        with display_g:
                                            adv_state.word_places.switch()
                                    # The dictionary switch, its hint and the "type a word" button, as in Browse.
                                    if dict_popover is not None:
                                        with display_g:
                                            dictionaries.switch(text_content_container, dict_popover, dict_pane_on,
                                                                hint_row=dict_hint_row)
                                qv.drop_if_empty(display_g)

                # Right Panel: Image viewer (toggleable)
                if adv_state.show_image_panel and has_image and img_url:
                    with ui.column().classes('flex-1 min-w-[300px] adv-image-col'):
                        with ui.card().classes('w-full qv-image-card').style('border-radius: 16px; overflow: hidden;') as card:
                            _draw_image_card(card, on_hide=toggle_image)

    # Initial load (use current_result_idx which handles standalone mode)

            # (moved below the panels: catalog info is a collapsed bar at the foot; on a phone it is the Info tab)
            # === Expandable PGP Metadata (inside scroll area, collapsed) ===
            if pgp_metadata:
                with ui.expansion(group='enrichment').classes('w-full pgp-expand adv-info').style(
                    'border-left: 3px solid #27ae60; border-radius: 8px; margin-bottom: 4px;'
                ).props(f'dense header-class="text-xs font-bold" label="{tr("PGP Details")}"') as _pgp_section:
                    _info_section_in_sight('pgp', _pgp_section)
                    with ui.row().classes('gap-6 flex-wrap'):
                        doc_type = pgp_metadata.get('document_type')
                        lang_primary = pgp_metadata.get('languages_primary')
                        if doc_type or lang_primary:
                            with ui.column().classes('gap-1'):
                                ui.label(tr('Document Type')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                type_parts = [p for p in [doc_type, lang_primary, pgp_metadata.get('languages_secondary')] if p]
                                _type_text = ' \u00b7 '.join(type_parts)
                                # Show pre-computed document_type_he when UI is Hebrew
                                _adv_type_he = None
                                _pgpid_for_type = pgp_metadata.get('pgpid')
                                _show_type_trans = _safe_get('show_translations', False)
                                _type_lang = get_language()
                                if _show_type_trans and _type_lang == 'he' and _pgpid_for_type and search_state.translation_data:
                                    _type_trans = search_state.translation_data.get(sys_id)
                                    if _type_trans:
                                        _adv_type_he = _type_trans.get('document_type_he')
                                if _adv_type_he:
                                    _type_st = {'showing_original': False, 'label': None, 'badge': None}
                                    def _make_type_toggle(st, orig, trans):
                                        def handler():
                                            st['showing_original'] = not st['showing_original']
                                            if st['showing_original']:
                                                st['label'].set_text(orig)
                                                st['label'].style('color: var(--text-primary); direction: ltr;')
                                                st['badge'].set_text(tr('Original'))
                                            else:
                                                st['label'].set_text(trans)
                                                st['label'].style('color: var(--text-primary); direction: rtl;')
                                                st['badge'].set_text(tr('Translated'))
                                        return handler
                                    _type_handler = _make_type_toggle(_type_st, _type_text, _adv_type_he)
                                    with ui.row().classes('items-center gap-1'):
                                        _type_st['label'] = ui.label(_adv_type_he).classes('text-sm').style('color: var(--text-primary); direction: rtl;')
                                        _type_st['badge'] = ui.button(tr('Translated'), on_click=_type_handler).props('flat dense no-caps size=xs').classes('text-xs px-1 py-0 rounded shrink-0').style(
                                            'background: #e0f2fe; color: #0369a1; font-style: italic; font-size: 0.65rem; min-height: 0; line-height: 1.2;'
                                        )
                                else:
                                    ui.label(_type_text).classes('text-sm').style('color: var(--text-primary);')

                        inferred_display = pgp_metadata.get('inferred_date_display')
                        doc_date_standard = pgp_metadata.get('doc_date_standard')
                        doc_date_original = pgp_metadata.get('doc_date_original')
                        if inferred_display or doc_date_standard or doc_date_original:
                            with ui.column().classes('gap-1'):
                                ui.label(tr('Date')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                primary_date = inferred_display or doc_date_standard
                                if primary_date:
                                    ui.label(primary_date).classes('text-sm').style('color: var(--text-primary);')
                                if doc_date_original and doc_date_original != primary_date:
                                    ui.label(f"({doc_date_original})").classes('text-xs').style('color: var(--text-tertiary);')

                    tags = pgp_metadata.get('tags', [])
                    if tags:
                        with ui.row().classes('gap-1 flex-wrap mt-2'):
                            for tag in tags:
                                ui.badge(tag, color='green').props('outline clickable').classes(
                                    'text-xs cursor-pointer'
                                ).on('click', lambda t=tag: (dialog.close(), ui.navigate.to(f'/search?tag={quote(t)}')))

                    description = (pgp_metadata.get('description') or '').strip()
                    if description:
                        with ui.column().classes('gap-1 mt-2'):
                            ui.label(tr('Description')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            # Show translated description when toggle is on and UI is Hebrew
                            _show_trans_adv = _safe_get('show_translations', False)
                            _adv_pgpid = pgp_metadata.get('pgpid')
                            _adv_trans_he = None
                            _adv_lang = get_language()
                            if _show_trans_adv and _adv_lang == 'he' and _adv_pgpid:
                                try:
                                    from shared.translation_service import TranslationService
                                    _tsvc_adv = TranslationService(thread_safe=True)
                                    _adv_trans_he = _tsvc_adv.get_pgp_description_he(_adv_pgpid)
                                    _tsvc_adv.close()
                                except Exception:
                                    pass  # Translation lookup failed; continue without translation
                            if _adv_trans_he:
                                _adv_st = {'showing_original': False, 'label': None, 'badge': None}
                                def _make_adv_toggle(st, orig, trans):
                                    def handler():
                                        st['showing_original'] = not st['showing_original']
                                        if st['showing_original']:
                                            st['label'].set_text(orig)
                                            st['label'].style('color: var(--text-primary); direction: ltr; white-space: pre-wrap;')
                                            st['badge'].set_text(tr('Original'))
                                        else:
                                            st['label'].set_text(trans)
                                            st['label'].style('color: var(--text-primary); direction: rtl; white-space: pre-wrap;')
                                            st['badge'].set_text(tr('Translated'))
                                    return handler
                                _adv_handler = _make_adv_toggle(_adv_st, description, _adv_trans_he)
                                with ui.row().classes('w-full items-start gap-1'):
                                    _adv_st['label'] = ui.label(_adv_trans_he).classes('flex-1 text-sm whitespace-pre-wrap').style(
                                        'color: var(--text-primary); direction: rtl;'
                                    )
                                    _adv_st['badge'] = ui.button(tr('Translated'), on_click=_adv_handler).props('flat dense no-caps size=xs').classes('text-xs px-1 py-0 rounded shrink-0 self-start mt-1').style(
                                        'background: #e0f2fe; color: #0369a1; font-style: italic; font-size: 0.65rem; min-height: 0; line-height: 1.2;'
                                    )
                                    from web.components.translation_report import create_report_button
                                    create_report_button(
                                        dataset='pgp', record_id=str(_adv_pgpid),
                                        field_name='description', direction='en2he',
                                        source_text=description, translated_text=_adv_trans_he,
                                    )
                            else:
                                ui.label(description).classes('text-sm whitespace-pre-wrap').style('color: var(--text-primary);')

                    if pgp_metadata.get('pgp_url'):
                        ui.link(tr('View on PGP'), pgp_metadata['pgp_url'], new_tab=True).classes(
                            'text-xs mt-2'
                        ).style('color: var(--primary-600);')

            # === Expandable FJMS Catalog (inside scroll area, collapsed) ===
            catalog_records = fjms_data.get('catalog_records')
            if catalog_records:
                with ui.expansion(group='enrichment').classes('w-full fjms-expand adv-info').style(
                    'border-left: 3px solid #9b59b6; border-radius: 8px; margin-bottom: 4px;'
                ).props(f'dense header-class="text-xs font-bold" label="{tr("FJMS Details")}"') as _fjms_section:
                    _info_section_in_sight('fjms', _fjms_section)
                    merged = merge_catalog_records(catalog_records)
                    lang = get_language()

                    fjms_title = merged.get('title_heb') if lang == 'he' else merged.get('title')
                    if fjms_title and fjms_title.strip():
                        with ui.row().classes('gap-1 items-baseline'):
                            ui.label(tr('Title')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            ui.label(fjms_title).classes('text-sm').style('color: var(--text-primary);')

                    if merged.get('author_text') and merged['author_text'].strip():
                        with ui.row().classes('gap-1 items-baseline'):
                            ui.label(tr('Author')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            ui.label(merged['author_text']).classes('text-sm').style('color: var(--text-primary);')

                    date_val = merged.get('copy_date')
                    place_val = merged.get('copy_place')
                    if date_val or place_val:
                        with ui.row().classes('gap-4'):
                            if date_val:
                                with ui.row().classes('gap-1 items-baseline'):
                                    ui.label(tr('Copy Date')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                    ui.label(str(date_val)).classes('text-sm').style('color: var(--text-primary);')
                            if place_val:
                                with ui.row().classes('gap-1 items-baseline'):
                                    ui.label(tr('Place')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                    ui.label(place_val).classes('text-sm').style('color: var(--text-primary);')

                    frames = merged.get('textual_frames', [])
                    if frames:
                        ui.label(tr('Content Identification')).classes('text-xs font-bold mt-2').style('color: var(--text-secondary);')
                        max_initial = 10
                        show_frames = frames[:max_initial] if len(frames) > max_initial else frames
                        for frame in show_frames:
                            text_f = frame.get('heb') if lang == 'he' else frame.get('eng')
                            if not text_f or not text_f.strip():
                                text_f = frame.get('eng') if lang == 'he' else frame.get('heb')
                            if text_f and text_f.strip():
                                category, content = parse_textual_frame(text_f)
                                source_name = frame.get('source_name_heb') if lang == 'he' else frame.get('source_name')
                                with ui.row().classes('gap-1 items-baseline'):
                                    if category:
                                        ui.label(category).classes('text-xs font-bold').style('color: #9b59b6;')
                                        ui.label(content).classes('text-sm').style('color: var(--text-primary);')
                                    else:
                                        ui.label(text_f).classes('text-sm').style('color: var(--text-primary);')
                                    if source_name and source_name.strip():
                                        ui.label(f'({source_name})').classes('text-xs').style('color: var(--text-tertiary);')
                        if len(frames) > max_initial:
                            remaining = frames[max_initial:]
                            with ui.expansion(f'{tr("Show all")} {len(frames)} {tr("identifications")}').classes('text-xs'):
                                for frame in remaining:
                                    text_f = frame.get('heb') if lang == 'he' else frame.get('eng')
                                    if not text_f or not text_f.strip():
                                        text_f = frame.get('eng') if lang == 'he' else frame.get('heb')
                                    if text_f and text_f.strip():
                                        category, content = parse_textual_frame(text_f)
                                        source_name = frame.get('source_name_heb') if lang == 'he' else frame.get('source_name')
                                        with ui.row().classes('gap-1 items-baseline'):
                                            if category:
                                                ui.label(category).classes('text-xs font-bold').style('color: #9b59b6;')
                                                ui.label(content).classes('text-sm').style('color: var(--text-primary);')
                                            else:
                                                ui.label(text_f).classes('text-sm').style('color: var(--text-primary);')
                                            if source_name and source_name.strip():
                                                ui.label(f'({source_name})').classes('text-xs').style('color: var(--text-tertiary);')

                    cat_refs = fjms_data.get('catalog_refs')
                    if cat_refs:
                        ui.label(tr('Catalog References')).classes('text-xs font-bold mt-2').style('color: var(--text-secondary);')
                        with ui.row().classes('gap-2 flex-wrap'):
                            for ref in cat_refs:
                                acronym = ref.get('cat_acronym', '')
                                cat_entry = ref.get('catalog_entry', '')
                                ref_display = f"{acronym} #{cat_entry}" if cat_entry else acronym
                                ui.label(ref_display).classes('text-xs').style('color: var(--text-primary);')

    load_result(adv_state.current_result_idx)
    if not standalone:
        # The search redraws its list while Quick View is open: Next follows it then, not only on the
        # next move (one result shown, the rest still coming, left Next disabled).
        _lists_seen = [adv_state.results]

        def _watch_result_list():
            current = getattr(search_state, 'displayed_results', None)
            if current is adv_state.results or current is _lists_seen[0] or adv_state.loading or _dialog_gone():
                return
            _lists_seen[0] = current   # looked through once, found or not
            _follow_result_list()
        with qv_holder:     # goes with the dialog
            ui.timer(QUICK_VIEW_LIST_WATCH_S, _watch_result_list)
    dialog.open()

