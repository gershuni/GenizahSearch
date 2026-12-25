# -*- coding: utf-8 -*-
"""Browse opened from a search result: a thin bar to the search's other results.

Without it a reader who opened one result in Browse had to go back to the search page to reach
the next one. The search page keeps the list it shows (``keep_trail``, from
``web/pages/search_results.py::render_results``), and each result's Browse link carries the
list's code and the result's place in it (``trail=``, ``r=``). Browse shows the bar only for
such a link (``place_results_bar``): previous / next result, the count opening a scrolling
list of the results (one line each, the shelfmark and the matched words), the way back to the
search, and a close button that takes the bar and its two parameters away.

The lists are kept in memory, for the browser that made them (its session code), bounded in
number, size and age: a restart, another browser, or a link sent to someone else shows no bar
and Browse opens as it always did. A result opened from the bar replaces the page in the tab's
history (``location.replace``), so the browser's Back from any of them returns to the search.

Parallels Search keeps its list the same way (``web/pages/parallels.py``: every match, in the
order its cards show), under ``source="parallels"``: the bar then names that search and its way
back leads to ``/parallels``, which restores the tab's last parallels search. Its matches carry
their manuscript (``TrailItem.group``): the list then shows each shelfmark once, as a heading
with its matches under it, and the bar gains a second pair of arrows, to the previous / next
shelfmark, as the desktop's result viewer has. A list with no groups (Search) is as before.

Browse by Identification keeps the part of its list around the page shown (``source="catalog"``,
``web/pages/catalog_browse.py``): the bar is named by what the list is of, its numbers are the places in the
whole list (``start``, ``total``), and the way back is the list's address (``back``), at the page and the
manuscript shown last (``AT_KEY``).

The search page's address (its ``run=`` code restores that exact search) is not known to the
server, so the click on a result's link writes it in the browser, under the list's code
(``SEARCH_PAGE_JS``); Browse's "Back to the search results" reads it there, else opens /search,
which restores the last search.
"""
from __future__ import annotations

import html
import json
import re
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Iterable, Optional
from urllib.parse import parse_qs, urlsplit

from web.translations import is_rtl, tr

#: The Browse address's parameters: the list's code and the result's place in it (from 0).
TRAIL_PARAM = "trail"
INDEX_PARAM = "r"
#: Results kept for one list; a result past them opens Browse without the bar.
MAX_ITEMS = 2000
#: Lists kept in all, and how long one is kept after it was last used.
MAX_TRAILS = 200
KEEP_SECONDS = 6 * 60 * 60
#: Characters of a result's matched words shown in the list.
TEXT_CHARS = 90
#: Characters of a result's title shown in the list (its beginning).
TITLE_CHARS = 40

#: The pages a list can come from: the way back to each, and the name the bar gives its results.
SOURCES = {"search": ("/search", "Search results"), "parallels": ("/parallels", "Parallels Search"),
           "catalog": ("/catalog-browse", "Browse by Identification")}
#: Where a tab keeps the manuscript its reader was at in Browse by Identification: the list
#: (``list_key_js``) and the manuscripts, the last one shown first.
AT_KEY = "gs-cat-at"
#: The search page's parameter that opens Quick View on a result (``<place>:<sys_id>``,
#: web/pages/search_results.py::reopen_quick_view): the bar's way back to Quick View.
QUICK_VIEW_PARAM = "qv"

_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{8,40}$")
#: The UI's line-break sentinel in a snippet (SearchEngine.highlight).
_LINE_BREAK = "‖"


@dataclass(frozen=True)
class TrailItem:
    url: str          # the result's Browse address, without this list's parameters
    shelfmark: str
    text: str         # the matched words, short (short_text)
    title: str = ""   # the beginning of the manuscript's title (short_title)
    group: str = ""   # the manuscript the result belongs to, when the list groups its results


@dataclass
class Trail:
    token: str
    owner: str
    items: tuple
    more: bool        # the search found more than the list holds (a capped count, or cut here)
    touched: float
    source: str = "search"  # a key of SOURCES: the page the list came from
    name: str = ""          # what the list is of, for a source that says it (catalog)
    start: int = 0          # the place of the first item in the whole list ...
    total: int = 0          # ... of so many (0: the items are all of it)
    back: str = ""          # the list's own address, without its page
    page_size: int = 0      # how many of them the list shows on a page


_trails: "OrderedDict[str, Trail]" = OrderedDict()
_lock = threading.Lock()


def short_text(snippet: Optional[str]) -> str:
    """A result's snippet as one short line: its match markers and line-break sentinels gone,
    its spaces collapsed, cut to TEXT_CHARS with an ellipsis."""
    text = (snippet or "").replace("*", "").replace(_LINE_BREAK, " ")
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > TEXT_CHARS:
        text = text[:TEXT_CHARS].rstrip() + "…"
    return text


def short_title(title: Optional[str]) -> str:
    """The beginning of a result's title, one line: spaces collapsed, cut to TITLE_CHARS with
    an ellipsis."""
    text = re.sub(r"\s+", " ", title or "").strip()
    if len(text) > TITLE_CHARS:
        text = text[:TITLE_CHARS].rstrip() + "…"
    return text


def _prune(now: float) -> None:
    for token in [t for t, trail in _trails.items() if now - trail.touched > KEEP_SECONDS]:
        del _trails[token]
    while len(_trails) > MAX_TRAILS:
        _trails.popitem(last=False)


def keep_trail(items: Iterable[TrailItem], *, owner: Optional[str], more: bool = False,
               source: str = "search", **of_the_list) -> Optional[str]:
    """Keep a search's results for its Browse links; their code, or None when there is no owner
    to keep them for (no session) or no result. ``source``: the page they came from (SOURCES).
    *of_the_list*: ``name``, ``start``, ``total``, ``back`` and ``page_size``, as ``Trail`` has them."""
    if source not in SOURCES:
        raise ValueError(f"unknown results source: {source!r}")
    if not owner:
        return None
    kept = []
    for item in items:
        if len(kept) >= MAX_ITEMS:
            more = True
            break
        kept.append(item)
    if not kept:
        return None
    token = secrets.token_urlsafe(9)
    now = time.monotonic()
    with _lock:
        _trails[token] = Trail(token=token, owner=owner, items=tuple(kept), more=more, touched=now,
                               source=source, **of_the_list)
        _prune(now)
    return token


def get_trail(token: Optional[str], *, owner: Optional[str]) -> Optional[Trail]:
    """The list kept under ``token`` for this owner, or None (unknown, expired, or another
    browser's)."""
    if not token or not owner or not _TOKEN_RE.match(token):
        return None
    now = time.monotonic()
    with _lock:
        _prune(now)
        trail = _trails.get(token)
        if trail is None or not secrets.compare_digest(trail.owner, owner):
            return None
        trail.touched = now
        _trails.move_to_end(token)
        return trail


def parse_index(value) -> Optional[int]:
    """The ``r=`` parameter as a place in a list, or None."""
    try:
        index = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return index if index >= 0 else None


def trail_params(token: Optional[str], index: int) -> str:
    """The part a result's Browse address gains to show the bar; '' without a list."""
    if not token:
        return ""
    return f"&{TRAIL_PARAM}={token}&{INDEX_PARAM}={int(index)}"


def item_url(trail: Trail, index: int) -> str:
    """The Browse address of the list's result at ``index``, with the list's parameters."""
    return trail.items[index].url + trail_params(trail.token, index)


def is_grouped(trail: Trail) -> bool:
    """Whether the list's results come grouped by manuscript (Parallels Search)."""
    return any(item.group for item in trail.items)


def group_starts(trail: Trail) -> list:
    """The place of each group's first result, in the list's order (a run of results with one
    ``group`` is one group)."""
    starts = []
    for i, item in enumerate(trail.items):
        if i == 0 or item.group != trail.items[i - 1].group:
            starts.append(i)
    return starts


def group_of(trail: Trail, index: int) -> int:
    """The place (from 0) of the group that holds the result at ``index``."""
    starts = group_starts(trail)
    g = 0
    for n, start in enumerate(starts):
        if start <= index:
            g = n
    return g


def group_step(trail: Trail, index: int, step: int) -> Optional[int]:
    """The first result of the group ``step`` groups away from the one at ``index`` (-1 the
    previous, +1 the next), or None past either end."""
    starts = group_starts(trail)
    g = group_of(trail, index) + step
    return starts[g] if 0 <= g < len(starts) else None


def count_label(trail: Trail, index: int) -> str:
    """"Result 7 of 143" ("143+" when the search found more than the list holds)."""
    if trail.source == "catalog":
        return tr("Shelfmark {index} of {total}").format(
            index=f"{trail.start + index + 1:,}", total=f"{trail.total or len(trail.items):,}")
    total = f"{len(trail.items):,}" + ("+" if trail.more else "")
    label = tr("Result {index} of {total}").format(index=f"{index + 1:,}", total=total)
    if is_grouped(trail):
        groups = f"{len(group_starts(trail)):,}" + ("+" if trail.more else "")
        label += " · " + tr("Shelfmark {index} of {total}").format(
            index=f"{group_of(trail, index) + 1:,}", total=groups)
    return label


def clear() -> None:
    """Forget every list (tests)."""
    with _lock:
        _trails.clear()


# --- The search page: the search's own address, for the way back ----------------------------

#: Installed once on the search page: a click (or middle click) on a result's link that carries
#: a list's code writes the search page's address under that code, for Browse's way back. The
#: newest 20 are kept.
SEARCH_PAGE_JS = """
(() => {
  if (window.__gsTrailBack) return;
  window.__gsTrailBack = true;
  const keep = (e) => {
    const a = e.target && e.target.closest && e.target.closest('a[href*="trail="]');
    if (!a) return;
    try {
      const token = new URL(a.href, location.href).searchParams.get('trail');
      if (!token) return;
      const all = JSON.parse(localStorage.getItem('gs-trail-back') || '{}');
      delete all[token];
      all[token] = location.pathname + location.search;
      const keys = Object.keys(all);
      while (keys.length > 20) delete all[keys.shift()];
      localStorage.setItem('gs-trail-back', JSON.stringify(all));
    } catch (err) {}
  };
  document.addEventListener('click', keep, true);
  document.addEventListener('auxclick', keep, true);
})();
"""


def back_path(trail: Trail) -> str:
    """The page the list came from: where the way back leads when the browser kept no address."""
    return SOURCES.get(trail.source, SOURCES["search"])[0]


def bar_label(trail: Trail) -> str:
    """The bar's name for the list's results: "Search results", or the search it came from."""
    return trail.name or tr(SOURCES.get(trail.source, SOURCES["search"])[1])


def step_labels(trail: Trail) -> tuple:
    """What the arrows are called: to the previous one, and to the next."""
    if trail.source == "catalog":
        return tr("Previous shelfmark"), tr("Next shelfmark")
    return tr("Previous result"), tr("Next result")


# --- Browse by Identification: the way back to the manuscript ------------------------------------

def list_key_js() -> str:
    """A JavaScript function: an address of Browse by Identification as the list it is of, whatever its page
    and its language."""
    return ("((href) => { const u = new URL(href, location.origin); ['page', 'lang'].forEach(p => u.searchParams.delete(p));"
            " return u.pathname + u.search; })")


def _sys_id_of(trail: Trail, index: int) -> str:
    return parse_qs(urlsplit(trail.items[index].url).query).get("sys_id", [""])[0]


def _shown_js(trail: Trail, index: int) -> str:
    """Browse shows this one of the list: a list that is gone back to with the browser's Back is at it,
    or, where it is on another page of the list, at the one Browse was opened from."""
    return ("(() => { try { const kept = JSON.parse(sessionStorage.getItem(" + json.dumps(AT_KEY) + ")); if (!kept) return;"
            f" const id = {json.dumps(_sys_id_of(trail, index))};"
            " kept.ids = [id, ...kept.ids.filter(other => other !== id).slice(-1)];"
            f" sessionStorage.setItem({json.dumps(AT_KEY)}, JSON.stringify(kept)); }} catch (err) {{}} }})()")


def list_address(trail: Trail, index: int) -> str:
    """The list at the page that has the one at ``index``."""
    page = (trail.start + index) // trail.page_size + 1 if trail.page_size else 1
    return trail.back + (f"{'&' if '?' in trail.back else '?'}page={page}" if page > 1 else "")


def _back_to_list_js(trail: Trail, index: int) -> str:
    address, sid = json.dumps(list_address(trail, index)), json.dumps(_sys_id_of(trail, index))
    return (f"(() => {{ try {{ sessionStorage.setItem({json.dumps(AT_KEY)},"
            f" JSON.stringify({{list: {list_key_js()}({address}), ids: [{sid}]}})); }} catch (err) {{}}"
            f" location.href = {address}; }})()")


def _back_js(token: str, path: str = "/search", quick_view: str = "") -> str:
    """Back to the address the page kept under ``token`` when it is that page's, else ``path``;
    with ``quick_view`` (``<place>:<sys_id>``), that page opens Quick View on the result, and
    without it never does (an address kept with it)."""
    p, qv, name = json.dumps(path), json.dumps(quick_view or ""), json.dumps(QUICK_VIEW_PARAM)
    return ("(() => { let u = " + p + "; try { const all = JSON.parse(localStorage.getItem('gs-trail-back') || '{}');"
            f" const v = all[{json.dumps(token)}]; if (typeof v === 'string' && v.startsWith({p})) u = v; }}"
            " catch (err) {}"
            f" try {{ const url = new URL(u, location.origin); url.searchParams.delete({name});"
            f" if ({qv}) url.searchParams.set({name}, {qv}); u = url.pathname + url.search; }} catch (err) {{}}"
            " location.href = u; })()")


def quick_view_value(trail: Trail, index: int) -> str:
    """The way back to Quick View's ``<place>:<sys_id>:<leaf>`` for the result at ``index``: its
    place in the list, its manuscript and its page as its address names it (``f<fl_id>``, else
    ``p<page>``, else nothing), so that the search page finds this result and not another of the
    manuscript's. '' when the list is not a search's (Quick View is the search page's) or its
    address names no sys_id."""
    if trail.source != "search" or not 0 <= index < len(trail.items):
        return ""
    query = parse_qs(urlsplit(trail.items[index].url).query)
    sys_id, fl_id, page = (query.get(k, [""])[0] for k in ("sys_id", "fl_id", "page"))
    if not sys_id.isdigit():
        return ""
    leaf = f"f{fl_id}" if fl_id.isdigit() else (f"p{page}" if page.isdigit() else "")
    return f"{index}:{sys_id}:{leaf}" if leaf else f"{index}:{sys_id}"


# --- Browse: the bar ----------------------------------------------------------------------------

def list_html(trail: Trail, index: int) -> str:
    """The scrolling list: one link a result (its number, shelfmark, the beginning of its title
    and its matched words), the current one marked; every text escaped. A click replaces the
    page (the bar's own way), a middle click opens a tab as any link does. A grouped list shows
    each shelfmark once, as a heading that opens its first result, its results under it."""
    if is_grouped(trail):
        return _grouped_list_html(trail, index)
    rows = []
    for i, item in enumerate(trail.items):
        current = i == index
        attrs = ' aria-current="true" data-current="1"' if current else ""
        title = (f'<span class="results-trail-title" dir="auto">{html.escape(item.title)}</span>'
                 if item.title else '')
        rows.append(
            f'<a class="results-trail-item{" is-current" if current else ""}"{attrs} '
            f'href="{html.escape(item_url(trail, i), quote=True)}">'
            f'<span class="results-trail-num">{i + 1}</span>'
            f'<span class="results-trail-sm" dir="auto">{html.escape(item.shelfmark)}</span>{title}'
            f'<span class="results-trail-text" dir="auto">{html.escape(item.text)}</span></a>')
    return "".join(rows)


def _grouped_list_html(trail: Trail, index: int) -> str:
    current_group = group_of(trail, index)
    rows = []
    starts = group_starts(trail)
    for g, start in enumerate(starts):
        end = starts[g + 1] if g + 1 < len(starts) else len(trail.items)
        head = trail.items[start]
        is_cur = g == current_group
        title = (f'<span class="results-trail-title" dir="auto">{html.escape(head.title)}</span>'
                 if head.title else '')
        rows.append(
            f'<a class="results-trail-group{" is-current-group" if is_cur else ""}" '
            f'href="{html.escape(item_url(trail, start), quote=True)}">'
            f'<span class="results-trail-num">{g + 1}</span>'
            f'<span class="results-trail-sm" dir="auto">{html.escape(head.shelfmark)}</span>{title}'
            f'<span class="results-trail-n">{end - start}</span></a>')
        for i in range(start, end):
            item = trail.items[i]
            current = i == index
            attrs = ' aria-current="true" data-current="1"' if current else ""
            rows.append(
                f'<a class="results-trail-item results-trail-child{" is-current" if current else ""}"{attrs} '
                f'href="{html.escape(item_url(trail, i), quote=True)}">'
                f'<span class="results-trail-num">#{i - start + 1}</span>'
                f'<span class="results-trail-text" dir="auto">{html.escape(item.text)}</span></a>')
    return "".join(rows)


#: The list's links replace the page instead of adding a history entry; the current result
#: is scrolled into view when the list opens.
_LIST_JS = """
(() => {
  const box = document.querySelector('.results-trail-list');
  if (!box) return;
  if (!box.dataset.wired) {
    box.dataset.wired = '1';
    box.addEventListener('click', (e) => {
      const a = e.target.closest('a.results-trail-item, a.results-trail-group');
      if (!a || e.ctrlKey || e.metaKey || e.shiftKey || e.button !== 0) return;
      e.preventDefault();
      location.replace(a.href);
    });
  }
  // Only the list scrolls to the current result (scrollIntoView would scroll the menu too, and
  // take the way back above the list out of view).
  const cur = box.querySelector('[data-current]');
  if (cur) box.scrollTop = Math.max(0, cur.offsetTop - box.offsetTop - (box.clientHeight - cur.offsetHeight) / 2);
})();
"""

_STYLE = """
<style>
.results-trail { min-height: 34px; padding: 2px 6px; margin-bottom: 8px; border-radius: 8px;
  background: var(--bg-tertiary); border: 1px solid var(--border-light); color: var(--text-secondary); }
.results-trail .results-trail-count { min-width: 0; }
.results-trail-list { max-height: 60vh; overflow-y: auto; overflow-x: hidden; width: min(42rem, calc(92vw - 40px)); }
.results-trail-item { display: flex; min-width: 0; gap: 8px; align-items: baseline; padding: 6px 12px;
  text-decoration: none; color: var(--text-primary); border-bottom: 1px solid var(--border-light); }
.results-trail-item:hover, .results-trail-item:focus { background: var(--bg-tertiary); }
.results-trail-item.is-current { background: var(--primary-100);
  box-shadow: inset -3px 0 0 var(--border-focus, #10b981); }
[dir="ltr"] .results-trail-item.is-current { box-shadow: inset 3px 0 0 var(--border-focus, #10b981); }
/* The dark theme's own selected-row colour: --primary-100 is a light green there too, under light text. */
[data-theme="dark"] .results-trail-item.is-current { background: var(--bg-active); }
.results-trail-group { display: flex; min-width: 0; gap: 8px; align-items: baseline; padding: 8px 12px 4px;
  text-decoration: none; color: var(--text-primary); background: var(--bg-secondary);
  border-bottom: 1px solid var(--border-light); position: sticky; top: 0; z-index: 1; }
.results-trail-group:hover, .results-trail-group:focus { background: var(--bg-tertiary); }
.results-trail-group.is-current-group .results-trail-sm { color: var(--primary-700); }
.results-trail-n { margin-inline-start: auto; color: var(--text-muted); font-size: 0.75rem; flex-shrink: 0; }
.results-trail-child { padding-inline-start: 28px; }
.results-trail-num { color: var(--text-muted); font-size: 0.75rem; min-width: 2.5em; flex-shrink: 0; }
.results-trail-sm { font-weight: 600; white-space: nowrap; flex-shrink: 0; }
.results-trail-title { font-size: 0.85rem; color: var(--text-primary); flex: 0 1 auto; max-width: 15em;
  min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.results-trail-text { color: var(--text-secondary); font-size: 0.85rem; min-width: 0; flex: 1 1 0;
  overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
@media print { .results-trail { display: none !important; } }
</style>
"""


def browse_results_bar(results_trail: Optional[tuple], *, kept: dict,
                       on_close: Callable[[], None]) -> Optional[tuple]:
    """Browse's bar, for its ``(trail, r)`` parameters: placed when the list is this browser's
    and holds that place, its parameters then put in ``kept`` (Browse writes them into its
    address, so a reload shows the bar again). Closing the bar empties ``kept`` before
    ``on_close``. An unknown list (a restart, another browser) places nothing, and Browse's next
    address leaves its parameters out. Returns ``(trail, index)`` when placed (the reading mode's
    bar has the list's arrows too), else None."""
    if not results_trail:
        return None
    token, raw_index = results_trail
    from web.safe_storage import get_persisted_session_uuid
    trail = get_trail(token, owner=get_persisted_session_uuid())
    index = parse_index(raw_index)
    if trail is None or index is None or index >= len(trail.items):
        return None
    kept.update({TRAIL_PARAM: trail.token, INDEX_PARAM: index})

    def _closed() -> None:
        kept.clear()
        on_close()
    place_results_bar(trail, index, on_close=_closed)
    return trail, index


def place_results_bar(trail: Trail, index: int, *, on_close: Callable[[], None]):
    """The bar, where the caller is building: close, previous, the count with its list, next.
    Returns the bar's row. ``on_close`` runs after the bar is hidden (Browse drops the list's
    parameters from its address)."""
    from nicegui import ui

    ui.add_head_html(_STYLE)
    rtl = is_rtl()
    of_a_list = trail.source == "catalog"
    previous, following = step_labels(trail)
    if of_a_list:
        ui.context.client.on_connect(lambda: ui.run_javascript(_shown_js(trail, index)))

    def _go(i: Optional[int]) -> None:
        if i is not None and 0 <= i < len(trail.items):
            ui.run_javascript(f"location.replace({json.dumps(item_url(trail, i))})")

    def _close() -> None:
        bar.set_visibility(False)
        on_close()

    with ui.row(wrap=False).classes('w-full items-center gap-1 results-trail print-hide').props(
            f'role=navigation aria-label="{html.escape(bar_label(trail), quote=True)}" data-testid="results-trail"') as bar:
        ui.button(icon='close', on_click=_close).props(
            f'flat round dense size=sm aria-label="{tr("Close")}" data-testid="results-trail-close"'
        ).tooltip(tr('Close'))
        if of_a_list:
            ui.button(tr('Back to the list'), icon='arrow_forward' if rtl else 'arrow_back',
                      on_click=lambda: ui.run_javascript(_back_to_list_js(trail, index))).props(
                f'flat dense no-caps size=sm aria-label="{tr("Back to the list")}" data-testid="results-trail-back"').classes(
                'results-trail-to-list')
        grouped = is_grouped(trail)
        if grouped:
            prev_group = group_step(trail, index, -1)
            prev_sm = ui.button(icon='keyboard_double_arrow_right' if rtl else 'keyboard_double_arrow_left',
                                on_click=lambda: _go(prev_group)).props(
                f'flat round dense size=sm aria-label="{tr("Previous shelfmark")}" data-testid="results-trail-prev-group"'
            ).tooltip(tr('Previous shelfmark'))
            if prev_group is None:
                prev_sm.disable()
        prev_btn = ui.button(icon='chevron_right' if rtl else 'chevron_left', on_click=lambda: _go(index - 1)).props(
            f'flat round dense size=sm aria-label="{previous}" data-testid="results-trail-prev"'
        ).tooltip(previous)
        if index <= 0:
            prev_btn.disable()
        with ui.button(on_click=lambda: None).props(
                'flat dense no-caps size=sm icon-right=expand_more data-testid="results-trail-count"'
        ).classes('results-trail-count'):
            ui.label(bar_label(trail) + ' · ' + count_label(trail, index)).classes('ellipsis')
            # The list scrolls, not the menu: room for the list and the way back above it.
            with ui.menu().props('max-height=80vh max-width=92vw') as menu:
                with ui.column().classes('gap-0 no-wrap'):
                    if not of_a_list:       # a list has its way back in the bar itself
                        with ui.link(target=back_path(trail)).classes('results-trail-item').props(
                                'data-testid="results-trail-back"') as back:
                            ui.icon('arrow_forward' if rtl else 'arrow_back').classes('text-sm')
                            ui.label(tr('Back to the search results'))
                        back.on('click.prevent', lambda: ui.run_javascript(_back_js(trail.token, back_path(trail))))
                    to_quick_view = quick_view_value(trail, index)
                    if to_quick_view:
                        with ui.link(target=back_path(trail)).classes('results-trail-item').props(
                                'data-testid="results-trail-quick-view"') as again:
                            ui.icon('open_in_full').classes('text-sm')
                            ui.label(tr('Back to Quick View'))
                        again.on('click.prevent', lambda: ui.run_javascript(
                            _back_js(trail.token, back_path(trail), to_quick_view)))
                    listing = ui.html('', sanitize=False).classes('results-trail-list')

                def _on_show() -> None:
                    if not listing.content:
                        listing.set_content(list_html(trail, index))
                    ui.run_javascript(_LIST_JS)
                menu.on('show', _on_show)
        next_btn = ui.button(icon='chevron_left' if rtl else 'chevron_right', on_click=lambda: _go(index + 1)).props(
            f'flat round dense size=sm aria-label="{following}" data-testid="results-trail-next"'
        ).tooltip(following)
        if index >= len(trail.items) - 1:
            next_btn.disable()
        if grouped:
            next_group = group_step(trail, index, 1)
            next_sm = ui.button(icon='keyboard_double_arrow_left' if rtl else 'keyboard_double_arrow_right',
                                on_click=lambda: _go(next_group)).props(
                f'flat round dense size=sm aria-label="{tr("Next shelfmark")}" data-testid="results-trail-next-group"'
            ).tooltip(tr('Next shelfmark'))
            if next_group is None:
                next_sm.disable()
    return bar
