# -*- coding: utf-8 -*-
"""Browse with no manuscript open: where to start.

Under the shelfmark box, which stays where it is: what to type, with three shelfmarks to click and
the NLI system number as the other way in; then three panels side by side (stacked on a phone):

* **Recently Viewed** -- the last manuscripts this visitor opened: a signed-in reader's Recently
  Viewed list (the one My Lists keeps; "The whole list" opens My Lists), a guest's from this browser
  (``remember_guest_view``: the sys_ids alone, in the browser's own storage, never on the server).
  Each with its library and catalogue title. None yet: a line saying they will be listed here.
* **Start from a collection** -- the largest libraries in the shelf tree with their manuscript
  counts, both as Pick from the shelf shows them; a click opens Pick from the shelf at that library.
  Not drawn when the website does not serve the shelf tree.
* **Not sure where to start?** -- a random fragment (as on About and Start Here) and three
  manuscripts with a line on each.

The shelfmarks shown are all different (the recent ones are the reader's own).
The page (web/pages/browse.py) passes what each click does (``BrowseStarts``).

With a manuscript open, the same Recently Viewed is behind a clock beside Pick from the shelf
(``recent_button``), and Start over (``start_over_button``) closes the manuscript and the Reading
Desk and comes back here.
Tests: tests/test_browse_start.py.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

from nicegui import background_tasks, ui

from shared.search_mode_examples import SHELFMARK_EXAMPLES
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.translations import is_rtl, tr
from web.verbatim import PROPS as VERBATIM_PROPS

logger = logging.getLogger(__name__)

LEAD = 'Enter a shelfmark to browse the manuscript'
FOR_EXAMPLE = 'For example'
OR_SYSTEM_NUMBER = 'or an NLI system number (99…)'
RECENT = 'Recently Viewed'
RECENT_NONE = 'The manuscripts you open will be listed here.'
RECENT_ALL = 'The whole list'
COLLECTIONS = 'Start from a collection'
COLLECTIONS_ALL = 'All the collections, in Pick from the shelf'
UNSURE = 'Not sure where to start?'
RANDOM = 'Open a random fragment'
EXAMPLES = 'Examples'
START_OVER = 'Start over'
START_OVER_TIP = ('Close the manuscript and the Reading Desk and show the start page. '
                  'What you opened stays in Recently Viewed.')

#: The lead line's shelfmarks: the search box's Shelfmark examples.
LEAD_SHELFMARKS: tuple = tuple(SHELFMARK_EXAMPLES[:3])
#: Three manuscripts to start from, each with a line from its catalogue record (translated);
#: none of them in the lead line.
TITLED_EXAMPLES: tuple = (
    ('T-S 8J6.1', 'A court record'),
    ('T-S 13J2.5', 'A receipt, Fustat 1095'),
    ('Or.1080 7.5', 'Musaf for Yom Kippur, the Avodah'),
)
RECENT_SHOWN = 4
#: How many the clock's list shows.
RECENT_MENU_SHOWN = 8
COLLECTIONS_SHOWN = 7
GUEST_RECENT_KEY = 'gs-browse-recent'
GUEST_RECENT_KEPT = 12
_HEBREW = re.compile('[\u05d0-\u05ea]')
_LATIN = re.compile('[A-Za-z]')


@dataclass
class BrowseStarts:
    """What the start page's clicks do, from the Browse page."""
    open_shelfmark: Callable[[str], Awaitable[Any]]           # a shelfmark into the box, and go
    open_sys_id: Callable[[str], Awaitable[Any]]              # open a manuscript here
    random_fragment: Callable[[], Any]
    describe: Callable[[str], tuple]                          # sys_id -> (shelfmark, title, library code)
    recent_items: Callable[[], Awaitable[list]]               # the reader's Recently Viewed (signed in)
    guest_recent: Callable[[], Awaitable[Any]]                # what this browser kept (a guest)
    signed_in: bool = False
    shelf_tree: Any = None                                    # the served shelf tree, or None
    open_shelf_at: Optional[Callable[[Optional[str]], Any]] = None


# --- a guest's recent manuscripts, in the browser ------------------------------------------------

def remember_js(sys_id: str) -> Optional[str]:
    """The script that puts ``sys_id`` first in this browser's recent list (at most
    ``GUEST_RECENT_KEPT``); None for anything but a corpus sys_id."""
    if not CORPUS_SYS_ID_RE.fullmatch(str(sys_id or '')):
        return None
    return ("(function(){try{var k=%s,s=%s,a=JSON.parse(localStorage.getItem(k)||'[]');"
            "if(!Array.isArray(a))a=[];a=[s].concat(a.filter(function(x){return x!==s})).slice(0,%d);"
            "localStorage.setItem(k,JSON.stringify(a));}catch(e){}})();"
            % (json.dumps(GUEST_RECENT_KEY), json.dumps(str(sys_id)), GUEST_RECENT_KEPT))


READ_JS = ("(function(){try{var a=JSON.parse(localStorage.getItem(%s)||'[]');"
           "return Array.isArray(a)?a.slice(0,%d):[];}catch(e){return [];}})()"
           % (json.dumps(GUEST_RECENT_KEY), GUEST_RECENT_KEPT))


def remember_guest_view(client, sys_id: str) -> None:
    """Record an opened manuscript in a guest's browser (a signed-in reader's goes to Recently
    Viewed). Nothing is kept on the server."""
    js = remember_js(sys_id)
    if js is None or client is None:
        return
    try:
        client.run_javascript(js)
    except Exception:   # a closed tab: nothing to keep
        pass


async def read_guest_recent(client) -> Any:
    """What this browser kept (``READ_JS``); [] when it does not answer in time."""
    try:
        return await client.run_javascript(READ_JS, timeout=5.0)
    except Exception:
        return []


def guest_sys_ids(raw) -> list:
    """The corpus sys_ids in what the browser answered, in its order, once each."""
    out: list = []
    for value in raw if isinstance(raw, list) else []:
        value = str(value)
        if CORPUS_SYS_ID_RE.fullmatch(value) and value not in out:
            out.append(value)
    return out


def catalogue_line(title: str, hebrew: bool) -> str:
    """The most specific part of a catalogue title, in the reader's language. The catalogue joins
    its subjects, an English description and a Hebrew one with " ; " ("פיוט;תפילה וברכות. ; Liturgy
    and Brakhot ; תפילה וברכות"): Hebrew takes its last Hebrew part, English its first English part
    (else the Hebrew); a title of one part is that part. Empty for no title."""
    parts = [p.strip(' .;') for p in (title or '').split(' ; ')]
    parts = [p for p in parts if p]
    if not parts:
        return ''
    if not hebrew:
        latin = [p for p in parts if _LATIN.search(p) and not _HEBREW.search(p)]
        if latin:
            return latin[0]
    in_hebrew = [p for p in parts if _HEBREW.search(p)]
    return in_hebrew[-1] if in_hebrew else parts[-1]


# --- the libraries ---------------------------------------------------------------------------------

_libraries_cache: dict = {}


def largest_libraries(tree, count: int = COLLECTIONS_SHOWN) -> list:
    """The shelf tree's ``count`` largest public libraries, most manuscripts first (read once per
    opened tree: the sidecar is read-only)."""
    if tree is None:
        return []
    key = id(tree)
    if key not in _libraries_cache:
        try:
            nodes = [n for n in tree.children(None) if not n.private and n.manuscripts > 0]
        except Exception:
            logger.exception('browse start: the libraries could not be read')
            return []
        _libraries_cache.clear()
        _libraries_cache[key] = sorted(nodes, key=lambda n: (-n.manuscripts, n.sort_key))
    return _libraries_cache[key][:count]


# --- drawing -----------------------------------------------------------------------------------------

def _more_arrow() -> str:
    return '\u00a0←' if is_rtl() else '\u00a0→'   # a no-break space: the arrow keeps its word's line


def panel(icon: str, title: str):
    card = ui.column().classes('browse-start-panel gap-0')
    with card:
        with ui.row().classes('browse-start-panel-head items-center no-wrap gap-2'):
            ui.icon(icon, size='1.15rem').classes('text-primary')
            ui.label(title).classes('browse-start-panel-title')
    return card


def clickable(element, handler) -> None:
    element.on('click', handler)
    element.on('keydown.enter', handler)


def _manuscript_row(starts: BrowseStarts, sys_id: str, shelfmark: str, title: str, library: str):
    row = ui.element('div').classes('browse-start-row').props(
        'role=button tabindex=0 data-testid=browse-start-recent')
    with row:
        ui.label(shelfmark).classes('browse-start-shelfmark').props(VERBATIM_PROPS)
        if library:
            ui.label(library).classes('browse-start-library').props(VERBATIM_PROPS)
        note = catalogue_line(title, is_rtl())
        if note and note != shelfmark.strip(' .;'):   # with no catalogue title the shelfmark stands for it
            ui.label(note).classes('browse-start-note').props('dir=auto').tooltip(' '.join(title.split()))

    async def _go(_e=None, sid=sys_id):
        await starts.open_sys_id(sid)
    clickable(row, _go)
    return row


def describe_manuscript(sys_id: str) -> tuple:
    """(shelfmark, title, library code) of a manuscript, from the metadata in memory; blanks when unknown."""
    from web.state import state
    row = (getattr(state.meta_mgr, 'csv_bank', None) or {}).get(sys_id) or {}
    return row.get('shelfmark') or '', row.get('title') or '', row.get('library_code') or ''


async def my_recent_items() -> list:
    """The signed-in reader's Recently Viewed list, newest first."""
    from web.state import state
    lists_mgr = state.lists_mgr
    return await lists_mgr.get_items_in_list('recent') if lists_mgr is not None else []


async def _recent_sys_ids(starts: BrowseStarts) -> list:
    """(sys_id, shelfmark) of the reader's recent manuscripts, newest first, once each."""
    out: list = []
    if starts.signed_in:
        for item in (await starts.recent_items()) or []:
            sid = str(item.get('sys_id') or item.get('item_id') or '')
            if sid and sid not in [s for s, _ in out]:
                out.append((sid, item.get('shelfmark') or ''))
    else:
        out = [(sid, '') for sid in guest_sys_ids(await starts.guest_recent())]
    return out


async def fill_recent(starts: BrowseStarts, body, *, limit: int = RECENT_SHOWN, skip: Optional[str] = None,
                      none_yet: str = RECENT_NONE) -> None:
    """The reader's recent manuscripts into ``body``, when they come: ``limit`` of them, the one
    open (``skip``) left out; ``none_yet`` says where they will be when there is none."""
    try:
        items = await _recent_sys_ids(starts)
    except Exception:
        logger.debug('browse start: the recent manuscripts could not be read', exc_info=True)
        items = []
    if body.is_deleted:
        return
    body.clear()
    with body:
        shown = 0
        for sid, kept_shelfmark in items:
            if shown >= limit:
                break
            if skip and sid == skip:
                continue
            shelfmark, title, library = starts.describe(sid)
            shelfmark = shelfmark or kept_shelfmark
            if not shelfmark:
                continue
            _manuscript_row(starts, sid, shelfmark, title, library)
            shown += 1
        if not shown:
            ui.label(tr(none_yet)).classes('browse-start-none')
        elif starts.signed_in:
            ui.link(tr(RECENT_ALL) + _more_arrow(), '/lists').classes('browse-start-more')


def render_browse_start(starts: BrowseStarts, shelf_icon: str) -> None:
    """Draw the start page into the current slot."""
    hebrew = is_rtl()
    with ui.column().classes('w-full items-center browse-start').mark('browse-start'):
        ui.icon(shelf_icon, size='3rem').classes('text-primary browse-start-icon')
        ui.label(tr(LEAD)).classes('browse-start-lead')
        with ui.row().classes('browse-start-try items-center justify-center'):
            ui.label(tr(FOR_EXAMPLE)).classes('browse-start-try-label')
            for i, shelfmark in enumerate(LEAD_SHELFMARKS):
                async def _try(_e=None, s=shelfmark):
                    await starts.open_shelfmark(s)
                # a separator goes with the shelfmark after it, so a wrapped line never starts or ends with one
                with ui.row().classes('items-center no-wrap gap-1'):
                    if i:
                        ui.label('·').classes('browse-start-dot')
                    ui.button(shelfmark, on_click=_try).props(
                        f'flat dense no-caps color=primary {VERBATIM_PROPS} data-testid=browse-start-try'
                    ).classes('browse-start-try-link')
            ui.label('— ' + tr(OR_SYSTEM_NUMBER)).classes('browse-start-try-label')

        with ui.element('div').classes('browse-start-panels'):
            # 1. Recently Viewed: filled when the reader's list comes (signed in) or the browser
            #    answers (a guest).
            with panel('history', tr(RECENT)).mark('browse-start-recent-panel'):
                recent_body = ui.column().classes('w-full gap-0 browse-start-body')
                with recent_body:
                    ui.spinner(size='1.2rem').classes('browse-start-wait')
            background_tasks.create(fill_recent(starts, recent_body), name='browse-start-recent',
                                    context=recent_body)

            # 2. Start from a collection.
            libraries = largest_libraries(starts.shelf_tree) if starts.open_shelf_at else []
            if libraries:
                with panel(shelf_icon, tr(COLLECTIONS)).mark('browse-start-collections'):
                    for node in libraries:
                        name = (node.name_he if hebrew else node.name_en) or node.name_en or node.short
                        row = ui.element('div').classes('browse-start-row browse-start-library-row').props(
                            'role=button tabindex=0 data-testid=browse-start-library')
                        with row:
                            ui.label(name).classes('browse-start-library-name')
                            ui.label(f'{node.manuscripts:,}').classes('browse-start-count')
                        clickable(row, lambda _e=None, nid=node.id: starts.open_shelf_at(nid))
                    ui.button(tr(COLLECTIONS_ALL) + _more_arrow(), on_click=lambda: starts.open_shelf_at(None)).props(
                        'flat dense no-caps color=primary').classes('browse-start-more')

            # 3. Not sure where to start?
            with panel('explore', tr(UNSURE)).mark('browse-start-unsure'):
                ui.button(tr(RANDOM), icon='casino', on_click=starts.random_fragment).props(
                    'outline no-caps color=primary').classes('browse-start-random')
                ui.label(tr(EXAMPLES)).classes('browse-start-sub')
                for shelfmark, note in TITLED_EXAMPLES:
                    row = ui.element('div').classes('browse-start-row').props(
                        'role=button tabindex=0 data-testid=browse-start-example')
                    with row:
                        ui.label(shelfmark).classes('browse-start-shelfmark').props(VERBATIM_PROPS)
                        ui.label(tr(note)).classes('browse-start-note')

                    async def _ex(_e=None, s=shelfmark):
                        await starts.open_shelfmark(s)
                    clickable(row, _ex)


def recent_button(starts: BrowseStarts, *, skip: Callable[[], Optional[str]] = lambda: None,
                  props: str = '', classes: str = ''):
    """The clock: Recently Viewed in a menu, read again each time it opens, the manuscript open
    (``skip()``) left out; a click opens one. Search has the same clock for its history."""
    button = ui.button(icon='history').props(
        f'aria-label="{tr(RECENT)}" data-testid=browse-recent-open {props}'.strip()
    ).classes(classes).tooltip(tr(RECENT))
    # it opens toward the page, not over the side menu: the clock is at the end of its line
    side = 'left' if is_rtl() else 'right'
    with button:
        with ui.menu().props(f'auto-close anchor="bottom {side}" self="top {side}"').classes(
                'browse-recent-menu') as menu:
            with ui.column().classes('w-full gap-0 browse-recent-panel'):
                with ui.row().classes('browse-start-panel-head items-center no-wrap gap-2'):
                    ui.icon('history', size='1.15rem').classes('text-primary')
                    ui.label(tr(RECENT)).classes('browse-start-panel-title')
                body = ui.column().classes('w-full gap-0 browse-start-body')

    def _opened(e) -> None:
        if not e.value:
            return
        body.clear()
        with body:
            ui.spinner(size='1.2rem').classes('browse-start-wait')
        background_tasks.create(fill_recent(starts, body, limit=RECENT_MENU_SHOWN, skip=skip()),
                                name='browse-recent-menu', context=body)
    menu.on_value_change(_opened)
    return button


def start_over_button(on_click: Callable, *, props: str = '', classes: str = ''):
    """Start over: closes the manuscript and the Reading Desk and shows the start page (its tooltip
    says so; what was open stays in Recently Viewed)."""
    return ui.button(tr(START_OVER), icon='restart_alt', on_click=on_click).props(
        f'aria-label="{tr(START_OVER)}" data-testid=browse-start-over {props}'.strip()
    ).classes(classes).tooltip(tr(START_OVER_TIP))


__all__ = ['BrowseStarts', 'GUEST_RECENT_KEY', 'LEAD_SHELFMARKS', 'READ_JS', 'START_OVER', 'TITLED_EXAMPLES',
           'catalogue_line', 'clickable', 'describe_manuscript', 'fill_recent', 'guest_sys_ids', 'largest_libraries',
           'my_recent_items', 'panel', 'read_guest_recent', 'recent_button', 'remember_guest_view', 'remember_js', 'render_browse_start', 'start_over_button']
