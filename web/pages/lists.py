# -*- coding: utf-8 -*-
"""
Personal Lists Management Page for GenizahSearch web application.

The page is three panes (``web/static/common.css``, "Lists"):

- the lists, in projects, in a column of their own (``web/components/project_tree.py``);
- the open list: its name, count and actions, then its manuscripts, one row each; with no
  list open, every list as a tile (the first state);
- the preview of the manuscript chosen in the list: its image, shelfmark, library, title,
  note and tags and the text of its page, with Browse, Joins Lab and the Puzzle a click
  away, without leaving the page. From 1440px it is the third column; narrower, it opens
  over the page beside the list (a sheet at the foot of a phone's screen) and closes again.

Features kept from before the rebuild: create, rename (click the name), delete, move to a
project, restore from the trash, export to Excel, add from the shelf, edit an item's note and
tags, remove an item; every write goes through the checked runner. Lists are per user and
sync with the desktop app; anonymous visitors see a sign-in prompt and no lists (sweep C2).

Colours come from the theme (``common.css``); a list's and a project's own colour is the
user's data and is drawn as it is. ``tests/test_lists_colour_ratchet.py`` keeps it so.
"""

import logging
import re

from nicegui import ui
from web.state import state
from web.translations import tr, get_language
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.components.option_help import help_link
from web.components.typography import h1, h3
from web.components.project_tree import create_project_tree, show_move_to_project_dialog
from web.lists_reads import (
    ListsSnapshot, is_recent_list_entry, load_deleted_lists, load_list_items, load_lists_snapshot,
)
# Every write callback on this page goes through this runner (sign-in re-checked, awaited,
# failure toasted); tests/test_lists_page_write_callbacks.py pins it.
from web.components.lists_write import run_lists_write as _run_lists_write
from web.components.shelf_pick import shelf_pick_button
from web.tool_icons import tool_icon
from web.user_lists import localize_list_name
from shared.lists_manager import ListsManager
from shared.shelfmark_tree_limits import limit_for, refusal_message
from shared.shown_shelfmark import former_of, shown_now
from web.auth_state import GlobalAuthState, create_login_dialog
from web.client_guard import client_gone
from genizah_core import get_library_display
from dataclasses import replace
from typing import Optional
import asyncio
import json
from urllib.parse import quote

logger = logging.getLogger(__name__)

#: Manuscripts one confirm of the shelf picker adds to a list: one insert, and a whole
#: collection can be thousands; the rest stay chosen for the next.
LIST_ADD_MAX = 2000

#: The colours a new list can be given (the desktop's own), the first one by default. A list's
#: colour is the user's data: drawn as chosen in every theme.
LIST_COLOURS = tuple(ListsManager.DEFAULT_COLORS)
DEFAULT_LIST_COLOUR = LIST_COLOURS[0]

# The page's icons: the site's drawn tool icons for its tools (web/tool_icons.py), the outlined
# Material face for everything else, as the side menu. Tests find the buttons by these names.
ICON_BROWSE = 'o_menu_book'
ICON_JOINS = tool_icon('joins')
ICON_PUZZLE = tool_icon('puzzle')
ICON_EDIT = 'o_edit'
ICON_REMOVE = 'o_delete'
ICON_REFRESH = 'o_refresh'
ICON_TRASH = 'o_delete_sweep'
ICON_EXPORT = 'o_file_download'
ICON_SHELF = tool_icon('shelf')
ICON_LISTS = tool_icon('lists')

#: Longest page text the preview shows; the rest is a click away on Browse.
PREVIEW_TEXT_MAX = 4000

# The chosen rows' export: POST them (a long choice does not fit in an address), save the
# answer under the name the server gives it, and answer the status.
_EXPORT_CHOSEN_JS = r"""
(async () => {
  const r = await fetch(%s, {method: 'POST', credentials: 'same-origin',
                             headers: {'Content-Type': 'application/json'}, body: JSON.stringify(%s)});
  if (!r.ok) return r.status;
  const cd = r.headers.get('Content-Disposition') || '';
  let name = 'list.xlsx';
  const star = cd.match(/filename\*=UTF-8''([^;]+)/i), plain = cd.match(/filename="?([^";]+)"?/i);
  if (star) name = decodeURIComponent(star[1]); else if (plain) name = plain[1];
  const href = URL.createObjectURL(await r.blob());
  const a = document.createElement('a');
  a.href = href; a.download = name; document.body.appendChild(a); a.click(); a.remove();
  setTimeout(() => URL.revokeObjectURL(href), 60000);
  return 200;
})()
"""


def _page_text(page) -> str:
    """A list item's page as text: '' when it has none (rows from before the page column
    have no 'page' key; entries for a folio or the whole manuscript hold NULL)."""
    return '' if page is None else str(page).strip()


def list_item_page_label(shelfmark, page):
    """The shelfmark shown for a list item, with "Page N" when the item is one page.

    The desktop records the page in its own column. The web's "Add page to list" writes
    "<shelfmark> - Page N" into the shelfmark itself, in the interface language, and a
    desktop may later fill the page column on that row too -- so a shelfmark that already
    ends with that page is left as it is.
    """
    page = _page_text(page)
    if not page:
        return shelfmark
    base = (shelfmark or '').rstrip()
    if re.search(rf'(?:^|\W)(?:Page|עמוד|דף)\s+{re.escape(page)}$', base):
        return shelfmark
    label = f"{tr('Page')} {page}"
    return f"{base} - {label}" if base else label


def list_item_browse_url(sys_id, page) -> str:
    """/browse link for a list item, opened at its page when the page is a number."""
    url = f'/browse?sys_id={sys_id}'
    page = _page_text(page)
    if re.fullmatch(r'[0-9]+', page):
        # /browse takes `page: int`; a page such as 'Unknown' opens the first page.
        url += f'&page={page}'
    return url


def list_item_preview_page(page) -> int:
    """The page a list item's text preview shows: its page when that is a number, else the
    first page (the same rule as its Browse link)."""
    page = _page_text(page)
    return int(page) if re.fullmatch(r'[0-9]+', page) and int(page) > 0 else 1


def list_item_view(item_id: str, item: dict, meta_mgr) -> dict:
    """What a row and the preview show for one list item, worked out once.

    ``shelfmark``: the item's shelfmark (the catalogue's when the row has none) with its page;
    ``display_shelfmark``: the same after the library's name, as the edit dialog names it.
    """
    sys_id = item.get('sys_id', item_id)
    shelfmark = shown_now(sys_id, item.get('shelfmark', 'Unknown'))
    title = item.get('title', '') or ''
    page = item.get('page')
    if not shelfmark or shelfmark == 'Unknown':
        if meta_mgr:
            shelf_temp, title_temp = meta_mgr.get_meta_for_id(sys_id)
            shelfmark = shelf_temp or shelfmark
            title = title or title_temp or ''
    catalogue_shelfmark = shelfmark if shelfmark and shelfmark != 'Unknown' else ''
    shelfmark = list_item_page_label(shelfmark, page)
    library_code, library_name = '', ''
    if meta_mgr:
        library_code = meta_mgr.get_library_for_id(sys_id) or ''
        if library_code:
            library_name = get_library_display(library_code, short=False, lang=get_language())
    display_shelfmark = f"{library_name}, {shelfmark}" if library_name else shelfmark
    note = item.get('note', '') or ''
    tags = item.get('tags', []) or []
    return {
        'item_id': item_id, 'sys_id': sys_id, 'page': page, 'shelfmark': shelfmark,
        'catalogue_shelfmark': catalogue_shelfmark, 'display_shelfmark': display_shelfmark,
        'library_code': library_code, 'library_name': library_name, 'title': title,
        'note': note, 'tags': tags, 'browse_url': list_item_browse_url(sys_id, page),
        'search_text': ' '.join(str(x) for x in (shelfmark, former_of(sys_id), library_name, title, note, *tags) if x).casefold(),
    }


def list_item_thumbnail(view: dict) -> str:
    """The item's page, small, by the site's own image routes ('' when there is none)."""
    try:
        from web.components.candidate_grid import build_thumbnail_url
        return build_thumbnail_url(view['sys_id'], list_item_preview_page(view['page']),
                                   view['catalogue_shelfmark'], view['library_code'], width=480) or ''
    except Exception:   # noqa: BLE001 -- the preview without its image
        return ''


async def _run_page_js(element, code: str):
    """Run ``code`` in the page ``element`` is on and answer its result (the chosen rows'
    export waits for the file). The test seam for that export."""
    return await element.client.run_javascript(code, timeout=120)


def _clickable(element, handler, kind: str):
    """Make *element* answer a click and Enter as a button does (its role and tab stop are
    the caller's). ``kind`` names what it opens (``tile``: a list; ``item``: a preview);
    tests stand in here to reach the handlers."""
    element.on('click', handler)
    element.on('keydown.enter', handler)
    return element


def _lists_task_probe(label: str, **fields) -> None:
    """Record asyncio task identity at lifecycle points.

    Emits lists_task_probe=<json> with
    id(asyncio.current_task()) at 4 lifecycle points so the
    task-scope memo assumption can be verified by reading the JSON
    log. Zero production cost when env var is off
    (short-circuits on first line).
    """
    import json as _json
    import os as _os

    if _os.getenv('GS_LISTS_PERF_INSTRUMENTATION') != '1':
        return

    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None

    record = {
        'phase': '92.2',
        'event': 'lists_task_probe',
        'label': label,
        'current_task_id': id(task) if task is not None else None,
        'current_task_name': task.get_name() if task is not None else None,
        **fields,
    }
    print('lists_task_probe=' + _json.dumps(record, sort_keys=True), flush=True)


def create_inline_edit_label(
    current_name: str,
    list_id: str,
    is_system: bool,
    lists_mgr,
    tr_func,
    classes: str = 'font-semibold',
    on_save_callback=None,
    is_default: bool = False,
):
    """
    Create an inline-editable label for list names.
    Click to edit, Enter/blur to save, Escape to cancel.
    """
    if is_system:
        # System lists cannot be renamed, just show a label. The name is stored
        # verbatim in the DB (e.g. "Recently Viewed") and must be localized at
        # render time so it doesn't leak English under a Hebrew UI (W1).
        ui.label(tr_func(current_name)).classes(classes)
        return

    # The default "General" list is renameable, but until renamed its name is the
    # canonical English "General" stored verbatim in the DB — localize the DISPLAY
    # so it doesn't leak English under a Hebrew UI (W4). The edit value uses the
    # localized text too; if the user saves it unchanged that's a harmless no-op,
    # and any real rename overwrites it. User-created lists (is_default=False) are
    # never translated.
    display_name = tr_func(current_name) if is_default else current_name

    # Container to hold either the label or the input
    container = ui.element('div').classes('inline-edit-container')

    with container:
        # State for editing mode
        editing_state = {'active': False}

        # The display label (shown when not editing)
        label_el = ui.label(display_name).classes(classes + ' cursor-pointer lists-rename')
        label_el.props(f'title="{tr_func("Rename")}"')

        # The input field (hidden initially)
        input_el = ui.input(value=display_name).classes('inline-edit-input').props('dense outlined')
        input_el.set_visibility(False)

        def start_editing():
            """Switch to edit mode."""
            if editing_state['active']:
                return
            editing_state['active'] = True
            input_el.value = label_el.text
            label_el.set_visibility(False)
            input_el.set_visibility(True)
            # Focus the input
            ui.run_javascript(f'document.querySelector("[id=\\"{input_el.id}\\"] input")?.focus(); document.querySelector("[id=\\"{input_el.id}\\"] input")?.select();')

        async def save_edit():
            """Save the new name and exit edit mode.

            Enter and blur both call this; leaving edit mode BEFORE the await
            makes the second call a no-op instead of a second write.
            """
            if not editing_state['active']:
                return
            new_name = input_el.value.strip()
            old_name = label_el.text
            cancel_edit()
            if new_name and new_name != old_name and lists_mgr:
                renamed = await _run_lists_write(lambda: lists_mgr.update_list(list_id, name=new_name))
                if not renamed:
                    return
                label_el.text = new_name
                ui.notify(f"{tr_func('List renamed to')}: {new_name}", type='positive')
                if on_save_callback:
                    on_save_callback()

        def cancel_edit():
            """Cancel editing and restore the label."""
            editing_state['active'] = False
            input_el.set_visibility(False)
            label_el.set_visibility(True)

        async def handle_keydown(e):
            """Handle keyboard events in the input."""
            if e.args.get('key') == 'Enter':
                await save_edit()
            elif e.args.get('key') == 'Escape':
                cancel_edit()

        # Attach event handlers
        label_el.on('click', start_editing, [])
        input_el.on('keydown', handle_keydown)
        input_el.on('blur', save_edit)


def _page_title():
    """The page's title: the My Lists drawing beside "Personal Lists"."""
    with ui.row().classes('items-center gap-3 no-wrap lists-title'):
        ui.icon(ICON_LISTS).classes('lists-title-icon')
        h1(tr('Personal Lists'), classes='text-2xl font-bold', style='color: var(--text-primary);')
        help_link('lists')


def _render_anonymous_lists_page():
    """Sign-in empty state for anonymous visitors. Reads no lists at all."""
    with ui.column().classes('w-full items-center gap-4 lists-anonymous'):
        _page_title()
        with ui.card().classes('p-8 items-center gap-3 lists-empty-card').mark('lists-anonymous-gate'):
            ui.icon('o_lock', size='lg').style('color: var(--text-muted);')
            ui.label(tr('Sign in to access your saved research lists.')).style(
                'color: var(--text-secondary);'
            )
            ui.button(
                tr('Sign in'),
                icon='o_login',
                on_click=lambda: create_login_dialog().open(),
            ).props('unelevated no-caps color=primary')


def create_lists_page():
    """Create the personal lists management page."""

    # Probe lifecycle point 1
    _lists_task_probe('initial_page_render')

    # State
    class ListsPageState:
        def __init__(self):
            self.selected_list_id: Optional[str] = None
            self.refresh_trigger: int = 0
            # One generation per pane. A read started earlier but answered later
            # (Retry clicked twice, two clicks on lists) must never replace a newer
            # one: each read takes the next number and renders only if it is still
            # the newest for its pane. A refresh draws both panes, a click the list.
            self.sidebar_generation: int = 0
            self.content_generation: int = 0
            # The preview: which row of the open list it shows (an index into `views`),
            # and a generation, so a slow page text never lands on a later choice.
            self.views: list = []
            self.views_list_id: Optional[str] = None
            self.rows: list = []
            self.preview_index: Optional[int] = None
            self.preview_generation: int = 0
            # The projects of the last render (the create dialog offers them).
            self.projects: dict = {}
            # The rows ticked to act on together (item ids, of the list in chosen_list_id),
            # each row's checkbox in `checks` (in the order of `views`), and the bar's box.
            self.chosen: set = set()
            self.chosen_list_id: Optional[str] = None
            self.checks: list = []
            self.bulk_box = None

    page_state = ListsPageState()

    # Sweep C2: anonymous visitors have no lists. Return BEFORE any
    # state.lists_mgr access: the old anonymous store was one server-wide
    # store shared by every visitor. Login reloads the page, so the full
    # page appears after sign-in.
    if not GlobalAuthState.is_logged_in():
        _render_anonymous_lists_page()
        return

    # Main container references
    lists_sidebar_container = None
    list_content_container = None
    preview_container = None
    layout = None

    def render_snapshot(lists_mgr, snap: ListsSnapshot, content: bool = True):
        """Render both panes from one snapshot (the list pane only when `content`).
        No Supabase call happens here."""
        page_state.refresh_trigger += 1
        page_state.projects = {} if snap.failed else (snap.data or {}).get('projects', {})
        render_lists_sidebar(lists_mgr=lists_mgr, snap=snap)
        if content and snap.selected_list_id == page_state.selected_list_id:
            render_list_content(lists_mgr=lists_mgr, snap=snap)
        # else: a list was chosen while this was read; select_list renders it.

    async def async_refresh_ui():
        """Read what the page shows (lists, projects, counts, the shown list's items) in
        ONE worker call (web/lists_reads.py), then render it. Every refresh comes here:
        a read on the event loop would stall every visitor for its round trips (GS-94).
        """
        lists_mgr = state.lists_mgr
        if lists_mgr is None:
            render_snapshot(None, ListsSnapshot(data={}, failed=True))
            return
        page_state.sidebar_generation += 1
        page_state.content_generation += 1
        sidebar_gen, content_gen = page_state.sidebar_generation, page_state.content_generation
        snap = await load_lists_snapshot(lists_mgr, page_state.selected_list_id)
        if client_gone(lists_sidebar_container) or sidebar_gen != page_state.sidebar_generation:
            return  # the page was left, or a newer refresh owns the sidebar
        # A click since this read started owns the list pane: draw the sidebar only.
        render_snapshot(lists_mgr, snap, content=content_gen == page_state.content_generation)

    def refresh_ui():
        """For synchronous callbacks (a rename, an item edit): schedule the refresh."""
        _schedule_async_refresh('refresh_ui')

    def _render_loading(container):
        container.clear()
        with container:
            ui.spinner(size='lg', color='primary').classes('mx-auto my-8')

    def _render_load_failed(container, message: str):
        """The lists (or a list's items) could not be read: say so, never "no lists"."""
        container.clear()
        with container:
            with ui.column().classes('w-full items-center py-8 gap-2').mark('lists-load-failed'):
                ui.icon('o_cloud_off', size='3rem').style('color: var(--text-muted);')
                ui.label(message).classes('text-center').style('color: var(--text-secondary);')
                ui.button(tr('Retry'), icon=ICON_REFRESH,
                          on_click=lambda: _schedule_async_refresh('retry')).props('flat no-caps color=primary')

    async def _logged_refresh(reason: str):
        """A refresh nobody awaits: an exception is logged here, never lost and never
        toasted (the loaders return failures as data; this is for the unexpected)."""
        try:
            await async_refresh_ui()
        except Exception:
            logger.exception("Lists page: the refresh (%s) failed", reason)

    def _schedule_async_refresh(reason: str):
        """Schedule an async_refresh_ui() task, emitting task-probe log at lifecycle
        points 2 and 3 (verifies NiceGUI task-per-callback)."""
        _lists_task_probe('asyncio.create_task(async_refresh_ui())', reason=reason)
        task = asyncio.create_task(_logged_refresh(reason))
        _lists_task_probe('async_refresh_task_created', reason=reason, created_task_id=id(task))
        return task

    # --- Create New List Dialog ---
    def show_create_list_dialog(projects: Optional[dict] = None):
        """Show dialog to create a new list: its name, its colour, and its project when the
        visitor has projects (a list in a project takes the project's colour)."""
        projects = projects or {}
        with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px] lists-dialog'):
            h3(tr('Create New List'), classes='text-xl font-bold mb-4')

            list_name = ui.input(label=tr('List Name')).classes('w-full mb-4').props('autofocus')

            selected_project = {'value': None}
            if projects:
                options = {None: tr('(No project - standalone)')}
                options.update({pid: pdata.get('name', 'Unnamed') for pid, pdata in projects.items()})
                ui.select(options, value=None, label=tr('Add to project (optional)'),
                          on_change=lambda e: selected_project.update({'value': e.value})
                          ).classes('w-full mb-4').props('outlined dense')

            # Colour: one swatch per colour, the chosen one ringed
            ui.label(tr('Color')).classes('text-sm font-semibold mb-2').style('color: var(--text-secondary);')
            selected_color = {'value': DEFAULT_LIST_COLOUR}
            swatches = []

            def choose(colour, chosen):
                selected_color['value'] = colour
                for swatch in swatches:
                    swatch.classes(remove='is-chosen')
                chosen.classes(add='is-chosen')

            with ui.row().classes('gap-2 mb-2 flex-wrap'):
                for colour in LIST_COLOURS:
                    swatch = ui.button().props(f'flat round dense aria-label="{tr("Color")} {colour}"').classes(
                        'lists-swatch' + (' is-chosen' if colour == DEFAULT_LIST_COLOUR else '')
                    ).style(f'background-color: {colour};')
                    swatch.on('click', lambda c=colour, s=swatch: choose(c, s))
                    swatches.append(swatch)
            if projects:
                ui.label(tr('Color will be inherited from the project, or gold for standalone lists.')).classes(
                    'text-xs mb-2').style('color: var(--text-muted);')

            async def create_list():
                name = list_name.value.strip()
                if not name:
                    ui.notify(tr('Please enter a list name'), type='warning')
                    return

                if state.lists_mgr:
                    list_id = await _run_lists_write(
                        lambda: state.lists_mgr.create_list(
                            name, color=selected_color['value'], project_id=selected_project['value'])
                    )
                    if not list_id:
                        return
                    ui.notify(f"{tr('List created')}: {name}", type='positive')
                    dialog.close()
                    page_state.selected_list_id = str(list_id) if isinstance(list_id, (str, int)) else None
                    await async_refresh_ui()
                else:
                    ui.notify(tr('Lists manager not available'), type='negative')

            list_name.on('keydown.enter', create_list).props('enterkeyhint=done')
            with ui.row().classes('w-full justify-end gap-2 mt-4'):
                ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
                ui.button(tr('Create'), on_click=create_list).props('unelevated no-caps color=primary')

        dialog.open()

    # --- Delete List Dialog ---
    def show_delete_list_dialog(list_id: str, list_name: str):
        """Show confirmation dialog to delete a list."""
        with ui.dialog() as dialog, ui.card().classes('p-6 lists-dialog'):
            h3(tr('Delete List?'), classes='text-xl font-bold mb-2')
            ui.label(f"{tr('Are you sure you want to delete')}: {list_name}?").classes('mb-4').style('color: var(--text-secondary);')
            ui.label(tr('All items in this list will be removed.')).classes('text-sm text-negative mb-4')

            async def delete_list():
                if state.lists_mgr:
                    deleted = await _run_lists_write(lambda: state.lists_mgr.delete_list(list_id))
                    if not deleted:
                        # 0 rows usually means another tab already deleted it: close the
                        # now-stale dialog and refresh (the runner toasted the failure).
                        dialog.close()
                        await async_refresh_ui()
                        return
                    ui.notify(f"{tr('List deleted')}: {list_name}", type='info')
                    dialog.close()
                    page_state.selected_list_id = None
                    await async_refresh_ui()

            with ui.row().classes('w-full justify-end gap-2'):
                ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
                ui.button(tr('Delete'), on_click=delete_list).props('unelevated no-caps color=negative')

        dialog.open()

    # --- Trash Dialog ---
    async def show_trash_dialog():
        """Show dialog with deleted lists (trash). The read runs off the loop."""
        if not state.lists_mgr:
            return

        deleted_lists = await load_deleted_lists(state.lists_mgr)
        if client_gone(lists_sidebar_container):
            return  # the tab was closed while the trash was read
        if deleted_lists is None:
            ui.notify(tr('Your lists could not be loaded. Check your connection and try again.'),
                      type='negative')
            return

        with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[500px] lists-dialog'):
            with ui.row().classes('items-center gap-2 mb-4'):
                ui.icon(ICON_TRASH, size='sm').style('color: var(--text-secondary);')
                h3(tr('Trash'), classes='text-xl font-bold')

            if not deleted_lists:
                ui.label(tr('Trash is empty.')).classes('mb-4').style('color: var(--text-muted);')
                ui.button(tr('Close'), on_click=dialog.close).props('flat no-caps')
            else:
                ui.label(tr('{} deleted lists').format(len(deleted_lists))).classes('mb-2').style('color: var(--text-secondary);')

                # List of deleted lists
                trash_list = ui.column().classes('w-full max-h-60 overflow-auto gap-1 mb-4 lists-trash')
                selected_list_id = {'value': None}

                def select_item(list_id, btn):
                    selected_list_id['value'] = list_id
                    # Update selection visuals
                    for child in trash_list:
                        if hasattr(child, 'classes'):
                            child.classes(remove='is-selected')
                    btn.classes(add='is-selected')

                with trash_list:
                    for lst in deleted_lists:
                        from datetime import datetime
                        deleted_at = lst.get('deleted_at')
                        if deleted_at:
                            if isinstance(deleted_at, (int, float)):
                                deleted_str = datetime.fromtimestamp(deleted_at).strftime('%Y-%m-%d %H:%M')
                            else:
                                deleted_str = str(deleted_at)[:16]
                        else:
                            deleted_str = tr('Unknown')

                        count = lst.get('count', 0)
                        with ui.row().classes('w-full items-center justify-between p-2 rounded cursor-pointer lists-trash-row') as row:
                            row.on('click', lambda e, lid=lst['id'], r=row: select_item(lid, r))
                            ui.label(f"{lst['name']} ({count} {tr('items')})")
                            ui.label(f"{tr('Deleted')}: {deleted_str}").classes('text-sm').style('color: var(--text-muted);')

                # Action buttons
                with ui.row().classes('w-full justify-end gap-2 flex-wrap'):
                    async def restore_selected():
                        if not selected_list_id['value']:
                            ui.notify(tr('Please select a list to restore.'), type='warning')
                            return
                        if hasattr(state.lists_mgr, 'restore_list'):
                            restored = await _run_lists_write(
                                lambda: state.lists_mgr.restore_list(selected_list_id['value'])
                            )
                            if not restored:
                                # 0 rows usually means another tab already did it: close the
                                # now-stale dialog and refresh (the runner toasted the failure).
                                dialog.close()
                                await async_refresh_ui()
                                return
                            ui.notify(tr('List restored'), type='positive')
                            dialog.close()
                            await async_refresh_ui()

                    async def delete_permanently():
                        if not selected_list_id['value']:
                            ui.notify(tr('Please select a list to delete.'), type='warning')
                            return
                        if hasattr(state.lists_mgr, 'permanently_delete_list'):
                            purged = await _run_lists_write(
                                lambda: state.lists_mgr.permanently_delete_list(selected_list_id['value'])
                            )
                            if not purged:
                                # 0 rows usually means another tab already did it: close the
                                # now-stale dialog and refresh (the runner toasted the failure).
                                dialog.close()
                                await async_refresh_ui()
                                return
                            ui.notify(tr('List deleted permanently'), type='info')
                            dialog.close()
                            await async_refresh_ui()

                    async def empty_trash():
                        if hasattr(state.lists_mgr, 'empty_trash'):
                            # 0 deleted is a legitimate answer, so only None is a failure.
                            count = await _run_lists_write(
                                lambda: state.lists_mgr.empty_trash(), falsy_is_failure=False
                            )
                            if count is None:
                                # The runner already toasted the failure. A partial Empty Trash
                                # may have deleted some rows, so close this now-stale dialog
                                # (its rows and ids may be gone) and refresh the page.
                                dialog.close()
                                await async_refresh_ui()
                                return
                            ui.notify(tr('Deleted {} lists permanently.').format(count), type='info')
                            dialog.close()
                            await async_refresh_ui()

                    ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
                    ui.button(tr('Empty Trash'), on_click=empty_trash).props('flat no-caps color=negative')
                    ui.button(tr('Delete Permanently'), on_click=delete_permanently).props('outline no-caps color=negative')
                    ui.button(tr('Restore'), on_click=restore_selected).props('unelevated no-caps color=primary')

        dialog.open()

    # --- Edit Item Dialog ---
    def show_edit_item_dialog(item_id: str, item_data: dict, display_shelfmark: str):
        """Show dialog to edit item notes and tags.

        display_shelfmark names the item as its row does (library, the catalogue's
        shelfmark when the row has none, and the page).
        """
        with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[500px] lists-dialog'):
            h3(tr('Edit Item'), classes='text-xl font-bold mb-2')

            ui.label(f"{tr('Item')}: {display_shelfmark}").classes('text-sm mb-4').style('color: var(--text-secondary);')

            note_input = ui.textarea(
                label=tr('Notes'),
                value=item_data.get('note', '')
            ).classes('w-full mb-4').props('outlined rows=3')

            tags_text = ', '.join(item_data.get('tags', []))
            tags_input = ui.input(
                label=tr('Tags (comma-separated)'),
                value=tags_text
            ).classes('w-full mb-4').props('outlined')

            async def save_changes():
                if state.lists_mgr:
                    # Update note (the manager methods are async: a bare call never ran)
                    new_note = note_input.value
                    if new_note != item_data.get('note', ''):
                        noted = await _run_lists_write(
                            lambda: state.lists_mgr.update_item_note(item_id, new_note)
                        )
                        if not noted:
                            return

                    # Update tags -- only when the field was changed: it splits on ',', so
                    # re-reading an untouched field would split a tag holding a comma
                    new_tags = [t.strip() for t in tags_input.value.split(',') if t.strip()]
                    if tags_input.value != tags_text and new_tags != item_data.get('tags', []):
                        tagged = await _run_lists_write(
                            lambda: state.lists_mgr.update_item_tags(item_id, new_tags)
                        )
                        if not tagged:
                            return

                    ui.notify(tr('Item updated'), type='positive')
                    dialog.close()
                    refresh_ui()

            with ui.row().classes('w-full justify-end gap-2'):
                ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
                ui.button(tr('Save'), on_click=save_changes).props('unelevated no-caps color=primary')

        dialog.open()

    # --- Render Lists Sidebar ---
    def render_lists_sidebar(lists_mgr, snap: ListsSnapshot):
        """Render the lists column with project tree, from the snapshot (no reads).

        snap.counts may be None (the counts could not be read: no badges) or a
        (possibly empty) dict that holds the recent list's count too.

        Keeps the _t_render_start / try / finally instrumentation harness and
        the _schedule_async_refresh task-probe wiring, and emits request_id in
        the decomposition log line.
        """
        from web.supabase_client import _INSTRUMENTATION_ENABLED, _inst_snapshot, _inst_request_id
        import json as _json
        import time as _time

        _t_render_start = _time.perf_counter() if _INSTRUMENTATION_ENABLED else None
        data = snap.data
        counts = snap.counts

        try:
            if snap.failed or lists_mgr is None:
                _render_load_failed(lists_sidebar_container, tr(
                    'Your lists could not be loaded. Check your connection and try again.'))
                return

            async def _select_from_sidebar(list_id, mgr=lists_mgr, threaded=snap):
                await select_list(list_id, lists_mgr=mgr, snap=threaded)

            create_project_tree(
                lists_mgr=lists_mgr,
                container=lists_sidebar_container,
                on_select=_select_from_sidebar,
                selected_list_id=page_state.selected_list_id,
                on_refresh=lambda: _schedule_async_refresh('project_tree_refresh'),
                data=data,
                counts=counts,
            )
        finally:
            if _INSTRUMENTATION_ENABLED:
                sidebar_ms = (_time.perf_counter() - _t_render_start) * 1000.0
                snap = _inst_snapshot()
                L = S = Cp = 0
                # The snapshot's `data`, read in the worker: never fetch again here
                # (a fetch in finally: would contaminate the numbers and run on the loop).
                for _lid, _ldata in (data or {}).get('lists', {}).items():
                    L += 1
                    if _ldata.get('project_id'):
                        Cp += 1
                    else:
                        S += 1

                predicted_queries = 4 + L + 2 * S
                logger.info(
                    'lists_sidebar_decomposition=%s',
                    _json.dumps({
                        'phase': '92.2',
                        'event': 'lists_sidebar_decomposition',
                        'request_id': _inst_request_id.get(),
                        'sidebar_render_ms': sidebar_ms,
                        'decomposition': {
                            'L': L,
                            'S': S,
                            'Cp': Cp,
                            'Cs': S,
                            'predicted_queries_from_codex_formula': '4 + L + 2*S',
                            'predicted_query_count': predicted_queries,
                        },
                        'delta_vs_codex_formula': {
                            'observed_minus_predicted': snap['query_count'] - predicted_queries,
                            'ratio': (snap['query_count'] / predicted_queries) if predicted_queries > 0 else None,
                        },
                    }, sort_keys=True),
                )

    # --- Select List ---
    async def select_list(list_id: str, lists_mgr, snap: ListsSnapshot):
        """Select a list to view its contents: its items are read off the loop, the
        rest comes from the sidebar's snapshot."""
        # Probe lifecycle point 4
        _lists_task_probe('list_select_callback', list_id=list_id)
        page_state.selected_list_id = list_id
        page_state.content_generation += 1
        generation = page_state.content_generation
        _render_loading(list_content_container)  # in place at once, filled when the items come
        # Under 769px the list renders below the stacked lists column (common.css,
        # "Lists"), out of sight of the tap that chose it: bring it up. Through the
        # container's client: a tile that was clicked has just been cleared with the pane.
        list_content_container.client.run_javascript(
            'if (window.innerWidth <= 768) {'
            f" const el = document.getElementById('c{list_content_container.id}');"
            " if (el) el.scrollIntoView({behavior: 'smooth', block: 'start'}); }"
        )
        # The column marks the list chosen at once, before its items come.
        render_lists_sidebar(lists_mgr=lists_mgr, snap=snap)
        items = await load_list_items(lists_mgr, list_id, snap.data.get('lists', {}))
        if client_gone(list_content_container) or generation != page_state.content_generation:
            return  # the page was left, or a later click or refresh owns the list pane
        render_list_content(lists_mgr=lists_mgr, snap=replace(
            snap, selected_list_id=list_id, items=items, items_failed=items is None))

    # --- The first state: every list as a tile ---
    def render_overview(lists_mgr, snap: ListsSnapshot):
        """No list open: each list as a tile (its colour, name, count and project), the
        recent list first, so the first click opens a list."""
        data = snap.data
        counts = snap.counts
        projects = data.get('projects', {})
        by_project = lists_mgr.get_lists_by_project(data=data)
        standalone = by_project.get(None, [])
        ordered = ([lst for lst in standalone if lst.get('is_system')]
                   + [lst for pid in projects for lst in by_project.get(pid, [])]
                   + [lst for lst in standalone if not lst.get('is_system')])

        if not [lst for lst in ordered if not lst.get('is_system')]:
            with ui.column().classes('w-full items-center py-12 gap-3 lists-empty').mark('lists-empty'):
                ui.icon(ICON_LISTS, size='4rem').classes('lists-empty-icon')
                ui.label(tr('No lists yet')).classes('text-xl font-semibold').style('color: var(--text-primary);')
                ui.label(tr('Add items from search results')).style('color: var(--text-secondary);')
                ui.button(tr('Create List'), icon='o_playlist_add',
                          on_click=lambda: show_create_list_dialog(projects)
                          ).props('unelevated no-caps color=primary')
            if not ordered:
                return

        ui.label(tr('Select a list to view its contents')).classes('text-sm mb-3 lists-overview-hint').style(
            'color: var(--text-secondary);')
        with ui.element('div').classes('w-full lists-overview').mark('lists-overview'):
            for lst in ordered:
                list_id = lst.get('id')
                colour = (lists_mgr.get_list_display_color(list_id, data=data)
                          if hasattr(lists_mgr, 'get_list_display_color') else lst.get('color', DEFAULT_LIST_COLOUR))
                count = None
                if counts is not None:
                    try:
                        count = counts.get(int(list_id), 0)
                    except (TypeError, ValueError):
                        count = 0
                project = projects.get(str(lst.get('project_id'))) if lst.get('project_id') else None
                tile = ui.element('div').classes('lists-tile').props('role=button tabindex=0')
                tile.style(f'--list-colour: {colour};')

                async def _open(_e=None, lid=list_id, mgr=lists_mgr, threaded=snap):
                    await select_list(lid, lists_mgr=mgr, snap=threaded)

                _clickable(tile, _open, 'tile')
                with tile:
                    ui.label(localize_list_name(lst)).classes('lists-tile-name')
                    with ui.row().classes('items-center gap-2 no-wrap lists-tile-meta'):
                        if count is not None:
                            ui.label(f"{count} {tr('items')}")
                        if project:
                            ui.icon('o_folder', size='1rem')
                            ui.label(project.get('name', ''))
                        elif lst.get('is_system'):
                            ui.label(tr('System List'))

    # --- The preview pane ---
    def _render_preview_placeholder():
        preview_container.clear()
        page_state.preview_index = None
        layout.classes(remove='preview-open')
        with preview_container:
            with ui.column().classes('w-full items-center justify-center gap-3 py-12 px-4 lists-preview-empty'):
                ui.icon('o_preview', size='3rem').style('color: var(--text-muted);')
                ui.label(tr('Choose a shelfmark in the list to preview it here.')).classes(
                    'text-center').style('color: var(--text-muted);')

    def close_preview():
        """Close the preview (where it opens over the page) and leave the row unmarked."""
        for row in page_state.rows:
            row.classes(remove='is-selected')
        _render_preview_placeholder()

    async def show_preview(index: int):
        """Show the list's row *index* in the preview pane: everything known at once, the
        page's text when it is read (the latest choice wins)."""
        drawn = _draw_preview(index)
        if drawn is not None:
            await asyncio.sleep(0)   # the pane is drawn before the page's text is read
            await _load_preview_text(*drawn)

    async def _logged_preview_text(drawn):
        try:
            await _load_preview_text(*drawn)
        except Exception:
            logger.exception("Lists preview: the page text was not shown")

    def _draw_preview(index: int):
        """Draw the preview of row *index*, its text box waiting; None when there is no
        such row. Answers what _load_preview_text needs."""
        if not page_state.views or not 0 <= index < len(page_state.views):
            return None
        view = page_state.views[index]
        page_state.preview_index = index
        page_state.preview_generation += 1
        generation = page_state.preview_generation
        for i, row in enumerate(page_state.rows):
            if i == index:
                row.classes(add='is-selected')
            else:
                row.classes(remove='is-selected')
        layout.classes(add='preview-open')

        preview_container.clear()
        with preview_container:
            with ui.row().classes('w-full items-center no-wrap gap-1 lists-preview-bar'):
                ui.label(f'{index + 1} / {len(page_state.views)}').classes('text-xs lists-preview-pos').props('dir=ltr')
                ui.space()
                ui.button(icon='o_navigate_before', on_click=lambda: show_preview(index - 1)).props(
                    f'flat round dense aria-label="{tr("Previous")}"'
                    + (' disable' if index == 0 else '')).classes('lists-step').tooltip(tr('Previous'))
                ui.button(icon='o_navigate_next', on_click=lambda: show_preview(index + 1)).props(
                    f'flat round dense aria-label="{tr("Next")}"'
                    + (' disable' if index >= len(page_state.views) - 1 else '')).classes('lists-step').tooltip(tr('Next'))
                ui.button(icon='o_close', on_click=close_preview).props(
                    f'flat round dense aria-label="{tr("Close")}"').classes('lists-preview-close').tooltip(tr('Close'))

            thumb = list_item_thumbnail(view)
            if thumb:
                with ui.link(target=view['browse_url']).classes('lists-preview-image').props(
                        f'aria-label="{tr("Browse")}: {view["shelfmark"]}"'):
                    ui.html(f'<img src="{thumb}" alt="" loading="lazy" decoding="async" '
                            f'onerror="this.closest(\'.lists-preview-image\').classList.add(\'no-image\')" />',
                            sanitize=False)

            ui.label(view['shelfmark'] or '').classes('lists-preview-title').props('role=heading aria-level=2')
            if view['library_name']:
                ui.label(view['library_name']).classes('text-sm').style('color: var(--text-secondary);')
            if view['title']:
                ui.label(view['title']).classes('text-sm lists-preview-heading').props('dir=auto')
            if view['note'] or view['tags']:
                _render_note_and_tags(view)

            with ui.row().classes('w-full gap-2 flex-wrap lists-preview-actions'):
                ui.button(tr('Browse the shelfmark'), icon=ICON_BROWSE,
                          on_click=lambda url=view['browse_url']: ui.navigate.to(url)
                          ).props('unelevated no-caps color=primary').classes('w-full')
                ui.button(tr('Open in Joins Lab'), icon=ICON_JOINS,
                          on_click=lambda sid=view['sys_id']: ui.navigate.to(f'/joins-lab?sys_id={sid}', new_tab=True)
                          ).props('outline no-caps dense color=primary').classes('px-3')
                if WEB_PUZZLE_ENABLED:
                    ui.button(tr('Add to Puzzle'), icon=ICON_PUZZLE,
                              on_click=lambda sid=view['sys_id']: ui.navigate.to(f'/puzzle?add={sid}')
                              ).props('outline no-caps dense color=primary').classes('px-3')

            text_box = ui.element('div').classes('w-full lists-preview-text').mark('lists-preview-text')
            with text_box:
                ui.spinner(size='sm', color='primary').classes('mx-auto my-4')
        return view, text_box, generation

    async def _load_preview_text(view: dict, text_box, generation: int):
        """Read the previewed page's text and show it, unless another row was chosen since."""
        text = ''
        try:
            from web.services import get_service
            service = get_service()
            if service.is_ready:
                page_data = service.get_browse_page(view['sys_id'], p_num=list_item_preview_page(view['page']))
                if page_data and page_data.text:
                    text = page_data.text
        except Exception as e:
            logger.error(f"Lists preview: the page text was not read: {e}")
        if client_gone(preview_container) or generation != page_state.preview_generation:
            return   # the page was left, or another row was chosen meanwhile
        text_box.clear()
        with text_box:
            if text:
                cut = len(text) > PREVIEW_TEXT_MAX
                ui.label(text[:PREVIEW_TEXT_MAX] + ('…' if cut else '')).classes(
                    'text-sm whitespace-pre-wrap lists-preview-body').props('dir=rtl')
            else:
                ui.label(tr('No text preview available')).classes('text-xs italic').style(
                    'color: var(--text-muted);')

    def _render_note_and_tags(view: dict):
        if view['note']:
            with ui.row().classes('items-start gap-2 no-wrap lists-note'):
                ui.icon('o_sticky_note_2', size='xs').classes('mt-0.5')
                ui.label(view['note']).classes('text-xs whitespace-pre-wrap').props('dir=auto')
        if view['tags']:
            with ui.row().classes('gap-1 flex-wrap'):
                for tag in view['tags']:
                    ui.label(tag).classes('lists-tag').props('dir=auto')

    # --- Render List Content ---
    # -- Several rows at once: export, the Reading Desk, the Puzzle, remove ----------------

    def _chosen_views() -> list:
        """The ticked rows of the list shown, in the list's order."""
        if page_state.chosen_list_id != page_state.views_list_id:
            return []
        return [view for view in page_state.views if view['item_id'] in page_state.chosen]

    def _choose(item_id: str, on: bool, list_id: str, is_system: bool):
        if page_state.chosen_list_id != list_id:
            return                                  # a row of a list no longer shown
        if on:
            page_state.chosen.add(item_id)
        else:
            page_state.chosen.discard(item_id)
        _draw_bulk(list_id, is_system)

    def _choose_all(on: bool, list_id: str, is_system: bool):
        """Tick (or untick) every row the filter shows."""
        if page_state.chosen_list_id != list_id:
            return
        for view, row, check in zip(page_state.views, page_state.rows, page_state.checks):
            if on and not row.visible:
                continue
            if on:
                page_state.chosen.add(view['item_id'])
            else:
                page_state.chosen.discard(view['item_id'])
            check.set_value(on)
        _draw_bulk(list_id, is_system)

    def _draw_bulk(list_id: str, is_system: bool):
        box = page_state.bulk_box
        if box is None or client_gone(box):
            return
        box.clear()
        chosen = _chosen_views()
        n = len(chosen)
        box.classes(add='has-chosen') if n else box.classes(remove='has-chosen')
        with box:
            with ui.row().classes('w-full items-center gap-1 lists-bulk-row'):
                every = bool(page_state.views) and n == len(page_state.views)
                ui.checkbox(
                    tr('{n} chosen').format(n=n) if n else tr('Choose all shelfmarks'),
                    value=every if (every or not n) else None,
                    on_change=lambda e: _choose_all(bool(e.value), list_id, is_system),
                ).props('dense').classes('lists-bulk-all')
                if not n:
                    return
                ui.space()
                with ui.row().classes('items-center gap-0 lists-bulk-actions'):
                    ui.button(tr('Export'), icon=ICON_EXPORT,
                              on_click=lambda: export_chosen(list_id)).props(
                        'flat dense no-caps color=primary').tooltip(tr('Export'))
                    ui.button(tr('Open in the Reading Desk'), icon=ICON_BROWSE,
                              on_click=lambda: open_chosen_in_desk()).props(
                        'flat dense no-caps color=primary').tooltip(
                        tr('Open in the Reading Desk'))
                    if WEB_PUZZLE_ENABLED:
                        ui.button(tr('Add to the Puzzle'), icon=ICON_PUZZLE,
                                  on_click=lambda: add_chosen_to_puzzle()).props(
                            'flat dense no-caps color=primary').tooltip(
                            tr('Add to the Puzzle'))
                    if not is_system:
                        ui.button(tr('Remove from the list'), icon=ICON_REMOVE,
                                  on_click=lambda: confirm_remove_chosen(list_id)).props(
                            'flat dense no-caps color=negative').tooltip(
                            tr('Remove from the list'))

    async def export_chosen(list_id: str):
        """The ticked rows to Excel. Every row ticked is the whole list's export; fewer are sent
        in a POST body (``/api/export/list/<id>/excel``), never in the address, which a long
        choice would take past the proxy's request-line limit, and the answer saved as a file."""
        ids = [view['item_id'] for view in _chosen_views()]
        if not ids:
            return
        url = f"/api/export/list/{quote(str(list_id), safe='')}/excel"
        if len(ids) == len(page_state.views):
            ui.download(url)
            return
        status = await _run_page_js(list_content_container,
                                    _EXPORT_CHOSEN_JS % (json.dumps(url), json.dumps({'items': ids})))
        if client_gone(list_content_container):
            return
        if status != 200:
            ui.notify(tr('Export failed'), type='negative')

    async def open_chosen_in_desk():
        """The ticked manuscripts in the Reading Desk (each once), as many as it holds."""
        from web.reading_desk_handoff import choice_limit, open_in_reading_desk
        entries, seen = [], set()
        for view in _chosen_views():
            if view['sys_id'] and view['sys_id'] not in seen:
                seen.add(view['sys_id'])
                entries.append({'sys_id': view['sys_id'], 'shelfmark': view['catalogue_shelfmark'] or view['sys_id']})
        if not entries:
            return
        room = choice_limit()
        ids = [e['sys_id'] for e in entries]
        fits = await asyncio.to_thread(room.take, ids)
        if client_gone(list_content_container):
            return
        if len(fits) < len(ids):
            over = room.refusal(fits, list(fits) + [ids[len(fits)]])
            if over is not None:
                ui.notify(refusal_message(over, tr), type='info')
        if fits:
            open_in_reading_desk([e for e in entries if e['sys_id'] in set(fits)])

    def add_chosen_to_puzzle():
        """The ticked manuscripts added to the Puzzle, as many as it holds; the Puzzle says what
        did not fit (handed over as the shelf picker's Add to Puzzle hands them)."""
        from web.joins_lab_storage import PUZZLE_STAGING_SOURCE_SHELF, stage_fragments_for_puzzle
        ids = list(dict.fromkeys(view['sys_id'] for view in _chosen_views() if view['sys_id']))
        if not ids:
            return
        room = limit_for('puzzle')
        fits = room.take(ids)
        if len(fits) < len(ids):
            over = room.refusal(fits, list(fits) + [ids[len(fits)]])
            if over is not None:
                ui.notify(refusal_message(over, tr), type='info')
        if not stage_fragments_for_puzzle(fits, source=PUZZLE_STAGING_SOURCE_SHELF):
            ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
            return
        ui.navigate.to('/puzzle')

    def confirm_remove_chosen(list_id: str):
        """Ask first, then remove the ticked rows from the list."""
        ids = [view['item_id'] for view in _chosen_views()]
        if not ids:
            return
        question = (tr('Remove 1 item from this list?') if len(ids) == 1
                    else tr('Remove {n} items from this list?').format(n=len(ids)))
        with ui.dialog() as dialog, ui.card().classes('p-6 lists-dialog'):
            ui.label(question).classes('text-lg')
            with ui.row().classes('w-full justify-end gap-2 mt-4'):
                ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')

                async def _remove():
                    dialog.close()
                    await remove_items_from_list(ids, list_id)

                ui.button(tr('Remove from the list'), icon=ICON_REMOVE, on_click=_remove).props(
                    'unelevated no-caps color=negative').mark('lists-bulk-remove-confirm')
        dialog.open()

    async def _remove_one(item_id: str, list_id: str) -> bool:
        result = await _run_lists_write(
            lambda: state.lists_mgr.remove_item_from_list(item_id, list_id)
        )
        if not result:
            return False
        return True

    async def remove_items_from_list(item_ids: list, list_id: str):
        """Remove each row in turn; a failed write stops there (it has said so) and the list is
        read again, so what is shown is what the list holds."""
        if not state.lists_mgr:
            return
        removed = 0
        for item_id in item_ids:
            if not await _remove_one(item_id, list_id):
                break
            removed += 1
        page_state.chosen.difference_update(item_ids[:removed])
        if removed == 1:
            ui.notify(tr('Item removed from list'), type='info')
        elif removed:
            ui.notify(tr('{n} items removed from the list').format(n=removed), type='info')
        await async_refresh_ui()

    def render_list_content(lists_mgr, snap: ListsSnapshot):
        """Render the selected list's content from the snapshot (no reads here):
        snap.data for its name and colour, snap.items for its items, snap.counts
        for the count shown. With no list selected: every list as a tile."""
        list_content_container.clear()
        # The row previewed before a redraw (an edit, a refresh) is previewed again after it.
        previewed = None
        if (page_state.preview_index is not None and page_state.preview_index < len(page_state.views)
                and page_state.views_list_id == page_state.selected_list_id):
            previewed = page_state.views[page_state.preview_index]['item_id']
        page_state.views, page_state.rows = [], []
        _render_preview_placeholder()

        with list_content_container:
            if not page_state.selected_list_id:
                layout.classes(remove='has-list')
                if lists_mgr and not snap.failed:
                    render_overview(lists_mgr, snap)
                return
            layout.classes(add='has-list')

            if not lists_mgr:
                ui.label(tr('Lists manager not available')).classes('text-negative')
                return
            if snap.failed:
                return  # the lists column says the lists could not be loaded

            data = snap.data
            counts = snap.counts
            list_id = page_state.selected_list_id
            lists = data.get('lists', {})
            list_data = lists.get(list_id)

            if not list_data:
                ui.label(tr('List not found')).classes('text-negative')
                return

            is_system = list_data.get('is_system', False)
            is_recent = is_recent_list_entry(list_id, lists)
            # Use project-inherited color — pass data= to avoid a second .data fetch
            display_color = (
                lists_mgr.get_list_display_color(list_id, data=data)
                if hasattr(lists_mgr, 'get_list_display_color')
                else list_data.get('color', DEFAULT_LIST_COLOUR)
            )
            items_list = snap.items if (not snap.items_failed and snap.selected_list_id == list_id) else None
            # The id the note/tag edit and Remove act on. An ordinary list's items are raw
            # list_items rows, whose row id is 'id' (they have no 'item_id'); the edit and
            # remove calls do int(item_id) and address that row. Only the recent list's
            # formatted items carry 'item_id'.
            items_data = [
                (item.get('item_id') if is_recent else str(item.get('id')), item)
                for item in (items_list or [])
            ]
            # expected_count: prefer threaded counts dict over len(items_data) when available.
            # W3: the recent system list is never in the batched counts dict (its items live in
            # recent_items, not list_items), so trust the actually-loaded items_data for it rather
            # than the stale batched value.
            expected_count = len(items_data)
            if counts is not None and not is_recent:
                try:
                    expected_count = counts.get(int(list_id), len(items_data))
                except (TypeError, ValueError):
                    expected_count = len(items_data)

            # The list's head: its colour, its name (click to rename), its count and actions
            with ui.element('div').classes('w-full lists-head').style(f'--list-colour: {display_color};'):
                with ui.row().classes('w-full items-center justify-between gap-2 lists-head-row'):
                    with ui.column().classes('gap-0 min-w-0'):
                        create_inline_edit_label(
                            current_name=list_data.get('name', 'Unnamed'),
                            list_id=list_id,
                            is_system=is_system,
                            lists_mgr=lists_mgr,
                            tr_func=tr,
                            classes='text-2xl font-bold lists-head-name',
                            on_save_callback=refresh_ui,
                            is_default=list_data.get('is_default', False),
                        )
                        with ui.row().classes('items-center gap-2 text-sm lists-head-meta'):
                            if items_list is not None:
                                ui.label(f"{expected_count} {tr('items')}")
                            project_id = list_data.get('project_id')
                            project = data.get('projects', {}).get(str(project_id)) if project_id else None
                            if project:
                                ui.icon('o_folder', size='1rem')
                                ui.label(project.get('name', ''))
                            if is_system:
                                ui.label(tr('System List'))

                    with ui.row().classes('items-center gap-1 no-wrap lists-head-actions'):
                        # Add from the shelf: several at once, into the list shown.
                        # Not on the recent list, which the site fills by itself.
                        if not is_recent:
                            shelf_pick_button(
                                on_open=lambda lid=list_id, mgr=lists_mgr: _shelf_add_to_list(lid, mgr),
                                multi=True, purpose='lists', label=tr('Add from the shelf'),
                                confirm_label=tr('Add them to this list'),
                                props='flat no-caps color=primary', icon=ICON_SHELF,
                                limit=lambda: limit_for('lists'),
                                testid='lists-shelf-pick')
                        ui.button(
                            tr('Export'),
                            icon=ICON_EXPORT,
                            on_click=lambda: export_list(list_id, snap)
                        ).props('flat no-caps color=primary')
                        if not is_system:
                            with ui.button(icon='o_more_vert').props(
                                    f'flat round dense aria-label="{tr("More actions")}"').tooltip(tr('More actions')):
                                with ui.menu():
                                    ui.menu_item(tr('Add to project...'), on_click=lambda lid=list_id: show_move_to_project_dialog(
                                        lists_mgr, lid, refresh_ui, projects=data.get('projects', {})))
                                    ui.menu_item(tr('Delete'), on_click=lambda lid=list_id, name=list_data.get('name', ''): (
                                        show_delete_list_dialog(lid, name))).classes('text-negative')

            # The items read with the snapshot (or by select_list), never here.
            if items_list is None:
                ui.label(tr('This list could not be loaded. Check your connection and try again.')
                         ).classes('text-negative mt-4').mark('lists-items-failed')
                ui.button(tr('Retry'), icon=ICON_REFRESH,
                          on_click=lambda: _schedule_async_refresh('retry_items')).props('flat no-caps color=primary')
                return

            if not items_data:
                with ui.column().classes('w-full items-center justify-center py-16 gap-2 lists-empty'):
                    ui.icon('o_inbox', size='4rem').style('color: var(--text-muted);')
                    ui.label(tr('This list is empty')).classes('text-lg').style('color: var(--text-muted);')
                    if not is_system:
                        ui.label(tr('Add items from search results')).classes('text-sm').style('color: var(--text-muted);')
                return

            views = [list_item_view(item_id, item, state.meta_mgr) for item_id, item in items_data]
            page_state.views, page_state.views_list_id = views, list_id
            # The ticks stay across a redraw of the same list (an edit, a refresh), for rows
            # it still has; another list begins with none.
            if page_state.chosen_list_id != list_id:
                page_state.chosen, page_state.chosen_list_id = set(), list_id
            page_state.chosen &= {view['item_id'] for view in views}
            page_state.checks = []

            # Filter: a long list narrows to the rows whose shelfmark, library, title, note or
            # tags hold the typed text.
            if len(views) > 8:
                def _filter(e):
                    wanted = (e.value or '').strip().casefold()
                    for view, row in zip(page_state.views, page_state.rows):
                        row.set_visibility(not wanted or wanted in view['search_text'])
                ui.input(placeholder=tr('Filter'), on_change=_filter).props(
                    'dense outlined clearable debounce=250').classes('w-full mt-3 lists-filter').props(
                    'prepend-icon=o_filter_list')

            # The bar for the rows ticked: choose all, how many, and what to do with them.
            page_state.bulk_box = ui.element('div').classes('w-full lists-bulk').mark('lists-bulk')
            _draw_bulk(list_id, is_system)

            with ui.column().classes('w-full gap-0 lists-items').mark('lists-items'):
                for index, view in enumerate(views):
                    item_id, item_data = items_data[index]
                    sys_id, page = view['sys_id'], view['page']
                    # lists-item-card / lists-item-actions: on a phone the action icons
                    # are a row under the text, not a column beside it (common.css, "Lists").
                    with ui.element('div').classes('w-full lists-item-card') as row:
                        check = ui.checkbox(
                            value=item_id in page_state.chosen,
                            on_change=lambda e, iid=item_id, lid=list_id, sys=is_system: _choose(iid, e.value, lid, sys),
                        ).props(f'dense aria-label="{tr("Choose")}: {view["shelfmark"]}"').classes('lists-item-check')
                        page_state.checks.append(check)
                        main = ui.element('div').classes('lists-item-main').props(
                            f'role=button tabindex=0 aria-label="{tr("Preview")}: {view["shelfmark"]}"')

                        async def _preview(_e=None, i=index):
                            await show_preview(i)

                        _clickable(main, _preview, 'item')
                        with main:
                            h3(view['shelfmark'], classes='text-base font-semibold lists-item-shelfmark')
                            line = ' · '.join(x for x in (view['library_name'], view['title']) if x)
                            if line:
                                ui.label(line).classes('text-sm lists-item-line').props('dir=auto')
                            if view['note'] or view['tags']:
                                _render_note_and_tags(view)

                        with ui.row().classes('items-center gap-0 no-wrap lists-item-actions'):
                            # Browse (at the item's page, when it is one page), Joins Lab,
                            # the Puzzle, the note and tags, Remove.
                            ui.button(
                                icon=ICON_BROWSE,
                                on_click=lambda url=list_item_browse_url(sys_id, page): ui.navigate.to(url)
                            ).props(f'flat round dense aria-label="{tr("Browse")}"').tooltip(tr('Browse'))

                            # Always enabled — Joins Lab requires no login for anonymous browsing.
                            ui.button(
                                icon=ICON_JOINS,
                                on_click=lambda sid=sys_id: ui.navigate.to(
                                    f'/joins-lab?sys_id={sid}', new_tab=True
                                ),
                            ).props(
                                f'flat round dense aria-label="{tr("Open in Joins Lab")}"'
                            ).tooltip(tr('Open in Joins Lab'))

                            if WEB_PUZZLE_ENABLED:
                                ui.button(
                                    icon=ICON_PUZZLE,
                                    on_click=lambda sid=sys_id: ui.navigate.to(f'/puzzle?add={sid}')
                                ).props(f'flat round dense aria-label="{tr("Add to Puzzle")}"').tooltip(tr('Add to Puzzle'))

                            ui.button(
                                icon=ICON_EDIT,
                                on_click=lambda iid=item_id, idata=item_data, shown=view['display_shelfmark']: (
                                    show_edit_item_dialog(iid, idata, shown)
                                )
                            ).props(f'flat round dense aria-label="{tr("Edit")}"').tooltip(tr('Edit'))

                            if not is_system:
                                ui.button(
                                    icon=ICON_REMOVE,
                                    on_click=lambda iid=item_id, lid=list_id: remove_item_from_list(iid, lid)
                                ).props(f'flat round dense color=negative aria-label="{tr("Remove")}"').tooltip(tr('Remove'))
                    page_state.rows.append(row)

            again = next((i for i, v in enumerate(views) if previewed is not None and v['item_id'] == previewed), None)
            if again is not None:
                drawn = _draw_preview(again)
                if drawn is not None:
                    asyncio.create_task(_logged_preview_text(drawn))

    def _shelf_add_to_list(list_id: str, lists_mgr):
        """For one opening of the shelf picker on a list: its confirm adds what is chosen to that
        list, at most LIST_ADD_MAX at a time. One already in the list counts as taken (the
        list would otherwise hold it twice: ``list_items`` has no unique key). Answers the ids
        taken; the rest, and everything when the write fails, stay chosen."""
        async def _take(entries, _label):
            if not lists_mgr:
                return []
            try:
                present = await lists_mgr.sys_ids_in_list(str(list_id))
            except Exception as read_err:
                logger.warning("Add from the shelf: the list %s was not read: %s", list_id, read_err)
                present = None
            if present is None:                 # not read whole: adding could put one in twice
                ui.notify(tr('The change could not be saved. Check your connection and try again.'),
                          type='negative')
                return []
            taken = [e['sys_id'] for e in entries if e['sys_id'] in present]
            new = list(dict.fromkeys(e['sys_id'] for e in entries if e['sys_id'] not in present))
            batch = new[:LIST_ADD_MAX]
            if batch:
                added = await _run_lists_write(lambda: lists_mgr.add_items(batch, str(list_id)))
                if not added:
                    return taken                # not added: they stay chosen (the reader was told)
                ui.notify(tr('{n} added to the list').format(n=f"{int(added):,}"), type='positive')
            if len(new) > LIST_ADD_MAX:
                ui.notify(tr('At most {n} are added at a time').format(n=f"{LIST_ADD_MAX:,}"), type='info')
            try:
                await async_refresh_ui()        # the view; what was added is added either way
            except Exception as refresh_err:
                logger.warning("Add from the shelf: the list view was not refreshed: %s", refresh_err)
            return taken + batch
        return _take

    async def remove_item_from_list(item_id: str, list_id: str):
        """Remove an item from the current list."""
        if state.lists_mgr:
            result = await _run_lists_write(
                lambda: state.lists_mgr.remove_item_from_list(item_id, list_id)
            )
            if not result:
                # Already removed elsewhere, or a failed write: refresh so the view is current.
                await async_refresh_ui()
                return
            ui.notify(tr('Item removed from list'), type='info')
            await async_refresh_ui()

    def export_list(list_id: str, snap: ListsSnapshot):
        """Export list to Excel. The checks use the list and items on screen: no read here
        (the export route reads the list itself)."""
        if state.lists_mgr:
            try:
                list_data = snap.data.get('lists', {}).get(list_id)
                if not list_data:
                    ui.notify(tr('List not found'), type='warning')
                    return

                items = snap.items if snap.selected_list_id == list_id else None
                if not items:
                    ui.notify(tr('This list is empty'), type='warning')
                    return

                # Trigger download
                ui.download(f'/api/export/list/{list_id}/excel')
            except Exception as e:
                ui.notify(f"{tr('Export failed')}: {str(e)}", type='negative')

    # --- Main Layout ---
    # Signed-in only: anonymous visitors returned early above (sweep C2).
    # The "Move to account" card and dialog are gone: they copied the whole
    # server-wide anonymous store into one account and then wiped it.
    # lists-shell / lists-layout / lists-sidebar / lists-content / lists-preview: three
    # panes from 1440px, the preview over the page narrower, and under 769px one column
    # that scrolls, the lists above the list (common.css, "Lists").
    with ui.column().classes('w-full gap-3 lists-shell'):
        with ui.row().classes('w-full items-center justify-between gap-2 lists-header'):
            with ui.column().classes('gap-0'):
                _page_title()
                with ui.row().classes('items-center gap-1 text-sm lists-sync'):
                    ui.icon('o_cloud_done', size='xs').tooltip(tr('Lists auto-sync between this site and the desktop app'))
                    ui.label(tr('Your lists are synced across all your devices'))
            with ui.row().classes('items-center gap-1 lists-header-actions'):
                # Probe lifecycle point 3
                async def _refresh_button_click():
                    _lists_task_probe('refresh_button_click')
                    await async_refresh_ui()

                ui.button(
                    icon=ICON_REFRESH,
                    on_click=_refresh_button_click,
                ).props(f'flat round dense aria-label="{tr("Refresh lists from cloud")}"').tooltip(
                    tr('Refresh lists from cloud'))
                ui.button(
                    tr('Trash'),
                    icon=ICON_TRASH,
                    on_click=show_trash_dialog
                ).props('flat no-caps').classes('phone-icon-only').style('color: var(--text-secondary);')

                ui.button(
                    tr('Create List'),
                    icon='o_playlist_add',
                    # the projects of the last render, so the dialog reads nothing
                    on_click=lambda: show_create_list_dialog(page_state.projects)
                ).props('unelevated no-caps color=primary')

        with ui.element('div').classes('w-full lists-layout') as layout:
            lists_sidebar_container = ui.column().classes('w-full gap-0 lists-sidebar')
            list_content_container = ui.column().classes('w-full gap-0 lists-content')
            preview_container = ui.element('div').classes('w-full lists-preview').props(
                f'role=region aria-label="{tr("Preview")}"')

    # Initial render: a spinner now, then everything from one worker read. The page
    # builder is synchronous, and NiceGUI holds the updates until the socket connects.
    _render_loading(lists_sidebar_container)
    _render_loading(list_content_container)
    _render_preview_placeholder()
    _schedule_async_refresh('initial_page_render')
