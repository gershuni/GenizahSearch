# -*- coding: utf-8 -*-
"""
Project Tree Component for GenizahSearch web application.

Provides a collapsible tree view of projects and lists where:
- Projects are color-coded expandable groups
- Lists inherit colors from their parent project
- Standalone lists (not in any project) appear at the bottom
- Supports create/rename/delete operations

Usage:
    from web.components.project_tree import create_project_tree

    def on_list_selected(list_id):
        # Handle list selection
        pass

    create_project_tree(
        lists_mgr=state.lists_mgr,
        on_select=on_list_selected,
        selected_list_id='123'
    )
"""

from nicegui import ui
from web.translations import tr
from web.components.typography import h2, h3
# Every lists write in this sidebar goes through this runner (sign-in re-checked, awaited,
# failure toasted); tests/test_lists_page_write_callbacks.py pins it.
from web.components.lists_write import run_lists_write
from web.tool_icons import tool_icon
from web.user_lists import PROJECT_COLORS
from shared.lists_manager import ListsManager
from typing import Optional, Callable, Dict, List
import inspect
import logging

LOGGER = logging.getLogger(__name__)

# A project's and a list's colour is the user's data, drawn as it is; everything else takes the
# theme's colours (web/static/common.css, "Lists"). tests/test_lists_colour_ratchet.py keeps it so.
DEFAULT_PROJECT_COLOUR = PROJECT_COLORS[0]


def _resolve_list_item_count(list_id: str, counts: Optional[Dict[int, int]]) -> Optional[int]:
    """The item count shown beside a list, from the counts read with the page.

    `counts` comes from `web/lists_reads.py::read_snapshot` and already holds the
    "Recently Viewed" list's count (its items live in recent_items, which the
    batched counts RPC never counts). None means the counts could not be read:
    the badge is left out, with no read here. This used to fall back to one
    read per list, and asked `_is_recent_list` for every list, which fetched
    the lists again: two more Supabase reads per list, all on the event loop.
    A list absent from the dict has no items.
    """
    if counts is None:
        return None
    try:
        return counts.get(int(list_id), 0)
    except (TypeError, ValueError):
        return 0


def create_project_tree(
    lists_mgr,
    container,
    on_select: Optional[Callable[[str], None]] = None,
    selected_list_id: Optional[str] = None,
    on_refresh: Optional[Callable[[], None]] = None,
    data: Optional[Dict] = None,
    counts: Optional[Dict[int, int]] = None,
):
    """
    Create a collapsible project tree in the given container.

    Args:
        lists_mgr: UserListsManager instance
        container: NiceGUI container element to render into
        on_select: Callback when a list is selected (receives list_id)
        selected_list_id: Currently selected list ID (for highlighting)
        on_refresh: Callback to refresh the entire UI after changes
        data: Optional pre-fetched data dict. When provided, avoids a second
              lists_mgr.data fetch (avoids baseline
              contamination fix). When None, falls back to lists_mgr.data.
              The contract also takes `counts` on top.
    """
    container.clear()

    if not lists_mgr:
        with container:
            ui.label(tr('Lists manager not available')).classes('text-negative')
        return

    # When caller threads `data`, use it directly;
    # when None, fall back to existing lists_mgr.data fetch (preserves backward
    # compatibility for any non-/lists caller that does not pass `data`).
    if data is None:
        data = lists_mgr.data
    projects = data.get('projects', {})
    lists_by_project = lists_mgr.get_lists_by_project(data=data)

    # State for expanded/collapsed projects
    expanded_projects = {}

    # State for management mode (show/hide action buttons)
    management_mode = {'enabled': False}

    with container:
        # Management mode: the rename / move / delete buttons of each row (common.css, "Lists")

        # Header with Create buttons (rendered first)
        with ui.row().classes('w-full justify-between items-center no-wrap lists-tree-head'):
            h2(tr('My Lists'), classes='text-base font-semibold')
            with ui.row().classes('gap-0 no-wrap'):
                # Management mode toggle (manage_btn defined here, toggle_management_mode defined after tree_container)
                manage_btn = ui.button(
                    icon='o_settings',
                ).props(f'flat round dense size=sm aria-label="{tr("Manage lists")}"').tooltip(tr('Manage lists'))

                ui.button(
                    icon='o_create_new_folder',
                    on_click=lambda: show_create_project_dialog(lists_mgr, on_refresh, projects=projects)
                ).props(f'flat round dense size=sm aria-label="{tr("Create project")}"').tooltip(tr('Create project'))
                ui.button(
                    icon='o_playlist_add',
                    on_click=lambda: show_create_list_dialog(lists_mgr, projects, on_refresh)
                ).props(f'flat round dense size=sm aria-label="{tr("Create list")}"').tooltip(tr('Create list'))

        # Main tree container that will have management-mode class toggled
        tree_container = ui.element('div').classes('w-full lists-tree')

        def toggle_management_mode():
            management_mode['enabled'] = not management_mode['enabled']
            if management_mode['enabled']:
                tree_container.classes(add='management-mode')
                manage_btn.props('color=primary')
            else:
                tree_container.classes(remove='management-mode')
                manage_btn.props(remove='color=primary')

        # Connect the button click handler
        manage_btn.on('click', toggle_management_mode)

        with tree_container:
            # Render projects with their lists
            with ui.column().classes('w-full gap-1'):
                # Recently Viewed section (rendered first for quick access)
                standalone_lists = lists_by_project.get(None, [])
                system_lists = [l for l in standalone_lists if l.get('is_system')]
                recently_viewed = [l for l in system_lists if l.get('name') == 'Recently Viewed']

                if recently_viewed:
                    with ui.element('div').classes('w-full mb-1'):
                        for list_data in recently_viewed:
                            _render_list_item(
                                list_data=list_data,
                                lists_mgr=lists_mgr,
                                selected_list_id=selected_list_id,
                                on_select=on_select,
                                on_refresh=on_refresh,
                                show_color=True,
                                data=data,
                                counts=counts,
                            )

                # Projects section
                for project_id, project_data in projects.items():
                    project_lists = lists_by_project.get(project_id, [])
                    _render_project_group(
                        project_id=project_id,
                        project_data=project_data,
                        project_lists=project_lists,
                        lists_mgr=lists_mgr,
                        expanded_projects=expanded_projects,
                        selected_list_id=selected_list_id,
                        on_select=on_select,
                        on_refresh=on_refresh,
                        data=data,
                        counts=counts,
                    )

                # Standalone lists section (lists not in any project)
                # Note: standalone_lists, system_lists, recently_viewed already computed above
                if standalone_lists:
                    # Filter out system lists for separate display
                    regular_lists = [l for l in standalone_lists if not l.get('is_system')]
                    # Exclude Recently Viewed from system lists (already rendered at top)
                    other_system_lists = [l for l in system_lists if l.get('name') != 'Recently Viewed']

                    if regular_lists:
                        with ui.element('div').classes('w-full mt-2'):
                            ui.label(tr('Standalone Lists')).classes('lists-tree-section')

                            for list_data in regular_lists:
                                _render_list_item(
                                    list_data=list_data,
                                    lists_mgr=lists_mgr,
                                    selected_list_id=selected_list_id,
                                    on_select=on_select,
                                    on_refresh=on_refresh,
                                    show_color=True,
                                    data=data,
                                    counts=counts,
                                )

                    # System lists at bottom (excluding Recently Viewed which is at top)
                    if other_system_lists:
                        with ui.element('div').classes('w-full mt-2'):
                            ui.label(tr('System')).classes('lists-tree-section')

                            for list_data in other_system_lists:
                                _render_list_item(
                                    list_data=list_data,
                                    lists_mgr=lists_mgr,
                                    selected_list_id=selected_list_id,
                                    on_select=on_select,
                                    on_refresh=on_refresh,
                                    show_color=True,
                                    data=data,
                                    counts=counts,
                                )

                # Empty state
                if not projects and not standalone_lists:
                    with ui.column().classes('w-full items-center py-8'):
                        ui.icon(tool_icon('lists'), size='3rem').style('color: var(--text-muted);')
                        ui.label(tr('No lists yet')).classes('mt-2').style('color: var(--text-muted);')
                        ui.label(tr('Create a project or list to get started')).classes(
                            'text-sm'
                        ).style('color: var(--text-muted);')


def _render_project_group(
    project_id: str,
    project_data: Dict,
    project_lists: List[Dict],
    lists_mgr,
    expanded_projects: Dict,
    selected_list_id: Optional[str],
    on_select: Optional[Callable],
    on_refresh: Optional[Callable],
    data: Optional[Dict] = None,
    counts: Optional[Dict[int, int]] = None,
):
    """Render a project with its lists as a collapsible group."""
    project_name = project_data.get('name', 'Unnamed Project')
    project_color = project_data.get('color', DEFAULT_PROJECT_COLOUR)
    is_expanded = expanded_projects.get(project_id, True)  # Default expanded

    # Project header
    with ui.element('div').classes('w-full lists-tree-project'):
        # Header row (clickable to expand/collapse)
        with ui.row().classes(
            'w-full items-center justify-between no-wrap cursor-pointer lists-tree-row'
        ).props(f'role=button tabindex=0 aria-expanded={"true" if is_expanded else "false"}') as header:
            with ui.row().classes('items-center gap-1 no-wrap flex-grow min-w-0'):
                # Expand/collapse icon
                expand_icon = ui.icon(
                    'o_expand_more' if is_expanded else 'o_chevron_right'
                ).classes('lists-tree-chevron')

                # The project's folder, in its colour (the user's data)
                ui.icon('o_folder', size='1.1rem').style(f'color: {project_color};')

                # Project name
                ui.label(project_name).classes('text-sm font-semibold lists-tree-name')

                # List count
                ui.label(f'({len(project_lists)})').classes('text-xs').style(
                    'color: var(--text-muted);'
                )

            # Project action buttons (hidden by default, shown in management mode)
            def on_add_list(pid=project_id, pdata=project_data, mgr=lists_mgr, refresh=on_refresh):
                show_create_list_dialog(mgr, {pid: pdata}, refresh, default_project=pid)

            def on_rename_proj(pid=project_id, pname=project_name, mgr=lists_mgr, refresh=on_refresh):
                show_rename_project_dialog(mgr, pid, pname, refresh)

            def on_delete_proj(pid=project_id, pname=project_name, pcount=len(project_lists), mgr=lists_mgr, refresh=on_refresh):
                show_delete_project_dialog(mgr, pid, pname, pcount, refresh)

            with ui.row().classes('gap-0 management-actions'):
                ui.button(icon='o_playlist_add', on_click=on_add_list).props(
                    f'flat round dense size=sm aria-label="{tr("Add list")}"'
                ).tooltip(tr('Add list'))
                ui.button(icon='o_edit', on_click=on_rename_proj).props(
                    f'flat round dense size=sm aria-label="{tr("Rename")}"'
                ).tooltip(tr('Rename'))
                ui.button(icon='o_delete', on_click=on_delete_proj).props(
                    f'flat round dense size=sm color=negative aria-label="{tr("Delete")}"'
                ).tooltip(tr('Delete'))

        def toggle_expand(pid=project_id, icon=expand_icon):
            expanded_projects[pid] = not expanded_projects.get(pid, True)
            icon.props(f'name={"o_expand_more" if expanded_projects[pid] else "o_chevron_right"}')
            lists_container.set_visibility(expanded_projects[pid])

        header.on('click', toggle_expand)
        header.on('keydown.enter', toggle_expand)

        # Lists container (collapsible)
        with ui.column().classes('w-full gap-0 lists-tree-nested') as lists_container:
            lists_container.set_visibility(is_expanded)

            if project_lists:
                for list_data in project_lists:
                    _render_list_item(
                        list_data=list_data,
                        lists_mgr=lists_mgr,
                        selected_list_id=selected_list_id,
                        on_select=on_select,
                        on_refresh=on_refresh,
                        show_color=False,  # Color shown on project header
                        parent_color=project_color,
                        data=data,
                        counts=counts,
                    )
            else:
                ui.label(tr('No lists in this project')).classes(
                    'text-xs italic py-1 px-2'
                ).style('color: var(--text-muted);')


def _render_list_item(
    list_data: Dict,
    lists_mgr,
    selected_list_id: Optional[str],
    on_select: Optional[Callable],
    on_refresh: Optional[Callable],
    show_color: bool = True,
    parent_color: Optional[str] = None,
    data: Optional[Dict] = None,
    counts: Optional[Dict[int, int]] = None,
):
    """Render a single list item.

    Args:
        data: Pre-fetched lists_mgr.data dict threaded from caller.
              When provided, passed to get_list_display_color() so it need not call
              lists_mgr.data again internally.
        counts: The counts read with the page (recent list included).
                None = not known, no badge; {} = no items anywhere; {id:n} = value.
                Passed to _resolve_list_item_count().
    """
    list_id = list_data.get('id')
    list_name = list_data.get('name', 'Unnamed')
    is_system = list_data.get('is_system', False)
    is_selected = selected_list_id == list_id

    # App-managed list names (system lists like "Recently Viewed" AND the default
    # "General" list) are stored verbatim in the DB and must be localized at render
    # time (the keys exist in TRANSLATIONS). User-created list names are never
    # translated. W4: localize_list_name() owns the is_system-OR-is_default rule so
    # "General" no longer leaks English under a Hebrew UI.
    from web.user_lists import localize_list_name
    display_name = localize_list_name(list_data)

    # Get display color — pass data= so get_list_display_color() avoids a second .data fetch
    if show_color:
        color = (
            lists_mgr.get_list_display_color(list_id, data=data)
            if hasattr(lists_mgr, 'get_list_display_color')
            else (list_data.get('color') or ListsManager.DEFAULT_COLORS[0])
        )
    else:
        color = parent_color or 'var(--text-muted)'

    # The count read with the page; None when the counts could not be read
    count = _resolve_list_item_count(list_id, counts)

    # Item container: the chosen list is marked (common.css, "Lists")
    item_classes = 'w-full items-center no-wrap gap-2 cursor-pointer lists-tree-row lists-tree-list'
    if is_selected:
        item_classes += ' is-selected'

    with ui.row().classes(item_classes).props(
        'role=button tabindex=0' + (' aria-current=true' if is_selected else '')
    ) as item_row:
        # The list's colour (the user's data), or the recent list's clock
        if is_system:
            ui.icon('o_history', size='1rem').classes('lists-tree-dot-icon')
        else:
            ui.element('div').classes('lists-tree-dot').style(f'background-color: {color};')

        # List name
        with ui.column().classes('flex-grow gap-0 min-w-0'):
            ui.label(display_name).classes('text-sm lists-tree-name')

        # Item count badge (left out when the counts could not be read)
        if count is not None:
            ui.label(str(count)).classes('lists-count')

        # Actions (only for non-system lists)
        if not is_system:
            # Define callbacks with captured variables
            def on_rename(lid=list_id, lname=list_name, mgr=lists_mgr, refresh=on_refresh):
                show_rename_list_dialog(mgr, lid, lname, refresh)

            def on_add_to_project(lid=list_id, mgr=lists_mgr, refresh=on_refresh,
                                  projects=(data or {}).get('projects')):
                show_move_to_project_dialog(mgr, lid, refresh, projects=projects)

            def on_delete(lid=list_id, lname=list_name, mgr=lists_mgr, refresh=on_refresh):
                show_delete_list_dialog(mgr, lid, lname, refresh)

            # Action buttons (hidden by default, shown in management mode)
            with ui.row().classes('gap-0 management-actions'):
                ui.button(icon='o_edit', on_click=on_rename).props(
                    f'flat round dense size=sm aria-label="{tr("Rename")}"'
                ).tooltip(tr('Rename'))
                ui.button(icon='o_drive_file_move', on_click=on_add_to_project).props(
                    f'flat round dense size=sm aria-label="{tr("Add to project...")}"'
                ).tooltip(tr('Add to project...'))
                ui.button(icon='o_delete', on_click=on_delete).props(
                    f'flat round dense size=sm color=negative aria-label="{tr("Delete")}"'
                ).tooltip(tr('Delete'))

    async def handle_click(lid=list_id):
        if on_select:
            result = on_select(lid)
            if inspect.isawaitable(result):  # the /lists page reads the items off the loop
                await result

    item_row.on('click', handle_click)
    item_row.on('keydown.enter', handle_click)


# === Dialogs ===

def show_create_project_dialog(lists_mgr, on_refresh: Optional[Callable] = None,
                               projects: Optional[Dict] = None):
    """Show dialog to create a new project. `projects`: the tree's ``data['projects']``,
    so the colour preview needs no read on the event loop."""
    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px]'):
        h3(tr('Create Project'), classes='text-xl font-bold mb-4')

        ui.label(tr('Projects group related lists together. Color is assigned automatically.')).classes(
            'text-sm mb-4'
        ).style('color: var(--text-secondary);')

        project_name = ui.input(label=tr('Project Name')).classes('w-full mb-4').props('autofocus')

        # Preview next color
        if projects is not None and hasattr(lists_mgr, '_next_project_color'):
            next_color = lists_mgr._next_project_color(list(projects.values()))
        else:
            next_color = lists_mgr.get_next_project_color() if hasattr(lists_mgr, 'get_next_project_color') else DEFAULT_PROJECT_COLOUR
        with ui.row().classes('items-center gap-2 mb-4'):
            ui.label(tr('Color')).classes('text-sm').style('color: var(--text-secondary);')
            ui.element('div').classes('rounded-full').style(
                f'width: 20px; height: 20px; background-color: {next_color};'
            )

        async def create_project():
            name = project_name.value.strip()
            if not name:
                ui.notify(tr('Please enter a project name'), type='warning')
                return

            project_id = await run_lists_write(lambda: lists_mgr.create_project(name))
            if not project_id:
                return  # the runner toasted; keep the dialog so the name is not lost
            ui.notify(f"{tr('Project created')}: {name}", type='positive')
            dialog.close()
            if on_refresh:
                on_refresh()

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Create'), on_click=create_project).props('unelevated no-caps color=primary')

    dialog.open()


def show_create_list_dialog(
    lists_mgr,
    projects: Dict,
    on_refresh: Optional[Callable] = None,
    default_project: Optional[str] = None
):
    """Show dialog to create a new list, optionally in a project."""
    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px]'):
        h3(tr('Create List'), classes='text-xl font-bold mb-4')

        list_name = ui.input(label=tr('List Name')).classes('w-full mb-4').props('autofocus')

        # Project selector (if projects exist)
        selected_project = {'value': default_project}

        if projects:
            project_options = {None: tr('(No project - standalone)')}
            for pid, pdata in projects.items():
                project_options[pid] = pdata.get('name', 'Unnamed')

            ui.label(tr('Add to project (optional)')).classes('text-sm mb-2').style('color: var(--text-secondary);')
            project_select = ui.select(
                project_options,
                value=default_project,
                label=tr('Project')
            ).classes('w-full mb-4').props('outlined')

            def on_project_change():
                selected_project['value'] = project_select.value

            project_select.on('update:model-value', on_project_change)

            # Show color hint
            ui.label(tr('Color will be inherited from the project, or gold for standalone lists.')).classes(
                'text-xs mb-4'
            ).style('color: var(--text-muted);')

        async def create_list():
            name = list_name.value.strip()
            if not name:
                ui.notify(tr('Please enter a list name'), type='warning')
                return

            project_id = selected_project['value']
            list_id = await run_lists_write(lambda: lists_mgr.create_list(name, project_id=project_id))
            if not list_id:
                return  # the runner toasted; keep the dialog so the name is not lost
            ui.notify(f"{tr('List created')}: {name}", type='positive')
            dialog.close()
            if on_refresh:
                on_refresh()

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Create'), on_click=create_list).props('unelevated no-caps color=primary')

    dialog.open()


def show_rename_project_dialog(
    lists_mgr,
    project_id: str,
    current_name: str,
    on_refresh: Optional[Callable] = None
):
    """Show dialog to rename a project."""
    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px]'):
        h3(tr('Rename Project'), classes='text-xl font-bold mb-4')

        project_name = ui.input(label=tr('Project Name'), value=current_name).classes('w-full mb-4').props('autofocus')

        async def rename_project():
            name = project_name.value.strip()
            if not name:
                ui.notify(tr('Please enter a project name'), type='warning')
                return

            if name == current_name:
                dialog.close()
                return

            success = await run_lists_write(lambda: lists_mgr.update_project(project_id, name))
            if not success:
                return  # the runner toasted; keep the dialog so the name is not lost
            ui.notify(f"{tr('Project renamed to')}: {name}", type='positive')
            dialog.close()
            if on_refresh:
                on_refresh()

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Save'), on_click=rename_project).props('unelevated no-caps color=primary')

    dialog.open()


def show_rename_list_dialog(
    lists_mgr,
    list_id: str,
    current_name: str,
    on_refresh: Optional[Callable] = None
):
    """Show dialog to rename a list."""
    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px]'):
        h3(tr('Rename List'), classes='text-xl font-bold mb-4')

        list_name = ui.input(label=tr('List Name'), value=current_name).classes('w-full mb-4').props('autofocus')

        async def rename_list():
            name = list_name.value.strip()
            if not name:
                ui.notify(tr('Please enter a list name'), type='warning')
                return

            if name == current_name:
                dialog.close()
                return

            success = await run_lists_write(lambda: lists_mgr.update_list(list_id, name=name))
            if not success:
                return  # the runner toasted; keep the dialog so the name is not lost
            ui.notify(f"{tr('List renamed to')}: {name}", type='positive')
            dialog.close()
            if on_refresh:
                on_refresh()

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Save'), on_click=rename_list).props('unelevated no-caps color=primary')

    dialog.open()


def show_delete_project_dialog(
    lists_mgr,
    project_id: str,
    project_name: str,
    list_count: int,
    on_refresh: Optional[Callable] = None
):
    """Show dialog to delete a project."""
    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px]'):
        h3(tr('Delete Project?'), classes='text-xl font-bold mb-2')

        ui.label(f"{tr('Are you sure you want to delete')}: {project_name}?").classes('mb-4').style(
            'color: var(--text-secondary);'
        )

        delete_lists_option = {'value': False}

        if list_count > 0:
            ui.label(f"{tr('This project has')} {list_count} {tr('lists')}.").classes('mb-2')

            with ui.row().classes('items-center gap-2'):
                checkbox = ui.checkbox(tr('Also delete all lists in this project'))
                checkbox.on('update:model-value', lambda e: delete_lists_option.update({'value': e.args}))

            ui.label(tr('If unchecked, lists will become standalone.')).classes('text-xs mb-4').style(
                'color: var(--text-muted);'
            )

        async def delete_project():
            delete_lists = delete_lists_option['value']
            success = await run_lists_write(
                lambda: lists_mgr.delete_project(project_id, delete_lists=delete_lists)
            )
            if not success:
                # 0 rows usually means another tab already deleted it: close the now-stale
                # dialog and refresh the sidebar (the runner toasted the failure).
                dialog.close()
                if on_refresh:
                    on_refresh()
                return
            ui.notify(f"{tr('Project deleted')}: {project_name}", type='info')
            dialog.close()
            if on_refresh:
                on_refresh()

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Delete'), on_click=delete_project).props('unelevated no-caps color=negative')

    dialog.open()


def show_delete_list_dialog(
    lists_mgr,
    list_id: str,
    list_name: str,
    on_refresh: Optional[Callable] = None
):
    """Show dialog to delete a list."""
    with ui.dialog() as dialog, ui.card().classes('p-6'):
        h3(tr('Delete List?'), classes='text-xl font-bold mb-2')

        ui.label(f"{tr('Are you sure you want to delete')}: {list_name}?").classes('mb-4').style(
            'color: var(--text-secondary);'
        )
        ui.label(tr('All items in this list will be removed.')).classes('text-sm text-negative mb-4')

        async def delete_list():
            success = await run_lists_write(lambda: lists_mgr.delete_list(list_id))
            if not success:
                # 0 rows usually means another tab already deleted it: close the now-stale
                # dialog and refresh the sidebar (the runner toasted the failure).
                dialog.close()
                if on_refresh:
                    on_refresh()
                return
            ui.notify(f"{tr('List deleted')}: {list_name}", type='info')
            dialog.close()
            if on_refresh:
                on_refresh()

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Delete'), on_click=delete_list).props('unelevated no-caps color=negative')

    dialog.open()


def show_move_to_project_dialog(lists_mgr, list_id: str, on_refresh: Optional[Callable] = None,
                                projects: Optional[Dict] = None):
    """Show dialog to move a list to a project. `projects`: the tree's ``data['projects']``,
    so opening it needs no read on the event loop."""
    if lists_mgr is None:
        ui.notify("Error: lists_mgr is None", type='negative')
        return

    try:
        if projects is not None:
            projects = [{'id': pid, **pdata} for pid, pdata in projects.items()]
        else:
            projects = lists_mgr.get_projects() if hasattr(lists_mgr, 'get_projects') else []
    except Exception as e:
        LOGGER.error(f"Error getting projects: {e}")
        ui.notify(f"Error loading projects: {e}", type='negative')
        return
    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-[400px]'):
        h3(tr('Add to project...'), classes='text-xl font-bold mb-4')

        # Build options for select
        options = {'': tr('No project')}
        for proj in projects:
            options[str(proj.get('id'))] = proj.get('name', 'Unnamed')

        project_select = ui.select(
            options=options,
            value='',
            label=tr('Select project')
        ).classes('w-full mb-4').props('outlined')

        ui.separator().classes('my-2')

        # Add new project option
        ui.label(tr('Or create new project:')).classes('text-sm').style('color: var(--text-secondary);')
        new_project_name = ui.input(label=tr('New project name')).classes('w-full').props('outlined dense')

        async def do_move():
            LOGGER.debug(f"do_move called for list {list_id}")
            try:
                new_name = new_project_name.value.strip() if new_project_name.value else None
                selected_val = project_select.value
                LOGGER.debug(f"new_name={new_name}, selected_val={selected_val}")

                # If new project name given, create it first
                if new_name:
                    LOGGER.debug(f"Creating new project: {new_name}")
                    target_project_id = await run_lists_write(lambda: lists_mgr.create_project(new_name))
                    if not target_project_id:
                        return  # the runner toasted the failure
                    LOGGER.debug(f"Created project with id: {target_project_id}")
                else:
                    # Use selected project (empty string means no project)
                    target_project_id = selected_val if selected_val else None

                LOGGER.debug(f"Moving list {list_id} to project {target_project_id}")

                # Move the list - always use async version when logged in
                if not hasattr(lists_mgr, 'update_list_project'):
                    ui.notify(tr('Feature not available'), type='warning')
                    return

                success = await run_lists_write(
                    lambda: lists_mgr.update_list_project(list_id, target_project_id)
                )
                if not success:
                    return  # the runner toasted the failure
                if target_project_id:
                    ui.notify(tr('List moved to project'), type='positive')
                else:
                    ui.notify(tr('List removed from project'), type='positive')
                dialog.close()
                if on_refresh:
                    on_refresh()
            except Exception as e:
                LOGGER.error(f"Error moving list to project: {e}", exc_info=True)
                ui.notify(f"Error: {e}", type='negative')

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            ui.button(tr('Move'), on_click=do_move).props('unelevated no-caps color=primary')

    dialog.open()


