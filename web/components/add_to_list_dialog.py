# -*- coding: utf-8 -*-
"""
Add to List Dialog Component for GenizahSearch web application.

Provides a reusable dialog for adding items to personal lists with:
- List selection dropdown
- Option to create a new list inline
- Optional note field (empty by default)
- Per-user storage when logged in
- A sign-in prompt for anonymous visitors (see require_login_for_lists)
"""

import time

from nicegui import ui
from web.translations import tr, get_language
from web.ux_timing import ux_done
from web.components.typography import h3
from web.auth_state import GlobalAuthState, create_login_dialog
from web.state import state
from genizah_core import get_library_display
from typing import Optional, Callable


def require_login_for_lists() -> bool:
    """Return True for a signed-in visitor; otherwise prompt and return False.

    Anonymous visitors have no lists (improvement sweep C2: the old anonymous
    store was one server-wide store shared by every visitor). Call this at
    the top of every lists entry point, BEFORE any lists_mgr access, from a
    click handler's live slot context so the prompt can mount. Never
    schedule it through asyncio.ensure_future.
    """
    if GlobalAuthState.is_logged_in():
        return True
    with ui.dialog() as prompt, ui.card().classes('gap-4 p-4'):
        ui.label(tr('Sign in to access your saved research lists.')).classes(
            'text-base font-semibold'
        )
        with ui.row().classes('gap-2 justify-end'):
            ui.button(tr('Cancel'), on_click=prompt.close).props('flat')
            ui.button(
                tr('Sign in'),
                on_click=lambda: (prompt.close(), create_login_dialog().open()),
            ).props('color=primary unelevated')
    prompt.open()
    return False


def get_star_icon(lists_mgr, sys_id: str) -> str:
    """
    Return the appropriate star icon based on whether item is in a list.

    Args:
        lists_mgr: The lists manager instance
        sys_id: System ID of the item

    Returns:
        'star' if item is in any list, 'star_border' otherwise
    """
    if not lists_mgr or not sys_id:
        return 'star_border'
    try:
        if lists_mgr.is_item_in_any_list(sys_id):
            return 'star'
    except Exception:
        pass  # Operation failed; non-fatal, continue with defaults
    return 'star_border'


async def _create_and_add_handler(
    *,
    name: str,
    project_id: Optional[str],
    lists_mgr,
    sys_id: str,
    fl_id: Optional[str],
    new_list_note_value: str,
    dialog,
    on_success: Optional[Callable] = None,
    is_logged_in: bool,
) -> bool:
    """Extracted from an inline closure to make the
    create-new-list-and-add-item flow unit-testable without instantiating a
    ui.dialog (which requires a full NiceGUI client context). Returns True on
    success (list created + item added + dialog.close called), False on any
    failure path (notify already shown to user).

    This function exists to make `tests/test_add_to_list_dialog_ui_context.py`
    possible as a permanent CI regression guard.
    """
    if not name:
        ui.notify(tr('Please enter a list name'), type='warning')
        return False
    if not is_logged_in:
        # The dialog is login-gated, so this is a session that expired while
        # it was open. Anonymous visitors have no lists (sweep C2).
        ui.notify(tr('Please log in to access lists'), type='warning')
        return False
    try:
        new_list_id = await lists_mgr.create_list(name, project_id=project_id)
    except Exception as e:
        ui.notify(f"Error: {e}", type='negative')
        return False
    if not new_list_id:
        ui.notify(tr('Failed to create list'), type='negative')
        return False
    try:
        result = await lists_mgr.add_item(sys_id, new_list_id, note=new_list_note_value, fl_id=fl_id)
    except Exception as e:
        ui.notify(f"Error: {e}", type='negative')
        return False
    if not result:
        ui.notify(tr('Failed to add item'), type='negative')
        return False
    ui.notify(f"{tr('List created')}: {name}", type='positive')
    ui.notify(tr('Added to list'), type='positive')
    dialog.close()
    if on_success:
        on_success()
    return True


def show_add_to_list_dialog(
    sys_id: str,
    shelfmark: str,
    lists_mgr,
    note_default: str = '',
    fl_id: str = None,
    on_success: Optional[Callable] = None
):
    """
    Show a dialog to add an item to a personal list.

    Args:
        sys_id: System ID of the item to add
        shelfmark: Display name/shelfmark of the item
        lists_mgr: The lists manager instance (state.lists_mgr)
        note_default: Default value for the note field (empty by default)
        fl_id: Optional FL ID for page-specific additions
        on_success: Optional callback after successful addition
    """
    # Sweep C2: first, before touching lists_mgr at all (even its truthiness).
    if not require_login_for_lists():
        return None

    if not sys_id:
        ui.notify(tr('Cannot add: missing system ID'), type='warning')
        return

    if not lists_mgr:
        ui.notify(tr('Lists manager not available'), type='warning')
        return

    # State for inline list creation
    creating_new_list = {'active': False}

    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-96'):
        h3(tr('Add to List'), classes='text-xl font-bold mb-2')
        # Get library name for display
        library_name = ''
        if state.meta_mgr:
            library_code = state.meta_mgr.get_library_for_id(sys_id)
            if library_code:
                library_name = get_library_display(library_code, short=False, lang=get_language())
        display_shelfmark = f"{library_name}, {shelfmark}" if library_name else shelfmark
        ui.label(f"{tr('Item')}: {display_shelfmark}").style('color: var(--text-secondary);')

        lists = lists_mgr.data.get('lists', {})
        # Store list data with colors for display
        list_data = {lid: lst for lid, lst in lists.items() if not lst.get('is_system')}
        # W4: localize app-managed names (the default "General" list) — user-created
        # names pass through unchanged via localize_list_name's is_default gate.
        from web.user_lists import localize_list_name
        list_options = {lid: localize_list_name(lst) for lid, lst in list_data.items()}

        # Container for the main form
        form_container = ui.column().classes('w-full mt-4 gap-3')

        # Container for new list creation form
        new_list_container = ui.column().classes('w-full mt-4 gap-3')
        new_list_container.set_visibility(False)

        with form_container:
            if not list_options:
                ui.label(tr('No lists yet. Create your first list!')).style('color: var(--text-muted);')
            else:
                # Simple dict format: {value: label} - most reliable in NiceGUI
                simple_options = {'__new__': f"+ {tr('Create new list')}"}
                simple_options.update(list_options)

                initial_value = list(list_options.keys())[0] if list_options else '__new__'

                selected_list = ui.select(
                    simple_options,
                    label=tr('Select List'),
                    value=initial_value
                ).classes('w-full').props('outlined').style('color: var(--text-primary);')

                note_input = ui.input(label=tr('Note (optional)'), value=note_default).classes('w-full').props('outlined')

                def on_list_change():
                    if selected_list.value == '__new__':
                        form_container.set_visibility(False)
                        new_list_container.set_visibility(True)
                        action_row.set_visibility(False)
                        creating_new_list['active'] = True

                selected_list.on('update:model-value', on_list_change)

            # Create New List button (shown when no lists exist)
            if not list_options:
                def show_new_list_form():
                    form_container.set_visibility(False)
                    new_list_container.set_visibility(True)
                    action_row.set_visibility(False)

                ui.button(
                    tr('Create new list'),
                    icon='add',
                    on_click=show_new_list_form
                ).classes('btn-primary')

        # New list creation form
        with new_list_container:
            ui.label(tr('Create New List')).classes('font-semibold').style('color: var(--text-primary);')

            new_list_name = ui.input(label=tr('List Name')).classes('w-full').props('outlined')

            # Project selector (optional - lists can be standalone or in a project)
            selected_project = {'value': None}
            projects = lists_mgr.data.get('projects', {}) if lists_mgr else {}

            if projects:
                project_options = {None: tr('(No project - standalone)')}
                for pid, pdata in projects.items():
                    project_options[pid] = pdata.get('name', 'Unnamed')

                ui.label(tr('Add to project (optional)')).classes('text-sm mt-2').style('color: var(--text-secondary);')
                project_select = ui.select(
                    project_options,
                    value=None,
                    label=tr('Project')
                ).classes('w-full').props('outlined')

                def on_project_change():
                    selected_project['value'] = project_select.value

                project_select.on('update:model-value', on_project_change)

            # Color hint - no picker, colors come from projects
            ui.label(tr('Color is inherited from project, or gold for standalone lists.')).classes(
                'text-xs mt-2'
            ).style('color: var(--text-muted);')

            # Note field for new list creation
            new_list_note_input = ui.input(label=tr('Note (optional)'), value=note_default).classes('w-full mt-3').props('outlined')

            with ui.row().classes('w-full justify-end gap-2 mt-4'):
                def back_to_list_selection():
                    new_list_container.set_visibility(False)
                    form_container.set_visibility(True)
                    action_row.set_visibility(True)
                    creating_new_list['active'] = False

                # Only show back button if there are existing lists
                if list_options:
                    ui.button(tr('Back'), on_click=back_to_list_selection).props('flat')

                async def create_and_add():
                    # Delegate to the module-level helper
                    # for testability; it is exercised by
                    # tests/test_add_to_list_dialog_ui_context.py.
                    await _create_and_add_handler(
                        name=new_list_name.value.strip(),
                        project_id=selected_project['value'],
                        lists_mgr=lists_mgr,
                        sys_id=sys_id,
                        fl_id=fl_id,
                        new_list_note_value=new_list_note_input.value,
                        dialog=dialog,
                        on_success=on_success,
                        is_logged_in=GlobalAuthState.is_logged_in(),
                    )

                ui.button(tr('Create and Add'), on_click=create_and_add).classes('btn-primary')

        # Action buttons for existing list selection
        with ui.row().classes('w-full justify-end gap-2 mt-6') as action_row:
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat')

            async def do_add():
                if not list_options or creating_new_list['active']:
                    return

                if selected_list.value == '__new__':
                    # Switch to new list creation
                    form_container.set_visibility(False)
                    new_list_container.set_visibility(True)
                    action_row.set_visibility(False)
                    creating_new_list['active'] = True
                    return

                if not GlobalAuthState.is_logged_in():
                    # Session expired while the dialog was open (sweep C2:
                    # anonymous visitors have no lists to add to).
                    ui.notify(tr('Please log in to access lists'), type='warning')
                    return
                ux_client, ux_t0 = ui.context.client, time.perf_counter()
                result = await lists_mgr.add_item(sys_id, selected_list.value, note=note_input.value, fl_id=fl_id)

                if result:
                    ui.notify(tr('Added to list'), type='positive')
                    dialog.close()
                    if on_success:
                        on_success()
                else:
                    ui.notify(tr('Already in list'), type='info')
                ux_done(ux_client, 'save_list_add', 'ok' if result else 'duplicate',
                        server_ms=(time.perf_counter() - ux_t0) * 1000)

            add_btn = ui.button(tr('Add'), on_click=do_add).classes('btn-primary').props('data-ux=save_list_add')

            # Hide add button when no lists exist (user must create one)
            if not list_options:
                add_btn.set_visibility(False)

    dialog.open()
    return dialog


def show_add_many_to_list_dialog(sys_ids: list, lists_mgr, on_success: Optional[Callable] = None):
    """Add several items to one personal list: one the reader has, or a new one named here.

    The write and its notice are the search page's (``web/pages/search.py::_bulk_add_items``)."""
    if not require_login_for_lists():
        return None
    if not lists_mgr:
        ui.notify(tr('Lists manager not available'), type='warning')
        return None
    from web.user_lists import localize_list_name
    new = '__new__'
    mine = {lid: localize_list_name(lst) for lid, lst in lists_mgr.data.get('lists', {}).items() if not lst.get('is_system')}
    adding = {'busy': False}        # one at a time: a second press would add them twice

    with ui.dialog() as dialog, ui.card().classes('p-6 min-w-96'):
        h3(tr('Add Selected to List'), classes='text-xl font-bold mb-2')
        ui.label(tr('1 shelfmark') if len(sys_ids) == 1 else tr('{} shelfmarks').format(f'{len(sys_ids):,}')).style(
            'color: var(--text-secondary);')
        where = ui.select({**mine, new: f"+ {tr('Create new list')}"}, label=tr('Select List'),
                          value=next(iter(mine), new)).classes('w-full').props('outlined').mark('add-many-list')
        name = ui.input(label=tr('List Name')).classes('w-full').props('outlined').mark('add-many-name')
        name.bind_visibility_from(where, 'value', value=new)

        async def add():
            if adding['busy']:
                return
            adding['busy'], added = True, False
            try:
                if not GlobalAuthState.is_logged_in():       # the session ended while the window was open
                    ui.notify(tr('Please log in to access lists'), type='warning')
                    return
                list_id = where.value
                if list_id == new:
                    if not (name.value or '').strip():
                        ui.notify(tr('Please enter a list name'), type='warning')
                        return
                    list_id = await lists_mgr.create_list(name.value.strip())
                    if not list_id:
                        ui.notify(tr('Failed to create list'), type='negative')
                        return
                    # a try again adds to it, and does not make another
                    where.set_options({list_id: name.value.strip(), **where.options}, value=list_id)
                from web.pages.search import _bulk_add_items
                if await _bulk_add_items(lists_mgr, sys_ids, list_id):
                    added = True
                    dialog.close()
                    if on_success:
                        on_success()
            finally:
                adding['busy'] = added      # added: the press that came as the window closed does nothing

        with ui.row().classes('w-full justify-end gap-2 mt-4'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat')
            ui.button(tr('Add'), on_click=add).classes('btn-primary').mark('add-many-add')
    dialog.open()
    return dialog


def create_add_to_list_button(
    sys_id: str,
    shelfmark: str,
    lists_mgr,
    note_default: str = '',
    fl_id: str = None,
    size: str = 'md',
    tooltip_text: str = None
):
    """
    Create a star button that opens the add to list dialog.

    Args:
        sys_id: System ID of the item
        shelfmark: Display name/shelfmark of the item
        lists_mgr: The lists manager instance
        note_default: Default value for the note field
        fl_id: Optional FL ID for page-specific additions
        size: Button size ('sm', 'md', 'lg')
        tooltip_text: Optional custom tooltip text

    Returns:
        The button element
    """
    # Check if item is already in a list
    is_in_list = False
    if lists_mgr and sys_id:
        try:
            is_in_list = lists_mgr.is_item_in_any_list(sys_id)
        except Exception:
            pass  # Tooltip metadata optional; item still valid

    # Use filled star if in list, outline if not
    icon = 'star' if is_in_list else 'star_border'

    def show_dialog():
        nonlocal is_in_list
        def on_success():
            nonlocal is_in_list
            # Update icon after adding to list
            is_in_list = True
            btn._props['icon'] = 'star'
            btn.update()

        show_add_to_list_dialog(
            sys_id=sys_id,
            shelfmark=shelfmark,
            lists_mgr=lists_mgr,
            note_default=note_default,
            fl_id=fl_id,
            on_success=on_success
        )

    props = 'flat round dense'
    if size == 'sm':
        props += ' size=sm'

    tooltip = tooltip_text or (tr('In List') if is_in_list else tr('Add to List'))

    btn = ui.button(
        icon=icon,
        on_click=show_dialog
    ).props(props).style('color: var(--accent-amber);').tooltip(tooltip)

    return btn
