# -*- coding: utf-8 -*-
"""
Comment Dialog Component

Provides functionality to add comments to:
- A specific page
- An entire manuscript

Comments can be public or private.
Supports shelfmark mentions in format: [[shelfmark:T-S 8J6.1|id:123456]]

The same window is the way to the Community page from every tool: beside a comment, the reader can choose
a question or a finding, and goes on to the Community form (web/pages/community_share.py) with the
manuscripts and the words already in it. Where the page is about several manuscripts at once (the Fragment
Puzzle) there is no comment, only these two.
"""

import asyncio
import time

from nicegui import ui, run
from web.translations import tr, is_rtl
from web.ux_timing import ux_done
from web.auth_state import GlobalAuthState
from web.components.shelf_pick import shelf_pick_button
from web.supabase_client import create_comment, get_user_client
from web.community_feed import FINDING, QUESTION, Place, volume_of
from web.state import state
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from typing import Iterable, Optional, Callable

COMMENT = 'comment'
#: What can be written, in the window's order: its icon, its name, what it is for, and its text box.
CHOICES = ((COMMENT, 'chat_bubble_outline', 'A comment', 'Beside the manuscript', 'Your comment'),
           (QUESTION, 'help_outline', 'A question', 'Ask other readers', 'Your question'),
           (FINDING, 'lightbulb', 'A finding', 'Tell what you found', 'What you found'))


def insert_shelfmark_mention(textarea, shelfmark: str, sys_id: str) -> None:
    """Add a shelfmark reference, ``[[shelfmark:<shelfmark>|id:<sys_id>]]``, after what the comment
    already says. The one insertion every way of naming a manuscript uses (Recent Activity, My
    Lists, Pick from the shelf); it never submits the comment."""
    mention = f"[[shelfmark:{shelfmark}|id:{sys_id}]]"
    current = textarea.value or ''
    textarea.value = current + ' ' + mention + ' '


def _choices(names: list, choose: Callable[[str], None]) -> Callable[[str], None]:
    """What to write, one button each; returns the function that marks the chosen one."""
    buttons = {}
    with ui.element('div').classes('cm-kinds comment-choices').props(f'role=group aria-label="{tr("Type")}"'):
        for key, icon, name, what, _box in CHOICES:
            if key not in names:
                continue
            with ui.element('button').props(f'type=button data-testid=comment-choice-{key}').classes(
                    'cm-kind-choice').on('click', lambda _e=None, k=key: choose(k)) as buttons[key]:
                with ui.element('div').classes('comment-choice-name'):
                    ui.icon(icon).props('aria-hidden="true"')
                    ui.label(tr(name)).classes('cm-kind-name')
                ui.label(tr(what)).classes('cm-soft')

    def mark(chosen: str) -> None:
        for key, button in buttons.items():
            on = key == chosen
            button.classes(add='is-on' if on else None, remove=None if on else 'is-on')
            button.props(f'aria-pressed={"true" if on else "false"}')
    return mark


def create_comment_dialog(
    document_id: str,
    page_number: Optional[int] = None,
    shelfmark: str = "",
    on_submit: Optional[Callable] = None,
    ie_id: str = None,
    others: Iterable[tuple] = (),
    can_comment: bool = True,
):
    """
    Create the window that writes a comment, a question or a finding.

    Args:
        document_id: System ID of the document/manuscript
        page_number: Page number (None for manuscript-level comment)
        shelfmark: Display name for the document
        on_submit: Optional callback when comment is submitted
        others: ``(sys_id, shelfmark)`` of the other manuscripts a question or a finding is also about
        can_comment: False where there is no one manuscript to comment on

    Returns:
        The dialog object
    """
    dialog = ui.dialog()
    # A question or a finding names manuscripts of the corpus only, each once; a reader's own scan has none.
    named = {document_id: Place(document_id, shelfmark, page_number, ie_id and volume_of(document_id, ie_id) or '')}
    for other_id, other_shelfmark in others:
        named.setdefault(other_id, Place(other_id, other_shelfmark))
    places = [p for p in named.values() if CORPUS_SYS_ID_RE.fullmatch(str(p.sys_id or ''))]
    offered = ([COMMENT] if can_comment else []) + ([QUESTION, FINDING] if places else [])
    writing = {'what': offered[0] if offered else COMMENT}

    with dialog, ui.card().classes('w-[480px] max-w-full p-6'):
        # Header
        ui.label(tr('Comment or ask') if can_comment else tr('Share with the community')).classes('text-xl font-bold')

        with ui.column().classes('w-full gap-4'):
            # Document info
            document_label = ui.label(f"{shelfmark}").classes('text-sm gs-muted')
            names_label = ui.label(' + '.join(p.shelfmark or p.sys_id for p in places)).classes(
                'text-sm gs-muted').props('dir=ltr translate=no')
            mark_choice = _choices(offered, lambda what: choose(what)) if len(offered) > 1 else None

            # Scope selection
            scope_box = ui.column().classes('w-full gap-1')
            with scope_box:
                ui.label(tr('Comment Scope')).classes('font-medium text-sm')
                scope_options = {
                    'page': tr('This page only'),
                    'manuscript': tr('Entire manuscript')
                }
                scope_select = ui.radio(
                    scope_options,
                    value='page' if page_number else 'manuscript'
                ).props('inline')

            # If no page number provided, only allow manuscript scope
            if not page_number:
                scope_select.props('disable')
                scope_select.value = 'manuscript'

            # Comment text
            comment_text = ui.textarea(
                label=tr('Your comment'),
                placeholder=tr('Write your comment here...')
            ).classes('w-full').props('outlined rows=4').style('direction: rtl; text-align: right;')

            # Shelfmark mention button
            def show_shelfmark_picker():
                """Show dialog to select shelfmarks to mention."""
                picker_dialog = ui.dialog()

                with picker_dialog, ui.card().classes('w-96 p-4'):
                    ui.label(tr('Add shelfmark reference')).classes('font-bold mb-3')

                    # Tabs for Recent Activity and Lists
                    with ui.tabs().classes('w-full') as tabs:
                        recent_tab = ui.tab('recent', label=tr('Recent Activity'))
                        lists_tab = ui.tab('lists', label=tr('My Lists'))

                    with ui.tab_panels(tabs, value='recent').classes('w-full'):
                        with ui.tab_panel('recent'):
                            recent_container = ui.column().classes('w-full gap-1')

                            def load_recent():
                                recent_container.clear()
                                if not GlobalAuthState.is_logged_in():
                                    # Sweep C2: anonymous visitors have no recents.
                                    with recent_container:
                                        ui.label(tr('Log in to use saved lists')).classes('gs-muted text-sm')
                                    return
                                if state.lists_mgr:
                                    # Use get_items_in_list to get proper item dicts
                                    recent_items = state.lists_mgr.get_items_in_list_sync('recent')
                                    if recent_items:
                                        with recent_container:
                                            for item in recent_items[:20]:
                                                doc_id = item.get('sys_id', '')
                                                item_shelfmark = item.get('shelfmark') or item.get('shelfmark_override') or doc_id

                                                def make_add(sm=item_shelfmark, did=doc_id):
                                                    def add():
                                                        insert_shelfmark_mention(comment_text, sm, did)
                                                        picker_dialog.close()
                                                    return add

                                                with ui.card().classes('w-full p-2 cursor-pointer gs-hover').on('click', make_add()):
                                                    ui.label(item_shelfmark).classes('font-medium text-sm')
                                    else:
                                        with recent_container:
                                            ui.label(tr('No recent activity')).classes('gs-muted text-sm')
                                else:
                                    with recent_container:
                                        ui.label(tr('Lists not available')).classes('gs-muted text-sm')

                            load_recent()

                        with ui.tab_panel('lists'):
                            lists_container = ui.column().classes('w-full gap-1')

                            def load_lists():
                                lists_container.clear()
                                if not GlobalAuthState.is_logged_in():
                                    # Sweep C2: anonymous visitors have no lists.
                                    with lists_container:
                                        ui.label(tr('Log in to use saved lists')).classes('gs-muted text-sm')
                                    return
                                if state.lists_mgr:
                                    lists = state.lists_mgr.data.get('lists', {})
                                    if lists:
                                        with lists_container:
                                            for list_id, list_data in lists.items():
                                                list_name = list_data.get('name', list_id)
                                                color = list_data.get('color', '#999')

                                                def make_show_list(lid=list_id, lname=list_name):
                                                    def show_list():
                                                        lists_container.clear()
                                                        items = state.lists_mgr.get_items_in_list_sync(lid)
                                                        with lists_container:
                                                            # Back button
                                                            ui.button(tr('Back'), icon='arrow_forward' if is_rtl() else 'arrow_back', on_click=load_lists).props('flat dense size=sm').classes('mb-2')
                                                            ui.label(lname).classes('font-bold mb-2')

                                                            if items:
                                                                for item in items:
                                                                    doc_id = item.get('sys_id', '')
                                                                    item_shelfmark = item.get('shelfmark', doc_id)

                                                                    def make_add(sm=item_shelfmark, did=doc_id):
                                                                        def add():
                                                                            insert_shelfmark_mention(comment_text, sm, did)
                                                                            picker_dialog.close()
                                                                        return add

                                                                    with ui.card().classes('w-full p-2 cursor-pointer gs-hover').on('click', make_add()):
                                                                        ui.label(item_shelfmark).classes('font-medium text-sm')
                                                            else:
                                                                ui.label(tr('No items in this list')).classes('gs-muted text-sm')
                                                    return show_list

                                                with ui.card().classes('w-full p-2 cursor-pointer gs-hover').on('click', make_show_list()):
                                                    with ui.row().classes('items-center gap-2'):
                                                        ui.icon('circle').style(f'color: {color}; font-size: 0.8rem;')
                                                        ui.label(list_name).classes('font-medium text-sm')
                                    else:
                                        with lists_container:
                                            ui.label(tr('No lists found')).classes('gs-muted text-sm')
                                else:
                                    with lists_container:
                                        ui.label(tr('Lists not available')).classes('gs-muted text-sm')

                            load_lists()

                    ui.button(tr('Cancel'), on_click=picker_dialog.close).props('flat').classes('mt-3')

                picker_dialog.open()

            with ui.row().classes('w-full gap-2'):
                ui.button(tr('Add shelfmark reference'), icon='link', on_click=show_shelfmark_picker).props('flat dense size=sm')
                # Pick from the shelf: the same insertion as the
                # Recent Activity and My Lists paths; absent when the shelf tree is not served.
                shelf_pick_button(
                    lambda sel: insert_shelfmark_mention(comment_text, sel['shelfmark'], sel['sys_id']),
                    start=document_id or None, props='flat dense size=sm no-caps',
                    confirm_label=tr('Add shelfmark reference'), testid='comment-shelf-pick')

            # Private comment option
            private_check = ui.checkbox(tr('Private comment (only visible to me)'), value=False).classes('text-sm')

            post_note = ui.label(tr('You go on to the Community form, with the manuscript and your words in it.')
                                 ).classes('text-sm gs-muted')

            # Error message
            error_label = ui.label('').classes('text-negative text-sm hidden')

            # Actions
            with ui.row().classes('w-full justify-end gap-2 mt-4'):
                ui.button(tr('Cancel'), on_click=dialog.close).props('flat')

                # A write is in flight: it runs off the loop, so a second click
                # would otherwise post the comment twice.
                submitting = {'busy': False}

                async def submit_comment():
                    if submitting['busy']:
                        return
                    if not GlobalAuthState.is_logged_in():
                        error_label.text = tr('Please login first')
                        error_label.classes('visible', remove='hidden')
                        return

                    if not comment_text.value or not comment_text.value.strip():
                        error_label.text = tr('Please enter a comment')
                        error_label.classes('visible', remove='hidden')
                        return

                    # Get current user ID
                    user_id = GlobalAuthState.get_user_id()
                    if not user_id:
                        error_label.text = tr('User not found')
                        error_label.classes('visible', remove='hidden')
                        return

                    # Determine page number based on scope
                    comment_page = page_number if scope_select.value == 'page' else None

                    # Submit to Supabase, off the event loop: the client is built
                    # HERE (a worker cannot read the visitor's storage and would
                    # write anonymously), and the element values are read before
                    # the await, as the call's arguments.
                    client = get_user_client()
                    ux_client, ux_t0 = ui.context.client, time.perf_counter()
                    submitting['busy'] = True
                    try:
                        result = await run.io_bound(
                            create_comment,
                            author_id=user_id,
                            sys_id=document_id,
                            content=comment_text.value.strip(),
                            page_number=comment_page,
                            scope=scope_select.value,
                            is_public=not private_check.value,
                            ie_id=ie_id,
                            client=client,
                        )
                    finally:
                        submitting['busy'] = False
                    if result is None:  # no answer: cancelled, or the app is stopping
                        result = {'error': tr(
                            'The change could not be saved. Check your connection and try again.')}

                    ux_done(ux_client, 'save_comment', 'error' if "error" in result else 'ok',
                            server_ms=(time.perf_counter() - ux_t0) * 1000)
                    if "error" in result:
                        error_label.text = result.get("error", "Error submitting comment")
                        error_label.classes('visible', remove='hidden')
                    else:
                        ui.notify(tr('Comment submitted successfully'), type='positive')
                        dialog.close()
                        if on_submit:
                            # Support both sync and async callbacks
                            if asyncio.iscoroutinefunction(on_submit):
                                await on_submit()
                            else:
                                on_submit()

                submit_btn = ui.button(tr('Submit'), on_click=submit_comment).props('color=primary data-ux=save_comment')
                login_note = None
                if not GlobalAuthState.is_logged_in():
                    submit_btn.props('disable')
                    login_note = ui.label(tr('Login to submit comments')).classes('text-xs text-warning')

                def go_on():
                    from web.pages.community_share import write_about
                    dialog.close()
                    write_about(writing['what'], places, (comment_text.value or '').strip())

                continue_btn = ui.button(tr('Continue'), on_click=go_on).props('color=primary')

            def choose(what: str) -> None:
                """A comment is sent from here; a question or a finding goes on to the Community form."""
                writing['what'] = what
                comment = what == COMMENT
                for element in (document_label, scope_box, private_check, submit_btn, login_note):
                    if element is not None:
                        element.set_visibility(comment)
                for element in (names_label, post_note, continue_btn):
                    element.set_visibility(not comment)
                error_label.classes('hidden', remove='visible')
                words = tr(next(box for key, *_words, box in CHOICES if key == what))
                comment_text.props(f'label="{words}"')
                comment_text.props['placeholder'] = tr(
                    'Write your comment here...' if comment else
                    'What do you want to know, and what did you check?' if what == QUESTION else
                    'What did you find, and how do you know?')
                comment_text.update()
                if mark_choice is not None:
                    mark_choice(what)

            choose(writing['what'])

    return dialog


def create_comment_button(
    document_id: str,
    page_number: Optional[int] = None,
    shelfmark: str = "",
    on_submit: Optional[Callable] = None,
    size: str = "sm",
    ie_id: str = None
):
    """
    Create the button that opens the window for a comment, a question or a finding.

    Args:
        document_id: System ID of the document
        page_number: Page number (None for manuscript-level)
        shelfmark: Display name for the document
        on_submit: Optional callback when comment is submitted
        size: Button size (sm, md, lg)

    Returns:
        The button element
    """
    def open_comment_dialog():
        dialog = create_comment_dialog(
            document_id=document_id,
            page_number=page_number,
            shelfmark=shelfmark,
            on_submit=on_submit,
            ie_id=ie_id
        )
        dialog.open()

    # `browse-icon-collapse`: icon-only on a phone, the name kept in aria-label.
    return ui.button(
        tr('Comment or ask'),
        icon='comment',
        on_click=open_comment_dialog
    ).props(f'flat dense size={size} aria-label="{tr("Comment or ask")}"').classes('text-xs browse-icon-collapse')
