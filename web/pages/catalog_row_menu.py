# -*- coding: utf-8 -*-
"""Browse by Identification: one manuscript of the list -- the menu of a right click on it, and the
windows of its catalogue records and its bibliography.

The menu has all that the row's own buttons do, and what has no room there: the Puzzle, Joins Lab, a comment, Ktiv, and its link and shelfmark to copy. On a phone a long press may open it.
"""
from __future__ import annotations

from typing import Callable, Optional

from nicegui import run, ui

from shared.fragment_details import ktiv_url
from shared.web_links import web_browse_url
from web.client_guard import client_gone
from web.clipboard import copy_on_click
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.pages import catalog_chosen
from web.pages.catalog_rows import BROWSE_ICON, COUNTED, ManuscriptList, count_tip
from web.tool_icons import tool_icon
from web.translations import tr


async def show_catalog(row: dict, fjms, page: ui.element) -> None:
    from web.components.catalog_dialog import show_catalog_dialog
    detail = await run.io_bound(fjms.get_catalog_detail, row['sys_id'])
    if detail and not client_gone(page):
        with page:
            show_catalog_dialog(row['sys_id'], row['shelfmark'], fjms, catalog_detail=detail)


async def show_bibliography(row: dict, fjms, page: ui.element) -> None:
    from web.components.bibliography_dialog import create_fjms_bibliography_dialog
    entries = await run.io_bound(fjms.get_bibliography, row['sys_id'])
    if entries and not client_gone(page):
        with page:
            create_fjms_bibliography_dialog(entries, row['sys_id'], row['shelfmark']).open()


def _comment(row: dict) -> None:
    from web.components.comment_dialog import create_comment_dialog
    create_comment_dialog(row['sys_id'], None, row['shelfmark']).open()


def draw_menu(row: dict, listed: ManuscriptList, press: Callable, page: ui.element) -> None:
    """The menu of *row*. ``press(act, row, value)``: what the row's own buttons call. What an entry
    opens is made in *page*: the menu's own place is drawn again for the next row."""
    sid, on = row['sys_id'], row['sys_id'] in listed.chosen

    def entry(words: str, icon: str, act: Optional[Callable] = None, href: str = '', new_tab: bool = False) -> ui.menu_item:
        async def do():
            with page:
                done = act()
                if hasattr(done, '__await__'):
                    await done
        with ui.menu_item(on_click=do if act else None).props('dense').classes('items-center') as item:
            if href:
                item.props(f'tag=a href="{href}"' + (' target=_blank rel="noopener noreferrer"' if new_tab else ''))
            with ui.item_section().props('avatar').classes('cat-menu-icon'):
                ui.icon(icon, size='20px')
            ui.item_section(words)
        return item

    entry(tr('Quick View'), 'visibility', lambda: press('open', row, ''))
    entry(tr('Browse'), BROWSE_ICON, href=row['url'])
    for name, (icon, *_words) in COUNTED.items():
        if row[name]:
            entry(count_tip(name, row), icon, lambda n=name: press(n, row, ''))
    ui.separator()
    entry(tr('Select this one'), 'check_box' if on else 'check_box_outline_blank', lambda: listed.tick(row, not on))
    entry(tr('Add to List'), 'star' if row['starred'] else 'star_border', lambda: press('star', row, ''))
    if WEB_PUZZLE_ENABLED:
        entry(tr('Add to Puzzle'), 'extension', lambda: catalog_chosen.to_puzzle([sid]))
    entry(tr('Find joins'), tool_icon('joins'), href=f'/joins-lab?sys_id={sid}')
    entry(tr('Comment or ask'), 'comment', lambda: _comment(row))
    ui.separator()
    if ktiv_url(sid):
        entry(tr('Go to Ktiv'), 'open_in_new', href=ktiv_url(sid), new_tab=True)
    if web_browse_url(sid):
        copy_on_click(entry(tr('Copy link'), 'link'), web_browse_url(sid), success_message=tr('Link copied'))
    copy_on_click(entry(tr('Copy Shelfmark'), 'content_copy'), row['shelfmark'])
