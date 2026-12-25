# -*- coding: utf-8 -*-
"""The signed-in reader's menu in the header (web/auth_state.py draws it in place of "Sign in").

It opens with what is new for the reader -- answers to them, corrections that were reviewed -- and then
the ways to the Community page and to their own things. A number on the account's icon says how many are
new; opening the menu takes it off.

The notices come after the page is drawn, from a background task, so they never hold a page up; when they
do not come the rest of the menu is as it was. Styles: ``.acc-*`` and ``.cn-*`` in web/static/common.css.
Tests: tests/render_smoke/test_user_menu.py.
"""
from __future__ import annotations

import logging

from nicegui import background_tasks, ui

from web import community_notices as notices
from web.auth_state import GlobalAuthState, do_logout
from web.client_guard import client_gone
from web.community_notices import News
from web.components.community_news import heading, notices_html, reader_news
from web.translations import tr

logger = logging.getLogger(__name__)

#: The new notices in the menu (the newest one when none is new); the Community page has all of them.
MOST = 3
MINE = '/discoveries?show=mine'


def _link(text: str, href: str, icon: str, count: int = 0) -> None:
    with ui.item().props(f'clickable dense href="{href}"').classes('acc-item'):
        with ui.item_section().props('avatar').classes('acc-icon'):
            ui.icon(icon).props('aria-hidden="true"')
        with ui.item_section():
            ui.label(text)
        if count:
            with ui.item_section().props('side'):
                ui.label(str(count)).classes('acc-count')


class UserMenu:
    """The account's button with its menu. ``name`` and ``tip`` show the reader's name."""

    def __init__(self) -> None:
        self.user_id = GlobalAuthState.get_user_id()
        self.news: News | None = None
        username = GlobalAuthState.get_username()
        # The icon alone: the name is the menu's first line and the icon's tooltip, so the header
        # keeps its room at every width.
        with ui.button(icon='account_circle').props(
                f'flat round text-color=white aria-label="{tr("Account")}"').classes('auth-account-btn') as self.button:
            self.badge = ui.label('').classes('acc-badge').props('aria-hidden="true"')
            self.badge.set_visibility(False)
            self.tip = ui.tooltip(username)
            with ui.menu().classes('acc-menu') as self.menu:
                self.name = ui.label(username).classes('auth-menu-name')
                self.box = ui.element('div').classes('acc-news')
                ui.separator()
                _link(tr('Share a finding'), '/discoveries/share', 'add')
                _link(tr('Ask a question'), '/discoveries/share?kind=question', 'help_outline')
                _link(tr('My contributions'), MINE, 'folder_shared')
                self.waiting = ui.element('div')
                ui.separator()
                if GlobalAuthState.is_admin():
                    _link(tr('Admin Panel'), '/admin', 'admin_panel_settings')
                _link(tr('My Profile'), '/profile', 'person')
                _link(tr('My Lists'), '/lists', 'star_outline')
                _link(tr('My Edits & Comments'), '/corrections', 'edit')
                ui.separator()
                with ui.item(on_click=self._sign_out).props('dense').classes('acc-item'):
                    with ui.item_section().props('avatar').classes('acc-icon'):
                        ui.icon('logout').props('aria-hidden="true"')
                    with ui.item_section():
                        ui.label(tr('Logout'))
        self.menu.on_value_change(lambda e: self._opened() if e.value else None)
        ready = notices.kept(self.user_id) if self.user_id else None
        if ready is not None:
            self.show(ready)
        elif self.user_id:
            background_tasks.create(self._bring(), name='reader-news')

    @staticmethod
    def _sign_out() -> None:
        do_logout()
        ui.notify(tr('Logged out'), type='info')
        ui.navigate.reload()

    async def _bring(self) -> None:
        try:
            news = await reader_news()
            # Another tab of this browser may have signed in as someone else meanwhile
            if news is None or client_gone(self.box) or GlobalAuthState.get_user_id() != self.user_id:
                return
            self.show(news)
        except RuntimeError as e:       # the page was left while they were on their way
            logger.debug('The notices were not drawn: %s', e)

    def show(self, news: News) -> None:
        self.news = news
        new = news.new(notices.seen(self.user_id))
        self.box.clear()
        with self.box:
            ui.label(heading(new)).classes('acc-head')
            if news.notices:
                shown = new[:MOST] or news.notices[:1]
                ui.html(notices_html(shown, new), sanitize=False).classes('w-full')
                if len(news.notices) > len(shown):
                    ui.link(tr('Show all'), MINE).classes('acc-all')
            else:
                ui.label(tr('Answers to you and corrections that were approved will show here.')).classes('acc-none')
        self.waiting.clear()
        with self.waiting:
            if news.open_questions:
                _link(tr('Questions waiting for an answer'), '/discoveries?show=questions', 'contact_support',
                      news.open_questions)
            if news.to_review:
                _link(tr('Corrections to review'), '/admin' if GlobalAuthState.is_admin() else '/corrections',
                      'rate_review', news.to_review)
        self._count(len(new))
        if self.menu.value:
            self._opened()

    def _count(self, new: int) -> None:
        self.badge.set_text(str(new))
        self.badge.set_visibility(bool(new))
        label = tr('Account') + (f'. {tr("New for you")}: {new}' if new else '')
        self.button.props(f'aria-label="{label}"')

    def _opened(self) -> None:
        """What is new keeps its mark until the next page; the number goes."""
        if self.news is not None:
            notices.mark_seen(self.user_id, self.news)
            self._count(0)


__all__ = ['UserMenu']
