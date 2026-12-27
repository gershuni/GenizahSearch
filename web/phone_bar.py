"""The labelled bar at the foot of a phone's screen: Home, Search, Browse, Parallels and Menu.

On a phone (640px and under) the pages readers open most are one tap away at the screen's foot, each
an icon with its word: the side menu's own icons and names (Browse and Parallels shortened). Menu
opens the side menu. The header keeps the site's mark and name (the name where it fits), the go-to
box (search, the shelf), the language and the sign-in: the side menu's button, What's New and the
theme button go to Menu. What's New is a row of the side menu there, its unread dot on Menu too
(``web/main.py``); the theme is chosen at the side menu's foot, as before. Wider screens are
unchanged: the bar is not shown there, and takes no room.

The bar is Quasar's footer, so the layout keeps its room: the page's end clears it, and a short page
does not scroll. It hides while the page scrolls down and comes back on the way up (Quasar's
``reveal``, as the header does). It is not shown in Browse's full screen and reading mode, and it
steps aside while a field is typed in (a phone's keyboard is open then). What floats at the screen's
foot (the "How to cite" chip, notices) rises above it: ``--phone-bar-room`` (``common.css``) is the
bar's height while it shows. The rules are ``common.css``'s ``.phone-bar`` block.
"""

from __future__ import annotations

from typing import Callable, Optional

from nicegui import ui

from web.client_nav import make_link
from web.language_address import localized_href
from web.tool_icons import tool_icon
from web.translations import tr

#: The bar's height in px (``common.css`` says the same in ``--phone-bar-room``).
PHONE_BAR_HEIGHT_PX = 58

#: Its pages: (path, icon, name). The icons are the side menu's (``web/main.py``'s nav rows).
PHONE_BAR_PAGES = (
    ('/', 'o_home', 'Home'),
    ('/search', tool_icon('search'), 'Search'),
    ('/browse', tool_icon('shelf'), 'Browse'),
    ('/parallels', tool_icon('parallels'), 'Parallels'),
)


def current_path() -> Optional[str]:
    """The address this page was opened at (its path), or None outside a request."""
    try:
        return ui.context.client.request.url.path
    except Exception:  # noqa: BLE001 -- no client or no request (a test's page, an auto-index)
        return None


def render_phone_bar(*, on_menu: Callable[[], object], on_menu_icon: Optional[Callable[[], object]] = None,
                     path: Optional[str] = None) -> ui.footer:
    """Build the bar. ``on_menu``: what Menu does (opens and closes the side menu).
    ``on_menu_icon``: draws over Menu's icon (What's New's dot).
    ``path``: the page's address, its tab marked as the current one (default: the request's)."""
    here = current_path() if path is None else path
    footer = ui.footer(fixed=True).props('reveal').classes('phone-bar print-hide')
    with footer:
        with ui.element('nav').classes('phone-bar-tabs').props(f'aria-label="{tr("Pages")}"'):
            for page, icon, name in PHONE_BAR_PAGES:
                tab = make_link(ui.element('a').classes('phone-bar-tab'), localized_href(page))
                if here == page:
                    tab.classes('is-current').props('aria-current=page')
                with tab:
                    with ui.element('span').classes('phone-bar-pill'):
                        ui.icon(icon).props('aria-hidden=true')
                    ui.label(tr(name)).classes('phone-bar-name')
            menu = ui.element('button').classes('phone-bar-tab phone-bar-menu').props(
                'type=button data-tour-opener=shortcuts')
            menu.on('click', lambda: on_menu())
            menu.mark('phone-bar-menu')
            with menu:
                with ui.element('span').classes('phone-bar-pill'):
                    ui.icon('menu').props('aria-hidden=true')
                    if on_menu_icon:
                        on_menu_icon()
                ui.label(tr('Menu')).classes('phone-bar-name')
    return footer
