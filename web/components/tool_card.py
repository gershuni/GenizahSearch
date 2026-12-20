# -*- coding: utf-8 -*-
"""A tool's card: the tool's own drawing at its start, beside its name and a line about it.

One card for every page that offers the site's tools: the home page's six
(``web/pages/home.py``) and the About page's list (``web/pages/about.py``). The classes keep
the home page's names, where the card began; a page that draws one adds
``TOOL_CARD_STYLES`` (``ui.add_css``) and lays the cards out in a grid of its own.

A card is a link the browser follows itself (new tab, keyboard, the context menu), not a box
with a click handler. A card that holds links of its own (the home page's Text Search and AI
tools) makes its name the link instead, stretched over the card (``a.gs-home-tool-main``), so
its own links stay links.
"""
from __future__ import annotations

from nicegui import ui

from web.components.typography import h3

TOOL_CARD_STYLES = """
a.gs-home-tool, a.gs-home-tool-main, a.gs-home-tool-link { text-decoration: none; }
/* A card's icon is at its start, beside its name and line: over them, on a line of its own, it
   left each card mostly empty. */
.gs-home-tool {
    position: relative; display: flex; flex-direction: column; gap: 4px; color: var(--text-primary);
    padding: 16px 18px; padding-inline-start: calc(18px + 1.75rem + 14px);
    background: var(--bg-card); border: 1px solid var(--border-light); border-radius: 12px;
    transition: border-color .15s, box-shadow .15s;
}
.gs-home-tool:hover, a.gs-home-tool:focus-visible, .gs-home-tool:focus-within { border-color: var(--primary-600); box-shadow: var(--shadow-md); }
/* A card with links of its own: its name is the link, stretched over the card, and its links
   sit above. */
a.gs-home-tool-main::after { content: ''; position: absolute; inset: 0; border-radius: 12px; }
.gs-home-tool-links { position: relative; z-index: 1; column-gap: 14px; row-gap: 2px; }
a.gs-home-tool-link {
    display: inline-flex; align-items: center; gap: 4px; min-height: 24px;
    color: var(--primary-700); font-size: .88rem; font-weight: 600;
}
a.gs-home-tool-link:hover, a.gs-home-tool-link:focus-visible { text-decoration: underline; }
.gs-home-tool-icon { position: absolute; inset-inline-start: 18px; top: 15px; font-size: 1.75rem; color: var(--primary-700); }
.gs-home-tool-name { font-size: 1.1rem; line-height: 1.3; font-weight: 700; margin: 0; color: var(--primary-700); }
.gs-home-tool-desc { font-size: .9rem; line-height: 1.55; color: var(--text-secondary); }
[data-theme="dark"] .gs-home-tool-icon, [data-theme="dark"] .gs-home-tool-name,
[data-theme="dark"] a.gs-home-tool-link { color: var(--primary-300); }
"""


def tool_card(href: str, icon: str, name: str, description: str):
    """One tool: a link to *href* with its *icon* (``web/tool_icons.py::tool_icon`` or a
    Material name), its *name* as a heading and a line about it."""
    with ui.link(target=href).classes('gs-home-tool') as card:
        ui.icon(icon).props('aria-hidden=true').classes('gs-home-tool-icon')
        h3(name, classes='gs-home-tool-name')
        ui.label(description).classes('gs-home-tool-desc')
    return card
