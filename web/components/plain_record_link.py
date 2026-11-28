# -*- coding: utf-8 -*-
"""Browse's one visible link to the manuscript's plain record (AI traffic plan, PR 3a, second part).

The plain record (``/manuscript/<sys_id>``, ``web/record_page.py``) is the manuscript's record as
ordinary HTML: what an agent acting for a person, a reader who prints, or a fetcher that runs no
scripts can read in one request. The served HTML of ``/browse`` names it too (``web/browse_head.py``);
this is the one link a reader sees.

A small ordinary text link in the green card (owner, 2026-11-27), much smaller than the card's text
and taking the place of nothing (owner, the same day): it is placed in the card's top corner, out
of the card's rows, so the title and the controls keep all their room. A phone's card has no free
corner: there it is an entry of the card's ⋮ menu, with the card's other links. The card is rebuilt
on every navigation (``update_content`` in ``web/pages/browse.py``), and the link with it: it
always names the manuscript shown.

Its words are English in both interfaces (owner, 2026-11-28): those it serves most are AI
assistants, and the record itself is in English. They carry ``lang="en"``. Two English words keep
their order in the Hebrew page by themselves, and the link takes no ``dir``: its own direction would
turn its corner (``inset-inline-end``) to the Hebrew title's side. The tooltip, a sentence of its
own, is set left to right.

No link when the catalogue has been read to the end and has no such manuscript: Browse can show
one known only from the NLI cache, for which the record page answers "No such manuscript". While
the catalogue is still loading the link stays (the record page then asks to try again).
"""
from __future__ import annotations

from typing import Optional

from nicegui import ui

from web.browse_head import record_may_exist, record_path, tag_sys_id
from web.state import state

TESTID = 'browse-plain-record'
WORDS = 'Plain record'
TIP = "The manuscript's details on one plain page in English, made for AI assistants and easy for people to read"
ENGLISH = 'lang="en" dir="ltr"'
STYLE = ('position: absolute; top: 2px; inset-inline-end: 10px; z-index: 1; font-size: 11px; line-height: 1.3; '
         'color: #ffffff !important; opacity: 0.85; text-decoration: underline; white-space: nowrap;')


def record_href(sys_id: object) -> Optional[str]:
    """The plain record's address for the manuscript shown; None for a value that is not a system
    number, or for a manuscript the whole catalogue does not have."""
    checked = tag_sys_id(sys_id)
    if not checked or not record_may_exist(state.meta_mgr, checked):
        return None
    return record_path(checked)


def plain_record_link(sys_id: object) -> Optional[ui.link]:
    """The link to ``sys_id``'s plain record, in the corner of the card being built. A wider screen's:
    a phone's card has no free corner, and has the link in its ⋮ menu (``record_href``), where the
    phone keeps the card's other links (owner, 2026-11-23)."""
    href = record_href(sys_id)
    if not href:
        return None
    link = ui.link(WORDS, href).classes('browse-wide-only').props(
        f'data-testid="{TESTID}" lang="en"').style(STYLE)
    # as ``link.tooltip(TIP)`` builds it, with the English words' language and direction
    tip = ui.tooltip(TIP).props(ENGLISH).style('direction: ltr; text-align: left;')
    tip.props['target'] = f'#{link.html_id}'
    return link
