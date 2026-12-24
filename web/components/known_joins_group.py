# -*- coding: utf-8 -*-
"""Known-joins group renderer.

A pure render component that displays source-attributed known joins for the
current fragment: the Known joins tab of the Joins Lab's fragment panel
(web/components/joins_fragment_panel.py), a card with its image for each.  This component
holds zero per-user state and never fetches data — the caller
performs the off-loop ``fetch_connected_fragments(confirmed_only=False)`` call
(the Lab shows ALL community joins — proposed + confirmed) and
passes the result dict in.

Extensions:
  - ``render_known_joins_group`` accepts optional ``on_remove_join`` and
    ``current_user_id`` params for the self-service remove affordance.
  - Each join dict returned by ``fetch_connected_fragments`` now includes a
    ``user_id`` key so own-join detection works without a separate lookup.

Exports
-------
render_known_joins_group(data, current_shelfmark, current_sys_id, on_reanchor,
                         on_remove_join=None, current_user_id=None, ...) -> int
badge_for_source(source) -> (label, css_colour)
member_browse_url(shelfmark) -> str
"""

from __future__ import annotations

from typing import Callable
from urllib.parse import quote

from nicegui import ui

from web.translations import tr
from web.verbatim import PROPS as VERBATIM_PROPS


# ---------------------------------------------------------------------------
# Source badge helper
# ---------------------------------------------------------------------------

# The badge's ground, white text on it: the colours of desktop/join_workbench.py, named in
# web/static/common.css (--source-*), the same in every theme; a reader's own join is in the
# theme's main colour. White on each is 4.5:1 or more (tests/test_joins_colour_ratchet.py).
_SOURCE_COLORS: dict[str, tuple[str, str]] = {
    'PGP':       ('PGP',       'var(--source-pgp)'),
    'FJMS':      ('FJMS',      'var(--source-fjms)'),
    'user':      ('User',      'var(--primary-ground)'),
    'community': ('Community', 'var(--source-community)'),
}
_SOURCE_DEFAULT = ('?', 'var(--source-other)')


def badge_for_source(source: str) -> tuple[str, str]:
    """Return (label, css_colour) for a source identifier: the badge's ground.

    Covers 'PGP', 'FJMS', 'user', 'community'.  Unknown sources fall back
    to a neutral grey so the UI never crashes on unexpected source strings.
    """
    return _SOURCE_COLORS.get(source, _SOURCE_DEFAULT)


# ---------------------------------------------------------------------------
# Main render function
# ---------------------------------------------------------------------------


def member_browse_url(shelfmark: str) -> str:
    """The /browse URL that opens a known-join member, by its shelfmark."""
    return f'/browse?shelfmark={quote(shelfmark, safe="")}'


def render_known_joins_group(
    data: dict,
    current_shelfmark: str,
    current_sys_id: str,
    on_reanchor: Callable[[str, str], None],
    on_remove_join: Callable[[int], None] | None = None,
    current_user_id: str | None = None,
    on_compare: Callable[[str, str], None] | None = None,
    on_add_to_puzzle: Callable[[str], None] | None = None,
    on_add_join: Callable[[], None] | None = None,
    thumbnail: Callable[[str, str], str | None] | None = None,
) -> int:
    """Render the known joins into the current NiceGUI parent slot, a card each,
    and return how many fragments are shown (the number on the tab).

    With none, a line says so. Every user-facing string goes through ``tr()`` for EN/HE
    bilingual support.

    The data dict is produced by
    ``fetch_connected_fragments(confirmed_only=False)`` — proposed + confirmed
    community joins are BOTH shown (parity with /browse live behavior).

    Pass ``on_remove_join`` and ``current_user_id`` to enable
    the self-service remove affordance on the logged-in user's OWN joins.
    Both default to None for backward compatibility with earlier callers.

    Args:
        data: Dict returned by ``fetch_connected_fragments(confirmed_only=False)``
              with keys: fragments, joins, total_joins, fragment_details.
              Each join dict includes a ``user_id`` key (None for PGP joins).
        current_shelfmark: Shelfmark of the anchor fragment (skipped in list).
        current_sys_id: sys_id of the anchor (used to avoid re-anchoring to self).
        on_reanchor: Callback(sys_id: str, shelfmark: str) — called when the user
                     clicks the re-anchor pin icon on a member row.
        on_remove_join: Optional Callback(join_id: int) — called when the user
                        clicks the remove icon on their OWN join row. When None,
                        no remove button is rendered (backward-compatible).
        current_user_id: Optional str — the authenticated user's ID.  Used to
                         determine ``is_mine`` for own-join detection.  When None,
                         no join is treated as "own" and no remove button renders.
        on_compare: Optional Callback(sys_id, shelfmark) — the image and the Compare
                    button open the two fragments side by side.
        on_add_to_puzzle: Optional Callback(sys_id) — this fragment and the member, in
                          the Fragment Puzzle.
        on_add_join: Optional Callback() — "Add a join", at the foot.
        thumbnail: Optional Callback(sys_id, shelfmark) -> the image's address, or None.
    """
    joins: list[dict] = data.get('joins', [])
    fragment_details: list[dict] = data.get('fragment_details', [])

    # Build a shelfmark-to-sys_id lookup from fragment_details
    shelfmark_to_sys: dict[str, str] = {}
    for fd in fragment_details:
        sm = fd.get('shelfmark', '')
        sid = fd.get('document_id', '')
        if sm:
            shelfmark_to_sys[sm.upper()] = sid

    current_upper = current_shelfmark.upper() if current_shelfmark else ''

    shown: set[str] = set()
    with ui.element('div').classes('jl-joins'):
        for join in joins:
            # Determine the member shelfmark — the side that is NOT the anchor
            frag_a = join.get('fragment_a', '')
            frag_b = join.get('fragment_b', '')
            if frag_a.upper() == current_upper:
                member_shelfmark = frag_b
            elif frag_b.upper() == current_upper:
                member_shelfmark = frag_a
            else:
                # Join not directly anchored — use fragment_b as the member
                member_shelfmark = frag_b

            # Skip the anchor itself
            if not member_shelfmark or member_shelfmark.upper() == current_upper:
                continue

            join_user_id = join.get('user_id')
            is_mine = bool(
                current_user_id
                and join_user_id is not None
                and join_user_id == current_user_id
            )
            _render_member_row(
                member_shelfmark=member_shelfmark,
                member_sys_id=shelfmark_to_sys.get(member_shelfmark.upper(), ''),
                sources=join.get('sources', []),
                join_id=join.get('id'),
                is_mine=is_mine,
                on_reanchor=on_reanchor,
                on_remove_join=on_remove_join,
                on_compare=on_compare,
                on_add_to_puzzle=on_add_to_puzzle,
                thumbnail=thumbnail,
            )
            shown.add(member_shelfmark.upper())
        if not shown:
            ui.label(tr('No joins are recorded for this fragment.')).classes('jl-none').mark('joins-none-known')
        if on_add_join is not None:
            ui.button(tr('Add a join'), icon='add_link', on_click=on_add_join).props(
                'flat dense no-caps').classes('jl-link self-start').mark('joins-add-join').tooltip(
                tr('Record a fragment that belongs with this one'))
    return len(shown)


def _render_member_row(
    member_shelfmark: str,
    member_sys_id: str,
    sources: list[str],
    on_reanchor: Callable[[str, str], None],
    join_id: int | None = None,
    is_mine: bool = False,
    on_remove_join: Callable[[int], None] | None = None,
    on_compare: Callable[[str, str], None] | None = None,
    on_add_to_puzzle: Callable[[str], None] | None = None,
    thumbnail: Callable[[str, str], str | None] | None = None,
) -> None:
    """One known join: its image, its shelfmark with who recorded it, and what to do with it.

    When ``is_mine`` is True AND ``on_remove_join`` is provided,
    renders a trailing ``link_off`` icon button for self-service removal.
    For other users' joins the remove button is absent (not rendered, not hidden).

    A member whose shelfmark could not be mapped to a sys_id has ``member_sys_id=''``:
    no image, Compare, pin or puzzle for it (pinning an empty sys_id would corrupt the
    stored anchor); opening it in Browse goes by its shelfmark.
    """
    url = thumbnail(member_sys_id, member_shelfmark) if (thumbnail and member_sys_id) else None

    def _compare() -> None:
        on_compare(member_sys_id, member_shelfmark)

    can_compare = bool(on_compare is not None and member_sys_id)
    with ui.element('div').classes('jl-join').mark('joins-known-join'):
        if url:
            image = ui.element('img').classes('jl-join-image').props(
                f'src="{url}" alt="" loading=lazy draggable=false')
            if can_compare:
                image.classes('is-clickable').on('click', _compare)
        with ui.element('div').classes('jl-join-body'):
            with ui.element('div').classes('jl-join-names'):
                ui.label(member_shelfmark).classes('jl-join-shelfmark').props(f'dir=ltr {VERBATIM_PROPS}')
                for src in sources:
                    label, color = badge_for_source(src)
                    # color=None: no Quasar bg-primary, whose !important would cover the ground
                    ui.badge(label, color=None).classes('gs-joins-source').style(f'background: {color};')
            with ui.element('div').classes('jl-actions'):
                if can_compare:
                    ui.button(tr('Compare'), icon='compare_arrows', on_click=_compare).props(
                        'outline dense no-caps').classes('jl-compare').tooltip(
                        tr('Compare side by side with your fragment'))
                # Open in Browse: a real link to a new tab, so the Lab is never replaced
                # and Ctrl/middle-click work too (it used to navigate this tab).
                with ui.link(target=member_browse_url(member_shelfmark), new_tab=True).classes('no-underline'):
                    _icon('menu_book', 'View in Browse')
                if member_sys_id:
                    _icon('push_pin', 'Work from this fragment instead',
                          lambda: on_reanchor(member_sys_id, member_shelfmark))
                    if on_add_to_puzzle is not None:
                        _icon('extension', 'Open both in the Fragment Puzzle',
                              lambda: on_add_to_puzzle(member_sys_id))
                # Remove affordance — only on the user's OWN joins
                if is_mine and on_remove_join is not None and join_id is not None:
                    _icon('link_off', 'Remove this join (only your own joins can be removed)',
                          lambda: on_remove_join(join_id)).props('color=negative')


def _icon(icon: str, label: str, on_click: Callable | None = None):
    return ui.button(icon=icon, on_click=on_click, color=None).props(
        f'flat dense round aria-label="{tr(label)}"').classes('jl-icon').tooltip(tr(label))
