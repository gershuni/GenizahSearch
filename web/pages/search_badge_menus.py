# -*- coding: utf-8 -*-
"""The coloured badges of a search result (library, PGP, scholarly transcription, domain,
Printed): each is a button that opens a small menu -- show only these results, hide them, and,
where Browse by Identification can list the same manuscripts, open it there.

They were plain labels inside the card's clickable area, so a click on one opened or closed the
card. ``web/pages/search_results.py`` draws the badges with the functions here; the filters
themselves stay the page's own (``web/pages/search.py``), reached through the ``BadgeFilters`` it
puts on its ``SearchPageRefs``.

A menu is built when it is opened, not with the card: a page holds up to 50 cards with several
badges each, and what a menu offers depends on the filters in force at that moment.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set
from urllib.parse import quote

from nicegui import run, ui
from nicegui.elements.mixins.text_element import TextElement

from web.pages.search_state import domain_display_name
from web.translations import tr

# What the domain filter calls a result with no domain at all.
UNCATEGORIZED = 'Uncategorized'


# ---------------------------------------------------------------------------
# The domain filter. It keeps the domains to hide (SearchUIState.domain_exclusions), and a result
# is hidden when every domain it has is among them; so "only this domain" is every other domain
# there is, and results without a domain, hidden.
# ---------------------------------------------------------------------------

def _domains_under(hierarchy: Optional[dict]) -> Dict[str, Set[str]]:
    """Each domain of ``FjmsService.get_domain_hierarchy()``, named as the results name it, with
    the domains under it."""
    from shared.fjms_service import qualify_domain_name
    under: Dict[str, Set[str]] = {}
    for parent, info in (hierarchy or {}).items():
        below = under.setdefault(parent, set())
        for child in info.get('children', []):
            name = qualify_domain_name(child['domain'], parent)
            grandchildren = {qualify_domain_name(sub['domain'], child['domain'])
                             for sub in child.get('children', [])}
            below |= {name} | grandchildren
            under.setdefault(name, set()).update(grandchildren)
            for sub in grandchildren:
                under.setdefault(sub, set())
    return under


async def load_domain_tree(state) -> None:
    """The tree of domains, where the page has none yet: a search reads it, a list restored with
    the page does not."""
    if state.domain_hierarchy:
        return

    def read():
        from shared.fjms_service import get_fjms_service
        fjms = get_fjms_service(thread_safe=True)
        return fjms.get_domain_hierarchy() if fjms.is_available() else {}
    state.domain_hierarchy = await run.io_bound(read) or {}


def _domains_of_results(state) -> Set[str]:
    return {name for names in state.all_result_domains.values() for name in names}


def only_domain(state, name: str) -> Set[str]:
    """The domains to hide so that only results of *name*, or of a domain under it, show."""
    under = _domains_under(state.domain_hierarchy)
    return (set(under) | _domains_of_results(state) | {UNCATEGORIZED}) - {name} - under.get(name, set())


def without_domain(state, name: str) -> Set[str]:
    """The domains to hide once *name*, and the domains under it, are hidden too."""
    return set(state.domain_exclusions) | {name} | _domains_under(state.domain_hierarchy).get(name, set())


def shown_domain(state) -> Optional[str]:
    """The one domain the filter lets through (``only_domain``), or None."""
    hidden = state.domain_exclusions
    if UNCATEGORIZED not in hidden:
        return None
    under = _domains_under(state.domain_hierarchy)
    in_results = _domains_of_results(state)
    for known in (set(under) | in_results, in_results):
        kept = known - hidden
        for name in sorted(kept):
            if kept <= {name} | under.get(name, set()):
                return name
    return None


def domain_filter_text(state) -> str:
    """What the domain filter does now, for its button and the count line."""
    name = shown_domain(state)
    if name:
        return tr('{domain} only').format(domain=domain_display_name(state, name))
    return f"{len(state.domain_exclusions)} {tr('domains excluded')}"


def split_by_domains(state, rows) -> tuple:
    """*rows* as the domain filter leaves them, and those it hides, each with its reason."""
    hidden_domains = state.domain_exclusions
    if not hidden_domains:
        return rows, []
    kept, hidden = [], []
    for row in rows:
        sys_id = row.get('display', {}).get('id')
        names = state.all_result_domains.get(sys_id, []) if sys_id else []
        if not names:
            if UNCATEGORIZED in hidden_domains:
                hidden.append({'result': row, 'reason': tr('Uncategorized')})
            else:
                kept.append(row)
        elif all(name in hidden_domains for name in names):
            hidden.append({'result': row,
                           'reason': ', '.join(domain_display_name(state, name) for name in names)})
        else:
            kept.append(row)
    return kept, hidden


# ---------------------------------------------------------------------------
# What a badge's menu offers
# ---------------------------------------------------------------------------

@dataclass
class BadgeFilters:
    """The search page's own setters: each keeps the choice, updates the filter's button and
    renders the list again."""
    printed: Callable[[str], Awaitable[None]]
    pgp: Callable[[str], Awaitable[None]]
    scholarly: Callable[[str], Awaitable[None]]
    library: Callable[[str, List[str]], Awaitable[None]]   # (mode, codes)
    domains: Callable[[Set[str]], Awaitable[None]]         # the domains to hide


@dataclass
class Entry:
    icon: str
    text: str
    choose: Callable[[], Awaitable[None]]
    toast: str = ''


def _clear(choose) -> Entry:
    return Entry('filter_alt_off', tr('Clear this filter'), choose)


def _three_way(mode: str, only: str, hide: str, set_filter, only_text: str, hide_text: str) -> List[Entry]:
    """Printed, PGP and scholarly: the filter shows all, only these, or all but these."""
    if mode == only:
        return [_clear(lambda: set_filter('all'))]
    return [Entry('filter_alt', only_text, lambda: set_filter(only)),
            Entry('visibility_off', hide_text, lambda: set_filter(hide))]


def library_entries(state, filters: BadgeFilters, code: str) -> List[Entry]:
    mode, codes = state.library_mode, list(state.library_filter or [])
    clear = _clear(lambda: filters.library('hide', []))
    if mode == 'show_only' and set(codes) == {code}:
        return [clear]
    # Among the libraries shown, hiding one takes it off that list.
    after_hiding = (mode, [c for c in codes if c != code]) if mode == 'show_only' and codes else (
        'hide', codes + [code])
    entries = [Entry('filter_alt', tr('Show only this library'), lambda: filters.library('show_only', [code])),
               Entry('visibility_off', tr('Hide this library'), lambda: filters.library(*after_hiding))]
    return entries + [clear] if codes else entries


def domain_entries(state, filters: BadgeFilters, name: str, sys_id: str) -> List[Entry]:
    clear = _clear(lambda: filters.domains(set()))
    if shown_domain(state) == name:
        return [clear]
    entries = [Entry('filter_alt', tr('Show only this domain'), lambda: filters.domains(only_domain(state, name)))]
    if name not in state.domain_exclusions:
        hidden = without_domain(state, name)
        stays = not all(d in hidden for d in state.all_result_domains.get(sys_id, []))
        entries.append(Entry(
            'visibility_off', tr('Hide this domain'), lambda: filters.domains(hidden),
            toast=tr('Results that also have another domain stay in the list.') if stays else ''))
    return entries + [clear] if state.domain_exclusions else entries


def printed_entries(state, filters: BadgeFilters) -> List[Entry]:
    return _three_way(state.printed_filter, 'only_printed', 'hide_printed', filters.printed,
                      tr('Show only printed'), tr('Hide printed'))


def pgp_entries(state, filters: BadgeFilters) -> List[Entry]:
    return _three_way(state.pgp_filter, 'only_pgp', 'hide_pgp', filters.pgp,
                      tr('Show only PGP results'), tr('Hide PGP results'))


def scholarly_entries(state, filters: BadgeFilters, uid: Optional[str]) -> List[Entry]:
    """The filter asks whether the result's PAGE has a scholarly transcription; the icon marks
    the manuscript. So a result whose own page has none is not offered the filter: "only" would
    hide that very result. (Its menu says so: ``page_without_transcription``.) Nor is one
    before every page is checked, as the filter's own button is hidden then."""
    if not state.scholarly_checked or uid not in state.scholarly_page_uids:
        return []
    return _three_way(state.scholarly_filter, 'only_scholarly', 'hide_scholarly', filters.scholarly,
                      tr('Only with a scholarly transcription'), tr('Without a scholarly transcription'))


def page_without_transcription(state, uid: Optional[str]) -> bool:
    return bool(state.scholarly_checked and uid not in state.scholarly_page_uids)


def catalogue_address(kind: str, value: str = '') -> Optional[str]:
    """Browse by Identification with the badge's manuscripts, or None where it cannot list them:
    it has no filter for printed material, and no address for an "Other" of one parent."""
    from shared.fjms_service import unqualify_domain_name
    if kind == 'library':
        return f'/catalog-browse?library={quote(value, safe="")}'
    if kind == 'domain':
        return None if unqualify_domain_name(value)[1] else f'/catalog-browse?domain={quote(value, safe="")}'
    return {'pgp': '/catalog-browse?pgp=yes', 'scholarly': '/catalog-browse?editions=yes'}.get(kind)


# ---------------------------------------------------------------------------
# The badge and its menu
# ---------------------------------------------------------------------------

class _BadgeMenu:
    """One badge's button and its menu, filled anew each time it opens."""

    def __init__(self, refs, badge: TextElement, fill: Callable[['_BadgeMenu'], None], prepare=None):
        self._refs = refs
        self._prepare = prepare
        self._badge = badge
        self._fill = fill
        self._menu: Optional[ui.menu] = None
        # .stop: the badge is inside the card's clickable area, which opens the card.
        badge.on('click.stop', self.toggle)

    async def toggle(self) -> None:
        if self._prepare is not None:
            await self._prepare()
            if self._badge.is_deleted:
                return  # the list was drawn again meanwhile
        if self._menu is None:
            with self._badge:
                # no-parent-event: only this method opens it; Quasar's own handling of a click
                # and of Enter on the badge would open it and close it again.
                self._menu = ui.menu().classes('result-badge-menu').props(
                    'no-parent-event anchor="bottom start" self="top start" :offset="[0, 4]"')
            self._menu.on_value_change(lambda e: self._badge.props(
                f'aria-expanded={"true" if e.value else "false"}'))
        if self._menu.value:
            self._menu.close()
            return
        self._fill(self)
        self._menu.open()

    def show(self, title: str, entries: List[Entry], address: Optional[str], note: str = '') -> None:
        """The menu's rows: *title*, what the filters offer, and the way to the catalogue."""
        self._menu.clear()
        with self._menu:
            ui.label(title).classes('result-badge-menu-title')
            if note:
                ui.label(note).classes('result-badge-menu-note')
            for entry in entries:
                self._item(entry.icon, entry.text, lambda e=entry: self._choose(e))
            if address:
                if entries:
                    ui.separator()
                self._item('open_in_new', tr('Open in Browse by Identification')).props(
                    f'href="{address}" target=_blank rel=noopener')

    def show_domains(self, title: str, names: List[str], label: Callable[[str], str],
                     pick: Callable[[str], None]) -> None:
        """The manuscript's further domains, each leading to its own menu in the same place."""
        self._menu.clear()
        with self._menu:
            ui.label(title).classes('result-badge-menu-title')
            for name in names:
                with ui.menu_item(on_click=lambda n=name: self._go(pick, n), auto_close=False):
                    ui.item_section(label(name))
                    with ui.item_section().props('side'):
                        ui.icon('chevron_right').classes('result-badge-menu-more')

    def _go(self, pick, name) -> None:
        pick(name)
        # The list was shorter or longer than what replaced it.
        self._menu.run_method('updatePosition')

    @staticmethod
    def _item(icon: str, text: str, on_click=None):
        with ui.menu_item(on_click=on_click) as item:
            with ui.item_section().props('avatar'):
                ui.icon(icon)
            ui.item_section(text)
        return item

    async def _choose(self, entry: Entry) -> None:
        # The filter renders the list again, which deletes this badge: from here on the page's
        # own slot is the current one.
        with self._refs.page_client:
            if entry.toast:
                ui.notify(entry.toast, type='info')
            await entry.choose()
            # From a card far down, the shorter list would show its end, or nothing of itself.
            from web.pages.search_results import SCROLL_TO_LIST_JS
            ui.run_javascript(SCROLL_TO_LIST_JS)


def _filters(state, refs) -> Optional[BadgeFilters]:
    """The page's filters, or None while a search still runs: its first rows are not a list to
    filter yet."""
    return None if state.is_running else getattr(refs, 'badge_filters', None)


def _badge(refs, kind: str, text: str, fill, *, name: str = '', prepare=None) -> TextElement:
    """The button. *name*: what a hover says, where the text is short for it. *prepare*: awaited
    before the menu opens."""
    badge = TextElement(tag='button', text=text).classes(f'result-badge result-badge-{kind} shrink-0')
    badge.props('type=button aria-haspopup=menu aria-expanded=false')
    if name:
        badge._props['title'] = name  # as it is: props() would read a quote inside it as its end
    _BadgeMenu(refs, badge, fill, prepare)
    return badge


def library_badge(state, refs, code: str, full_name: str) -> None:
    def fill(menu):
        filters = _filters(state, refs)
        menu.show(full_name, library_entries(state, filters, code) if filters else [],
                  catalogue_address('library', code))
    _badge(refs, 'library', code, fill, name=full_name)


def pgp_badge(state, refs) -> None:
    def fill(menu):
        filters = _filters(state, refs)
        menu.show(tr('Princeton Geniza Project (PGP)'), pgp_entries(state, filters) if filters else [],
                  catalogue_address('pgp'))
    _badge(refs, 'pgp', 'PGP', fill, name=tr('Has PGP info'))


def scholarly_badge(state, refs, uid: Optional[str]) -> None:
    says = tr('scholarly transcription/translation available')

    def fill(menu):
        filters = _filters(state, refs)
        menu.show(tr('Scholarly transcription'), scholarly_entries(state, filters, uid) if filters else [],
                  catalogue_address('scholarly'),
                  note=tr('Not on this page: on another page of the manuscript, or a translation')
                  if page_without_transcription(state, uid) else '')
    badge = _badge(refs, 'scholarly', '', fill, name=says)
    badge._props['aria-label'] = says
    with badge:
        ui.icon('description').props('aria-hidden=true')


def printed_badge(state, refs, text: str) -> None:
    def fill(menu):
        filters = _filters(state, refs)
        menu.show(text, printed_entries(state, filters) if filters else [], catalogue_address('printed'))
    _badge(refs, 'printed', text, fill)


def domain_badges(state, refs, names: List[str], label: Callable[[str], str], sys_id: str) -> None:
    """The first of the manuscript's domains, and "+2" for the others."""
    async def prepare():
        await load_domain_tree(state)

    def show(menu, name):
        filters = _filters(state, refs)
        menu.show(label(name), domain_entries(state, filters, name, sys_id) if filters else [],
                  catalogue_address('domain', name))

    if len(names) == 1:
        _badge(refs, 'domain', label(names[0]), lambda menu: show(menu, names[0]), prepare=prepare)
        return
    others = names[1:]
    with ui.row().classes('items-center gap-0 result-badge-pair'):
        _badge(refs, 'domain', label(names[0]), lambda menu: show(menu, names[0]), prepare=prepare)
        _badge(refs, 'domain-more', f'+{len(others)}',
               lambda menu: menu.show_domains(tr('More domains'), others, label, lambda name: show(menu, name)),
               name=', '.join(label(name) for name in names), prepare=prepare)


__all__: List[Any] = [
    'BadgeFilters', 'Entry', 'UNCATEGORIZED', 'catalogue_address', 'domain_badges', 'domain_entries',
    'domain_filter_text', 'library_badge', 'library_entries', 'load_domain_tree', 'only_domain',
    'page_without_transcription',
    'pgp_badge', 'pgp_entries', 'printed_badge', 'printed_entries', 'scholarly_badge', 'scholarly_entries',
    'shown_domain', 'split_by_domains', 'without_domain',
]
