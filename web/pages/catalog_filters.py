# -*- coding: utf-8 -*-
"""Browse by Identification: the words of its filters, their chips, the domain tree and the line over
the list. ``web/pages/catalog_browse.py`` keeps the filters and lists the manuscripts.

The arrangement is the desktop's (``desktop/catalog_browse.py``), with its words:

* the **card** over the list narrows any list: the words of the catalogue's description, the library,
  PGP, the scholarly transcription, the manuscript features. Each says what it is set to. Under them,
  only while something is on, a chip for each thing that is (``draw_chips``);
* the **column** is what a manuscript is: its domain (``DomainTree``), author and work;
* the **line** over the list (``ResultsLine``): how many there are, which are shown and the way to the
  next, the views (``web/pages/catalog_rows.py``), and what is done with all of them.

On a phone the card and the column open from the line's Filters button (common.css, "Browse by
Identification").
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from nicegui import ui

from shared.browse_map_utils import get_library_display
from shared.fjms_service import qualify_domain_name
from shared.title_filter import ALL_WORDS, ANY_WORD, MODE_LABELS, PHRASE, title_terms
from web.tool_icons import tool_icon
from web.translations import get_language, tr

#: How the words of the catalogue's description are read. Exact phrase is first, and the default.
WITHOUT = 'not'
TEXT_MODES = {**MODE_LABELS, WITHOUT: 'Without the words'}
#: The states of a filter by what a manuscript has, as its button and its chip say them.
PGP_STATES = {'all': 'PGP: all', 'has_pgp': 'PGP: with a record', 'no_pgp': 'PGP: without a record'}
EDITION_STATES = {'all': 'Scholarly transcription: all', 'has_edition': 'Scholarly transcription: with one',
                  'no_edition': 'Scholarly transcription: without one'}
#: The letters a chip shows of a word or a name (its tooltip has it whole), the libraries it names.
CHIP_LETTERS, CHIP_LIBRARIES = 32, 3
#: What keeps the numbers of a range in order inside a Hebrew line.
LTR, ANY_WAY, END = '\u2066', '\u2068', '\u2069'


# ── The description's words ─────────────────────────────────────────

def add_words(text: str, mode: str, words: dict, phrases: list) -> bool:
    """Take the box's *text* into *words* (``{'all': [...], 'any': [...], 'not': [...]}``), read as
    the list beside it says and as the title filters read theirs (``shared/title_filter.py``): one
    phrase as typed, else each word, or what stands between commas where there are any. False when
    there is nothing in it.

    A phrase must be there like a word of All words, so it is kept with them; *phrases* is which of
    them the chips and the address call a phrase."""
    terms = title_terms(text, PHRASE if mode == PHRASE else ALL_WORDS)
    if not terms:
        return False
    target = words['all' if mode == PHRASE else mode]
    for term in terms:
        if term not in target:
            target.append(term)
        if mode == PHRASE and term not in phrases:
            phrases.append(term)
        elif mode == ALL_WORDS and term in phrases:
            phrases.remove(term)
    return True


# ── The libraries ───────────────────────────────────────────────────

def library_words(codes, mode: str) -> str:
    """What the library button says: "Library: all", "Library: 2 left out", "Library: only 3"."""
    if not codes:
        return tr('Library: all')
    return tr('Library: only {}' if mode == 'show_only' else 'Library: {} left out').format(len(codes))


# ── The chips ───────────────────────────────────────────────────────

@dataclass(frozen=True)
class Chip:
    """A filter that is on: what its chip says, what takes it away, the whole of what it says where
    the chip shortens it, whether it leaves manuscripts out, and what names it alone ("Letters",
    where the chip says "Domain: Letters")."""
    text: str
    remove: Callable
    whole: str = ''
    out: bool = False
    value: str = ''


def named_chip(name: str, value: str, remove: Callable, out: bool = False) -> Chip:
    """"Domain: Documentary", a long value shortened."""
    value = str(value)
    if len(value) <= CHIP_LETTERS:
        return Chip(f'{name}: {value}', remove, out=out, value=value)
    short = f'{value[:CHIP_LETTERS - 1].rstrip()}…'
    return Chip(f'{name}: {short}', remove, whole=f'{name}: {value}', out=out, value=short)


def word_chips(words: dict, phrases, remove: Callable) -> list:
    """A chip for each word of the description; ``remove(list, word)`` takes one away."""
    found = []
    for kept_in in ('all', 'any', WITHOUT):
        for term in words[kept_in]:
            mode = {'all': PHRASE if term in phrases else ALL_WORDS, 'any': ANY_WORD}.get(kept_in, WITHOUT)
            found.append(named_chip(tr(TEXT_MODES[mode]), term,
                                    lambda k=kept_in, t=term: remove(k, t), out=kept_in == WITHOUT))
    return found


def library_chip(codes, mode: str, remove: Callable) -> Chip:
    """The libraries by name while they are few, else how many."""
    names, out = f"{tr('Library:')} {', '.join(codes)}", mode != 'show_only'
    if len(codes) <= CHIP_LIBRARIES:
        return Chip(names, remove, out=out, value=', '.join(codes))
    return Chip(library_words(codes, mode), remove, whole=names, out=out)


def state_chip(states: dict, value: str, remove: Callable) -> Chip:
    """The chip of a PGP or a transcription filter that is on."""
    return Chip(tr(states[value]), remove, out=value.startswith('no_'))


def list_name(chips: list) -> str:
    """What a list is of, in a few words: "Letters · CUL"."""
    return ' · '.join(chip.value if chip.value and not chip.out else chip.text for chip in chips[:3]) + (
        ' …' if len(chips) > 3 else '')


def list_title(domain: str, author: str, work: str, words: dict, libraries, library_mode: str, others=()) -> str:
    """What a list is of, whole, each filter by its name: "Domain: Letters, Library: Bodleian Library".
    ``others``: what the rest of the chips say."""
    leaves_out, parts = library_mode != 'show_only', []

    def named(name: str, values, between: str = ', '):
        if values:
            parts.append(f'{tr(name)}: {between.join(f"{ANY_WAY}{value}{END}" for value in values)}')
    named('Domain', [domain] if domain else ())
    named('Author', [author] if author else ())
    named('Work / Title', [work] if work else ())
    if len(libraries) > CHIP_LIBRARIES:
        parts.append(library_words(libraries, library_mode))
    else:
        named('Without the library' if leaves_out else 'Library',
              [get_library_display(code, short=False, lang=get_language()) for code in libraries])
    named('Text filter', words['all'], ' + ')
    named('Any of the words', words['any'])
    named('Without the words', words[WITHOUT])
    return ', '.join([*parts, *others]) or tr('All the shelfmarks')


def draw_chips(row: ui.element, chips: list, clear_all: Callable) -> None:
    """The chips in *row*, one button each, and after them the way to clear them all; nothing at all
    while no filter is on."""
    row.clear()
    row.set_visibility(bool(chips))
    if not chips:
        return
    with row:
        for chip in chips:
            button = ui.button(chip.text, on_click=chip.remove, color=None).props('flat dense no-caps icon-right=close').classes(
                'cat-chip' + (' is-out' if chip.out else '')).mark('catalog-chip')
            button.props['aria-label'] = f"{tr('Remove filter')}: {chip.whole or chip.text}"
            if chip.whole:
                button.tooltip(chip.whole)
        ui.button(tr('Clear the filters'), icon='close', on_click=clear_all, color=None).props(
            'flat dense no-caps').classes('cat-clear').mark('catalog-clear-filters')


# ── The domains ─────────────────────────────────────────────────────

#: A moment after the rows above it have opened.
_CHOSEN_IN_VIEW_JS = '''setTimeout(() => {
    const row = document.querySelector('.cat-tree .q-tree__node--selected'), box = row && row.closest('.cat-tree-box');
    if (!box) return;
    const at = row.getBoundingClientRect(), seen = box.getBoundingClientRect();
    if (at.top < seen.top || at.bottom > seen.bottom) box.scrollTop += at.top - seen.top - box.clientHeight / 3;
}, 400)'''

#: The service whose domains were counted without the manuscripts that are not in the corpus, and they.
_COUNTED: dict = {}


def prewarm_domains(fjms, meta_mgr) -> None:
    """Count the domains' manuscripts as the list counts them, the catalogue's few that are not in the
    corpus left out. A third of a second, once at the program's start. Blocking."""
    _COUNTED.update(tree=fjms.get_domain_hierarchy(universe=meta_mgr.corpus_sys_ids), service=fjms)


def domains_now(fjms) -> dict:
    """The tree of the domains; until ``prewarm_domains`` is done, with the whole catalogue counted."""
    return _COUNTED['tree'] if _COUNTED.get('service') is fjms else fjms.get_domain_hierarchy()


class DomainTree:
    """The domains, each with how many manuscripts it lists at the row's end. A row's name chooses it
    (again: takes the choice back) and opens it; the arrow only opens.

    ``on_choose(domain)`` gets the domain's name in the catalogue ("Other", which stands under several,
    with the one it is under: ``qualify_domain_name``), or None."""

    def __init__(self, hierarchy: dict, lang: str, on_choose: Callable, *, rtl: bool):
        self._on_choose = on_choose
        self._domains, self._names = {}, {}      # a row's key -> its domain; a domain -> its shown name
        nodes = [self._node(name, info.get('parent_domain_heb'), info, lang, '') for name, info in hierarchy.items()]
        self.tree = ui.tree(nodes, on_select=self._chosen, on_expand=lambda _e: None).props(
            f'dense no-connectors icon={"chevron_left" if rtl else "chevron_right"}').classes('cat-tree').mark(
            'catalog-domain-tree')
        self.tree.props['aria-label'] = tr('Domain')
        self.tree.add_slot('default-header', '''
            <span class="cat-tree-name" :title="props.node.label">{{ props.node.label }}</span>
            <span class="cat-tree-count">{{ props.node.count }}</span>
        ''')

    def _node(self, domain, heb, info, lang, above) -> dict:
        key = f'{above}/{domain}'
        shown = (heb if lang == 'he' else '') or domain
        over = self._domains.get(above)
        self._domains[key] = asked = qualify_domain_name(domain, over)
        self._names.setdefault(domain, shown)
        self._names.setdefault(asked, f'{shown} ({self._names.get(over)})')
        node = {'id': key, 'label': shown, 'count': f"{info.get('count', 0):,}"}
        children = [self._node(c['domain'], c.get('domain_heb'), c, lang, key) for c in info.get('children', [])]
        if children:
            node['children'] = children
        return node

    def name(self, domain) -> str:
        """The domain's name in the page's language."""
        return self._names.get(domain, domain)

    def _chosen(self, event):
        if event.value is None:
            return self._on_choose(None)
        self.tree.expand([event.value])
        return self._on_choose(self._domains.get(event.value))

    def show(self, domain) -> None:
        """Mark *domain* as the one chosen, open down to it; None marks none. Calls nothing."""
        marked = self.tree.props.get('selected')
        if (self._domains.get(marked) if marked else None) == domain:
            return
        key = next((k for k, d in self._domains.items() if d == domain), None) if domain else None
        self.tree.select(key)
        if key:
            above = key.rpartition('/')[0]
            self.tree.expand([k for k in self._domains if above == k or above.startswith(k + '/')])
            self.bring_into_view()

    def bring_into_view(self) -> None:
        """Scroll the tree's own box, never the page, to the domain chosen."""
        self.tree.client.run_javascript(_CHOSEN_IN_VIEW_JS)


#: The filters stay over the list as it scrolls; what stays under them has to know their height.
CARD_JS = '''(() => {
  const card = document.querySelector('.cat-card'), page = card && card.closest('.cat-page'); if (!page) return;
  new ResizeObserver(() => page.style.setProperty('--cat-card', card.offsetHeight + 'px')).observe(card);
})()'''


# ── The line over the list ──────────────────────────────────────────

class ResultsLine:
    """A box that ticks the whole list, how many there are, which are shown with the arrows to
    the page beside, what ``draw_views`` draws, and what is done with all of them. A phone has Filters
    there, and the views and the two searches in a menu (``menu``)."""

    def __init__(self, *, rtl: bool, on_turn: Callable, on_search: Callable, on_parallels: Callable,
                 on_filters: Callable, on_all: Callable, draw_views: Callable):
        back, on = ('chevron_right', 'chevron_left') if rtl else ('chevron_left', 'chevron_right')
        self.root = ui.element('div').classes('cat-line')
        with self.root:
            self.all = ui.html(f'<input type="checkbox" class="cat-tick-all" aria-label="{tr("Select the whole list")}" '
                               f'title="{tr("Select the whole list")}">', sanitize=False).classes('cat-all').mark('catalog-tick-all')
            self.all.on('change', lambda e: on_all(bool(e.args)), js_handler='(e) => emit(e.target.checked)')
            self.count = ui.label(tr('Loading...')).classes('cat-count').props('role=status').mark('catalog-count')
            with ui.element('div').classes('cat-pages') as self.pages:
                self._back = self._arrow(back, 'Previous page', lambda: on_turn(-1))
                self.shown = ui.label('').classes('cat-shown')
                self._on = self._arrow(on, 'Next page', lambda: on_turn(1))
            self.pages.set_visibility(False)
            draw_views()
            self.spinner = ui.spinner('dots', size='md')          # until the first list is drawn
            ui.element('div').classes('cat-grow')
            self._searches = {}
            for name, words, short, icon, act in (
                    ('search', 'Search in these results', 'Search in these', 'search', on_search),
                    ('parallels', 'Parallel search in these results', 'Parallels', tool_icon('parallels'), on_parallels)):
                with ui.element('div').classes('cat-wide-only'):  # a disabled button has no tooltip of its own
                    tip = ui.tooltip('')
                    button = ui.button(tr(short), icon=icon, on_click=act).props(
                        f'flat dense no-caps aria-label="{tr(words)}"').classes('cat-act').mark(f'catalog-{name}-in-results')
                self._searches[name] = (button, tip, words, icon, act)
            self.filters = ui.button(tr('Filters'), icon='tune', on_click=on_filters).props(
                'outline dense no-caps data-tour-opener=manuscript-features').classes('cat-filters-button cat-phone-only').mark('catalog-filters-button')
            with ui.button(icon='more_vert').props(
                    f'flat round dense data-tour-opener=identification-list aria-label="{tr("More actions")}"').classes(
                    'cat-phone-only'):
                with ui.menu().classes('cat-menu') as self.menu:
                    self._entries = {}
                    for name, (_button, _tip, words, icon, act) in self._searches.items():
                        with ui.menu_item(on_click=act).classes('items-center') as entry:
                            with ui.item_section().props('avatar').classes('cat-menu-icon'):
                                ui.icon(icon, size='20px')
                            with ui.item_section():
                                ui.item_label(tr(words))
                                note = ui.item_label('').props('caption')    # a phone has no tooltips
                        self._entries[name] = (entry, note)

    @staticmethod
    def _arrow(icon, name, act):
        return ui.button(icon=icon, on_click=act).props(f'flat round dense size=sm aria-label="{tr(name)}"').tooltip(tr(name))

    def busy(self, on: bool) -> None:
        self.spinner.set_visibility(on)

    def found(self, first: int, last: int, total: int) -> None:
        """*total* shelfmarks, of which the ones from *first* to *last* are shown."""
        self.all.set_visibility(bool(total))
        if not total:
            self.count.set_text('')
        else:
            self.count.set_text(tr('1 shelfmark') if total == 1 else tr('{} shelfmarks').format(f'{total:,}'))
        self.shown.set_text(f'{LTR}{first:,}–{last:,}{END}')
        self.pages.set_visibility(0 < last - first + 1 < total)
        self._back.set_enabled(first > 1)
        self._on.set_enabled(last < total)

    def allow(self, name: str, allowed: bool, why: str) -> None:
        """Whether the search *name* ('search', 'parallels') can take this list, and what its tooltip
        says of that; with nothing to say it is the button's words, which a narrow line does not show."""
        button, tip, words = self._searches[name][:3]
        button.set_enabled(allowed)
        tip.set_text(why or tr(words))
        entry, note = self._entries[name]
        entry.props(remove='disable') if allowed else entry.props('disable')
        note.set_text(why)
        note.set_visibility(bool(why))

    def filters_on(self, n: int) -> None:
        self.filters.set_text(tr('Filters') + (f' ({n})' if n else ''))
