# -*- coding: utf-8 -*-
"""Browse by Identification: which manuscripts are selected, and in which list each was.

``Chosen`` holds ids alone, under the name of the list they were selected in ("Domain: Letters"): a whole
domain may be selected, and what an action needs to know of a manuscript is read when it is done.
A tab keeps its selection on the server (``keep``, ``kept_for``), so that Browse, another list or a reload
do not lose it, and the search page takes it from there (``narrow_search``: "Search in them").
"""
from __future__ import annotations

import html
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from itertools import islice
from typing import Callable, Iterable, Iterator, Optional

from nicegui import ui

from web.safe_storage import get_persisted_session_uuid
from web.translations import tr
from web.verbatim import ATTR as VERBATIM_ATTR

#: The most that are selected together: any one domain, whole.
MAX_CHOSEN = 60_000
#: Of each list, how many shelfmarks the panel names.
NAMES_SHOWN = 60
#: What is kept in all: tabs, ids, and for how long after the last change.
MAX_KEPT, MAX_KEPT_IDS, KEEP_SECONDS = 300, 600_000, 6 * 60 * 60


class Chosen:
    """The ids selected, list by list, each once: in the list it was first selected in."""

    def __init__(self):
        self.code = secrets.token_urlsafe(9)
        self.lists: dict[str, dict[str, None]] = {}     # a list's name -> its ids
        self.short: dict[str, str] = {}                 # a list's name -> a few words for it
        self._list_of: dict[str, str] = {}
        self._whole, self._missing = '', set()          # the list selected whole, and what was unselected since

    def __contains__(self, sys_id: str) -> bool:
        return sys_id in self._list_of

    def __len__(self) -> int:
        return len(self._list_of)

    def __iter__(self) -> Iterator[str]:
        for ids in self.lists.values():
            yield from ids

    def add(self, ids: Iterable[str], name: str, short: str = '', *, whole: str = '') -> None:
        """Select *ids* in the list *name*; ``whole``: they are all of it, and this is its address."""
        new = [sid for sid in dict.fromkeys(ids) if sid not in self._list_of]
        if new:
            self.lists.setdefault(name, {}).update(dict.fromkeys(new))
            self.short[name] = short or name
            self._list_of.update(dict.fromkeys(new, name))
        self._missing.difference_update(new)
        if whole:
            self._whole, self._missing = whole, set()

    def drop(self, ids: Iterable[str]) -> None:
        for sid in list(ids):
            name = self._list_of.pop(sid, None)
            if name is None:
                continue
            self.lists[name].pop(sid, None)
            if not self.lists[name]:
                del self.lists[name], self.short[name]
            if self._whole:
                self._missing.add(sid)

    def drop_list(self, name: str) -> None:
        self.drop(self.lists.get(name, ()))

    def clear(self) -> None:
        self.lists.clear()
        self.short.clear()
        self._list_of.clear()
        self._whole, self._missing = '', set()

    def is_whole(self, address: str) -> bool:
        """Whether every manuscript of the list at *address* is selected, having been so together."""
        return bool(address) and self._whole == address and not self._missing

    def name(self) -> str:
        """A few words for all of it: "Letters, CUL + Polemics"."""
        shorts = list(dict.fromkeys(self.short.values()))
        return ' + '.join(shorts[:3]) + (' + …' if len(shorts) > 3 else '')


# ── Kept for the tab ────────────────────────────────────────────────

_kept: 'OrderedDict[str, tuple]' = OrderedDict()        # tab -> (its browser, Chosen, when)
_lock = threading.Lock()


def keep(tab: Optional[str], owner: Optional[str], chosen: Chosen) -> None:
    """Keep the tab's selection; an empty one is forgotten."""
    if not tab or not owner:
        return
    now = time.monotonic()
    with _lock:
        _kept.pop(tab, None)
        if len(chosen):
            _kept[tab] = (owner, chosen, now)
        while _kept and (len(_kept) > MAX_KEPT or now - next(iter(_kept.values()))[2] > KEEP_SECONDS
                         or (len(_kept) > 1 and sum(len(kept[1]) for kept in _kept.values()) > MAX_KEPT_IDS)):
            _kept.popitem(last=False)


def kept_for(tab: Optional[str], owner: Optional[str]) -> Optional[Chosen]:
    with _lock:
        kept = _kept.get(tab or '')
    return kept[1] if kept and owner and kept[0] == owner else None


def narrow_search(search_state, code: Optional[str]) -> None:
    """The search page opened from "Search in them": its searches find only in the selection *code*
    of this browser, in the strip that says so (Visual Similarity's) until it is taken away."""
    if not code:
        return
    owner = get_persisted_session_uuid()
    with _lock:
        found = next((kept[1] for kept in _kept.values() if kept[1].code == code and kept[0] == owner), None)
    if found is None:
        ui.notify(tr('This selection is no longer kept. Select the shelfmarks again.'), type='warning')
        return
    search_state.vs_restrict_sys_ids = set(found)
    search_state.vs_restrict_label = tr('Searching only in the shelfmarks you selected')


# ── What is done with it ────────────────────────────────────────────

@dataclass(frozen=True)
class Action:
    """Something to do with the selection, while it holds at least ``least`` manuscripts and at most
    ``most``. ``short``: its words in the bar; ``one``: its words for a single manuscript, where they
    differ; ``phone``: a phone's bar has it, not the menu there."""
    name: str
    words: str
    short: str
    icon: str
    act: Callable
    least: int = 1
    most: int = 0
    phone: bool = False
    one: str = ''

    def fits(self, n: int) -> bool:
        return n >= self.least and (not self.most or n <= self.most)

    def say(self, button: ui.button, n: int, words: str) -> None:
        """*button* for *n* manuscripts: there or not, and in which words."""
        button.set_visibility(self.fits(n))
        if self.one:
            button.set_text(tr(self.one if n == 1 else words))
            button.props(f'title="{tr(self.one if n == 1 else self.words)}" '
                         f'aria-label="{tr(self.one if n == 1 else self.words)}"')


def action_button(action: Action, words: str, act: Optional[Callable] = None) -> ui.button:
    return ui.button(tr(words), icon=action.icon, on_click=act or action.act, color=None).props(
        f'flat dense no-caps title="{tr(action.words)}" aria-label="{tr(action.words)}"').classes('cat-sel-act')


# ── The panel ───────────────────────────────────────────────────────

#: A press in the panel: a shelfmark's name, its cross, or a list's.
_PRESS_JS = '''(e) => {
  const b = e.target.closest('button[data-act]');
  if (b) emit({act: b.dataset.act, value: b.dataset.value});
}'''


def names_shown(chosen: Chosen) -> list:
    """The ones the panel names."""
    return [sid for ids in chosen.lists.values() for sid in islice(ids, NAMES_SHOWN)]


def panel_html(chosen: Chosen, shelfmark_of: Callable, titles: dict) -> str:
    """Each list by its name, with how many were selected in it and which, a line for each: its shelfmark,
    what it is (``titles``, as far as they are known) and the cross that unselects it."""
    parts = []
    for at, (name, ids) in enumerate(chosen.lists.items()):
        ones = []
        for sid in islice(ids, NAMES_SHOWN):
            shelfmark, value = html.escape(shelfmark_of(sid) or sid), html.escape(sid, quote=True)
            out = html.escape(tr('Unselect {}').format(shelfmark_of(sid) or sid), quote=True)
            title = html.escape(titles.get(sid) or '', quote=True)
            ones.append(f'<span class="cat-one"><button type="button" data-act="open" data-value="{value}" title="{title}">'
                        f'<bdi dir="ltr" {VERBATIM_ATTR}>{shelfmark}</bdi><span dir="auto">{title}</span></button>'
                        f'<button type="button" class="cat-one-out" data-act="drop" data-value="{value}" title="{out}" '
                        f'aria-label="{out}">✕</button></span>')
        if len(ids) > NAMES_SHOWN:
            ones.append(f'<span class="cat-one-more">{html.escape(tr("and {n} more").format(n=f"{len(ids) - NAMES_SHOWN:,}"))}</span>')
        parts.append(f'<section><div class="cat-of"><b>{html.escape(name)}</b><span>{len(ids):,}</span>'
                     f'<button type="button" data-act="drop-list" data-value="{at}">{html.escape(tr("Unselect these"))}</button>'
                     f'</div><div class="cat-ones">{"".join(ones)}</div></section>')
    return ''.join(parts)


class ChosenButton:
    """"12 selected": opens the panel of what is selected, and where; ``actions``, a list of the
    selection bar's, are over it where the bar itself is not in sight."""

    def __init__(self, chosen: Callable, *, shelfmark_of: Callable, titles: dict, read_titles: Callable,
                 on_drop: Callable, on_open: Callable, actions=()):
        """``chosen()``: the Chosen of now; ``titles``: what is known of what each is, which
        ``read_titles(ids)`` adds to (awaited); ``on_drop(ids)``, None for all; ``on_open(sys_id)``: show that one."""
        self._chosen, self._shelfmark_of, self._on_drop, self._on_open = chosen, shelfmark_of, on_drop, on_open
        self._titles, self._read_titles = titles, read_titles
        self._fitted = []
        with ui.button(color=None).props('flat dense no-caps icon-right=expand_more').classes('cat-chosen').mark(
                'catalog-chosen') as self.button:
            with ui.menu().props('max-height=70vh').classes('cat-chosen-panel') as self.menu:
                if actions:
                    with ui.element('div').classes('cat-chosen-acts'):
                        for action in actions:
                            self._fitted.append((action, action_button(action, action.words, self._closing(action.act))))
                with ui.element('div').classes('cat-chosen-head'):
                    ui.label(tr('The shelfmarks you selected'))
                    ui.button(tr('Clear the selection'), icon='close', on_click=self._clear, color=None).props(
                        'flat dense no-caps').mark('catalog-chosen-clear-all')
                self.box = ui.html('', sanitize=False).classes('cat-chosen-lists').mark('catalog-chosen-lists')
                self.box.on('click', self._pressed, js_handler=_PRESS_JS)
            self.menu.on_value_change(lambda e: self._opened() if e.value else None)

    def show(self) -> None:
        """Say how many; the panel follows while it is open."""
        n = len(self._chosen())
        self.button.set_text(tr('{n} selected').format(n=f'{n:,}'))
        self.button.set_visibility(n > 0)
        for action, button in self._fitted:
            action.say(button, n, action.words)
        if self.menu.value:
            self._draw() if n else self.menu.close()

    def _draw(self) -> None:
        self.box.set_content(panel_html(self._chosen(), self._shelfmark_of, self._titles))

    async def _opened(self) -> None:
        """What is selected, at once; what each is, when it is read."""
        self._draw()
        unknown = [sid for sid in names_shown(self._chosen()) if sid not in self._titles]
        if unknown:
            await self._read_titles(unknown)
            if not self.box.is_deleted and self.menu.value:
                self._draw()

    def _closing(self, act: Callable) -> Callable:
        def do():
            self.menu.close()
            return act()
        return do

    def _clear(self) -> None:
        self.menu.close()
        self._on_drop(None)

    def _pressed(self, event):
        args = event.args if isinstance(event.args, dict) else {}
        act, value, chosen = args.get('act'), str(args.get('value') or ''), self._chosen()
        if act == 'drop':
            return self._on_drop([value])
        if act == 'drop-list' and value.isdigit() and int(value) < len(chosen.lists):
            return self._on_drop(list(list(chosen.lists.values())[int(value)]))
        if act == 'open' and value in chosen:
            self.menu.close()
            return self._on_open(value)
        return None
