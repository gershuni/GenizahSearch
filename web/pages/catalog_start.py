# -*- coding: utf-8 -*-
"""Browse by Identification with nothing chosen: where to begin (``shared/catalog_start.py``).

Under the card of filters, which stays where it is:

* what to do here, and the way back to the last list this browser listed. It is for a new visit: in a
  tab that had a list already the page's bare address opens that list again (``RESUME_HEAD``);
* the subjects, each with a piece of a manuscript of its kind (a file of the site's own:
  ``catalog_start.picture_file``) and how many there are, and after them the whole tree of domains and
  the whole list;
* three panels: works and authors, each a box to find one in and a few to press, and the manuscripts
  that are out of the ordinary.

Everything to press is a link to the list it opens, so it opens in a new tab as any link does and the
browser's Back comes back here. The numbers are read once for the process (``numbers_now``), or, when
the reader's own saved filters narrow the page, for those.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
from functools import lru_cache
from typing import Any, Callable, Optional
from urllib.parse import quote

from nicegui import ui

from shared import catalog_start
from shared.catalog_criteria import criteria_to_params
from web.translations import is_rtl, tr

logger = logging.getLogger(__name__)

PATH = '/catalog-browse'
#: The address's word for the whole list: without it, an address with no filter is the start page.
WHOLE_LIST = 'all=1'
#: Where the browser keeps the last list: its address after the path, what it is of, and in which language.
LAST_KEY = 'gs-catalog-last'
#: Where a tab keeps the list it shows: its address after the path.
HERE_KEY = 'gs-catalog-here'
#: Where the site serves the subjects' pictures (web/main.py).
PICTURES_PATH = '/static/subjects'

# ── The numbers ─────────────────────────────────────────────────────

_NUMBERS: dict = {}
_LOCKS: dict = {}       # one for each key, so that two visitors do not count the same list twice


def numbers_now(key: Any) -> Optional[dict]:
    """The numbers for these filters if they are known already, else None."""
    return _NUMBERS.get(key)


def read_numbers(key: Any, service, narrowed: dict, universe) -> dict:
    """The numbers for the filters *narrowed*, kept under *key* when every one of them was read.
    Blocking: a few seconds the first time."""
    with _LOCKS.setdefault(key, threading.Lock()):
        found = _NUMBERS.get(key)
        if found is None:
            found = catalog_start.numbers(service, narrowed, universe=universe)
            if None not in found.values():
                if len(_NUMBERS) > 100:
                    _NUMBERS.clear()
                _NUMBERS[key] = found
        return found


# ── The last list ───────────────────────────────────────────────────

def remember_js(query: str, label: str, lang: str) -> str:
    """The script that keeps a list's address (*query*: ``?domain=…``) and what it is of."""
    value = json.dumps({'query': query, 'label': label, 'lang': lang})
    return f'try {{ localStorage.setItem({json.dumps(LAST_KEY)}, {json.dumps(value)}) }} catch (e) {{}}'


def here_js(query: str) -> str:
    """The script that keeps, for this tab, the address of the list it shows."""
    return f'try {{ sessionStorage.setItem({json.dumps(HERE_KEY)}, {json.dumps(query)}) }} catch (e) {{}}'


#: This tab begins again: the bare address is the start page.
FORGET_JS = f'try {{ sessionStorage.removeItem({json.dumps(HERE_KEY)}) }} catch (e) {{}}'
#: In the start page's head, before anything of it is drawn: a reader who went to another page and came
#: back (the menu, the home page, any link) goes on with the list this tab had. The browser's Back, and
#: the menu pressed on this very page, do open the start page, and the tab is then at it.
RESUME_HEAD = '''<script>(() => {
  const url = new URL(location.href), lang = url.searchParams.get('lang');
  url.searchParams.delete('lang');
  if (url.search) return;
  let query = '', from = '';
  try { query = sessionStorage.getItem(KEY) || ''; sessionStorage.removeItem(KEY); } catch (e) {}
  try { const was = new URL(document.referrer); from = was.origin === location.origin ? was.pathname : ''; } catch (e) {}
  const how = performance.getEntriesByType('navigation')[0];
  if (query[0] !== '?' || from === url.pathname || !how || how.type !== 'navigate') return;
  const to = new URL(query, url);
  if (lang) to.searchParams.set('lang', lang);
  location.replace(to.href);
})();</script>'''.replace('KEY', json.dumps(HERE_KEY))

LAST_JS = f'(() => {{ try {{ return localStorage.getItem({json.dumps(LAST_KEY)}) }} catch (e) {{ return null }} }})()'


def read_last(raw: Any, lang: str) -> Optional[tuple]:
    """``(address, label)`` of what the browser kept; None for nothing, or anything but a list of this
    page. The label is '' when it was written in the other language."""
    try:
        kept = json.loads(raw)
        query, label = kept['query'], kept['label']
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(query, str) or not re.fullmatch(r'\?[^\s"\'<>#]{1,1500}', query) or not isinstance(label, str):
        return None
    return PATH + query, label[:120] if kept.get('lang') == lang else ''


def address(choice) -> str:
    """The list a choice opens."""
    query = criteria_to_params(choice.criteria) if choice.criteria else {choice.kind: choice.value}
    return f'{PATH}?' + '&'.join(f"{name}={quote(value, safe=',:!.')}" for name, value in query.items())


@lru_cache(maxsize=None)
def picture_src(choice) -> str:
    """The address of a subject's picture, stamped with its content, so that a browser keeps it."""
    file = catalog_start.picture_file(choice)
    return f'{PICTURES_PATH}/{file.name}?v={hashlib.sha256(file.read_bytes()).hexdigest()[:10]}'


# ── Drawing ─────────────────────────────────────────────────────────

def _arrow() -> str:
    return '\u00a0←' if is_rtl() else '\u00a0→'      # a no-break space: it keeps its word's line


class StartPage:
    """The start page's own part. The numbers are put in when they are read (``show``)."""

    def __init__(self, *, on_subjects: Callable, find_author: Callable, find_work: Callable):
        """``on_subjects``: opens the tree of domains. ``find_author()``, ``find_work()``: draw the
        box to find one in."""
        self._counts: dict = {}
        with ui.element('div').classes('cat-start').mark('catalog-start'):
            with ui.element('div').classes('cat-start-lead'):
                ui.label(tr('What are you looking for?')).classes('cat-start-title').props('role=heading aria-level=2')
                ui.label(tr('Choose a subject, a work or an author, or type words from the catalogue description')
                         ).classes('cat-start-hint')
                self.last = ui.link('', PATH).classes('cat-start-go').mark('catalog-last-list')
                self.last.set_visibility(False)
            with ui.element('div').classes('cat-start-tiles').props('data-tour=identification-start'):
                for choice in catalog_start.SUBJECTS:
                    self._tile(choice)
            with ui.element('div').classes('cat-start-all'):
                ui.label(tr('Images: Cambridge University Library')).classes('cat-start-credit')
                ui.button(tr('All the subjects'), on_click=on_subjects, color=None).props('flat dense no-caps').classes(
                    'cat-start-link').mark('catalog-all-subjects')
                ui.label('·').props('aria-hidden=true')
                self.whole = ui.link(tr('All the shelfmarks'), f'{PATH}?{WHOLE_LIST}').classes('cat-start-link').mark(
                    'catalog-all-shelfmarks')
            with ui.element('div').classes('cat-start-panels'):
                for icon, title, find, choices in (('menu_book', 'Works', find_work, catalog_start.WORKS),
                                                   ('person', 'Authors', find_author, catalog_start.AUTHORS),
                                                   ('auto_awesome', 'Out of the ordinary', None, catalog_start.FEATURES)):
                    with ui.element('div').classes('cat-start-panel'):
                        with ui.element('div').classes('cat-start-panel-head').props('role=heading aria-level=3'):
                            ui.icon(icon)
                            ui.label(tr(title))
                        if find is not None:
                            find()
                        for choice in choices:
                            self._row(choice)

    def _tile(self, choice) -> None:
        with ui.link(target=address(choice)).classes('cat-start-tile').mark('catalog-subject'):
            with ui.element('div').classes('cat-start-pic'):
                ui.element('img').props(f'src="{picture_src(choice)}" alt=""')
            with ui.element('div').classes('cat-start-words'):
                ui.label(tr(choice.label)).classes('cat-start-name')
                self._count(choice)

    def _row(self, choice) -> None:
        with ui.link(target=address(choice)).classes('cat-start-row').mark(f'catalog-start-{choice.kind}'):
            if choice.icon:
                ui.icon(choice.icon)
            ui.label(tr(choice.label)).classes('cat-start-name').props('dir=auto')
            self._count(choice)

    def _count(self, choice) -> None:
        self._counts[choice.key] = ui.label('').classes('cat-start-count')

    def show(self, numbers: dict) -> None:
        """Write the numbers; one that is not known stays blank."""
        for key, label in self._counts.items():
            n = numbers.get(key)
            if not label.is_deleted:
                label.set_text('' if n is None else f'{n:,}')
        total = numbers.get(catalog_start.ALL)
        if total is not None and not self.whole.is_deleted:
            self.whole.set_text(tr('All {} shelfmarks').format(f'{total:,}'))

    def show_last(self, last: Optional[tuple]) -> None:
        """The way back to the last list; nothing when there was none."""
        if last is None or self.last.is_deleted:
            return
        back, label = last
        self.last.set_text((tr('Back to your last list: {}').format(label) if label else tr('Back to your last list'))
                           + _arrow())
        self.last.props['href'] = back
        self.last.set_visibility(True)
