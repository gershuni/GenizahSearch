# -*- coding: utf-8 -*-
"""Browse by Identification: the manuscripts listed, in one of three views, and the ones ticked.

* **Image and text** (the default): a card for each, with its image, what the catalogue or PGP says it
  is, and the first line of the best text there is of it, with whose text that is (``shared/best_text.py``);
* **Images**: the images alone, in four sizes, with the shelfmark and what it is under each;
* **Table**: a line for each.

The views and sizes are the shelf picker's (``shared/shelfmark_tree_rows.py``), and so is the way the
images are fetched: a few at a time, when they come into sight.

``ManuscriptList`` draws them and keeps the ticked ones (``chosen``, ``web/pages/catalog_selection.py``),
over pages and lists, until they are cleared. A tick is the browser's own box: it is on at once, and the
page hears of it; what the page changes itself (all, none, the window's tick) it sets on every box that
shows that manuscript (``catTicks``). What is done with them: ``web/pages/catalog_chosen.py``.

A manuscript has the same buttons in every view: look at it, Browse, its catalogue records and its
bibliography where it has any, and Add to List (not in the table). One click marks it (``catAt``): the
frame stays on it, the bar of actions opens for it (``marked``) unless others are selected, and the keyboard
goes on from there -- the arrows to those beside it, Enter to open it, Space to select it. A double click opens it as well (on a touch screen, one press), and a right click its
menu (``web/pages/catalog_row_menu.py``). The one marked is found again when the reader comes back to the
list, from the window, from Browse or from any other page.

Its way to Browse carries the list along (``trail_items``), so that Browse has the bar to the manuscripts
beside it and the way back (``web/components/results_trail.py``).

The rows' HTML is written here (``card_html``, ``tile_html``), every value escaped, and one listener
on the list's box takes the presses (``ROW_PRESS_JS``): fifty rows of page elements would be a thousand.
"""
from __future__ import annotations

import html
import json
import logging
from typing import Any, Callable, Optional

from nicegui import ui

from shared.fjms_service import AMBIGUOUS_CHILD_DOMAINS, qualify_domain_name
from shared.shelfmark_tree_rows import SIZE_LABELS, SIZES, VIEW_LABELS, about, choice_value, read_choice, row_details
from web.components.shelfmark_tree_picker import _THUMB_WIDTH as THUMB_WIDTH
from web.components.shelfmark_tree_picker import _THUMBS_JS as THUMBS_JS
from web.components.shelfmark_tree_picker import _thumbnail_src as thumbnail_src
from web.components.results_trail import AT_KEY, TrailItem, list_key_js, short_text, trail_params
from web.pages.catalog_filters import END, LTR
from web.pages.catalog_selection import MAX_CHOSEN, Chosen
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import tr
from web.verbatim import ATTR as VERBATIM_ATTR

logger = logging.getLogger(__name__)

STORAGE_KEY = 'catalog_browse_view'
#: The views: the shared key, the icon and what it is called here.
VIEWS = (('list', 'view_list', 'Image and text'), ('gallery', 'grid_view', 'Images'), ('table', 'table_rows', 'Table'))
assert {key for key, _icon, _name in VIEWS} == set(VIEW_LABELS)
#: How many of a manuscript's domains a card names.
DOMAINS_SHOWN = 2
#: The buttons with a number: the row's key, the icon, its name, and its words in the list, long and short.
COUNTED = {'catalog': ('description', 'Catalog Records', 'Catalog', 'Cat.'),
           'bib': ('library_books', 'Bibliography FJMS', 'Bibliography', 'Bib.')}
#: Browse, as on the search page's cards.
BROWSE_ICON = 'menu_book'


# ── What a row says ─────────────────────────────────────────────────

def name_domains(listed: list, fjms: Any) -> None:
    """Say of which domain a row's "Other" is, by the name that lists it (``qualify_domain_name``).
    ``fjms``'s records are read only for the rows that have one."""
    unclear = [r for r in listed if AMBIGUOUS_CHILD_DOMAINS.intersection(r.get('domains') or ())]
    known = fjms.get_domains_for_sys_ids([r['sys_id'] for r in unclear]) if unclear else {}
    for r in unclear:
        r['domains'] = list(dict.fromkeys(qualify_domain_name(d['domain'], d['parent_domain'])
                                          for d in known.get(r['sys_id'], ()))) or r['domains']


def identification(record: dict, lang: str) -> str:
    """The author and the work a catalogue record names."""
    in_hebrew, in_english = record.get('title_heb') or '', record.get('title') or ''
    title = (in_hebrew or in_english) if lang == 'he' else (in_english or in_hebrew)
    return ' - '.join(part for part in (record.get('author') or '', title) if part)


def trail_items(records: list, lang: str, meta_mgr: Any) -> list:
    """The list for Browse's bar: each manuscript's shelfmark and what the catalogue says it is. Blocking."""
    items = []
    for r in records:
        shelfmark = (meta_mgr.get_meta_for_id(r['sys_id'])[0] if meta_mgr is not None else '') or r['sys_id']
        known = identification(r, lang) or ', '.join((r.get('domains_heb') if lang == 'he' else None) or r.get('domains') or ())
        items.append(TrailItem(url=f"/browse?sys_id={r['sys_id']}", shelfmark=shelfmark.strip(), text=short_text(known)))
    return items


def read_counts(sys_ids: list, fjms: Any) -> dict:
    """How many catalogue records and how many bibliography entries each has (``COUNTED``). Blocking."""
    return {'catalog': fjms.get_catalog_source_counts(sys_ids), 'bib': fjms.get_bibliography_counts(sys_ids)}


def read_rows(listed: list, lang: str, *, domain_name: Callable, chosen_domain: str = '', meta_mgr: Any = None,
              page_count: Any = None, page_texts: Any = None, counts: Optional[dict] = None, bare: bool = False,
              trail: Optional[tuple] = None, **detail) -> list:
    """A row for each manuscript of ``FjmsService.get_browse_results``. Blocking; call it off the event loop.

    ``domain_name(domain)``: a domain's name in the reader's language; the one the list is of
    (``chosen_domain``) comes first. ``counts``: ``read_counts`` of them. ``bare``: only what *listed*
    itself says, reading nothing. ``trail``: the code of the list kept for Browse, and the first one's
    place in it. *detail*: for ``row_details``."""
    details = {} if bare else row_details([r.get('sys_id') for r in listed], lang, meta_mgr=meta_mgr,
                                          page_count=page_count, page_texts=page_texts, **detail)
    rows = []
    for at, r in enumerate(listed):
        sid = r.get('sys_id', '')
        shelfmark = library = ''
        if meta_mgr is not None and not bare:
            try:
                shelfmark = meta_mgr.get_meta_for_id(sid)[0] or ''
                library = meta_mgr.get_library_for_id(sid) or ''
            except Exception:   # noqa: BLE001 -- the row by its number
                logger.debug('catalog rows: %s has no shelfmark', sid, exc_info=True)
        domains = sorted(r.get('domains') or [], key=lambda d: (d != chosen_domain, d))
        # The copy span over the records ('944–1100'), else the year the first one begins.
        date = str((r['copy_span'] if 'copy_span' in r else r.get('copy_date')) or '')
        found = details.get(sid) or {}
        row = {
            'sys_id': sid, 'shelfmark': (shelfmark or sid).strip(), 'library': library,
            'domains': [(domain, domain_name(domain)) for domain in domains],
            'identification': identification(r, lang), 'trail': trail and (trail[0], trail[1] + at),
            'url': f'/browse?sys_id={sid}' + (trail_params(trail[0], trail[1] + at) if trail else ''),
            'catalogued': r.get('catalogued') is not False, 'date': date,
            'about': about(found, lang), 'text': found.get('snippet') or '', 'credit': found.get('credit'),
            'pages': found.get('pages'),
            'printed': bool(found.get('printed')), 'pgp': bool(found.get('pgp')),
            'edition': bool(found.get('edition')), 'starred': False,
            **{name: (counts or {}).get(name, {}).get(sid, 0) for name in COUNTED},
        }
        row['domain'] = ', '.join(shown for _domain, shown in row['domains'])
        rows.append(row)
    return rows


# ── The rows as HTML ────────────────────────────────────────────────

#: Every box that shows a manuscript's tick, and the one over the list that says all, some or none
#: (``whole``: every manuscript of the list is selected, on its other pages too). The bar of what to do
#: with the ticked ones opens over the list: what was ticked stays where it is.
TICKS_JS = '''<script>
(() => {
  if (window.catTicks) return;
  const boxes = () => [...document.querySelectorAll('.cat-list .cat-tick')];
  let on = new Set(), whole = false;
  const head = () => {
    const all = document.querySelector('.cat-tick-all'); if (!all) return;
    all.checked = whole; all.indeterminate = !whole && boxes().some(b => b.checked);
  };
  // The table's boxes are drawn again with every change of the page: each asks on its way in.
  const drawn = (b) => { b.checked = on.has(b.dataset.id); };
  window.catTicks = {head, drawn, whole: (is) => { whole = is; head(); }, set: (ids, is) => {
    on = new Set(ids); whole = is;
    document.querySelectorAll('.cat-tick').forEach(drawn);
    head();
  }};
  // The window's arrow keys leave a box that has the focus alone: one ticked with the mouse gives it up.
  document.addEventListener('click', (e) => {
    if (e.detail && e.target.matches && e.target.matches('.qv-card .cat-tick')) e.target.blur();
  });
  const steady = (el) => {                                 // the bar comes or goes over the list: *el* stays put
    const bar = document.querySelector('.cat-sel'); if (!bar || !el.closest('.cat-list')) return;
    let was = el.getBoundingClientRect().top;
    const still = new MutationObserver(() => {
      still.disconnect();
      if (el.isConnected) window.scrollBy(0, el.getBoundingClientRect().top - was);
    });
    const moved = () => { was = el.getBoundingClientRect().top; };
    addEventListener('scroll', moved);
    still.observe(bar, {attributes: true, attributeFilter: ['class']});
    setTimeout(() => { still.disconnect(); removeEventListener('scroll', moved); }, 1500);
  };
  document.addEventListener('change', (e) => {
    if (!e.target.matches || !e.target.matches('.cat-tick')) return;
    steady(e.target);
    on[e.target.checked ? 'add' : 'delete'](e.target.dataset.id);
    if (!e.target.checked) whole = false;
    document.querySelectorAll('.cat-tick').forEach(drawn);
    head();
  });
  // The second press of a double click on a manuscript selects no word of it.
  document.addEventListener('mousedown', (e) => {
    if (e.detail > 1 && e.target.closest && e.target.closest('.cat-list [data-id]:not(input)')) e.preventDefault();
  });

  // The manuscript marked: the last one pressed, opened or shown in the window.
  const ONE = '.cat-list [data-id]:not(input)', KEY = AT_KEY, key = LIST_KEY;
  const items = () => [...document.querySelectorAll(ONE)];
  let at = null, told = '', telling = 0;
  // The page hears which one is marked, for the bar of what to do with it; not of one opened by a finger.
  const tell = (now) => {
    clearTimeout(telling);
    telling = setTimeout(() => {                           // after a double click's second press
      const id = now && now.isConnected ? now.dataset.id : '', list = document.querySelector('.cat-list');
      if (!list || id === told || matchMedia('(hover: none)').matches) return;
      told = id;
      if (now) steady(now);
      list.dispatchEvent(new CustomEvent('marked', {detail: id}));
    }, 250);
  };
  const mark = (id) => {
    if (id) at = id;
    const all = items(), now = all.find(e => e.dataset.id === at);
    all.forEach(e => { e.classList.toggle('is-at', e === now); e.tabIndex = -1; });
    if (now || all[0]) (now || all[0]).tabIndex = 0;       // Tab comes to it, or to the first
    tell(now);
    return now;
  };
  const go = (id, block) => {
    const now = mark(id); if (!now) return false;
    now.focus({preventScroll: true});
    now.scrollIntoView({block: block || 'nearest'});
    return true;
  };
  window.catAt = {mark, go, off: () => { at = null; mark(); }, back: () => {                  // the list again: the one the reader was at
    let kept = null;
    try { kept = JSON.parse(sessionStorage.getItem(KEY)); sessionStorage.removeItem(KEY); } catch (e) {}
    if (!kept || kept.list !== key(location.href)) return;
    const ids = kept.ids || [], row = kept.row && items().find(e => e.dataset.id === kept.row);
    if (!row || (ids[0] || null) !== kept.from) { ids.some(id => go(id, 'center')); return; }     // Browse went on to another
    if (ids[0]) { const now = mark(ids[0]); if (now) now.focus({preventScroll: true}); }
    scrollBy(0, row.getBoundingClientRect().top - kept.y);                                        // the screen as it was left
  }};
  addEventListener('pagehide', () => {
    if (!document.querySelector('.cat-list')) return;
    const row = items().find(e => e.getBoundingClientRect().bottom > 200);     // the first in sight, under the filters
    try {
      sessionStorage.setItem(KEY, JSON.stringify({list: key(location.href), ids: at ? [at] : [], from: at,
        row: row && row.dataset.id, y: row && row.getBoundingClientRect().top}));
    } catch (e) {}
  });
  const pressed = (e) => {
    const one = e.target.closest && e.target.closest(ONE); if (!one) return;
    mark(one.dataset.id);
    if (e.type === 'click' && !e.target.closest('a, button, input, label') && !String(getSelection()))
      one.focus({preventScroll: true});
  };
  for (const event of ['click', 'auxclick', 'contextmenu']) document.addEventListener(event, pressed, true);
  const beside = (one, k) => {
    const all = items(), i = all.indexOf(one), grid = one.closest('.cat-grid');
    if (k === 'Home') return all[0];
    if (k === 'End') return all[all.length - 1];
    if (!grid) return k === 'ArrowDown' ? all[i + 1] : k === 'ArrowUp' ? all[i - 1] : null;
    const across = getComputedStyle(grid).gridTemplateColumns.split(' ').length;
    const on = getComputedStyle(grid).direction === 'rtl' ? 'ArrowLeft' : 'ArrowRight';
    return all[i + (k === 'ArrowDown' ? across : k === 'ArrowUp' ? -across : k === on ? 1 : -1)];
  };
  document.addEventListener('keydown', (e) => {
    const one = e.target; if (!one.matches || !one.matches(ONE) || e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.key === 'Enter') one.dispatchEvent(new MouseEvent('dblclick', {bubbles: true}));
    else if (e.key === ' ') one.querySelector('.cat-tick').click();
    else if (/^(Arrow(Up|Down|Left|Right)|Home|End)$/.test(e.key)) {
      const to = beside(one, e.key); if (!to) return;
      go(to.dataset.id);
    } else return;
    e.preventDefault();
  });
})();
</script>'''.replace('AT_KEY', json.dumps(AT_KEY)).replace('LIST_KEY', list_key_js())
#: A tick, from the listener on a box that holds many.
TICK_JS = "(e) => { if (e.target.matches('.cat-tick')) emit({id: e.target.dataset.id, on: e.target.checked}); }"
#: A press on a row: what the thing pressed does, else the row's own (open it). Links and ticks do
#: their own, and letting go of a selection of its text is not a press.
PRESS_JS = '''(e) => {
  if (e.target.closest('a, input, label')) return;
  const row = e.target.closest('[data-id]'); if (!row) return;
  const act = e.target.closest('[data-act]');
  if (!act && String(getSelection())) return;
  emit({act: act ? act.dataset.act : 'open', value: (act && act.dataset.value) || '', id: row.dataset.id});
}'''


#: The same in the list, where a manuscript opens on a double click, and on one press of a finger.
ROW_PRESS_JS = '''(e) => {
  if (e.target.closest('a, input, label')) return;
  const row = e.target.closest('[data-id]'); if (!row) return;
  const act = e.target.closest('[data-act]'), twice = e.type === 'dblclick';
  if (act ? twice : twice === (e.pointerType ? e.pointerType !== 'mouse' : matchMedia('(hover: none)').matches)) return;
  if (!act && !twice && String(getSelection())) return;
  if (!act) {
    if (Date.now() - (window.catOpened || 0) < 700) return;     // a finger's second press
    window.catOpened = Date.now();
  }
  emit({act: act ? act.dataset.act : 'open', value: (act && act.dataset.value) || '', id: row.dataset.id});
}'''
#: A right click on a manuscript: its menu, at the pointer. A link, a selection and Shift keep the browser's own.
MENU_JS = '''(e) => {
  const row = e.target.closest('[data-id]');
  if (!row || e.shiftKey || e.target.closest('a') || String(getSelection())) return;
  const at = document.querySelector('.cat-menu-at'); if (!at) return;
  e.preventDefault();
  at.style.left = e.clientX + 'px';
  at.style.top = Math.max(8, Math.min(e.clientY, innerHeight - 490)) + 'px';     // the whole menu, where it fits
  emit({id: row.dataset.id});
}'''


def _attr(value) -> str:
    return html.escape(str(value or ''), quote=True)


def _icon(name: str) -> str:
    return f'<i class="q-icon notranslate material-icons" aria-hidden="true">{_attr(name)}</i>'


def tick_html(row: dict, on: bool) -> str:
    return (f'<input type="checkbox" class="cat-tick" data-id="{_attr(row["sys_id"])}"{" checked" if on else ""} '
            f'aria-label="{_attr(tr("Select {}").format(row["shelfmark"]))}">')


def image_html(row: dict, width: int, tip: str = '') -> str:
    src = thumbnail_src(row['sys_id'], row['shelfmark'], width)
    img = f'<img class="stp-lazy" data-src="{_attr(src)}" alt="">' if src else ''
    return (f'<div class="cat-im stp-thumb{"" if src else " stp-noimg"}"{f""" title="{_attr(tip)}" """ if tip else ""}>{img}'
            f'<i class="q-icon notranslate material-icons cat-im-none" aria-hidden="true">image_not_supported</i></div>')


def _shelfmark_html(row: dict) -> str:
    return f'<bdi class="cat-sm" dir="ltr" {VERBATIM_ATTR}>{html.escape(row["shelfmark"])}</bdi>'


def count_tip(name: str, row: dict) -> str:
    return f'{tr(COUNTED[name][1])} ({row[name]:,})'


def _button(act: str, name: str, inside: str, classes: str = '') -> str:
    return (f'<button type="button" class="{classes}" data-act="{act}" title="{_attr(name)}" aria-label="{_attr(name)}">'
            f'{inside}</button>')


def _counts(row: dict) -> str:
    """Its catalogue records and its bibliography, each with how many; nothing where there are none."""
    return ''.join(
        _button(name, count_tip(name, row), f'<span class="cat-long">{html.escape(tr(long))}</span>'
                f'<span class="cat-short">{html.escape(tr(short))}</span> {row[name]:,}', 'cat-many')
        for name, (_icon_name, _tip, long, short) in COUNTED.items() if row[name])


def _buttons(row: dict) -> str:
    """Look at it, Browse, Add to List."""
    browse = _attr(tr('Browse the shelfmark'))
    return (_button('open', tr('Quick View'), _icon('visibility'))
            + f'<a href="{_attr(row["url"])}" title="{browse}" aria-label="{browse}">{_icon(BROWSE_ICON)}</a>'
            + _button('star', tr('Add to List'), _icon('star' if row['starred'] else 'star_border'), 'cat-star'))


def _badge(text: str, kind: str = '', act: str = '', value: str = '', tip: str = '', ltr: bool = False) -> str:
    tag, extra = ('button', f' type="button" data-act="{act}" data-value="{_attr(value)}"') if act else ('span', '')
    return (f'<{tag} class="cat-badge {kind}"{extra}{" dir=ltr" if ltr else ""}'
            f'{f""" title="{_attr(tip)}" """ if tip else ""}>{html.escape(text)}</{tag}>')


def _badges(row: dict) -> str:
    out = []
    if row['library']:
        out.append(_badge(row['library'], 'is-library', 'library', row['library'], tr('Only this library'), ltr=True))
    for name, shown in row['domains'][:DOMAINS_SHOWN]:
        out.append(_badge(shown, 'is-domain', 'domain', name, tr('Only this domain')))
    if row['date']:
        out.append(_badge(str(row['date']), ltr=True))
    if row['printed']:
        out.append(_badge(tr('Printed'), 'is-printed'))
    if row['pgp']:
        out.append(_badge('PGP', tip='Princeton Geniza Project'))
    return ''.join(out)


def _about(row: dict, tag: str) -> str:
    """What the manuscript is, two lines of it: its author and work, and the line about it; the
    tooltip has more."""
    known, text = row['identification'], row['about']
    if not row['catalogued'] and not text:
        return f'<{tag} class="cat-about is-none">{html.escape(tr("No catalogue record"))}</{tag}>'
    if known and known in text:
        known = ''
    if not known and not text:
        return ''
    whole = ' · '.join(part for part in (known, text) if part)
    shown = (f'<b dir="auto">{html.escape(known)}</b>{" · " if text else ""}' if known else '') + html.escape(text)
    return f'<{tag} class="cat-about" dir="auto" title="{_attr(whole)}">{shown}</{tag}>'


def _text(row: dict) -> str:
    """The first line of its text, and at the line's end whose text it is: in short, and whole in the tooltip.
    A phone names the editions alone."""
    if not row['text']:
        return ''
    credit = row.get('credit')
    whose = (f'<span class="cat-whose{" is-edition" if credit.edition else ""}" dir="ltr" title="{_attr(credit.in_words(tr, on_screen=True))}">'
             f'{html.escape(credit.name)}</span>') if credit else ''
    return f'<div class="cat-text" dir="rtl"><span class="cat-said" {VERBATIM_ATTR}>{html.escape(row["text"])}</span>{whose}</div>'


def _open_tip() -> str:
    return tr('Double-click or Enter to open, Space to select')


def card_html(row: dict, on: bool = False) -> str:
    """Image and text: one manuscript."""
    sid = _attr(row['sys_id'])
    return (
        f'<article class="cat-item" data-id="{sid}">{tick_html(row, on)}{image_html(row, THUMB_WIDTH["m"], _open_tip())}'
        f'<div class="cat-bd"><div class="cat-head">{_shelfmark_html(row)}<div class="cat-badges">{_badges(row)}</div>'
        f'<div class="cat-icons">{_counts(row)}{_buttons(row)}</div></div>{_about(row, "div")}{_text(row)}</div></article>')


def tile_html(row: dict, on: bool = False, size: str = 'm') -> str:
    """Images: one manuscript."""
    library = f' <span class="cat-lib" dir="ltr">{html.escape(row["library"])}</span>' if row['library'] else ''
    return (f'<article class="cat-tile" data-id="{_attr(row["sys_id"])}">{tick_html(row, on)}'
            f'{image_html(row, THUMB_WIDTH[size], _open_tip())}<div class="cat-cap">{_shelfmark_html(row)}'
            f'<div class="cat-cap-counts">{library}{_counts(row)}</div>{_about(row, "small")}'
            f'<div class="cat-icons">{_buttons(row)}</div></div></article>')


#: After the list is drawn: the box over it and the mark, by the rows it has now.
HEAD_JS = 'setTimeout(() => { if (window.catTicks) { catTicks.head(); catAt.mark(); } }, 60);'


class ManuscriptList:
    """The list's box, its view, and what is ticked. ``build`` draws the box where it is called.

    ``on_press(act, row, value)``: a row pressed -- ``open`` it, ``star``, its ``catalog`` records, its
    ``bib``liography, only its ``library``, only one ``domain``. ``on_chosen()``: the ticked ones, or the one marked, changed.
    ``on_menu(row)``: a row's menu, drawn where it is called. ``list_of()``: what the list is of, whole, in
    a few words, and its address; ``ids_of()``: every manuscript of it, on all its pages (awaited)."""

    def __init__(self, *, on_press: Callable, on_chosen: Callable, on_menu: Callable, list_of: Callable, ids_of: Callable):
        self.rows: list = []
        self.total = 0
        self.chosen = Chosen()
        self.elsewhere: list = []               # the rows the window shows, when they are not these
        self._at = ''                           # the one marked, told by the page
        self.view, self.size = read_choice(safe_user_get(STORAGE_KEY))
        self._on_press, self._on_chosen, self._on_menu = on_press, on_chosen, on_menu
        self._list_of, self._ids_of = list_of, ids_of
        self.box = None
        self._client = ui.context.client
        ui.add_head_html(TICKS_JS)

    def build(self) -> 'ManuscriptList':
        self.box = ui.element('div').classes('cat-list').mark('catalog-list')
        for event in ('click', 'dblclick'):
            self.box.on(event, self._pressed, js_handler=ROW_PRESS_JS)
        self.box.on('change', self._ticked, js_handler=TICK_JS)
        self.box.on('marked', self._marked, js_handler='(e) => emit({id: e.detail})')
        self.box.on('contextmenu', self._menu_asked, js_handler=MENU_JS)
        with ui.element('div').classes('cat-menu-at'):
            self.menu = ui.menu().props('no-parent-event anchor="top start" self="top start"').classes('cat-menu cat-row-menu').mark(
                'catalog-row-menu')
        return self

    # -- drawing --------------------------------------------------------------------------------

    def show(self, rows: list, total: int) -> None:
        """This page of the list, of *total* manuscripts."""
        self._now(rows, total)
        self.draw()
        self.set_boxes()

    def _now(self, rows: list, total: int) -> None:
        """The list has *rows*; one that was marked and is not among them is no longer, nor is the bar for it."""
        self.rows, self.total = rows, total
        if self._at and self.row(self._at) is None:
            self._at = ''
            self._on_chosen()

    def draw(self) -> None:
        self.box.clear()
        with self.box:
            if self.view == 'table':
                self._table()
            else:
                one = card_html if self.view == 'list' else (lambda row, on: tile_html(row, on, self.size))
                ui.html(''.join(one(row, row['sys_id'] in self.chosen) for row in self.rows), sanitize=False).classes(
                    'cat-cards' if self.view == 'list' else f'cat-grid is-{self.size}').mark('catalog-items')
        # In a moment: the boxes it reads are drawn after this message.
        self._client.run_javascript(HEAD_JS + THUMBS_JS)

    def say(self, icon: str, text: str, retry: Optional[Callable] = None) -> None:
        """No list to show, and why."""
        self._now([], 0)
        self.box.clear()
        with self.box, ui.column().classes('w-full items-center py-12'):
            ui.icon(icon).classes('text-5xl mb-4').style('color: var(--text-muted)')
            ui.label(text).classes('text-lg').style('color: var(--text-secondary)')
            if retry is not None:
                ui.button(tr('Retry'), icon='refresh', on_click=retry).props('flat no-caps')
        self._client.run_javascript(HEAD_JS)

    def _table(self) -> None:
        cell = 'overflow: hidden; text-overflow: ellipsis; white-space: nowrap'
        columns = [
            {'name': 'actions', 'label': '', 'field': 'sys_id', 'align': 'left', 'style': 'width: 154px',
             'headerStyle': 'width: 154px'},
            *({'name': name, 'label': tr(label), 'field': name, 'align': 'left', 'sortable': True,
               'style': f'{width}{cell}', 'headerStyle': width}
              for name, label, width in (
                  ('shelfmark', 'Shelfmark', 'width: 22%; '), ('library', 'Library', 'width: 66px; '),
                  ('domain', 'Domain', ''), ('identification', 'Identification', ''),   # these two share the rest
                  ('date', 'Date', 'width: 88px; '))),
        ]
        kept = ('sys_id', 'url', 'shelfmark', 'library', 'domain', 'date', 'printed')
        rows = []
        for row in self.rows:
            known = row['identification'] if row['catalogued'] else tr('No catalogue record')
            rows.append({**{k: row[k] for k in kept}, 'identification': known,
                         'select': tr('Select {}').format(row['shelfmark']),
                         'counts': [{'act': name, 'icon': icon, 'n': row[name], 'tip': count_tip(name, row)}
                                    for name, (icon, *_words) in COUNTED.items()],
                         # a phone's card has these three on its second line
                         'second': ' · '.join(part for part in (row['domain'], known, row['date'] and f'{LTR}{row["date"]}{END}')
                                              if part)})
        table = ui.table(columns=columns, rows=rows, row_key='sys_id').classes('w-full catalog-browse-table').props(
            'flat bordered dense').mark('catalog-table')
        table.add_slot('body', f'''
            <q-tr :props="props" class="cat-row" :data-id="props.row.sys_id">
                <q-td v-for="col in props.cols" :key="col.name" :props="props" :class="'cat-cell-' + col.name"
                    :title="col.name === 'actions' ? null : col.value">
                    <template v-if="col.name === 'actions'">
                        <input type="checkbox" class="cat-tick" :data-id="props.row.sys_id"
                            @vue:mounted="(v) => v.el.ownerDocument.defaultView.catTicks?.drawn(v.el)"
                            :aria-label="props.row.select">
                        <q-btn flat round dense size="sm" icon="visibility" data-act="open"
                            aria-label="{_attr(tr('Quick View'))}" title="{_attr(tr('Quick View'))}" />
                        <q-btn flat round dense size="sm" icon="{BROWSE_ICON}" type="a" :href="props.row.url"
                            aria-label="{_attr(tr('Browse the shelfmark'))}" title="{_attr(tr('Browse the shelfmark'))}" />
                        <q-btn v-for="one in props.row.counts" :key="one.act" flat round dense size="sm" :icon="one.icon"
                            :data-act="one.act" :disable="!one.n" :aria-label="one.tip" :title="one.tip" />
                    </template>
                    <template v-else>
                        <bdi :dir="col.name === 'shelfmark' || col.name === 'date' ? 'ltr' : 'auto'">{{{{ col.value }}}}</bdi>
                        <q-badge v-if="col.name === 'shelfmark' && props.row.printed"
                            color="red-2" text-color="red-10" class="q-ml-xs" dense>{_attr(tr('Printed'))}</q-badge>
                    </template>
                </q-td>
                <q-td class="cat-cell-second">{{{{ props.row.second }}}}</q-td>
            </q-tr>
        ''')

    # -- the view -------------------------------------------------------------------------------

    def choose_view(self, view: str) -> None:
        self._keep(view, self.size)

    def step_size(self, by: int) -> None:
        self._keep(self.view, SIZES[min(max(SIZES.index(self.size) + by, 0), len(SIZES) - 1)])

    def _keep(self, view: str, size: str) -> None:
        self.view, self.size = read_choice(choice_value(view, size))
        safe_user_set(STORAGE_KEY, choice_value(self.view, self.size))
        if self.rows:
            self.draw()

    # -- presses and ticks ----------------------------------------------------------------------

    def row(self, sys_id: str) -> Optional[dict]:
        return next((row for row in self.rows if row['sys_id'] == sys_id), None)

    def _pressed(self, event):
        args = event.args if isinstance(event.args, dict) else {}
        row = self.row(args.get('id'))
        if row is not None:
            return self._on_press(args.get('act') or 'open', row, args.get('value') or '')

    def _menu_asked(self, event):
        row = self.row((event.args or {}).get('id') if isinstance(event.args, dict) else None)
        if row is None:
            return
        self.menu.clear()
        with self.menu:
            self._on_menu(row)
        self.menu.open()

    def _ticked(self, event):
        args = event.args if isinstance(event.args, dict) else {}
        row = self.row(args.get('id'))
        if row is not None:
            self.tick(row, bool(args.get('on')), shown=True)

    def _marked(self, event):
        self._at = str((event.args or {}).get('id') or '') if isinstance(event.args, dict) else ''
        self._on_chosen()

    def marked(self) -> Optional[dict]:
        """The one marked, while none is selected: what the bar's actions take then."""
        return None if len(self.chosen) else self.row(self._at)

    def acted_on(self) -> Chosen:
        """What an action takes: the ones selected, or the one marked."""
        row = self.marked()
        if row is None:
            return self.chosen
        one = Chosen()
        one.add([row['sys_id']], *self._list_of()[:2])
        return one

    def unmark(self) -> None:
        self._at = ''
        self._client.run_javascript('window.catAt && catAt.off()')
        self._on_chosen()

    def tick(self, row: dict, on: bool, *, shown: bool = False) -> None:
        """Tick one, or no longer; ``shown``: the box pressed says so already."""
        if on:
            name, short, _address = self._list_of()
            self.chosen.add([row['sys_id']], name, short)
        else:
            self.chosen.drop([row['sys_id']])
        if shown:
            self._client.run_javascript(f'window.catTicks && window.catTicks.whole({json.dumps(self._whole())})')
        else:
            self.set_boxes()
        self._on_chosen()

    async def tick_all(self, on: bool) -> None:
        """Tick the whole list, all its pages, or none of it."""
        name, short, address = self._list_of()
        if on and self.total > MAX_CHOSEN:
            ui.notify(tr('This list has {total} shelfmarks. Up to {n} can be selected at once. Narrow the list first.').format(
                total=f'{self.total:,}', n=f'{MAX_CHOSEN:,}'), type='warning')
        else:
            ids = await self._ids_of()
            if ids is None:
                ui.notify(tr('The catalog could not be listed. Try again in a moment.'), type='negative')
            elif address == self._list_of()[2]:     # still the list that was asked of
                self.chosen.add(ids, name, short, whole=address) if on else self.chosen.drop(ids)
                self._on_chosen()
        self.set_boxes()

    def drop(self, sys_ids: Optional[list]) -> None:
        """These are selected no longer; None: none is."""
        self.chosen.clear() if sys_ids is None else self.chosen.drop(sys_ids)
        self.set_boxes()
        self._on_chosen()

    def _whole(self) -> bool:
        """Whether every manuscript of the list is ticked."""
        if self.rows and len(self.rows) == self.total:
            return all(row['sys_id'] in self.chosen for row in self.rows)
        return self.chosen.is_whole(self._list_of()[2])

    def set_boxes(self) -> None:
        """Every box that shows a tick says what is chosen."""
        shown = [row['sys_id'] for row in (*self.rows, *self.elsewhere) if row['sys_id'] in self.chosen]
        self._client.run_javascript(
            f'window.catTicks && window.catTicks.set({json.dumps(shown)}, {json.dumps(self._whole())})')

    def starred(self, sys_id: str) -> None:
        """It is in one of the reader's lists now."""
        for row in self.rows:
            if row['sys_id'] == sys_id:
                row['starred'] = True
        self._client.run_javascript(
            f"document.querySelectorAll('.cat-list [data-id={json.dumps(sys_id)}] .cat-star i')"
            f".forEach(i => {{ i.textContent = 'star' }})")

    def bring_into_view(self, sys_id: str) -> None:
        """Scroll to a manuscript of the list and mark it: the one the window showed last."""
        self._client.run_javascript(f'setTimeout(() => window.catAt && catAt.go({json.dumps(sys_id)}), 80)')

    def come_back(self) -> None:
        """The reader is on this list again: at the manuscript they were at."""
        self._client.run_javascript('setTimeout(() => window.catAt && catAt.back(), 120)')


class ViewSwitch:
    """The three views side by side, and the images' two size buttons beside them."""

    def __init__(self, listed: ManuscriptList):
        self._list = listed
        self._buttons = {}
        with ui.element('div').classes('cat-views cat-wide-only').props(
                f'role=group data-tour=identification-list aria-label="{tr("View")}"'):
            for view, icon, name in VIEWS:
                self._buttons[view] = ui.button(tr(name), icon=icon, on_click=lambda v=view: self.choose(v), color=None).props(
                    f'flat dense no-caps title="{tr(name)}" aria-label="{tr(name)}"').classes('cat-view').mark(f'catalog-view-{view}')
        with ui.element('div').classes('cat-sizes cat-wide-only') as self._sizes:
            self._smaller = self._size('photo_size_select_small', 'Smaller images', -1)
            self._larger = self._size('photo_size_select_large', 'Larger images', 1)
        self.say()

    def _size(self, icon: str, name: str, by: int) -> ui.button:
        def step():
            self._list.step_size(by)
            self.say()
        return ui.button(icon=icon, on_click=step).props(f'flat round dense size=sm aria-label="{tr(name)}"').tooltip(tr(name))

    def choose(self, view: str) -> None:
        self._list.choose_view(view)
        self.say()

    def menu_entries(self) -> None:
        """The views in a phone's menu, which has no room for the buttons."""
        for view, icon, name in VIEWS:
            with ui.menu_item(on_click=lambda v=view: self.choose(v)).classes('items-center'):
                with ui.item_section().props('avatar').classes('cat-menu-icon'):
                    ui.icon(icon, size='20px')
                ui.item_section(tr(name))

    def say(self) -> None:
        for view, button in self._buttons.items():
            button.classes(add='is-on') if view == self._list.view else button.classes(remove='is-on')
            button.props(f'aria-pressed={"true" if view == self._list.view else "false"}')
        self._sizes.set_visibility(self._list.view == 'gallery')
        self._sizes.props(f'aria-label="{tr(SIZE_LABELS[self._list.size])}"')
        self._smaller.set_enabled(self._list.size != SIZES[0])
        self._larger.set_enabled(self._list.size != SIZES[-1])
