# -*- coding: utf-8 -*-
"""Browse by Identification: the manuscripts listed, in one of three views, and the ones ticked.

* **Image and text** (the default): a card for each, with its image, what the catalogue or PGP says it
  is, and the first line of its text;
* **Images**: the images alone, in four sizes, with the shelfmark and what it is under each;
* **Table**: a line for each.

The views and sizes are the shelf picker's (``shared/shelfmark_tree_rows.py``), and so is the way the
images are fetched: a few at a time, when they come into sight.

``ManuscriptList`` draws them and keeps the ticked ones (``chosen``), over pages and lists, until they
are cleared. A tick is the browser's own box: it is on at once, and the page hears of it; what the page
changes itself (all, none, the window's tick) it sets on every box that shows that manuscript
(``catTicks``). What is done with them: ``web/pages/catalog_chosen.py``.

The rows' HTML is written here (``card_html``, ``tile_html``), every value escaped, and one listener
on the list's box takes the presses (``PRESS_JS``): fifty rows of page elements would be a thousand.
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
from web.pages.catalog_filters import END, LTR
from web.safe_storage import safe_user_get, safe_user_set
from web.tool_icons import tool_icon, tool_icon_html
from web.translations import tr
from web.verbatim import ATTR as VERBATIM_ATTR

logger = logging.getLogger(__name__)

STORAGE_KEY = 'catalog_browse_view'
#: The views: the shared key, the icon and what it is called here.
VIEWS = (('list', 'view_list', 'Image and text'), ('gallery', 'grid_view', 'Images'), ('table', 'table_rows', 'Table'))
assert {key for key, _icon, _name in VIEWS} == set(VIEW_LABELS)
#: How many of a manuscript's domains a card names.
DOMAINS_SHOWN = 2


# ── What a row says ─────────────────────────────────────────────────

def name_domains(listed: list, fjms: Any) -> None:
    """Say of which domain a row's "Other" is, by the name that lists it (``qualify_domain_name``).
    ``fjms``'s records are read only for the rows that have one."""
    unclear = [r for r in listed if AMBIGUOUS_CHILD_DOMAINS.intersection(r.get('domains') or ())]
    known = fjms.get_domains_for_sys_ids([r['sys_id'] for r in unclear]) if unclear else {}
    for r in unclear:
        r['domains'] = list(dict.fromkeys(qualify_domain_name(d['domain'], d['parent_domain'])
                                          for d in known.get(r['sys_id'], ()))) or r['domains']


def read_rows(listed: list, lang: str, *, domain_name: Callable, chosen_domain: str = '',
              meta_mgr: Any = None, page_count: Any = None, page_texts: Any = None, bare: bool = False) -> list:
    """A row for each manuscript of ``FjmsService.get_browse_results``. Blocking; call it off the event loop.

    ``domain_name(domain)``: a domain's name in the reader's language; the one the list is of
    (``chosen_domain``) comes first. ``bare``: only what *listed* itself says, reading nothing."""
    details = {} if bare else row_details([r.get('sys_id') for r in listed], lang, meta_mgr=meta_mgr,
                                          page_count=page_count, page_texts=page_texts)
    rows = []
    for r in listed:
        sid = r.get('sys_id', '')
        shelfmark = library = ''
        if meta_mgr is not None and not bare:
            try:
                shelfmark = meta_mgr.get_meta_for_id(sid)[0] or ''
                library = meta_mgr.get_library_for_id(sid) or ''
            except Exception:   # noqa: BLE001 -- the row by its number
                logger.debug('catalog rows: %s has no shelfmark', sid, exc_info=True)
        in_hebrew, in_english = r.get('title_heb') or '', r.get('title') or ''
        title = (in_hebrew or in_english) if lang == 'he' else (in_english or in_hebrew)
        domains = sorted(r.get('domains') or [], key=lambda d: (d != chosen_domain, d))
        # The copy span over the records ('944–1100'), else the year the first one begins.
        date = str((r['copy_span'] if 'copy_span' in r else r.get('copy_date')) or '')
        found = details.get(sid) or {}
        row = {
            'sys_id': sid, 'shelfmark': (shelfmark or sid).strip(), 'library': library,
            'domains': [(domain, domain_name(domain)) for domain in domains],
            'identification': ' - '.join(part for part in (r.get('author') or '', title) if part),
            'catalogued': r.get('catalogued') is not False, 'date': date,
            'about': about(found, lang), 'text': found.get('snippet') or '',
            'printed': bool(found.get('printed')), 'pgp': bool(found.get('pgp')), 'starred': False,
        }
        row['domain'] = ', '.join(shown for _domain, shown in row['domains'])
        rows.append(row)
    return rows


# ── The rows as HTML ────────────────────────────────────────────────

#: Every box that shows a manuscript's tick, and the one over the list that says all, some or none.
TICKS_JS = '''<script>
(() => {
  if (window.catTicks) return;
  const boxes = () => [...document.querySelectorAll('.cat-list .cat-tick')];
  const head = () => {
    const all = document.querySelector('.cat-tick-all'); if (!all) return;
    const b = boxes(), on = b.filter(x => x.checked).length;
    all.checked = on > 0 && on === b.length; all.indeterminate = on > 0 && on < b.length;
  };
  let on = new Set();
  // The table's boxes are drawn again with every change of the page: each asks on its way in.
  const drawn = (b) => { b.checked = on.has(b.dataset.id); };
  window.catTicks = {head, drawn, set: (ids) => {
    on = new Set(ids);
    document.querySelectorAll('.cat-tick').forEach(drawn);
    head();
  }};
  // The window's arrow keys leave a box that has the focus alone: one ticked with the mouse gives it up.
  document.addEventListener('click', (e) => {
    if (e.detail && e.target.matches && e.target.matches('.qv-card .cat-tick')) e.target.blur();
  });
  document.addEventListener('change', (e) => {
    if (!e.target.matches || !e.target.matches('.cat-tick')) return;
    on[e.target.checked ? 'add' : 'delete'](e.target.dataset.id);
    document.querySelectorAll('.cat-tick').forEach(drawn);
    head();
  });
})();
</script>'''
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


def _attr(value) -> str:
    return html.escape(str(value or ''), quote=True)


def _icon(name: str) -> str:
    return f'<i class="q-icon notranslate material-icons" aria-hidden="true">{_attr(name)}</i>'


def tick_html(row: dict, on: bool) -> str:
    return (f'<input type="checkbox" class="cat-tick" data-id="{_attr(row["sys_id"])}"{" checked" if on else ""} '
            f'aria-label="{_attr(tr("Select {}").format(row["shelfmark"]))}">')


def image_html(row: dict, width: int) -> str:
    src = thumbnail_src(row['sys_id'], row['shelfmark'], width)
    img = f'<img class="stp-lazy" data-src="{_attr(src)}" alt="">' if src else ''
    return (f'<div class="cat-im stp-thumb{"" if src else " stp-noimg"}">{img}'
            f'<i class="q-icon notranslate material-icons cat-im-none" aria-hidden="true">image_not_supported</i></div>')


def _shelfmark_html(row: dict) -> str:
    return (f'<button type="button" class="cat-sm" data-act="open" dir="ltr" {VERBATIM_ATTR}>'
            f'{html.escape(row["shelfmark"])}</button>')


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


def card_html(row: dict, on: bool = False) -> str:
    """Image and text: one manuscript."""
    sid = _attr(row['sys_id'])
    text = (f'<div class="cat-text" dir="rtl" {VERBATIM_ATTR}>{html.escape(row["text"])}</div>' if row['text'] else '')
    star = 'star' if row['starred'] else 'star_border'
    return (
        f'<article class="cat-item" data-id="{sid}">{tick_html(row, on)}{image_html(row, THUMB_WIDTH["m"])}'
        f'<div class="cat-bd"><div class="cat-head">{_shelfmark_html(row)}<div class="cat-badges">{_badges(row)}</div>'
        f'<div class="cat-icons">'
        f'<button type="button" data-act="open" title="{_attr(tr("Quick View"))}" aria-label="{_attr(tr("Quick View"))}">'
        f'{_icon("visibility")}</button>'
        f'<a href="/browse?sys_id={sid}" title="{_attr(tr("Browse by Shelfmark"))}" '
        f'aria-label="{_attr(tr("Browse by Shelfmark"))}">{tool_icon_html("shelf")}</a>'
        f'<button type="button" class="cat-star" data-act="star" title="{_attr(tr("Add to List"))}" '
        f'aria-label="{_attr(tr("Add to List"))}">{_icon(star)}</button>'
        f'</div></div>{_about(row, "div")}{text}</div></article>')


def tile_html(row: dict, on: bool = False, size: str = 'm') -> str:
    """Images: one manuscript."""
    library = f' <span class="cat-lib" dir="ltr">{html.escape(row["library"])}</span>' if row['library'] else ''
    return (f'<article class="cat-tile" data-id="{_attr(row["sys_id"])}">{tick_html(row, on)}'
            f'{image_html(row, THUMB_WIDTH[size])}<div class="cat-cap">{_shelfmark_html(row)}{library}'
            f'{_about(row, "small")}</div></article>')


class ManuscriptList:
    """The list's box, its view, and what is ticked. ``build`` draws the box where it is called.

    ``on_press(act, row, value)``: a row pressed -- ``open`` it, ``star``, only its ``library``, only
    one ``domain``. ``on_chosen()``: the ticked ones changed."""

    def __init__(self, *, on_press: Callable, on_chosen: Callable):
        self.rows: list = []
        self.chosen: dict = {}                  # sys_id -> its row, in the order ticked
        self.view, self.size = read_choice(safe_user_get(STORAGE_KEY))
        self._on_press, self._on_chosen = on_press, on_chosen
        self.box = None
        self._client = ui.context.client
        ui.add_head_html(TICKS_JS)

    def build(self) -> 'ManuscriptList':
        self.box = ui.element('div').classes('cat-list').mark('catalog-list')
        self.box.on('click', self._pressed, js_handler=PRESS_JS)
        self.box.on('change', self._ticked, js_handler=TICK_JS)
        return self

    # -- drawing --------------------------------------------------------------------------------

    def show(self, rows: list) -> None:
        self.rows = rows
        self.draw()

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
        self._client.run_javascript(f'setTimeout(() => window.catTicks && window.catTicks.head(), 60);{THUMBS_JS}')

    def say(self, icon: str, text: str, retry: Optional[Callable] = None) -> None:
        """No list to show, and why."""
        self.rows = []
        self.box.clear()
        with self.box, ui.column().classes('w-full items-center py-12'):
            ui.icon(icon).classes('text-5xl mb-4').style('color: var(--text-muted)')
            ui.label(text).classes('text-lg').style('color: var(--text-secondary)')
            if retry is not None:
                ui.button(tr('Retry'), icon='refresh', on_click=retry).props('flat no-caps')
        self._client.run_javascript('setTimeout(() => window.catTicks && window.catTicks.head(), 60)')

    def _table(self) -> None:
        cell = 'overflow: hidden; text-overflow: ellipsis; white-space: nowrap'
        columns = [
            {'name': 'actions', 'label': '', 'field': 'sys_id', 'align': 'left', 'style': 'width: 92px',
             'headerStyle': 'width: 92px'},
            *({'name': name, 'label': tr(label), 'field': name, 'align': 'left', 'sortable': True,
               'style': f'{width}{cell}', 'headerStyle': width}
              for name, label, width in (
                  ('shelfmark', 'Shelfmark', 'width: 22%; '), ('library', 'Library', 'width: 66px; '),
                  ('domain', 'Domain', ''), ('identification', 'Identification', ''),   # these two share the rest
                  ('date', 'Date', 'width: 88px; '))),
        ]
        kept = ('sys_id', 'shelfmark', 'library', 'domain', 'date', 'printed')
        rows = []
        for row in self.rows:
            known = row['identification'] if row['catalogued'] else tr('No catalogue record')
            rows.append({**{k: row[k] for k in kept}, 'identification': known,
                         'select': tr('Select {}').format(row['shelfmark']),
                         # a phone's card has these three on its second line
                         'second': ' · '.join(part for part in (row['domain'], known, row['date'] and f'{LTR}{row["date"]}{END}')
                                              if part)})
        table = ui.table(columns=columns, rows=rows, row_key='sys_id').classes('w-full catalog-browse-table').props(
            'flat bordered dense').mark('catalog-table')
        table.add_slot('body', f'''
            <q-tr :props="props" class="cursor-pointer cat-row" :data-id="props.row.sys_id">
                <q-td v-for="col in props.cols" :key="col.name" :props="props" :class="'cat-cell-' + col.name"
                    :title="col.name === 'actions' ? null : col.value">
                    <template v-if="col.name === 'actions'">
                        <input type="checkbox" class="cat-tick" :data-id="props.row.sys_id"
                            @vue:mounted="(v) => v.el.ownerDocument.defaultView.catTicks?.drawn(v.el)"
                            :aria-label="props.row.select">
                        <q-btn flat round dense size="sm" icon="visibility" data-act="open"
                            aria-label="{_attr(tr('Quick View'))}" title="{_attr(tr('Quick View'))}" />
                        <q-btn flat round dense size="sm" icon="{tool_icon('shelf')}" type="a"
                            :href="'/browse?sys_id=' + props.row.sys_id"
                            aria-label="{_attr(tr('Browse by Shelfmark'))}" title="{_attr(tr('Browse by Shelfmark'))}" />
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

    def _ticked(self, event):
        args = event.args if isinstance(event.args, dict) else {}
        row = self.row(args.get('id'))
        if row is not None:
            self.tick([row], bool(args.get('on')), shown=True)

    def tick(self, rows: list, on: bool, *, shown: bool = False) -> None:
        """Tick these, or no longer; ``shown``: the box pressed says so already."""
        for row in rows:
            if on:
                self.chosen[row['sys_id']] = row
            else:
                self.chosen.pop(row['sys_id'], None)
        if not shown:
            self.set_boxes()
        self._on_chosen()

    def tick_page(self, on: bool) -> None:
        self.tick(self.rows, on)

    def clear(self) -> None:
        self.chosen.clear()
        self.set_boxes()
        self._on_chosen()

    def set_boxes(self) -> None:
        """Every box that shows a tick says what is chosen."""
        self._client.run_javascript(f'window.catTicks && window.catTicks.set({json.dumps(list(self.chosen))})')

    def starred(self, sys_id: str) -> None:
        """It is in one of the reader's lists now."""
        for row in self.rows:
            if row['sys_id'] == sys_id:
                row['starred'] = True
        self._client.run_javascript(
            f"document.querySelectorAll('.cat-list [data-id={json.dumps(sys_id)}] .cat-star i')"
            f".forEach(i => {{ i.textContent = 'star' }})")

    def bring_into_view(self, sys_id: str) -> None:
        """Scroll to a manuscript of the list and mark it for a moment: the one the window showed last."""
        self._client.run_javascript(
            f"setTimeout(() => {{ const r = document.querySelector('.cat-list [data-id={json.dumps(sys_id)}]:not(input)');"
            f" if (!r) return; r.scrollIntoView({{block: 'nearest'}}); r.classList.add('is-last');"
            f" setTimeout(() => r.classList.remove('is-last'), 2500); }}, 80)")


class ViewSwitch:
    """The three views side by side, and the images' two size buttons beside them."""

    def __init__(self, listed: ManuscriptList):
        self._list = listed
        self._buttons = {}
        with ui.element('div').classes('cat-views cat-wide-only').props(f'role=group aria-label="{tr("View")}"'):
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
