# -*- coding: utf-8 -*-
"""``/whats-new``: what is new since a version, then every version since 9.0.0.

- **The version** is the address's (``?since=12.4.0``), else the one this reader last saw
  (``web/whats_new.py``), else the release before the newest with something to see. Earlier and Later
  move it one step (``rules.steps``), plain links that need no connection to the server; an address
  with an unknown version falls back quietly.
- **Things to see**: a card for each change that can be pointed at (``shared/whats_new_stops.py``),
  with a link that shows it in its place, and the tour that visits them.
- **Every change**: all the releases (``shared/whats_new_history.py``), each closed but the newest.
  They are all in the page whatever the version, and ``#v12.4.0`` opens its release: the browser
  opens a ``<details>`` when the address names something inside it, so the id is on the content.
"""
from __future__ import annotations

import html
import re
from typing import Optional, Sequence

from nicegui import ui

from shared import whats_new_gains, whats_new_tour as rules
from shared.whats_new_history import CATEGORY_LABELS, app_note, localize, releases, version_key
from shared.whats_new_tour import AREAS, Stop, area_label, in_language, long_date
from web import whats_new
from web.components.info_page import info_h2, info_hero, info_page
from web.components.typography import h3
from web.components.whats_new_sign import capture_opened, page_signs
from web.tool_icons import tool_icon
from web.translations import get_language, is_rtl, tr

RELEASE_CLASS = 'gs-wn-release'

STYLES = '''
.gs-wn-since { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 10px; margin-top: 16px; }
.gs-wn-since b { font-weight: 600; color: var(--text-primary); }
.gs-wn-step {
    display: inline-flex; align-items: center; min-height: 44px; padding: 0 18px; border-radius: 10px; font-weight: 700;
    text-decoration: none; background: var(--bg-card); border: 1px solid var(--border-light); color: var(--text-muted);
}
.gs-info a.gs-wn-step { color: var(--primary-700); border-color: color-mix(in srgb, var(--primary-600) 45%, var(--border-light)); }
.gs-wn-step[href]:hover { background: color-mix(in srgb, var(--primary-600) 10%, var(--bg-card)); }
.gs-wn-step[aria-disabled] { opacity: .55; }
.gs-wn-step[href]:focus-visible,
.gs-wn-release > summary:focus-visible { outline: 2px solid var(--primary-600); outline-offset: 2px; }
.gs-wn-area { font-size: .82rem; font-weight: 600; color: var(--text-muted); }
.gs-wn-was { font-size: .85rem; color: var(--text-muted); }
.gs-wn-nothing { margin: 28px 0 0; font-size: 1.05rem; color: var(--text-secondary); }
.gs-wn-releases { display: flex; flex-direction: column; gap: 10px; }
.gs-wn-release { background: var(--bg-card); border: 1px solid var(--border-light); border-radius: 12px; }
.gs-wn-release > summary {
    display: grid; grid-template-columns: auto 1fr auto; align-items: baseline; column-gap: 14px;
    min-height: 44px; padding: 12px 18px; border-radius: 12px; cursor: pointer; list-style: none;
}
.gs-wn-release > summary::-webkit-details-marker { display: none; }
.gs-wn-release > summary::after {
    content: '+'; content: '+' / ''; grid-column: 3; grid-row: 1; font-size: 1.25rem; line-height: 1; color: var(--primary-700);
}
.gs-wn-release[open] > summary::after { content: '\\2212'; content: '\\2212' / ''; }
.gs-wn-release > summary:hover { background: color-mix(in srgb, var(--primary-600) 6%, transparent); }
.gs-wn-release h3 { margin: 0; font-size: 1.05rem; line-height: 1.4; font-weight: 700; color: var(--text-primary); }
.gs-wn-date { font-size: .85rem; color: var(--text-muted); }
.gs-wn-title { grid-column: 1 / 3; font-size: .95rem; line-height: 1.5; color: var(--text-secondary); }
/* The header is fixed over an anchor jumped to, and the release's own line is above it. */
.gs-info .gs-wn-body[id] { scroll-margin-top: 170px; }
.gs-wn-body { padding: 0 18px 16px; }
.gs-wn-cat { margin-top: 8px; font-size: .9rem; font-weight: 700; color: var(--primary-700); }
.gs-wn-items { margin: 4px 0 0; padding-inline-start: 20px; display: flex; flex-direction: column; gap: 6px; list-style: disc; }
.gs-wn-items li { display: list-item; font-size: .95rem; line-height: 1.65; color: var(--text-secondary); }
.gs-wn-app {
    display: inline-block; margin-inline-start: 6px; padding: 0 8px; border-radius: 999px; font-size: 12px;
    white-space: nowrap; color: var(--text-secondary); background: var(--bg-tertiary); border: 1px solid var(--border-light);
}
[data-theme="dark"] .gs-wn-cat, [data-theme="dark"] .gs-info a.gs-wn-step,
[data-theme="dark"] .gs-wn-release > summary::after { color: var(--primary-300); }
/* A release's main item, over the other cards */
.gs-wn-main {
    margin-bottom: 14px; padding: 18px 22px 20px; border-radius: 14px; background: var(--bg-card);
    border: 1px solid color-mix(in srgb, var(--primary-600) 45%, var(--border-light)); border-inline-start-width: 5px;
}
.gs-wn-main h3 { margin: 2px 0 6px; font-size: 1.35rem; line-height: 1.35; font-weight: 800; color: var(--text-primary); }
.gs-wn-main p { margin: 0; max-width: 78ch; font-size: 1rem; line-height: 1.65; color: var(--text-secondary); }
.gs-wn-main bdi { white-space: nowrap; }
.gs-wn-figures { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px 22px; margin: 16px 0; }
.gs-wn-figures dt { font-size: 1.25rem; line-height: 1.25; font-weight: 800; color: var(--primary-700); }
.gs-wn-figures dd { margin: 4px 0 0; font-size: .92rem; line-height: 1.5; color: var(--text-secondary); }
.gs-wn-example { margin: 0 0 14px; padding: 12px 16px; border-radius: 10px; background: var(--bg-tertiary); }
.gs-wn-example h4 { margin: 0 0 6px; font-size: .92rem; line-height: 1.4; font-weight: 700; color: var(--text-primary); }
.gs-wn-example dl { display: grid; grid-template-columns: max-content fit-content(100%); gap: 4px 18px; align-items: baseline; margin: 0 0 6px; }
.gs-wn-example dt { font-size: .82rem; color: var(--text-muted); }
.gs-wn-example dd { margin: 0; font-size: 1.15rem; line-height: 1.6; text-align: start; color: var(--text-primary); }
.gs-wn-example mark { background: none; color: inherit; font-weight: 700; border-bottom: 2px solid var(--text-muted); }
.gs-wn-example div:last-of-type mark { border-bottom-color: var(--primary-600); }
.gs-wn-example dl > div { display: contents; }
.gs-wn-gained { margin: 0 0 14px; }
.gs-wn-gained h4 { margin: 0 0 4px; font-size: 1.05rem; line-height: 1.4; font-weight: 700; color: var(--text-primary); }
.gs-wn-gained ul { margin: 0; padding: 0; list-style: none; }
.gs-wn-gained li { padding: 10px 0; border-top: 1px solid var(--border-light); }
.gs-wn-gained b { font-weight: 700; color: var(--text-primary); }
.gs-wn-gained li > p { font-size: .95rem; }
.gs-wn-looks { display: flex; flex-wrap: wrap; gap: 4px 16px; }
.gs-wn-looks a { display: inline-flex; align-items: center; min-height: 28px; font-size: .92rem; font-weight: 600; }
@media (pointer: coarse) { .gs-wn-looks a { min-height: 44px; } }
.gs-wn-main .gs-wn-note { font-size: .85rem; line-height: 1.6; color: var(--text-muted); }
.gs-wn-main .gs-home-tool-link { margin-top: 12px; }
[data-theme="dark"] .gs-wn-figures dt { color: var(--primary-300); }
@media (max-width: 640px) {
    .gs-wn-main { padding: 14px 16px 16px; }
    .gs-wn-figures { grid-template-columns: 1fr; }
    .gs-wn-example dl { grid-template-columns: 1fr; gap: 0; }
    .gs-wn-example dd { margin-bottom: 6px; }
    .gs-wn-release > summary { padding: 10px 14px; }
    .gs-wn-body { padding: 0 14px 14px; }
}
'''


def listed_version(versions: Sequence[str], asked: str) -> str:
    """The version of *versions* (newest first) that *asked* means: itself, or the nearest one
    below it (a release with nothing a reader sees is not listed), or the oldest."""
    return next((version for version in versions if version_key(version) <= version_key(asked)), versions[-1])


def _since_line(history: list[dict], since: str, around: tuple[str, str], lang: str) -> None:
    """The version, between the steps *around* it: the earlier one and the later, '' for none."""
    def step(version: str, words: str, shown: str) -> str:
        if not version:
            return f'<span class="gs-wn-step" aria-disabled="true">{html.escape(shown)}</span>'
        said = html.escape(f'{words}: {tr("Since version")} {version}')
        return (f'<a class="gs-wn-step" rel="nofollow" href="{whats_new.PAGE}?{whats_new.SINCE_PARAM}={version}" '
                f'title="{said}" aria-label="{said}">{html.escape(shown)}</a>')

    back, forward = ('→', '←') if is_rtl() else ('←', '→')
    earlier, later = tr('Earlier'), tr('Later')
    [day] = [release['date'] for release in history if release['version'] == since]
    ui.html(f'<nav class="gs-wn-since" aria-label="{html.escape(tr("Since version"))}">'
            + step(around[0], earlier, f'{back}\u00a0{earlier}')
            + f'<b>{html.escape(tr("Since version"))} {since} · {html.escape(long_date(day, lang))}</b>'
            + step(around[1], later, f'{later}\u00a0{forward}') + '</nav>', sanitize=False)


def _said(text: str) -> str:
    """*text* as HTML, the names of the automatic texts whole and in their own direction."""
    return re.sub(r'MiDRASH-(?:v0\.8|Dicta)', r'<bdi>\g<0></bdi>', html.escape(text, quote=False))


def _show_me(stop: Stop, title: str, since: str, *, whole_card: bool = True) -> None:
    """The tour of all the cards on the page, from this one. *whole_card*: its card is all of it the link;
    only for a positioned card (``.gs-home-tool``), as the link would else lie over the whole page."""
    link = ui.link(f"{tr('Show me')}\u00a0{'←' if is_rtl() else '→'}", whats_new.stop_href(stop, since, whole=True))
    link.classes('gs-home-tool-link gs-home-tool-main' if whole_card else 'gs-home-tool-link').props('rel=nofollow')
    link.props['aria-label'] = tr('Show me: {title}').format(title=title)


def _gains(stop: Stop, found: list[Stop], lang: str, since: str) -> str:
    """Everything that was improved in the texts: each with its number in this server's data and the places to look
    at, which open in the tour. '' where there is nothing to list."""
    arrow, rows = '←' if is_rtl() else '→', []
    for one in whats_new_gains.shown(stop.main):
        links = [(in_language(look.label, lang), whats_new.stop_href(stop, since, whole=True, look=look))
                 for look in one.looks]
        links += [(tr('Show me'), whats_new.stop_href(other, since, whole=True)) for other in found if other.key == one.gain.stop]
        places = ''.join(f'<a rel="nofollow" href="{html.escape(href)}"><span dir="auto">{html.escape(label)}</span>'
                         f'\u00a0{arrow}</a>' for label, href in links)
        rows.append(f'<li><p><b>{_said(one.title(lang))}.</b> {_said(in_language(one.gain.text, lang))}</p>'
                    + (f'<div class="gs-wn-looks">{places}</div>' if places else '') + '</li>')
    if not rows:
        return ''
    return (f'<div class="gs-wn-gained"><h4>{_said(in_language(stop.main.gained, lang))}</h4>'
            f'<ul>{"".join(rows)}</ul></div>')


def _main_item(stop: Stop, found: list[Stop], lang: str, since: str) -> None:
    """The card of a release's main item: what was gained in figures, one line before and after, and the list of all
    that was improved. *found*: every stop on the page."""
    main, title = stop.main, in_language(stop.title, lang)
    figures = ''.join(f'<div><dt>{_said(in_language(figure, lang))}</dt><dd>{_said(in_language(what, lang))}</dd></div>'
                      for figure, what in main.figures)
    lines = ''.join(
        f'<div><dt>{_said(name)}</dt><dd dir="rtl" lang="he">'
        + ''.join(f'<mark>{html.escape(piece)}</mark>' if differs else html.escape(piece)
                  for piece, differs in rules.marked(line)) + '</dd></div>'
        for name, line in main.lines)
    notes = ''.join(f'<p class="gs-wn-note"><b>{_said(in_language(heading, lang))}.</b> {_said(in_language(text, lang))}</p>'
                    for heading, text in main.notes)
    with ui.element('section').classes('gs-wn-main').mark(f'whats-new-card-{stop.key}'):
        ui.label(tr(area_label(stop.area, 'web'))).classes('gs-wn-area')
        h3(title)
        ui.html(f'<p>{_said(in_language(stop.text, lang))} {_said(in_language(main.more, lang))}</p>'
                f'<dl class="gs-wn-figures">{figures}</dl>'
                f'<div class="gs-wn-example"><h4>{_said(in_language(main.example, lang))}</h4><dl>{lines}</dl>'
                f'<p>{_said(in_language(main.meaning, lang))}</p></div>{_gains(stop, found, lang, since)}{notes}',
                sanitize=False)
        _show_me(stop, title, since, whole_card=False)      # a text to read and to copy from


def _cards(found: list[Stop], lang: str, since: str) -> None:
    """*found*, what is new since *since*: the main items, then a card for each other stop, area by area."""
    mains, others = rules.main_first(found)
    for stop in mains:
        _main_item(stop, found, lang, since)
    with ui.element('div').classes('gs-info-tools'):
        for area, inside in rules.by_area(others):
            for stop in inside:
                title = in_language(stop.title, lang)
                with ui.element('div').classes('gs-home-tool gs-wn-card').mark(f'whats-new-card-{stop.key}'):
                    ui.icon(tool_icon(AREAS[area].icon)).props('aria-hidden=true').classes('gs-home-tool-icon')
                    ui.label(tr(area_label(area, 'web'))).classes('gs-wn-area')
                    h3(title, classes='gs-home-tool-name')
                    ui.label(in_language(stop.text, lang)).classes('gs-home-tool-desc')
                    if stop.was:
                        ui.label(tr('Before: {place}').format(place=in_language(stop.was, lang))).classes('gs-wn-was')
                    _show_me(stop, title, since)


def _release(release: dict, lang: str, *, is_open: bool) -> None:
    view = localize(release, lang)
    with ui.element('details').classes(RELEASE_CLASS) as block:
        if is_open:
            block.props('open')
        with ui.element('summary'):
            h3(tr('Version {version}').format(version=view['version']))
            ui.label(long_date(view['date'], lang)).classes('gs-wn-date')
            ui.label(view['title']).classes('gs-wn-title')
        with ui.element('div').classes('gs-wn-body').props(f'id=v{view["version"]}'):
            for category, items in view['sections']:
                ui.label(tr(CATEGORY_LABELS[category])).classes('gs-wn-cat')
                with ui.element('ul').classes('gs-wn-items'):
                    for item in items:
                        with ui.element('li'):
                            ui.label(item['text']).style('display:inline')
                            note = app_note(item['apps'])
                            if note:
                                ui.label(tr(note)).classes('gs-wn-app')


def create_whats_new_page(since: Optional[str] = None) -> None:
    """The page body (the route in web/main.py adds the head and the layout). *since*: the
    version the address asks for, as it came."""
    lang, news = get_language(), page_signs().news
    history = releases()
    versions = [release['version'] for release in history]
    own = listed_version(versions, news.since)
    asked = whats_new.version_asked(since)
    chosen = listed_version(versions, asked) if asked else own
    found = rules.newer_than(news.shown, chosen)
    steps, _more = news.tour_since(chosen)
    around = rules.steps(news.shown, versions, chosen, own)
    if since is None:
        capture_opened()
    ui.add_css(STYLES)
    with info_page('whats-new-page'):
        with info_hero(tr("What's new"), tr('The changes you can see, each shown in its place, then every change.')):
            _since_line(history, chosen, around, lang)
            if len(steps) > 1:
                arrow = '←' if is_rtl() else '→'
                ui.link(f"{tr('Take the tour ({n} stops)').format(n=len(steps))}\u00a0{arrow}",
                        whats_new.stop_href(steps[0], chosen)).classes('gs-info-go').props('rel=nofollow').mark(
                    'whats-new-tour')
        if found:
            info_h2(tr('Things to see'))
            _cards(found, lang, chosen)
        else:
            ui.label(tr('Nothing new to see since version {version}.').format(version=chosen)).classes('gs-wn-nothing')
            if around[0]:
                info_h2(tr('The latest changes'))
                _cards(rules.newer_than(news.shown, around[0]), lang, around[0])

        after = [release for release in history if version_key(release['version']) > version_key(chosen)]
        earlier = history[len(after):] if after else []
        for heading, listed in ((tr('Every change'), after or history), (tr('Earlier versions'), earlier)):
            if listed:
                info_h2(heading)
                with ui.element('div').classes('gs-wn-releases'):
                    for release in listed:
                        _release(release, lang, is_open=release is history[0])
