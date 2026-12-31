# -*- coding: utf-8 -*-
"""What a tour's page adds to its head: the steps, the styles and the script.

Only a page opened by a tour's address has them (``web/whats_new.py::open_page`` reads the
address). The steps are JSON the script reads (``web/static/js/whats_new_tour.js``): every word in
the page's language, every address already joined. The strip and the ring are the script's; their
look is here, in the theme's variables. Where the reader put the tour aside, every page loads the small
tab that leads back to it (``tab_head_html``, ``web/static/js/whats_new_tab.js``).
"""
from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path

from shared.whats_new_tour import AREAS, Stop, area_label, in_language, look_open
from web.language_address import localized_href
from web.tool_icons import tool_icon_html
from web.translations import get_language, tr, using_language
from web.whats_new import PAGE, PageNews, look_address, page_href, stop_href

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'whats_new_tour.js'
_TAB_PATH = _JS_PATH.with_name('whats_new_tab.js')

#: Why a control may not be on the page, by the stop's ``state``.
MISSING = {
    '': 'This is not on the screen right now.',
    'page': 'Open a manuscript to see this.',
    'results': 'Run a search to see this.',
    'account': 'Sign in to see this.',
}

#: The tab's look, which every page needs once the tour is put aside. On the right in both languages, away
#: from the side menu; the chip of How to cite, there too, stands over it.
TAB_STYLES = '''
.gs-tour-tab {
    position: fixed; z-index: 5000; right: 12px; bottom: calc(12px + var(--phone-bar-room, 0px));
    display: flex; align-items: center; overflow: hidden; border-radius: 999px; font-size: .88rem; font-weight: 600;
    background: var(--bg-card); box-shadow: var(--shadow-lg);
    border: 1px solid color-mix(in srgb, var(--primary-600) 45%, var(--border-light));
}
.gs-tour-tab > * {
    display: inline-flex; align-items: center; min-height: 2.25rem; padding: 0; border: 0; background: none;
    font: inherit; text-decoration: none; cursor: pointer; color: var(--primary-700);
}
.gs-tour-tab-open { padding-inline: 1rem .5rem !important; }
.gs-tour-tab-close { padding-inline: .5rem .9rem !important; color: var(--text-secondary) !important; }
.gs-tour-tab > :hover { background: color-mix(in srgb, var(--primary-600) 10%, transparent); }
.gs-tour-tab > :focus-visible { outline: 2px solid var(--primary-600); outline-offset: -3px; border-radius: 999px; }
[data-theme="dark"] .gs-tour-tab-open { color: var(--primary-300); }
@media (pointer: coarse) { .gs-tour-tab > * { min-height: 44px; min-width: 44px; } }
body.gs-tour-on .citation-chip { bottom: calc(14px + var(--gs-tour-room, 0px) + var(--phone-bar-room, 0px)) !important; }
'''

STYLES = '<style>' + TAB_STYLES + '''
.gs-tour {
    position: fixed; z-index: 5000; right: 12px; width: min(24rem, calc(100vw - 24px));
    bottom: calc(12px + var(--phone-bar-room, 0px)); max-height: max(40vh, 12.5rem);
    display: flex; flex-direction: column; gap: .3rem; padding: .6rem .85rem .75rem;
    color: var(--text-primary); background: var(--bg-card);
    border: 1px solid color-mix(in srgb, var(--primary-600) 45%, var(--border-light));
    border-radius: 14px; box-shadow: var(--shadow-lg);
}
.gs-tour[hidden] { display: none; }
.gs-tour-top { display: flex; align-items: center; gap: .15rem; }
.gs-tour-area { display: inline-flex; margin-inline-end: .4rem; font-size: 1.25rem; color: var(--primary-700); }
.gs-tour-area .q-icon { font-size: 1.25rem; width: 1em; height: 1em; }
.gs-tour-area svg { width: 1em; height: 1em; }
.gs-tour-count { font-size: .85rem; font-variant-numeric: tabular-nums; color: var(--text-secondary); }
.gs-tour .gs-tour-btn.gs-tour-small { min-width: 2rem; min-height: 2rem; padding: 0; border-color: transparent; color: var(--text-secondary); }
.gs-tour-title { flex: 1; margin: 0; font-size: 1rem; line-height: 1.35; font-weight: 700; text-align: start !important; }
.gs-tour-title:focus { outline: none !important; }   /* not a control: it only says where reading starts */
/* On a short screen only the words scroll: the top row and the buttons always show. */
.gs-tour-top, .gs-tour-actions { flex: none; }
.gs-tour-text { min-height: 0; overflow-y: auto; }
.gs-tour-text p { margin: 0; font-size: .92rem; line-height: 1.5; color: var(--text-secondary); }
.gs-tour-text .gs-tour-was { font-size: .88rem; color: var(--text-muted); }
.gs-tour-looks { display: flex; flex-wrap: wrap; align-items: center; gap: .3rem .4rem; margin-top: .4rem; font-size: .85rem; }
.gs-tour-looks b { font-weight: 600; color: var(--text-primary); }
.gs-tour .gs-tour-btn.gs-tour-look { min-height: 1.75rem; padding: 0 .6rem; font-size: .85rem; }
.gs-tour .gs-tour-look[aria-current] { color: var(--text-primary); background: var(--bg-tertiary); border-color: transparent; cursor: default; }
.gs-tour-text .gs-tour-missing { margin-top: .25rem; font-weight: 600; color: var(--text-primary); }
.gs-tour-actions { display: flex; flex-wrap: wrap; align-items: center; gap: .4rem .6rem; margin-top: .3rem; }
.gs-tour .gs-tour-btn {
    display: inline-flex; align-items: center; justify-content: center; min-height: 2rem; padding: 0 .8rem;
    font: inherit; font-size: .88rem; font-weight: 600; text-decoration: none; cursor: pointer;
    color: var(--primary-700); background: transparent;
    border: 1px solid color-mix(in srgb, var(--primary-600) 45%, var(--border-light)); border-radius: 8px;
}
.gs-tour .gs-tour-btn:hover { background: color-mix(in srgb, var(--primary-600) 10%, transparent); }
.gs-tour .gs-tour-btn:focus-visible { outline: 2px solid var(--primary-600); outline-offset: 2px; }
.gs-tour .gs-tour-main { color: var(--text-inverse); background: var(--primary-700); border-color: var(--primary-700); }
.gs-tour .gs-tour-main:hover { background: color-mix(in srgb, var(--primary-700) 88%, var(--text-primary)); }
[data-theme="dark"] .gs-tour-area, [data-theme="dark"] .gs-tour .gs-tour-btn:not(.gs-tour-main, .gs-tour-small) { color: var(--primary-300); }
@media (pointer: coarse) { .gs-tour .gs-tour-btn { min-height: 44px; min-width: 44px; } }
/* Two tones, so it reads on any ground and is not the keyboard focus (2px of --primary-600). */
.gs-tour-ring {
    position: fixed; z-index: 4990; left: 0; top: 0; pointer-events: none; border-radius: 10px;
    box-shadow: 0 0 0 2px var(--bg-card), 0 0 0 5px var(--primary-700);
}
[data-theme="dark"] .gs-tour-ring { box-shadow: 0 0 0 2px var(--bg-card), 0 0 0 5px var(--primary-600); }
@media (forced-colors: active) { .gs-tour-ring { outline: 3px solid Highlight; outline-offset: 2px; } }
/* The page's end clears the card. */
body.gs-tour-on .main-content { padding-bottom: calc(var(--gs-tour-room, 0px) + 16px) !important; }
/* On a phone or a short screen the chip would lie on the control being shown. */
@media (max-width: 640px), (max-height: 500px) {
    body.gs-tour-on .citation-chip { visibility: hidden; }
}
</style>
'''


def _more(count: int) -> str:
    if count == 1:
        return tr("One more in What's new")
    return tr("{n} more in What's new").format(n=count) if count else tr("What's new")


def _tab_words(stop: Stop, index: int, total: int, numbered: bool) -> dict:
    """What the small tab says of a tour put aside at this stop, in both languages: the reader may switch."""
    said = {}
    for lang in ('he', 'en'):
        with using_language(lang):
            title, news = in_language(stop.title, lang), tr("What's new")
            count = tr('{index} of {total}').format(index=index, total=total)
            said[lang] = {'text': f'{news} \u00b7 {count}' if numbered else news, 'name': f'{news}: {title}',
                          'close': tr('Close')}
    return said


def _at_look(news: PageNews, step: dict) -> None:
    """The step on this page, with the main item's examples; at one of them, as it says what is there and
    points at what shows it: the version of the text, or what was found only in the new ones."""
    lang, tour = get_language(), news.tour
    stop, here, on_screen = tour.stops[tour.index], tour.look, look_open(tour.looks, tour.look)
    step['looks'] = [{'label': in_language(look.label, lang),
                      'href': '' if look is on_screen else stop_href(stop, tour.since, whole=tour.whole, look=look)}
                     for look in tour.looks]
    if here is not None:
        step.update(page=localized_href(look_address(here)), missing='',
                    href=stop_href(stop, tour.since, whole=tour.whole, look=here),
                    text=in_language(here.text, lang) or step['text'],
                    ring='new-results' if here.words else step['key'])


def tour_data(news: PageNews) -> dict:
    """The page's tour as the script reads it."""
    lang, tour = get_language(), news.tour
    total = len(tour.stops)
    steps = []
    for index, stop in enumerate(tour.stops, 1):
        title = in_language(stop.title, lang)
        steps.append({
            'key': stop.key,
            'page': localized_href(stop.show),
            'href': stop_href(stop, tour.since, whole=tour.whole),
            'area': tr(area_label(stop.area, 'web')),
            'icon': tool_icon_html(AREAS[stop.area].icon),
            'title': title,
            'text': in_language(stop.text, lang),
            'was': tr('Before: {place}').format(place=in_language(stop.was, lang)) if stop.was else '',
            'missing': tr(MISSING['' if news.signed_in and stop.state == 'account' else stop.state]),
            'count': tr('{index} of {total}').format(index=index, total=total) if tour.since else '',
            'name': (tr("What's new, {index} of {total}: {title}").format(index=index, total=total, title=title)
                     if tour.since else tr("What's new") + ': ' + title),
            'tab': _tab_words(stop, index, total, bool(tour.since)),
        })
    if tour.looks:
        _at_look(news, steps[tour.index])
    return {
        'steps': steps, 'index': tour.index,
        'page': page_href(tour.since) if tour.since else PAGE, 'more': _more(tour.more),
        'words': {'previous': tr('Previous'), 'next': tr('Next'), 'close': tr('Close'), 'later': tr('Minimize'),
                  'back': tr('Back to where you were'), 'looks': tr('Examples:')},
    }


def _address(path: Path) -> str:
    return f'/static/js/{path.name}?v={hashlib.sha256(path.read_bytes()).hexdigest()[:10]}'


def tab_head_html() -> str:
    """Every page's: where this browser tab has a tour put aside, the script and the look of its small tab."""
    try:
        address = _address(_TAB_PATH)
    except OSError:
        logger.warning('whats_new_tour: %s is missing; a tour put aside is not shown', _TAB_PATH)
        return ''
    return ("<script>try { if (sessionStorage.getItem('gs-tour-later')) { "
            "var gsTab = document.createElement('style'); gsTab.textContent = " + json.dumps(' '.join(TAB_STYLES.split())) + "; "
            "document.head.appendChild(gsTab); gsTab = document.createElement('script'); "
            f"gsTab.src = '{address}'; document.head.appendChild(gsTab); }} }} catch (e) {{ /* no storage */ }}</script>\n")


def head_html(news: PageNews) -> str:
    """The head of a tour's page; '' on every other page, and when a script is missing."""
    if news.tour is None:
        return ''
    try:
        scripts = [_address(_TAB_PATH), _address(_JS_PATH)]
    except OSError:
        logger.warning('whats_new_tour: a script of %s is missing; no tour is drawn', _JS_PATH.parent)
        return ''
    data = json.dumps(tour_data(news), ensure_ascii=False)
    for mark in '<>&':       # nothing in the data can end the script element
        data = data.replace(mark, f'\\u{ord(mark):04x}')
    return (STYLES + f'<script type="application/json" id="gs-tour-data">{data}</script>\n'
            + ''.join(f'<script src="{address}" defer></script>\n' for address in scripts))
