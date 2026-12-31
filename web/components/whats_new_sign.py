# -*- coding: utf-8 -*-
"""The quiet sign that there is news: a line on the home page, a dot, and the button they lead to.

- **The line** (``home_line``) is in the home page's flow under its search block: what is new, a
  link to the tour, a link to What's New, and a button that hides it.
- **The button** (``header_button``) is a link in the header, with a dot until the news is opened;
  on a phone it is a row of the side menu (``web/main.py``) and the bar's Menu has the dot.

Whether each shows is ``web/whats_new.py``'s answer. A page draws them through ``Signs``, which
draws them again when the answer changes on the open page: the line was closed, or the browser
remembered a reader the server did not know.
"""
from __future__ import annotations

import html
import json
from typing import Callable, Optional

from nicegui import ui
from nicegui.storage import request_contextvar

from shared.whats_new_tour import in_language, line_stops
from web.client_nav import make_link
from web.translations import get_language, is_rtl, tr
from web.whats_new import (
    NAMED, PAGE, SINCE_PARAM, PageNews, ask_copy_js, give_back, keep_copy_js, page_href, stop_href, stored_state,
)

#: Where What's New was opened from, for the page that opens next (``web/pages/whats_new.py``).
FROM_KEY = 'gs-whats-new-from'
RESTORE_EVENT = 'whats_new_kept'
#: The page is the reader's from here: they did something on it, or closed the tour
#: (``web/static/js/whats_new_tour.js``).
GIVE_BACK_EVENT = 'whats_new_give_back'

LINE_STYLES = """
/* What is new, one line under the search block: the two boxes' tint. */
.gs-news-line {
    display: flex; flex-wrap: wrap; align-items: center; gap: 2px 16px; width: 100%;
    padding: 6px 16px; padding-inline-end: 6px; border-radius: 12px; font-size: .95rem; line-height: 1.55;
    color: var(--text-primary);
    background: color-mix(in srgb, var(--primary-600) 7%, var(--bg-card));
    border: 1px solid color-mix(in srgb, var(--primary-600) 28%, var(--border-light));
}
.gs-news-line > .q-icon { font-size: 1.25rem; color: var(--primary-700); }
.gs-news-text { flex: 0 1 auto; min-width: 0; }
a.gs-news-link {
    display: inline-flex; align-items: center; min-height: 36px;
    color: var(--primary-700); font-weight: 600; text-decoration: none;
}
a.gs-news-link:hover, a.gs-news-link:focus-visible { text-decoration: underline; text-underline-offset: 3px; }
.gs-news-close.q-btn { margin-inline-start: auto; color: var(--text-secondary); }
[data-theme="dark"] .gs-news-line > .q-icon, [data-theme="dark"] a.gs-news-link { color: var(--primary-300); }
@media (max-width: 640px) {
    /* The close button stays in the corner, beside the words. */
    .gs-news-line { position: relative; padding-inline-end: 48px; }
    .gs-news-line > .q-icon { display: none; }
    .gs-news-text { flex-basis: 100%; padding-top: 4px; }
    a.gs-news-link { min-height: 44px; }
    /* The How to cite chip is on the right in both languages: in Hebrew, where the links begin. */
    [dir="rtl"] .gs-news-text + a.gs-news-link { margin-inline-start: 24px; }
    .gs-news-close.q-btn { position: absolute; top: 2px; inset-inline-end: 2px; min-width: 44px; min-height: 44px; }
}
"""


class Signs:
    """The places on one page that show the sign, and what redraws them."""

    def __init__(self, news: PageNews) -> None:
        self.news = news
        self._places: list[tuple[ui.element, Callable[[], object]]] = []

    def place(self, draw: Callable[[], object]) -> None:
        """Draw here now, and again whenever the sign changes. The holder takes no room."""
        holder = ui.element('div').style('display: contents')
        self._places.append((holder, draw))
        with holder:
            draw()

    def redraw(self) -> None:
        for holder, draw in self._places:
            if not holder.is_deleted:
                holder.clear()
                with holder:
                    draw()

    def dot(self, classes: str = '') -> None:
        if self.news.sign.dot:
            ui.element('span').classes(f'whats-new-dot {classes}')

    def close(self) -> None:
        """The reader closed the line: the news is acknowledged, here and everywhere."""
        client = ui.context.client      # asked first: redrawing deletes the button that was pressed
        self.news.acknowledge()
        self.news.read_sign()
        self.redraw()
        # The focus was on that button.
        client.run_javascript("(()=>{const m=document.getElementById('main-content');"
                              "if(m){m.tabIndex=-1;m.focus({preventScroll:true})}})()")
        self.keep_copy(client)

    def keep_copy(self, client=None) -> None:
        """Write the state into the browser of the open page."""
        state = None if self.news.preview else stored_state()
        if state is not None:
            (client or ui.context.client).run_javascript(keep_copy_js(state))

    def follow_browser(self) -> None:
        """Keep the browser's copy of the state; for a reader who looks new, ask it first, once the
        page is connected, whether they were here before."""
        news = self.news
        if news.preview or news.state is None:
            return
        if not news.looks_new:
            ui.add_head_html(f'<script>{keep_copy_js(news.state)}</script>')
            return
        ui.on(RESTORE_EVENT, lambda event: self._restore(event.args))
        ask = ask_copy_js(news.state, RESTORE_EVENT)
        client, asked = ui.context.client, []

        def once() -> None:
            if not asked:
                asked.append(True)
                client.run_javascript(ask)

        client.on_connect(once)

    def _restore(self, kept: object) -> None:
        drawn_since = self.news.since
        restored = self.news.restore(kept)
        self.keep_copy()        # a copy that could not be read is written anew
        if not restored:
            return
        request = request_contextvar.get()
        if (request is not None and request.url.path == PAGE and SINCE_PARAM not in request.query_params
                and self.news.since != drawn_since):
            # What's New was drawn for a reader nothing was known about; now it can count from their version.
            ui.navigate.reload()
        self.redraw()


_PAGE_SIGNS = 'genizah_whats_new'


def open_signs(news: PageNews) -> Signs:
    """The page's signs, kept with its request for what draws the page's body (``page_signs``)."""
    signs = Signs(news)
    request = request_contextvar.get()
    if request is not None:
        request.scope[_PAGE_SIGNS] = signs
    signs.follow_browser()
    if news.tour:
        ui.on(GIVE_BACK_EVENT, give_back)      # not async: it is done before the click that follows it
    return signs


def page_signs() -> Optional[Signs]:
    """The signs of the page being built, or None where ``create_layout`` did not open them."""
    scope = getattr(request_contextvar.get(), 'scope', None)
    return scope.get(_PAGE_SIGNS) if isinstance(scope, dict) else None


def spoken_name(news: PageNews) -> str:
    return tr("What's new, not opened yet") if news.sign.dot else tr("What's new")


def opened_from(element: ui.element, place: str) -> ui.element:
    """Remember, in the tab, that What's New is being opened from *place* (home, header, menu)."""
    return element.on('click', js_handler=(
        f'() => {{ try {{ sessionStorage.setItem({json.dumps(FROM_KEY)}, {json.dumps(place)}) }} catch (e) {{}} }}'))


def header_button(signs: Signs) -> None:
    """The header's link to What's New, while there is something to lead to."""
    if not signs.news.sign.button:
        return
    with make_link(ui.button(icon='new_releases'), PAGE).props(
            f'flat round text-color=white aria-label="{spoken_name(signs.news)}"').classes(
            'whats-new-btn-header').mark('whats-new-button') as button:
        ui.tooltip(tr("What's new"))
        signs.dot()
    opened_from(button, 'header')


def _line_text(news: PageNews, lang: str) -> str:
    """"New on the site: ...", as HTML: the names are isolated, so an English one in the Hebrew
    line keeps its own direction."""
    found = news.fresh
    said = [stop.line for stop in line_stops(found, NAMED)]
    if len(found) > 1 and all(said):
        names = ', '.join(f'<bdi>{html.escape(in_language(line, lang))}</bdi>' for line in said)
        return (tr('New on the site: {names}, and more.').format(names=names) if len(found) > len(said)
                else tr('New on the site: {a}.').format(a=names))
    names = [f'<bdi>{html.escape(in_language(stop.title, lang))}</bdi>' for stop in found[:NAMED]]
    more = len(found) - NAMED
    pattern = ('New on the site: {a}.' if len(found) == 1 else
               'New on the site: {a}, {b}.' if more == 0 else
               'New on the site: {a}, {b} and one more.' if more == 1 else
               'New on the site: {a}, {b} and {n} more.')
    return tr(pattern).format(a=names[0], b=names[-1], n=more)


def home_line(signs: Signs) -> None:
    """The home page's line, while it shows; showing it counts the day."""
    news = signs.news
    if not news.sign.line:
        return
    news.line_shown()
    signs.keep_copy()
    arrow = '←' if is_rtl() else '→'
    with ui.element('div').classes('gs-news-line').mark('whats-new-line'):
        ui.icon('new_releases').props('aria-hidden=true')
        ui.html(_line_text(news, get_language()), sanitize=False).classes('gs-news-text')
        found = news.fresh
        href, label = ((stop_href(found[0]), tr('Show me')) if len(found) == 1
                       else (news.tour_href(), tr('Take the tour')))
        if href:
            ui.link(f'{label}\u00a0{arrow}', href).classes('gs-news-link').props('rel=nofollow')
        opened_from(ui.link(tr("What's new"), page_href()).classes('gs-news-link'), 'home')

        ui.button(icon='close', on_click=signs.close).props(
            f'flat round dense aria-label="{tr("Hide this line")}"').classes(
            'gs-news-close dismiss-btn').mark('whats-new-line-close')


def capture_opened() -> None:
    """The page was opened: from where, for analytics. PostHog starts late, so the script waits for
    it (as ``web/static/js/ux_timing.js`` does). A reload is not another opening."""
    ui.add_head_html(f'''<script>(function(){{
  var key={json.dumps(FROM_KEY)},from=null,tries=60,how=performance.getEntriesByType('navigation')[0];
  try{{from=sessionStorage.getItem(key)}}catch(e){{}}
  if(!from&&how&&how.type==='reload')return;
  (function send(){{
    if(window.posthog&&window.posthog.capture){{
      window.posthog.capture('whats_new_opened',{{from:from||'other'}});
      try{{sessionStorage.removeItem(key)}}catch(e){{}}
    }}
    else if(tries-->0)setTimeout(send,250);
  }})();
}})();</script>''')
