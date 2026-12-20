# -*- coding: utf-8 -*-
"""The website's links to MiDRASH's Hebrew Manuscripts Search (full manuscripts from Paris,
the Vatican and Oxford, which this site does not search). The addresses and the rules are
``shared/midrash_mss.py``'s; this module draws them:

- ``home_line``: the home page, a line of its own under the cards of this site's tools, which
  says whose site it is before the link (not under this site's search box, where it was until
  2026-12, and not a card among this site's tools: the search is MiDRASH's, on MiDRASH's site);
- ``search_note``: the search page, a note under its search box, drawn anew after each search:
  before a search (and after one with no counterpart there) the site's own page
  (``idle_line``); after a search in Exact, Variants or Fuzzy with Hebrew letters, the same
  search there (``search_offer``; ``shared/midrash_mss.py::run_offer``: the words, the site's
  nearest mode, the Gap and the excluded words; a passage-length query to its Find parallels);
- ``parallels_link``: the Parallels Search page, under its text box, with the text in the box at
  the click (or the touch, or the context menu).

Each is a small note, not one of this site's own controls: a plain link that opens a new tab
(``rel="noopener noreferrer"``), says that it leads to MiDRASH's site, and draws nothing while
``MIDRASH_MSS_LINKS_ENABLED`` is off. Nothing here reads the site. A left or middle click is
counted in the browser (PostHog ``external_search_link``: ``site``, ``where``, and the page mode
and the site's mode for a search, ``parallels`` for Find parallels) -- never the words: PostHog's
own page address on these events, which on /search holds the query, loses its query and fragment
(``QUERY_FREE_EVENTS`` in ``web/static/js/posthog_scrub.js``).

Each note ends with an X that hides them all for this reader (``HIDDEN_KEY``, kept per visitor in
``web/safe_storage.py``): that note goes at once, none is drawn again on any page, and a message
says that Settings shows them again (its Display section; Restore default settings does too). The
X is counted as ``external_search_link_hidden`` (``site``, ``where``).
"""
from __future__ import annotations

import json
from typing import Optional

from shared import midrash_mss
from web.translations import get_language, tr

#: The PostHog event of a click on any of these links.
EVENT = 'external_search_link'
SITE = 'midrash_mss'

#: The phrase every link uses for what the site has. One string, so its Hebrew is one entry in
#: shared/genizah_translations.py; change both when MiDRASH adds a collection.
MANUSCRIPTS = 'full manuscripts from Paris, the Vatican and Oxford'

#: A screen reader hears this after each link's text.
NEW_TAB = "opens MiDRASH's site in a new tab"

#: The reader's choice to hide every one of these notes: the X on each sets it, Settings' switch
#: (``SETTING``) and its Restore default settings clear it.
HIDDEN_KEY = 'midrash_links_hidden'
#: The PostHog event of a click on the X.
HIDE_EVENT = 'external_search_link_hidden'
#: The X's name: its tooltip, and what a screen reader hears.
HIDE = "Hide the links to MiDRASH's site"
#: Said once the X is clicked: where they come back from.
HIDDEN = "The links to MiDRASH's site are hidden. You can show them again in Settings."
#: Settings' switch, and the line under it.
SETTING = "Show the links to MiDRASH's search of full manuscripts"
SETTING_HINT = ("Small notes on the home page, under the search box and under Parallels Search's text "
                "box, leading to MiDRASH's own site")

#: Every string these links show, for tests/test_midrash_mss.py's check that each has Hebrew.
STRINGS = (
    MANUSCRIPTS, NEW_TAB,
    'Search these words in {manuscripts}',
    'Search {manuscripts}',
    'Find parallels in {manuscripts}',
    "on MiDRASH's site",
    "On MiDRASH's site",
    HIDE, HIDDEN, SETTING, SETTING_HINT,
)

_LINK_STYLE = 'color: var(--primary-600);'
_NOTE_STYLE = 'color: var(--text-muted);'

#: Before the browser follows the Parallels Search link: the text box's text into the address's
#: fragment, as ``shared/midrash_mss.py::parallels_address`` writes it (lines kept, the space around
#: them dropped). Statements, run first in each handler that needs them. On pointerdown (a mouse
#: button of any kind, a touch: a phone's long press) and on contextmenu (the keyboard's menu key)
#: as well as on click, so "Open in new tab" and "Copy link" carry it too. NiceGUI 3 puts the
#: box's id on the <textarea> itself; a wrapper holding one is taken too.
PARALLELS_JS = '''(() => {{
  const a = getHtmlElement({link}), box = getHtmlElement({box});
  const area = box && (box.tagName === 'TEXTAREA' ? box : box.querySelector('textarea'));
  if (!a || !area) return;
  const text = area.value.split(/\\r?\\n/).map(s => s.trim()).filter(Boolean).join('\\n');
  a.href = a.href.split('#')[0] + '#parallels' + (text ? '&text=' + encodeURIComponent(text) : '');
}})();'''


def manuscripts() -> str:
    """What the site has, in the page's language."""
    return tr(MANUSCRIPTS)


def _count_js(where: str, **props) -> str:
    """JS statements that count a left or middle click on the link (the browser then follows
    it); ``auxclick`` also fires for the right button, which opens a menu and is not counted."""
    payload = json.dumps(dict(site=SITE, where=where, **props))
    return ("if (e.type === 'auxclick' && e.button !== 1) return; "
            f'if (window.posthog) posthog.capture({json.dumps(EVENT)}, {payload});')


def _external(link, text: str, where: str, *, fill: str = '', **props):
    """*link* opens a new tab without sending this page's address (it holds the query), says
    where it leads to a screen reader, and counts a left or middle click. *fill*: JS statements
    that set its address first (``PARALLELS_JS``), run before it is followed or copied."""
    link.props['target'] = '_blank'
    link.props['rel'] = 'noopener noreferrer'
    link.props['aria-label'] = f"{text} ({tr(NEW_TAB)})"
    count = _count_js(where, **props)
    link.on('click', js_handler=f'(e) => {{ {fill} {count} }}')
    link.on('auxclick', js_handler=f'(e) => {{ {count} }}')
    if fill:
        for event in ('pointerdown', 'contextmenu'):
            link.on(event, js_handler=f'(e) => {{ {fill} }}')
    return link


def hidden() -> bool:
    """Whether this reader hid these notes (the X on one of them)."""
    from web.safe_storage import safe_user_get
    return bool(safe_user_get(HIDDEN_KEY, False))


def set_hidden(value: bool) -> None:
    """Hide these notes for this reader (*value* True), or show them again."""
    from web.safe_storage import safe_user_set
    safe_user_set(HIDDEN_KEY, bool(value))


def _hide_js(where: str) -> str:
    """The X's click in the browser: counted, then sent to the server, which hides the notes."""
    payload = json.dumps(dict(site=SITE, where=where))
    return f'() => {{ if (window.posthog) posthog.capture({json.dumps(HIDE_EVENT)}, {payload}); emit(); }}'


def _close(row, where: str):
    """The X at the note *row*'s end: hides every note for this reader, this one at once, and says
    where they come back from."""
    from nicegui import ui

    def hide():
        set_hidden(True)
        ui.notify(tr(HIDDEN))
        row.delete()
    # No colour of its own (a button's is the theme's primary, forced): the note's muted grey.
    button = ui.button(icon='close', color=None).props('flat dense round size=xs').classes('ms-1').style(
        _NOTE_STYLE).tooltip(tr(HIDE)).mark('midrash-mss-hide')
    button.props['aria-label'] = tr(HIDE)
    button.on('click', hide, js_handler=_hide_js(where))
    return button


def _line(text: str, url: str, where: str, *, marker: str, align: str = 'center',
          text_box=None, **props):
    """One small note: the link, "on MiDRASH's site" after it, the new-tab sign and the X that
    hides the notes; centred, or at the line's start (*align* ``'start'``) under a text box. With
    *text_box*, the link takes its text when followed (``PARALLELS_JS``). Every note is drawn here,
    so a reader who hid them gets none (None)."""
    from nicegui import ui
    if hidden():
        return None
    with ui.row().classes(f'w-full items-center justify-{align} gap-1 flex-wrap text-xs pt-1'
                          ).style('line-height: 1.3;').mark(f'{marker}-line') as row:
        link = ui.link(text, url).style(_LINK_STYLE).mark(marker)
        fill = '' if text_box is None else PARALLELS_JS.format(link=int(link.id), box=int(text_box.id))
        _external(link, text, where, fill=fill, **props)
        ui.label(tr("on MiDRASH's site")).style(_NOTE_STYLE)
        ui.icon('open_in_new', size='12px').props('aria-hidden=true').style(_NOTE_STYLE)
        _close(row, where)
    return link


def search_offer_for(run) -> Optional[midrash_mss.Offer]:
    """What ``search_offer`` links to for the search *run* (``search_state.last_run``), or None
    when it shows nothing."""
    if not midrash_mss.links_enabled():
        return None
    return midrash_mss.run_offer(run, get_language())


def search_offer(run, *, where: str):
    """After a search (*run*: ``search_state.last_run``) in Exact, Variants or Fuzzy: "Search
    these words in full manuscripts from Paris, the Vatican and Oxford", the same search on the
    site; for a passage-length query, "Find parallels in ...", the site's Find parallels with it.
    Nothing after another mode, for a query without Hebrew letters, or while the switch is off.
    *where*: ``search_results`` or ``search_empty``. Returns the link, or None."""
    offer = search_offer_for(run)
    if offer is None:
        return None
    mode = (run.get('page_mode') or run.get('mode')) if isinstance(run, dict) else None
    if offer.preset is None:
        text = tr('Find parallels in {manuscripts}').format(manuscripts=manuscripts())
    else:
        text = tr('Search these words in {manuscripts}').format(manuscripts=manuscripts())
    return _line(text, offer.url, where, marker='midrash-mss-search', align='start',
                 mode=mode, preset=offer.preset or 'parallels')


def _site_line(where: str, marker: str, align: str):
    """"Search full manuscripts from Paris, the Vatican and Oxford on MiDRASH's site": the site's
    own page, for a reader who has typed nothing yet."""
    if not midrash_mss.links_enabled():
        return None
    text = tr('Search {manuscripts}').format(manuscripts=manuscripts())
    return _line(text, midrash_mss.home_address(get_language()), where, marker=marker, align=align)


def idle_line():
    """The search page's note before a search: the site's search of full manuscripts."""
    return _site_line('search_idle', 'midrash-mss-idle', 'start')


def run_on_screen(search_state):
    """The search the note under the search box may offer after the page's search
    (*search_state*): its last run, or None once Search within has narrowed it -- that run is then
    the last step's alone, and its words without the steps before them are not the search on
    screen. For the results (``search_results.render_results``) and for the empty states that
    offer one (``search_empty_state.render_empty_state``) alike."""
    if len(getattr(search_state, 'refinement_chain', None) or []) > 1:
        return None
    return getattr(search_state, 'last_run', None)


def search_note(container, run=None, *, where: str = 'search_idle'):
    """The search page's note under its search box, drawn anew in *container*: the same search
    on the site after the search *run* (``search_state.last_run``; *where*: ``search_results`` or
    ``search_empty``), else -- None, or a search with no counterpart there -- the site's own page.
    Returns the link, or None (no *container*, the switch off, or the notes hidden)."""
    if container is None:
        return None
    container.clear()
    with container:
        return (search_offer(run, where=where) if run is not None else None) or idle_line()


def note_under(line):
    """The search page's note, a container right under its search line *line* and across the
    form (before the line of the Gap and Tabular Search), drawn with the site's own page;
    ``search_note`` draws it anew after each search. Returns the container."""
    from nicegui import ui
    form = line.parent_slot.parent
    with form:
        container = ui.element('div').classes('w-full px-1')
    container.move(form, form.default_slot.children.index(line) + 1)
    search_note(container)
    return container


def home_line():
    """The home page: one quiet line under the cards of this site's tools
    (``web/pages/home.py::HOME_STYLES``, ``.gs-home-elsewhere``). It says whose site it is first
    -- "On MiDRASH's site:" -- and then the link to the site's own page, with the new-tab sign
    and the X that hides the notes. The place under the search box is this site's own; there
    the note read as the box's second action. Returns the link, or None (the switch off, or the
    notes hidden)."""
    from nicegui import ui
    if not midrash_mss.links_enabled() or hidden():
        return None
    text = tr('Search {manuscripts}').format(manuscripts=manuscripts())
    with ui.element('div').classes('gs-home-elsewhere w-full').mark('midrash-mss-home-line') as row:
        ui.label(tr("On MiDRASH's site") + ':').classes('gs-home-elsewhere-label')
        # The link and the X are one piece: where the line wraps (a phone), the link's words
        # wrap inside it and the X stays at their end, never on a line of its own.
        with ui.element('span').classes('gs-home-elsewhere-link'):
            with ui.link(target=midrash_mss.home_address(get_language())).classes(
                    'gs-home-elsewhere-go').mark('midrash-mss-home') as link:
                ui.label(text)
                ui.icon('open_in_new', size='14px').props('aria-hidden=true')
            _external(link, text, 'home')
            _close(row, 'home')
    return link


def parallels_link(text_box):
    """On Parallels Search: "Find parallels in full manuscripts from Paris, the Vatican and
    Oxford", the site's Find parallels page with the text in *text_box*: as it is when the page
    is drawn, and again as it stands when the link is followed (``PARALLELS_JS``)."""
    if not midrash_mss.links_enabled():
        return None
    text = tr('Find parallels in {manuscripts}').format(manuscripts=manuscripts())
    return _line(text, midrash_mss.parallels_address(text_box.value, get_language()), 'parallels',
                 marker='midrash-mss-parallels', align='start', text_box=text_box)
