# -*- coding: utf-8 -*-
"""What's New since a reader's version: the website's side of the rules.

What is new, for whom and for how long is decided in ``shared/whats_new_tour.py``; the changes are
``shared/whats_new_stops.py``'s. Here is what only the website knows: which data this server serves,
where a reader's state is kept, and what one page view does with it.

- **A page view** (``open_page``, called by ``create_layout``) says which sign to show, and holds the
  tour's steps when the address asks for one (``?tour=<key>``, with ``&since=<version>`` for a stop
  within a tour, and ``&tour_look=<key>`` for one of the main item's examples in place of the stop's own page). Opening ``/whats-new`` or any tour page acknowledges the news.
- **The state** is one key of the visitor's storage. The session cookie lasts 14 days, so the browser
  keeps a copy (``KEPT_KEY``): a reader away for longer is new to the server and goes on from that
  copy (``restore``), the days the line has shown included.
- **A tour page leaves no trace**: what the page would restore or save (``is_trace``) stays on it
  (``web/safe_storage.py::keep_on_page``). That is for what the page does by itself: the reader's first
  click, touch or key on it, or closing the tour, makes it an ordinary page, and what they do is kept.
  The rows it shows are the visitor's from then on, for the export files (``give_back``): another
  request reads those.
- **The tour is in the address only until the page has read it**, so whatever loads the page again in
  the middle of a tour, a sign-in for one, ends it. The language switch does not: it asks the tour's
  script for its stop (``web/language_address.py::switch_language_js``).
- **A preview** (``GENIZAH_WHATS_NEW_PREVIEW``) is for a developer's own machine: it treats every
  reader as coming back from the current version and keeps nothing.

It draws nothing: ``web/components/whats_new_sign.py`` has the sign, ``web/pages/whats_new.py`` the
page and ``web/static/js/whats_new_tour.js`` the tour.
"""
from __future__ import annotations

import ipaddress
import json
from dataclasses import dataclass, replace
from datetime import date
from typing import Callable, Collection, Optional
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

from shared import whats_new_gains, whats_new_tour as rules
from shared.whats_new_history import current_version, version_key
from shared.whats_new_tour import Look, ReaderState, Sign, Stop
from web.auth_state import GlobalAuthState
from web.language_address import localized_href
from web.safe_storage import end_keep_on_page, keep_on_page, safe_user_get, safe_user_set

PAGE = '/whats-new'
TOUR_PARAM = 'tour'
SINCE_PARAM = 'since'
#: With ``since``: all that is new since it, not only a tour's worth.
ALL_PARAM = 'tour_all'
#: The example of a main item (``Look``) that the page shows.
LOOK_PARAM = 'tour_look'

#: The reader's state in the visitor's storage.
STATE_KEY = 'whats_new'
#: What the earlier What's New menu remembered: the names of the news a reader had opened.
OLD_KEY = 'whats_new_dismissed'
#: The copy of the state in the browser's own storage, as JSON.
KEPT_KEY = 'gs-whats-new'
#: The version of a returning reader nothing is known about: the release before states were kept.
BEFORE_STATES = '12.7.0'

#: How many stops the home page's line names by their titles.
NAMED = 2


# --- what this server serves --------------------------------------------------------

def _passage() -> bool:
    from web.passage_assets import passage_available
    return passage_available()


def _editions() -> bool:
    # The stop names the translations too.
    from web.editions_assets import translations_served_to
    return translations_served_to(False)


def _shelf() -> bool:
    from web.shelfmark_tree_assets import shelf_tree_available
    return shelf_tree_available()


def _catalogue() -> bool:
    from web.catalog_assets import catalog_available
    return catalog_available()


def _dictionaries() -> bool:
    from web.keyboard_shortcuts import served_dictionaries
    return all(served_dictionaries().values())


def _discovery() -> bool:
    from web.discovery_assets import discovery_available
    return discovery_available()


def _word_positions() -> bool:
    from shared.word_positions_service import get_word_positions_service
    return get_word_positions_service().is_available()


def _reading_differences() -> bool:
    from shared.reading_differences import reading_differences_enabled
    return reading_differences_enabled() and _word_positions()


def _readings() -> bool:
    from shared.new_readings import open_readings
    return open_readings() is not None


def _image_scale() -> bool:
    """Its stops tell of the lines of writing too, which come with the words' places."""
    from shared.image_scale import image_scale_enabled
    return image_scale_enabled() and _word_positions()


def _puzzle_scale() -> bool:
    from web import feature_flags
    return feature_flags.WEB_PUZZLE_ENABLED and _image_scale()


def _gap_tool() -> bool:
    from web.components.gap_tool import gap_tool_enabled
    return gap_tool_enabled()


def _listing(name: str) -> bool:
    from web.ai_listings import current
    return name in dict(current().live)


#: Each stop's ``needs``: the predicate of the thing itself, never a bare flag. All answer for a
#: signed-out reader, so what only editors are served is not announced.
GATES: dict[str, Callable[[], bool]] = {
    'passage': _passage,
    'editions': _editions,
    'shelf': _shelf,
    'catalogue': _catalogue,
    'dictionaries': _dictionaries,
    'discovery': _discovery,
    'word_positions': _word_positions,
    'reading_differences': _reading_differences,
    'readings': _readings,
    'image_scale': _image_scale,
    'puzzle_scale': _puzzle_scale,
    'gap_tool': _gap_tool,
    'ai_chatgpt': lambda: _listing('ChatGPT'),
    'ai_claude': lambda: _listing('Claude'),
}


def ready(gate: str) -> bool:
    return GATES[gate]()


# --- addresses ----------------------------------------------------------------------

def with_params(address: str, **params: str) -> str:
    """*address* with *params* set in its query; its other parameters stay."""
    parts = urlsplit(address)
    kept = [(name, value) for name, value in parse_qsl(parts.query, keep_blank_values=True) if name not in params]
    return urlunsplit(parts._replace(query=urlencode(kept + list(params.items()), quote_via=quote)))


def look_address(look: Look) -> str:
    """The page or the search that *look* shows."""
    if look.words:
        return with_params('/search', q=look.words, mode='exact')
    where = {'sys_id': look.sys_id}
    if look.volume:
        where['volume_ie'] = look.volume
    if look.page > 1:
        where['page'] = str(look.page)
    return with_params('/browse', **where)


def stop_href(stop: Stop, since: Optional[str] = None, *, whole: bool = False, look: Optional[Look] = None) -> str:
    """The address that shows *stop*: alone, or (with *since*) as a stop of that version's tour; with *whole*,
    of all that is new since it, as many as they are. *look*: at this example of it, not at its own page."""
    params = {TOUR_PARAM: stop.key}
    if look is not None:
        params[LOOK_PARAM] = look.key
    if since:
        params[SINCE_PARAM] = since
        if whole:
            params[ALL_PARAM] = '1'
    return with_params(localized_href(stop.show if look is None else look_address(look)), **params)


def page_href(since: Optional[str] = None) -> str:
    return with_params(PAGE, **{SINCE_PARAM: since}) if since else PAGE


def version_asked(raw: Optional[str]) -> Optional[str]:
    """The version a ``since`` names, as ``X.Y.Z``, or None."""
    try:
        return '.'.join(map(str, version_key(raw))) if raw else None
    except ValueError:
        return None


# --- one page view --------------------------------------------------------------------

#: What a page restores for the reader or saves of what they did (``web/pages/browse_state.py``,
#: ``web/pages/search_state.py``, ``web/pages/parallels.py``, ``web/joins_lab_storage.py``), and the two
#: things a page takes as it opens that may wait for another tab's: a join for its sign-in, fragments
#: for its Puzzle.
_TRACE_KEYS = frozenset({
    'browse_position', 'browse_snapshot_schema_version', 'reading_desk_state', 'reading_desk_left',
    'domain_exclusions', 'word_search_excluded_ids', 'joins_lab', 'joins_lab_results', 'composition_history',
    'joins_lab_pending', 'puzzle_staging'})
#: The rows on the page, as its export files read them (``web/export_state.py``).
_ROWS = ('export_search_payload', 'export_parallels_payload')
_TRACE_PREFIXES = ('search_', 'parallels_')
#: Names with those prefixes that are not traces: settings, and the text handed to the page a link opens
#: next (``web/parallels_handoff.py``).
_NOT_TRACES = frozenset({'search_history_limit', 'search_density', 'search_max_changes',
                         'search_max_changes_by_level', 'parallels_text_handoff'})


def is_trace(key: str) -> bool:
    return key in _TRACE_KEYS or key in _ROWS or (key.startswith(_TRACE_PREFIXES) and key not in _NOT_TRACES)


def give_back() -> None:
    """The reader acts on a tour's page: it is an ordinary one from here, and its rows are theirs."""
    end_keep_on_page(_ROWS)


@dataclass(frozen=True)
class Tour:
    """The tour an address asks for: its stops, the one this page shows, the version it counts from
    (None for one stop alone), how many more stops What's New has, and whether it is all of them: a
    "Show me" opens that one, with the others before and after it. *looks*: the examples of the stop on
    this page, and *look* the one it shows, None for the stop's own page."""
    stops: tuple[Stop, ...]
    index: int
    since: Optional[str] = None
    more: int = 0
    whole: bool = False
    looks: tuple[Look, ...] = ()
    look: Optional[Look] = None


@dataclass
class PageNews:
    """What one page view knows of the news."""
    #: The version whose news is out: the site's, or the one a preview asks for.
    running: str
    shown: list[Stop]
    waiting: list[Stop]
    #: The reader's state when the page opened, before this view changed it; None for a reader the
    #: server knows nothing about.
    reader: Optional[ReaderState] = None
    #: The state after this view.
    state: Optional[ReaderState] = None
    sign: Sign = Sign()
    tour: Optional[Tour] = None
    #: The page is the news itself: What's New, or a tour's.
    opened: bool = False
    preview: bool = False
    #: The state was a new reader's, untouched: only their browser can say they were here before.
    looks_new: bool = False
    signed_in: bool = False

    def _on_tour(self, stop: Stop) -> bool:
        """A signed-out reader's tour does not go where there is only "Sign in to see this"."""
        return self.signed_in or stop.state != 'account'

    @property
    def fresh(self) -> list[Stop]:
        """What the sign is about, in order of value, what the tour leaves out last."""
        if self.reader is None:
            return []
        found = rules.newer_than(self.shown, self.reader.seen) or rules.fresh(self.reader, self.shown)
        return sorted(found, key=lambda stop: not self._on_tour(stop))

    def tour_since(self, since: str) -> tuple[list[Stop], int]:
        """This reader's tour of what is newer than *since*: its stops, and how many more there are."""
        found = [stop for stop in rules.newer_than(self.shown, since) if self._on_tour(stop)]
        steps = rules.tour(found)
        return steps, len(found) - len(steps)

    @property
    def since(self) -> str:
        """The version What's New counts from for this reader."""
        if self.reader is None:
            return rules.version_before_news('web', self.shown)
        return rules.start_version(self.reader, self.shown)

    def tour_href(self) -> str:
        """Where the home page's line leads for "Take the tour", or '' when a tour from this
        reader's version would not visit what the line names (news whose data came late)."""
        since, named = self.since, rules.line_stops(self.fresh, NAMED)
        steps, _more = self.tour_since(since)
        return stop_href(steps[0], since) if named and all(stop in steps for stop in named) else ''

    def update(self, change: Callable[[ReaderState], ReaderState]) -> None:
        """Apply *change* to the state as it is stored now, and store it if it changed. A preview
        keeps nothing."""
        if self.state is None:
            return
        if self.preview:
            self.state = change(self.state)
            return
        stored = stored_state()
        self.state = change(stored or self.state)
        if self.state != stored:
            safe_user_set(STATE_KEY, self.state.to_dict())

    def acknowledge(self) -> None:
        self.update(lambda state: rules.acknowledge(state, self.running, self.shown, self.waiting))

    def read_sign(self) -> None:
        """Begin an offer if one may begin today, and set the sign to show."""
        today = date.today()
        self.update(lambda state: rules.begin(state, rules.fresh(state, self.shown), today))
        if self.opened:
            self.acknowledge()
        self.sign = rules.sign(self.state, rules.fresh(self.state, self.shown), today)

    def line_shown(self) -> None:
        """The home page's line is on the page: a day of it, counted once."""
        self.update(lambda state: rules.count_day(state, date.today()))

    def restore(self, kept: object) -> bool:
        """The server did not know this reader, and *kept* is their browser's copy: give them the
        state they left with. False when it cannot be read, or the state has changed since the page
        opened (another tab's)."""
        if self.preview or self.state is None or stored_state() != self.state:
            return False
        reader = state_kept(kept, self.running, {stop.key for stop in (*self.shown, *self.waiting)})
        if reader is None:
            return False
        self.reader = reader
        self.update(lambda _new: reader)
        self.read_sign()
        return True


def state_kept(raw: object, running: str, keys: Collection[str]) -> Optional[ReaderState]:
    """The state in a browser's copy, without what this site does not know: a version above the one
    *running* (the server was rolled back), a stop that is not one of *keys*. None when it says nothing."""
    state = ReaderState.from_dict(raw)
    if state is None or version_key(state.seen) > version_key(running):
        return None
    seen = version_asked(state.seen)
    since = min(version_asked(state.since), seen, key=version_key)
    state = replace(state, seen=seen, since=since, missed=tuple(key for key in state.missed if key in keys))
    named = state.offered[1:].split('+') if state.offered.startswith('+') else []
    version = version_asked(state.offered) if not named else None
    known = set(named) <= set(keys) if named else bool(version) and version_key(version) <= version_key(running)
    if not known or not all(_is_day(day) for day in (state.offered_on, state.last_day or state.offered_on)):
        state = replace(state, offered='', offered_on='', days=0, last_day='')
    return state


def _is_day(text: str) -> bool:
    try:
        return date.fromisoformat(text).isoformat() == text
    except ValueError:
        return False


def stored_state() -> Optional[ReaderState]:
    return ReaderState.from_dict(safe_user_get(STATE_KEY))


def _previewed(request) -> Optional[str]:
    """The version to preview for this request: only on the developer's own machine, asked for there or
    from a phone on the same network."""
    version = rules.preview_version()
    host = getattr(getattr(request, 'url', None), 'hostname', None)
    return version if version and host and (host == 'localhost' or _is_local(host)) else None


def _is_local(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_private
    except ValueError:
        return False


def _tour_asked(params, news: PageNews) -> Optional[Tour]:
    tour = _stop_asked(params, news)
    looks = tuple(whats_new_gains.looks(tour.stops[tour.index].main)) if tour else ()
    look = next((look for look in looks if look.key == params.get(LOOK_PARAM)), None)
    return replace(tour, looks=looks, look=look) if tour else None


def _stop_asked(params, news: PageNews) -> Optional[Tour]:
    key, since = params.get(TOUR_PARAM), version_asked(params.get(SINCE_PARAM))
    if since:
        found, whole = rules.newer_than(news.shown, since), bool(params.get(ALL_PARAM))
        steps, more = (rules.tour(found, len(found)), 0) if whole else news.tour_since(since)
        for index, stop in enumerate(steps):
            if stop.key == key:
                return Tour(tuple(steps), index, since, more, whole)
    alone = next((stop for stop in news.shown if stop.key == key), None)
    return Tour((alone,), 0) if alone else None


def open_page(request, *, returning: bool, kept: bool) -> PageNews:
    """One page view. *returning*: the visitor had a session before this page (asked before the
    session id is minted); *kept*: their storage can be written."""
    params = getattr(request, 'query_params', None) or {}
    preview = _previewed(request)
    site = current_version()
    shown, waiting = rules.by_readiness(rules.stops('web', site, preview), ready)
    news = PageNews(preview or site, shown, waiting, preview=bool(preview),
                    signed_in=GlobalAuthState.is_logged_in())
    if params.get(TOUR_PARAM):
        news.tour = _tour_asked(params, news)
        if news.tour:
            keep_on_page(is_trace)
    news.opened = news.tour is not None or getattr(getattr(request, 'url', None), 'path', '') == PAGE
    if preview:
        news.reader = news.state = rules.first_state(site)
    elif not kept:
        return news
    else:
        state = stored_state()
        if state is None and returning:
            state = rules.returning_state([safe_user_get(OLD_KEY)], site, BEFORE_STATES)
        news.reader, news.state = state, state or rules.first_state(site)
        news.looks_new = news.state == rules.first_state(site)
    news.read_sign()
    return news


# --- the browser's copy ---------------------------------------------------------------

def _copy_js(state: ReaderState, then: str) -> str:
    """*then*, with ``mine`` (*state*), ``kept`` (the browser's copy, or null), ``at`` (a state's ``seen``
    as a number; NaN for one that cannot be read) and ``write()``."""
    mine = json.dumps(state.to_dict()).replace('<', '\\u003c')
    return (f'(()=>{{try{{const key={json.dumps(KEPT_KEY)},mine={mine};let kept=null;'
            'try{kept=JSON.parse(localStorage.getItem(key))}catch(e){}'
            "const at=s=>String(s&&s.seen).split('.').reduce((n,part)=>n*1000+Number(part),0),"
            'write=()=>localStorage.setItem(key,JSON.stringify(mine));'
            f'{then}}}catch(e){{}}}})()')


def keep_copy_js(state: ReaderState) -> str:
    """The script that writes *state* into the browser, unless the copy there has seen more."""
    return _copy_js(state, 'if(!(at(kept)>at(mine)))write()')


def ask_copy_js(state: ReaderState, event: str) -> str:
    """The script that sends the browser's copy with *event* when it differs from *state*, a new
    reader's; without one that can be read, it writes the state."""
    return _copy_js(state, 'if(isNaN(at(kept)))write();else if(at(kept)<=at(mine)&&'
                           f'JSON.stringify(kept)!==JSON.stringify(mine))emitEvent({json.dumps(event)},kept)')


#: Forget it (``/reset-hints``).
DROP_COPY_JS = f'try{{localStorage.removeItem({json.dumps(KEPT_KEY)})}}catch(e){{}}'
