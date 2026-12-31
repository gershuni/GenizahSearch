# -*- coding: utf-8 -*-
"""What is new since a reader's version, as places to see: the rules both apps follow.

A **stop** is one visible change an app can point at: a control, or a page
(``shared/whats_new_stops.py`` holds them). The website and the desktop show the same three
things from them: a quiet sign that there is news, the cards of What's New since a version, and
the tour, which goes to each place in turn. This module decides what they hold and when the sign
shows. It draws nothing, keeps nothing and imports neither app.

**The reader's state** (``ReaderState``) is one small dict each app keeps for its reader:

- ``seen``: the news up to this version was opened or closed. It never goes back, so a server
  rolled back to an older version, or a page left open in another tab, relights nothing.
- ``since``: where the news last opened began, so What's New still answers "since your version"
  after it was opened.
- ``missed``: stops whose data was not there when the news was opened (a search index, a
  catalogue file). They are news when it arrives.
- ``offered``, ``offered_on``, ``days``, ``last_day``, ``closed``: the sign now showing.

**When the sign shows** (``sign``). News starts an offer (``begin``). Its line or bar shows on
``LINE_DAYS`` different days and stops; opening or closing the news ends it at once
(``acknowledge``); the button that leads to the news stays ``OFFER_DAYS`` days. The next offer
starts ``OFFER_DAYS`` after the last one began, with everything that came meanwhile; only an X.0.0
release may start at once. A reader with no history (``first_state``) and a release with no stops
get no sign.
"""
from __future__ import annotations

import os
import re
from dataclasses import asdict, dataclass, replace
from datetime import date
from typing import Callable, Iterable, Optional, Sequence

from shared.whats_new_history import APPS, FIRST_VERSION, releases, version_key

#: The release a stop belongs to before its version is chosen. ``scripts/bump_version.py`` writes
#: the version in; until then the stop is shown only in a preview (``preview_version``).
NEXT_WEB = 'next-web'
NEXT_DESKTOP = 'next-desktop'
NEXT = {'web': NEXT_WEB, 'desktop': NEXT_DESKTOP}

#: The most stops one tour visits. The others are cards in What's New.
TOUR_STOPS = 9
#: The different days a line or bar shows before it stops by itself.
LINE_DAYS = 3
#: The days from the start of one offer to the next, and the days the button stays.
OFFER_DAYS = 30

#: The environment variable that shows the stops of the coming release before the bump.
PREVIEW_ENV = 'GENIZAH_WHATS_NEW_PREVIEW'

#: What must be on the screen for a stop's control to exist.
STATES = ('', 'page', 'results', 'list', 'account')


@dataclass(frozen=True)
class Area:
    """A part of an app: its name (a translation key; the desktop's when it differs) and the
    drawing beside it (``shared/tool_drawings.py``)."""
    label: str
    icon: str
    desktop_label: str = ''


#: The areas, in the order the cards and the tour take them.
AREAS = {
    'search': Area('Text Search', 'search', 'Search'),
    'browse': Area('Browse by Shelfmark', 'shelf'),
    'parallels': Area('Parallels Search', 'parallels'),
    'identification': Area('Browse by Identification', 'identification'),
    'joins': Area('Joins Lab', 'joins'),
    'puzzle': Area('Fragment Puzzle', 'puzzle'),
    'lists': Area('My Lists', 'lists'),
    'community': Area('Community', 'community'),
    'computed': Area('Computed Identifications', 'computed'),
    'start': Area('Start Here', 'more'),
    'ai': Area('AI tools', 'ai'),
    'everywhere': Area('On every page', 'more', 'Throughout the program'),
}

_SLUG_RE = re.compile(r'^[a-z0-9]+(?:-[a-z0-9]+)*$')
_FOUND_VERSION_RE = re.compile(r'(?<![\d.])(\d+\.\d+\.\d+)(?![\d.])')


@dataclass(frozen=True)
class Look:
    """An example of a gain: a manuscript's page or a search, one press away in What's New and in the tour."""
    key: str
    #: What its link says.
    label: tuple[str, str]
    #: What is to be seen there, which the tour says while it is open. Empty: it is the stop's own place, and text.
    text: tuple[str, str]
    #: A page: the manuscript, and its page and volume (``IE...``) where they are not the first. A search: *words*.
    sys_id: str = ''
    page: int = 1
    volume: str = ''
    words: str = ''
    #: The page it is about (``IE..._P..._FL...``): the link is there only while this copy's data has it.
    uid: str = ''

    @property
    def state(self) -> str:
        """What it opens, as a stop's ``state``."""
        return 'results' if self.words else 'page'


@dataclass(frozen=True)
class Gain:
    """One improvement of the texts, in the list a release's main item has. Its number is counted in this copy's
    own data (``shared/whats_new_gains.py``), so it follows every update of the data."""
    key: str
    #: ``{count}`` in it stands for the number.
    title: tuple[str, str]
    text: tuple[str, str]
    looks: tuple[Look, ...] = ()
    #: It is listed only from this number on: what its text says is true of the data that has them.
    least: int = 1
    #: The stop that shows it, in place of looks of its own.
    stop: str = ''


@dataclass(frozen=True)
class MainItem:
    """What a release's main item says in What's New besides its title and text, in a card of its own over the
    others: what was gained, in figures, and one line before and after. Pairs are ``(English, Hebrew)``."""
    #: A sentence that follows the stop's text.
    more: tuple[str, str]
    #: Each a figure and what it says.
    figures: tuple[tuple[tuple[str, str], tuple[str, str]], ...]
    #: The line's heading, the line in each text (its name, and its words with those that differ in square
    #: brackets), and what the line says.
    example: tuple[str, str]
    lines: tuple[tuple[str, str], ...]
    meaning: tuple[str, str]
    #: The small print: each a heading and a sentence.
    notes: tuple[tuple[tuple[str, str], tuple[str, str]], ...]
    #: Everything that was improved: the list's heading, and the list.
    gained: tuple[str, str] = ('', '')
    gains: tuple[Gain, ...] = ()


@dataclass(frozen=True)
class Stop:
    """One visible change that can be pointed at. ``title`` and ``text`` are ``(English,
    Hebrew)``; the text also says where the control is, so it holds when no ring is drawn."""
    key: str
    version: str
    area: str
    #: Web: the page's address, the control there carrying ``data-tour="<key>"``. Desktop:
    #: ``"<tab>:<widget attribute>"``.
    show: str
    title: tuple[str, str]
    text: tuple[str, str]
    #: The name of a readiness check the app answers (its data is there), or ''.
    needs: str = ''
    #: One of ``STATES``: what must be open for the control to exist.
    state: str = ''
    #: Where the control was before it moved, ``(English, Hebrew)``, or None.
    was: Optional[tuple[str, str]] = None
    #: For the main item of a release: what its card in What's New has besides.
    main: Optional[MainItem] = None
    #: The controls marked as new for a while (``shared/new_controls.py``). Web: names in ``data-tour`` (the
    #: stop's own ``key``) or ``data-new``. Desktop: attributes of the windows that have them.
    mark: tuple[str, ...] = ()
    #: Web: what the home page's line says for it, and for the stops that go with it. The line names a release's
    #: stops that have one; where none has, the first ones by their titles (``line_stops``).
    line: Optional[tuple[str, str]] = None


def in_language(pair: Optional[tuple[str, str]], lang: str) -> str:
    """The Hebrew of an ``(English, Hebrew)`` pair for ``'he'``, else the English."""
    return '' if pair is None else pair[1 if lang == 'he' else 0]


def area_label(area: str, app: str) -> str:
    """The area's name as a translation key."""
    found = AREAS[area]
    return (found.desktop_label if app == 'desktop' else '') or found.label


_MONTHS = {
    'en': ('January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October',
           'November', 'December'),
    'he': ('בינואר', 'בפברואר', 'במרץ', 'באפריל', 'במאי', 'ביוני', 'ביולי', 'באוגוסט', 'בספטמבר', 'באוקטובר',
           'בנובמבר', 'בדצמבר'),
}


def long_date(iso: str, lang: str) -> str:
    """``'2026-12-13'`` as "13 December 2026" / "13 בדצמבר 2026"."""
    day = date.fromisoformat(iso)
    return f'{day.day} {_MONTHS["he" if lang == "he" else "en"][day.month - 1]} {day.year}'


def newest_first(version: str) -> tuple[int, int, int]:
    """A sort key that puts the newest version first."""
    major, minor, patch = version_key(version)
    return -major, -minor, -patch


# --- the stops --------------------------------------------------------------------

def preview_version() -> Optional[str]:
    """The version ``GENIZAH_WHATS_NEW_PREVIEW`` asks to be shown as if it were out, or None.
    A preview shows the coming release's stops; the apps keep no state while it is on."""
    raw = (os.environ.get(PREVIEW_ENV) or '').strip()
    try:
        return '.'.join(map(str, version_key(raw))) if raw else None
    except ValueError:
        return None


def stops(app: str, running: str, preview: Optional[str] = None,
          source: Optional[Sequence[Stop]] = None) -> list[Stop]:
    """The app's stops up to the version running now, newest release first and, within a release,
    in the file's order (its order of value). The coming release's are left out, unless *preview*
    names the version to show them as."""
    if app not in APPS:
        raise ValueError(f'not an app: {app!r}')
    if source is None:
        from shared import whats_new_stops
        source = whats_new_stops.WEB if app == 'web' else whats_new_stops.DESKTOP
    ceiling = version_key(preview or running)
    found = []
    for stop in source:
        if stop.version == NEXT[app]:
            if preview is None:
                continue
            stop = replace(stop, version=preview)
        if version_key(stop.version) <= ceiling:
            found.append(stop)
    return sorted(found, key=lambda stop: newest_first(stop.version))


def by_readiness(found: Iterable[Stop], ready: Callable[[str], bool]) -> tuple[list[Stop], list[Stop]]:
    """The stops this copy can show, and those whose data is not there. *ready* answers a gate's
    name; one it cannot answer counts as not ready."""
    answers: dict[str, bool] = {'': True}
    shown, waiting = [], []
    for stop in found:
        if stop.needs not in answers:
            try:
                answers[stop.needs] = bool(ready(stop.needs))
            except Exception:  # noqa: BLE001 - a broken check hides its stops, never the page
                answers[stop.needs] = False
        (shown if answers[stop.needs] else waiting).append(stop)
    return shown, waiting


def newer_than(found: Iterable[Stop], version: str) -> list[Stop]:
    """The stops of the releases after *version*."""
    low = version_key(version)
    return [stop for stop in found if version_key(stop.version) > low]


def steps(found: Iterable[Stop], versions: Sequence[str], since: str, own: str = '') -> tuple[str, str]:
    """The version one step earlier than *since* and the one later, '' for none: the nearest of *versions*
    (newest first) since which there is more to see, and less. A release with nothing to see is stepped over,
    so every step changes what is shown. Of versions that show the same, *own*, the reader's, else the newest."""
    found = list(found)
    much = {version: len(newer_than(found, version)) for version in versions}
    now = len(newer_than(found, since))

    def nearest(amount: Optional[int]) -> str:
        same = [version for version in versions if amount and much[version] == amount]
        return own if own in same else next(iter(same), '')
    return (nearest(min((amount for amount in much.values() if amount > now), default=None)),
            nearest(max((amount for amount in much.values() if amount < now), default=None)))


def by_area(found: Iterable[Stop]) -> list[tuple[str, list[Stop]]]:
    """``(area, its stops)`` in the order of ``AREAS``, empty areas left out."""
    found = list(found)
    grouped = ((area, [stop for stop in found if stop.area == area]) for area in AREAS)
    return [(area, inside) for area, inside in grouped if inside]


def main_first(found: Iterable[Stop]) -> tuple[list[Stop], list[Stop]]:
    """The releases' main items, whose cards are over the others', and the other stops."""
    found = list(found)
    return [stop for stop in found if stop.main], [stop for stop in found if not stop.main]


def look_open(looks: Iterable[Look], asked: Optional[Look]) -> Optional[Look]:
    """The one of a stop's examples that is on the screen: the one *asked* for, else the stop's own place."""
    return asked or next((look for look in looks if not any(look.text)), None)


def marked(line: str) -> list[tuple[str, bool]]:
    """A line of ``MainItem.lines`` in pieces, each with whether it differs from the other text's."""
    return [(piece, i % 2 == 1) for i, piece in enumerate(re.split(r'[\[\]]', line)) if piece]


def tour(found: Iterable[Stop], most: int = TOUR_STOPS) -> list[Stop]:
    """The stops of one tour: the first *most* of ``stops``'s order (newest release first, then
    value), a main item before the others, which are arranged area by area so the reader does not
    go back and forth."""
    mains, others = main_first(sorted(found, key=lambda stop: newest_first(stop.version))[:most])
    return mains + [stop for _area, inside in by_area(others) for stop in inside]


# --- the reader's state -----------------------------------------------------------

@dataclass(frozen=True)
class ReaderState:
    seen: str
    since: str
    missed: tuple[str, ...] = ()
    offered: str = ''
    offered_on: str = ''
    days: int = 0
    last_day: str = ''
    closed: bool = False

    def to_dict(self) -> dict:
        """What an app stores: plain JSON values."""
        return {**asdict(self), 'missed': list(self.missed)}

    @classmethod
    def from_dict(cls, raw: object) -> Optional['ReaderState']:
        """The state in a stored value; None when there is none or it cannot be read."""
        if not isinstance(raw, dict):
            return None
        try:
            seen, since = (str(raw[name]) for name in ('seen', 'since'))
            version_key(seen), version_key(since)
            return cls(
                seen=seen, since=since,
                missed=tuple(str(key) for key in (raw.get('missed') or ())),
                offered=str(raw.get('offered') or ''), offered_on=str(raw.get('offered_on') or ''),
                days=int(raw.get('days') or 0), last_day=str(raw.get('last_day') or ''),
                closed=bool(raw.get('closed')))
        except (KeyError, TypeError, ValueError):
            return None


def first_state(running: str) -> ReaderState:
    """A new reader, a fresh installation: everything is new to them, so nothing is news."""
    return ReaderState(seen=running, since=running)


def returning_state(remembered: Iterable[object], running: str, otherwise: str) -> ReaderState:
    """The state of a reader who was here before states were kept: the highest version named in
    what the app *remembered* about them (not above *running*; one older than the history counts as
    its first), else *otherwise*."""
    ceiling = version_key(running)
    named = [text for value in remembered if value for text in _FOUND_VERSION_RE.findall(str(value))]
    named = [text for text in named if version_key(text) <= ceiling]
    seen = max([FIRST_VERSION, *named], key=version_key) if named else otherwise
    return ReaderState(seen=seen, since=seen)


def fresh(state: ReaderState, shown: Iterable[Stop]) -> list[Stop]:
    """What is news to this reader, of the stops this copy can *show*."""
    low = version_key(state.seen)
    return [stop for stop in shown if version_key(stop.version) > low or stop.key in state.missed]


def start_version(state: ReaderState, shown: Iterable[Stop]) -> str:
    """The version What's New counts from for this reader."""
    return state.seen if newer_than(shown, state.seen) else state.since


def version_before_news(app: str, shown: Iterable[Stop]) -> str:
    """The release before the newest one with something to see: where What's New starts for a
    reader it knows nothing about."""
    newest = max((version_key(stop.version) for stop in shown), default=None)
    earlier = [release['version'] for release in releases(app)
               if newest is None or version_key(release['version']) < newest]
    return earlier[0] if earlier else FIRST_VERSION


@dataclass(frozen=True)
class Sign:
    """What an app shows now: the line (the desktop's bar), the dot, and the button they lead to."""
    line: bool = False
    dot: bool = False
    button: bool = False


def _days_from(then: str, today: date) -> Optional[int]:
    """The days from the ISO date *then* to *today*; None for no date, or one still to come (the
    clock was changed)."""
    try:
        passed = (today - date.fromisoformat(then)).days
    except ValueError:
        return None
    return passed if passed >= 0 else None


def _news_name(state: ReaderState, news: Sequence[Stop]) -> str:
    """What the current news is called: its newest version, or the stops whose data came late."""
    newest = max((stop.version for stop in news), key=version_key)
    if version_key(newest) > version_key(state.seen):
        return newest
    return '+' + '+'.join(sorted(stop.key for stop in news))


def line_stops(news: Sequence[Stop], most: int) -> list[Stop]:
    """The stops the home page's line names: those of the newest release in *news* that say how (``Stop.line``),
    else the first *most*."""
    said = [stop for stop in news if stop.line and stop.version == news[0].version] if len(news) > 1 else []
    return said or list(news[:most])


def _brings_a_major(state: ReaderState, news: Sequence[Stop]) -> bool:
    """Whether *news* holds an X.0.0 release that the last offer did not."""
    low = max((version_key(text) for text in (state.seen, *_FOUND_VERSION_RE.findall(state.offered))))
    return any(stop.version.endswith('.0.0') and version_key(stop.version) > low for stop in news)


def begin(state: ReaderState, news: Sequence[Stop], today: date) -> ReaderState:
    """The state with an offer for *news* begun, if one may begin today."""
    if not news:
        return state
    name = _news_name(state, news)
    if name == state.offered:
        return state
    passed = _days_from(state.offered_on, today)
    if passed is not None and passed < OFFER_DAYS and not _brings_a_major(state, news):
        return state
    return replace(state, offered=name, offered_on=today.isoformat(), days=0, last_day='', closed=False)


def sign(state: ReaderState, news: Sequence[Stop], today: date) -> Sign:
    """What to show for *news* today (``begin`` first)."""
    passed = _days_from(state.offered_on, today)
    if not state.offered or passed is None or passed >= OFFER_DAYS:
        return Sign()
    waiting = bool(news) and not state.closed
    return Sign(line=waiting and (state.days < LINE_DAYS or state.last_day == today.isoformat()),
                dot=waiting, button=True)


def count_day(state: ReaderState, today: date) -> ReaderState:
    """The line or bar was shown today. The same day counts once."""
    day = today.isoformat()
    return state if state.last_day == day else replace(state, days=state.days + 1, last_day=day)


def acknowledge(state: ReaderState, running: str, shown: Iterable[Stop],
                waiting: Iterable[Stop] = ()) -> ReaderState:
    """The reader opened the news, took the tour or closed the sign. The stops *waiting* for
    their data are kept, to be news when it comes; one that comes back after the reader had seen
    it is not."""
    news = fresh(state, shown)
    missed = tuple(stop.key for stop in fresh(state, waiting))
    begun = bool(newer_than(news, state.seen))
    return replace(state, seen=max(state.seen, running, key=version_key),
                   since=state.seen if begun else state.since, missed=missed, closed=True)


# --- the checks -------------------------------------------------------------------

def problems(app: str, source: Sequence[Stop], versions: Iterable[str], gates: Iterable[str]) -> list[str]:
    """Everything wrong with an app's stops, one sentence each. *versions*: the releases that
    exist; *gates*: the readiness checks the app answers."""
    versions, gates = set(versions) | {NEXT[app]}, set(gates) | {''}
    out, seen = [], set()
    for stop in source:
        where = f'{app} {stop.key}'
        if not _SLUG_RE.match(stop.key):
            out.append(f'{where}: the key is not a lower-case slug')
        if stop.key in seen:
            out.append(f'{where}: listed twice')
        seen.add(stop.key)
        if stop.version not in versions:
            out.append(f'{where}: no release {stop.version}')
        if stop.area not in AREAS:
            out.append(f'{where}: no area {stop.area!r}')
        if stop.needs not in gates:
            out.append(f'{where}: no readiness check {stop.needs!r}')
        if not all(re.match(r'^\w+$' if app == 'desktop' else _SLUG_RE, name) for name in stop.mark):
            out.append(f'{where}: a marked control has no such name')
        if stop.state not in STATES:
            out.append(f'{where}: no state {stop.state!r}')
        if app == 'web' and not stop.show.startswith('/'):
            out.append(f'{where}: {stop.show!r} is not a page of the site')
        if app == 'desktop' and not re.match(r'^[a-z]+:\w+$', stop.show):
            out.append(f'{where}: {stop.show!r} is not "<tab>:<widget>"')
        if stop.version != NEXT[app] and any('{' in text for text in (*stop.title, *stop.text)):
            out.append(f'{where}: released with a number not written in')
        for name, pair in (('title', stop.title), ('text', stop.text), ('was', stop.was), ('line', stop.line)):
            if pair is None and name in ('was', 'line'):
                continue
            if len(pair) != 2 or not all(isinstance(text, str) and text.strip() for text in pair):
                out.append(f'{where}: the {name} needs English and Hebrew')
    return out
