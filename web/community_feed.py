# -*- coding: utf-8 -*-
"""What the Community page shows, read once and put in order.

Six public tables hold what readers add: posts (``discoveries``) and who answered them and when
(``discovery_responses``; the answers' texts are read by the post's own page), corrected readings
(``corrections``), notes on manuscripts (``comments``), joins (``fragment_joins``) and published
puzzles (``published_joins``). ``load`` reads them with their authors' public names and gives one
``Community``:

* a **post** carries the manuscripts it is about, out of its ``shelfmarks`` column (where both apps
  write them); an older post that names none takes them from the Browse links in its text;
* **corrected pages**: one per page and person, the newest version (each keeps the automatic reading
  it began from, so the newest holds all of them), and those of one manuscript by one person
  together (``CorrectedManuscript``). Pages are counted anew in each volume, so a page of a manuscript
  in several volumes is known by its volume too (``volume_of``);
* **joins**: one person's joins that share a fragment are one group (``JoinGroup``).

Everything here is public and the same for every visitor: it is read with the anonymous client and
kept for ``KEEP_SECONDS``, then shown while it is read again; whoever writes calls ``forget`` after it. ``author.id`` stays on the server:
it says whether an item is the visitor's own. An anonymous post has no author name anywhere in what
``load`` returns. ``load`` holds the newest rows only, so the page of one post or one correction asks
``find_post`` / ``find_correction``, which read what is older by its id.

Blocking (network): call it in a worker. Tests: tests/test_community_feed.py.
"""
from __future__ import annotations

import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from functools import lru_cache
from typing import Any, Callable, Iterable, Optional
from urllib.parse import parse_qs, urlsplit

from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from shared.text_changes import Comparison, compare
from web.feature_flags import WEB_PUZZLE_ENABLED

logger = logging.getLogger(__name__)

KEEP_SECONDS = 60
#: Until this age what is kept is still shown, and read again behind the visitor's back.
STALE_SECONDS = 900
#: The newest rows read of each table (each has some tens today).
MOST_ROWS = 500

QUESTION, IDENTIFICATION, FINDING = 'question', 'identification', 'discovery'
#: ``discoveries.type`` -> the kind it is shown as; the other values the column allows are findings.
KINDS = {'question': QUESTION, 'identification': IDENTIFICATION}
POSTS, CORRECTIONS, NOTES, JOINS = 'posts', 'corrections', 'notes', 'joins'

_BROWSE_LINK = re.compile(r'/(?:browse\?|manuscript/)[^\s<>"]*')


@dataclass(frozen=True)
class Author:
    """Who made it. ``name`` is '' for an anonymous post and for an account that is gone."""
    id: Optional[str] = None
    name: str = ''
    affiliation: str = ''


@dataclass(frozen=True)
class Place:
    """A manuscript, and the image when one was named. ``volume`` (an IE id) only where the manuscript
    has several, each with its own image 1."""
    sys_id: str = ''
    shelfmark: str = ''
    page: Optional[int] = None
    volume: str = ''

    @property
    def browse_url(self) -> str:
        if not self.sys_id:
            return ''
        return (f'/browse?sys_id={self.sys_id}' + (f'&page={self.page}' if self.page else '')
                + (f'&volume_ie={self.volume}' if self.volume else ''))

    @property
    def volume_number(self) -> int:
        """The volume as readers count it; 0 where there is one."""
        from genizah_core import resolve_volume_suffix
        return resolve_volume_suffix(self.sys_id, self.volume) if self.volume else 0


@dataclass(frozen=True)
class Post:
    id: int
    kind: str
    title: str
    text: str
    places: tuple = ()
    author: Author = Author()
    anonymous: bool = False
    created_at: str = ''
    pinned: bool = False
    answered: bool = False
    helpful: int = 0
    replies: int = 0

    @property
    def open_question(self) -> bool:
        return self.kind == QUESTION and not self.answered

    @property
    def url(self) -> str:
        return post_url(self.id)


@dataclass(frozen=True)
class Reply:
    """An answer to a post, without its text. An anonymous one has no author at all, not even an id."""
    id: int
    post_id: int
    author: Author = Author()
    anonymous: bool = False
    created_at: str = ''


@dataclass(frozen=True)
class CorrectedPage:
    id: int
    place: Place
    original: str
    corrected: str
    author: Author = Author()
    created_at: str = ''
    #: Every version this person saved of the page, this one's id included.
    versions: tuple = ()


@dataclass(frozen=True)
class CorrectedManuscript:
    pages: tuple                    # of CorrectedPage, by image

    @property
    def place(self) -> Place:
        return self.pages[0].place

    @property
    def author(self) -> Author:
        return self.pages[0].author

    @property
    def created_at(self) -> str:
        return max(page.created_at for page in self.pages)

    @property
    def url(self) -> str:
        return correction_url(self.pages[0].id)

    @property
    def versions(self) -> tuple:
        return tuple(version for page in self.pages for version in page.versions or (page.id,))


@dataclass(frozen=True)
class Note:
    id: int
    place: Place
    text: str
    author: Author = Author()
    created_at: str = ''


@dataclass(frozen=True)
class Join:
    id: int
    a: Place
    b: Place
    kind: str
    notes: str = ''


@dataclass(frozen=True)
class JoinGroup:
    joins: tuple                    # of Join, oldest first
    author: Author = Author()
    created_at: str = ''

    @property
    def kind(self) -> str:
        return self.joins[0].kind

    @property
    def places(self) -> tuple:
        """The fragments, once each: the one most of the joins share first."""
        out: list[Place] = []
        uses: dict[tuple, int] = {}
        for join in self.joins:
            for place in (join.a, join.b):
                key = (place.sys_id, place.shelfmark)
                uses[key] = uses.get(key, 0) + 1
                if uses[key] == 1:
                    out.append(place)
        return tuple(sorted(out, key=lambda p: -uses[(p.sys_id, p.shelfmark)]))

    @property
    def notes(self) -> tuple:
        return tuple(dict.fromkeys(join.notes.strip() for join in self.joins if join.notes.strip()))


@dataclass(frozen=True)
class Puzzle:
    id: str
    title: str
    notes: str = ''
    shelfmarks: tuple = ()
    thumbnail: str = ''
    author: Author = Author()
    created_at: str = ''


@dataclass(frozen=True)
class Community:
    posts: tuple = ()
    corrections: tuple = ()         # of CorrectedManuscript
    notes: tuple = ()
    joins: tuple = ()               # of JoinGroup
    puzzles: tuple = ()
    #: The parts that could not be read: shown as such, never as empty.
    failed: frozenset = field(default_factory=frozenset)
    replies: tuple = ()             # of Reply, newest first

    @property
    def questions(self) -> tuple:
        return tuple(post for post in self.posts if post.kind == QUESTION)

    @property
    def findings(self) -> tuple:
        return tuple(post for post in self.posts if post.kind != QUESTION)

    @property
    def open_questions(self) -> tuple:
        return tuple(post for post in self.posts if post.open_question)

    @property
    def corrected_pages(self) -> int:
        """Pages, not versions and not people: two readers' corrections of one page are one page."""
        return len({(page.place.sys_id, page.place.volume, page.place.page)
                    for manuscript in self.corrections for page in manuscript.pages})

    def post(self, post_id: int) -> Optional[Post]:
        return next((post for post in self.posts if post.id == post_id), None)

    def correction(self, correction_id: int) -> Optional[CorrectedManuscript]:
        return next((m for m in self.corrections if correction_id in m.versions), None)

    def about(self, sys_id: str) -> tuple:
        """The posts about one manuscript, newest first."""
        return tuple(sorted((post for post in self.posts if any(p.sys_id == sys_id for p in post.places)),
                            key=lambda post: post.created_at, reverse=True)) if sys_id else ()

    def of(self, user_id: Optional[str]) -> 'Community':
        """What one account added."""
        def mine(items: tuple) -> tuple:
            return tuple(item for item in items if user_id and item.author.id == user_id)
        return Community(mine(self.posts), mine(self.corrections), mine(self.notes), mine(self.joins),
                         mine(self.puzzles), self.failed)

    def __len__(self) -> int:
        return sum(map(len, (self.posts, self.corrections, self.notes, self.joins, self.puzzles)))


def post_url(post_id: int) -> str:
    return f'/discoveries/{post_id}'


def correction_url(correction_id: int) -> str:
    return f'/discoveries/correction/{correction_id}'


@lru_cache(maxsize=1024)
def compared(original: str, corrected: str) -> Comparison:
    """What a correction changed; kept, since every visitor's page shows the same ones (``read`` fills it)."""
    return compare(original, corrected)


# --- the rows --------------------------------------------------------------------------------------

def _page(value: Any) -> Optional[int]:
    try:
        return int(value) if int(value) > 0 else None
    except (TypeError, ValueError):
        return None


def page_url(row: dict) -> str:
    """Where Browse opens the page a correction's or a comment's row is about, in its volume."""
    sys_id = str(row.get('document_id') or row.get('sys_id') or row.get('system_id') or '')
    return Place(sys_id, '', _page(row.get('page_number')), volume_of(sys_id, row.get('ie_id'))).browse_url


def linked_place(url: str) -> Optional[Place]:
    """The manuscript a link of this site opens, with the image and the volume it names; None for any
    other link. What a sentence puts after the address (a full stop, a bracket) is not part of it."""
    parts = urlsplit(url)
    query = parse_qs(parts.query)

    def value(name: str, form: str) -> str:
        found = re.match(form, (query.get(name) or [''])[0])
        return found[0] if found else ''
    sys_id = value('sys_id', r'\d+') or ''.join(re.findall(r'^/manuscript/(\d+)', parts.path))
    if not CORPUS_SYS_ID_RE.fullmatch(sys_id):
        return None
    return Place(sys_id, '', _page(value('page', r'\d+')), value('volume_ie', r'IE\d+'))


def places_of(shelfmarks: Any, text: str = '') -> tuple:
    """The manuscripts of a post: its ``shelfmarks`` entries (dictionaries; an older desktop version
    wrote bare shelfmarks), else the Browse links in *text*. Each once."""
    out: list[Place] = []
    for entry in shelfmarks if isinstance(shelfmarks, list) else []:
        if isinstance(entry, str):
            entry = {'shelfmark': entry}
        if isinstance(entry, dict):
            out.append(Place(str(entry.get('document_id') or entry.get('sys_id') or ''),
                             str(entry.get('shelfmark') or '').strip(), _page(entry.get('page_number')),
                             str(entry.get('ie_id') or '')))
    out = [place for place in out if place.sys_id or place.shelfmark]
    linked = [place for place in map(linked_place, _BROWSE_LINK.findall(text or '')) if place]
    named = {place.sys_id: place for place in reversed(linked) if place.page}

    def placed(place: Place) -> Place:
        """An entry that names no image, or no volume, takes the one its own link names."""
        link = named.get(place.sys_id)
        if link and not place.volume and place.page in (None, link.page):
            return replace(place, page=link.page, volume=link.volume)
        return place
    out = [placed(place) for place in out] or linked
    once: dict[tuple, Place] = {}
    for place in out:
        once.setdefault((place.sys_id, place.shelfmark), place)
    return tuple(once.values())


def corrected_manuscripts(pages: Iterable[CorrectedPage]) -> tuple:
    """The newest version of each page each person corrected, by manuscript and person, newest first."""
    newest: dict[tuple, CorrectedPage] = {}
    for page in sorted(pages, key=lambda p: (p.created_at, p.id)):
        key = (page.place.sys_id or page.place.shelfmark, page.author.id, page.place.volume, page.place.page)
        before = newest[key].versions if key in newest else ()
        newest[key] = replace(page, versions=(*before, page.id))
    groups: dict[tuple, list[CorrectedPage]] = {}
    for (manuscript, person, _volume, _n), page in newest.items():
        groups.setdefault((manuscript, person), []).append(page)
    out = [CorrectedManuscript(tuple(sorted(group, key=lambda p: (p.place.volume_number, p.place.page or 0, p.id))))
           for group in groups.values()]
    return tuple(sorted(out, key=lambda m: m.created_at, reverse=True))


def join_groups(rows: Iterable[tuple]) -> tuple:
    """``(Join, Author, created_at)`` rows as groups: one person's joins of one kind that share a
    fragment. Newest first, by the newest join in the group."""
    groups: list[dict] = []
    for join, author, created_at in sorted(rows, key=lambda row: (row[2], row[0].id)):
        ends = {place.sys_id or place.shelfmark for place in (join.a, join.b)}
        same = [g for g in groups if g['key'] == (author.id, join.kind) and g['ends'] & ends]
        group = {'key': (author.id, join.kind), 'author': author, 'at': created_at,
                 'ends': ends.union(*(g['ends'] for g in same)),
                 'joins': [j for g in same for j in g['joins']] + [join]}
        groups = [g for g in groups if g not in same] + [group]
    return tuple(JoinGroup(tuple(g['joins']), g['author'], g['at'])
                 for g in sorted(groups, key=lambda g: g['at'], reverse=True))


def _reply(row: dict, author: Callable[[Any], Author]) -> Reply:
    anonymous = bool(row.get('is_anonymous'))
    return Reply(row['id'], row['discovery_id'], Author() if anonymous else author(row.get('public_user_id')),
                 anonymous, row.get('created_at') or '')


def build(rows: dict, people: dict, *, replies: dict, shelfmark_of: Callable[[str], str],
          thumbnail_of: Callable[[str], str] = lambda _path: '', failed: Iterable[str] = (),
          volume_of: Callable[[str, Any], str] = lambda _sys_id, ie_id: ie_id or '') -> Community:
    """The tables' *rows* (by table name) as a ``Community``."""
    def author(user_id: Any) -> Author:
        profile = people.get(user_id) or {}
        return Author(user_id, profile.get('full_name') or profile.get('username') or '',
                      profile.get('affiliation') or '')

    def place(sys_id: Any, shelfmark: Any, page: Any = None, volume: str = '') -> Place:
        sys_id = str(sys_id or '')
        return Place(sys_id, str(shelfmark or '').strip() or (shelfmark_of(sys_id) if sys_id else ''), _page(page),
                     volume)

    def page_of(row: dict) -> Place:
        return place(row.get('sys_id'), row.get('shelfmark'), row.get('page_number'),
                     volume_of(str(row.get('sys_id') or ''), row.get('ie_id')))

    def post(row: dict) -> Post:
        anonymous = bool(row.get('is_anonymous'))
        places = tuple(place(p.sys_id, p.shelfmark, p.page, p.volume and volume_of(p.sys_id, p.volume))
                       for p in places_of(row.get('shelfmarks'), row.get('content') or ''))
        return Post(row['id'], KINDS.get(row.get('type'), FINDING), (row.get('title') or '').strip(),
                    (row.get('content') or '').strip(), places,
                    Author(row.get('user_id')) if anonymous else author(row.get('user_id')), anonymous,
                    row.get('created_at') or '', bool(row.get('is_pinned')), row.get('status') == 'answered',
                    row.get('upvotes') or 0, replies.get(row['id'], 0))

    posts = sorted((post(row) for row in rows.get('discoveries', ())),
                   key=lambda p: (p.pinned, p.created_at), reverse=True)
    pages = [CorrectedPage(row['id'], page_of(row), row.get('original_text') or '', row.get('corrected_text') or '',
                           author(row.get('author_id')), row.get('created_at') or '')
             for row in rows.get('corrections', ())]
    notes = [Note(row['id'], page_of(row), row['content'].strip(), author(row.get('author_id')), row.get('created_at') or '')
             for row in rows.get('comments', ()) if (row.get('content') or '').strip()]
    joins = [(Join(row['id'], place(row.get('fragment_a_sys_id'), row.get('fragment_a_shelfmark')),
                   place(row.get('fragment_b_sys_id'), row.get('fragment_b_shelfmark')),
                   row.get('join_type') or 'uncertain', row.get('notes') or ''),
              author(row.get('user_id')), row.get('created_at') or '')
             for row in rows.get('fragment_joins', ())]
    puzzles = [Puzzle(str(row['id']), (row.get('title') or '').strip(), (row.get('notes') or '').strip(),
                      tuple(row.get('shelfmarks') or ()),
                      thumbnail_of(row['thumbnail_path']) if row.get('thumbnail_path') else '',
                      author(row.get('user_id')), row.get('created_at') or '')
               for row in rows.get('published_joins', ())]
    return Community(tuple(posts), corrected_manuscripts(pages), tuple(notes), join_groups(joins),
                     tuple(puzzles), frozenset(failed),
                     tuple(_reply(row, author) for row in rows.get('discovery_responses', ())))


# --- reading ---------------------------------------------------------------------------------------

#: table -> (the part of the page it fills, its columns, the public rows' filter, the author's column)
_TABLES = {
    'discoveries': (POSTS, 'id, user_id, type, title, content, shelfmarks, is_anonymous, is_pinned, status, '
                           'upvotes, created_at', ('is_hidden', False), 'user_id'),
    'corrections': (CORRECTIONS, 'id, author_id, sys_id, ie_id, shelfmark, page_number, original_text, '
                                 'corrected_text, created_at', ('status', 'approved'), 'author_id'),
    'comments': (NOTES, 'id, author_id, sys_id, ie_id, shelfmark, page_number, content, created_at',
                 ('is_public', True), 'author_id'),
    'fragment_joins': (JOINS, 'id, user_id, fragment_a_sys_id, fragment_a_shelfmark, fragment_b_sys_id, '
                              'fragment_b_shelfmark, join_type, notes, created_at', None, 'user_id'),
    'published_joins': (JOINS, 'id, user_id, title, notes, shelfmarks, thumbnail_path, created_at',
                        ('is_published', True), 'user_id'),
}


def _read(client: Any, table: str, **more: Any) -> list:
    """The newest public rows of *table*; *more*: the values its other columns must have."""
    _part, columns, only, _author = _TABLES[table]
    query = client.table(table).select(columns)
    for column, value in ([only] if only else []) + list(more.items()):
        query = query.eq(column, value)
    return query.order('created_at', desc=True).limit(MOST_ROWS).execute().data or []


def _read_replies(client: Any) -> list:
    """The newest answers, or [] when they could not be read: the page shows the rest without them."""
    try:
        return client.table('discovery_responses').select(
            'id, discovery_id, public_user_id, is_anonymous, created_at').order(
            'created_at', desc=True).limit(MOST_ROWS).execute().data or []
    except Exception as e:
        logger.error('Community: the answers could not be read: %s', e)
        return []


def _shelfmark_of(sys_id: str) -> str:
    from web.state import state
    try:
        return state.meta_mgr.get_meta_for_id(sys_id)[0] or ''
    except Exception:       # the metadata is still loading, or does not know this manuscript
        return ''


def volume_of(sys_id: str, ie_id: Optional[str]) -> str:
    """The volume a row's page is in; '' where the manuscript is in one. A row that names none was
    written on the first volume, or before volumes were told apart."""
    from genizah_core import get_volumes_for_sys_id
    volumes = get_volumes_for_sys_id(sys_id) if sys_id else []
    if len(volumes) < 2:
        return ''
    return ie_id or min(volumes, key=lambda v: v['suffix'])['ie_id']


def _people(client: Any, ids: Iterable[Any]) -> dict:
    """The public names of these accounts, by id; {} when they cannot be read: the items show without."""
    ids = sorted({i for i in ids if i})
    try:
        return {p['id']: p for p in client.table('profiles').select(
            'id, full_name, username, affiliation').in_('id', ids).execute().data or []} if ids else {}
    except Exception as e:
        logger.error('Community: the names could not be read: %s', e)
        return {}


def _read_post(post_id: int) -> Optional[Post]:
    from web.supabase_client import count_discovery_responses, get_client
    client = get_client()
    rows = _read(client, 'discoveries', id=post_id)
    if not rows:
        return None
    return build({'discoveries': rows}, _people(client, [rows[0].get('user_id')]),
                 replies=count_discovery_responses([post_id], client=client),
                 shelfmark_of=_shelfmark_of, volume_of=volume_of).post(post_id)


def _read_correction(correction_id: int) -> Optional[CorrectedManuscript]:
    from web.supabase_client import get_client
    client = get_client()
    rows = _read(client, 'corrections', id=correction_id)
    if rows and rows[0].get('sys_id') and rows[0].get('author_id'):     # with the reader's other pages of it
        rows = _read(client, 'corrections', sys_id=rows[0]['sys_id'], author_id=rows[0]['author_id'])
    if not rows:
        return None
    return build({'corrections': rows}, _people(client, [rows[0].get('author_id')]), replies={},
                 shelfmark_of=_shelfmark_of, volume_of=volume_of).correction(correction_id)


def _find(kept_one: Callable[[Community], Any], read_one: Callable[[int], Any], item_id: int) -> Any:
    try:
        found = kept_one(load())
    except Exception as e:          # the whole did not come; the one may
        logger.warning('Community could not be read: %s', e)
        found = None
    return found or (read_one(item_id) if 0 < item_id < 2 ** 63 else None)


def find_post(post_id: int) -> Optional[Post]:
    """The post, however old; None when it is not there or is hidden. Raises when that cannot be told."""
    return _find(lambda community: community.post(post_id), _read_post, post_id)


def find_correction(correction_id: int) -> Optional[CorrectedManuscript]:
    """The corrected manuscript this correction is in, as ``find_post``: approved ones only."""
    return _find(lambda community: community.correction(correction_id), _read_correction, correction_id)


def read(client: Any = None) -> Community:
    """Read everything now. A table that cannot be read is named in ``failed``; the others show."""
    from web.supabase_client import count_discovery_responses, get_client
    if client is None:
        client = get_client()
    tables = [t for t in _TABLES if WEB_PUZZLE_ENABLED or t != 'published_joins']
    rows: dict[str, list] = {}
    failed: set[str] = set()

    def one(table: str) -> None:
        try:
            rows[table] = _read(client, table)
        except Exception as e:
            logger.error('Community: %s could not be read: %s', table, e)
            failed.add(_TABLES[table][0])

    with ThreadPoolExecutor(max_workers=len(tables), thread_name_prefix='community') as pool:
        list(pool.map(one, tables))
    replies = count_discovery_responses([row['id'] for row in rows.get('discoveries', ())], client=client)
    answers = _read_replies(client) if replies else []
    people = _people(client, [row.get(_TABLES[t][3]) for t in rows for row in rows[t]]
                     + [row.get('public_user_id') for row in answers])
    community = build({**rows, 'discovery_responses': answers}, people, replies=replies, shelfmark_of=_shelfmark_of,
                      failed=failed, volume_of=volume_of,
                      thumbnail_of=lambda path: client.storage.from_('puzzle-images').get_public_url(path))
    for manuscript in community.corrections:        # here, in the worker, rather than as a page is drawn
        for page in manuscript.pages:
            compared(page.original, page.corrected)
    return community


_lock = threading.Lock()                # one read at a time
_kept: Optional[tuple] = None           # (when it was read, Community)
_writes = 0


def _read_and_keep() -> Community:
    """Read, for the visitors who come together, once. The caller holds the lock."""
    global _kept
    writes = _writes
    community = read()
    # A part that failed is asked for again by the next visitor, and so is what was written meanwhile.
    if not community.failed and writes == _writes:
        _kept = (time.monotonic(), community)
    return community


def _refresh() -> None:
    try:
        _read_and_keep()
    except Exception as e:
        logger.warning('Community: reading it again failed: %s', e)
    finally:
        _lock.release()


def kept() -> Optional[Community]:
    """What is kept and still fresh, without waiting; None when ``load`` would read."""
    held = _kept
    return held[1] if held and time.monotonic() - held[0] < KEEP_SECONDS else None


def load() -> Community:
    """The community as it was read at most ``STALE_SECONDS`` ago; past ``KEEP_SECONDS`` it is read
    again, in the background."""
    held = _kept
    age = time.monotonic() - held[0] if held else STALE_SECONDS
    if held and age < STALE_SECONDS:
        if age >= KEEP_SECONDS and _lock.acquire(blocking=False):
            threading.Thread(target=_refresh, name='community-refresh', daemon=True).start()
        return held[1]
    with _lock:
        if _kept and _kept is not held:         # read while this visitor waited
            return _kept[1]
        return _read_and_keep()


def forget() -> None:
    """Something was written: the next ``load`` reads again."""
    global _kept, _writes
    _writes += 1
    _kept = None


__all__ = ['Author', 'Community', 'compared', 'CorrectedManuscript', 'CorrectedPage', 'Join', 'JoinGroup', 'Note', 'Place',
           'Post', 'Puzzle', 'Reply', 'build', 'correction_url', 'corrected_manuscripts', 'find_correction', 'find_post',
           'forget', 'join_groups', 'kept', 'linked_place', 'load', 'page_url', 'places_of', 'post_url', 'read', 'volume_of']
