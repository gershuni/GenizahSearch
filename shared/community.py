# -*- coding: utf-8 -*-
"""The community's data, for the website's Community page and the desktop's Community tab.

Six public tables hold what readers add: posts (``discoveries``) and who answered them and when
(``discovery_responses``; the answers' texts are read with the one post, ``shared/community_store.py``),
corrected readings (``corrections``), notes on manuscripts (``comments``), joins (``fragment_joins``) and
published puzzles (``published_joins``). ``read_rows`` reads them with their authors' public names, as plain
rows that can be kept in a file, and ``from_rows`` puts them in order as one ``Community``:

* a **post** carries the manuscripts it is about, out of its ``shelfmarks`` column (where both apps
  write them); an older post that names none takes them from the Browse links in its text. Each reader who
  found it helpful puts it ``HELPFUL_DAYS`` ahead of its date in the lists (``Post.standing``); one an admin
  pinned comes before all;
* **corrected pages**: one per page and person, the newest version (each keeps the automatic reading
  it began from, so the newest holds all of them), and those of one manuscript by one person
  together (``CorrectedManuscript``). Pages are counted anew in each volume, so a page of a manuscript
  in several volumes is known by its volume too (``volume_of``);
* **joins**: one person's joins that share a fragment are one group (``JoinGroup``).

``read_own`` / ``with_own`` give what only one account sees of its own: corrections that wait or were not
accepted, and private notes. ``author.id`` says whether an item is the reader's own; an anonymous post has no
author name anywhere in a ``Community`` nor in what ``read_rows`` returns.

Blocking (network) where a client is passed: call it in a worker. No normalization of what readers wrote.
Tests: tests/test_community_feed.py, tests/test_community_shared.py.
"""
from __future__ import annotations

import logging
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any, Callable, Iterable, Optional
from urllib.parse import parse_qs, urlsplit

from shared.shown_shelfmark import shown_now
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from shared.text_changes import Comparison, compare

logger = logging.getLogger(__name__)

#: The newest rows read of each table (each has some tens today).
MOST_ROWS = 500
#: How many days newer a post stands for each reader who found it helpful.
HELPFUL_DAYS = 7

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

    @property
    def standing(self) -> tuple:
        """Its place in a list: a pinned one first, then by its date, ``HELPFUL_DAYS`` later for each reader
        who found it helpful. So one that helps rises, and in time gives way to newer ones."""
        return self.pinned, _moment(self.created_at) + timedelta(days=HELPFUL_DAYS * max(0, self.helpful))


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
    #: 'approved' for all the public ones; one of the reader's own may be 'draft', 'pending' or 'rejected'.
    status: str = 'approved'
    #: Why it was not accepted, in the reviewer's words.
    reason: str = ''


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
    def status(self) -> str:
        return self.pages[0].status

    @property
    def reason(self) -> str:
        return next((page.reason for page in self.pages if page.reason), '')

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
    public: bool = True             # a private one is only ever its author's own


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

    def with_helpful(self, post_id: int, helpful: int) -> 'Community':
        """The same, where *helpful* readers now find a post helpful: with that number, in its new place."""
        posts = [replace(post, helpful=helpful) if post.id == post_id else post for post in self.posts]
        return replace(self, posts=tuple(newest_first(posts)))

    def of(self, user_id: Optional[str]) -> 'Community':
        """What one account added."""
        def mine(items: tuple) -> tuple:
            return tuple(item for item in items if user_id and item.author.id == user_id)
        return Community(mine(self.posts), mine(self.corrections), mine(self.notes), mine(self.joins),
                         mine(self.puzzles), self.failed)

    def __len__(self) -> int:
        return sum(map(len, (self.posts, self.corrections, self.notes, self.joins, self.puzzles)))


def _moment(value: str) -> datetime:
    """A row's date; the earliest there is for one that cannot be read."""
    try:
        at = datetime.fromisoformat((value or '').replace('Z', '+00:00'))
    except ValueError:
        return datetime.min.replace(tzinfo=timezone.utc)
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def post_url(post_id: int) -> str:
    return f'/discoveries/{post_id}'


def correction_url(correction_id: int) -> str:
    return f'/discoveries/correction/{correction_id}'


@lru_cache(maxsize=1024)
def compared(original: str, corrected: str) -> Comparison:
    """What a correction changed; kept, since every page shows the same ones (``compare_all`` fills it)."""
    return compare(original, corrected)


def first_change(manuscript: CorrectedManuscript) -> tuple:
    """What a list shows of a corrected manuscript: the ``Comparison`` of its first page that was not read
    anew, and in how many places its pages changed in all."""
    pages = [compared(page.original, page.corrected) for page in manuscript.pages]
    return (next((c for c in pages if c.changes and not c.rewritten), pages[0]), sum(len(c.changes) for c in pages))


def newest_first(items: Iterable[Any]) -> list:
    """Items of any kind in a list's order: by their date, and a post by its ``standing``."""
    return sorted(items, key=lambda item: item.standing if isinstance(item, Post) else (
        False, _moment(item.created_at)), reverse=True)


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
        named = shown_now(sys_id, str(shelfmark or '').strip())
        return Place(sys_id, named or (shelfmark_of(sys_id) if sys_id else ''), _page(page), volume)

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
                   key=lambda p: p.standing, reverse=True)
    pages = [CorrectedPage(row['id'], page_of(row), row.get('original_text') or '', row.get('corrected_text') or '',
                           author(row.get('author_id')), row.get('created_at') or '', status=row.get('status') or 'approved',
                           reason=(row.get('rejection_reason') or '').strip())
             for row in rows.get('corrections', ())]
    notes = [Note(row['id'], page_of(row), row['content'].strip(), author(row.get('author_id')), row.get('created_at') or '',
                  row.get('is_public') is not False)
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


def read_table(client: Any, table: str, **more: Any) -> list:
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


def volume_of(sys_id: str, ie_id: Optional[str]) -> str:
    """The volume a row's page is in; '' where the manuscript is in one. A row that names none was
    written on the first volume, or before volumes were told apart."""
    from genizah_core import get_volumes_for_sys_id
    volumes = get_volumes_for_sys_id(sys_id) if sys_id else []
    if len(volumes) < 2:
        return ''
    return ie_id or min(volumes, key=lambda v: v['suffix'])['ie_id']


def read_people(client: Any, ids: Iterable[Any]) -> dict:
    """The public names of these accounts, by id; {} when they cannot be read: the items show without."""
    ids = sorted({i for i in ids if i})
    try:
        return {p['id']: p for p in client.table('profiles').select(
            'id, full_name, username, affiliation').in_('id', ids).execute().data or []} if ids else {}
    except Exception as e:
        logger.error('Community: the names could not be read: %s', e)
        return {}


def _named(rows: dict) -> list:
    """The accounts whose names are shown: an anonymous post's is not asked for."""
    return [row.get(_TABLES[table][3]) for table in rows if table in _TABLES for row in rows[table]
            if not row.get('is_anonymous')] + [row.get('public_user_id') for row in rows.get('discovery_responses', ())]


def _with_the_readers(client: Any, table: str, reader: Optional[str]) -> tuple:
    """``read_table``, and where others' newer rows may have pushed the reader's own out, those too; and whether
    they could be read. When not, what was read for everybody is there all the same."""
    rows = read_table(client, table)
    if not reader or len(rows) < MOST_ROWS:
        return rows, True
    there = {row['id'] for row in rows}
    try:
        own = read_table(client, table, **{_TABLES[table][3]: reader})
    except Exception as e:
        logger.warning("Community: the reader's own older %s could not be read: %s", table, e)
        return rows, False
    return rows + [row for row in own if row['id'] not in there], True


def read_rows(client: Any, *, count_replies: Callable[[list], dict], puzzles: bool = True,
              reader: Optional[str] = None) -> dict:
    """Everything the page shows, as rows: ``{'rows': {table: rows}, 'people': {id: profile}, 'replies':
    {post id: how many}, 'failed': [parts], 'own_failed': [parts]}``. A table that cannot be read is in ``failed``;
    the others are read all the same. ``replies`` is None, with the posts in ``failed``, when the answers could not be counted.
    *reader*: an account whose own public rows are there however many newer ones others have added;
    ``own_failed``: the parts where its older ones could not be read."""
    tables = [t for t in _TABLES if puzzles or t != 'published_joins']
    rows: dict[str, list] = {}
    failed: set[str] = set()
    own_failed: set[str] = set()

    def one(table: str) -> None:
        try:
            rows[table], whole = _with_the_readers(client, table, reader)
            if not whole:
                own_failed.add(_TABLES[table][0])
        except Exception as e:
            logger.error('Community: %s could not be read: %s', table, e)
            failed.add(_TABLES[table][0])

    with ThreadPoolExecutor(max_workers=len(tables), thread_name_prefix='community') as pool:
        list(pool.map(one, tables))
    try:
        replies = count_replies([row['id'] for row in rows.get('discoveries', ())])
    except Exception as e:
        logger.error('Community: the answers could not be counted: %s', e)
        replies = None
        failed.add(POSTS)
    rows['discovery_responses'] = _read_replies(client) if replies else []
    return {'rows': rows, 'people': read_people(client, _named(rows)), 'replies': replies, 'failed': sorted(failed),
            'own_failed': sorted(own_failed)}


def nothing_read(read: dict) -> bool:
    """Whether not one table of ``read_rows`` was read: no answer, rather than an empty community."""
    return not any(table in read['rows'] for table in _TABLES)


def with_kept(read: dict, kept: Optional[dict]) -> tuple:
    """*read* with *kept*'s rows (an earlier ``read_rows``) of each table that could not be read now, or its
    numbers of answers, and the parts of the page those are."""
    if not (read['failed'] and kept):
        return read, frozenset()
    part = {table: _TABLES[table][0] for table in _TABLES if table not in read['rows']}
    lost = {table: kept['rows'][table] for table in part if table in kept['rows']}
    stale = {part[table] for table in lost}
    missing = {part[table] for table in part if table not in lost}
    replies = read['replies']
    if replies is None or 'discoveries' in lost:
        replies = kept['replies']
        (missing if replies is None else stale).add(POSTS)
    return ({**read, 'rows': {**read['rows'], **lost}, 'people': {**kept['people'], **read['people']}, 'replies': replies,
             'failed': sorted(missing)}, frozenset(stale))


def from_rows(read: dict, *, shelfmark_of: Callable[[str], str], thumbnail_of: Callable[[str], str] = lambda _path: '',
              volume_of: Callable[[str, Any], str] = volume_of) -> Community:
    """``read_rows``'s answer as a ``Community``, also after it was kept as JSON (whose keys are all text)."""
    return build(read['rows'], read['people'], replies={int(k): n for k, n in (read['replies'] or {}).items()},
                 shelfmark_of=shelfmark_of, thumbnail_of=thumbnail_of, failed=read['failed'], volume_of=volume_of)


def compare_all(community: Community) -> Community:
    """Work out what every correction changed, in the worker rather than as a page is drawn."""
    for manuscript in community.corrections:
        for page in manuscript.pages:
            compared(page.original, page.corrected)
    return community


#: What only an account itself sees of its own: table -> (its columns, the author's column).
_OWN = {
    'corrections': (_TABLES['corrections'][1] + ', status, rejection_reason', ('approved',), 'status'),
    'comments': (_TABLES['comments'][1] + ', is_public', (True,), 'is_public'),
}


def read_own(client: Any, user_id: str) -> dict:
    """The rows of one account that the public tables do not show, with its own client: corrections in any
    status but approved, and private notes. Raises when they cannot be read."""
    return {table: client.table(table).select(columns).eq('author_id', user_id).not_.in_(column, list(public)).order(
        'created_at', desc=True).limit(MOST_ROWS).execute().data or []
        for table, (columns, public, column) in _OWN.items()}


def with_own(mine: Community, rows: dict, *, shelfmark_of: Callable[[str], str],
             volume_of: Callable[[str, Any], str] = volume_of) -> Community:
    """*mine* (``Community.of``) with the account's own rows from ``read_own`` in their places. A page that was
    approved and then corrected again shows as both: the one in public, and the one that waits."""
    waiting = rows.get('corrections', ())
    parts = [build({'corrections': [row for row in waiting if row.get('status') == status]}, {}, replies={},
                   shelfmark_of=shelfmark_of, volume_of=volume_of).corrections
             for status in dict.fromkeys(row.get('status') for row in waiting)]         # whatever they are
    private = build({'comments': rows.get('comments', ())}, {}, replies={}, shelfmark_of=shelfmark_of,
                    volume_of=volume_of).notes
    return replace(
        mine, corrections=tuple(sorted((*mine.corrections, *(m for part in parts for m in part)),
                                       key=lambda m: m.created_at, reverse=True)),
        notes=tuple(sorted((*mine.notes, *private), key=lambda note: note.created_at, reverse=True)))


__all__ = ['Author', 'CORRECTIONS', 'Community', 'CorrectedManuscript', 'CorrectedPage', 'FINDING', 'HELPFUL_DAYS',
           'IDENTIFICATION', 'JOINS', 'Join', 'JoinGroup', 'KINDS', 'MOST_ROWS', 'NOTES', 'Note', 'POSTS', 'Place', 'Post',
           'Puzzle', 'QUESTION', 'Reply', 'build', 'compare_all', 'compared', 'correction_url', 'corrected_manuscripts',
           'first_change', 'from_rows', 'join_groups', 'linked_place', 'newest_first', 'nothing_read', 'page_url',
           'places_of', 'post_url', 'read_own', 'read_people', 'read_rows', 'read_table', 'volume_of', 'with_kept',
           'with_own']
