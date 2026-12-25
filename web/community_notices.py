# -*- coding: utf-8 -*-
"""What is new for one reader: the notices in their account menu and on the Community page's "Mine" tab.

* somebody answered a post of theirs, or a post they answered too;
* a correction of theirs was reviewed: approved, or not accepted, with the reviewer's words.

The answers come out of what the Community page keeps anyway (``web/community_feed.py``). The reviewed
corrections, the anonymous answers that are the reader's own, and for a reviewer the number of
corrections that wait are read with the reader's own client and kept for ``KEEP_SECONDS``.

A notice is **new** until the reader opens the menu after it came. Up to where they have seen is kept
with the session (``web/safe_storage.py``), so on another device a notice of the last ``RECENT_DAYS`` is
new once more.

``load`` blocks (network): call it in a worker, with a client built on the event loop.
Tests: tests/test_community_notices.py.
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional

from web import community_feed as feed
from web.community_feed import Author, Community, Place, Post
from web.safe_storage import safe_user_get, safe_user_set

logger = logging.getLogger(__name__)

ANSWERED, ALSO_ANSWERED, APPROVED, NOT_ACCEPTED = 'answered', 'also_answered', 'approved', 'not_accepted'
KEEP_SECONDS = 120
RECENT_DAYS = 30
#: The newest reviewed corrections read, and the readers whose rows are kept at one time.
MOST_REVIEWED, MOST_READERS = 100, 500
_SEEN_KEY = 'community_notices_seen'


@dataclass(frozen=True)
class Notice:
    kind: str
    at: str                             # when it happened, as the database writes it
    url: str
    post: Optional[Post] = None         # an answer: the post
    author: Author = Author()           # an answer: who wrote it, without a name when anonymous
    place: Optional[Place] = None       # a review: the manuscript
    pages: tuple = ()                   # a review: the numbers of the images
    count: int = 1                      # a review: how many corrections
    reason: str = ''                    # not accepted: the reviewer's words


@dataclass(frozen=True)
class News:
    notices: tuple = ()                 # of Notice, newest first
    open_questions: int = 0
    to_review: int = 0                  # corrections that wait, for who may review them

    def new(self, seen: str) -> tuple:
        return tuple(notice for notice in self.notices if notice.at > seen)


@dataclass(frozen=True)
class _Own:
    """What only the reader's own client reads."""
    reviewed: tuple = ()
    answers: frozenset = frozenset()    # ids of the anonymous answers that are the reader's
    to_review: int = 0
    asked: frozenset = frozenset()      # ids of the anonymous answers there were when it was read


# --- the notices -----------------------------------------------------------------------------------

def _answers(community: Community, user_id: str, own: Iterable[int]) -> list:
    """The newest answer by somebody else to each post the reader wrote, or answered before it."""
    own = set(own)
    since: dict[int, str] = {}                              # post -> the reader's first answer to it
    for reply in community.replies:
        if reply.author.id == user_id or reply.id in own:
            since[reply.post_id] = min(since.get(reply.post_id, reply.created_at), reply.created_at)
    out: dict[int, Notice] = {}
    for reply in sorted(community.replies, key=lambda r: r.created_at, reverse=True):
        post = community.post(reply.post_id)
        if post is None or reply.post_id in out or reply.author.id == user_id or reply.id in own:
            continue
        if post.author.id == user_id:
            kind = ANSWERED
        elif reply.post_id in since and reply.created_at > since[reply.post_id]:
            kind = ALSO_ANSWERED
        else:
            continue
        out[reply.post_id] = Notice(kind, reply.created_at, f'{post.url}#answer', post=post, author=reply.author)
    return list(out.values())


def _reviews(rows: Iterable[dict], user_id: str) -> list:
    """The reviewed corrections, those of one manuscript with one outcome together."""
    groups: dict[tuple, list] = {}
    for row in rows:
        if row.get('reviewed_at') and row.get('reviewed_by') != user_id and row.get('status') in (
                'approved', 'rejected'):
            groups.setdefault((row.get('sys_id') or row.get('shelfmark'), row['status']), []).append(row)
    out = []
    for (_manuscript, status), group in groups.items():
        newest = max(group, key=lambda row: row['reviewed_at'])
        approved = status == 'approved'
        out.append(Notice(
            APPROVED if approved else NOT_ACCEPTED, newest['reviewed_at'],
            feed.correction_url(newest['id']) if approved else '/corrections',
            place=Place(str(newest.get('sys_id') or ''), str(newest.get('shelfmark') or '')),
            pages=tuple(sorted({row['page_number'] for row in group if row.get('page_number')})),
            count=len(group),
            reason='' if approved else (newest.get('rejection_reason') or newest.get('notes') or '').strip()))
    return out


def build(community: Community, own: _Own, user_id: str) -> News:
    notices = _answers(community, user_id, own.answers) + _reviews(own.reviewed, user_id)
    return News(tuple(sorted(notices, key=lambda notice: notice.at, reverse=True)),
                len(community.open_questions), own.to_review)


# --- reading ---------------------------------------------------------------------------------------

_lock = threading.Lock()
_kept: dict[str, tuple] = {}            # reader -> (when it was read, _Own), the oldest first


def _read_own(user_id: str, client: Any, community: Community, reviewer: bool) -> _Own:
    from web.supabase_client import get_my_discovery_response_ids
    reviewed = client.table('corrections').select(
        'id, sys_id, shelfmark, page_number, status, reviewed_by, reviewed_at, rejection_reason, notes').eq(
        'author_id', user_id).not_.is_('reviewed_at', 'null').order(
        'reviewed_at', desc=True).limit(MOST_REVIEWED).execute().data or []
    waiting = 0
    if reviewer:
        waiting = client.table('corrections').select('id', count='exact').eq(
            'status', 'pending').neq('author_id', user_id).limit(1).execute().count or 0
    # The page cannot tell whose an anonymous answer is; the database answers its own author, for each post
    unsigned = {reply.post_id for reply in community.replies if reply.anonymous}
    answers = frozenset().union(*(get_my_discovery_response_ids(post, client=client) for post in unsigned))
    return _Own(tuple(reviewed), answers, waiting, _unsigned(community))


def _unsigned(community: Community) -> frozenset:
    return frozenset(reply.id for reply in community.replies if reply.anonymous)


def _own(user_id: str, community: Community) -> Optional[_Own]:
    """What is kept for the reader, unless an anonymous answer came since, which may be their own."""
    held = _kept.get(user_id)
    fresh = held and time.monotonic() - held[0] < KEEP_SECONDS and _unsigned(community) <= held[1].asked
    return held[1] if fresh else None


def kept(user_id: str) -> Optional[News]:
    """The reader's news when nothing has to be read for it; else None."""
    community = feed.kept()
    own = _own(user_id, community) if community is not None else None
    return build(community, own, user_id) if own is not None else None


def load(user_id: str, client: Any, reviewer: bool = False) -> News:
    community = feed.load()
    own = _own(user_id, community)
    if own is None:
        try:
            own = _read_own(user_id, client, community, reviewer)
        except Exception as e:          # the answers still show; asked for again at the next page
            logger.warning('A reader\'s reviewed corrections could not be read: %s', e)
            return build(community, _Own(), user_id)
        with _lock:
            _kept.pop(user_id, None)
            _kept[user_id] = (time.monotonic(), own)
            while len(_kept) > MOST_READERS:
                del _kept[next(iter(_kept))]
    return build(community, own, user_id)


# --- what the reader has seen ----------------------------------------------------------------------

def seen(user_id: str) -> str:
    """Up to when the reader has seen their notices; before the first time, all but the last weeks."""
    stored = safe_user_get(_SEEN_KEY)
    if isinstance(stored, dict) and isinstance(stored.get(user_id), str):
        return stored[user_id]
    return (datetime.now(timezone.utc) - timedelta(days=RECENT_DAYS)).isoformat()


def mark_seen(user_id: str, news: News) -> None:
    """The reader has seen *news*. By its newest notice, not by this server's clock."""
    if news.notices and news.notices[0].at > seen(user_id):
        stored = safe_user_get(_SEEN_KEY)
        safe_user_set(_SEEN_KEY, {**(stored if isinstance(stored, dict) else {}), user_id: news.notices[0].at})


__all__ = ['ALSO_ANSWERED', 'ANSWERED', 'APPROVED', 'NOT_ACCEPTED', 'News', 'Notice', 'build', 'kept', 'load',
           'mark_seen', 'seen']
