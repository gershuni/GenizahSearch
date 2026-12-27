# -*- coding: utf-8 -*-
"""What is new for one reader, on the website and in the desktop's Community tab:

* somebody answered a post of theirs, or a post they answered too;
* a correction of theirs was reviewed: approved, or not accepted, with the reviewer's words.

The answers come out of the ``Community`` (shared/community.py). The reviewed corrections, the anonymous
answers that are the reader's own, and for a reviewer the number of corrections that wait are read with the
reader's own client (``read_own``; blocking, call it in a worker). A notice is **new** until the reader has
seen it; each app keeps up to when that is, in its own way (``first_seen`` before the first time).

Tests: tests/test_community_notices.py.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Optional

from shared.community import Author, Community, Place, Post, correction_url
from shared.community_store import my_answer_ids

ANSWERED, ALSO_ANSWERED, APPROVED, NOT_ACCEPTED = 'answered', 'also_answered', 'approved', 'not_accepted'
RECENT_DAYS = 30
#: The newest reviewed corrections read.
MOST_REVIEWED = 100


@dataclass(frozen=True)
class Notice:
    kind: str
    at: str                             # when it happened, as the database writes it
    url: str
    post: Optional[Post] = None         # an answer: the post
    author: Author = Author()           # an answer: who wrote it, without a name when anonymous
    place: Optional[Place] = None       # a review: the manuscript
    pages: tuple = ()                   # a review: the numbers of the images
    item: Optional[int] = None          # a review: the newest correction's id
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
class Own:
    """What only the reader's own client reads."""
    reviewed: tuple = ()
    answers: frozenset = frozenset()    # ids of the anonymous answers that are the reader's
    to_review: int = 0
    asked: frozenset = frozenset()      # ids of the anonymous answers there were when it was read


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
            correction_url(newest['id']) if approved else '/corrections',
            place=Place(str(newest.get('sys_id') or ''), str(newest.get('shelfmark') or '')),
            pages=tuple(sorted({row['page_number'] for row in group if row.get('page_number')})),
            item=newest['id'], count=len(group),
            reason='' if approved else (newest.get('rejection_reason') or newest.get('notes') or '').strip()))
    return out


def build(community: Community, own: Own, user_id: str) -> News:
    notices = _answers(community, user_id, own.answers) + _reviews(own.reviewed, user_id)
    return News(tuple(sorted(notices, key=lambda notice: notice.at, reverse=True)),
                len(community.open_questions), own.to_review)


def read_own(user_id: str, client: Any, community: Community, reviewer: bool = False,
             answer_ids: Callable[[Any, int], set] = my_answer_ids) -> Own:
    """*answer_ids*: the ids of the reader's own answers to a post (shared/community_store.py)."""
    reviewed = client.table('corrections').select(
        'id, sys_id, shelfmark, page_number, status, reviewed_by, reviewed_at, rejection_reason, notes').eq(
        'author_id', user_id).not_.is_('reviewed_at', 'null').order(
        'reviewed_at', desc=True).limit(MOST_REVIEWED).execute().data or []
    waiting = 0
    if reviewer:
        waiting = client.table('corrections').select('id', count='exact').eq(
            'status', 'pending').neq('author_id', user_id).limit(1).execute().count or 0
    # The page cannot tell whose an anonymous answer is; the database answers its own author, for each post
    posts = {reply.post_id for reply in community.replies if reply.anonymous}
    answers = frozenset().union(*(answer_ids(client, post) for post in posts))
    return Own(tuple(reviewed), answers, waiting, unsigned(community))


def unsigned(community: Community) -> frozenset:
    return frozenset(reply.id for reply in community.replies if reply.anonymous)


def first_seen() -> str:
    """Up to when a reader has seen their notices before the first time: all but the last weeks."""
    return (datetime.now(timezone.utc) - timedelta(days=RECENT_DAYS)).isoformat()


__all__ = ['ALSO_ANSWERED', 'ANSWERED', 'APPROVED', 'NOT_ACCEPTED', 'News', 'Notice', 'Own', 'build', 'first_seen',
           'read_own', 'unsigned']
