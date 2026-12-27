# -*- coding: utf-8 -*-
"""What a reader adds to the community, changes and takes back, and the answers to one post: one way of
writing for the website (web/supabase_client.py) and the desktop (desktop/community_actions.py).

A write takes ``client_of``, called for the signed-in reader's client inside the ``try``, and never
raises: ``{'success': True, ...}``, or ``{'error': <for the log>}``, with ``'no_rows': True`` when nothing
was changed. The database's row rules leave out, silently, a row the caller may not change, and the answer
is then an empty list with status 200: success is never taken for granted. The error texts are English and
for the log; each app says its own words.

A read takes the client itself and raises when it fails, so that a page never shows a failed read as "there
is nothing". Blocking (network): call them in a worker.
"""
from __future__ import annotations

import logging
from typing import Any, Callable, Iterable, Optional

from shared.community import read_people

logger = logging.getLogger(__name__)

ClientOf = Callable[[], Any]

#: What an author may change of a post.
POST_EDITABLE = ('title', 'content', 'type', 'shelfmarks', 'is_anonymous')
#: The answers' table hides its user_id from readers: public_user_id is empty for an anonymous answer.
ANSWER_COLUMNS = 'id, discovery_id, public_user_id, content, is_anonymous, created_at'
ANSWER_MAX_CHARS = 5000
#: Answers per request, and the most requests one read makes. The server may give fewer than were asked, so
#: its own total says when to stop.
_PAGE, _MOST_PAGES = 1000, 20


def _written(what: str, client_of: ClientOf, write: Callable[[Any], Any]) -> dict:
    """*write*'s answer: the row it changed under 'row', or why there is none."""
    try:
        response = write(client_of())
    except Exception as e:
        logger.warning('%s failed: %s', what, e)
        return {'error': str(e)}
    if response.data:
        return {'success': True, 'row': response.data[0]}
    return {'error': 'Nothing was changed', 'no_rows': True}


def delete_row(client_of: ClientOf, table: str, row_id: Any) -> dict:
    return _written(f'Deleting {row_id} of {table}', client_of,
                    lambda client: client.table(table).delete().eq('id', row_id).execute())


# --- notes -----------------------------------------------------------------------------------------

def create_note(client_of: ClientOf, author_id: str, sys_id: str, content: str, *, shelfmark: Optional[str] = None,
                page: Optional[int] = None, scope: str = 'page', public: bool = True, parent_id: Optional[int] = None,
                volume: Optional[str] = None) -> dict:
    """A comment on a manuscript, or on one image of it; *volume*: the image's, where there are several."""
    row = {'author_id': author_id, 'sys_id': sys_id, 'shelfmark': shelfmark, 'page_number': page, 'content': content,
           'scope': scope, 'is_public': public, 'parent_id': parent_id}
    if volume:
        row['ie_id'] = volume
    return _written('Writing a comment', client_of, lambda client: client.table('comments').insert(row).execute())


# --- posts -----------------------------------------------------------------------------------------

def post_shelfmarks(entries: Iterable[dict]) -> list:
    """Manuscripts as a post's ``shelfmarks`` column keeps them: ``document_id``, ``shelfmark``,
    ``page_number`` and ``ie_id`` (the volume, where there are several), each only when known; an entry with
    neither of the first two is left out. The table has no other column for them."""
    out = []
    for entry in entries:
        kept = {key: entry[key] for key in ('document_id', 'shelfmark', 'page_number', 'ie_id', 'relationship_type', 'notes')
                if entry.get(key)}
        if kept.get('document_id') or kept.get('shelfmark'):
            out.append(kept)
    return out


def place_entries(places: Iterable[Any]) -> list:
    """``Place``s (shared/community.py) as ``post_shelfmarks`` takes them."""
    return [{'document_id': p.sys_id, 'shelfmark': p.shelfmark, 'page_number': p.page,
             **({'ie_id': p.volume} if p.volume else {})} for p in places]


def create_post(client_of: ClientOf, user_id: str, title: str, content: str, kind: str, shelfmarks: Iterable[dict] = (),
                anonymous: bool = False) -> dict:
    row = {'user_id': user_id, 'title': title, 'content': content, 'type': kind, 'is_anonymous': anonymous,
           'shelfmarks': post_shelfmarks(shelfmarks or ())}
    return _written('Posting', client_of, lambda client: client.table('discoveries').insert(row).execute())


def _set_post(client_of: ClientOf, post_id: int, data: dict) -> dict:
    return _written(f'Changing post {post_id}', client_of,
                    lambda client: client.table('discoveries').update(data).eq('id', post_id).execute())


def update_post(client_of: ClientOf, post_id: int, data: dict) -> dict:
    """Its author changes it: ``POST_EDITABLE`` only (a column the table does not have fails the whole write)."""
    unknown = sorted(set(data) - set(POST_EDITABLE))
    if unknown:
        return {'error': f'not columns an author may change: {", ".join(unknown)}'}
    if 'shelfmarks' in data:
        data = {**data, 'shelfmarks': post_shelfmarks(data['shelfmarks'] or [])}
    return _set_post(client_of, post_id, data)


def changed(post: Any, data: dict) -> dict:
    """*data*, what an author's edit of *post* (shared/community.py) writes, without what is as it was. A post can hold more
    than a form shows (a second image of a manuscript, notes, a kind there is no more), and written back it was lost."""
    was = {'title': post.title, 'content': post.text, 'type': post.kind, 'shelfmarks': place_entries(post.places)}
    return {key: value for key, value in data.items() if key not in was or value != was[key]}


def set_answered(client_of: ClientOf, post_id: int, answered: bool) -> dict:
    return _set_post(client_of, post_id, {'status': 'answered' if answered else 'active'})


def set_pinned(client_of: ClientOf, post_id: int, pinned: bool) -> dict:
    return _set_post(client_of, post_id, {'is_pinned': pinned})


def hide_post(client_of: ClientOf, post_id: int) -> dict:
    """An admin hides a post from everyone. It leaves every reader's view, the admin's too: the only rule for
    reading shows is_hidden = false (GS-33), so nothing here can show it again.

    Asks for no row back: a hidden row can no longer be read, so the answer cannot be told from a write that
    changed nothing. Whether it is gone is what the next read shows."""
    from postgrest import ReturnMethod
    try:
        client_of().table('discoveries').update(
            {'is_hidden': True}, returning=ReturnMethod.minimal).eq('id', post_id).execute()
        return {'success': True}
    except Exception as e:
        logger.warning('Hiding post %s failed: %s', post_id, e)
        return {'error': str(e)}


def hide_puzzle(client_of: ClientOf, puzzle_id: str) -> dict:
    """An admin takes a published puzzle off the Community page."""
    return _written(f'Hiding puzzle {puzzle_id}', client_of, lambda client: client.table('published_joins').update(
        {'is_published': False}).eq('id', puzzle_id).execute())


# --- votes -----------------------------------------------------------------------------------------

def my_vote(client: Any, post_id: int, user_id: str) -> Optional[int]:
    """The reader's own vote on a post: 1, -1, or None."""
    rows = client.table('discovery_votes').select('vote').eq('discovery_id', post_id).eq(
        'user_id', user_id).limit(1).execute().data or []
    return rows[0].get('vote') if rows else None


def cast_vote(client_of: ClientOf, post_id: int, value: int) -> dict:
    """The reader votes 1 or -1; the same vote again takes it back.

    One call to cast_discovery_vote (migrations/add_discovery_vote_counts.sql), which reads and changes the
    caller's own vote in one transaction and returns it with the post's counts, which a database trigger keeps:
    ``{'success': True, 'action': 'recorded' | 'removed', 'vote': 1 | -1 | None, 'upvotes', 'downvotes'}``."""
    try:
        rows = client_of().rpc('cast_discovery_vote', {
            'p_discovery_id': post_id, 'p_vote': value, 'p_toggle': True}).execute().data or []
    except Exception as e:
        logger.warning('voting on post %s failed: %s', post_id, e)
        return {'error': str(e)}
    if not rows:            # the post was not visible to the caller after the vote
        logger.warning('voting on post %s returned no row', post_id)
        return {'error': 'no result'}
    vote = rows[0].get('my_vote')
    return {'success': True, 'action': 'removed' if vote is None else 'recorded', 'vote': vote,
            'upvotes': rows[0].get('up_count') or 0, 'downvotes': rows[0].get('down_count') or 0}


# --- answers ---------------------------------------------------------------------------------------

def count_answers(client: Any, post_ids: Iterable[Any]) -> dict:
    """{post: how many answers}, for the posts that have some. One query for all of them, the post's id alone."""
    from postgrest import CountMethod
    ids = sorted({int(i) for i in post_ids if i is not None})
    counts: dict[int, int] = {}
    seen = 0
    for _page in range(_MOST_PAGES if ids else 0):
        response = client.table('discovery_responses').select('discovery_id', count=CountMethod.exact).in_(
            'discovery_id', ids).order('id').range(seen, seen + _PAGE - 1).execute()
        rows = response.data or []
        for row in rows:
            counts[row.get('discovery_id')] = counts.get(row.get('discovery_id'), 0) + 1
        seen += len(rows)
        total = getattr(response, 'count', None)
        if not rows or total is None or seen >= total:
            return counts
    if ids:
        logger.warning('Counted only the first %d answers of %d posts', seen, len(ids))
    return counts


def read_answers(client: Any, post_id: int) -> list:
    """The answers to a post, oldest first, each with its author's public names under ``profiles`` ({} for an
    anonymous one)."""
    rows: list[dict] = []
    for _page in range(_MOST_PAGES):
        answer = client.table('discovery_responses').select(ANSWER_COLUMNS, count='exact').eq(
            'discovery_id', post_id).order('created_at', desc=False).order('id').range(
            len(rows), len(rows) + _PAGE - 1).execute()
        rows += answer.data or []
        if not answer.data or (answer.count is not None and len(rows) >= answer.count):
            break
    people = read_people(client, (row.get('public_user_id') for row in rows))
    return [{**row, 'profiles': people.get(row.get('public_user_id')) or {}} for row in rows]


def create_answer(client_of: ClientOf, post_id: int, user_id: str, content: str, anonymous: bool = False) -> dict:
    """Asks for no row back: the author may not read user_id either, so asking would fail after the insert."""
    from postgrest import ReturnMethod
    try:
        client_of().table('discovery_responses').insert(
            {'discovery_id': post_id, 'user_id': user_id, 'content': content, 'is_anonymous': bool(anonymous)},
            returning=ReturnMethod.minimal).execute()
        return {'success': True}
    except Exception as e:
        logger.warning('Posting an answer failed: %s', e)
        return {'error': str(e)}


def my_answer_ids(client: Any, post_id: int) -> set:
    """The ids of the reader's own answers to a post, the anonymous ones too. Readers cannot tell whose an
    anonymous answer is, its author neither; the database function answers that for the caller alone."""
    response = client.rpc('my_discovery_response_ids', {'p_discovery_id': int(post_id)}).execute()
    return {int(row['id']) for row in (response.data or []) if isinstance(row, dict) and row.get('id') is not None}


def delete_answer(client_of: ClientOf, answer_id: int) -> dict:
    """Delete one of the reader's own answers, through a database function: the table itself may not be deleted
    from, and the function deletes only its caller's."""
    try:
        response = client_of().rpc('delete_my_discovery_response', {'p_response_id': int(answer_id)}).execute()
    except Exception as e:
        logger.warning('Deleting an answer failed: %s', e)
        return {'error': str(e)}
    return {'success': True} if response.data is True else {'error': 'Nothing was deleted', 'no_rows': True}


__all__ = ['ANSWER_COLUMNS', 'ANSWER_MAX_CHARS', 'POST_EDITABLE', 'cast_vote', 'changed', 'count_answers', 'create_answer',
           'create_note', 'create_post', 'delete_answer', 'delete_row', 'hide_post', 'hide_puzzle', 'my_answer_ids',
           'my_vote', 'place_entries', 'post_shelfmarks', 'read_answers', 'set_answered', 'set_pinned', 'update_post']
