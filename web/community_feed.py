# -*- coding: utf-8 -*-
"""What the Community page shows, read once for all visitors and kept for a while.

What it reads and how it is put in order is ``shared/community.py``, which the desktop's Community tab uses
too; its names are given from here as well. Everything in it is public and the same for every visitor: it is
read with the anonymous client and kept for ``KEEP_SECONDS``, then shown while it is read again; whoever
writes calls ``forget`` after it. ``author.id`` stays on the server. ``load`` holds the newest rows only, so
the page of one post or one correction asks ``find_post`` / ``find_correction``, which read what is older by
its id.

Blocking (network): call it in a worker. Tests: tests/test_community_feed.py.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable, Optional

from shared.community import (  # noqa: F401 -- the page's modules take them from here
    CORRECTIONS, FINDING, IDENTIFICATION, JOINS, KINDS, NOTES, POSTS, QUESTION, Author, Community, CorrectedManuscript,
    CorrectedPage, Join, JoinGroup, Note, Place, Post, Puzzle, Reply, build, compare_all, compared, correction_url,
    corrected_manuscripts, from_rows, join_groups, linked_place, page_url, places_of, post_url, read_people, read_rows,
    read_table, volume_of)
from web.feature_flags import WEB_PUZZLE_ENABLED

logger = logging.getLogger(__name__)

KEEP_SECONDS = 60
#: Until this age what is kept is still shown, and read again behind the visitor's back.
STALE_SECONDS = 900


def _shelfmark_of(sys_id: str) -> str:
    from web.state import state
    try:
        return state.meta_mgr.get_meta_for_id(sys_id)[0] or ''
    except Exception:       # the metadata is still loading, or does not know this manuscript
        return ''


def _read_post(post_id: int) -> Optional[Post]:
    from web.supabase_client import count_discovery_responses, get_client
    client = get_client()
    rows = read_table(client, 'discoveries', id=post_id)
    if not rows:
        return None
    return build({'discoveries': rows}, read_people(client, [rows[0].get('user_id')]),
                 replies=count_discovery_responses([post_id], client=client),
                 shelfmark_of=_shelfmark_of, volume_of=volume_of).post(post_id)


def _read_correction(correction_id: int) -> Optional[CorrectedManuscript]:
    from web.supabase_client import get_client
    client = get_client()
    rows = read_table(client, 'corrections', id=correction_id)
    if rows and rows[0].get('sys_id') and rows[0].get('author_id'):     # with the reader's other pages of it
        rows = read_table(client, 'corrections', sys_id=rows[0]['sys_id'], author_id=rows[0]['author_id'])
    if not rows:
        return None
    return build({'corrections': rows}, read_people(client, [rows[0].get('author_id')]), replies={},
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
    rows = read_rows(client, puzzles=WEB_PUZZLE_ENABLED,
                     count_replies=lambda ids: count_discovery_responses(ids, client=client))
    return compare_all(from_rows(
        rows, shelfmark_of=_shelfmark_of,
        thumbnail_of=lambda path: client.storage.from_('puzzle-images').get_public_url(path)))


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
