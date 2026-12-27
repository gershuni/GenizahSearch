# -*- coding: utf-8 -*-
"""What is new for one reader: the notices in their account menu and on the Community page's "Mine" tab.

What a notice is, and how they are made, is ``shared/community_notices.py``. The answers come out of what the
Community page keeps anyway (``web/community_feed.py``); what only the reader's own client reads is kept for
``KEEP_SECONDS``.

A notice is **new** until the reader opens the menu after it came. Up to where they have seen is kept
with the session (``web/safe_storage.py``), so on another device a notice of the last weeks is
new once more.

``load`` blocks (network): call it in a worker, with a client built on the event loop.
Tests: tests/test_community_notices.py.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any, Optional

from shared.community import Community
from shared.community_notices import (  # noqa: F401 -- the page's modules take them from here
    ALSO_ANSWERED, ANSWERED, APPROVED, NOT_ACCEPTED, News, Notice, Own, build, first_seen, read_own, unsigned)
from web import community_feed as feed
from web.safe_storage import safe_user_get, safe_user_set

logger = logging.getLogger(__name__)

KEEP_SECONDS = 120
#: The readers whose rows are kept at one time.
MOST_READERS = 500
_SEEN_KEY = 'community_notices_seen'


# --- reading ---------------------------------------------------------------------------------------

_lock = threading.Lock()
_kept: dict[str, tuple] = {}            # reader -> (when it was read, Own), the oldest first


def _read_own(user_id: str, client: Any, community: Community, reviewer: bool) -> Own:
    from web.supabase_client import get_my_discovery_response_ids
    return read_own(user_id, client, community, reviewer,
                    lambda own_client, post: get_my_discovery_response_ids(post, client=own_client))


def _own(user_id: str, community: Community) -> Optional[Own]:
    """What is kept for the reader, unless an anonymous answer came since, which may be their own."""
    held = _kept.get(user_id)
    fresh = held and time.monotonic() - held[0] < KEEP_SECONDS and unsigned(community) <= held[1].asked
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
            return build(community, Own(), user_id)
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
    return first_seen()


def mark_seen(user_id: str, news: News) -> None:
    """The reader has seen *news*. By its newest notice, not by this server's clock."""
    if news.notices and news.notices[0].at > seen(user_id):
        stored = safe_user_get(_SEEN_KEY)
        safe_user_set(_SEEN_KEY, {**(stored if isinstance(stored, dict) else {}), user_id: news.notices[0].at})


__all__ = ['ALSO_ANSWERED', 'ANSWERED', 'APPROVED', 'NOT_ACCEPTED', 'News', 'Notice', 'build', 'kept', 'load',
           'mark_seen', 'seen']
