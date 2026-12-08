# -*- coding: utf-8 -*-
"""Putting a staged main index in place of the open one, safely, on the UI thread.

A staged index is a build beside the live one (``Indexer.create_index(beside=True)``) or a
downloaded index once checked (``desktop/index_download.py``): both sit in ``tantivy_db.new``
with ``browse_map.pkl.new``. ``swap_staged_now`` puts it in place only when nothing reads the
open index (``GenizahGUI._index_readers_busy``: on Windows a running reader keeps the old files
from being renamed, and closing the index under it would break it):

* ``('busy', names)`` -- try again later; nothing changed;
* ``('failed', error)`` -- the swap undid its renames (``shared/index_swap.py``) and the index
  the user had is reopened;
* ``('swapped', old)`` -- the new index is open (unless the program is closing), its browse
  map in memory replaced, the old folder removed (in the background, or at once when closing).

The caller owns what follows: its messages, the editions index, its own state.
"""
from __future__ import annotations

import logging

from shared.config import Config
from shared.index_swap import remove_old_index, remove_old_index_in_background, swap_in_staged_index

logger = logging.getLogger("genizah." + __name__)

BUSY = 'busy'
FAILED = 'failed'
SWAPPED = 'swapped'


def swap_staged_now(win, *, at_exit: bool = False):
    busy = win._index_readers_busy()
    if busy:
        return BUSY, busy
    try:
        win.searcher.close_index()
        old = swap_in_staged_index(Config.INDEX_DIR, Config.BROWSE_MAP)
    except Exception as e:                                           # noqa: BLE001
        logger.exception("the new search index could not be put in place")
        # The swap undoes its first rename when its second fails: the index the user had is
        # still at tantivy_db. Reopen it.
        win.searcher.reload_index()
        return FAILED, e
    if at_exit:
        # Nothing reopens the index: the program is closing. The old one's files are unmapped
        # already, so its folder goes now (what refuses goes at the next start).
        if old:
            remove_old_index(Config.INDEX_DIR)
    else:
        win.searcher.reload_index()
        # The browse map was replaced with the index: the map in memory and the FL-id lookup
        # built from it are rebuilt (SearchEngine.browse_map_replaced).
        win.searcher.browse_map_replaced()
        if old:
            remove_old_index_in_background(Config.INDEX_DIR)
    return SWAPPED, old
