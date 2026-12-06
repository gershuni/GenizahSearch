# -*- coding: utf-8 -*-
"""The Supabase reads behind the /lists page and the two "Add from List" dialogs,
each in ONE worker call (GS-94).

These views used to read on the event loop, one call at a time: the lists and
projects for every ``lists_mgr.data`` access (two reads each), the item counts,
``_is_recent_list`` once per list in the sidebar (which fetched the lists again,
two more reads per list), the selected list's items, and in the dialogs one
items read per list. With ten lists that was about 28 round trips of ~150 ms
each, during which no visitor was served.

Now each view resolves the visitor on the loop (``UserListsManager._worker_context``:
auth, user id and the per-user client; a worker cannot read the visitor's
storage, see ``web/safe_storage.py``), then makes its reads in one
``io_bound_result.io_bound`` call, and renders from what came back. Whether a
list is "Recently Viewed" is decided from the lists already in hand
(`is_recent_list_entry`), never by fetching them again. The number of round
trips no longer grows with the number of lists:

- the /lists page: lists, projects, item counts, the recent items when there is
  a recent list, and the shown list's items: at most five per render;
- the dialogs: the lists, then the items of all of them in one paged read
  (``web/supabase_client.py::get_items_for_lists``).

A failed read is reported as failed (``ListsSnapshot.failed``, None), never as
"no lists" or an empty list: the page and the dialogs say the lists could not
be loaded. A worker that gave no answer (``INTERRUPTED``) counts as failed.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from web import io_bound_result
from web.supabase_client import (
    get_deleted_lists, get_items_for_lists, get_list_item_counts, get_recent_items,
)

logger = logging.getLogger(__name__)

#: The canonical stored name of the "Recently Viewed" system list (``name_en`` in the DB;
#: the displayed name is localised).
RECENT_LIST_NAME = 'Recently Viewed'


def is_recent_list_entry(list_id, lists: Optional[Dict]) -> bool:
    """True when ``list_id`` names the "Recently Viewed" system list, decided from
    ``lists`` (the ``data['lists']`` dict of ``UserListsManager``) with no read.

    The list is addressed two ways: the literal sentinel ``'recent'`` and its
    numeric ``user_lists`` row id; the row is the one that ``is_system`` and is
    named ``RECENT_LIST_NAME``.
    """
    if list_id == 'recent':
        return True
    entry = (lists or {}).get(str(list_id))
    if not entry or not entry.get('is_system'):
        return False
    return RECENT_LIST_NAME in (entry.get('name_en'), entry.get('name'))


def recent_list_id(lists: Optional[Dict]) -> Optional[str]:
    """The row id of the "Recently Viewed" list in ``lists``, or None."""
    for list_id in (lists or {}):
        if list_id != 'recent' and is_recent_list_entry(list_id, lists):
            return list_id
    return None


@dataclass
class ListsSnapshot:
    """What one render of the /lists page shows, read in one worker call.

    ``data``: the ``UserListsManager.data`` shape (the default skeleton when the
    read failed). ``counts``: items per list id, the recent list included; None
    when the counts could not be read (the sidebar then shows no numbers).
    ``items``: the selected list's items; None when no list is selected or they
    could not be read (``items_failed``). ``failed``: the lists themselves could
    not be read.
    """
    data: Dict
    counts: Optional[Dict[int, int]] = None
    items: Optional[List[Dict]] = None
    items_failed: bool = False
    failed: bool = False
    selected_list_id: Optional[str] = None


def _read_items(lists_mgr, user_id: str, client, list_id: str, lists: Dict,
                recent_rows: Optional[List[Dict]] = None) -> List[Dict]:
    """BLOCKING: one list's items (raises on a failed read)."""
    if is_recent_list_entry(list_id, lists):
        rows = recent_rows if recent_rows is not None else get_recent_items(user_id, client=client)
        return lists_mgr._format_recent_items(rows)
    try:
        list_id_int = int(list_id)
    except (TypeError, ValueError):
        return []
    return get_items_for_lists([list_id_int], client=client)[list_id_int]


def read_snapshot(lists_mgr, user_id: str, client, selected_list_id: Optional[str]) -> ListsSnapshot:
    """BLOCKING, for a worker: every read one render of the /lists page needs."""
    try:
        data = lists_mgr._get_cached_data(client=client, user_id=user_id,
                                          is_authenticated=True, strict=True)
    except Exception as e:
        logger.error("Lists page: the lists could not be read: %s", e)
        return ListsSnapshot(data=lists_mgr._get_default_data(), failed=True,
                             selected_list_id=selected_list_id)
    lists = data.get('lists', {})
    snap = ListsSnapshot(data=data, selected_list_id=selected_list_id)
    try:
        snap.counts = get_list_item_counts(client=client)
    except Exception as e:
        logger.warning("Lists page: the item counts could not be read: %s", e)
        snap.counts = None
    recent_id = recent_list_id(lists)
    recent_rows = None
    if recent_id is not None:
        # recent_items is its own table: the counts RPC never counts it.
        recent_rows = get_recent_items(user_id, client=client)
        if snap.counts is not None:
            snap.counts[int(recent_id)] = len(recent_rows)
    if selected_list_id and selected_list_id in lists:
        try:
            snap.items = _read_items(lists_mgr, user_id, client, selected_list_id, lists, recent_rows)
        except Exception as e:
            logger.error("Lists page: the items of list %s could not be read: %s", selected_list_id, e)
            snap.items_failed = True
    return snap


async def load_lists_snapshot(lists_mgr, selected_list_id: Optional[str] = None) -> ListsSnapshot:
    """The /lists page's reads, off the loop. Signed out: the default skeleton, no read."""
    authed, user_id, client = lists_mgr._worker_context()
    if not authed or not user_id:
        return ListsSnapshot(data=lists_mgr._get_default_data(), selected_list_id=selected_list_id)
    try:
        snap = await io_bound_result.io_bound(read_snapshot, lists_mgr, user_id, client,
                                              selected_list_id)
    except Exception as e:
        logger.error("Lists page: the read failed: %s", e)
        snap = io_bound_result.INTERRUPTED
    if snap is io_bound_result.INTERRUPTED:
        return ListsSnapshot(data=lists_mgr._get_default_data(), failed=True,
                             selected_list_id=selected_list_id)
    return snap


async def load_list_items(lists_mgr, list_id: str, lists: Dict) -> Optional[List[Dict]]:
    """One list's items, off the loop; None when they could not be read (or signed out)."""
    authed, user_id, client = lists_mgr._worker_context()
    if not authed or not user_id:
        return None
    try:
        items = await io_bound_result.io_bound(_read_items, lists_mgr, user_id, client, list_id, lists)
    except Exception as e:
        logger.error("Lists page: the items of list %s could not be read: %s", list_id, e)
        return None
    return None if items is io_bound_result.INTERRUPTED else items


def read_lists_with_items(lists_mgr, user_id: str, client) -> List[Tuple[Dict, List[Dict]]]:
    """BLOCKING, for a worker: ``[(list, items)]`` for every list but the system ones,
    in two reads plus one per 1000 items (raises on a failed read)."""
    data = lists_mgr._get_cached_data(client=client, user_id=user_id,
                                      is_authenticated=True, strict=True)
    lists = [{'id': list_id, **entry} for list_id, entry in data.get('lists', {}).items()
             if not entry.get('is_system')]
    numeric = [int(lst['id']) for lst in lists if str(lst['id']).isdigit()]
    items = get_items_for_lists(numeric, client=client)
    return [(lst, items.get(int(lst['id']), []) if str(lst['id']).isdigit() else [])
            for lst in lists]


async def load_lists_with_items(lists_mgr) -> Optional[List[Tuple[Dict, List[Dict]]]]:
    """The "Add from List" dialogs' reads, off the loop: ``[(list, items)]``, ``[]`` when
    there are no lists (or the visitor is signed out), None when they could not be read."""
    authed, user_id, client = lists_mgr._worker_context()
    if not authed or not user_id:
        return []
    try:
        result = await io_bound_result.io_bound(read_lists_with_items, lists_mgr, user_id, client)
    except Exception as e:
        logger.error("Add from List: the lists could not be read: %s", e)
        return None
    return None if result is io_bound_result.INTERRUPTED else result


async def load_deleted_lists(lists_mgr) -> Optional[List[Dict]]:
    """The trash, off the loop; None when it could not be read."""
    authed, user_id, client = lists_mgr._worker_context()
    if not authed or not user_id:
        return []
    try:
        result = await io_bound_result.io_bound(get_deleted_lists, user_id, client=client, strict=True)
    except Exception as e:
        logger.error("Lists page: the trash could not be read: %s", e)
        return None
    return None if result is io_bound_result.INTERRUPTED else result
