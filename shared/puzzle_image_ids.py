# -*- coding: utf-8 -*-
"""A saved puzzle fragment's NLI image, found again after NLI renumbered its image ids (GS-318).

A fragment keeps the NLI image id it was added with (``PuzzleFragment.fl_id``): in joins.db, in
published copies and in a web tab's storage. NLI renumbered its image ids, so an id saved before
that names no image now. The canvas, an export, a published picture and the Reading Desk's
puzzle pane got nothing for such a fragment, unless its image was already in the image cache,
which is keyed by the id.

Such a fragment is given the id NLI has now at its place in the manuscript, when that place can be
told for certain. A wrong image is worse than none, so every doubt keeps the old id:

* An id the search index has as a page's locator (``IE…_P<n>_FL<id>``; Browse's and Search's
  *Add to Puzzle* gave those until 2026-11-28) names that page: image ``n - 1`` of its volume's
  list, as Browse's *Add to Puzzle* counts it now (``web/puzzle_add_link.py``). Its volume is the
  one the volume map names for the page's IE; else the first, when NLI has no second.
* Any other id, only in a manuscript of one volume (a saved fragment does not record its volume):
  one the volume map gives no other volume and NLI has no second (its manifest ``-2`` is not
  found). The map alone does not decide it: it is empty when it cannot be read. Then, only when
  the id is not in that volume's list now:
  - a folio label that is one of NLI's own canvas labels there, and only one (the desktop labels
    a fragment with NLI's label, e.g. ``Frag. 001r``), names that canvas;
  - a label ``<leaf>r`` / ``<leaf>v`` as the web Puzzle writes it (two images a leaf, counted
    from the first: ``web/pages/puzzle.py::_resolve_folios``) names image ``2 * (leaf - 1)``,
    or the one after it; kept when NLI's own label there says the other side, or when NLI has the
    same label on another canvas;
  - else a page index (``page_index``), when the fragment has one.

Only a fragment whose image the image cache does not hold is looked at (the shared cache, and the
visitor's own copies when ``browser_key`` is given). One in the cache is drawn from it whatever
NLI says, and a fragment of the current numbering is in the cache from the first time it was
drawn, so opening a puzzle asks NLI nothing once its images are in. The lists are asked of NLI
itself (``fetch_nli_volume_canvases``), never a stored copy that may hold the old ids: at most
``LOOKUP_WORKERS`` at once, each once per finder, and for no longer than ``LOOKUP_BUDGET_S`` in all
per ``refresh``; a fragment whose list has not come by then keeps its id. An external library's
fragment (``image_url`` / ``external_provider``) is never touched: its id is not NLI's.

What is not done: a label is not corrected. A fragment added by an old ``?add=<sys_id>,<FL id>``
link was labelled ``1r`` whatever its page; its id is a locator and finds its page through the
index, but its label stays (the canvas keys fragments by it). Such an id that the index no longer
has would be taken as image 0: the one case the rules above cannot tell apart.
"""
from __future__ import annotations

import logging
import re
import threading
import time
import weakref
from concurrent.futures import ThreadPoolExecutor, wait as wait_for
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

logger = logging.getLogger(__name__)

#: The width the Puzzle's canvas asks images at: the cache file looked for.
CANVAS_IMAGE_SIZE = 800

#: NLI's lists asked at once, and the seconds one ``refresh`` waits for all of them.
LOOKUP_WORKERS = 4
LOOKUP_BUDGET_S = 8.0

#: A canvas of a volume now: (image id, NLI's label for it).
Canvas = Tuple[str, str]

_LABEL_RE = re.compile(r'^\s*(\d+)\s*([rv])\s*$', re.IGNORECASE)
_SIDE_RE = re.compile(r'\d\s*([rv])\s*$', re.IGNORECASE)

# The searcher of the app this runs in (``use_searcher``): the desktop registers its own.
_searcher_getter: Optional[Callable[[], Any]] = None


def use_searcher(getter: Optional[Callable[[], Any]]) -> None:
    """Set where ``ImageIdFinder`` finds the search index when it is given none: a callable
    returning the app's searcher (or None while there is none)."""
    global _searcher_getter
    _searcher_getter = getter


def use_searcher_of(owner: Any) -> None:
    """``use_searcher`` with the index read from ``owner.searcher`` (the desktop's main window),
    held weakly: a window closed is let go, and gives no index."""
    window = weakref.ref(owner)
    use_searcher(lambda: getattr(window(), 'searcher', None))


def _seconds_left(deadline: Optional[float]) -> Optional[float]:
    """Seconds until ``deadline`` (``time.monotonic()``), never below 0; None without one."""
    return None if deadline is None else max(0.0, deadline - time.monotonic())


def _registered_searcher() -> Any:
    try:
        return _searcher_getter() if _searcher_getter is not None else None
    except Exception:
        return None


def label_index(label: Any) -> Optional[int]:
    """The image a folio label as the web Puzzle writes it names, counted from 0: ``<leaf>r`` is
    image ``2 * (leaf - 1)``, ``<leaf>v`` the one after it. None for any other label."""
    found = _LABEL_RE.match(str(label or ''))
    if not found or int(found.group(1)) < 1:
        return None
    return 2 * (int(found.group(1)) - 1) + (1 if found.group(2).lower() == 'v' else 0)


def _side(label: Any) -> Optional[str]:
    """``r`` / ``v`` when a label ends in a leaf number and a side (``Frag. 001r``, ``2v``)."""
    found = _SIDE_RE.search(str(label or ''))
    return found.group(1).lower() if found else None


def _digits(fl_id: Any) -> str:
    return re.sub(r'\D', '', str(fl_id or ''))


def locator_place(searcher: Any, fl_id: str, sys_id: str) -> Optional[Tuple[int, str]]:
    """``(index, volume IE)`` of the page the search index has under ``fl_id`` for ``sys_id``:
    the image at ``index`` of that volume's list (IE '' when the index does not say). None when
    the index has no such page."""
    if searcher is None or not hasattr(searcher, 'get_browse_page_by_fl'):
        return None
    try:
        page = searcher.get_browse_page_by_fl(fl_id, sys_id=sys_id)
        if not page or str(page.get('sys_id') or '') != str(sys_id):
            return None
        p_num = int(page.get('p_num') or 0)
    except Exception as e:
        logger.debug("puzzle image ids: no index page for %s / %s: %s", sys_id, fl_id, e)
        return None
    if p_num < 1:
        return None
    return p_num - 1, str(page.get('volume_ie') or '')


def _volumes(sys_id: str) -> List[Dict[str, Any]]:
    """The manuscript's volumes (``{'ie_id', 'suffix'}``); none for a manuscript of one."""
    from genizah_core import get_volumes_for_sys_id  # noqa: PLC0415 -- lazy: the facade imports shared
    return list(get_volumes_for_sys_id(sys_id) or [])


def _nli_canvases_now(sys_id: str, suffix: int) -> Optional[List[Canvas]]:
    """NLI's canvases of the volume now, asked of NLI itself. BLOCKING."""
    from shared.puzzle_image_service import fetch_nli_volume_canvases
    return fetch_nli_volume_canvases(sys_id, suffix)


def _in_image_cache(fl_id: str, threshold: float, processed: bool,
                    browser_key: Optional[str] = None) -> bool:
    """Whether the canvas's image for ``fl_id`` is in the shared cache, or in the browser's own."""
    from shared.puzzle_image_service import get_puzzle_image_service
    service = get_puzzle_image_service()
    for is_cul in (False, True):
        if service.get_cache_path(fl_id, CANVAS_IMAGE_SIZE, threshold, processed, is_cul).is_file():
            return True
        own = service.get_browser_cache_path(browser_key, fl_id, CANVAS_IMAGE_SIZE, threshold,
                                             processed, is_cul)
        if own is not None and own.is_file():
            return True
    return False


def _get(record: Any, name: str, default: Any = None) -> Any:
    if isinstance(record, dict):
        return record.get(name, default)
    return getattr(record, name, default)


def _set(record: Any, name: str, value: Any) -> None:
    if isinstance(record, dict):
        record[name] = value
    else:
        setattr(record, name, value)


class ImageIdFinder:
    """Finds saved fragments' NLI images again (see the module). One per opening: NLI's lists are
    kept for its life only. Safe to share between threads (the desktop's image loaders share one
    per opened join: each list is asked once). BLOCKING (NLI's manifests): call it off the event
    loop / UI thread.

    ``searcher``: the search index (None: the one registered with ``use_searcher``).
    ``browser_key``: the web visitor whose own cached images count as cached.
    ``fetch_canvases(sys_id, suffix)``, ``volumes(sys_id)``, ``in_cache(fl_id, threshold,
    processed)``: NLI's canvases of a volume now (``(id, label)`` pairs, or None), the
    manuscript's volumes and the image-cache check; stand-ins for tests."""

    def __init__(self, searcher: Any = None, *, browser_key: Optional[str] = None,
                 fetch_canvases: Optional[Callable[[str, int], Optional[List[Canvas]]]] = None,
                 volumes: Optional[Callable[[str], Iterable[Dict[str, Any]]]] = None,
                 in_cache: Optional[Callable[[str, float, bool], bool]] = None,
                 workers: int = LOOKUP_WORKERS, budget_s: float = LOOKUP_BUDGET_S):
        self._searcher = searcher if searcher is not None else _registered_searcher()
        self._fetch = fetch_canvases or _nli_canvases_now
        self._volumes_of = volumes or _volumes
        self._in_cache = in_cache or (lambda fl_id, threshold, processed:
                                      _in_image_cache(fl_id, threshold, processed, browser_key))
        self._workers = max(1, int(workers))
        # At most ``workers`` of NLI's lists asked at once by everyone sharing this finder (the
        # desktop's loaders each refresh on their own, each with its own pool).
        self._asking = threading.BoundedSemaphore(self._workers)
        self._budget_s = float(budget_s)
        self._lock = threading.Lock()
        self._lists: Dict[Tuple[str, int], Optional[List[Canvas]]] = {}
        self._fetching: Dict[Tuple[str, int], threading.Lock] = {}
        self._volume_lists: Dict[str, List[Dict[str, Any]]] = {}

    # -- NLI's lists --------------------------------------------------------------------------

    def canvases_now(self, sys_id: str, suffix: int = 1,
                     deadline: Optional[float] = None,
                     stop: Optional[threading.Event] = None) -> Optional[List[Canvas]]:
        """NLI's canvases of the volume now: ``[]`` when NLI has no such volume, None when NLI
        did not say. Asked once: a second caller waits for the first one's answer. BLOCKING.
        ``deadline`` (``time.monotonic()``): a list not yet being asked by then is not asked at
        all (None, not kept), so a lookup whose budget ran out starts nothing later; one already
        being asked finishes. ``stop``: set by the caller once it has stopped waiting; a lookup
        that gets a slot only after that does not ask either. The clock alone cannot promise
        that: a wait's timeout and ``time.monotonic()`` do not agree to the millisecond."""
        key = (str(sys_id), int(suffix or 1))
        with self._lock:
            if key in self._lists:
                return self._lists[key]
            fetching = self._fetching.setdefault(key, threading.Lock())
        left = _seconds_left(deadline)
        if not fetching.acquire(timeout=-1 if left is None else left):
            return None
        try:
            with self._lock:
                if key in self._lists:
                    return self._lists[key]
            if not self._asking.acquire(timeout=_seconds_left(deadline)):
                return None                  # no slot free before the deadline: not asked
            if (deadline is not None and time.monotonic() >= deadline) or (
                    stop is not None and stop.is_set()):
                # A slot that came free only after the deadline, or after the caller stopped
                # waiting (a thread that started late, a wait that ran a little long): not asked.
                self._asking.release()
                return None
            try:
                got = self._fetch(*key)
                value = None if got is None else [(_digits(i), str(label or '')) for i, label in got]
            except Exception as e:
                logger.warning("puzzle image ids: NLI's list for %s-%s not read: %s", key[0], key[1], e)
                value = None
            finally:
                self._asking.release()
            with self._lock:
                self._lists[key] = value
            return value
        finally:
            fetching.release()

    def _known(self, sys_id: str, suffix: int = 1) -> Optional[List[Canvas]]:
        """A list already asked for, without waiting (None until it has come)."""
        with self._lock:
            return self._lists.get((str(sys_id), int(suffix or 1)))

    def _prefetch(self, keys: List[Tuple[str, int]]) -> None:
        """Ask NLI for ``keys``' lists, a few at once, waiting no longer than the budget."""
        keys = [k for k in dict.fromkeys(keys) if self._known(*k) is None]
        if not keys:
            return
        pool = ThreadPoolExecutor(max_workers=min(self._workers, len(keys)),
                                  thread_name_prefix='puzzle-image-ids')
        stop = threading.Event()
        try:
            deadline = time.monotonic() + self._budget_s
            futures = [pool.submit(self.canvases_now, *key, deadline=deadline, stop=stop)
                       for key in keys]
            _done, late = wait_for(futures, timeout=self._budget_s)
            if late:
                logger.warning("puzzle image ids: %d of NLI's lists not in after %.0f s; their "
                               "fragments keep their ids", len(late), self._budget_s)
        finally:
            stop.set()                       # before returning: nothing queued asks later
            pool.shutdown(wait=False, cancel_futures=True)

    # -- the manuscript's volumes -------------------------------------------------------------

    def _volume_entries(self, sys_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            if sys_id in self._volume_lists:
                return self._volume_lists[sys_id]
        try:
            entries = [dict(v) for v in (self._volumes_of(sys_id) or [])]
        except Exception as e:
            logger.warning("puzzle image ids: volumes of %s not read: %s", sys_id, e)
            entries = None
        with self._lock:
            self._volume_lists[sys_id] = entries
        return entries

    # -- one fragment -------------------------------------------------------------------------

    def _plan(self, sys_id: str, own: str) -> Tuple[str, Any]:
        """How the fragment is found, from the index and the volume map (no network):
        ``('page', (index, suffix))``, a page of the volume the map names for the page's IE;
        ``('page', (index, None))`` and ``('label', None)``, in the first volume if NLI has no
        second; ``('keep', None)`` in a manuscript the map gives several volumes. The map does
        not decide that a manuscript has one volume: an unreadable map is empty, and a
        manuscript the index lacks is not in it."""
        entries = self._volume_entries(sys_id) or []
        several = len({int(v.get('suffix') or 1) for v in entries} | {1}) > 1
        place = locator_place(self._searcher, own, sys_id)
        if place is not None:
            index, volume_ie = place
            for v in entries:
                if volume_ie and str(v.get('ie_id') or '') == volume_ie:
                    return 'page', (index, int(v.get('suffix') or 1))
            return ('keep', None) if several else ('page', (index, None))
        return ('keep', None) if several else ('label', None)

    @staticmethod
    def _lists_for(sys_id: str, plan: Tuple[str, Any]) -> List[Tuple[str, int]]:
        how, where = plan
        if how == 'page' and where[1] is not None:
            return [(sys_id, where[1])]
        return [(sys_id, 1), (sys_id, 2)]       # the first volume, and whether there is a second

    def new_id(self, sys_id: str, fl_id: str, folio_label: str = '', page_index: Any = -1,
               lists: Optional[Callable[[str, int], Optional[List[Canvas]]]] = None) -> Optional[str]:
        """The id NLI has now for the image of the fragment ``(sys_id, fl_id)``, when ``fl_id`` is
        not one of NLI's any more and its place can be told for certain. None otherwise.
        ``lists``: where NLI's lists are read (default: asked of NLI, BLOCKING)."""
        own = _digits(fl_id)
        if not sys_id or not own:
            return None
        return self._found(sys_id, own, folio_label, page_index, self._plan(sys_id, own),
                           lists or self.canvases_now)

    def _found(self, sys_id: str, own: str, folio_label: Any, page_index: Any,
               plan: Tuple[str, Any], lists: Callable[[str, int], Optional[List[Canvas]]]) -> Optional[str]:
        how, where = plan
        if how not in ('page', 'label'):
            return None
        index, suffix = where if how == 'page' else (None, None)
        if suffix is None:
            if lists(sys_id, 2) != []:
                return None     # NLI has a second volume, or did not say whether it has one
            suffix = 1
        canvases = lists(sys_id, suffix)
        if not canvases or any(own == c[0] for c in canvases):
            return None
        if how == 'page':
            return canvases[index][0] if index < len(canvases) else None
        label = str(folio_label or '').strip()
        counted = label_index(label)
        named = [i for i, (_id, nli_label) in enumerate(canvases) if label and nli_label.strip() == label]
        if len(named) > 1:
            return None
        if named:
            # NLI's own label (the desktop's); the web's reading of it must not disagree.
            return canvases[named[0]][0] if counted in (None, named[0]) else None
        if counted is not None:
            if counted >= len(canvases):
                return None
            nli_side = _side(canvases[counted][1])
            if nli_side is not None and nli_side != label[-1].lower():
                return None                # NLI says the other side of a leaf is there
            return canvases[counted][0]
        if isinstance(page_index, int) and not isinstance(page_index, bool) and 0 <= page_index < len(canvases):
            return canvases[page_index][0]
        return None

    # -- a join -------------------------------------------------------------------------------

    def refresh(self, fragments: Iterable[Any]) -> List[Any]:
        """Give each fragment whose NLI image is not in the cache the id NLI has now for its page,
        where its own is not NLI's any more. ``fragments``: ``PuzzleFragment``s, or the web's
        fragment dicts (``threshold`` for ``bg_removal_threshold``). Returns those changed."""
        todo = []
        for fragment in fragments:
            fl_id = _get(fragment, 'fl_id') or ''
            sys_id = str(_get(fragment, 'sys_id') or '')
            if not fl_id or not sys_id or _get(fragment, 'image_url') or _get(fragment, 'external_provider'):
                continue
            threshold = _get(fragment, 'bg_removal_threshold', _get(fragment, 'threshold', 30.0))
            processed = _get(fragment, 'processed', True)
            try:
                if self._in_cache(fl_id, float(threshold if threshold is not None else 30.0),
                                  bool(processed if processed is not None else True)):
                    continue
                how, where = self._plan(sys_id, _digits(fl_id))
            except Exception:
                logger.exception("puzzle image ids: %s not looked up", fl_id)
                continue
            if how != 'keep':
                todo.append((fragment, fl_id, sys_id, (how, where)))
        if not todo:
            return []
        self._prefetch([key for _f, _id, sys_id, plan in todo for key in self._lists_for(sys_id, plan)])
        changed = []
        for fragment, fl_id, sys_id, plan in todo:
            try:
                found = self._found(sys_id, _digits(fl_id), _get(fragment, 'folio_label') or '',
                                    _get(fragment, 'page_index', -1), plan, self._known)
            except Exception:
                logger.exception("puzzle image ids: %s not looked up", fl_id)
                continue
            if found and found != _digits(fl_id):
                logger.info("puzzle image ids: %s %s -> %s (NLI renumbered its image ids)",
                            sys_id, fl_id, found)
                _set(fragment, 'fl_id', found)
                changed.append(fragment)
        return changed


def refresh_fragment_ids(fragments: Iterable[Any], searcher: Any = None, *,
                         browser_key: Optional[str] = None,
                         finder: Optional[ImageIdFinder] = None) -> List[Any]:
    """``ImageIdFinder(searcher, browser_key=...).refresh(fragments)`` (or ``finder``'s), never
    raising: a lookup that fails leaves the fragments as they were. BLOCKING."""
    try:
        finder = finder or ImageIdFinder(searcher, browser_key=browser_key)
        return finder.refresh(list(fragments))
    except Exception:
        logger.exception("puzzle image ids: fragments not looked up")
        return []
