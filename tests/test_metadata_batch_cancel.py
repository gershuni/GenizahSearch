"""MetadataManager.batch_fetch_shelfmarks: a cancel drops the requests still queued, and the
catalogue's title wins over one the NLI cache held.

It submits every id to the shared executor up front; a cancel only stopped reading the
results, so the queued requests still ran and were thrown away, while the desktop's next
fetch asked for the same ids again (start_metadata_loading carries the ids a replaced
fetch did not reach).
"""
import threading
from concurrent.futures import ThreadPoolExecutor

from shared.metadata_manager import MetadataManager


def test_a_cancelled_batch_runs_no_queued_request():
    mgr = MetadataManager.__new__(MetadataManager)     # no index dir, CSV or caches
    mgr.nli_cache, mgr.csv_bank = {}, {}
    mgr.nli_executor = ThreadPoolExecutor(max_workers=1)
    mgr.save_caches = lambda: None
    cancelled, release, ran = [False], threading.Event(), []

    def fetch(sid):
        ran.append(sid)
        if sid == "1":
            cancelled[0] = True          # the cancel arrives while "1" is in flight
        elif sid == "2":
            release.wait(5)              # holds the one worker until the batch returned
        return sid, {"shelfmark": sid, "title": ""}

    mgr._fetch_single_worker = fetch
    try:
        mgr.batch_fetch_shelfmarks(["1", "2", "3", "4"], check_cancel=lambda: cancelled[0])
    finally:
        release.set()
        mgr.nli_executor.shutdown(wait=True)
    assert "3" not in ran and "4" not in ran, ran
    assert "3" not in mgr.nli_cache


def test_an_uncancelled_batch_fetches_every_id():
    mgr = MetadataManager.__new__(MetadataManager)
    mgr.nli_cache, mgr.csv_bank = {}, {}
    mgr.nli_executor = ThreadPoolExecutor(max_workers=2)
    mgr.save_caches = lambda: None
    mgr._fetch_single_worker = lambda sid: (sid, {"shelfmark": sid, "title": ""})
    try:
        mgr.batch_fetch_shelfmarks(["1", "2", "3"], check_cancel=lambda: False)
    finally:
        mgr.nli_executor.shutdown(wait=True)
    assert all(s in mgr.nli_cache for s in ("1", "2", "3"))


# --- The catalogue's title wins (libraries.csv over the NLI cache) ---------------------------------
# A title fetched from the NLI catalogue before libraries.csv was loaded (`תורה ` for a record the
# catalogue titles `תורה : ; עם ניקוד וטעמים`) stayed in nli_cache.pkl for good, and decided which
# group a Composition search put the manuscript in.

CATALOGUED = "990000000000000001"
UNTITLED = "990000000000000002"
NOT_CATALOGUED = "990000000000000003"
CATALOGUE_TITLE = "תורה : ; עם ניקוד וטעמים"


def _catalogue_manager(cache=None):
    from shared.metadata_manager import _BoundedLRUCache
    mgr = MetadataManager.__new__(MetadataManager)
    mgr.csv_bank = {
        CATALOGUED: {"shelfmark": "Ms. EVR II B 27", "title": CATALOGUE_TITLE},
        UNTITLED: {"shelfmark": "T-S NS 1.1", "title": ""},
    }
    mgr.nli_cache = _BoundedLRUCache(data=cache or {})
    mgr.nli_executor = ThreadPoolExecutor(max_workers=2)
    mgr.saves = []
    mgr.save_caches = lambda: mgr.saves.append(dict(mgr.nli_cache.items()))
    mgr.fetched = []

    def fetch(sid):
        mgr.fetched.append(sid)
        return sid, {"shelfmark": "Ms. NLI", "title": "NLI title"}
    mgr._fetch_single_worker = fetch
    return mgr


def test_a_cached_network_title_gives_way_to_the_catalogues_title():
    mgr = _catalogue_manager({
        CATALOGUED: {"shelfmark": "Ms. EVR II B 27", "title": "תורה ", "fl_ids": ["FL1"]},
        UNTITLED: {"shelfmark": "T-S NS 1.1", "title": "Targum Onqelos"},
    })
    try:
        mgr.batch_fetch_shelfmarks([CATALOGUED, UNTITLED])
    finally:
        mgr.nli_executor.shutdown(wait=True)
    assert mgr.nli_cache[CATALOGUED] == {"shelfmark": "Ms. EVR II B 27", "title": CATALOGUE_TITLE,
                                         "fl_ids": ["FL1"]}
    # The catalogue has no title for it: the cached one stays, shown in its place (get_meta_for_id).
    assert mgr.nli_cache[UNTITLED]["title"] == "Targum Onqelos"
    assert mgr.saves and mgr.saves[-1][CATALOGUED]["title"] == CATALOGUE_TITLE   # nli_cache.pkl too
    assert mgr.fetched == []


def test_the_title_a_manuscript_is_grouped_by_is_the_catalogues():
    mgr = _catalogue_manager({
        CATALOGUED: {"title": "תורה "},
        UNTITLED: {"title": "Targum Onqelos"},
        NOT_CATALOGUED: {"title": "Fetched from NLI"},
    })
    mgr.nli_executor.shutdown(wait=True)
    assert mgr.catalogue_first_title(CATALOGUED) == CATALOGUE_TITLE
    assert mgr.catalogue_first_title(UNTITLED) == ""
    assert mgr.catalogue_first_title(NOT_CATALOGUED) == "Fetched from NLI"
    assert mgr.catalogue_first_title("990000000000000009") == ""


def test_an_id_the_catalogue_covers_is_not_fetched_from_the_network():
    mgr = _catalogue_manager()
    try:
        mgr.batch_fetch_shelfmarks([CATALOGUED, NOT_CATALOGUED])
    finally:
        mgr.nli_executor.shutdown(wait=True)
    assert mgr.fetched == [NOT_CATALOGUED]
    assert mgr.nli_cache[CATALOGUED]["title"] == CATALOGUE_TITLE


def test_the_network_step_waits_for_a_catalogue_load_under_way():
    """The desktop reads libraries.csv in its startup queue: ids asked for before then are
    filled from it once it is in, not fetched from the network meanwhile."""
    mgr = _catalogue_manager()
    bank, mgr.csv_bank = mgr.csv_bank, {}
    mgr.expect_catalogue()
    done = threading.Event()
    worker = threading.Thread(target=lambda: (mgr.batch_fetch_shelfmarks([CATALOGUED, NOT_CATALOGUED]),
                                              done.set()), daemon=True)
    worker.start()
    try:
        assert not done.wait(0.3)
        assert mgr.fetched == [] and CATALOGUED not in mgr.nli_cache
        mgr.csv_bank = bank
        mgr.catalogue_loads_ended()
        assert done.wait(5)
    finally:
        mgr.catalogue_loads_ended()
        worker.join(5)
        mgr.nli_executor.shutdown(wait=True)
    assert mgr.fetched == [NOT_CATALOGUED]
    assert mgr.nli_cache[CATALOGUED]["title"] == CATALOGUE_TITLE


def test_a_wait_for_the_catalogue_is_cancelled_like_the_fetch():
    mgr = _catalogue_manager()
    mgr.csv_bank = {}
    mgr.expect_catalogue()
    stop = threading.Event()
    threading.Timer(0.1, stop.set).start()
    try:
        mgr.batch_fetch_shelfmarks([CATALOGUED, NOT_CATALOGUED], check_cancel=stop.is_set)
    finally:
        mgr.nli_executor.shutdown(wait=True)
    assert stop.is_set() and mgr.fetched == [] and len(mgr.nli_cache) == 0
