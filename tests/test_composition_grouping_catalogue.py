"""A Composition search's groups do not depend on when it ran or on what the title cache held.

Grouping (``SearchEngine.group_composition_results``) names each manuscript by its title and
collapses the manuscripts whose titles share a signature into the appendix once the signature has
more than *threshold* of them. It read the title from the NLI cache (``nli_cache.pkl``, shared by
every app version in the index folder), whichever one reached it first: libraries.csv's, or the
NLI catalogue's shorter one fetched before libraries.csv was loaded. One manuscript whose
catalogue title is ``תורה : ; עם ניקוד וטעמים`` had the network title ``תורה `` cached; with it
the "תורה" group reached 6 members, over the threshold of 5, and all six left the list. Oxford
folios grouped before the codicological parts were loaded stood alone instead of as their part.
The same pages gave a different number of results from one run to the next.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from shared.codicological import CodicologicalManager
from shared.metadata_manager import MetadataManager, _BoundedLRUCache
from shared.search_engine import SearchEngine

TORAH = [f"99000000000000010{n}" for n in range(1, 6)]       # catalogue title: תורה
TORAH_WITH = "990000000000000106"                             # catalogue title: תורה : ; עם ...
CATALOGUE_TITLE = "תורה : ; עם ניקוד וטעמים"
FRAGMENTS = [f"99000000000000020{n}" for n in range(1, 7)]   # catalogue title: תורה קטעים
UNTITLED = [f"99000000000000030{n}" for n in range(1, 7)]    # no catalogue title
FOLIOS = ["990000000000000401", "990000000000000402"]         # one Oxford part
PART = "MS. Heb. d. 62/83"


def _bank():
    bank = {sid: {"shelfmark": f"Ms. EVR II B {sid[-2:]}", "title": "תורה"} for sid in TORAH}
    bank[TORAH_WITH] = {"shelfmark": "Ms. EVR II B 27", "title": CATALOGUE_TITLE}
    bank.update({sid: {"shelfmark": f"T-S A{sid[-2:]}", "title": "תורה קטעים"} for sid in FRAGMENTS})
    bank.update({sid: {"shelfmark": f"T-S NS {sid[-2:]}", "title": ""} for sid in UNTITLED})
    bank.update({sid: {"shelfmark": f"MS heb. d.62/{sid[-2:]}", "title": "Siddur"} for sid in FOLIOS})
    return bank


def _engine(cache=None):
    mgr = MetadataManager.__new__(MetadataManager)
    mgr.csv_bank = _bank()
    mgr.nli_cache = _BoundedLRUCache(data=cache or {})
    mgr.nli_executor = ThreadPoolExecutor(max_workers=1)
    mgr.save_caches = lambda: None
    mgr.codico_mgr = CodicologicalManager()

    def fetch(sid):
        raise AssertionError(f"{sid} is in the catalogue: never fetched from the network")
    mgr._fetch_single_worker = fetch
    engine = SearchEngine.__new__(SearchEngine)
    engine.meta_mgr = mgr
    return engine


def _pages(sids):
    # Distinct scores: the order of the pages never rests on a tie.
    return [{"raw_header": f"{sid}_IE{sid[-4:]}_P000001_FL{sid[-6:]}", "uid": f"{sid}_P1",
             "score": 10 + n, "text": "בראשית ברא אלהים"} for n, sid in enumerate(sids)]


def _load_parts(engine):
    codico = engine.meta_mgr.codico_mgr
    codico.folio_to_part = {sid: PART for sid in FOLIOS}
    codico.part_to_folios = {PART: list(FOLIOS)}
    codico.part_metadata = {PART: {"title": "Siddur"}}
    codico._loaded = True


def _grouped(engine, sids, threshold=5):
    items = engine.group_pages_by_manuscript(_pages(sids))
    try:
        main, appendix, _summary = engine.group_composition_results(items, threshold)
    finally:
        engine.meta_mgr.nli_executor.shutdown(wait=True)
    return sorted(i["sys_id"] for i in main), {k: sorted(i["sys_id"] for i in v) for k, v in appendix.items()}


SEARCH = TORAH + [TORAH_WITH] + FRAGMENTS


@pytest.mark.parametrize("cache", [
    # The network title `תורה ` cached for the record the catalogue titles `תורה : ; עם ...`:
    # "תורה" would have 6 members, more than 5, and the whole group would leave the list.
    {TORAH_WITH: {"shelfmark": "Ms. EVR II B 27", "title": "תורה "}},
    # A failed fetch cached with no title: "תורה קטעים" would have 5, not more than 5.
    {FRAGMENTS[-1]: {"shelfmark": "Unknown", "title": ""}},
], ids=["network title", "no title"])
def test_the_groups_are_the_same_whether_the_cache_was_empty_or_not(cache):
    expected = (sorted(TORAH + [TORAH_WITH]), {"תורה קטעים": sorted(FRAGMENTS)})
    assert _grouped(_engine(), SEARCH) == expected
    assert _grouped(_engine(cache), SEARCH) == expected


def test_a_title_cached_later_for_an_untitled_record_does_not_group_it():
    """An enrichment gives an untitled catalogue record the NLI's English title; opening the
    manuscripts must not change the next search's groups."""
    cache = {sid: {"shelfmark": "T-S NS", "title": "Targum Onqelos: Exodus"} for sid in UNTITLED}
    assert _grouped(_engine(cache), UNTITLED) == (sorted(UNTITLED), {})


def test_folios_grouped_before_the_parts_loaded_are_grouped_by_their_part_again():
    engine = _engine()
    pages = _pages(FOLIOS + [TORAH[0]])
    before = engine.group_pages_by_manuscript(pages)
    assert sorted(i["sys_id"] for i in before) == sorted(FOLIOS + [TORAH[0]])     # each folio alone
    _load_parts(engine)
    again = engine.group_by_parts_again(before)
    assert again == engine.group_pages_by_manuscript(pages)
    assert [(i["type"], i.get("part_id"), i.get("folios")) for i in again] == [
        ("part", PART, FOLIOS), ("manuscript", None, None)]
    assert again[0]["score"] == sum(p["score"] for p in pages[:2])
    engine.meta_mgr.nli_executor.shutdown(wait=True)


def test_a_list_grouped_with_the_parts_in_is_kept_as_it_is():
    engine = _engine()
    _load_parts(engine)
    items = engine.group_pages_by_manuscript(_pages(FOLIOS + [TORAH[0]]))
    assert engine.group_by_parts_again(items) is items
    engine.meta_mgr.nli_executor.shutdown(wait=True)
