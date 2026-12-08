# -*- coding: utf-8 -*-
"""Fuzzy's rule for a word of one or two letters: Variants Maximum's spellings.

A word of three letters or more takes its near spellings (tests/test_whole_word_fuzzy.py). A
shorter word has none, so it takes Variants Maximum's spellings instead: Maximum's own pairs and
x1-x3, whatever level the search was run at, with the search's own custom letter pairs and
preferences (shared/search_engine.py::_fuzzy_spellings).

The rule, then every path of the engine that runs Fuzzy, on a tiny index: the page search, a
phrase, a position search and My Library. Each path is run with a VariantManager that holds a
custom pair, so a path that dropped the search's VariantManager would lose the custom spelling
and fail. Then the surfaces: the website's and the desktop's settings, the public API with the
real engine under it, and the recall harness's name for Fuzzy.
"""
import gc
import json
import os
import types
from unittest.mock import MagicMock, patch

import pytest
from rapidfuzz.distance import OSA

tantivy = pytest.importorskip("tantivy")

from shared.config import Config  # noqa: E402
from shared.indexer import Indexer  # noqa: E402
from shared.search_tokenizer import register_search_tokenizers  # noqa: E402
from shared.text_normalize import strip_search_diacritics  # noqa: E402
from shared.variants import VariantManager  # noqa: E402
import shared.search_engine as se  # noqa: E402

YY = "יי"          # two letters
YH = "יה"          # a Maximum spelling of יי, not a Basic one
AL = "על"          # two letters
QL = "קל"          # על through the custom pair ע=ק only
CUSTOM = {"ע=ק": True}


def _manager(pairs, changes=2, custom=None):
    return VariantManager(settings=types.SimpleNamespace(
        variant_pairs_count=pairs, variant_max_changes=changes, variant_min_word_len=2,
        variant_aggressive=False, custom_variants=dict(custom or {})))


def _maximum_spellings(term, custom=None):
    forms = _manager(150, 2, custom).get_variants(term, "variants_maximum", limit=Config.REGEX_VARIANTS_LIMIT)
    return {term} | {f for f in forms if f}


# --- the rule ------------------------------------------------------------------------------------

def test_the_rule_is_numbered_and_names_its_length():
    assert se.FUZZY_MAXIMUM_BELOW == 3 and se.FUZZY_RULE_VERSION == 2


@pytest.mark.parametrize("term", [YY, AL, "לא", "ו"])
def test_a_short_word_takes_variants_maximum_s_spellings(term):
    assert se._fuzzy_spellings(term, None) == _maximum_spellings(term)
    assert se._near_spellings(term) == {term}           # it has no near spellings


def test_two_letters_find_more_than_the_word_itself():
    got = se._fuzzy_spellings(YY, None)
    assert YH in got and len(got) > 1
    assert YH not in _manager(30).get_variants(YY, "variants", limit=Config.REGEX_VARIANTS_LIMIT)


@pytest.mark.parametrize("term", ["שלו", "שלום", "הצדיק"])
def test_a_longer_word_keeps_its_near_spellings(term):
    assert se._fuzzy_spellings(term, _manager(150)) == se._near_spellings(term)
    assert se._fuzzy_tiers(term, None) == tuple(zip(se.SearchEngine._FUZZY_TIER_SCORES,
                                                    se._near_spelling_tiers(term)))


@pytest.mark.parametrize("term", ["ab", "ש1", "a"])
def test_a_word_not_of_hebrew_letters_is_matched_as_typed(term):
    assert se._fuzzy_spellings(term, None) is None


@pytest.mark.parametrize("pairs", [30, 70, 150, 300])
def test_the_level_the_search_ran_at_does_not_change_a_short_word(pairs):
    for term in (YY, AL):
        assert se._fuzzy_spellings(term, _manager(pairs, changes=1)) == se._fuzzy_spellings(term, None)


def test_the_search_s_own_custom_pairs_are_kept():
    assert QL in se._fuzzy_spellings(AL, _manager(30, custom=CUSTOM))
    assert QL not in se._fuzzy_spellings(AL, _manager(30))
    assert se._fuzzy_spellings(AL, _manager(30, custom=CUSTOM)) == _maximum_spellings(AL, CUSTOM)


def test_the_custom_pairs_order_is_the_search_s_own():
    """Multi-letter pairs are applied in their order and only the first spellings are kept, so
    the same pairs in another order give other spellings. One search's order must not be
    reused for another's (the Maximum managers are kept across searches)."""
    targets = ["גדה", "גדו", "גדז", "גדח", "גדט", "גדכ", "גדל", "גדמ", "גדנ", "גדס"]
    forward = {f"אב={t}": True for t in targets}
    backward = {f"אב={t}": True for t in reversed(targets)}
    assert _maximum_spellings("אב", forward) != _maximum_spellings("אב", backward)
    assert se._fuzzy_spellings("אב", _manager(30, custom=forward)) == _maximum_spellings("אב", forward)
    assert se._fuzzy_spellings("אב", _manager(30, custom=backward)) == _maximum_spellings("אב", backward)


def test_a_short_word_ranks_the_word_then_one_edit_then_two():
    tiers = se._fuzzy_tiers(AL, None)
    assert [s for s, _f in tiers] == list(se.SearchEngine._FUZZY_TIER_SCORES)
    assert tiers[0][1] == {AL}
    assert frozenset().union(*(f for _s, f in tiers)) == se._fuzzy_spellings(AL, None)
    for d, (_s, forms) in enumerate(tiers):
        assert all(min(OSA.distance(AL, w), 2) == d for w in forms)
    assert tiers[2][1], "על has Maximum spellings two or more edits away (multi-letter pairs)"


def test_the_recall_harness_candidate_is_fuzzy_s_rule(monkeypatch):
    from shared import fuzzy_profiles as fp
    monkeypatch.setenv(fp.SWITCH_ENV, "1")
    vm = _manager(150)
    with fp.harness_profile(fp.MAXSHORT, var_mgr=vm) as profile:
        for term in (YY, AL, "שלום"):
            assert profile.spellings(term) == se._fuzzy_spellings(term, vm)
            assert profile.tiers(term) == se._fuzzy_tiers(term, vm)


def test_the_recall_harness_names_fuzzy_by_its_rule():
    from scripts import search_recall as sr
    [cfg] = sr.mode_configs(["fuzzy"])
    assert cfg.config_id == f"fuzzy-v{se.FUZZY_RULE_VERSION}-p30x2" and cfg.engine_mode == "fuzzy"


# --- every engine path, on a tiny index -------------------------------------------------------------

PAGES = {
    "max_middle": f"ברוך אתה {YH} אלהינו",      # יי by a Maximum spelling
    "max_start": f"{YH} ברוך שמו",               # ... at the start of the page
    "custom_middle": f"אבג {QL} דהו",            # על by the custom pair alone
    "custom_start": f"{QL} אבג דהו",
    "none": "שלום לכם ולכל ישראל",
}
LOCAL = {"loc_max": f"אבג {YH} דהו", "loc_custom": f"זחט {QL} כלמ", "loc_none": "שלום לכם"}


def _schema():
    b = tantivy.SchemaBuilder()
    b.add_text_field("unique_id", stored=True)
    b.add_text_field("content", stored=True, tokenizer_name="hebword")
    for f in ("content_head", "content_tail", "line_starts", "line_ends"):
        b.add_text_field(f, stored=False, tokenizer_name="whitespace")
    b.add_text_field("content_search", stored=False, tokenizer_name="hebword")
    for f in ("source", "full_header", "shelfmark", "scope", "boundaries"):
        b.add_text_field(f, stored=True)
    return b.build()


class _Meta:
    def get_display_data(self, header, source):
        return {"shelfmark": header, "title": "", "img": "1", "source": source,
                "id": header, "library_code": ""}

    def parse_full_id_components(self, header):
        return {"sys_id": None, "ie_id": None, "p_num": None, "fl_id": None}


def _add(writer, uid, text, source="V0.8", header=None):
    writer.add_document(tantivy.Document(
        unique_id=uid, content=text, content_search=strip_search_diacritics(text), source=source,
        full_header=header or uid, shelfmark=uid, scope="page", boundaries="",
        **Indexer._extract_position_fields(text)))


@pytest.fixture(scope="module")
def engine(tmp_path_factory):
    from shared.local_indexer import build_local_schema
    root = tmp_path_factory.mktemp("fuzzy_short")
    db = os.path.join(str(root), "tantivy_db")
    os.makedirs(db)
    idx = tantivy.Index(_schema(), path=db)
    register_search_tokenizers(idx)
    w = idx.writer(heap_size=50_000_000, num_threads=1)
    for uid, text in PAGES.items():
        _add(w, uid, text)
    w.commit()
    w.wait_merging_threads()
    w = idx = None
    local = tantivy.Index(build_local_schema(), path=str(tmp_path_factory.mktemp("fuzzy_short_local")))
    register_search_tokenizers(local)
    w = local.writer(heap_size=50_000_000, num_threads=1)
    for uid, text in LOCAL.items():
        _add(w, uid, text, source="LOCAL", header=f"{uid}_LOCAL_P1_F1")
    w.commit()
    w.wait_merging_threads()
    local.reload()
    with patch.object(Config, "INDEX_DIR", str(root)):
        eng = se.SearchEngine(_Meta(), _manager(30, custom=CUSTOM), worker_mode=True, open_local=False)
    eng.local_index, eng.local_searcher, eng._local_has_content_search = local, local.searcher(), True
    yield eng
    eng = None
    gc.collect()


@pytest.fixture
def with_custom(engine):
    """The engine with a VariantManager at the Basic level holding the custom pair ע=ק; the
    test may swap it, and it is put back after."""
    saved = engine.var_mgr
    engine.var_mgr = _manager(30, custom=CUSTOM)
    yield engine
    engine.var_mgr = saved


def _uids(engine, query, mode="fuzzy", **kw):
    kw.setdefault("corpus_scope", "genizah")
    return {r["uid"] for r in engine.execute_search(query, mode, 0, **kw)}


# Each engine path that runs Fuzzy: (query, keyword arguments, the page it must find, a page it
# must not). A path that loses the search's VariantManager loses the custom pair's page.
PATHS = {
    "page": (YY, {}, "max_middle", "none"),
    "page, custom pair": (AL, {}, "custom_middle", "none"),
    "phrase": (f"{YY} אלהינו", {}, "max_middle", "max_start"),
    "phrase, custom pair": (f"{AL} דהו", {}, "custom_middle", "custom_start"),
    "position": (YY, {"text_position": "start"}, "max_start", "max_middle"),
    "position, custom pair": (AL, {"text_position": "start"}, "custom_start", "custom_middle"),
    "my library": (YY, {"corpus_scope": "local"}, "loc_max", "loc_none"),
    "my library, custom pair": (AL, {"corpus_scope": "local"}, "loc_custom", "loc_none"),
    "my library beside the corpus": (AL, {"corpus_scope": "all"}, "loc_custom", "loc_none"),
}


@pytest.mark.parametrize("path", list(PATHS))
def test_every_fuzzy_path_finds_a_short_word_by_its_maximum_spellings(with_custom, path):
    query, kw, found, not_found = PATHS[path]
    got = _uids(with_custom, query, **kw)
    assert found in got and not_found not in got
    # Exact finds neither: the page holds only the other spelling.
    assert found not in _uids(with_custom, query, mode="literal", **kw)


@pytest.mark.parametrize("path", [p for p in PATHS if "custom" in p])
def test_every_fuzzy_path_uses_the_search_s_own_variant_manager(with_custom, path):
    query, kw, found, _not_found = PATHS[path]
    with_custom.var_mgr = _manager(30)          # no custom pair: its page is not found
    assert found not in _uids(with_custom, query, **kw)


def test_a_row_highlights_the_short_word_s_spelling(with_custom):
    [row] = [r for r in with_custom.execute_search(YY, "fuzzy", 0, corpus_scope="genizah")
             if r["uid"] == "max_middle"]
    assert f"*{YH}*" in row["raw_file_hl"]


# --- the surfaces --------------------------------------------------------------------------------

def test_the_website_s_fuzzy_settings_at_any_level_give_maximum_s_spellings():
    """The search page sends Fuzzy with the visitor's level (web/pages/search.py:
    variant_preferences.for_search('fuzzy', pairs)); the public API with default_search('fuzzy')."""
    from web import variant_preferences as vp
    _mode, api = vp.default_search("fuzzy")
    for settings in [api] + [vp.for_search("fuzzy", pairs) for pairs in (30, 70, 150)]:
        vm = VariantManager(settings=types.SimpleNamespace(**settings))
        got = se._fuzzy_spellings(YY, vm)
        assert YH in got and got == se._fuzzy_spellings(YY, _manager(150, custom=settings["custom_variants"]))


def test_the_desktop_s_fuzzy_runs_with_the_shared_manager_at_any_level(with_custom):
    """The desktop runs Fuzzy on its one VariantManager at whatever level was last set
    (genizah_app.py: set_variant_level only for Variants), x2."""
    for pairs in (30, 70, 150):
        vm = _manager(pairs, changes=2, custom=CUSTOM)
        vm.set_variant_level(pairs)
        with_custom.var_mgr = vm
        assert "max_middle" in _uids(with_custom, YY)


@pytest.fixture
def api_client(engine, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from web.search_api import _daily_budget, _rate_limiter, init_search_api
    from web.state import state
    monkeypatch.setenv("SEARCH_API_POSTHOG_SAMPLE_N", "999999")
    monkeypatch.setenv("SEARCH_API_MODE", "open")
    monkeypatch.setenv("SEARCH_API_RATE_LIMIT", "9999")
    _rate_limiter.reset_for_tests()
    _daily_budget.reset_for_tests()
    meta = MagicMock()
    meta.get_meta_for_id.return_value = ("T-S 12.345", "Test Title")
    meta.get_library_for_id.return_value = "CUL"
    meta.parse_full_id_components.return_value = {"sys_id": "9912345678901234", "ie_id": "IE99",
                                                  "p_num": "7", "fl_id": None}
    monkeypatch.setattr(state, "meta_mgr", meta)
    monkeypatch.setattr(state, "searcher", engine)
    bare = FastAPI()
    init_search_api(app_override=bare)
    yield TestClient(bare)
    _rate_limiter.reset_for_tests()
    _daily_budget.reset_for_tests()


@pytest.mark.parametrize("search_mode, found", [("fuzzy", True), ("exact", False)])
def test_the_public_api_s_fuzzy_finds_a_short_word_by_its_maximum_spellings(api_client, search_mode, found):
    """POST /api/search (and so MCP and the GPT facade, which forward search_mode to it
    unchanged: tests/test_mcp_tools.py) with the real engine under it."""
    response = api_client.post("/api/search", json={"query": YY, "search_mode": search_mode})
    assert response.status_code == 200, response.text
    text = json.dumps(response.json(), ensure_ascii=False)
    assert ("max_middle" in text) is found
