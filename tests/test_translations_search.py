# -*- coding: utf-8 -*-
"""The translations in the text search (translations plan, private repository): the editions
index holds the FGP and PGP translations beside the editions, each marked; the source choice
reads them only when asked (``editions_translations``, ``translations``), and ``all`` /
``editions`` read what they read before.

A small main index built by the real Indexer (tests/responsa_index_fixture.py) and two editions
generations built here from documents written here: the editions alone, and the editions with
their translations -- never the real sidecars.
"""
import os
import sqlite3
from unittest.mock import patch

import pytest

tantivy = pytest.importorskip("tantivy")

from shared.config import Config  # noqa: E402
from shared.edition_search_text import SOURCE_FGP, SOURCE_PGP, search_text  # noqa: E402
from shared.editions_indexer import EditionDoc, build_generation  # noqa: E402
from shared.editions_search import (SOURCES, normalize_sources, reads_main, relations_for,  # noqa: E402
                                    results_summary, source_label)
from shared.search_engine import SearchEngine, consume_editions_unavailable  # noqa: E402
from tests.responsa_index_fixture import build, engine as make_engine, uid  # noqa: E402

MS1 = "990000000210205171"
MS2 = "990000000220205171"
P11, P21 = uid(21, 1), uid(22, 1)
R = {"responsa_mode": True}

MAIN = [
    (MS1, 21, 1, "שלום עליכם רבותי"),
    (MS2, 22, 1, "אין כאן דבר"),
]


def _doc(kind, eid, sys_id, text, page, relation="edition", language=None):
    """A document whose search text is *text* (unchanged by the cleaner), on *page* or None."""
    st = search_text(text, kind)
    assert st.text == text, st.text
    bounds = [{"start": 0, "end": len(text), "uid": page, "p_num": None,
               "full_header": f"{sys_id}_{page}" if page else "",
               "source": "FGP" if kind == SOURCE_FGP else "PGP", "sys_id": sys_id}]
    return EditionDoc(kind=kind, edition_id=eid, sys_id=sys_id, search=st, boundaries=bounds,
                      credit={"en": f"Team {eid}", "he": f"Team {eid}"}, relation=relation,
                      language=language)


EDITIONS = [
    _doc(SOURCE_FGP, 1, MS1, "שלום עליכם חברים\nואחר כך", P11),
    _doc(SOURCE_PGP, 10, MS2, "דבר אחר לגמרי", P21),
]
TRANSLATIONS = [
    # Modern Hebrew on the page an edition matched on: more often than the edition.
    _doc(SOURCE_FGP, 5, MS1, "שלום עליכם שלום עליכם אדוני\nואחר כך", P11, "translation", "Hebrew"),
    # English, its page not identified.
    _doc(SOURCE_FGP, 3, MS1, "Peace be upon you, my masters", None, "translation", "English"),
    # English on a page.
    _doc(SOURCE_PGP, 11, MS2, "The Dowry of the widow", P21, "translation", "English"),
    # A word the translator bracketed.
    _doc(SOURCE_PGP, 12, MS2, "written in [Fustat] that year", P21, "translation", "English"),
]


def _sidecars(d):
    fgp, pgp = os.path.join(d, "fgp.db"), os.path.join(d, "pgp.db")
    for path, table in ((fgp, "fgp_meta"), (pgp, "meta")):
        con = sqlite3.connect(path)
        con.execute(f"CREATE TABLE {table} (key TEXT, value TEXT)")
        con.execute(f"INSERT INTO {table} VALUES ('version', '9.9.9')")
        con.commit()
        con.close()
    return fgp, pgp


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    base = tmp_path_factory.mktemp("translations-search")
    root = build(base / "main", MAIN)
    fgp, pgp = _sidecars(str(base))
    bm = os.path.join(root, "browse_map.pkl")
    gens = {}
    for name, docs in (("editions", EDITIONS), ("translations", EDITIONS + TRANSLATIONS)):
        gens[name] = str(base / f"Editions-{name}")
        build_generation(gens[name], fgp_db=fgp, pgp_db=pgp, browse_map_path=bm,
                         folio_images_for=lambda s: [], documents=docs, progress=lambda m: None)
    browse = patch.object(Config, "BROWSE_MAP", bm)
    browse.start()
    SearchEngine._shared_browse_map = None
    engines = {name: make_engine(root) for name in gens}
    for name, eng in engines.items():
        assert eng.attach_editions(gens[name])
    try:
        yield engines
    finally:
        for eng in engines.values():
            eng.close_index()
        SearchEngine._shared_browse_map = None
        browse.stop()


def _search(eng, query, mode="literal", **kw):
    kw.setdefault("corpus_scope", "genizah")
    return eng.execute_search(query, mode, kw.pop("gap", 0), **kw)


def _shown(rows):
    """What a reader sees of the rows, in order: each result, its members, the text they show."""
    return [(r["uid"], [m["uid"] for m in r.get("members") or []], r.get("snippet"),
             r.get("sources"), r.get("page_identified")) for r in rows]


def _members(rows):
    return {r["uid"]: [(m["edition"] or {}).get("uid") for m in r["members"]] for r in rows}


# --- the choice ------------------------------------------------------------------------------

def test_the_five_choices():
    assert SOURCES == ("all", "editions", "editions_translations", "translations", "automatic")
    for value in SOURCES:
        assert normalize_sources(value.upper()) == value
    assert [reads_main(s) for s in SOURCES] == [True, False, False, False, True]
    assert relations_for("editions") == ("edition",)
    assert relations_for("all") == ("edition", "translation")      # the owner, 2026-11-29
    assert relations_for("editions_translations") == ("edition", "translation")
    assert relations_for("translations") == ("translation",)
    assert relations_for("automatic") == ()


def test_translations_ready_only_where_the_index_holds_them(world):
    assert world["translations"].translations_ready()
    assert not world["editions"].translations_ready()


# --- what was there is what it was -------------------------------------------------------------

UNCHANGED = [
    ("שלום עליכם", "literal", {}),
    ("שלום", "variants", {}),
    ("שלום עליכם", "literal", {"responsa_options": R}),
    ("חברים | ואחר", "literal", {"responsa_options": R}),
    ("שלום", "literal", {"text_position": "line_start"}),
    ("דבר", "literal", {}),
]


@pytest.mark.parametrize("query, mode, kw", UNCHANGED, ids=[f"{m}:{q}:{sorted(k)}" for q, m, k in UNCHANGED])
def test_scholarly_reads_no_translation(world, query, mode, kw):
    """With the translations in the index, "Scholarly" gives the rows it gives from an index of
    the editions alone: no translation found, none shown."""
    before = _search(world["editions"], query, mode, sources="editions", **dict(kw))
    after = _search(world["translations"], query, mode, sources="editions", **dict(kw))
    assert _shown(after) == _shown(before)
    assert not any((m.get("edition") or {}).get("relation") == "translation" for r in after for m in r["members"])


@pytest.mark.parametrize("query, mode, kw", UNCHANGED, ids=[f"{m}:{q}:{sorted(k)}" for q, m, k in UNCHANGED])
def test_all_holds_what_it_held_and_the_translations(world, query, mode, kw):
    """"All" reads the translations too (the owner, 2026-11-29): every text it found from the
    editions alone is still found, now with whatever the translations add."""
    def texts(rows):
        return {(m["uid"], (m.get("edition") or {}).get("relation")) for r in rows for m in r["members"]}
    before = _search(world["editions"], query, mode, sources="all", **dict(kw))
    after = _search(world["translations"], query, mode, sources="all", **dict(kw))
    assert texts(before) <= texts(after)
    assert {rel for _u, rel in texts(after) - texts(before)} <= {"translation"}


def test_all_reads_the_translations_after_the_page_s_own_texts(world):
    rows = _search(world["translations"], "שלום עליכם", sources="all")
    row = next(r for r in rows if r["uid"] == P11)
    relations = [(m.get("edition") or {}).get("relation") for m in row["members"]]
    assert relations == [None, "edition", "translation"]          # automatic, edition, then translation
    assert row["sources"] == ["automatic", "fgp_edition", "fgp_translation"]
    assert row["edition"] is None and "רבותי" in row["snippet"]    # the page's own text leads
    assert results_summary(rows)["with_translation"] == 1


def test_all_on_an_index_without_translations_says_nothing_is_missing(world):
    consume_editions_unavailable()
    rows = _search(world["editions"], "שלום עליכם", sources="all")
    assert rows and consume_editions_unavailable() is False
    assert not any((m.get("edition") or {}).get("relation") == "translation" for r in rows for m in r["members"])


def test_the_translations_are_left_out_where_the_hits_are_read(world, monkeypatch):
    """Left out by the query itself, not after it: with one hit read, the edition is found even
    though the translation of its page holds the words more often."""
    monkeypatch.setattr(Config, "SEARCH_LIMIT", 1)
    monkeypatch.setattr(Config, "RESPONSA_PAGE_LIMIT", 1)
    rows = _search(world["translations"], "שלום עליכם", sources="editions")
    assert _members(rows) == {P11: ["ED:fgp:1"]}
    rows = _search(world["translations"], "שלום עליכם", sources="translations")
    assert _members(rows) == {P11: ["ED:fgp:5"]}


# --- the translations, when asked for ----------------------------------------------------------

def test_translations_only(world):
    eng = world["translations"]
    with patch.object(eng, "_execute_search_leg", side_effect=AssertionError("main read")):
        rows = _search(eng, "שלום עליכם", sources="translations")
    assert _members(rows) == {P11: ["ED:fgp:5"]}
    row = rows[0]
    assert row["sources"] == ["fgp_translation"]
    assert row["edition"]["relation"] == "translation" and row["edition"]["language"] == "Hebrew"
    assert row["edition"]["version"] == "fgp:5"
    assert results_summary(rows) == {"results": 1, "with_edition": 0, "with_translation": 1}


def test_a_translation_never_leads_a_page_its_transcription_matched(world):
    rows = _search(world["translations"], "שלום עליכם", sources="editions_translations")
    assert _members(rows) == {P11: ["ED:fgp:1", "ED:fgp:5"]}
    row = rows[0]
    assert row["edition"]["uid"] == "ED:fgp:1"                 # the edition leads
    assert row["sources"] == ["fgp_edition", "fgp_translation"]
    assert "חברים" in row["snippet"]                           # the edition's text, not the translation's
    assert results_summary(rows) == {"results": 1, "with_edition": 1, "with_translation": 1}


@pytest.mark.parametrize("typed", ["dowry", "Dowry", "DOWRY", "the dowry of"])
def test_english_in_any_case(world, typed):
    rows = _search(world["translations"], typed, sources="translations")
    assert _members(rows) == {P21: ["ED:pgp:11:" + MS2]}, typed
    assert "Dowry" in rows[0]["snippet"]
    assert source_label(rows[0]["members"][0]) == "pgp_translation"
    assert rows[0]["edition"]["language"] == "English"
    # "All" finds it too; "Scholarly" and "Automatic only" do not.
    assert _members(_search(world["translations"], typed, sources="all")) == {P21: ["ED:pgp:11:" + MS2]}
    assert _search(world["translations"], typed, sources="editions") == []
    assert _search(world["translations"], typed, sources="automatic") == []


@pytest.mark.parametrize("typed", ["dowry", "Dowry", "DOWRY"])
def test_responsa_finds_english_in_any_case(world, typed):
    """Responsa's own lookups (patterns, not the field's analyzer) are lower-cased too."""
    rows = _search(world["translations"], typed, sources="translations", responsa_options=R)
    assert _members(rows) == {P21: ["ED:pgp:11:" + MS2]}, typed


@pytest.mark.parametrize("position,typed,mode", [
    ("start", "the", "literal"), ("start", "THE dowry", "literal"), ("end", "Widow", "literal"),
    ("line_start", "the", "literal"), ("line_end", "WIDOW", "literal"),
    ("line_start", "L1:the", "literal"), ("line_start", "L1:THE", "literal"),
    ("line_end", "L1:Widow", "literal"), ("start", "The", "literal"),
    ("start", "the", "responsa"), ("end", "WIDOW", "responsa"), ("line_start", "tHe", "responsa"),
    ("end", "widow", "fuzzy"), ("line_end", "Widow", "fuzzy"),
])
def test_a_position_search_finds_english_in_any_case(world, position, typed, mode):
    """Start, end and line searches read the head, tail and line fields: lower-cased as the
    folded content is, so a translation opening "The Dowry" is found by "the" there too."""
    kw = {"responsa_options": R, "mode": "literal"} if mode == "responsa" else {"mode": mode}
    rows = _search(world["translations"], typed, sources="translations", text_position=position, **kw)
    assert _members(rows) == {P21: ["ED:pgp:11:" + MS2]}, (position, typed, mode)


@pytest.fixture(scope="module")
def builder3(tmp_path_factory):
    """A generation the earlier builder (3) made: content_search lower-cased, the head, tail
    and line fields in the text's case, builder_version 3 in its meta."""
    import shared.editions_indexer as ei
    base = tmp_path_factory.mktemp("translations-builder3")
    root = build(base / "main", MAIN)
    fgp, pgp = _sidecars(str(base))
    bm = os.path.join(root, "browse_map.pkl")
    gen = str(base / "Editions-b3")
    keep_case = ei.position_fields

    def position_fields_in_their_case(text, analyzer, fold, head_words=10):
        return keep_case(text, analyzer, ei.search_fold, head_words)

    with patch.object(ei, "BUILDER_VERSION", 3), patch.object(ei, "position_fields", position_fields_in_their_case):
        build_generation(gen, fgp_db=fgp, pgp_db=pgp, browse_map_path=bm, folio_images_for=lambda s: [],
                         documents=EDITIONS + TRANSLATIONS, progress=lambda m: None)
    browse = patch.object(Config, "BROWSE_MAP", bm)
    browse.start()
    SearchEngine._shared_browse_map = None
    eng = make_engine(root)
    assert eng.attach_editions(gen)
    try:
        yield eng
    finally:
        eng.close_index()
        SearchEngine._shared_browse_map = None
        browse.stop()


@pytest.mark.parametrize("typed,kw", [("The", {}), ("The", {"responsa_options": R}), ("L1:The", {})])
def test_a_builder_3_generation_keeps_the_typed_case_in_its_position_fields(builder3, typed, kw):
    """Builder 4 lower-cases the position fields; a generation from builder 3 keeps the text's
    case there, so its position lookups keep the typed case: "The" still opens a line there."""
    rows = _search(builder3, typed, sources="translations", text_position="line_start", **kw)
    assert _members(rows) == {P21: ["ED:pgp:11:" + MS2]}, (typed, kw)


@pytest.mark.parametrize("position,typed", [("start", "dowry"), ("end", "the"), ("line_end", "Dowry")])
def test_a_position_search_still_keeps_its_position(world, position, typed):
    assert _search(world["translations"], typed, sources="translations", text_position=position) == []


@pytest.mark.parametrize("typed", ["fustat", "Fustat", "FUSTAT"])
def test_a_bracketed_english_word_in_any_case(world, typed):
    rows = _search(world["translations"], typed, sources="translations")
    assert _members(rows) == {P21: ["ED:pgp:12:" + MS2]}, typed


def test_an_unplaced_translation_is_a_result_of_its_own(world):
    rows = _search(world["translations"], "peace", sources="translations")
    assert [r["uid"] for r in rows] == ["ED:fgp:3"]
    assert rows[0]["page_identified"] is False


def test_line_break_reads_the_choice(world):
    rows = _search(world["translations"], "אדוני | ואחר", sources="translations", responsa_options=R)
    assert _members(rows) == {P11: ["ED:fgp:5"]}
    assert _search(world["translations"], "אדוני | ואחר", sources="editions", responsa_options=R) == []


def test_translations_asked_for_where_the_index_has_none(world):
    eng = world["editions"]
    consume_editions_unavailable()
    assert _search(eng, "שלום עליכם", sources="translations") == []
    assert consume_editions_unavailable() is True
    rows = _search(eng, "שלום עליכם", sources="editions_translations")
    assert _members(rows) == {P11: ["ED:fgp:1"]}          # the editions, said as partial
    assert consume_editions_unavailable() is True
    _search(world["translations"], "שלום עליכם", sources="editions_translations")
    assert consume_editions_unavailable() is False


def test_the_parallel_editions_leg_reads_what_it_is_asked(world):
    eng = world["translations"]
    leg = eng.execute_search_leg("שלום עליכם", "literal", 0, "editions", corpus_scope="genizah")
    assert {r["edition"]["uid"] for r in leg["rows"]} == {"ED:fgp:1"}     # None: the editions
    leg = eng.execute_search_leg("שלום עליכם", "literal", 0, "editions", corpus_scope="genizah",
                                 relations=("translation",))
    assert {r["edition"]["uid"] for r in leg["rows"]} == {"ED:fgp:5"}
    with pytest.raises(ValueError):
        world["editions"].execute_search_leg("שלום עליכם", "literal", 0, "editions", corpus_scope="genizah",
                                             relations=("translation",))
    # "All"'s leg on an index without translations: the editions alone, no refusal.
    leg = world["editions"].execute_search_leg("שלום עליכם", "literal", 0, "editions", corpus_scope="genizah",
                                               relations=("edition", "translation"))
    assert {r["edition"]["uid"] for r in leg["rows"]} == {"ED:fgp:1"}


def test_the_website_sends_all_s_editions_leg_the_translations():
    from web.research_jobs import _leg_arguments
    args = {"query_str": "x", "mode": "literal", "gap": 0, "sources": "all", "max_rows": None}
    assert _leg_arguments(args, "editions")["relations"] == ["edition", "translation"]
    assert "relations" not in _leg_arguments(args, "main")
    assert "sources" not in _leg_arguments(args, "editions")


def test_an_english_query_is_asked_where_to_look_only_when_both_can_answer():
    from shared.search_box_input import asks_where_to_search_english as asks
    both = dict(text_mode=True, translations_ready=True, catalog_ready=True)
    assert asks("dowry", sources="all", **both)
    assert asks("Fusṭāṭ silk", sources="automatic", **both)
    assert asks("widow", sources="editions", **both)
    assert not asks("נדוניה", sources="all", **both)                    # Hebrew
    for shelfmark in ("T-S 12.123", "Halper 331", "MS Heb c 57"):      # a shelfmark, not words
        assert not asks(shelfmark, sources="all", **both), shelfmark
    assert not asks("dowry נדוניה", sources="all", **both)              # mixed: not English
    for sources in ("editions_translations", "translations"):           # already reads them
        assert not asks("dowry", sources=sources, **both)
    assert not asks("dowry", sources="all", **dict(both, text_mode=False))
    assert not asks("dowry", sources="all", **dict(both, translations_ready=False))
    assert not asks("dowry", sources="all", **dict(both, catalog_ready=False))


def test_a_folded_result_is_led_by_its_transcription():
    """Two hits of one manuscript whose page was not identified are one result; when the
    translation's ranks first, the edition's still leads it (its snippet is the text)."""
    from shared.editions_search import group_results

    def unplaced(eid, relation):
        uid = f"ED:fgp:{eid}"
        return {"uid": uid, "group_key": uid, "snippet": f"text {eid}",
                "display": {"id": MS1, "shelfmark": "T-S 1", "source": "FGP"},
                "edition": {"kind": "fgp", "uid": uid, "version": f"fgp:{eid}", "sys_id": MS1,
                            "relation": relation}}
    rows = group_results([], [unplaced(5, "translation"), unplaced(1, "edition")])
    assert len(rows) == 1
    assert rows[0]["edition"]["uid"] == "ED:fgp:1" and rows[0]["snippet"] == "text 1"
    assert {m["edition"]["uid"] for m in rows[0]["members"]} == {"ED:fgp:1", "ED:fgp:5"}


def test_a_translation_is_no_scholarly_transcription_for_the_filter():
    from shared.transcription_service import _found_in_shown_edition
    translation = {"edition": {"kind": "pgp", "relation": "translation"}, "members": []}
    edition = {"edition": {"kind": "pgp", "relation": "edition"}, "members": []}
    old_record = {"edition": {"kind": "pgp"}, "members": []}          # before the field
    assert not _found_in_shown_edition(translation, include_fgp=True)
    assert _found_in_shown_edition(edition, include_fgp=True)
    assert _found_in_shown_edition(old_record, include_fgp=True)


# --- the "Matched in" filter (the owner, 2026-11-29) -----------------------------------------

def test_matched_in_reads_every_member_of_a_result(world):
    from shared.editions_search import matched_in, matched_kinds, offers_matched_in
    rows = _search(world["translations"], "שלום עליכם", sources="all")
    page = next(r for r in rows if r["uid"] == P11)
    assert matched_kinds(page) == {"automatic", "scholarly", "translation"}
    assert all(matched_in(page, k) for k in ("automatic", "scholarly", "translation", "all", None))
    only_translation = _search(world["translations"], "dowry", sources="all")
    assert matched_kinds(only_translation[0]) == {"translation"}
    assert not matched_in(only_translation[0], "scholarly") and not matched_in(only_translation[0], "automatic")
    assert offers_matched_in(rows)
    # A search without editions: its rows are the automatic transcription's (or My Library's).
    plain = _search(world["translations"], "שלום עליכם", sources="automatic")
    assert not offers_matched_in(plain)
    assert matched_kinds(plain[0]) == {"automatic"}
    assert matched_kinds({"display": {"source": "LOCAL"}}) == {"local"}
    assert not matched_in({"display": {"source": "LOCAL"}}, "automatic")
