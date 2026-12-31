# -*- coding: utf-8 -*-
"""A manuscript the catalogue has twice (shared/same_manuscript.csv): which records are listed
(scripts/build_same_manuscript.py), and that the one without pages shows the other's."""
import csv
import logging
from pathlib import Path

import pytest

from scripts import build_same_manuscript as builder
from shared import fgp_service, same_manuscript as listing

ROOT = Path(__file__).resolve().parents[1]
RNL, CUL = "The National Library of Russia", "Cambridge University Library"


def both(library, *numbers):
    return [n for number in numbers for n in (number, f"{library} {number}")]


def rows(records, pages, **kw):
    return builder.build_rows(records, set(pages), **kw)


# ---------------------------------------------------------------- which records are listed

def test_one_number_of_one_library_is_one_manuscript():
    records = [("1", "RNL", ["Yevr.-Arab. I 514"]), ("2", "RNL", both(RNL, "Ms. EVR ARAB I 514")),
               ("3", "CUL", ["T-S Loan Collection 77"]),
               ("4", "CUL", both(CUL, "Ms. T-S Loan Collection 77", "Ms. T-S Misc. 35.77"))]
    assert rows(records, ["2", "4"]) == [("1", "2", "number"), ("3", "4", "number")]


@pytest.mark.parametrize("records, pages", [
    # a part's number is not the whole's
    ([("1", "RNL", ["Yevr. II A 750/1"]), ("2", "RNL", both(RNL, "Ms. EVR II A 750"))], "2"),
    # its parts have pages of their own: it is all of them
    ([("1", "RNL", ["Yevr.-Arab. II 1162"]), ("2", "RNL", both(RNL, "Ms. EVR ARAB II 1162.")),
      ("3", "RNL", both(RNL, "Ms. EVR ARAB II 1162.1"))], "23"),
    # two records have pages under it, or two are without
    ([("1", "RNL", ["Yevr. I 5"]), ("2", "RNL", both(RNL, "Ms. EVR I 5")), ("3", "RNL", both(RNL, "Ms. EVR I 5"))], "23"),
    ([("1", "RNL", ["Yevr. I 5"]), ("3", "RNL", ["Yevr. I 5"]), ("2", "RNL", both(RNL, "Ms. EVR I 5"))], "2"),
    # another owner's number, another library's
    ([("1", "RNL", ["Ms. 5"]), ("2", "RNL", ["Ms. 5", "Gaster, Moses Collection Ms. 5"])], "2"),
    ([("1", "CUL", ["Ms. 5"]), ("2", "RNL", both(RNL, "Ms. 5"))], "2"),
    # numbers given again, and Budapest's
    ([("1", "CUL", ["Or.1080 8.17"]), ("2", "CUL", both(CUL, "Ms. Or. 1080 8.17", "Ms. Or. 1080 A 3.20"))], "2"),
    ([("1", "HAS", ["89"]), ("2", "HAS", both("Library of the Hungarian Academy of Sciences", "Ms. 89"))], "2"),
    # nothing to join: both have pages
    ([("1", "RNL", ["Yevr. I 5"]), ("2", "RNL", both(RNL, "Ms. EVR I 5"))], "12"),
])
def test_a_number_that_does_not_say_so_joins_nothing(records, pages):
    assert rows(records, pages) == []


def test_records_the_catalogue_describes_as_two_things_are_not_joined():
    records = [("1", "RNL", ["Yevr. I 5"]), ("2", "RNL", both(RNL, "Ms. EVR I 5"))]
    assert rows(records, "2") and not rows(records, "2", contradict=lambda a, b: True)


# ---------------------------------------------------------------- the list

@pytest.fixture(scope="module")
def listed():
    with open(ROOT / "shared" / "same_manuscript.csv", encoding="utf-8", newline="") as f:
        return list(csv.reader(f))


def test_the_list_joins_records_of_one_library_and_each_once(listed):
    with open(ROOT / "libraries.csv", encoding="utf-8", newline="") as f:
        library = {row[0]: row[3] for row in csv.reader(f) if len(row) > 3}
    assert listed[0] == listing.HEADER and len(listed) > 900
    ids = [sys_id for row in listed[1:] for sys_id in row[:2]]
    assert len(ids) == len(set(ids))
    assert [r for r in listed[1:] if library[r[0]] != library[r[1]]] == []


def test_the_reported_manuscript_is_listed():
    assert listing.also("990053865470205171") == "990000639330205171"
    assert listing.also("990000639330205171") == "990053865470205171"
    assert listing.also("990001430970205171") == "" == listing.also(None)       # II A 157/2


@pytest.mark.parametrize("content", [None, b"", b"a,b\n1,2\n", b"sys_id,pages_sys_id,by\n1\n", b"\xff\xfe\x00"])
def test_without_the_list_nothing_is_joined(content, tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(listing, "_FILE", tmp_path / "same_manuscript.csv")
    if content is not None:
        (tmp_path / "same_manuscript.csv").write_bytes(content)
    listing.listed.cache_clear()
    try:
        with caplog.at_level(logging.WARNING):
            assert listing.listed() == {}
        assert "same_manuscript.csv" in caplog.text
    finally:
        listing.listed.cache_clear()


# ---------------------------------------------------------------- what it does

@pytest.fixture
def one_pair(monkeypatch):
    monkeypatch.setattr(listing, "listed", lambda: {"99A": "99B"})
    monkeypatch.setattr(listing, "_without_pages", lambda: {"99B": "99A"})
    monkeypatch.setattr(listing, "_joined", None)


def test_the_record_without_pages_gets_the_others_after_all_the_rest(one_pair):
    pages, base = [{"uid": "u1"}], {}
    base["99B"] = pages
    base["99C"] = [{"uid": "u2"}]
    joined = listing.joined(base)
    assert joined["99A"] is pages and list(joined) == ["99B", "99C", "99A"]
    assert "99A" not in base and listing.joined(base) is joined


def test_a_record_with_its_own_pages_keeps_them(one_pair):
    base = {"99A": ["own"], "99B": ["other"]}
    assert listing.joined(base) is base


def test_browse_opens_the_record_without_pages_on_the_others(one_pair, monkeypatch):
    from shared.search_engine import SearchEngine
    engine = SearchEngine.__new__(SearchEngine)
    page = {"uid": "IE1_P000001_FL7", "p_num": 1, "full_header": "99B_IE1_P000001_FL7", "ie_id": "IE1"}
    monkeypatch.setattr(SearchEngine, "base_browse_map", lambda self: {"99B": [page]})
    monkeypatch.setattr("shared.search_engine._page_text", lambda self, uid: {"text": "טקסט"})
    found = engine.get_browse_page("99A")
    assert (found["sys_id"], found["uid"], found["total_pages"]) == ("99A", page["uid"], 1)
    engine._fl_id_index = None
    assert engine.get_browse_page_by_fl("FL7")["sys_id"] == "99B", "an image is its own record's"


def test_fgps_texts_of_one_record_are_the_others_too(one_pair, monkeypatch):
    monkeypatch.setattr(fgp_service, "_fgp_enabled", lambda: True)
    service = fgp_service.FgpService.__new__(fgp_service.FgpService)
    monkeypatch.setattr(service, "chooser_sources", lambda sys_id, strict=False: [
        {"doc_relation": "Digital Edition", "language": None, "content": sys_id}], raising=False)
    assert [s["content"] for s in service.get_fgp_sources_for_fragment("99B")] == ["99B", "99A"]
    assert [s["content"] for s in service.get_fgp_sources_for_fragment("99C")] == ["99C"]
    assert fgp_service._of_either_record(["99B", "99C"], {"99A"}) == {"99B"}
    assert fgp_service._of_either_record(None, {"99A"}) == {"99A", "99B"}


def test_nlis_images_are_asked_for_by_the_record_with_the_pages(one_pair, monkeypatch):
    from shared.metadata_manager import MetadataManager
    manager = MetadataManager.__new__(MetadataManager)
    asked = []

    def known(self, key, now):
        asked.append(key)
        return {"canvas_map": {"FL7": "1r"}, "physical_desc": "", "attribution": ""}
    monkeypatch.setattr(MetadataManager, "_manifest_memory_get", known)
    monkeypatch.setattr(manager, "nli_cache", {}, raising=False)
    assert manager.fetch_iiif_manifest("99A")["canvas_map"] == {"FL7": "1r"}
    assert len(manager.nli_images_of("99A")) == 1
    assert manager.fetch_iiif_manifest("99C") and asked == [("99B", 1), ("99B", 1), ("99C", 1)]


def test_the_websites_image_list_is_the_other_records_too(one_pair):
    """The route's own list (web/api.py): both of its lookups go by the record with the pages."""
    source = (ROOT / "web" / "api.py").read_text(encoding="utf-8")
    for name in ("_fl_ids_complete", "fetch_fl_ids_from_nli"):
        body = source.split(f"def {name}(system_id")[1].split("\n    def ")[0]
        assert "system_id = same_manuscript.with_pages(system_id)" in body.split("cache_key =")[0], name


@pytest.mark.parametrize("former, now", [
    ("arch. O.d.8/23", "MS heb. d.32/23"), ("MS heb. e.56/33", "MS heb. e.82/6"),
    ("MS heb. e.56/39", "MS heb. e.82/12"), ("MS heb. e.56/32", "MS heb. e.56/32"),
    ("MS heb. e.56/40", "MS heb. e.56/40"), ("T-S 8.1", "T-S 8.1"), ("", "")])
def test_a_former_bodleian_number_is_read_as_the_one_in_use(former, now):
    from shared.codicological import current_oxford_shelfmark
    assert current_oxford_shelfmark(former) == now


def test_every_bodleian_pair_of_the_list_has_one_leafs_images():
    """The Bodleian's images go by volume and leaf: both records of a pair name the same ones, in the same part,
    and the part does not list the leaf twice."""
    from shared.codicological import CodicologicalManager, _oxford_volume_and_folio
    from desktop.browse_bars import leaf_place
    from web.services import get_oxford_direct_image_url
    with open(ROOT / "libraries.csv", encoding="utf-8", newline="") as f:
        rows = {row[0]: row for row in csv.reader(f) if len(row) > 3 and row[3] == "Oxford"}
    bank = {sid: {"shelfmark": row[2].split("|")[0].strip(), "oxford_part_id": row[1].strip()}
            for sid, row in rows.items()}
    pairs = {sid: whole for sid, whole in listing.listed().items() if sid in rows}
    codico = CodicologicalManager()
    codico.load(bank)
    assert len(pairs) > 100
    for sid, whole in pairs.items():
        one, other = bank[sid]["shelfmark"], bank[whole]["shelfmark"]
        assert _oxford_volume_and_folio(one) == _oxford_volume_and_folio(other) != ("", ""), one
        assert get_oxford_direct_image_url(one, 1) == get_oxford_direct_image_url(other, 1) != "", one
        part = codico.get_part_for_folio(sid)
        assert part and part == codico.get_part_for_folio(whole), one
        assert leaf_place(codico.get_folios_for_part(part), sid, -1) == codico.get_folios_for_part(part).index(whole)
        assert whole in codico.get_folios_for_part(part) and sid not in codico.get_folios_for_part(part), one


def test_the_photographs_of_a_page_are_those_of_the_record_with_the_pages(one_pair, monkeypatch):
    """The Bodleian's links and a page's leaf go by them; the record's own where the other has none."""
    from shared.nli_crossref_service import NliCrossrefService
    service = NliCrossrefService.__new__(NliCrossrefService)
    held = {"99B": ["n_L1F0B0S1", "n_L1F0B0S2"], "99A": ["n_L9F0B0S1"]}
    monkeypatch.setattr(service, "get_images", lambda sid, *, strict=False: [
        {"image_name": name} for name in held.get(sid, [])], raising=False)
    assert [i["image_name"] for i in service.get_folio_images("99A")] == held["99B"]
    held["99B"] = []
    assert [i["image_name"] for i in service.get_folio_images("99A")] == held["99A"]


def test_an_edition_joined_from_the_other_record_opens_on_the_results_page(one_pair):
    from types import SimpleNamespace
    from web.pages.search_editions import browse_url
    manager = SimpleNamespace(parse_full_id_components=lambda header: {"p_num": 8, "ie_id": "IE1", "fl_id": "7"})
    member = {"display": {"id": "99A"}, "edition": {"version": "fgp:1", "span": [3, 9]}, "page_identified": False}
    result = {"display": {"id": "99B"}, "raw_header": "h", "edition": None}
    opened = browse_url(member, manager, result)
    assert "sys_id=99B" in opened and "page=8" in opened and "version=fgp%3A1" in opened and "span=3-9" in opened
    assert "sys_id=99A" in browse_url(member, manager) and "page=" not in browse_url(member, manager)
    elsewhere = {**result, "display": {"id": "99C"}}
    assert "sys_id=99A" in browse_url(member, manager, elsewhere)


def test_a_manuscript_left_out_by_one_record_is_left_out_by_both(one_pair):
    """A Parallels Search from 157/1 must not find 157, and a shelfmark picked to exclude takes both with it."""
    from shared.exclusion_service import ExclusionSource, compute_excluded_ids
    assert listing.both_records(["99A", "99C"]) == {"99A", "99B", "99C"} == listing.both_records(["99B", "99C"])
    assert compute_excluded_ids([ExclusionSource("shelf", "shelf", "1", {"99A"})]) == {"99A", "99B"}
    source = (ROOT / "web" / "pages" / "parallels.py").read_text(encoding="utf-8")
    # The one place left adds to the exclusions; every place that hides asks both_records.
    assert source.count("in p_state.excluded_manuscript_ids") == source.count("sid not in p_state.excluded_manuscript_ids") == 1


def test_volumes_and_word_places_are_the_record_with_pages(one_pair, monkeypatch):
    import genizah_core
    from shared import search_serializer
    from shared.browse_map_utils import _load_ie_volume_map
    monkeypatch.setattr(_load_ie_volume_map, "_cache", {"99B": {"volumes": [
        {"ie_id": "IE1", "suffix": 1, "page_count": 5}, {"ie_id": "IE2", "suffix": 2, "page_count": 5}]}}, raising=False)
    assert genizah_core.resolve_volume_suffix("99A", "IE2") == 2
    assert search_serializer._volume_of("99A", "IE9") == (1, 0, False)

    from shared.word_positions_service import WordPositionsService
    asked = []

    class Rows:
        def execute(self, _sql, params):
            asked.append(params[0])
            return self

        def fetchall(self):
            return [(7,)]

    service = WordPositionsService.__new__(WordPositionsService)
    service._conn = Rows()
    assert service._page("99A", "IE2", 1) == 7 and asked == ["99B"]


def test_an_edition_of_the_other_record_is_found_from_the_record_with_pages(one_pair):
    from shared.search_engine import SearchEngine
    engine = SearchEngine.__new__(SearchEngine)
    engine._edition_leaf = True
    engine._browse_map_cache = {"99A": [{"uid": "e", "source": "FGP", "edition_id": "5"}]}
    from shared.editions_search import INDEX_SOURCE_KINDS
    engine._browse_map_cache["99A"][0]["source"] = next(k for k, v in INDEX_SOURCE_KINDS.items() if v == "fgp")
    assert engine.edition_entry("99B", "fgp:5")["uid"] == "e" == engine.edition_entry("99A", "fgp:5")["uid"]
    assert engine.edition_entry("99C", "fgp:5") is None


def test_a_search_within_one_record_is_within_both(one_pair):
    from shared.refinement import compute_effective_restrict
    assert compute_effective_restrict({"99B", "99C"}, {"99A"}) == {"99A", "99B"}
    assert compute_effective_restrict({"99C"}, {"99A"}) == set()


def test_corrections_and_comments_of_both_records(one_pair):
    class Query:
        def eq(self, *a):
            return ("eq", *a)

        def in_(self, *a):
            return ("in", *a)

    assert listing.of_manuscript(Query(), "99A") == ("in", "sys_id", ["99A", "99B"])
    assert listing.of_manuscript(Query(), "99C") == ("eq", "sys_id", "99C")


def test_a_text_both_records_have_is_offered_once(one_pair, monkeypatch):
    def source(n, content):
        return {"id": n, "uid": f"fgp:{n}", "source": fgp_service.SOURCE_FGP, "is_fgp": True, "content": content,
                "doc_relation": "Digital Edition", "language": None, "folio_label": ""}

    service = fgp_service.FgpService.__new__(fgp_service.FgpService)
    texts = {"99A": [source(1, "same"), source(3, "another")], "99B": [source(2, "same ")]}
    monkeypatch.setattr(fgp_service, "_fgp_enabled", lambda: True)
    monkeypatch.setattr(service, "chooser_sources", lambda sys_id, strict=False: [dict(s) for s in texts[sys_id]],
                        raising=False)
    every = service.get_fgp_sources_for_fragment("99B")
    assert [s["id"] for s in fgp_service.filter_sources_for_page(every, 1)] == [2, 3]
    assert [s["id"] for s in every] == [2, 1, 3]        # a search hit in 1 still finds it


def test_the_next_manuscript_is_the_one_after_the_record_with_pages(one_pair):
    from shared.search_engine import SearchEngine
    engine = SearchEngine.__new__(SearchEngine)

    def page(uid):
        return [{"uid": uid, "p_num": 1, "full_header": "", "source": ""}]

    base = {"99B": page("b"), "99C": page("c"), "99D": page("d")}
    engine._load_browse_map = lambda: listing.joined(base)
    engine._ordered_sys_ids = [s for s in listing.joined(base) if not listing.is_second_record(s)]
    assert engine._ordered_sys_ids == ["99B", "99C", "99D"]
    assert engine.get_adjacent_sys_id_by_file_order("99A", 1) == "99C" == engine.get_adjacent_sys_id_by_file_order("99B", 1)
    assert engine.get_adjacent_sys_id_by_file_order("99D", 1) is None


def test_a_pgp_edition_of_one_record_counts_for_both(one_pair, tmp_path):
    import sqlite3
    from shared.document_service import PgpService
    db = tmp_path / "pgp.db"
    con = sqlite3.connect(db)
    con.executescript("""
        CREATE TABLE documents (pgpid INTEGER, has_transcription INTEGER, has_translation INTEGER);
        CREATE TABLE document_fragments (document_id INTEGER, sys_id TEXT, page_info TEXT);
        CREATE TABLE document_sources (pgpid INTEGER, doc_relation TEXT);
        INSERT INTO documents VALUES (1, 1, 0), (2, 1, 0);
        INSERT INTO document_fragments VALUES (1, '99B', NULL), (2, '99C', NULL);
        INSERT INTO document_sources VALUES (1, 'Digital Edition'), (2, 'Digital Edition');
    """)
    con.commit()
    con.close()
    service = PgpService(str(db))
    try:
        assert service.get_sys_ids_with_editions() == {"99A", "99B", "99C"}
        for ask in (service.get_sys_ids_with_editions, service.get_sys_ids_with_pgp_text):
            assert ask(["99A", "99D"]) == {"99A"} and ask(["99B"]) == {"99B"} and ask(["99C"]) == {"99C"}
    finally:
        service.close()
