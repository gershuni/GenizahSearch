# -*- coding: utf-8 -*-
"""Which call number a record is shown by (shared/shown_shelfmark.py), and what goes by it: the catalogue
loader, the shelfmark search and lookup (which still find a record by the number it was shown by before),
the desktop's maps and completer, and the data files built before the change (the shelf tree, the computed
identifications).

The rows are the catalogue's own (libraries.csv, 2026-12-30).
"""
from __future__ import annotations

import csv
from types import SimpleNamespace

import pytest

from shared import shown_shelfmark as rule
from shared.browse_map_utils import normalize_shelfmark
from shared.shown_shelfmark import (former_of, items_as_shown, joins_as_shown, shelfmark_map, shown_names, shown_now,
                                    shown_shelfmark)

SASSOON = "990000905200205171"
SASSOON_ROW = ["Ms. 222", "Ms. 9690", "Sassoon, David Solomon Ms. 222",
               "The Jewish Theological Seminary of America Ms. 9690"]
BL = "990053652630205171"
BL_ROW = ["Gaster, Moses Collection", "Gaster, Moses Collection Ms. 1638.2", "Ms. 1638.2", "Or. 10652.2",
          "The British Library Or. 10652.2"]


@pytest.mark.parametrize("code, numbers, shown", [
    # a former owner's number gives way to the library's
    ("JTS", SASSOON_ROW, "Ms. 9690"),
    ("BL", BL_ROW, "Or. 10652.2"),
    ("JTS", ["Adler, Elkan Nathan Ms. 2701.10", "Ms. 2701.10", "Ms. Lutzki 575, fol. 10",
             "The Jewish Theological Seminary of America Ms. Lutzki 575, fol. 10"], "Ms. Lutzki 575, fol. 10"),
    ("CUL", ["Ms. 225", "Or.2246", "Cambridge University Library Ms. Or.2246", "Sassoon, David Solomon Ms. 225"],
     "Or.2246"),
    ("RNL", ["Constantin von Tischendorf Collection Ms. 17", "Ms. 17", "Ms. EVR II B 10",
             "The National Library of Russia Ms. EVR II B 10"], "Ms. EVR II B 10"),
    # a library named otherwise than in LIBRARY_CODES
    ("AIU", ["Allony, Nehemia Ms. 113", "Library of the Alliance Israélite Universelle Ms. III C 12", "Ms. 113",
             "Ms. III C 12"], "Ms. III C 12"),
    # a collector whose collection is the library
    ("Sassoon", ["Elberg, Yehuda Ms. 13", "Ms. 13", "Ms. 572", "Sassoon, David Solomon Ms. 572"], "Ms. 572"),
    # the number without its series gets it
    ("JTS", ["Adler, Elkan Nathan Ms. 1251.32", "Ms. 1251.32", "Ms. ENA 1251.32",
             "The Jewish Theological Seminary of America Ms. ENA 1251.32"], "Ms. ENA 1251.32"),
    ("CUL", ["Cambridge University Library Ms. L-G Misc. 7", "L-G Misc.7", "Ms. L-G Misc. 7", "Ms. Misc. 7",
             "Westminster College Library Ms. Misc. 7"], "L-G Misc.7"),
    # a collection's name and an image file's are no shelfmark
    ("Manchester", ["Gaster Printed series 147", "Gaster, Moses Collection",
                    "Gaster, Moses Collection Printed series 147", "Ms. Gaster Printed series 147",
                    "The University of Manchester Library Ms. Gaster Printed series 147"], "Gaster Printed series 147"),
    ("NLI", ["Color.tif", "Ms. Heb. 5156=38", "The National Library of Israel Ms. Heb. 5156=38"], "Ms. Heb. 5156=38"),
    # the library's number only in its long form: that form, not an image file's name
    ("RNL", ["Box_k_f_186r_color.tif", "The National Library of Russia Box K.137"],
     "The National Library of Russia Box K.137"),
])
def test_the_holding_librarys_number_is_shown(code, numbers, shown):
    assert shown_shelfmark(code, numbers) == shown
    assert shown_shelfmark(code, list(reversed(numbers))) == shown      # the file's order says nothing


@pytest.mark.parametrize("code, numbers, shown", [
    ("CUL", ["Cambridge University Library Ms. T-S NS 329/0385", "Ms. T-S NS 329/0385", "T-S NS 329.385"],
     "T-S NS 329.385"),                                                  # nobody else's: the shortest
    ("Oxford", ["MS heb. e.41/42", "Ms. heb. e. 41.42",
                "The Bodleian Libraries, University of Oxford Ms. heb. e. 41.42"], "MS heb. e.41/42"),
    ("Manchester", ["Gaster, Moses Collection Ms. 7", "Ms. 7", "The University of Manchester Library Ms. 7"],
     "Ms. 7"),                                                           # both owners' number
    ("Combs", ["Combs, Gifford Ms. 11", "Ms. 11"], "Ms. 11"),            # the collector's own
    ("Allony", ["Allony, Nehemia Ms. 287", "Ms. 287", "Ms. Heb. 6964=28",
                "The National Library of Israel Ms. Heb. 6964=28"], "Ms. 287"),
    # another owner's, and the file does not say what the library's is
    ("BL", ["Gaster, Moses Collection Ms. 1358", "Ms. 1358", "Or. 10578S"], "Ms. 1358"),
    # the seminary in Budapest is not the one in New York
    ("JTS", ["Ms. K 13", "Ms. M 12", "The Jewish Theological Seminary - University of Jewish Studies Ms. K 13"],
     "Ms. K 13"),
    # no number, and two of the library's own: not chosen between
    ("HAS", ["Library of the Hungarian Academy of Sciences Ms. Kaufmann GEN 36",
             "Library of the Hungarian Academy of Sciences Ms. Kaufmann GEN 446", "Ms. Kaufmann GEN 36",
             "Ms. Kaufmann GEN 446", "Ms. XI"], "Ms. XI"),
    ("", ["Ms. 1", "Sassoon, David Solomon Ms. 1", "The British Library Or. 1"], "Ms. 1"),
    ("BL", ["Or. 5557A.1"], "Or. 5557A.1"),
    ("BL", [], ""), ("BL", None, ""), (None, ["Ms. 1"], "Ms. 1"),
])
def test_otherwise_the_shortest_stays(code, numbers, shown):
    assert shown_shelfmark(code, numbers) == shown


def test_among_the_librarys_own_numbers():
    jts, bl = "The Jewish Theological Seminary of America ", "The British Library "
    # the same leaf, not the shorter one
    assert shown_shelfmark("JTS", ["Adler, Elkan Nathan Ms. 160.18", "Ms. 160.18", "Ms. 9214 fol. 4.6",
                                   "Ms. 9214, fol. 18", jts + "Ms. 9214 fol. 4.6",
                                   jts + "Ms. 9214, fol. 18"]) == "Ms. 9214, fol. 18"
    # the part, not the whole that several records share
    assert shown_shelfmark("BL", ["Gaster, Moses Collection Ms. 1766", "Ms. 1766", "Or. 10126", "Or. 10126(3)",
                                  bl + "Or. 10126", bl + "Or. 10126(3)"]) == "Or. 10126(3)"
    # Or. 1012 is another number than Or. 10126, not the whole of it
    assert shown_shelfmark("BL", ["Gaster, Moses Collection Ms. 5", "Ms. 5", "Or. 10126", "Or. 1012",
                                  bl + "Or. 1012", bl + "Or. 10126"]) == "Or. 1012"
    # the number shown until now, with its series
    assert shown_shelfmark("JTS", ["Adler, Elkan Nathan Ms. 40.2", "Ms. 40.2", "Ms. 7126.2", "Ms. ENA 40.2",
                                   jts + "Ms. 7126.2", jts + "Ms. ENA 40.2"]) == "Ms. ENA 40.2"


# ---------------------------------------------------------------- the catalogue

HUC, CUL = "990000000010205171", "990000000020205171"
ROWS = [(SASSOON, "JTS", SASSOON_ROW), (BL, "BL", BL_ROW),
        (HUC, "HUC", ["Ms. 1638.2"]),                                    # another record's number now
        (CUL, "CUL", ["Cambridge University Library Ms. T-S 12.1", "T-S 12.1"])]


@pytest.fixture()
def loaded(tmp_path, monkeypatch):
    from shared import shelfmark_bridge as bridge
    from shared.config import Config
    from shared.metadata_manager import MetadataManager

    path = tmp_path / "libraries.csv"
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["system_number", "oxford_part_id", "call_numbers", "library_code", "", "", "", "titles"])
        for sid, code, calls in ROWS:
            w.writerow([sid, "", " | ".join(calls), code, "", "", "", "A title"])
    monkeypatch.setattr(Config, "LIBRARIES_CSV", str(path))
    monkeypatch.setattr(bridge, "lookup_cudl", lambda text: None)
    monkeypatch.setattr(rule, "_renamed", {})
    monkeypatch.setattr(rule, "_one_records", {})
    mm = MetadataManager()
    mm.nli_cache = type(mm.nli_cache)()            # this machine's NLI cache plays no part
    mm._load_csv_bank(build_alias=False)
    return mm


def test_the_loader_keeps_the_number_shown_before(loaded):
    bank = loaded.csv_bank
    assert (bank[SASSOON]["shelfmark"], bank[SASSOON]["former_shelfmark"]) == ("Ms. 9690", "Ms. 222")
    assert (bank[BL]["shelfmark"], bank[BL]["former_shelfmark"]) == ("Or. 10652.2", "Ms. 1638.2")
    assert "former_shelfmark" not in bank["990000000020205171"]
    assert loaded.get_meta_for_id(SASSOON)[0] == "Ms. 9690"
    assert list(shown_names(bank[SASSOON])) == ["Ms. 9690", "Ms. 222"]


def test_the_shelfmark_search_finds_both_numbers_with_the_index_and_without(loaded):
    for query in ("Ms. 222", "Ms. 9690"):
        assert loaded.search_by_meta(query, "shelfmark") == [SASSOON], query
    assert set(loaded.search_by_meta("Ms. 1638.2", "shelfmark")) == {BL, "990000000010205171"}
    from shared.metadata_manager import _shelfmark_query
    for query in ("222", "Or. 10652", "Ms. 1638.2", "9690", "Ms"):
        asked = _shelfmark_query(query, loaded._normalize_shelfmark)
        assert loaded._shelfmark_search_catalogue(asked) == loaded._shelfmark_scan_catalogue(asked), query


def test_an_address_with_either_number_opens_the_record(loaded):
    loaded._shelfmark_search_index_for(loaded.csv_bank)
    for query in ("Or. 10652.2", "Ms. 9690", "Ms. 222"):
        assert loaded.resolve_system_by_shelfmark(query)["sys_id"] in (BL, SASSOON), query
        assert loaded.has_shelfmark(query), query
    assert loaded.unique_shelfmark_sys_id("Or. 10652.2") == BL
    assert loaded.unique_shelfmark_sys_id("Ms. 1638.2") is None          # two records'


def test_a_number_of_two_records_one_of_them_before_is_left_to_the_lookup(loaded):
    """``Ms. 1638.2`` is the one's now and was the other's: a map of one record a shelfmark names neither, and
    the lookup then asked offers both."""
    more = [(HUC, "Ms. 1638.2"), ("990000000030205171", "Ms. 77"), (CUL, "Ms. 222"), (CUL, None)]
    named = shelfmark_map(loaded.csv_bank, normalize_shelfmark, more)
    assert normalize_shelfmark("Ms. 1638.2") not in named
    assert named[normalize_shelfmark("Ms. 222")] == named[normalize_shelfmark("Ms. 9690")] == SASSOON
    assert named[normalize_shelfmark("Ms. 77")] == "990000000030205171"
    found = loaded.resolve_system_by_shelfmark("Ms. 1638.2")
    assert not found["sys_id"] and {o["sys_id"] for o in found["options"]} == {HUC, BL}

    from shared.exclusion_service import build_shelf_map
    listed = build_shelf_map(loaded.csv_bank)
    assert normalize_shelfmark("Ms. 1638.2") not in listed
    assert listed[normalize_shelfmark("Ms. 222")] == SASSOON and listed[normalize_shelfmark("Or. 10652.2")] == BL

    # two present ones that only their signs tell apart, one of them by the change; and two that always were alike
    loaded.csv_bank.update({"990000000030205171": {"shelfmark": "Or.1065 2.2"}, "990000000040205171": {"shelfmark": "Ms. 5"},
                            "990000000050205171": {"shelfmark": "Ms. 5"}})
    for named in (shelfmark_map(loaded.csv_bank, normalize_shelfmark, [(BL, "Or. 10652.2")]), build_shelf_map(loaded.csv_bank)):
        assert normalize_shelfmark("Or. 10652.2") not in named
        assert named[normalize_shelfmark("Ms. 5")] == "990000000040205171"


def test_the_desktops_two_maps_leave_it_out_too(loaded):
    """Also where the image server's cache names one of the two."""
    app = pytest.importorskip("genizah_app")
    from desktop.dialogs_filter import ExcludeDialog
    loaded.nli_cache[HUC] = {"shelfmark": "Ms. 1638.2"}
    loaded.nli_cache["990000000030205171"] = {"shelfmark": "Ms. 77"}
    for cls in (app.GenizahGUI, ExcludeDialog):
        host = SimpleNamespace(_shelf_to_sys=None, meta_mgr=loaded, _normalize_shelfmark=normalize_shelfmark)
        cls._ensure_shelf_map(host)
        assert normalize_shelfmark("Ms. 1638.2") not in host._shelf_to_sys, cls
        assert host._shelf_to_sys[normalize_shelfmark("Ms. 77")] == "990000000030205171", cls
        assert host._shelf_to_sys[normalize_shelfmark("Ms. 222")] == SASSOON, cls


def test_the_desktops_completer_offers_both(loaded):
    pytest.importorskip("PyQt6")
    from desktop.startup_work import shelfmark_completer_rows
    texts = [text for text, _key, _part in shelfmark_completer_rows(loaded)]
    assert "Ms. 222" in texts and "Ms. 9690" in texts and "T-S 12.1" in texts


def test_the_website_resolves_a_join_saved_under_the_number_before(loaded, monkeypatch):
    from web.components import joins_panel
    monkeypatch.setattr(joins_panel, "state", SimpleNamespace(meta_mgr=loaded))
    assert joins_panel._resolve_shelfmark_to_sys_id("Ms. 222") == SASSOON
    assert joins_panel._resolve_shelfmark_to_sys_id("Ms. 9690") == SASSOON
    assert joins_panel._resolve_shelfmark_to_sys_id("Ms. 1638.2") is None        # which of the two is not known
    assert joins_panel._resolve_shelfmark_to_sys_id("Ms. 7") is None
    loaded.csv_bank.update({n: {"shelfmark": "Ms. 5"} for n in ("990000000040205171", "990000000050205171")})
    assert joins_panel._resolve_shelfmark_to_sys_id("Ms. 5") == "990000000040205171"     # always two: the first


# ---------------------------------------------------------------- data files built before the change

def test_a_name_built_into_a_data_file_gives_way_to_the_current_one(loaded):
    assert shown_now(SASSOON, "Ms. 222") == "Ms. 9690"
    assert shown_now(SASSOON, "Sassoon 222") == "Sassoon 222"           # what the file says otherwise stays
    assert shown_now("990000000020205171", "T-S 12.1") == "T-S 12.1"
    assert shown_now(SASSOON, None) is None and shown_now(SASSOON, "") == ""
    assert (former_of(SASSOON), former_of(CUL), former_of(None)) == ("Ms. 222", "", "")


def test_a_page_named_with_the_shelfmark_stays(loaded):
    for page in (" - Page 3", " - \u05e2\u05de\u05d5\u05d3 3", " - \u05d3\u05e3 12a"):
        assert shown_now(SASSOON, "Ms. 222" + page) == "Ms. 9690" + page
    assert shown_now(SASSOON, "Ms. 222 - my note") == "Ms. 222 - my note"


def test_without_the_record_only_a_number_that_was_one_records_alone(loaded):
    assert shown_now(None, "Ms. 222") == shown_now("", "222") == "Ms. 9690"
    assert shown_now(None, "Ms. 1638.2") == "Ms. 1638.2"                # the other library's now
    assert shown_now(None, "T-S 12.1") == "T-S 12.1"
    rule.set_renamed({SASSOON: ("Ms. 222", "Ms. 9690"), BL: ("Ms. 222", "Or. 1")}, ())
    assert shown_now(None, "Ms. 222") == "Ms. 222"                      # was two records'
    assert shown_now(BL, "Ms. 222") == "Or. 1"
    for shown in ("222", "Ms. 222", "MS 222"):                          # one is shown by it, however it writes its "Ms."
        rule.set_renamed({SASSOON: ("Ms. 222", "Ms. 9690")}, (shown,))
        assert shown_now(None, "Ms. 222") == "Ms. 222" and shown_now(None, "222") == "222", shown
    for shown in ("Ms. Ar. 276", "ms.  ar. 276", "AR.276"):             # nor its case and spaces: one is Gaster's
        rule.set_renamed({SASSOON: ("Ms. ar. 276", "Gaster ar. 276")}, (shown,))
        assert shown_now(None, "Ms. Ar. 276") == "Ms. Ar. 276", shown
    rule.set_renamed({SASSOON: ("Ms. ar. 276", "Gaster ar. 276")}, ("Ms. Ar. 2761",))
    assert shown_now(None, "Ms. Ar. 276") == "Gaster ar. 276"


def test_the_shelf_trees_leaf_names_the_current_one(loaded):
    from shared.shelfmark_tree_service import _leaf
    row = ("inv:1", "n", "lib:79", SASSOON, "Ms. 222", "", "Sassoon 222", "", None, "fist", 3, "Ms. 9690")
    leaf = _leaf(row)
    assert (leaf.shelfmark, leaf.label, leaf.as_selection()["shelfmark"]) == ("Ms. 9690", "Sassoon 222", "Ms. 9690")


def test_the_computed_identifications_name_the_current_one(loaded, monkeypatch):
    from web.components import discovery_panel, findings_rows
    from web.discovery_export_service import _row_values
    item = {"sys_id": SASSOON, "shelfmark_display": "Ms. 222", "library_code": "JTS"}
    assert _row_values(item, "en")["shelfmark"] == "Ms. 9690"

    said = []

    class _Element:
        def __getattr__(self, _name):
            return lambda *a, **k: self

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    def _says(text="", *_a, **_k):
        said.append(str(text))
        return _Element()

    ui = SimpleNamespace(label=_says, link=_says, row=lambda *a, **k: _Element())
    monkeypatch.setattr(findings_rows, "ui", ui)
    monkeypatch.setattr(discovery_panel, "ui", ui)
    findings_rows._render_shelfmark(item)
    assert "Ms. 9690" in said and "Ms. 222" not in said
    said.clear()
    discovery_panel._render_related_page_row({**item, "page_number": None}, "en")
    assert "Ms. 9690" in said and "Ms. 222" not in said
    said.clear()
    carrier = {"representative_sys_id": SASSOON, "shelfmark_display": "Ms. 222", "library_code": "JTS",
               "rendered_relation": "direct_witness"}
    discovery_panel._render_expansion_envelope({"status": "ok", "items": [carrier], "total": 1}, "en", {}, None)
    assert "Ms. 9690" in said and "Ms. 222" not in said


def test_a_list_and_a_community_post_saved_before_name_the_current_one(loaded):
    from shared.community import build
    from web.pages.lists import list_item_view
    view = list_item_view("1", {"sys_id": SASSOON, "shelfmark": "Ms. 222", "page": 3}, loaded)
    assert view["catalogue_shelfmark"] == "Ms. 9690" and view["shelfmark"].startswith("Ms. 9690")
    assert list_item_view("1", {"sys_id": SASSOON, "shelfmark": "my own name"}, loaded)["shelfmark"] == "my own name"

    row = {"id": 1, "user_id": "u", "type": "finding", "title": "t", "content": "c",
           "shelfmarks": [{"document_id": SASSOON, "shelfmark": "Ms. 222"}, {"shelfmark": "Ms. 222"}]}
    [post] = build({"discoveries": [row]}, {}, replies={}, shelfmark_of=lambda _sys_id: "").posts
    assert [p.shelfmark for p in post.places] == ["Ms. 9690", "Ms. 9690"]


# ---------------------------------------------------------------- joins and lists saved before the change

OLD_JOIN = {"id": 7, "fragment_a_sys_id": SASSOON, "fragment_a_shelfmark": "Ms. 222", "fragment_b_sys_id": BL,
            "fragment_b_shelfmark": "Ms. 1638.2", "join_type": "physical", "notes": "", "user_id": "u"}


def test_saved_joins_and_list_items_are_read_with_the_current_names(loaded):
    [row] = joins_as_shown([OLD_JOIN])
    assert (row["fragment_a_shelfmark"], row["fragment_b_shelfmark"], row["id"]) == ("Ms. 9690", "Or. 10652.2", 7)
    assert OLD_JOIN["fragment_a_shelfmark"] == "Ms. 222"                # a copy
    [row] = joins_as_shown([{**OLD_JOIN, "fragment_a_sys_id": None, "fragment_b_shelfmark": None}])
    assert (row["fragment_a_shelfmark"], row["fragment_b_shelfmark"]) == ("Ms. 9690", None)
    items = [{"sys_id": SASSOON, "shelfmark": "Ms. 222", "note": "n"}, {"sys_id": SASSOON, "shelfmark": None}, {"sys_id": CUL}]
    assert items_as_shown(items) == [{"sys_id": SASSOON, "shelfmark": "Ms. 9690", "note": "n"}, *items[1:]]
    assert items_as_shown(None) == []


class _Table:
    """A table of the community database that answers every query with the same rows."""

    def __init__(self, rows):
        self.rows = rows

    def __getattr__(self, _name):
        return lambda *_a, **_k: self

    def execute(self):
        return SimpleNamespace(data=self.rows, count=len(self.rows))


def test_the_website_reads_them_so(loaded, monkeypatch):
    from web import supabase_client as sc
    item = {"list_id": 1, "sys_id": SASSOON, "shelfmark": "Ms. 222"}
    client = SimpleNamespace(table=lambda name: _Table([OLD_JOIN] if name == "fragment_joins" else
                                                       [] if name == "profiles" else [item]))
    monkeypatch.setattr(sc, "get_public_read_client", lambda: client)
    [join] = sc.get_fragment_joins(fragment_sys_id=SASSOON)
    assert (join["fragment_a_shelfmark"], join["fragment_b_shelfmark"]) == ("Ms. 9690", "Or. 10652.2")
    for rows in (sc.get_list_items(1, client=client), sc.get_items_for_lists([1], client=client)[1],
                 sc.get_recent_items("u", client=client)):
        assert [row["shelfmark"] for row in rows] == ["Ms. 9690"]


def test_the_websites_joins_name_a_fragment_once_and_the_puzzle_opens_it(loaded, monkeypatch):
    """A join saved before the change, one after it and a puzzle's members are of the same two manuscripts."""
    from web.components import joins_panel
    monkeypatch.setattr(joins_panel, "state", SimpleNamespace(meta_mgr=loaded))
    after = {**OLD_JOIN, "id": 8, "fragment_a_shelfmark": "Ms. 9690", "fragment_b_shelfmark": "Or. 10652.2"}
    rows = [OLD_JOIN, after]
    monkeypatch.setattr(joins_panel, "get_fragment_joins", lambda **_k: joins_as_shown(rows))
    pgp = [{"sys_id": SASSOON, "shelfmark": "Ms. 222"}, {"sys_id": BL, "shelfmark": "Ms. 1638.2"}]
    monkeypatch.setattr("shared.document_service.get_document_for_fragment", lambda _sys_id: {"pgpid": 1})
    monkeypatch.setattr("shared.document_service.get_fragments_for_document", lambda _pgpid: pgp)
    monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda *_a, **_k: SimpleNamespace(is_available=lambda: False))
    puzzle = [{"id": 5, "join_id": 5, "is_published": True, "title": "", "shelfmarks": ["Ms. 222", "T-S 12.1"]}]
    monkeypatch.setattr(joins_panel, "get_client", lambda: SimpleNamespace(table=lambda _name: _Table(puzzle)))
    monkeypatch.setattr(joins_panel, "WEB_PUZZLE_ENABLED", True)

    def fragments():
        joins_panel._joins_cache.clear()
        found = joins_panel._fetch_connected_fragments_uncached(shelfmark="Ms. 9690", document_id=SASSOON, confirmed_only=True)
        joins_panel._joins_cache.clear()
        assert {d["shelfmark"]: d["document_id"] for d in found["fragment_details"]}["Or. 10652.2"] == BL
        return sorted(found["fragments"])
    assert fragments() == ["Ms. 9690", "Or. 10652.2", "T-S 12.1"]
    rows.clear()                                                        # Princeton's and the puzzle's alone
    assert fragments() == ["Ms. 9690", "Or. 10652.2", "T-S 12.1"]
    assert joins_panel._plain_letters("Ms. Or. 10652.2") == joins_panel._plain_letters("Or.10652.2") == "or106522"


def test_the_desktops_client_reads_them_so(loaded, monkeypatch):
    from desktop.supabase_corrections_client import SupabaseCorrectionsClient
    client = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
    monkeypatch.setattr(client, "_get_client", lambda: SimpleNamespace(table=lambda _name: _Table([OLD_JOIN])), raising=False)
    monkeypatch.setattr(client, "_resolve_join_authors", lambda joins: joins, raising=False)
    for found in (client.get_connected_fragments_by_id(SASSOON), client.get_connected_fragments("Ms. 9690")):
        assert found.fragments == ["Ms. 9690", "Or. 10652.2"]
        assert [(j.fragment_a, j.fragment_b) for j in found.joins] == [("Ms. 9690", "Or. 10652.2")]


@pytest.fixture()
def saved(loaded, tmp_path, monkeypatch):
    """The desktop's own store of joins, with the names of before."""
    from shared.joins_manager import JoinsManager
    monkeypatch.setattr(JoinsManager, "JOINS_FILE", str(tmp_path / "joins_cache.pkl"))
    manager = JoinsManager()

    def join(join_id, a, a_id, b, b_id):
        manager.data["joins"][join_id] = row = {"id": join_id, "fragment_a": a, "document_id_a": a_id,
                                                "fragment_b": b, "document_id_b": b_id}
        manager._index_join(row)
    manager.join = join
    return manager


def test_the_desktops_store_finds_a_join_by_either_name_and_shows_the_current_one(saved):
    saved.join(1, "Ms. 222", SASSOON, "T-S 12.1", CUL)
    for found in (saved.get_connected_fragments_by_id(SASSOON), saved.get_connected_fragments("Ms. 9690", SASSOON)):
        assert sorted(found["fragments"]) == ["Ms. 9690", "T-S 12.1"]
        assert found["joins"][0]["fragment_a"] == "Ms. 9690"
    assert saved.data["joins"][1]["fragment_a"] == "Ms. 222"            # what is stored stays
    saved.join(2, "Ms. 222", None, "Ms. 5", None)                       # saved without its record
    assert sorted(saved.get_connected_fragments("Ms. 9690", SASSOON)["fragments"]) == ["Ms. 5", "Ms. 9690", "T-S 12.1"]


def test_the_desktops_store_does_not_give_a_record_the_joins_of_another_of_its_number(saved):
    saved.join(1, "Ms. 1638.2", BL, "T-S 12.1", CUL)                    # of the one shown so before
    assert saved.get_connected_fragments("Ms. 1638.2", HUC)["total_joins"] == 0
    assert saved.get_connected_fragments("Or. 10652.2", BL)["total_joins"] == 1
    assert saved.get_connected_fragments("Ms. 1638.2")["total_joins"] == 1       # asked without a record


def test_the_desktops_store_names_the_records_of_a_joins_fragments(saved):
    """The Reading Desk opens them by it: ``Ms. 1638.2`` alone names two."""
    saved.join(1, "Ms. 1638.2", HUC, "T-S 12.1", CUL)
    saved.join(2, "T-S 12.1", CUL, "Ms. 5", None)
    for found in (saved.get_connected_fragments_by_id(HUC), saved.get_connected_fragments("Ms. 1638.2", HUC)):
        named = {d["shelfmark"]: d["document_id"] for d in found["fragment_details"]}
        assert (named["Ms. 1638.2"], named["T-S 12.1"], named.get("Ms. 5")) == (HUC, CUL, None)


def test_a_join_read_again_is_not_left_under_the_name_before(saved):
    cu = pytest.importorskip("desktop.corrections_ui")
    saved.join(1, "Ms. 222", SASSOON, "T-S 12.1", CUL)
    now = {"id": 1, "fragment_a": "Ms. 9690", "document_id_a": SASSOON, "fragment_b": "T-S 12.1", "document_id_b": CUL}
    saved.save = lambda: None
    cu.JoinsDialog._update_local_cache(SimpleNamespace(joins_mgr=saved), {"joins": [now]})
    assert saved.get_connected_fragments("Ms. 9690", SASSOON)["total_joins"] == 1
    rule.set_renamed({SASSOON: ("Ms. 222", "Ms. 9690"), BL: ("Ms. 222", "Or. 10652.2")}, ())
    assert saved.get_connected_fragments("Or. 10652.2", BL)["total_joins"] == 0          # another that was Ms. 222


def test_a_shelfmark_of_two_records_is_asked_about_and_never_not_found(loaded, monkeypatch):
    picker = pytest.importorskip("desktop.shelfmark_picker")
    named, offered, chosen = shelfmark_map(loaded.csv_bank, normalize_shelfmark), [], [1]

    def ask(_parent, _title, _text, labels, *_more):
        offered.append(labels)
        return (labels[chosen[0]], True) if chosen else ("", False)
    monkeypatch.setattr(picker.QInputDialog, "getItem", ask)
    assert picker.record_of_shelfmark(None, "Ms. 222", named, loaded) == SASSOON and not offered
    assert picker.record_of_shelfmark(None, "Ms. 1638.2", named, loaded) in (HUC, BL) and len(offered[0]) == 2
    chosen.clear()
    assert picker.record_of_shelfmark(None, "Ms. 1638.2", named, loaded) == ""           # none chosen
    assert picker.record_of_shelfmark(None, "Ms. 77777", named, loaded) is None
    assert picker.record_of_shelfmark(None, "Ms. 9690", None, loaded) == SASSOON         # the map is not built


def test_the_map_is_of_the_catalogue_as_it_was_when_asked(loaded):
    """The desktop may still be reading it in: a record added meanwhile does not stop the map."""
    def adds(name):
        loaded.csv_bank[f"99{len(loaded.csv_bank):013d}5171"] = {"shelfmark": "Ms. 8"}
        return normalize_shelfmark(name)
    assert shelfmark_map(loaded.csv_bank, adds)[normalize_shelfmark("Ms. 222")] == SASSOON


# ---------------------------------------------------------------- the forms and filters

def test_a_fragment_is_not_joined_to_itself_under_its_other_name(monkeypatch):
    from unittest.mock import MagicMock
    cu = pytest.importorskip("desktop.corrections_ui")
    said = []
    monkeypatch.setattr(cu.QMessageBox, "warning", lambda _parent, _title, text: said.append(text))
    monkeypatch.setattr(cu.QMessageBox, "critical", lambda *_a: None)
    host = MagicMock()
    host._create_one_join.return_value = ("failed", "")
    cu.JoinsDialog._finish_create_join(host, "Ms. 9690", "Ms. 222", None, None, SASSOON, SASSOON)
    assert said == [cu.tr("Cannot join a fragment to itself")] and not host._create_one_join.called
    cu.JoinsDialog._finish_create_join(host, "Ms. 9690", "Ms. 5", None, None, SASSOON, None)
    cu.JoinsDialog._finish_create_join(host, "Ms. 9690", "Ms. 5", None, None, None, None)
    assert host._create_one_join.call_count == 2


def test_the_new_join_form_takes_a_typed_shelfmark_for_a_record_only_where_it_is_one(loaded):
    from unittest.mock import MagicMock
    cu = pytest.importorskip("desktop.corrections_ui")
    loaded.csv_bank["990000000040205171"] = {"shelfmark": "Ms. 9.690"}
    loaded.csv_bank["990000000050205171"] = {"shelfmark": "Or. 106.522"}

    def asked(typed):
        host = MagicMock(document_id=CUL, _selected_doc_id_b=None, _picked_b=[], meta_mgr=loaded, _frag_b_pending=None)
        host._normalize_shelfmark = normalize_shelfmark
        host.frag_a_input.text.return_value, host.frag_b_input.text.return_value = "T-S 12.1", typed
        cu.JoinsDialog.create_new_join(host)
        return host._finish_create_join.call_args.args[-1] if host._finish_create_join.called else "the lookup"
    assert asked("Ms. 9690") == asked("ms 9690") == SASSOON             # not Ms. 9.690: that is another number
    assert asked("Ms. 222") == "the lookup"                             # the number before: it may be another's second one
    assert asked("Ms. 1638.2") == "the lookup"                          # two records': the reader is asked
    assert asked("Or. 1065.22") == "the lookup"                         # two that differ from it by their dots


def test_a_puzzle_saved_or_published_before_names_the_current_one(loaded, monkeypatch, tmp_path):
    import json
    from shared import puzzle_publish_service as published
    from shared.puzzle_model import PuzzleDocument, PuzzleFragment
    from shared.puzzle_service import PuzzleService
    service = PuzzleService(str(tmp_path / "joins.db"))
    doc = PuzzleDocument(title="t", fragments=[PuzzleFragment(sys_id=SASSOON, folio_label="1", fl_id="", shelfmark="Ms. 222"),
                                               PuzzleFragment(sys_id=CUL, folio_label="1", fl_id="", shelfmark="T-S 12.1")])
    saved_id = service.save_document(doc)
    assert [f.shelfmark for f in service.load_document(saved_id).fragments] == ["Ms. 9690", "T-S 12.1"]
    assert service.list_documents()[0]["shelfmarks_summary"] == "Ms. 9690 + T-S 12.1"
    assert [f.shelfmark for f in PuzzleDocument.from_json(doc.to_json()).fragments] == ["Ms. 9690", "T-S 12.1"]

    monkeypatch.setattr(published, "resolve_author_profiles", lambda *_a: {})
    row = {"id": "p", "title": "t", "notes": "", "shelfmarks": ["Ms. 222", "T-S 12.1"], "thumbnail_path": "", "user_id": "u",
           "created_at": "", "join_id": "p", "fragments_json": json.dumps([]), "image_path": "", "canvas_json": "{}"}
    client = SimpleNamespace(table=lambda _name: _Table([row]), storage=SimpleNamespace(from_=lambda _b: None))
    [found] = published.get_published_joins_for_fragment(client, SASSOON)
    assert found["shelfmarks"] == ["Ms. 9690", "T-S 12.1"]
    assert published.list_published_joins(client)[0]["shelfmarks"] == ["Ms. 9690", "T-S 12.1"]


def test_an_image_is_cut_out_as_before(loaded):
    """By the first letters of the shelfmark: the British Library's ``Or.`` numbers are not Cambridge's."""
    from shared.puzzle_model import guide_shelfmark
    assert guide_shelfmark(BL, "Or. 10652.2") == "MS. 1638.2"
    assert guide_shelfmark(CUL, "T-S 12.1") == guide_shelfmark("", "t-s 12.1") == "T-S 12.1"
    assert guide_shelfmark(None, None) == ""

    from shared import puzzle_export
    from shared.puzzle_model import PuzzleFragment
    asked = []
    images = SimpleNamespace(resolve_fragment_image=lambda _fl, **how: asked.append(how["is_cul"]))
    for sys_id, shelfmark in ((BL, "Or. 10652.2"), ("", "Or. 1080 1.2"), (CUL, "T-S 12.1")):
        puzzle_export._image_and_canvas_width(PuzzleFragment(sys_id=sys_id, folio_label="1", fl_id="1", shelfmark=shelfmark),
                                              images, 800)
    assert asked == [False, True, True]


def test_the_puzzle_asks_that_shelfmark_wherever_it_guesses():
    """Every guess by the first letters of a shelfmark, in both apps' Puzzle, is from ``guide_shelfmark``."""
    import re
    from pathlib import Path
    root, guesses = Path(__file__).resolve().parents[1], 0
    for name in ("desktop/puzzle.py", "web/pages/puzzle.py", "shared/puzzle_export.py"):
        lines = (root / name).read_text(encoding="utf-8").splitlines()
        for n, line in enumerate(lines):
            if re.search(r"startswith\(\('T-S', 'OR\.', 'ADD\.'\)\)", line):
                guesses += 1
                assert "guide_shelfmark(" in line or "s = guide_shelfmark(" in lines[n - 1], (name, n + 1)
    assert guesses >= 7


def test_a_list_is_filtered_by_either_name(loaded):
    from web.pages.lists import list_item_view
    view = list_item_view("1", {"sys_id": SASSOON, "shelfmark": "Ms. 222"}, loaded)
    assert "ms. 9690" in view["search_text"].lower() and "ms. 222" in view["search_text"].lower()


def test_the_websites_results_are_filtered_by_either_name():
    """The panel's filter is inside the page: that it asks for the former shelfmark of the row's record."""
    import ast
    from pathlib import Path
    tree = ast.parse((Path(__file__).resolve().parents[1] / "web/pages/search.py").read_text(encoding="utf-8"))
    [filters] = [n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "apply_filters"]
    [test] = [ast.unparse(n.test) for n in ast.walk(filters) if isinstance(n, ast.If) and "shelfmark_filter" in ast.unparse(n.test)]
    asks = eval(f"lambda shelfmark_filter, shelfmark, display, former_of: bool({test})")
    was = {"1": "Ms. 222"}
    for typed, left_out in (("ms. 222", False), ("9690", False), ("ms. 5", True), ("", False)):
        assert asks(typed, "ms. 9690", {"id": "1"}, lambda sys_id: was.get(sys_id, "")) is left_out, typed


def test_the_desktops_lists_are_filtered_by_either_name(loaded):
    from unittest.mock import MagicMock
    app = pytest.importorskip("genizah_app")

    class _Kept(Exception):
        """The table took the row: what is drawn in it needs a window."""
    host = MagicMock(lists_current_list_id="1", meta_mgr=loaded)
    host.lists_mgr.get_all_lists.return_value = []
    host.lists_mgr.get_projects.return_value = []
    host.lists_sort_combo.currentIndex.return_value = 0
    host.lists_mgr.get_items_sorted.return_value = [{"sys_id": SASSOON, "shelfmark": "Ms. 9690", "title": "", "tags": []}]
    host.lists_items_table.insertRow.side_effect = _Kept
    for typed in ("Ms. 222", "9690", ""):
        host.lists_filter_input.text.return_value = typed
        with pytest.raises(_Kept):
            app.GenizahGUI.lists_refresh_items(host)
    host.lists_items_table.rowCount.return_value = 0
    host.lists_filter_input.text.return_value = "Ms. 5"
    app.GenizahGUI.lists_refresh_items(host)                            # not kept


# ---------------------------------------------------------------- the whole catalogue

def test_over_the_whole_catalogue_a_changed_shelfmark_is_the_librarys_own():
    """Every record whose shelfmark changed is shown by a number its library's own long form writes, and
    the two the change was made for are shown as their libraries number them."""
    from shared.config import Config
    changed, by_library = 0, {}
    with open(Config.LIBRARIES_CSV, encoding="utf-8", newline="") as f:
        for row in csv.reader(f):
            if len(row) < 4 or row[0].startswith("#"):
                continue
            numbers = [n.strip() for n in row[2].split("|") if n.strip()]
            shown = shown_shelfmark(row[3].strip(), numbers)
            if shown == rule.shortest(numbers):
                continue
            changed += 1
            by_library[row[3]] = by_library.get(row[3], 0) + 1
            own = rule.own_numbers(row[3].strip(), numbers)
            assert rule.key(shown) in own or shown in own.values(), row[:4]
            if row[0] == SASSOON:
                assert shown == "Ms. 9690"
    assert changed > 10_000 and {"JTS", "BL", "Manchester", "CUL"} <= set(by_library)
    assert "Oxford" not in by_library            # its shelfmarks were its own
