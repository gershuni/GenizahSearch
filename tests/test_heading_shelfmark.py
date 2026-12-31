# -*- coding: utf-8 -*-
"""A numberless shelfmark's heading on the website (shared/heading_shelfmark.py), and its call sites:
the catalogue loader (``MetadataManager._load_csv_bank``), which shows these records by their own number
in both apps already (shared/shown_shelfmark.py), and the plain record page (``/manuscript/<sys_id>``). Browse's served head, written title and visible heading
are rendered in tests/render_smoke/test_browse_heading_shelfmark_render_smoke.py.

The rows are the catalogue's own (libraries.csv, 2026-12-14), cut to what each case needs.
"""
from __future__ import annotations

import csv
import html as html_lib
import re
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from shared import shelfmark_bridge as bridge
from shared.heading_shelfmark import heading_for, headings, key, plain, record_heading
from tests import record_page_fixture as fx
from web.state import state

GASTER_205, GASTER_161 = "990053781310205171", "990053780870205171"
GASTER = [
    (GASTER_205, "Manchester",
     "Gaster Printed series 205 | Gaster, Moses Collection | Gaster, Moses Collection Printed series 205 | "
     "Ms. Gaster Printed series 205 | The University of Manchester Library Ms. Gaster Printed series 205"),
    (GASTER_161, "Manchester",
     "Gaster Printed series 161 | Gaster, Moses Collection | Gaster, Moses Collection Printed series 161 | "
     "Ms. Gaster Printed series 161 | The University of Manchester Library Ms. Gaster Printed series 161"),
]
# Two numbered call numbers: the catalogue does not say which comes first (libraries.csv:23830).
KAUFMANN = ("990001962900205171", "HAS",
            "Library of the Hungarian Academy of Sciences Ms. Kaufmann GEN 36 | "
            "Library of the Hungarian Academy of Sciences Ms. Kaufmann GEN 446 | "
            "Library of the Hungarian Academy of Sciences Ms. XI | Ms. Kaufmann GEN 36 | Ms. Kaufmann GEN 446 | Ms. XI")
# A shelfmark with a number, shared by every ENA 2852.<n>: left as it is.
ENA = [("990053210470205171", "JTS", "Adler, Elkan Nathan Ms. 2852 | ENA 2852.40 | Ms. 2852 | Ms. ENA 2852.40"),
       ("990053210480205171", "JTS", "Adler, Elkan Nathan Ms. 2852 | ENA 2852.41 | Ms. 2852 | Ms. ENA 2852.41")]


def _bank(rows):
    out = {}
    for sid, code, calls in rows:
        variants = [v.strip() for v in calls.split("|") if v.strip()]
        out[sid] = {"shelfmark": min(variants, key=len), "library_code": code, "call_numbers_raw": variants}
    return out


# ---------------------------------------------------------------- the rule

def test_a_numberless_shelfmark_gets_the_records_own_number():
    assert headings(_bank(GASTER)) == {GASTER_205: "Gaster Printed series 205", GASTER_161: "Gaster Printed series 161"}


def test_a_shelfmark_with_a_number_keeps_it_even_where_records_share_it():
    assert headings(_bank(ENA)) == {}
    # ... and where it is the record's one numbered call number: no heading is needed
    assert headings(_bank([("990000000000205171", "JTS", "ENA 2852.40 | Ms. ENA 2852.40")])) == {}


def test_two_numbered_call_numbers_give_no_heading():
    assert headings(_bank([KAUFMANN])) == {}


def test_the_same_number_written_with_its_institution_counts_once():
    # "Ms. Kaufmann GEN 446" and the Academy's own form are one call number
    rows = [("990001962900205171", "HAS", "Library of the Hungarian Academy of Sciences Ms. Kaufmann GEN 446 | "
             "Ms. Kaufmann GEN 446 | Ms. XI")]
    assert headings(_bank(rows)) == {"990001962900205171": "Ms. Kaufmann GEN 446"}


def test_a_number_another_record_of_the_library_holds_is_not_the_records_own():
    other = ("990000000000205171", "Manchester", "Gaster Printed series 205 | Ms. 7")
    assert GASTER_205 not in headings(_bank(GASTER + [other]))
    # ... while the same text at another library is another manuscript
    elsewhere = ("990000000000205171", "BL", "Gaster Printed series 205 | Ms. 7")
    assert headings(_bank(GASTER + [elsewhere]))[GASTER_205] == "Gaster Printed series 205"


@pytest.mark.parametrize("variant", [
    "MSR1912_Color.tif",                                   # an image file's name
    "Catalogue Brumer Rab. 1894",                          # a printed catalogue's reference
    "Halpern, Joseph 16",                                  # an owner before the number
    "The University of Manchester Library Ms. Gaster Printed series 205",   # an institution
    "Gaster, Moses Collection Printed series 205",
])
def test_only_a_plain_call_number_becomes_a_heading(variant):
    assert not plain(variant)
    # beside a shorter numberless shelfmark, so only plain() can refuse it
    assert headings(_bank([("990000000000205171", "Manchester", f"Ms. A | {variant}")])) == {}


def test_key_is_the_number_without_case_spacing_or_institution():
    assert key("Cambridge University Library Ms.  T-S NS 178.8") == key("t-s ns 178.8") == "t-s ns 178.8"
    assert key("Ms. Kaufmann GEN 446") == "kaufmann gen 446"


def test_heading_for_replaces_only_the_catalogues_numberless_shelfmark():
    row = {"shelfmark": "Gaster, Moses Collection", "heading_shelfmark": "Gaster Printed series 205"}
    assert heading_for(row, "Gaster, Moses Collection") == "Gaster Printed series 205"
    assert heading_for(row, "Gaster Printed series 205") == "Gaster Printed series 205"
    assert heading_for(row, "An NLI shelfmark") == "An NLI shelfmark"      # what an address or NLI named
    assert heading_for({"shelfmark": "T-S 12.1"}, "T-S 12.1") == "T-S 12.1"
    assert heading_for(None, "T-S 12.1") == "T-S 12.1" and heading_for(row, "") == ""


def test_record_heading_reads_the_catalogue_and_tolerates_none():
    row = {"shelfmark": "Gaster, Moses Collection", "heading_shelfmark": "Gaster Printed series 205"}
    catalogue = SimpleNamespace(csv_bank={GASTER_205: row})
    assert record_heading(catalogue, GASTER_205, "Gaster, Moses Collection") == "Gaster Printed series 205"
    assert record_heading(catalogue, GASTER_161, "Gaster, Moses Collection") == "Gaster, Moses Collection"
    assert record_heading(None, GASTER_205, "Gaster, Moses Collection") == "Gaster, Moses Collection"


# ---------------------------------------------------------------- the loader

def _write_libraries(path, rows):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["system_number", "oxford_part_id", "call_numbers", "library_code", "", "", "", "titles"])
        for sid, code, calls in rows:
            w.writerow([sid, "", calls, code, "", "", "", ""])
    return path


@pytest.fixture()
def loaded(tmp_path, monkeypatch):
    from shared.config import Config
    from shared.metadata_manager import MetadataManager

    rows = GASTER + ENA + [KAUFMANN]
    monkeypatch.setattr(Config, "LIBRARIES_CSV", str(_write_libraries(tmp_path / "libraries.csv", rows)))
    mm = MetadataManager()
    mm.nli_cache = type(mm.nli_cache)()            # this machine's NLI cache plays no part
    mm._load_csv_bank(build_alias=False)
    return mm


def test_the_loader_shows_the_number_itself_so_no_heading_is_needed(loaded):
    bank = loaded.csv_bank
    assert bank[GASTER_205]["shelfmark"] == "Gaster Printed series 205"
    assert bank[GASTER_161]["shelfmark"] == "Gaster Printed series 161"
    assert bank[KAUFMANN[0]]["shelfmark"] == "Ms. XI"          # two numbers of its own: not chosen between
    assert not any("heading_shelfmark" in row for row in bank.values())


def test_the_loader_heads_a_record_its_library_is_not_written_out_for(tmp_path, monkeypatch):
    from shared.config import Config
    from shared.metadata_manager import MetadataManager
    sid = "990053781310205171"
    monkeypatch.setattr(Config, "LIBRARIES_CSV", str(_write_libraries(
        tmp_path / "libraries.csv", [(sid, "Manchester", "Gaster Printed series 205 | Ms. Gaster")])))
    mm = MetadataManager()
    mm._load_csv_bank(build_alias=False)
    assert mm.csv_bank[sid]["shelfmark"] == "Ms. Gaster"
    assert mm.csv_bank[sid]["heading_shelfmark"] == "Gaster Printed series 205"


def test_the_collections_name_still_finds_them(loaded):
    assert loaded.get_meta_for_id(GASTER_205)[0] == "Gaster Printed series 205"
    assert set(loaded.search_by_meta("Gaster, Moses Collection", "shelfmark")) == {GASTER_205, GASTER_161}


# ---------------------------------------------------------------- the plain record page

@pytest.fixture
def record_client(monkeypatch, tmp_path):
    monkeypatch.setattr(bridge, "lookup_cudl", lambda text: None)
    rows = dict(fx.CATALOGUE)
    for sid, code, calls in GASTER:
        variants = [v.strip() for v in calls.split("|")]
        rows[sid] = ("Gaster, Moses Collection", code, "A Gaster fragment", variants)
    mm = fx.manager(rows)
    for sid, heading in headings(mm.csv_bank).items():          # as the loader applies them
        mm.csv_bank[sid]["heading_shelfmark"] = heading
    monkeypatch.setattr(state, "meta_mgr", mm)
    monkeypatch.setattr(state, "searcher", fx.searcher())
    fx.install_sidecars(monkeypatch, tmp_path)
    from web.record_page import RecordPool, register_record_routes
    pool = RecordPool(places=4)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    with TestClient(app, base_url="http://127.0.0.1:8081") as client:
        yield client
    pool.shutdown()


def test_the_record_page_is_headed_with_the_records_own_number(record_client):
    html = record_client.get(f"/manuscript/{GASTER_205}").text
    assert "<title>Gaster Printed series 205: manuscript record | " in html, html[:400]
    assert re.search(r"<h1><bdi[^>]*>Gaster Printed series 205</bdi></h1>", html)
    # the catalogue's shelfmark is still named, among the other call numbers
    [others] = re.findall(r"<dt>Other call numbers</dt><dd><bdi>(.*?)</bdi></dd>", html)
    assert "Gaster, Moses Collection" in html_lib.unescape(others).split("; ")
    other = record_client.get(f"/manuscript/{GASTER_161}").text
    assert "<title>Gaster Printed series 161: manuscript record | " in other
