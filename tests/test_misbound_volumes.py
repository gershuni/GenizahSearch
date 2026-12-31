"""Regression cases from the 2026-12-23 MiDRASH / NLI series review."""
import json
import time
from collections import OrderedDict
from types import SimpleNamespace

import pytest

from shared import browse_map_utils as browse
from shared.config import Config
from shared.indexer import Indexer
from shared.metadata_manager import MetadataManager
from shared.misbound_volumes import (
    CORRECTIONS, corrected_volumes, misbound_document, misbound_header,
)
from shared.passage_corpus import iter_records

SID = "990002035650205171"
OTHER = "990002038410205171"
BOOK = "IE56049368"
REAL = "IE162812599"
BAD = SID + "_" + BOOK + "_P000001_FL56049376"
GOOD = SID + "_" + REAL + "_P000001_FL162812601"
GOOD2 = SID + "_" + REAL + "_P000002_FL162812602"


def legacy(header):
    sid, ie, rest = header.split("_", 2)
    return f"### corpus\\{sid}\\{ie}\\{ie}_{rest}—reco.xml - title"


def page(header):
    return dict(uid=header.split("_", 1)[1], full_header=header, p_num=int(header.split("_")[2][1:]))


def test_exact_pair_only_across_both_versions_and_old_aggregates():
    for sid, fix in CORRECTIONS.items():
        header = f"{sid}_{fix.foreign_ie}_P000005_FL101"
        assert misbound_header(header) and misbound_header(legacy(header))
        assert not misbound_header(header.replace(fix.foreign_ie, fix.foreign_ie + "0"))
        assert not misbound_header(header.replace(sid, "990099999990205171"))
        if fix.manuscript_ie:
            assert not misbound_header(header.replace(fix.foreign_ie, fix.manuscript_ie))
            assert len(set(fix.image_fls)) == 2
    assert misbound_document({"full_header": [BAD]})
    assert not misbound_document({"full_header": [GOOD], "content": [BAD]})
    for hdr in [BAD, legacy(BAD)]:
        assert misbound_document({"full_header": [GOOD],
                                 "boundaries": [json.dumps([{"full_header": hdr}])]})
    assert not misbound_header("990001833040205171_IE32478141_P000001_FL123")


def test_builders_never_concatenate_a_dropped_page(tmp_path, monkeypatch):
    eight, seven = tmp_path / "eight", tmp_path / "seven"
    monkeypatch.setattr(Config, "FILE_V8", str(eight))
    monkeypatch.setattr(Config, "FILE_V7", str(seven))
    records = [(BAD, "front"), (GOOD, "one"), (BAD, "foreign"), (GOOD2, "two"), (BAD, "end")]
    eight.write_text("".join(f"==> {h} <==\n{body}\n" for h, body in records), encoding="utf8")
    seven.write_text("".join(f"{legacy(h)}\n{body}\n" for h, body in records), encoding="utf8")
    mm = SimpleNamespace(extract_unique_id=lambda h: MetadataManager.extract_unique_id(None, h))
    assert [(version, body) for _, _, version, body in Indexer(mm).iter_corpus_pages()] == [
        ("V0.8", "one"), ("V0.8", "two"), ("V0.7", "one"), ("V0.7", "two")]
    assert list(iter_records(str(eight))) == [(GOOD, "one"), (GOOD2, "two")]


def test_browse_repair_preserves_both_sides_and_catalogue_only(tmp_path, monkeypatch):
    raw = {SID: {"primary_ie": BOOK, "volumes": [
        {"ie_id": BOOK, "suffix": 1, "page_count": 588},
        {"ie_id": REAL, "suffix": 2, "page_count": 2}]}}
    clean = corrected_volumes(raw)
    assert clean[SID] == {"primary_ie": REAL, "volumes": [
        {"ie_id": REAL, "suffix": 1, "page_count": 2}]}
    monkeypatch.setattr(browse, "_load_ie_volume_map", lambda: clean)
    path = tmp_path / "eight"
    path.write_text(f"==> {BAD} <==\nwrong\n==> {GOOD} <==\none\n==> {GOOD2} <==\ntwo\n", encoding="utf8")
    monkeypatch.setattr(Config, "FILE_V8", str(path))
    wrong_only = OTHER + "_IE47010832_P000002_FL47010839"
    data, changed = browse.dedupe_browse_map({SID: [page(BAD)], OTHER: [page(wrong_only)]})
    assert changed and OTHER not in data
    assert [p["full_header"] for p in data[SID]] == [GOOD, GOOD2]
    assert browse.dedupe_browse_map(data) == (data, False)
    assert CORRECTIONS[SID].image_fls == ("162812604", "162812605")


def test_marc_thumbnail_drops_bad_representative_when_first():
    from xml.etree import ElementTree as ET

    root = ET.fromstring(f"""
        <record xmlns="urn:marc">
          <controlfield tag="001">{SID}</controlfield>
          <datafield tag="907"><subfield code="c">{BOOK}</subfield><subfield code="d">FL224223329</subfield></datafield>
          <datafield tag="907"><subfield code="c">{REAL}</subfield><subfield code="d">FL162812605</subfield></datafield>
        </record>""")
    mm = SimpleNamespace(ns={"marc": "urn:marc"})
    assert MetadataManager._extract_fl_ids(mm, root) == ["FL162812605"]


@pytest.fixture
def kept_book(tmp_path, monkeypatch):
    """A desktop whose files were written before the correction: the book's images in both of them."""
    import pickle
    from shared import nli_metadata_store

    book = {"physical_desc": "NLI", "attribution": "NLI", "canvas_map": {"56049376": "1", "56049377": "2"}}
    monkeypatch.setattr(nli_metadata_store, "metadata_store_get", lambda kind, sid, suffix=1, **_: SimpleNamespace(
        payload=dict(book), fresh=True, fetched_at=time.time()))
    kept = tmp_path / "nli_cache.pkl"
    entry = dict(shelfmark="Moss. V,61.1", title="", fl_ids=["FL56049376"], thumb_checked=True,
                 thumb_url="https://iiif.nli.org.il/IIIFv21/FL56049376/full/320,/0/default.jpg",
                 images_nli=[dict(fl_id="56049376", label="1", url="https://iiif.nli.org.il/IIIFv21/FL56049376")])
    kept.write_bytes(pickle.dumps({SID: entry, "990000412990205171": dict(entry, title="kept")}))
    monkeypatch.setattr(Config, "CACHE_NLI", str(kept))
    monkeypatch.setattr(Config, "CACHE_META", str(tmp_path / "none.pkl"))
    monkeypatch.setattr(MetadataManager, "_make_session", lambda self: pytest.fail("asked NLI"))
    mm = MetadataManager.__new__(MetadataManager)
    mm._iiif_manifest_cache, mm._iiif_manifest_fail_cache = OrderedDict(), OrderedDict()
    mm._load_small_caches()
    return mm


def test_a_kept_manifest_of_the_book_gives_the_verified_images_on_every_page(kept_book):
    from shared.shelfmark_tree_details import page_image_urls

    for _from in ("disk", "memory"):
        manifest = kept_book.fetch_iiif_manifest(SID)
        assert list(manifest["canvas_map"]) == ["162812604", "162812605"], _from
        assert manifest["attribution"] == "NLI"
        shown = kept_book.fetch_volume_manifest(SID, 1)["images_nli"]
        assert [image["fl_id"] for image in shown] == ["162812604", "162812605"]
    assert [url.split("/FL")[1].split("/")[0] for url in page_image_urls(SID, kept_book)] == ["162812604", "162812605"]
    assert kept_book.fetch_iiif_manifest(SID, suffix=2)["canvas_map"] == {}
    assert kept_book.fetch_iiif_manifest(OTHER)["canvas_map"] == {}
    assert list(kept_book.fetch_iiif_manifest("990000412990205171")["canvas_map"]) == ["56049376", "56049377"]


def test_the_desktops_next_and_previous_page_keep_to_the_verified_images(kept_book):
    """Browse builds each page's address from the manifest, by the page's place in it."""
    import genizah_app

    browse = genizah_app.GenizahGUI._build_nli_iiif_url_for_page

    class Window:
        meta_mgr, current_browse_volume_ie = kept_book, None
        _desktop_nli_fallback_warned = {SID}

    shown = [browse(Window(), SID, page) for page in (0, 1, 2, 1, 0)]
    assert [url and url.split("/FL")[1].split("/")[0] for url in shown] == [
        "162812604", "162812605", None, "162812605", "162812604"]


def test_a_saved_entry_with_the_books_images_is_not_read(kept_book):
    assert SID not in kept_book.nli_cache
    assert kept_book.nli_cache["990000412990205171"]["title"] == "kept"


def test_places_do_not_follow_a_rejected_volume_when_page_numbers_repeat(monkeypatch):
    import sqlite3
    from contextlib import closing
    from shared.word_positions_service import WordPositionsService

    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE page(id, sys_id, ie, p_num)")
        db.executemany("INSERT INTO page VALUES(?,?,?,?)",
                       [(1, SID, 56049368, 1), (2, SID, 56049368, 2), (3, SID, 162812599, 1)])
        service = WordPositionsService.__new__(WordPositionsService)
        service._conn = db
        monkeypatch.setattr(service, "is_available", lambda: True)
        assert service.page_numbers(SID, 5) == [1]
        assert not service.has_page(SID, BOOK, 1)
        assert not service.has_page(SID, None, 2)
        assert service.has_page(SID, REAL, 1) and service.has_page(SID, None, 1)


def test_existing_readings_file_and_multiple_machine_readings(tmp_path):
    import sqlite3
    from contextlib import closing
    from shared.new_readings import Readings
    from shared.search_engine import SearchEngine

    path = tmp_path / "readings.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE readings(uid, header, batch, text)")
        db.executemany("INSERT INTO readings VALUES(?,?,1,?)", [("a", BAD, "foreign"), ("b", GOOD, "real")])
        db.commit()
    store = Readings.__new__(Readings)
    store._db, store._has_header, store.batches = str(path), True, {"1": {"added": "2026-12"}}
    store.new_pages = None
    assert list(store.get_many(["a", "b"])) == ["b"]
    docs = [dict(unique_id=["id"], full_header=[h], content=[h]) for h in (BAD, GOOD)]
    engine = SimpleNamespace(index=SimpleNamespace(parse_query=lambda *args: None),
                             searcher=SimpleNamespace(doc=docs.__getitem__,
                                                      search=lambda *args: SimpleNamespace(hits=[(0, 0), (0, 1)])))
    assert SearchEngine.get_page_readings(engine, "id") == [GOOD]


def test_old_map_with_only_the_wrong_volume_recovers_the_verified_pair():
    result = corrected_volumes({SID: {"primary_ie": BOOK, "volumes": [{"ie_id": BOOK}]}})
    assert result[SID] == {"primary_ie": REAL, "volumes": [{"ie_id": REAL, "suffix": 1, "page_count": 2}]}
