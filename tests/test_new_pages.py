# -*- coding: utf-8 -*-
"""Pages MiDRASH has no transcription of (shared/new_pages.py), over small indexes built by the real Indexer.
Every manuscript and text here is invented."""
import json
import os
import shutil
import sqlite3
from types import SimpleNamespace
from unittest.mock import patch

import pytest

pytest.importorskip("tantivy")

from shared import new_pages, new_readings, readings_data  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.genizah_translations import TRANSLATIONS  # noqa: E402
from shared.search_engine import SearchEngine  # noqa: E402
from shared.transcription_credits import (  # noqa: E402
    page_citation, reading_credit_lines, resolve_transcription_credit, served_reading_lines, shown_info)
from tests.responsa_index_fixture import FakeMeta, build, uid  # noqa: E402
from tests.responsa_index_fixture import engine as make_engine  # noqa: E402

A, B, N = "990000000010000100", "990000000020000100", "990000000090000100"
MAIN = [(A, 100, 1, "עמוד ראשון של הספר"), (A, 100, 3, "עמוד שלישי של הספר"),
        (B, 200, 1, "כרך ראשון"), (B, 201, 1, "כרך שני"), (B, 201, 2, "כרך שני סוף")]
READ = [(A, 100, 1, "עמוד ראשון של הספר הזה")]
SECOND = "עַמּוּד שני שלא היה"
NEW = [(A, 100, 2, SECOND), (B, 200, 2, "כרך ראשון סוף"),
       (A, 100, 1, "אסור שיחליף"),                    # the index has this page
       (A, 101, 1, "כרך שאינו"), (N, 900, 1, "כתב יד שאין לו דפים")]
PLACED = {uid(100, 2), uid(200, 2)}


def rows(pages):
    from shared.text_normalize import strip_nikud
    return [(uid(ie, p), f"{s}_{uid(ie, p)}", "1", text, strip_nikud(text)) for s, ie, p, text in pages]


def write_pages(path, pages=NEW, version="2027.1.1"):
    return new_pages.write_file(str(path), made_from=new_pages.MADE_FROM, version=version, batches={"1": "2027-01"}, rows=rows(pages))


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    """The main index, and a generation of the readings and the new pages, as the website keeps it."""
    root = tmp_path_factory.mktemp("new-pages")
    main, folder = build(root / "main", MAIN), str(root / "Readings")
    readings_data.write_file(str(root / "readings.db"), version="2027.1.1", batches={"1": "2026-11"}, rows=rows(READ))
    write_pages(root / "new_pages.db")
    readings_data.build_generation(str(root / "readings.db"), folder, FakeMeta(), pages=str(root / "new_pages.db"))
    for name in ("readings.db", "new_pages.db"):
        shutil.copy(root / name, folder)
    return SimpleNamespace(main=main, folder=folder, root=root)


@pytest.fixture
def world(built, monkeypatch):
    monkeypatch.setenv(new_readings.SWITCH_ENV, "1")
    monkeypatch.setenv(new_readings.DIR_ENV, built.folder)
    monkeypatch.delenv(new_pages.SWITCH_ENV, raising=False)
    new_readings._open.clear()
    with patch.object(Config, "BROWSE_MAP", os.path.join(built.main, "browse_map.pkl")):
        SearchEngine._shared_browse_map = None
        engine = make_engine(built.main)
        yield SimpleNamespace(engine=engine, folder=built.folder, root=built.root, monkeypatch=monkeypatch)
        engine.close_index()
    SearchEngine._shared_browse_map = None
    new_readings._open.clear()


def reopen(world):
    new_readings._open.clear()
    SearchEngine._shared_browse_map = None
    world.engine._browse_map_cache = None


def search(engine, query, **args):
    base = {"query_str": query, "mode": "literal", "gap": 0, "corpus_scope": "genizah", **args}
    main = engine.execute_search(query, "literal", 0, corpus_scope="genizah", **args)
    return new_readings.search_beside(engine.meta_mgr, engine.var_mgr, "execute_search", base, main, False)


# --- the page map ------------------------------------------------------------------------------------

def test_a_page_comes_in_its_place_and_never_in_another_s(world):
    on_disk = open(Config.BROWSE_MAP, "rb").read()
    pages = world.engine._load_browse_map()
    assert [p["uid"] for p in pages[A]] == [uid(100, 1), uid(100, 2), uid(100, 3)]
    assert [p["uid"] for p in pages[B]] == [uid(200, 1), uid(200, 2), uid(201, 1), uid(201, 2)]
    assert N not in pages and list(pages) == list(world.engine.base_browse_map())
    assert len(world.engine.base_browse_map()[A]) == 2                    # the index's own map is as it was
    assert open(Config.BROWSE_MAP, "rb").read() == on_disk
    assert world.engine._load_browse_map() is pages                       # made once


def test_a_page_opens_with_its_own_number_and_its_neighbours(world):
    page = world.engine.get_browse_page(A, p_num=2)
    assert (page["uid"], page["p_num"], page["text"], page["total_pages"]) == (uid(100, 2), 2, SECOND, 3)
    assert page["reading"] == {"in": "new", "batch": "1", "added": "2027-01", "source": "Dicta", "only": True}
    assert "reading" not in world.engine.get_browse_page(A, p_num=1)
    assert world.engine.get_browse_page(A, p_num=1, next_prev=1)["p_num"] == 2
    assert world.engine.get_browse_page(A, p_num=3, next_prev=-1)["p_num"] == 2
    assert world.engine.get_browse_page(B, p_num=2, volume_ie="IE200")["uid"] == uid(200, 2)
    assert world.engine.page_count(A) == 3


def test_a_place_kept_from_before_the_pages_came_still_means_its_page(world):
    """The desktop keeps the place of the page on show, and the readings open some seconds after it."""
    browse = world.engine.get_browse_page
    world.monkeypatch.setenv(new_pages.SWITCH_ENV, "0")
    reopen(world)
    place = browse(A, p_num=3)["internal_index"]
    assert place == 1
    world.monkeypatch.delenv(new_pages.SWITCH_ENV)
    reopen(world)
    assert browse(A, p_num=3, absolute_index=place)["uid"] == uid(100, 3)
    assert browse(A, p_num=3, absolute_index=place, next_prev=1) is None
    assert browse(A, p_num=3, absolute_index=place, next_prev=-1)["p_num"] == 2
    assert browse(A, absolute_index=place)["p_num"] == 2                    # a place alone is the place now
    assert browse(B, p_num=1, absolute_index=1)["uid"] == uid(201, 1)       # the nearest of that number


def test_a_number_without_a_volume_means_the_page_it_meant_before(world):
    assert world.engine.get_browse_page(B, p_num=2)["uid"] == uid(201, 2)
    assert world.engine.get_browse_page(B, p_num=1)["uid"] == uid(200, 1)
    assert world.engine.get_browse_page(A, p_num=2)["uid"] == uid(100, 2)


def test_the_desktop_s_page_list_follows(world, monkeypatch):
    pytest.importorskip("PyQt6")
    from desktop import browse_toolbar
    filled = []
    monkeypatch.setattr(browse_toolbar, "fill_pages", lambda _win, total, at: filled.append((total, at)))
    win = SimpleNamespace(searcher=world.engine, current_browse_sid=A, current_browse_p=3, current_browse_internal_idx=1,
                          current_browse_volume_ie=None, browse_info=SimpleNamespace(page=lambda *_a: None),
                          btn_b_all=SimpleNamespace(isChecked=lambda: False), _is_browsing_local=lambda: False)
    browse_toolbar.pages_changed(win)
    assert filled == [(3, 3)] and win.current_browse_internal_idx == 2
    win.btn_b_all.isChecked = lambda: True
    browse_toolbar.pages_changed(win)
    assert len(filled) == 1
    # The new page is on show, and the readings close: Next and Previous go from its number.
    win.btn_b_all.isChecked, win.current_browse_p, win.current_browse_internal_idx = (lambda: False), 2, 1
    world.monkeypatch.setenv(new_pages.SWITCH_ENV, "0")
    reopen(world)
    browse_toolbar.pages_changed(win)
    assert win.current_browse_internal_idx is None and len(filled) == 1
    assert [world.engine.get_browse_page(A, p_num=2, next_prev=d)["p_num"] for d in (-1, 1)] == [1, 3]


def test_a_page_opens_by_its_photograph_whatever_the_lookup_was_built_from(world):
    engine = world.engine
    assert engine.get_browse_page_by_fl("1002")["uid"] == uid(100, 2)     # before there is a lookup
    engine._build_fl_id_index()
    assert engine.get_browse_page_by_fl("1002", A)["text"] == SECOND
    engine._fl_id_index = {"1003": [(A, 1)], "1001": [(A, 0)]}            # built before the pages came
    for photo, p in (("1003", 3), ("1002", 2), ("1001", 1)):
        assert engine.get_browse_page_by_fl(photo)["p_num"] == p
    assert engine.get_browse_page_by_fl("1003")["places"] is None
    world.monkeypatch.setenv(new_pages.SWITCH_ENV, "0")                     # 1 and 3 are left
    reopen(world)
    there = engine.get_browse_page_by_fl("1003", A)
    assert (there["current_idx"], there["total_pages"], [n for n, _ in there["places"]]) == (2, 2, [1, 3])


def test_its_reading_is_its_only_text_and_is_named(world):
    assert new_readings.reading_for(uid(100, 2)) == READING
    assert "only" not in new_readings.reading_for(uid(100, 1))
    for refused in (uid(101, 1), uid(900, 1)):
        world.engine._load_browse_map()
        assert new_readings.reading_for(refused) is None
    whole = world.engine.get_full_manuscript(A)
    assert [(p["p_num"], p["text"], new_readings.page_note(p)) for p in whole] == [
        (1, MAIN[0][3], ""), (2, SECOND, " \u00b7 Dicta"), (3, MAIN[1][3], "")]
    assert list(world.engine.page_texts(A)) == [MAIN[0][3], SECOND, MAIN[1][3]]
    assert world.engine.get_full_text_by_id(uid(100, 2)) is None          # no text of MiDRASH's is claimed


# --- the search ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("args", [{}, {"restrict_sys_ids": [A]}])
def test_it_is_found_and_said_to_be_the_only_text(world, args):
    found = search(world.engine, "שני שלא", **args)
    assert [r["uid"] for r in found] == [uid(100, 2)]
    assert found[0]["reading"] == {"batch": "1", "added": "2027-01", "in": "new", "source": "Dicta", "only": True}
    assert found[0]["full_text"] == SECOND and found[0]["display"]["source"] == "Dicta"
    assert new_readings.matched_texts(found[0]) == ["Dicta"] and new_readings.result_text(found[0]) == SECOND


def test_a_reading_without_a_place_is_no_result(world):
    world.engine._load_browse_map()
    assert search(world.engine, "שאין לו דפים") == [] and search(world.engine, "אסור שיחליף") == []


def test_what_it_says_does_not_wait_for_the_whole_of_v08():
    texts = {uid(100, 2): {"text": SECOND, "batch": "1", "added": "2027-01", "only": True},
             uid(100, 1): {"text": "x", "batch": "1", "added": "2026-11"}}
    readings = SimpleNamespace(get_many=lambda uids: {u: texts[u] for u in uids if u in texts})
    out = new_readings.merge([], [{"uid": u, "snippet": ""} for u in texts], readings, capped=True)
    assert [r["reading"]["in"] for r in out] == ["new", "unknown"]


def test_where_the_editions_were_not_all_searched_it_is_still_new():
    rows = [{"reading": {"in": "new"}}, {"reading": {"in": "new", "only": True}}]
    new_readings.not_known_new(rows)
    assert [r["reading"]["in"] for r in rows] == ["unknown", "new"]


# --- what the website shows and gives out -------------------------------------------------------------------

READING = {"text": SECOND, "batch": "1", "added": "2027-01", "source": "Dicta", "only": True}


@pytest.mark.parametrize("only", [True, False])
def test_the_website_s_chooser_does_not_offer_a_text_that_is_not_there(monkeypatch, only):
    import asyncio

    from nicegui import core, ui
    from nicegui.client import Client
    from nicegui.events import GenericEventArguments, handle_event
    from nicegui.testing.general import prepare_simulation

    from web.components import version_selector

    async def nothing(*_):
        return [], []
    monkeypatch.setattr(version_selector, "fetch_version_menu_data_async", nothing)
    prepare_simulation()
    reading = READING if only else {k: v for k, v in READING.items() if k != "only"}

    async def go():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f"/_new_page_{only}")) as client:
            version_selector.create_version_selector(A, 2, SECOND if only else "x", all_sources=[], reading=reading)
        await asyncio.sleep(0.3)
        button = next(e for e in client.elements.values() if any(isinstance(c, ui.menu) for c in e.default_slot.children))
        for listener in list(button._event_listeners.values()):
            if listener.type == "click":
                handle_event(listener.handler, GenericEventArguments(sender=button, client=client, args={}))
        await asyncio.sleep(0.3)
        return [(e._text or "".join(getattr(c, "text", "") for c in e.default_slot.children), "disable" in e.props)
                for e in client.elements.values() if isinstance(e, ui.menu_item)]
    items = asyncio.run(go())
    none = {"No MiDRASH-v0.8 text for this page", TRANSLATIONS["No MiDRASH-v0.8 text for this page"]}
    assert [off for name, off in items if name in none] == [True] * only
    assert [off for name, off in items if name.startswith("MiDRASH-v0.8")] == [False] * (not only)
    assert [name.split(" (")[0] for name, _off in items if "Dicta" in name] == ["Dicta"]


def test_the_reading_desk_names_the_reading_over_its_text():
    from nicegui import ui
    from nicegui.client import Client
    from nicegui.testing.general import prepare_simulation

    from web.pages.browse import _desk_automatic_text
    prepare_simulation()
    pages = [SimpleNamespace(p_num=1, text="א"), SimpleNamespace(p_num=2, text=SECOND, reading=READING)]

    def drawn(at):
        with Client(ui.page(f"/_desk_{at}")) as client:
            _desk_automatic_text(pages, at)
        return [e.text for e in client.elements.values() if isinstance(e, ui.label)]
    assert drawn(0) == ["א"] and drawn(1) == ["Dicta", SECOND]
    assert len(drawn(5)) == 1 and drawn(5)[0] not in ("א", SECOND)


def test_a_whole_manuscript_s_export_says_which_pages_are_of_the_reading(world):
    import io

    from docx import Document

    from web.export_service import ExportService
    from web.pages.browse_all_pages import copy_text
    pages = world.engine.get_full_manuscript(A)
    blob, _name = ExportService(None).export_browse_word({"shelfmark": "X 1", "view_all": True, "pages": pages})
    said = [p.text for p in Document(io.BytesIO(blob)).paragraphs]
    assert [t for t in said if t.startswith("Page ")] == ["Page 1", "Page 2 \u00b7 Dicta", "Page 3"]
    assert [t for t in said if t.startswith("Dicta (January 2027): Made by Dicta")]
    blob, _name = ExportService(None).export_browse_word({"shelfmark": "X 1", "view_all": True, "pages": pages[:1]})
    assert not [p for p in Document(io.BytesIO(blob)).paragraphs if "Dicta (January" in p.text]
    copied = copy_text([SimpleNamespace(**p) if "reading" in p else SimpleNamespace(**p, reading=None) for p in pages])
    assert " 2 \u00b7 Dicta\n" + SECOND in copied and copied.count("\u00b7") == 1


def test_the_api_and_its_citation_name_the_reading(world):
    from shared.search_serializer import serialize_browse_payload
    from web.mcp_server import how_to_cite
    from web.services import BrowsePage

    def served(reading):
        page = BrowsePage(uid=uid(100, 2), p_num=2, text=SECOND, full_header="", total_pages=3, current_idx=2, sys_id=A,
                          shelfmark="X 1", reading=reading)
        return serialize_browse_payload(page=page, pgp=None, fjms=None, nli=None)
    out = served(READING)
    assert out["text"] == SECOND and out["automatic_text"] == {"name": "Dicta", "added": "2027-01"}
    cited = how_to_cite(out, "2027-01-02")
    assert "transcription Dicta (January 2027)" in cited["en"] and cited["credits_midrash"] is False
    for other in (None, {**READING, "only": False}):
        assert "automatic_text" not in served(other)


# --- whose it is: Dicta's own, made without a transcription of MiDRASH's ---------------------------------------

def of_midrash(text):
    return any(word in text for word in ("MiDRASH", "Stoekl", "zenodo.17734473"))


@pytest.mark.parametrize("lang, start", [("en", "Transcription: automatic (Dicta, January 2027)"),
                                         ("he", "תעתיק אוטומטי (Dicta, ינואר 2027)")])
def test_its_credit_and_citation_name_all_that_made_it_and_not_midrash(lang, start):
    info = new_readings.version_info(READING)
    credit = resolve_transcription_credit(info, lang=lang)
    assert info == {"source": "Dicta", "added": "2027-01"} and credit.heading == start
    for text in ("\n".join(credit.citation_lines), page_citation(info, lang=lang).text):
        assert not of_midrash(text) and all(w in text for w in ("Gemini 3.8 Flash", "Kraken", "PP-OCRv6", "Kiessling", "isaacmg"))
    assert not credit.credits_midrash and not page_citation(info, lang=lang).credits_midrash


def test_the_other_readings_stay_midrash_s_improved_by_dicta():
    info = new_readings.version_info({"text": "א", "batch": "1", "added": "2026-11"})
    assert info["source"] == "MiDRASH-Dicta" and page_citation(info).credits_midrash
    assert of_midrash(page_citation(info).text) and "Kraken" not in page_citation(info).text


def test_nothing_shown_of_such_a_page_is_credited_to_midrash(world):
    """Before the version is known, and for a reader's correction: it is Dicta's text that was corrected."""
    world.engine._load_browse_map()
    assert shown_info(None, uid(100, 2)) == {"source": "Dicta", "added": "2027-01"}
    for source in ("user", "pending"):
        info = shown_info({"source": source, "author": "Dana"}, uid(100, 2))
        lines = resolve_transcription_credit(info).citation_lines
        assert not of_midrash(" ".join(lines) + page_citation(info).text) and "Dicta (January 2027)" in lines[1]
        assert "correction" in page_citation(info).text and "transcription Dicta" in page_citation(info).text
        assert page_citation(shown_info({"source": source}, uid(100, 1))).credits_midrash
    assert shown_info(None, uid(100, 1)) is None and shown_info({"source": "pgp"}, uid(100, 2)) == {"source": "pgp"}


def test_downloads_and_the_sites_own_pages_credit_each_reading(world):
    rows = search(world.engine, "שני שלא") + search(world.engine, "הספר הזה")
    assert [line.split(":")[0] for line in reading_credit_lines(rows)] == ["MiDRASH-Dicta (November 2026)", "Dicta (January 2027)"]
    assert served_reading_lines("en") == reading_credit_lines(rows) and not of_midrash(served_reading_lines("en")[1])
    assert new_readings.filter_values() == ("new", "new:2027-01", "new:2026-11")
    world.monkeypatch.setenv(new_pages.SWITCH_ENV, "0")
    reopen(world)
    assert len(served_reading_lines("he")) == 1 and new_readings.filter_values() == ("new", "new:2026-11")


def test_the_lists_name_and_credit_it(world):
    from shared.best_text import BestTexts, credit_lines
    text = BestTexts(lambda: world.engine).manuscript(A, "en").reading(1)
    assert (text.text, text.credit.name) == (SECOND, "Dicta")
    assert text.credit.in_words(str) == "Automatic transcription (Dicta)"
    assert not of_midrash("\n".join(credit_lines([text.credit], "en", str, "The app")))


def test_the_signed_data_list_credits_it():
    from scripts.build_data_manifest import ATTRIBUTIONS
    said = ATTRIBUTIONS["new_pages.db"]
    assert set(said) == {"text"} and "Kraken" in said["text"] and "Stoekl" not in said["text"]


@pytest.mark.parametrize("said", [None, "", "a transcription of MiDRASH's", "photograph"])
def test_a_file_that_does_not_say_what_its_readings_were_made_from_is_not_used(world, tmp_path, said):
    path = tmp_path / "new_pages.db"
    with pytest.raises(ValueError):
        new_pages.write_file(str(path), made_from=said, version="1", batches={"1": "2027-01"}, rows=rows(NEW[:1]))
    assert not path.exists()
    write_pages(path)
    con = sqlite3.connect(path)
    if said is None:
        con.execute("DELETE FROM meta WHERE key = 'made_from'")
    else:
        con.execute("UPDATE meta SET value = ? WHERE key = 'made_from'", (said,))
    con.commit()
    assert "made from" in new_pages._validate(con)[0]
    con.close()
    assert new_pages.usable_build(str(path)) is None
    folder = tmp_path / "Readings"
    readings_data.build_generation(str(world.root / "readings.db"), str(folder), FakeMeta(), pages=str(path))
    left = new_readings.Readings(str(folder), str(world.root / "readings.db"), str(path))
    assert left.new_pages is None and left.get(uid(100, 2)) is None and left.get(uid(100, 1))


# --- without them -----------------------------------------------------------------------------------------

def test_switched_off_everything_is_as_without_the_file(world):
    world.monkeypatch.setenv(new_pages.SWITCH_ENV, "off")
    reopen(world)
    assert world.engine._load_browse_map() is world.engine.base_browse_map()
    assert new_readings.reading_for(uid(100, 2)) is None
    assert search(world.engine, "שני שלא") == []
    assert new_readings.reading_for(uid(100, 1))["text"] == READ[0][3]    # the other readings go on


def test_a_page_the_index_has_from_the_older_transcriptions_keeps_its_text(world, tmp_path):
    """An index built with the V0.7 file has the photograph: the reading is a version of that page."""
    old = "עמוד שני בתעתיק ישן"
    root = build(tmp_path / "with-v07", MAIN, [(A, 100, 2, old)])
    with patch.object(Config, "BROWSE_MAP", os.path.join(root, "browse_map.pkl")):
        SearchEngine._shared_browse_map = None
        engine = make_engine(root)
        try:
            assert [p["uid"] for p in engine._load_browse_map()[A]] == [uid(100, 1), uid(100, 2), uid(100, 3)]
            page = engine.get_browse_page(A, p_num=2)
            assert page["text"] == old and "reading" not in page
            assert new_readings.reading_for(uid(100, 2)) == {k: v for k, v in READING.items() if k != "only"}
            assert shown_info(None, uid(100, 2)) is None                      # the text shown is MiDRASH's
            assert new_pages.only_text(uid(200, 2)) and not new_pages.only_text(uid(100, 2))
            row = next(r for r in search(engine, "עמוד שני") if r["uid"] == uid(100, 2))
            assert row["reading"] == {"batch": "1", "added": "2027-01", "in": "both", "source": "Dicta", "older": "V0.7"}
            assert new_readings.matched_texts(row) == ["Dicta", "MiDRASH-v0.7"]
        finally:
            engine.close_index()


def test_without_the_readings_the_file_does_nothing(world):
    world.monkeypatch.setenv(new_readings.SWITCH_ENV, "off")
    reopen(world)
    assert len(world.engine._load_browse_map()[A]) == 2


def test_a_file_the_index_was_not_made_with_is_left_out(world, tmp_path):
    folder = tmp_path / "Readings"
    shutil.copytree(world.folder, folder)
    write_pages(folder / "new_pages.db")                                  # another build of it
    world.monkeypatch.setenv(new_readings.DIR_ENV, str(folder))
    reopen(world)
    assert new_readings.open_readings().new_pages is None
    assert new_readings.reading_for(uid(100, 1)) and new_readings.reading_for(uid(100, 2)) is None


# --- the file ------------------------------------------------------------------------------------------------

def test_the_file_says_why_it_cannot_be_used(tmp_path):
    path = tmp_path / "new_pages.db"
    assert write_pages(path) == len(NEW)
    con = sqlite3.connect(path)
    assert new_pages._validate(con)[0] == "" and new_pages.usable_build(str(path))
    con.execute("UPDATE meta SET value = '9' WHERE key = 'schema_version'")
    con.commit()
    assert "schema" in new_pages._validate(con)[0]
    con.close()
    assert new_pages.usable_build(str(path)) is None and new_pages.usable_build(None) is None
    readings_data.write_file(str(path), version="1", batches={"1": "2026-11"}, rows=rows(READ))
    assert new_pages.usable_build(str(path)) is None                      # the readings themselves
    with pytest.raises(ValueError):
        new_pages.write_file(str(path), made_from=new_pages.MADE_FROM, version="1", batches={"1": "2027-01"},
                             rows=[("IE1_P000001", f"{A}_IE1_P000001", "1", "א", "א")])


def test_a_row_of_a_later_kind_is_left_out_and_the_others_stay(tmp_path):
    path = tmp_path / "new_pages.db"
    write_pages(path)
    con = sqlite3.connect(path)
    con.execute("UPDATE readings SET region = '1', ord = 1 WHERE uid = ?", (uid(200, 2),))
    con.commit()
    con.close()
    pages = new_pages.NewPages(str(path))
    assert uid(100, 2) in pages.uids() and uid(200, 2) not in pages.uids()


def test_an_empty_file_withdraws_them_all(world, tmp_path):
    path = tmp_path / "new_pages.db"
    assert write_pages(path, pages=[]) == 0 and new_pages.usable_build(str(path))
    assert new_pages.NewPages(str(path)).added_to({A: []}) == {A: []}
    folder = tmp_path / "Readings"
    readings_data.build_generation(str(world.root / "readings.db"), str(folder), FakeMeta(), pages=str(path))
    assert new_readings.Readings(str(folder), str(world.root / "readings.db"), str(path)).get(uid(100, 2)) is None
    with pytest.raises(ValueError, match="no readings"):
        readings_data.write_file(str(tmp_path / "readings.db"), version="1", batches={}, rows=[])


def test_a_generation_is_named_by_both_files(world, tmp_path):
    readings, pages = str(world.root / "readings.db"), str(world.root / "new_pages.db")
    both = readings_data.build_of(readings, pages)
    assert readings_data.generation_build(world.folder) == both != readings_data.build_of(readings)
    with open(os.path.join(world.folder, "readings.json"), encoding="utf-8") as f:
        assert json.load(f)["new_pages"] == new_pages.usable_build(pages)
    with pytest.raises(ValueError):
        readings_data.open_generation(world.folder, readings, world.engine.meta_mgr, world.engine.var_mgr)
