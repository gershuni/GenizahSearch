# -*- coding: utf-8 -*-
"""Corrections to MiDRASH's transcriptions (shared/text_corrections.py), over a small index built by the real
Indexer. Every manuscript and text here is invented."""
import json
import os
import sqlite3
from unittest.mock import patch

import pytest

from shared import text_corrections as tc
from shared.config import Config
from shared.passage_builder import build_index
from shared.passage_index import open_index
from shared.passage_normalize import norm_stream_fast
from shared.passage_parallels import PassageSearcher
from shared.passage_search import record_letters
from shared.search_engine import SearchEngine
from shared.transcription_credits import PUBLISHED_SOURCE
from tests.responsa_index_fixture import build, uid
from tests.responsa_index_fixture import engine as make_engine
from tests.test_lab_stop_reports_cut_off import COMPOSITION, FILLER, PHRASE, lab  # noqa: F401

A, B, C = "990000000010000100", "990000000020000100", "990000000030000100"
FOREIGN = "ויאמר המלך הגדול אל עבדיו הנאמנים"
OLDER = FOREIGN + " בנוסח ישן"
PAGES = [
    (A, 100, 1, "שלום לכל אחינו\nקדשך שבעו עמים\n" + FOREIGN),
    (A, 100, 2, "עמוד שני של הספר"),
    (B, 200, 1, "תחילת הדף הנכון\n" + FOREIGN + "\nסוף הדף הנכון"),
    (B, 200, 2, FOREIGN),
    (B, 200, 3, "דף אחרון ברשומה"),
    (C, 300, 1, FOREIGN + "\nעד עצמאי של החיבור"),
]
CORRECTED = [(A, 100, 1), (B, 200, 1), (B, 200, 2)]


def header(sys_id, ie, p):
    return f"{sys_id}_{uid(ie, p)}"


def correction(sys_id, ie, p, text, piece=FOREIGN, source="V0.8"):
    at = text.index(piece)
    return tc.page_correction(header(sys_id, ie, p), source, text, [(at, at + len(piece), "another manuscript", "2027-01")])


@pytest.fixture(scope="module")
def corpus(tmp_path_factory):
    root = build(tmp_path_factory.mktemp("corrections"), PAGES, [(B, 200, 2, OLDER)])
    browse = patch.object(Config, "BROWSE_MAP", os.path.join(root, "browse_map.pkl"))
    browse.start()
    SearchEngine._shared_browse_map = None
    engine = make_engine(root)
    yield engine
    engine.close_index()
    SearchEngine._shared_browse_map = None
    browse.stop()


@pytest.fixture
def file(tmp_path, monkeypatch):
    """Puts a corrections file in force: ``file(pages)``; ``file(None)``: takes it away."""
    path = tmp_path / "text_corrections.db"
    monkeypatch.setenv(tc.ENV_DB_PATH, str(path))
    monkeypatch.delenv(tc.SWITCH_ENV, raising=False)
    tc.reset_text_corrections()

    def put(pages):
        if pages is None:
            path.unlink()
        else:
            tc.write_file(str(path), version="2027.1.1", pages=pages)
        tc.reset_text_corrections()
        return path
    yield put
    tc.reset_text_corrections()


@pytest.fixture
def corrected(corpus, file):
    file(everything())
    return corpus


def everything():
    texts = {page[:3]: page[3] for page in PAGES}
    return [correction(*page, texts[page]) for page in CORRECTED] + [
        correction(B, 200, 2, OLDER, piece=OLDER, source="V0.7")]


def found(engine, query, mode="literal", gap=0, **more):
    return sorted({row["uid"] for row in engine.execute_search(query, mode, gap, **more)})


def everywhere(value):
    """Every string of a result row."""
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, (list, tuple)):
        return [s for v in value for s in everywhere(v)]
    return [value] if isinstance(value, str) else []


# --- a page's text ------------------------------------------------------------------------------

def test_a_removed_piece_becomes_a_mark_and_the_rest_stays_code_point_for_code_point():
    text = "אָב" + "גד\nנוסף זר\tהוז"
    page = tc.page_correction(header(A, 100, 1), "V0.8", text, [(text.index("נוסף"), text.index("\t"), "x", "2027-01")])
    done = page.apply(text)
    assert tc.shown(done.text) == "אָב" + "גד\n[…]\tהוז" and done.original == text
    assert len(tc.shown(done.text)) == len(done.text)


def test_the_mark_is_a_word_of_its_own_inside_a_line():
    text = "אבגדהו"
    done = tc.page_correction(header(A, 100, 1), "V0.8", text, [(2, 4, "x", "2027-01")]).apply(text)
    assert tc.shown(done.text) == "אב […] הו"


def test_an_index_that_keeps_line_ends_otherwise_holds_the_same_text():
    text = "שלום \r\n  לכל\n" + FOREIGN
    page = correction(A, 100, 1, text)
    assert tc.shown(page.apply("שלום\nלכל\n" + FOREIGN).text) == "שלום\nלכל\n[…]"


def test_another_text_is_left_as_it_is():
    page = correction(A, 100, 1, PAGES[0][3])
    assert page.apply(PAGES[0][3].replace("שלום", "שלם")) is None and page.apply("") is None


def test_every_place_moves_with_its_letter():
    text = "אב נוסף גד זר הו"
    done = tc.page_correction(header(A, 100, 1), "V0.8", text, [(3, 7, "x", "2027-01"), (11, 13, "x", "2027-01")]).apply(text)
    for at, ch in enumerate(text):
        if not (3 <= at < 7 or 11 <= at < 13):
            assert done.text[done.place(at)] == ch
    assert done.text[done.place(3):done.place(7, end=True)] == f"[{tc.MARK}]"
    assert done.slice(0, len(text)) == done.text


# --- searches -----------------------------------------------------------------------------------

@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
def test_a_removed_piece_is_not_found_and_the_right_manuscript_is(corpus, file, mode):
    before = found(corpus, "המלך הגדול", mode)
    assert {uid(100, 1), uid(200, 1), uid(200, 2), uid(300, 1)} <= set(before)
    file(everything())
    assert found(corpus, "המלך הגדול", mode) == [uid(300, 1)]


@pytest.mark.parametrize("query, gap, pages", [
    ("שבעו עמים", 0, [uid(100, 1)]),                      # what stays is found as before
    ("סוף הדף הנכון", 0, [uid(200, 1)]),
    ("עמוד שני", 0, [uid(100, 2)]),
    ("הנכון סוף", 0, []),                                 # not across a removed piece, whatever the gap
    ("הנכון סוף", 9, []),
    ("עמים עמוד", 0, []),                                 # nor over a page break
    ("עמים עמוד", 9, []),
    ("הנאמנים עמוד", 0, []),
    ("הנכון דף", 9, []),                                  # a page removed whole, between two that stay
])
def test_words_are_not_joined_over_a_removed_piece(corrected, query, gap, pages):
    assert found(corrected, query, "literal", gap) == pages


LINES = {"responsa_mode": True}


@pytest.mark.parametrize("query, before, after", [
    ("שלום | קדשך", [uid(100, 1)], [uid(100, 1)]),        # lines that stay are found as before
    ("תחילת [|1] סוף", [uid(200, 1)], []),                # the line between them was removed
    ("עמים [|1] עמוד", [uid(100, 1)], []),                # a page's end, before the next page
])
def test_a_line_gap_does_not_pass_over_a_removed_piece(corpus, file, query, before, after):
    assert found(corpus, query, "Responsa", responsa_options=LINES) == before
    file(everything())
    assert found(corpus, query, "Responsa", responsa_options=LINES) == after


def test_lines_a_removed_piece_brought_together_are_not_next_to_each_other(corpus, file):
    """A piece of several lines, from the middle of one line to the middle of another."""
    text = PAGES[0][3]
    file([tc.page_correction(header(A, 100, 1), "V0.8", text, [
        (text.index("לכל"), text.index("שבעו"), "another manuscript", "2027-01")])])
    assert found(corpus, "שלום | הגדול", "Responsa", responsa_options=LINES) == []      # "שלום […] שבעו עמים"
    assert found(corpus, "עמים | הגדול", "Responsa", responsa_options=LINES) == [uid(100, 1)]


@pytest.mark.parametrize("between, matches", [("[כל]", True), ("[חדש]", True), (f"[{tc.MARK}]", False)])
def test_a_line_query_with_brackets_does_not_pass_over_one_either(between, matches):
    """Such a query is checked on the text with its brackets, and the mark stands inside a pair of them."""
    from shared.responsa import _parse_line_break_query
    from shared.responsa_match import compile_line_groups
    groups, gaps = _parse_line_break_query("[שלום] [3] עולם | כאן")
    check = compile_line_groups(groups, gaps, LINES, None, query_has_brackets=True).compile_check()
    assert bool(check.search(f"[שלום] {between} עולם\nכאן")) == matches


def test_nothing_a_search_returns_holds_the_mark(corrected):
    rows = [row for query in ("שבעו עמים", "עמוד שני", "הנכון", "דף אחרון")
            for row in corrected.execute_search(query, "literal", 9)]
    rows += corrected.execute_search("הדף | הדף", "literal", 0) + corrected.execute_search("שלום |", "literal", 0)
    rows += (corrected.search_composition_logic("תחילת הדף הנכון שלום לכל אחינו קדשך שבעו עמים", 3, 50, "literal") or {})["main"]
    assert any("[…]" in s for row in rows for s in everywhere(row))
    assert not any(tc.MARK in s for row in rows for s in everywhere(row))
    assert not any(piece in s for piece in ("המלך", "עבדיו") for row in rows
                   if row["uid"] != uid(300, 1) for s in everywhere(row))


def test_a_match_after_a_removed_piece_is_marked_where_it_stands(corrected):
    for row in corrected.execute_search("סוף הדף", "literal", 0):
        if row.get("page_highlights"):
            shown = corrected.get_full_text_by_id(row["page_highlights"][0]["uid"])
            start, end = row["page_highlights"][0]["span"]
            assert shown[start:end] == "סוף הדף"
        assert "*סוף הדף*" in row["snippet"]


def test_parallels_search_reads_the_corrected_texts(corpus, file):
    query = FOREIGN
    before = corpus.search_composition_logic(query, 3, 50, "literal")["main"]
    assert len({row["uid"] for row in before}) > 1
    file(everything())
    after = corpus.search_composition_logic(query, 3, 50, "literal")["main"]
    assert {row["raw_header"].split("_")[0] for row in after} == {C}


@pytest.mark.parametrize("mode", ["Shelfmark", "Title"])
def test_a_result_of_a_catalogue_search_shows_a_removed_piece_as_the_page_does(corrected, mode):
    rows = corrected._execute_metadata_search("x", mode, sys_ids=[A, B, C])
    texts = [s for row in rows for s in everywhere(row)]
    assert any("\u2026" in s for s in texts) and not any(tc.MARK in s for s in texts)


@pytest.fixture
def store(monkeypatch):
    """This visitor's storage of the website."""
    import web.export_state
    import web.joins_lab_storage
    kept = {}
    for module in (web.export_state, web.joins_lab_storage):
        monkeypatch.setattr(module, "safe_user_get", lambda key, default=None: kept.get(key, default))
        monkeypatch.setattr(module, "safe_user_set", lambda key, value: kept.update({key: json.loads(json.dumps(value))}) or True)
    return kept


def test_results_kept_from_before_a_correction_do_not_come_back(corpus, file, store, monkeypatch):
    """The rows of Parallels Search are grouped: their own id is the manuscript's."""
    monkeypatch.setattr(type(corpus.meta_mgr), "get_part_for_folio", lambda *_a: None, raising=False)
    from web import export_state as kept
    rows = corpus.search_composition_logic(FOREIGN, 3, 50, "literal")["main"]
    grouped = [r for r in corpus.group_pages_by_manuscript(rows) if r["raw_header"].startswith((A, B))]
    assert grouped and tc.restorable(grouped, None)
    mine = {"search_fingerprint": "f"}

    def keep(results):
        kept.set_parallels_export(results=results, filtered=[], meta=mine)
        kept.set_search_export(results=results, query="q")
        return kept.get_parallels_export(), kept.get_search_export()
    assert all(keep(grouped))
    file(everything())
    assert not tc.restorable(grouped, None)
    assert kept.get_parallels_export() is None and kept.get_search_export() is None
    assert kept.recover_richer_parallels_rows([], [], mine) == ([], [], False)
    saved = {"results": grouped, "filtered": [], "text": "q", "corrections": None}
    assert tc.without_corrected(saved, "results", "filtered") == {**saved, "results": []}
    assert all(keep(grouped)), "rows found with these corrections are kept as before"
    others = [r for r in corpus.group_pages_by_manuscript(rows) if r["raw_header"].startswith(C)]
    assert tc.restorable(others, None) and tc.without_corrected({"results": others}, "results") == {"results": others}


def test_results_kept_from_before_a_correction_was_withdrawn_do_not_come_back(corpus, file, store, monkeypatch):
    """By a later file or an empty one, and with no file or the switch off: the pages it had changed are not known."""
    from web import export_state as kept
    path = file(everything())
    rows = corpus.search_composition_logic(FOREIGN, 3, 50, "literal")["main"]
    assert rows
    saved = {"results": rows, "text": "q", "corrections": tc.stamp()}
    kept.set_search_export(results=rows, query="q")
    assert tc.without_corrected(saved, "results") == saved and kept.get_search_export()

    def gone():
        return (tc.without_corrected(saved, "results") == {**saved, "results": []} and kept.get_search_export() is None
                and tc.restorable([], saved["corrections"]))
    file(everything()[:1])
    assert gone()
    file([])
    assert gone()
    monkeypatch.setenv(tc.SWITCH_ENV, "0")
    tc.reset_text_corrections()
    assert tc.stamp() is None and gone()
    monkeypatch.delenv(tc.SWITCH_ENV)
    os.remove(path)
    tc.reset_text_corrections()
    assert tc.stamp() is None and gone()
    assert tc.restorable(rows, None)


def test_the_joins_lab_searches_again_where_the_corrections_are_others(corpus, file, store):
    from web import joins_lab_storage as lab_storage

    def keep():
        lab_storage.persist_results_snapshot(anchor_sys_id=A, raw_text_candidates=[{"sys_id": B, "full_text": FOREIGN}], vs_candidates=[],
                                             vs_on=True, vs_anchor_sid=A, enrichment={})
        return lab_storage.read_results_snapshot()
    assert keep()["raw_text_candidates"] and lab_storage.read_results_snapshot()["too_many"] is False
    file(everything())
    again = lab_storage.read_results_snapshot()
    assert again["too_many"] is True and FOREIGN not in json.dumps(again, ensure_ascii=False) and again["vs_on"] is True
    assert keep()["raw_text_candidates"]


def test_the_desktop_keeps_with_its_results_the_corrections_they_were_found_with():
    """The session file and the desktop's older history entries (genizah_app.py)."""
    source = open(os.path.join(os.path.dirname(__file__), "..", "genizah_app.py"), encoding="utf-8").read()
    assert source.count("without_corrected(") == 4 and source.count("corrections_stamp()") == 5
    assert "'corrections': getattr(self, '_results_corrections', None)," in source
    assert "'corrections': getattr(self, '_comp_corrections', None)," in source


def test_an_update_waits_for_a_search_that_still_reads_the_file(tmp_path, monkeypatch):
    pytest.importorskip("PyQt6")
    from desktop import data_update
    waits, tries = [], []
    monkeypatch.setattr(data_update.time, "sleep", waits.append)

    def change(free_at):
        tries.append(1)
        if len(tries) < free_at:
            raise PermissionError("open")
    data_update.while_in_use(lambda: change(3))
    assert len(tries) == 3 and len(waits) == 2
    tries.clear()
    with pytest.raises(PermissionError):
        data_update.while_in_use(lambda: change(99))
    assert len(tries) == 5


def test_after_an_update_the_new_file_is_in_force(corpus, file):
    pytest.importorskip("PyQt6")
    from desktop.data_update import read_again
    path = file(everything()[:1])
    old = tc.stamp()                                   # a running search read the old file again
    tc.write_file(str(path), version="2027.1.2", pages=everything())
    assert tc.stamp() == old
    read_again("text_corrections.db")
    assert tc.stamp() not in (old, None) and len(tc.current().by_uid) == len(CORRECTED)


def test_words_at_a_tear_are_looked_for_in_the_corrected_texts(corpus, file):
    places = [{"side": "left", "line": 0, "words": "ויאמר המלך", "back": False}]

    def manuscripts():
        return {sys_id for row in corpus.search_torn_lines(places) for sys_id in (A, B, C) if sys_id in row["raw_header"]}
    assert manuscripts() == {A, B, C}
    file(everything())
    assert manuscripts() == {C}
    row, = corpus.search_torn_lines([{"side": "left", "line": 0, "words": "סוף הדף", "back": False}])
    assert row["raw_header"] == header(B, 200, 1) and not any(tc.MARK in s or "המלך" in s for s in everywhere(row))


def test_the_lab_search_reads_the_corrected_texts(lab, file):  # noqa: F811
    """The Lab's index is another one; its texts are read the same way."""
    head, body = "99" + "0" * 16 + "_IE0_P0_FL0", f"{COMPOSITION}\n{FILLER} 0"
    texts = [lab.lab_searcher.doc(address).get_first("content") for _score, address in
             lab.lab_searcher.search(lab.lab_index.parse_query('unique_id:"IE0_P0_FL0"', ["unique_id"]), 5).hits]
    assert texts == [body]
    before = {row["uid"] for row in lab.lab_search(PHRASE)}
    assert "IE0_P0_FL0" in before
    # The parser of page ids takes no page 0; the correction is made as the tool makes it, then named after the page.
    page = tc.page_correction("990000000000000000_IE1_P000001_FL1", "V0.8", body, [(0, len(COMPOSITION), "another manuscript", "2027-01")])
    assert page.apply(body).text.startswith("[")
    path = file([page])
    corrections = tc.read_file(str(path))
    corrections.by_uid = {"IE0_P0_FL0": corrections.by_uid["IE1_P000001_FL1"]}
    with patch.object(tc, "current", lambda: corrections):
        assert {row["uid"] for row in lab.lab_search(PHRASE)} == before - {"IE0_P0_FL0"}
        main = lab.lab_composition_search(COMPOSITION)["main"]
        assert main and head not in {row["raw_header"] for row in main}


# --- a page and a manuscript ----------------------------------------------------------------------

def test_every_way_to_a_text_gives_the_corrected_one(corrected):
    text = "תחילת הדף הנכון\n[…]\nסוף הדף הנכון"
    assert corrected.get_full_text_by_id(uid(200, 1)) == text
    # (a manuscript's first page shares its header with the document of the whole manuscript)
    assert corrected.get_full_text_by_header(header(B, 200, 1)).startswith(text)
    assert corrected.get_full_text_by_header(header(B, 200, 2)) == "[…]"
    assert corrected.get_page_readings(uid(200, 1)) == [text]
    assert corrected.get_page_readings(uid(200, 2)) == ["[…]", "[…]"]
    assert corrected.get_browse_page(B, p_num=1)["text"] == text
    assert [p["text"] for p in corrected.get_full_manuscript(B)] == [text, "[…]", "דף אחרון ברשומה"]
    assert list(corrected.page_texts(A)) == ["שלום לכל אחינו\nקדשך שבעו עמים\n[…]", "עמוד שני של הספר"]


def test_the_original_stays_readable(corrected):
    assert tc.published_text(uid(200, 1)) == PAGES[2][3]
    assert tc.published_text(uid(200, 2)) == FOREIGN
    assert tc.published_text(uid(300, 1)) is None and tc.published_text("IE1_P000001_FL1") is None


def test_a_corrected_page_is_named_so_where_several_pages_are_shown(corrected, monkeypatch):
    """All pages, the Reading Desk of both apps and the exports name a page's text by one note."""
    from types import SimpleNamespace

    from shared.new_readings import page_note
    named = " \u00b7 MiDRASH-v0.8 (Corrected)"
    whole = corrected.get_full_manuscript(B)
    assert [page_note(p) for p in whole] == [named, named, ""]
    assert page_note(SimpleNamespace(full_header=header(B, 200, 1), reading=None), lambda t: f"<{t}>") == " \u00b7 MiDRASH-v0.8 (<Corrected>)"

    desk = pytest.importorskip("desktop.reading_desk_text")
    entry = SimpleNamespace(sys_id=B, shelfmark="B", pages=whole, sources=[], chosen="")
    html, _lines = desk.desk_text_html(SimpleNamespace(entries=[entry], pgpid=None), shown=None, document={}, tr=str)
    assert html.count("MiDRASH-v0.8 (Corrected)") == 2 and "Page 1 \u00b7 MiDRASH-v0.8 (Corrected)" in html

    monkeypatch.setenv(tc.SWITCH_ENV, "0")
    tc.reset_text_corrections()
    assert [page_note(p) for p in whole] == ["", "", ""]


def test_the_documents_of_several_pages_keep_their_pages_in_place(corrected):
    """In every document of the two indexes, each page's place holds that page's corrected text."""
    seen = 0
    for searcher, index in ((corrected.searcher, corrected.index), (corrected.seam_searcher, corrected.seam_index)):
        assert isinstance(searcher, tc.CorrectingSearcher)
        for _score, address in searcher.search(index.parse_query("*"), 200).hits:
            doc = searcher.doc(address)
            raw = (doc["boundaries"] or [""])[0]
            content = doc["content"][0]
            assert FOREIGN[:20] not in content or C in (doc["full_header"] or [""])[0] or C in raw
            if not raw:
                continue
            for b in json.loads(raw):
                whole = [p.text for p in corrected.searcher.pages.corrected(tc.current(), b["uid"], b["source"])
                         ] if b["uid"] in tc.current().by_uid else corrected.searcher.pages.texts(b["uid"], b["source"])
                at = b.get("offset", 0)
                piece = content[b["start"]:b["end"]]
                piece = piece[:-1] if piece.endswith("\n") else piece
                assert whole and whole[0][at:at + len(piece)] == piece
                seen += 1
            if "cut" in doc.to_dict():
                assert doc["cut"][0] in {b["start"] for b in json.loads(raw)}
    assert seen > 8


# --- whether corrections are in force ---------------------------------------------------------------

def test_without_a_file_or_switched_off_the_texts_are_as_published(corpus, file, monkeypatch):
    assert tc.current() is None and corpus.get_full_text_by_id(uid(200, 1)) == PAGES[2][3]
    file(everything())
    first = tc.stamp()
    assert first and "[…]" in corpus.get_full_text_by_id(uid(200, 1))
    monkeypatch.setenv(tc.SWITCH_ENV, "0")
    tc.reset_text_corrections()
    assert tc.stamp() is None and corpus.get_full_text_by_id(uid(200, 1)) == PAGES[2][3]
    monkeypatch.delenv(tc.SWITCH_ENV)
    file([])                                      # every correction withdrawn
    assert tc.stamp() not in (None, first) and corpus.get_full_text_by_id(uid(200, 1)) == PAGES[2][3]


def test_a_correction_made_for_another_text_is_not_applied(corpus, file):
    file([correction(B, 200, 1, "טקסט אחר\n" + FOREIGN)])
    assert corpus.get_full_text_by_id(uid(200, 1)) == PAGES[2][3]
    assert uid(200, 1) in found(corpus, "המלך הגדול") and tc.current().unplaced
    assert tc.published_text(uid(200, 1)) is None
    # Nothing was taken out of what is shown, so no credit says so: not the page's, not an export's.
    from shared.transcription_credits import corrected_note, reading_credit_lines, shown_info
    assert shown_info(None, uid(200, 1)) is None and corrected_note(uid(200, 1)) == ""
    assert reading_credit_lines([{"uid": uid(200, 1)}]) == [] and tc.touches(uid(200, 1))
    file(everything())                            # and a file made for this text is in force with its credits
    assert shown_info(None, uid(200, 1)) == {"corrected": True} and corrected_note(uid(200, 1))
    assert len(reading_credit_lines([{"uid": uid(200, 1)}])) == 1


@pytest.mark.parametrize("damage", [
    "UPDATE meta SET value = '9' WHERE key = 'schema_version'",
    "DELETE FROM meta WHERE key = 'build_id'",
    "UPDATE pages SET uid = 'x'",
    "UPDATE pages SET source = 'V9'",
    "DELETE FROM cuts",
    "UPDATE cuts SET \"end\" = start",
    "UPDATE cuts SET page = 99",
    "DROP TABLE cuts",
])
def test_a_file_this_app_cannot_use_changes_nothing(corpus, file, damage):
    path = file([correction(B, 200, 1, PAGES[2][3])])
    con = sqlite3.connect(path)
    assert tc._validate(con)[0] == ""
    con.execute(damage)
    con.commit()
    assert tc._validate(con)[0]
    con.close()
    tc.reset_text_corrections()
    assert tc.current() is None and corpus.get_full_text_by_id(uid(200, 1)) == PAGES[2][3]


def test_the_tool_refuses_a_piece_that_is_no_text():
    for start, end in ((3, 3), (-1, 2), (0, 99), (4, 5)):
        with pytest.raises(ValueError):
            tc.page_correction(header(A, 100, 1), "V0.8", "שלום לכל", [(start, end, "x", "2027-01")])
    with pytest.raises(ValueError):
        tc.page_correction(header(A, 100, 1), "V0.8", "שלום לכל", [(0, 4, "x", "2027-01"), (2, 6, "x", "2027-01")])


# --- letter by letter -------------------------------------------------------------------------------

def letters(n, salt):
    out, x = [], 987_654_321 + salt
    for _ in range(n):
        x = (x * 1_103_515_245 + 12_345) & 0x7FFFFFFF
        out.append(chr(0x5D0 + (x >> 7) % 22))
    return "".join(out)


def words(stream):
    return " ".join(stream[i:i + 5] for i in range(0, len(stream), 5))


class Texts:
    """The engine's part in the letter-level search: a page's shown text by its header."""

    def __init__(self, pages):
        self.pages = pages

    def get_full_text_by_header(self, head):
        done = tc.current() and tc.current().corrected(head.split("_", 1)[1], "V0.8", self.pages[head])
        return tc.shown(done.text) if done else self.pages[head]


@pytest.fixture(scope="module")
def passages(tmp_path_factory):
    own, other, tail = words(letters(100, 1)), words(letters(100, 2)), words(letters(100, 3))
    pages = {header(A, 100, 1): f"{own}\n{other}\n{tail}", header(C, 300, 1): f"{other}\n{words(letters(60, 4))}",
             header(B, 200, 2): other}
    pages.update({f"99{n:08d}_IE{n}_P000001_FL{n}": words(letters(200, 50 + n)) for n in range(400, 412)})
    folder = str(tmp_path_factory.mktemp("letters"))
    build_index(list(pages.items()), folder, partitions=2, apply_hygiene=False)
    index = open_index(folder)
    yield index, pages, own, other, tail
    index.close()


def test_the_letter_level_search_does_not_find_a_removed_piece(passages, file):
    index, pages, own, other, tail = passages
    search = PassageSearcher(index=index, text_fetcher=Texts(pages))

    def heads(text):
        return {row["raw_header"] for row in search.search_composition_logic(text, 5, 50, "literal")["main"]}
    foreign, whole = header(A, 100, 1), header(B, 200, 2)
    assert heads(other) == {foreign, whole, header(C, 300, 1)}
    file([correction(A, 100, 1, pages[foreign], other), correction(B, 200, 2, pages[whole], other)])
    assert heads(other) == {header(C, 300, 1)}
    assert heads(own) == {foreign} and heads(tail) == {foreign}


def test_a_passage_after_a_removed_piece_is_shown_where_it_stands(passages, file):
    index, pages, own, other, tail = passages
    head = header(A, 100, 1)
    search = PassageSearcher(index=index, text_fetcher=Texts(pages))
    file([correction(A, 100, 1, pages[head], other)])
    row, = search.search_composition_logic(tail, 5, 50, "literal")["main"]
    marked = row["text"].split("*")[1]
    assert norm_stream_fast(marked) in norm_stream_fast(own + tail)
    assert norm_stream_fast(tail) in norm_stream_fast(marked) and other[:11] not in row["text"]
    record = next(n for n in range(index.n_records) if index.record_id(n) == head)
    kept = norm_stream_fast(own + tail)
    assert record_letters(index, record) == kept
    for start, end in row["page_windows"]:
        assert kept[start:end] in norm_stream_fast(tail)


def test_a_letter_level_index_of_another_text_is_left_as_it_is(passages, file):
    index, pages, _own, other, _tail = passages
    head = header(A, 100, 1)
    file([correction(A, 100, 1, "א" + pages[head], other)])
    record = next(n for n in range(index.n_records) if index.record_id(n) == head)
    assert record_letters(index, record) == index.stream(record) and tc.current().unplaced


# --- the version choosers, and what other files quote ------------------------------------------------

CORRECTED_NAMES = ("MiDRASH-v0.8 (Corrected)", "MiDRASH-v0.8 (מתוקן)")   # in the language the app is in


@pytest.mark.parametrize("page, versions", [((B, 200, 1), 2), ((C, 300, 1), 1)])
def test_the_desktop_chooser_has_the_published_text_of_a_corrected_page(corrected, page, versions):
    QtWidgets = pytest.importorskip("PyQt6.QtWidgets")
    from desktop import edit_mode, readings_view
    app = QtWidgets.QApplication.instance() or QtWidgets.QApplication([])   # noqa: F841 - held while used
    combo = QtWidgets.QComboBox()
    readings_view.set_page(combo, uid(*page[1:]))
    edit_mode.only_v08(combo)
    held = [combo.itemData(i) for i in range(combo.count())]
    assert len(held) == versions and combo.isEnabled() is (versions > 1)
    assert combo.currentText() in (CORRECTED_NAMES if versions > 1 else ("MiDRASH-v0.8",))
    assert held[combo.currentIndex()]["source"] == "original"             # the page opens on the corrected text
    assert edit_mode.own_versions(combo) == []
    if versions > 1:
        assert [v["content"] for v in held if v["source"] == PUBLISHED_SOURCE] == [PAGES[2][3]]
    # What a citation of the text on show credits: that it is corrected, or the published text, or another's.
    assert readings_view.credited(combo, None) == ({"source": "original", "corrected": True} if versions > 1 else None)
    edition = {"source": "pgp"}
    assert readings_view.credited(combo, edition) is edition
    if versions > 1:
        combo.setCurrentIndex(next(i for i, v in enumerate(held) if v["source"] == PUBLISHED_SOURCE))
        assert readings_view.credited(combo, None) is None


def test_a_corrected_text_is_credited_as_corrected(corrected):
    """MiDRASH's licence asks that a change to its text be indicated."""
    from shared.transcription_credits import (
        corrected_note, page_citation, reading_credit_lines, resolve_transcription_credit, shown_info,
    )
    ours, others = uid(200, 1), uid(300, 1)
    for lang, word in (("en", "corrected by Dicta"), ("he", "בתיקון דיקטה")):
        note = corrected_note(ours, lang)
        assert "[…]" in note and corrected_note(others, lang) == ""
        for shown in (None, {"source": "V0.8", "is_original": True}):
            info = shown_info(shown, ours)
            credit = resolve_transcription_credit(info, lang=lang)
            assert credit.citation_lines[0] == note and credit.credits_midrash and len(credit.citation_lines) > 1
            assert word in page_citation(info, lang=lang).text
        for shown, page in ((None, others), ({"source": "V0.8", "published": True}, ours), ({"source": "V0.7"}, ours),
                            ({"source": "pgp", "attribution": "S. D. Goitein"}, ours)):
            info = shown_info(shown, page)
            assert info is shown and note not in resolve_transcription_credit(info, lang=lang).citation_lines
            assert word not in page_citation(info, lang=lang).text
        assert [note in line for line in reading_credit_lines([{"uid": others}, {"uid": ours}], lang=lang)] == [True]
        assert reading_credit_lines([{"uid": others}], lang=lang) == []


def test_the_plain_pages_say_that_a_text_is_corrected(corrected):
    from types import SimpleNamespace

    from shared.manuscript_record import automatic_transcription_credit
    from web import manuscript_text_page, transcription_page
    note = automatic_transcription_credit(uid(200, 1)).citation_lines[0]
    assert "[…]" in note
    for page, said in ((uid(200, 1), 1), (uid(300, 1), 0)):
        text = corrected.get_full_text_by_id(page)
        alone = transcription_page.automatic_html(text, text_cap=5000, uid=page)
        listed = manuscript_text_page._page_block(B, {"uid": page, "p_num": 1, "volume": "", "image_id": ""}, text, text_cap=5000,
                                                  library="", volumes=set())
        assert alone.count(note) == listed.count(note) == said
        shown = SimpleNamespace(uid=page, p_num=1, volume_ie="", text=text)
        whole = transcription_page.render_page(B, "X 1", shown, SimpleNamespace(read=False, value=None), [], [],
                                               text_cap=5000)[0]
        assert whole.count(note) == said


def test_the_website_s_chooser_has_both_texts_of_a_corrected_page(corrected, monkeypatch):
    import asyncio

    from nicegui import core, ui
    from nicegui.client import Client
    from nicegui.events import GenericEventArguments, handle_event
    from nicegui.testing.general import prepare_simulation

    from web.components import version_selector

    async def no_corrections_of_readers(*_):
        return [], []
    monkeypatch.setattr(version_selector, "fetch_version_menu_data_async", no_corrections_of_readers)
    prepare_simulation()
    text, shown, names = corrected.get_full_text_by_id(uid(200, 1)), [], []

    async def menu(path, published):
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(path)) as client:
            version_selector.create_version_selector(
                B, 1, text, on_version_change=lambda t, info: shown.append((t, info)), all_sources=[],
                published=published)

        async def click(element):
            for listener in list(element._event_listeners.values()):
                if listener.type == "click":
                    handle_event(listener.handler, GenericEventArguments(sender=element, client=client, args={}))
            await asyncio.sleep(0.3)
        await asyncio.sleep(0.3)
        for button in [e for e in client.elements.values() if any(isinstance(c, ui.menu) for c in e.default_slot.children)]:
            names.append(button.text)
            await click(button)
        items = [e for e in client.elements.values() if isinstance(e, ui.menu_item)]
        for e in items:
            if e.props.get("data-testid") == "version-published":
                await click(e)
        return items

    items = asyncio.run(menu("/_published_probe", tc.published_text(uid(200, 1))))
    assert len([e for e in items if e.props.get("data-testid") == "version-published"]) == 1
    assert shown[-1][0] == PAGES[2][3] and FOREIGN in shown[-1][0] and FOREIGN not in text
    assert shown[-1][1]["published"]                                     # credited as MiDRASH's own
    assert len(names) == 1 and names[0] in CORRECTED_NAMES               # the button's own text
    assert not [e for e in asyncio.run(menu("/_not_corrected_probe", None))
                if e.props.get("data-testid") == "version-published"]


def test_an_excerpt_kept_elsewhere_of_a_corrected_transcription_is_not_shown(corrected, file):
    from shared.discovery_service import DiscoveryService
    row = {"text_layer": "htr", "a_page_id": header(B, 200, 1)}
    assert DiscoveryService._of_a_corrected_text(row)
    assert not DiscoveryService._of_a_corrected_text({**row, "text_layer": "fgp"})      # a scholarly text
    assert not DiscoveryService._of_a_corrected_text({**row, "a_page_id": header(C, 300, 1)})
    file(None)
    assert not DiscoveryService._of_a_corrected_text(row)
