# -*- coding: utf-8 -*-
"""The second automatic transcription beside V0.8 (shared/new_readings.py): what is new, what leads
a page, and the real engine over two small indexes."""
import json
import shutil
import sqlite3
import time

import pytest

pytest.importorskip("tantivy")

from shared import new_readings as nr  # noqa: E402
from tests.responsa_index_fixture import build, engine as make_engine, uid  # noqa: E402

MS = "990000000110205171"
P1, P2, P3 = uid(11, 1), uid(11, 2), uid(11, 3)
ELSEWHERE = uid(19, 1)       # a page V0.8 does not have: no text for it in readings.db


def _generation(folder, texts):
    if not (folder / nr.DB_DIRNAME).exists():
        folder.mkdir(parents=True, exist_ok=True)
        built = build(str(folder.parent / f"{folder.name}-index"), [(MS, 11, 1, "שלום xbreakx עליכם")])
        shutil.copytree(f"{built}/tantivy_db", folder / nr.DB_DIRNAME)
    con = sqlite3.connect(folder / nr.TEXTS_FILENAME)
    con.execute("create table readings(uid text primary key, batch text, text text)")
    con.executemany("insert into readings values(?,?,?)", texts)
    con.commit()
    con.close()
    (folder / nr.META_FILENAME).write_text(json.dumps(
        {"batches": {"1": {"added": "2026-11"}, "2": {"added": "2026-12"}}}), encoding="utf-8")
    return folder


@pytest.fixture
def served(tmp_path, monkeypatch):
    folder = _generation(tmp_path / "gen", [(P1, "1", "שָׁלוֹם [....] עליכם"), (P2, "2", "ברוך"), (P3, "2", "אחר")])
    monkeypatch.setenv(nr.SWITCH_ENV, "1")
    monkeypatch.setenv(nr.DIR_ENV, str(folder))
    monkeypatch.setattr(nr, "_open", {})
    return nr.open_readings()


def _row(u, **more):
    return {"uid": u, "display": {"id": MS, "source": "V0.8"}, "snippet": "a", "full_text": "t", **more}


def test_opening_the_readings_does_not_read_them_through(served, monkeypatch):
    """Each search on the website opens the file anew, and it is gigabytes: reading it all took many seconds."""
    path = f"{served.folder}/{nr.META_FILENAME}"
    with open(path, encoding="utf-8") as f:
        meta = json.load(f)
    with open(path, "w", encoding="utf-8") as f:
        json.dump({**meta, "pages": 3}, f)          # as every generation made now says
    asked = []

    def traced(*args, _connect=sqlite3.connect, **kwargs):
        con = _connect(*args, **kwargs)
        con.set_trace_callback(asked.append)
        return con
    monkeypatch.setattr(nr.sqlite3, "connect", traced)
    opened = nr.Readings(served.folder)
    of_texts = [sql for sql in asked if "FROM readings" in sql]
    assert of_texts and all(sql.endswith("LIMIT 1") for sql in of_texts), of_texts
    assert opened.count == served.count == 3         # said by the one, counted for the other


def test_a_reading_of_a_batch_without_a_date_is_left_out(served, monkeypatch):
    monkeypatch.delitem(served.batches, "2")
    assert set(served.get_many([P1, P2, P3])) == {P1}
    assert [r["uid"] for r in nr.merge([_row(P1)], [_row(P2)], served)] == [P1]


def test_only_what_v08_did_not_find_is_new(served):
    rows = nr.merge([_row(P1), _row(P3)], [_row(P2, snippet="א xbreakx *ב*"), _row(P1), _row(ELSEWHERE)], served)
    got = {r["uid"]: r["reading"]["in"] for r in rows}
    assert got == {P1: "both", P2: "new", P3: "v08"}
    by = {r["uid"]: r for r in rows}
    assert by[P1]["full_text"].startswith("שָׁלוֹם") and by[P1]["display"]["source"] == nr.SOURCE
    assert by[P3]["display"]["source"] == "V0.8" and by[P3]["full_text"] == "t"
    assert by[P2]["snippet"] == "א … *ב*"
    assert rows[0]["uid"] == P1       # first in V0.8's list, and the tie is V0.8's


def test_a_page_stands_where_the_better_of_its_texts_puts_it(served):
    """A page with no reading is not pushed below every page that was found in both texts."""
    none = [uid(12, n) for n in range(1, 4)]                      # pages with no reading
    rows = nr.merge([_row(u) for u in (none[0], none[1], P1, none[2], P3)], [_row(u) for u in (P2, P3, P1)], served)
    assert [r["uid"] for r in rows] == [none[0], P2, none[1], P3, P1, none[2]]
    # Alone, each text's results keep their order.
    assert [r["uid"] for r in nr.merge([_row(P3), _row(none[0]), _row(P1)], [], served)] == [P3, none[0], P1]
    assert [r["uid"] for r in nr.merge([], [_row(P3), _row(P1)], served)] == [P3, P1]


@pytest.mark.parametrize("cut, clean", [("akx ה *ב*", "ה *ב*"), ("x ה *ב*", "ה *ב*"), ("*ב* ה xbre", "*ב* ה"),
                                        ("*ב* xbreakx ה", "*ב* … ה"), ("*ב* ה", "*ב* ה")])
def test_the_break_word_is_never_shown_even_cut(cut, clean):
    assert nr.shown(cut) == clean


def test_a_capped_search_calls_nothing_new(served):
    rows = nr.merge([_row(P1)], [_row(P2)], served, capped=True)
    from shared.editions_search import group_results
    assert not any(nr.is_new(r) for r in group_results(rows, [])) and len(rows) == 2


def test_the_searchs_note_stays_on_the_first_row(served):
    rows = nr.merge([_row(P3, responsa_warning="w"), _row(P1)], [_row(P1)], served, order=lambda out: out[::-1])
    assert rows[0]["uid"] == P1 and rows[0]["responsa_warning"] == "w"
    assert "responsa_warning" not in rows[1]


def test_filters_by_what_was_added_since_a_month(served, monkeypatch):
    """A reader who was last here in November asks for November's and all that came after."""
    assert nr.filter_values() == ("new", "new:2026-12", "new:2026-11")
    rows = nr.merge([], [_row(P1), _row(P2)], served)
    from shared.editions_search import group_results, matched_in, offers_matched_in
    assert not offers_matched_in(rows) and not any(nr.is_new(r) for r in rows)
    rows = group_results(rows, [])
    assert offers_matched_in(rows)
    assert [r["uid"] for r in rows if matched_in(r, "new:2026-12")] == [P2]
    assert {r["uid"] for r in rows if matched_in(r, "new:2026-11")} == {P1, P2}
    from web.pages import search_editions as se
    from shared.genizah_translations import TRANSLATIONS
    monkeypatch.setattr(se, "get_language", lambda: "he")
    monkeypatch.setattr(se, "tr", lambda t: TRANSLATIONS[t])
    assert se.matched_in_filter_label("new:2026-11") == "תוצאות חדשות מנובמבר 2026"
    # Two batches of one month are one choice; a release's full date is read by its month.
    monkeypatch.setitem(served.batches, "3", {"added": "2026-12-28"})
    assert nr.filter_values() == ("new", "new:2026-12", "new:2026-11")
    assert sum(matched_in(r, "new") for r in rows) == 2


def test_switch_off_or_generation_broken_serves_nothing(served, monkeypatch, tmp_path):
    payload = {"kind": "search", "method": "execute_search", "arguments": {"mode": "literal"}}
    assert nr.reads_new(payload) and nr.reading_for(P1)["added"] == "2026-11"
    monkeypatch.setenv(nr.DIR_ENV, str(tmp_path / "none"))
    assert nr.open_readings() is None and nr.filter_values() == () and nr.reading_for(P1) is None
    monkeypatch.setenv(nr.DIR_ENV, served.folder)
    monkeypatch.setenv(nr.SWITCH_ENV, "0")
    assert not nr.reads_new(payload)


@pytest.mark.parametrize("change", [{"mode": "Title"}, {"mode": "Catalog"}, {"corpus_scope": "local"},
                                    {"max_rows": 20}, {"sources": "editions"}])
def test_searches_that_leave_the_readings_out(served, change):
    assert not nr.reads_new({"kind": "search", "method": "execute_search",
                             "arguments": {"mode": "literal", **change}})


def test_phrase_in_a_pointed_text():
    text = "אמר\nשָׁלוֹם־עֲלֵי?כֶם"
    m = nr.phrase_pattern("שלום ‖ עליכם").search(text)
    assert m.group(0) == "שָׁלוֹם־עֲלֵי?כֶם"
    assert not nr.contains("שלום [....] עליכם", "שלום עליכם")     # never across a lacuna
    from web.hit_marks import phrase_marked_html
    assert phrase_marked_html(text, "שלום עליכם").count("highlight-term") == 1


def test_which_text_leads_a_page():
    reading = {"text": "חדש לגמרי", "batch": "1", "added": "2026-11"}
    lead = nr.is_default
    assert lead(reading, "ישן", edition_leads=False)
    assert not lead(reading, "ישן", edition_leads=True)
    assert not lead(None, "ישן", edition_leads=False)
    # the text that holds what was searched for
    assert lead(reading, "ישן", edition_leads=True, phrase="חדש")
    assert not lead(reading, "חדש", edition_leads=True, edition_has_phrase=True, phrase="חדש")
    assert not lead(reading, "ישן", edition_leads=False, phrase="ישן")


def test_midrash_dicta_credits_midrash_and_says_what_dicta_changed():
    from shared.transcription_credits import page_citation, resolve_transcription_credit
    info = nr.version_info({"text": "x", "added": "2026-12"})
    for lang, month in (("en", "December 2026"), ("he", "דצמבר 2026")):
        credit = resolve_transcription_credit(info, lang=lang)
        assert credit.credits_midrash and "MiDRASH-Dicta" in credit.heading and month in credit.heading
        cited = page_citation(info, lang=lang).text
        for text in ("\n".join(credit.all_lines()), cited):
            assert "Stoekl Ben Ezra" in text and "zenodo.17734473" in text
            assert "CC BY 4.0" in text and "Gemini 3.8 Flash" in text
        assert month in cited


def test_the_stored_source_is_not_what_a_reader_sees():
    from shared.transcription_credits import shown_source_name
    assert [shown_source_name(s) for s in ("V0.8", "V0.7", nr.SOURCE, "FGP", None)] == [
        "MiDRASH-v0.8", "MiDRASH-v0.7", "MiDRASH-Dicta", "FGP", ""]


def test_the_real_engine_over_both_indexes(tmp_path, monkeypatch):
    """The research worker's step: a phrase V0.8 misreads is found, folded points and all."""
    texts = [(MS, 11, 1, "שלום עליכם רבותי"), (MS, 11, 2, "שלוס עליכם רבותי")]
    built = build(str(tmp_path / "new"), [(MS, 11, 2, "שלום עליכם xbreakx רבותי")])
    gen = _generation(tmp_path / "gen", [(P2, "2", "שָׁלוֹם עליכם [....] רבותי")])
    shutil.rmtree(gen / nr.DB_DIRNAME)
    shutil.copytree(f"{built}/{nr.DB_DIRNAME}", gen / nr.DB_DIRNAME)
    main = make_engine(build(str(tmp_path / "old"), texts))
    monkeypatch.setenv(nr.SWITCH_ENV, "1")
    monkeypatch.setenv(nr.DIR_ENV, str(gen))
    monkeypatch.setattr(nr, "_open", {})

    def search(q):
        args = {"query_str": q, "mode": "literal", "gap": 0, "corpus_scope": "genizah"}
        rows = main.execute_search(**args)
        return nr.search_beside(main.meta_mgr, main.var_mgr, "execute_search", args, rows, False)
    assert {r["uid"]: (r.get("reading") or {}).get("in") for r in search("שלום עליכם")} == {P1: None, P2: "new"}
    assert {r["uid"]: (r.get("reading") or {}).get("in") for r in search("עליכם רבותי")} == {P1: None, P2: "v08"}


def test_a_search_of_starred_words_only_is_ordered_by_its_matches(tmp_path, monkeypatch):
    """The page V0.8 alone has the word on ten times comes before the one both have it on once."""
    many = " ".join(["שלום"] * 10)
    built = build(str(tmp_path / "new"), [(MS, 11, 2, "שלום רבותי")])
    gen = _generation(tmp_path / "gen", [(P2, "2", "שָׁלוֹם רבותי")])
    shutil.rmtree(gen / nr.DB_DIRNAME)
    shutil.copytree(f"{built}/{nr.DB_DIRNAME}", gen / nr.DB_DIRNAME)
    main = make_engine(build(str(tmp_path / "old"), [(MS, 11, 1, many), (MS, 11, 2, "שלום רבותי")]))
    monkeypatch.setenv(nr.SWITCH_ENV, "1")
    monkeypatch.setenv(nr.DIR_ENV, str(gen))
    monkeypatch.setattr(nr, "_open", {})
    args = {"query_str": "שלו*", "mode": "Responsa", "gap": 0, "corpus_scope": "genizah",
            "responsa_options": {"responsa_mode": True}}
    alone = main.execute_search(**args)
    assert [r["uid"] for r in alone] == [P1, P2]
    alone[0]["responsa_warning"] = "said once"
    rows = nr.search_beside(main.meta_mgr, main.var_mgr, "execute_search", args, alone, False)
    assert [(r["uid"], (r.get("reading") or {}).get("in")) for r in rows] == [(P1, None), (P2, "both")]
    assert not any("_matches" in r for r in rows)
    assert [r.get("responsa_warning") for r in rows] == ["said once", None]


def _found(where, *editions, **more):
    from shared.editions_search import group_results
    row = _row(P1, reading={"batch": "1", "added": "2026-11", "in": where}, **more)
    return group_results([row], [
        {"uid": f"ED:{kind}:1", "group_key": P1, "display": {"id": MS, "source": kind.upper()}, "edition": {
            "uid": f"ED:{kind}:1", "kind": kind, "version": f"{kind}_1", "span": [0, 1], **extra}}
        for kind, extra in editions])[0]


def test_what_a_scholarly_edition_already_had_is_not_new(served):
    """FGP held the passage: the result named the reading alone, and was called new."""
    from shared.editions_search import matched_in as passes
    from web.pages.search_editions import matched_source_names
    from shared.edition_search_text import SOURCE_FGP
    assert SOURCE_FGP == "fgp"
    fgp = _found("new", ("fgp", {}))
    assert not nr.is_new(fgp) and not passes(fgp, nr.FILTER_NEW)
    assert set(matched_source_names(fgp)) == {nr.SOURCE, "FGP"}
    alone = _found("new")
    assert nr.is_new(alone) and nr.is_new(alone, "2026-10") and nr.is_new(alone, "2026-11") and not nr.is_new(alone, "2026-12")
    assert matched_source_names(alone) == [nr.SOURCE]
    assert matched_source_names(_found("both")) == [nr.SOURCE, "MiDRASH-v0.8"]
    assert matched_source_names(_found("v08")) == ["MiDRASH-v0.8"]


def test_nothing_is_called_new_when_the_editions_were_not_searched(served):
    row = _found("new")
    nr.not_known_new([row])
    assert not nr.is_new(row)


def test_a_search_of_the_automatic_texts_only_calls_nothing_new(served):
    """Also a result saved from one: the editions were never asked, and one may have the match."""
    from web.pages.search_editions import apply_matched_in_filter
    row = _row(P1, reading={"batch": "1", "added": "2026-11", "in": "new"})
    assert not nr.is_new(row)
    assert apply_matched_in_filter([row], nr.FILTER_NEW) == [row]     # a filter kept from before hides nothing


def test_every_automatic_text_that_matched_is_named_on_the_card(served, monkeypatch):
    from web.pages.search_editions import matched_in
    assert matched_in(_found("both")).endswith("MiDRASH-Dicta, MiDRASH-v0.8")
    assert matched_in(_row(P2)).endswith("MiDRASH-v0.8")      # a search of the automatic texts only
    monkeypatch.setenv(nr.SWITCH_ENV, "0")
    assert matched_in(_row(P2)) is None                        # without the readings: as before


def test_a_pointed_text_is_marked_where_the_pattern_marks_nothing():
    from web.pages.search_results import highlight_full_text_html
    text, plain = "וְהוּא רַחוּם יְכַפֵּר עון", "והוא רחום יכפר"
    marked, stopped = highlight_full_text_html(text, "zzz", [plain])
    assert marked == '<span class="highlight-match">וְהוּא רַחוּם יְכַפֵּר</span> עון' and not stopped


# --- found by the review of 2026-12-23 ------------------------------------------------------

@pytest.mark.parametrize("damage", ["empty index", "no table", "undated batch"])
def test_a_damaged_generation_is_not_served(tmp_path, monkeypatch, damage):
    folder = _generation(tmp_path / "gen", [(P1, "9" if damage == "undated batch" else "1", "א")])
    if damage == "empty index":
        shutil.rmtree(folder / nr.DB_DIRNAME)
        (folder / nr.DB_DIRNAME).mkdir()
    if damage == "no table":
        con = sqlite3.connect(folder / nr.TEXTS_FILENAME)
        con.execute("drop table readings")
        con.commit()
        con.close()
    monkeypatch.setenv(nr.SWITCH_ENV, "1")
    monkeypatch.setenv(nr.DIR_ENV, str(folder))
    monkeypatch.setattr(nr, "_open", {})
    assert nr.open_readings() is None and nr.filter_values() == ()


@pytest.mark.parametrize("gap", [1, 3])
@pytest.mark.parametrize("mode", ["literal", "fuzzy"])
def test_a_gap_never_passes_over_a_break(tmp_path, mode, gap):
    made = make_engine(build(str(tmp_path / "i"), [(MS, 11, 1, "עליכם xbreakx רבותי"), (MS, 11, 2, "עליכם מורי רבותי")]))
    try:
        found = {r["uid"] for r in made.execute_search("עליכם רבותי", mode, gap)}
    finally:
        made.close_index()
    assert found == {P2}


def test_the_responsa_gap_never_passes_over_a_break():
    import re
    from shared.responsa_match import _separator
    rx = re.compile("עליכם" + _separator(2, False) + "רבותי")
    assert rx.search("עליכם מורי רבותי") and not rx.search("עליכם xbreakx רבותי")


def test_the_card_shows_the_snippet_as_the_page_has_it(served):
    from web.export_state import _compact_search_result_row
    row = nr.merge([], [_row(P1, snippet="*שלום* xbreakx עליכם")], served)[0]
    assert row["snippet_shown"] == "*שָׁלוֹם* [....] עליכם"
    assert nr.as_written("ב *גד* ‖ ה", "א ב גָּד\nה ו") == "ב *גָּד* ‖ ה"
    assert nr.as_written("קב *גד*", "יַעֲקֹב גָּד") == "קֹב *גָּד*"          # cut inside a word
    assert nr.as_written("*אחר* לגמרי", "שלום") == "*אחר* לגמרי"       # not there: as it was found
    kept = _compact_search_result_row(row)
    assert (kept[0] if isinstance(kept, tuple) else kept)["snippet"] == row["snippet_shown"]


def test_a_hit_is_marked_where_the_page_has_alef_lamed_as_one_sign():
    from shared.snippet_hit import snippet_hit_span
    from web.hit_marks import phrase_marked_html
    page = "קאל \ufb4fשיך\nבני ישר?\ufb4f? אמרו"                     # searched as: קאל אלשיך / בני ישראל אמרו
    for snippet, hit in (("קאל *אלשיך* ‖ בני ישראל", "\ufb4fשיך"), ("אלשיך ‖ בני *ישראל* אמרו", "ישר?\ufb4f?"),
                         ("קאל *אלשיך ‖ בני* ישראל", "\ufb4fשיך\nבני")):
        start, end = snippet_hit_span(page, nr.as_written(snippet, page))
        assert page[start:end] == hit
    assert nr.as_written("\ufb4fשיך ‖ *בני* ישראל", page) == "\ufb4fשיך ‖ *בני* ישר?\ufb4f?"
    assert [page[a:b] for a, b in nr.pointed_spans(page, ["ישראל"])] == ["ישר?\ufb4f?"]
    assert [page[a:b] for a, b in nr.with_pointed(page + " אלשיך", [(20, 25)], ["אלשיך"])][0] == "\ufb4fשיך"
    assert nr.contains(page, "\ufb4fשיך", whole=True) and nr.contains("אלשיך", "\ufb4fשיך") and not nr.contains(page, "אשיך")
    assert "highlight-term" in phrase_marked_html(page, "אלשיך")


def test_a_snippet_with_many_breaks_is_answered_at_once():
    """Where the page does not hold it, a pattern with a gap for each break tried every combination, for hours,
    and the desktop froze."""
    page = "\n".join("[....]הִשָּׁבְעָה לִּי\n[....] עַל־רֹאשׁ הַמִּ[....]\nמה {(א)} וַיְהִי" for _ in range(60))
    snippet = "‖ … השבעה לי … ‖ … על־ראש המ … ‖ *מה* ויהי … ‖ … השבעה לי … על־ראש המ … עמו את"
    begun = time.monotonic()
    assert nr.as_written(snippet, page) == snippet                      # the page has an א the search text left out
    held = nr.as_written(snippet.replace("עמו את", "מה").replace("*מה* ויהי", "*מה* א ויהי"), page)
    assert held.startswith("[....]הִשָּׁבְעָה לִּי ‖ [....] עַל־רֹאשׁ הַמִּ[....]") and "*מה* {(א)} וַיְהִי" in held
    assert time.monotonic() - begun < 5


def test_a_break_reaches_the_nearest_word_that_lets_the_rest_follow():
    assert nr.as_written("*גד* … בא", "גָּד הלך בא") == "*גָּד* הלך בא"
    assert nr.as_written("*גד* … בא אל", "גָּד כבא בא עם בא אל") == "*גָּד* כבא בא עם בא אל"     # at a word's head
    far = "*גד* … בא"
    assert nr.as_written(far, "גָּד " + "לא " * 30 + "בא") == "*גָּד* …  בא".replace("…  ", "… ")
    assert nr.as_written(far, "גָּד " + "לא " * 90 + "בא") == far        # farther than a break reaches


def test_the_page_opens_on_the_text_the_search_found():
    reading = {"text": "ויאמר משה", "batch": "1", "added": "2026-11"}
    assert not nr.is_default(reading, "אמר משה", edition_leads=False, phrase="אמר")     # a word of its own first
    assert nr.is_default(reading, "ואחר", edition_leads=False, phrase="אמר")            # else inside a word
    v08 = nr.found_in({**reading, "text": "אמר"}, {"reading": {"in": "v08"}})
    assert not nr.is_default(v08, "אמר", edition_leads=False, phrase="אמר")
    assert nr.is_default(nr.found_in(reading, {"reading": {"in": "both"}}), "אמר", edition_leads=False, phrase="אמר")
    from web.hit_marks import pointed_spans
    assert pointed_spans("ויאמר אָמַר", ["אמר"]) == [(6, 11)]
    assert not nr.contains("אָמַר", "אמ", whole=True)


def test_copy_and_export_give_the_text_the_result_names(served, monkeypatch):
    from types import SimpleNamespace
    import web.state
    from web.export_service import _resolve_result_full_text
    monkeypatch.setattr(web.state, "state", SimpleNamespace(
        searcher=SimpleNamespace(get_full_text_by_id=lambda u: "V0.8 text")))
    assert _resolve_result_full_text({"uid": P2, "source": nr.SOURCE}) == "ברוך"
    assert _resolve_result_full_text({"uid": P2, "source": "V0.8"}) == "V0.8 text"
    assert nr.result_text({"uid": P2, "display": {"source": nr.SOURCE}}) == "ברוך"


def test_saved_results_of_another_generation_are_not_shown_again(served, monkeypatch):
    from web.pages import search_state as ss
    rows, plain = [_found("new")], [_row(P1)]
    assert nr.restorable(rows, nr.stamp()) and not nr.restorable(rows, "older") and not nr.restorable(rows, None)
    assert nr.restorable(plain, None)
    kept = {"search_results": rows, "search_readings": "older", "search_last_run": {"query": "x"}}
    monkeypatch.setattr(ss, "safe_user_get", lambda k, d=None: kept.get(k, d))
    monkeypatch.setattr(ss, "safe_user_set", kept.__setitem__)
    ss.drop_results_of_other_readings()
    assert kept["search_results"] == [] and kept["search_last_run"] is None
    run = type("Run", (), {"done": True, "snapshot": {
        "version": ss._SEARCH_RUN_SNAPSHOT_VERSION, "results": rows, "readings": nr.stamp()}})()
    monkeypatch.setattr(ss, "_browser_id", lambda: "b")
    monkeypatch.setattr(ss.search_runs, "get_run", lambda b, s: run)
    assert ss.get_search_active_snapshot("s")
    monkeypatch.setenv(nr.SWITCH_ENV, "0")
    assert ss.get_search_active_snapshot("s") == {}


def test_quick_view_names_the_other_texts_that_matched(monkeypatch):
    from web.pages import search_results as sr
    monkeypatch.setattr(sr, "tr", lambda t: t)
    both = [nr.SOURCE, "MiDRASH-v0.8"]
    assert sr.source_chip_text(both, nr.SOURCE) == "Also found in: MiDRASH-v0.8"
    assert sr.source_chip_text(both, "FGP") == "Source: MiDRASH-Dicta, MiDRASH-v0.8"
    assert sr.source_chip_text(["FGP"], "FGP") == ""


def test_a_translation_is_not_named_as_the_edition(served):
    from web.pages.search_editions import matched_source_names
    row = _found("both", ("pgp", {"relation": "translation", "language": "English"}))
    from shared.editions_search import is_translation
    if not any(is_translation(m.get("edition")) for m in row["members"]):
        pytest.fail("the fixture is not a translation")
    assert "PGP" not in matched_source_names(row) and any("English" in n for n in matched_source_names(row))


def test_a_failed_readings_search_leaves_the_v08_results(monkeypatch):
    def fail(*a, **k):
        raise RuntimeError("damaged")
    monkeypatch.setattr(nr, "search_beside", fail)
    assert nr.search_beside_or_alone(None, None, "execute_search", {}, ["rows"], False) == ["rows"]

    def stop(*a, **k):
        raise InterruptedError
    monkeypatch.setattr(nr, "search_beside", stop)
    with pytest.raises(InterruptedError):
        nr.search_beside_or_alone(None, None, "execute_search", {}, ["rows"], False)


# --- the second review ----------------------------------------------------------------------

def test_a_line_search_gap_never_passes_over_a_break():
    import re
    from shared.responsa_match import _line_word_separator
    rx = re.compile("עליכם" + _line_word_separator(2) + "רבותי")
    assert rx.search("עליכם מורי רבותי") and not rx.search("עליכם xbreakx רבותי")


def test_another_build_of_the_index_is_another_generation(served):
    meta = f"{served.folder}/{nr.DB_DIRNAME}/meta.json"
    with open(meta, encoding="utf-8") as f:
        text = f.read()
    with open(meta, "w", encoding="utf-8") as f:
        f.write(text + "\n")
    assert nr.Readings(served.folder).stamp != served.stamp


def test_the_mark_is_the_pointed_word_not_the_end_of_a_longer_one():
    from web.hit_marks import phrase_marked_html
    from web.pages.search_results import highlight_full_text_html, _apply_highlight_marks
    text = "ויאמר אָמַר"
    assert phrase_marked_html(text, "אמר") == 'ויאמר <span class="highlight-term">אָמַר</span>'
    # A search's own pattern marks all it matches, as in a text without points; the pointed word too.
    assert highlight_full_text_html(text, "אמר", ["אמר"])[0].endswith('<span class="highlight-match">אָמַר</span>')
    assert _apply_highlight_marks(text, ["אמר"], "אמר").count("<mark") == 2
    assert highlight_full_text_html("ויאמר אמר בּ", "(?<=וי)אמר", ["אמר"])[0].count("highlight-match") == 1
    from web.first_hit import first_hit_offset
    assert first_hit_offset(text, "אמר") == text.index("אָמַר")       # Browse scrolls to the word it marks
    regex = highlight_full_text_html(text, "(?<=וי)אמר", ["אמר"])[0]
    assert regex.startswith('וי<span class="highlight-match">אמר</span>')
    both = highlight_full_text_html("אמר אָמַר", "אמר", ["אמר"])[0]
    assert both.count("highlight-match") == 2
    assert highlight_full_text_html("ויאמר אמר", "אמר", ["אמר"])[0].count("highlight-match") == 2    # no points: as before


@pytest.mark.parametrize("edition, leads", [("ויאמר משה", True), ("אָמַר משה", False), ("א[מ]ר משה", False),
                                            ('וי"אמר משה', True), ("[ו]אמר משה", True), ('א"מר משה', False)])
def test_an_edition_with_the_words_only_inside_others_does_not_hide_the_hit(edition, leads):
    from web.components.version_selector import reading_leads
    reading = {"text": "כך אמר משה", "batch": "1", "added": "2026-11", "found": "new"}
    decision = {"eligible": True, "source": {"content": edition}, "reason": "must_contain_match",
                "must_contain_matched": True}
    assert reading_leads(reading, "", decision, None, "אמר") is leads
    assert not reading_leads(reading, "", {**decision, "reason": "search_hit"}, None, "אמר")


def test_a_match_in_the_v07_text_is_named_so(served):
    old = {"uid": P1, "display": {"id": MS, "source": "V0.7"}, "snippet": "a", "full_text": "t"}
    assert nr.matched_texts(nr.merge([old], [], served)[0]) == ["MiDRASH-v0.7"]
    assert nr.matched_texts(nr.merge([old], [_row(P1)], served)[0]) == [nr.SOURCE, "MiDRASH-v0.7"]
    assert nr.matched_texts(nr.merge([_row(P1)], [_row(P1)], served)[0]) == [nr.SOURCE, "MiDRASH-v0.8"]


def test_a_reading_that_cannot_be_read_now_gets_no_substitute(served, monkeypatch):
    from types import SimpleNamespace
    import web.state
    from web.export_service import _resolve_result_full_text
    monkeypatch.setattr(web.state, "state", SimpleNamespace(
        searcher=SimpleNamespace(get_full_text_by_id=lambda u: "V0.8 text")))
    monkeypatch.setenv(nr.SWITCH_ENV, "0")
    row = {"uid": P2, "source": nr.SOURCE, "snippet": "*ברוך* הוא"}
    assert nr.result_text(row) == "" and nr.result_text({**row, "source": "V0.8"}) is None
    assert _resolve_result_full_text(row) == "ברוך הוא"


def test_a_failure_the_engine_passes_over_is_told(tmp_path, monkeypatch):
    from shared import search_engine as se
    made = make_engine(build(str(tmp_path / "i"), [(MS, 11, 1, "שלום עליכם")]))

    def broken(*a, **k):
        raise OSError("read error")
    try:
        se.consume_last_search_cutoff()
        assert made.execute_search("שלום", "literal", 0) and "failed" not in se.peek_search_cutoff()
        line = {"responsa_mode": True}
        se.consume_last_search_cutoff()
        assert made.execute_search("|שלום", "Responsa", 0, responsa_options=line)
        assert "failed" not in se.consume_last_search_cutoff()
        monkeypatch.setattr(made.meta_mgr, "get_display_data", broken)
        assert not made.execute_search("|שלום", "Responsa", 0, responsa_options=line)
        assert se.consume_last_search_cutoff()["failed"]
        assert not made.execute_search("שלום", "literal", 0) and se.peek_search_cutoff()["failed"]
        se._note_search_cutoff(capped=True)
        assert se.consume_last_search_cutoff()["failed"]
        monkeypatch.setattr(se, "_top_hits", broken)
        made.execute_search("שלום", "literal", 0)
        assert se.consume_last_search_cutoff()["failed"]
        made.execute_search("|שלום", "Responsa", 0, responsa_options=line)
        assert se.consume_last_search_cutoff()["failed"]
    finally:
        made.close_index()
