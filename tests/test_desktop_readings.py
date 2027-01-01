# -*- coding: utf-8 -*-
"""MiDRASH-Dicta on the desktop: its data file and the index built from it (shared/readings_data.py,
desktop/readings_index.py), the main engine's search with it, the version choosers' item and default
(desktop/readings_view.py), the new-results filter (desktop/result_filters.py) and the exports' text.

Everything is given its own folder: never the real index, sidecars or profile.
"""
import json
import os
import sqlite3
import time
from types import SimpleNamespace
from unittest.mock import patch

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402

pytest.importorskip("tantivy")

from PyQt6.QtWidgets import QApplication, QComboBox, QLabel  # noqa: E402

import genizah_core  # noqa: E402
from desktop import edit_mode, readings_view, result_filters  # noqa: E402
from desktop.editions_index import EditionsIndex  # noqa: E402
from desktop.readings_index import ReadingsIndex  # noqa: E402
from shared import data_catalog, new_pages, new_readings, readings_data  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.search_engine import SearchEngine  # noqa: E402
from shared.transcription_credits import MIDRASH_V08_NAME, READING_SOURCE  # noqa: E402
from tests.responsa_index_fixture import build, engine as make_engine, uid  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
MS = "990000000010000100"
MAIN = [(MS, 100, 1, "שלום לכל אחינו"), (MS, 100, 2, "קדשך שבעו עמים"), (MS, 100, 3, "שלום רב לכם")]
P1, P2, P3 = (uid(100, n) for n in (1, 2, 3))
POINTED = "שָׁלוֹם לכל אחינו הזקנים"


def write_readings(path, second="קדשך שבעו שלום"):
    def row(n, batch, shown, searched):
        return uid(100, n), f"{MS}_{uid(100, n)}", batch, shown, searched
    return readings_data.write_file(str(path), version="2026.12.1", batches={"1": "2026-11", "2": "2026-12"}, rows=[
        row(1, "1", POINTED, "שלום לכל אחינו הזקנים"), row(2, "2", second, second)])


@pytest.fixture(scope="module")
def main_root(tmp_path_factory):
    root = build(tmp_path_factory.mktemp("readings-desktop") / "main", MAIN)
    with patch.object(Config, "BROWSE_MAP", os.path.join(root, "browse_map.pkl")):
        SearchEngine._shared_browse_map = None
        yield root
        SearchEngine._shared_browse_map = None


@pytest.fixture
def world(main_root, tmp_path, monkeypatch):
    monkeypatch.delenv(new_readings.SWITCH_ENV, raising=False)
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    write_readings(tmp_path / "readings.db")
    engine = make_engine(main_root)
    w = SimpleNamespace(engine=engine, db=str(tmp_path / "readings.db"), live=str(tmp_path / "index" / "Readings"),
                        lives=[])
    yield w
    for life in w.lives:
        life.close()
        settle(life)
    new_readings.install(None)
    engine.install_readings(None)
    engine.close_index()


def lifecycle(world, **kw):
    life = ReadingsIndex(world.engine, live_dir=world.live, inputs=world.db, **kw)
    world.lives.append(life)
    return life


def settle(life, timeout=60.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        _APP.processEvents()
        if not life.busy() and life._pending is None and life._later is None and not life._waiting_for:
            _APP.processEvents()
            return life.status
        time.sleep(0.01)
    raise AssertionError(f"not settled: {life.status} {life.reason}")


def installed(world):
    life = lifecycle(world)
    life.check()
    assert settle(life) == "ready", life.reason
    return life


def found(engine, query, **kw):
    rows = engine.execute_search(query, "literal", 0, corpus_scope="genizah", **kw)
    return {r["uid"]: (r.get("reading") or {}).get("in") for r in rows}, rows


# --- the data file ---------------------------------------------------------------------------------

def test_a_file_this_app_cannot_use_says_why(tmp_path):
    path = tmp_path / "readings.db"
    assert write_readings(path) == 2
    con = sqlite3.connect(path)
    assert readings_data._validate(con)[0] == ""
    con.execute("UPDATE meta SET value = '9' WHERE key = 'schema_version'")
    assert "schema" in readings_data._validate(con)[0]
    con.rollback()
    con.close()
    with pytest.raises(ValueError):
        readings_data.write_file(str(path), version="1", batches={"1": "soon"}, rows=[])
    with pytest.raises(ValueError, match="without a date"):
        readings_data.write_file(str(path), version="1", batches={"1": "2026-11"},
                                 rows=[("IE1_P000001_FL1", "h", "7", "a", "a")])
    assert readings_data.file_facts(str(path))["batches"] == {"1": {"added": "2026-11"}, "2": {"added": "2026-12"}}


def test_the_catalogue_reads_the_downloaded_file(tmp_path):
    folder = tmp_path / "readings_data"
    folder.mkdir()
    assert readings_data.installed_file(str(tmp_path)) != str(folder / "readings.db")
    write_readings(folder / "readings.db")
    assert readings_data.installed_file(str(tmp_path)) == str(folder / "readings.db")
    assert data_catalog.spec("readings.db").check == "shared.readings_data:_validate"


# --- the index, built here ---------------------------------------------------------------------------

def test_no_file_means_v08_alone(world):
    os.remove(world.db)
    life = ReadingsIndex(world.engine, live_dir=world.live)
    world.lives.append(life)
    with patch.object(readings_data, "installed_file", return_value=None):
        life.check()
        assert settle(life) == "unavailable"
    assert new_readings.open_readings() is None and found(world.engine, "שלום")[0] == {P1: None, P3: None}


def test_the_index_is_built_opened_and_searched_beside_v08(world):
    before = found(world.engine, "שלום")[0]
    installed(world)
    after, rows = found(world.engine, "שלום")
    assert before == {P1: None, P3: None}
    assert after == {P1: "both", P2: "new", P3: None}
    first = next(r for r in rows if r["uid"] == P1)
    assert first["display"]["source"] == READING_SOURCE and first["full_text"] == POINTED
    assert not os.path.exists(world.live + ".new") and not os.path.exists(world.live + ".prev")
    # counted, and its batches checked, once as the index was made: opening it does not read the file through
    with open(os.path.join(world.live, readings_data.META_FILENAME), encoding="utf-8") as f:
        assert json.load(f)["pages"] == new_readings.open_readings().count == 2
    # a word only V0.8 has is still found, and named so
    assert found(world.engine, "עמים")[0] == {P2: "v08"}
    # the public API's counted search does not read them
    assert "new" not in found(world.engine, "שלום", max_rows=5)[0].values()


def test_the_main_windows_line_follows_the_build(world):
    """desktop/index_rebuild_bar.py (``PreparingBar``) with the real build: every phase, and how many pages."""
    from desktop.index_rebuild_bar import PreparingBar
    from shared.index_build_progress import READINGS_WEIGHTS
    bar, ticks = PreparingBar(), []
    life = lifecycle(world)
    bar.follow(lifecycle(world), life)
    life.ticked.connect(lambda *tick: ticks.append(tick + (bar.isHidden(), bar.bar.value())))
    life.check()
    assert bar.isHidden()                                       # nothing until a build begins
    assert settle(life) == "ready", life.reason
    assert [t[:3] for t in ticks[:2]] == [("pages", 0, 0), ("pages", 0, 2)]     # as it starts; write_readings: two pages
    assert list(dict.fromkeys(t[0] for t in ticks)) == [name for name, _ in READINGS_WEIGHTS]
    assert not any(t[3] for t in ticks) and [t[4] for t in ticks] == sorted(t[4] for t in ticks)
    assert bar.lbl_msg.text() == "The improved transcriptions (MiDRASH-Dicta) are ready, and searches include them."


def test_a_second_start_opens_the_built_index_and_a_new_file_builds_another(world):
    life = installed(world)
    with patch.object(readings_data, "build_generation", side_effect=AssertionError("built again")):
        life.check()
        assert settle(life) == "ready"
        world.engine.install_readings(None)
        new_readings.install(None)
        again = lifecycle(world)
        again.check()
        assert settle(again) == "ready" and new_readings.open_readings() is not None
    life = again
    life.suspend("sidecars")
    new_readings.close_installed()
    write_readings(world.db, second="אחרת לגמרי")
    assert P2 not in found(world.engine, "שלום")[0]           # never the old index with the new texts
    life.resume("sidecars")
    assert settle(life) == "ready"
    assert P2 in found(world.engine, "אחרת")[0] and P2 not in found(world.engine, "שלום")[0]


def test_an_index_of_another_file_is_never_opened(world):
    installed(world)
    write_readings(world.db)
    with pytest.raises(ValueError):
        readings_data.open_generation(world.live, world.db, world.engine.meta_mgr, world.engine.var_mgr)


def test_the_switch_turns_it_off(world, monkeypatch):
    monkeypatch.setenv(new_readings.SWITCH_ENV, "0")
    life = lifecycle(world)
    life.check()
    assert settle(life) == "idle" and not os.path.exists(world.live)


def test_it_follows_the_scholarly_transcriptions_index(world):
    leader = EditionsIndex(world.engine, live_dir=world.live + "-editions", inputs=None)
    life = lifecycle(world, leader=leader)
    leader.suspend("main index")
    life.check()
    assert not life.busy() and life._suspended                    # the main index is being replaced
    with patch.object(leader, "check"):
        leader.resume("main index")
        assert settle(life) == "ready"
    life._worker = object()
    try:
        assert leader.busy() and not leader.passing()
    finally:
        life._worker = None
    leader.close()
    assert life._closed


def test_a_failed_search_of_the_readings_leaves_the_v08_results(world):
    installed(world)
    with patch.object(new_readings, "merge", side_effect=RuntimeError("broken")):
        assert found(world.engine, "שלום")[0] == {P1: None, P3: None}


# --- the version chooser -----------------------------------------------------------------------------

@pytest.fixture
def reading(monkeypatch):
    monkeypatch.setattr(readings_view, "reading_for", lambda u: {
        "text": POINTED, "batch": "2", "added": "2026-12"} if u == P1 else None)


def sources(combo):
    return [combo.itemData(i)["source"] for i in range(combo.count())]


def test_the_chooser_offers_the_page_s_reading_and_v08(reading):
    combo = QComboBox()
    readings_view.set_page(combo, P1)
    edit_mode.only_v08(combo)
    assert sources(combo) == [READING_SOURCE, "original"] and combo.isEnabled()
    assert combo.currentText() == MIDRASH_V08_NAME               # what is on screen until the page opens
    assert edit_mode.own_versions(combo) == []
    readings_view.set_page(combo, P2)
    edit_mode.only_v08(combo)
    assert sources(combo) == ["original"] and not combo.isEnabled()


EDITION = {"eligible": True, "source": {"content": "שלום לכל"}, "provider": "fgp"}


@pytest.mark.parametrize("decision, hit, found_as, leads", [
    (None, None, None, True),                                    # before V0.8
    (EDITION, None, None, False),                                # after an edition
    (None, "*לכל*", "v08", False),                               # the text the result was found in
    (None, "*הזקנים*", "new", True),
    (EDITION, "*הזקנים*", "new", True),                          # the edition does not have it
    ({**EDITION, "must_contain_matched": True}, "*לכל*", "both", False),
])
def test_what_the_page_opens_on(reading, decision, hit, found_as, leads):
    combo = QComboBox()
    readings_view.set_page(combo, P1, snippet=hit, pattern="x" if hit else None, found=found_as, on_hit=bool(hit))
    edit_mode.only_v08(combo)
    item = readings_view.leads(combo, MAIN[0][3], decision)
    assert bool(item) is leads
    assert combo.currentText() == (READING_SOURCE if leads else MIDRASH_V08_NAME)
    if leads:
        assert item["content"] == POINTED and item["added"] == "2026-12"


def test_a_hit_is_marked_through_the_points(reading):
    combo = QComboBox()
    readings_view.set_page(combo, P1, snippet="*שלום* לכל", pattern="שלום", on_hit=True)
    assert readings_view.marked(combo, POINTED) == "*שָׁלוֹם* לכל אחינו הזקנים"
    assert readings_view.marked(combo, "another text") is None


# --- the filter, the table and the exports ---------------------------------------------------------------

def rows():
    def row(n, where, added):
        return {"uid": uid(100, n), "members": [{"uid": uid(100, n)}], "sources": ["automatic"], "display": {},
                "reading": {"batch": "1", "added": added, "in": where}}
    return [row(1, "both", "2026-11"), row(2, "new", "2026-11"), row(3, "new", "2026-12")]


def window(results):
    w = SimpleNamespace(last_results=results, _matched_in_state_search="all", lbl_matched_in=QLabel(),
                        matched_in_combo=QComboBox())
    w._matched_in_counts = lambda: result_filters.matched_in_counts(w)
    w._refresh_matched_in_counts = lambda: result_filters.refresh_matched_in_counts(w)
    w._update_matched_in_visibility_search = lambda: result_filters.update_matched_in_visibility(w)
    return w


def test_the_filter_offers_the_new_results_since_each_month(monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    w = window(rows())
    result_filters.restore_matched_in_choice(w, "new:2026-12")
    texts = [w.matched_in_combo.itemText(i) for i in range(w.matched_in_combo.count())]
    assert texts[:4] == ["All", "New results only (2)", "New results since December 2026 (1)",
                         "New results since November 2026 (2)"]
    assert w.matched_in_combo.currentData() == "new:2026-12" == w._matched_in_state_search
    assert "December 2026" in result_filters.matched_in_status_note("new:2026-12")
    # results without a second transcription: nothing hides behind the old choice
    w.last_results = [{"uid": P1, "members": [], "sources": ["automatic"]}]
    result_filters.update_matched_in_visibility(w)
    assert w._matched_in_state_search == "all" and w.matched_in_combo.count() == 4


@pytest.mark.parametrize("value", ["new:soon", "new:2026-19", "newer", None, 5])
def test_a_damaged_saved_choice_is_all(value):
    w = window(rows())
    result_filters.restore_matched_in_choice(w, value)
    assert w._matched_in_state_search == "all"


def test_the_table_a_saved_session_and_the_exports_keep_the_reading(monkeypatch):
    import genizah_app
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    row = {**rows()[2], "display": {"source": READING_SOURCE, "id": MS}, "full_text": POINTED, "scope": "system"}
    row["members"] = [{"uid": P3, "display": {"source": READING_SOURCE}, "reading": row["reading"]}]
    text, tip = genizah_app._result_sources_cell(row)
    assert text == f"New result, {READING_SOURCE}" and "December 2026" in tip
    kept = genizah_app._session_rows([row])[0]
    assert new_readings.is_new(kept) and kept["members"][0]["reading"] == row["reading"]
    # its text, never the main index's under its name
    assert genizah_app._page_text_for_export(row, lambda u: "V0.8") == POINTED
    assert genizah_app._page_text_for_export({**row, "full_text": ""}, lambda u: "V0.8") == ""


def test_browse_asks_for_the_word_places_of_the_readings_own_text(monkeypatch):
    """The text Browse draws has its hits between stars; the places are found by the text without them."""
    import genizah_app
    asked = []
    monkeypatch.setattr(genizah_app.word_places, "show_browse_text", lambda win, text: asked.append(text))
    for name in ("apply_line_numbered_text", "apply_find_highlight", "sync_marks_legend_button"):
        monkeypatch.setattr(genizah_app, name, lambda *a, **k: None)
    win = SimpleNamespace(_browse_mark_search_hits=lambda t: "*שָׁלוֹם* לכל", _browse_markers_are_ours=lambda t: True,
                          browse_text=None, _browse_reveal_hit=lambda *a, **k: None,
                          browse_find_input=SimpleNamespace(text=lambda: ""))
    genizah_app.GenizahGUI._browse_display_version_text(win, POINTED)
    assert asked == [POINTED]


@pytest.mark.parametrize("style", ["fusion", "windows11"])
def test_both_names_stay_whole_in_the_narrowest_chooser(style):
    from PyQt6.QtWidgets import QStyleFactory
    from desktop.browse_toolbar import VersionList
    if style.lower() not in [k.lower() for k in QStyleFactory.keys()]:
        pytest.skip("not a style of this system")
    combo, look = VersionList(), QStyleFactory.create(style)
    combo.setStyle(look)
    for name in ("MiDRASH-Dicta", "MiDRASH-v0.8"):
        combo.addItem(name, {})
    for row in (0, 1):
        combo.setCurrentIndex(row)
        combo.resize(combo.minimumSizeHint())
        assert combo.shown_text() == combo.currentText()
    combo.deleteLater()


# --- pages MiDRASH has no transcription of (shared/new_pages.py) --------------------------------------

P4 = uid(100, 4)
FOURTH = "דף רביעי שלא תועתק"


def write_new_page(path, text=FOURTH):
    return new_pages.write_file(str(path), made_from=new_pages.MADE_FROM, version="2027.1.1", batches={"1": "2027-01"},
                                rows=[(P4, f"{MS}_{P4}", "1", text, text)])


def test_a_new_page_comes_and_goes_with_its_file(world, tmp_path):
    life = installed(world)
    assert world.engine.page_count(MS) == 3 and P4 not in found(world.engine, "רביעי")[0]
    life.suspend("sidecars")
    new_pages.close_installed()
    write_new_page(tmp_path / "new_pages.db")
    life.resume("sidecars")
    assert settle(life) == "ready", life.reason
    assert found(world.engine, "רביעי")[0] == {P4: "new"}
    assert world.engine.get_browse_page(MS, p_num=4)["text"] == FOURTH and world.engine.page_count(MS) == 4
    life.suspend("sidecars")                                  # closed, its page goes at once
    new_pages.close_installed()
    assert world.engine.page_count(MS) == 3
    os.remove(tmp_path / "new_pages.db")
    life.resume("sidecars")
    assert settle(life) == "ready", life.reason
    assert found(world.engine, "רביעי")[0] == {} and P2 in found(world.engine, "שלום")[0]


@pytest.fixture
def only(monkeypatch):
    reading = {"text": FOURTH, "batch": "1", "added": "2027-01", "source": "Dicta", "only": True}
    monkeypatch.setattr(readings_view, "reading_for", lambda u: reading if u == P4 else None)
    return {"p_num": 4, "uid": P4, "text": FOURTH, "full_header": f"{MS}_{P4}", "fl_id": "1004", "reading": reading}


def test_the_chooser_of_a_new_page_has_its_reading_alone(only):
    combo = QComboBox()
    readings_view.set_page(combo, P4)
    edit_mode.only_v08(combo)
    assert sources(combo) == ["Dicta"] and combo.itemText(0) == "Dicta" and not combo.isEnabled()
    assert readings_view.leads(combo, FOURTH)["content"] == FOURTH and readings_view.on_screen(combo)
    by_dana = readings_view.credited(combo, {"source": "user", "author": "Dana"})
    assert by_dana == {"source": "user", "author": "Dana", "of": {"source": "Dicta", "added": "2027-01"}}
    assert readings_view.credited(combo, {"source": "pgp"}) == {"source": "pgp"}
    combo.clear()
    combo.addItem(MIDRASH_V08_NAME, {"source": "original"})               # filled before the page was known
    readings_view.offer(combo)
    assert sources(combo) == ["Dicta"]


def test_the_whole_manuscript_the_desk_and_another_page_name_it(only, monkeypatch):
    from desktop import all_pages, page_versions, reading_desk_text
    from shared.reading_desk_model import ReadingDeskEntry, ReadingDeskState
    own = {"p_num": 1, "uid": P1, "text": MAIN[0][3], "full_header": f"{MS}_{P1}", "fl_id": "1001"}
    meta = SimpleNamespace(get_meta_for_id=lambda _s: ("X 1", ""), nli_cache={})
    win = SimpleNamespace(current_browse_sid=MS, meta_mgr=meta,
                          searcher=SimpleNamespace(get_full_manuscript=lambda _s: [own, only]))
    assert [all_pages.page_name(p).endswith("\u00b7 Dicta") for p in all_pages.gather(win)] == [False, True]
    desk = ReadingDeskState(entries=[ReadingDeskEntry(sys_id=MS, shelfmark="X 1", pages=[own, only])])
    drawn, _raw = reading_desk_text.desk_text_html(desk, shown=None, document={}, tr=str)
    assert drawn.count("\u00b7 Dicta") == 1
    for source in ("original", "MiDRASH-Dicta"):
        assert page_versions.same_version({"source": source, "name": source}, MS, 4, only) == (FOURTH, "Dicta")
    assert page_versions.same_version({"source": "original"}, MS, 1, own)[1] == MIDRASH_V08_NAME
