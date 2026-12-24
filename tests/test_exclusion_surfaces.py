# -*- coding: utf-8 -*-
"""Exclude Manuscripts is PER SURFACE: Search tab and Composition tab.

There was once ONE list. `btn_main_exclude` (Search) and
`btn_exclude` (Composition) opened the same dialog over the same
`excluded_sys_ids` / `excluded_shelfmarks` / `excluded_raw_entries` /
`exclusion_sources`, so:

  - excluding a manuscript on one surface silently excluded it on the other;
  - `_update_exclusion_display` wrote the SAME text into BOTH status labels,
    which is what hid the coupling;
  - `_reset_search` and `_reset_composition` each wiped the other's list.

The Search tab keeps the historical un-prefixed attribute names (the saved
session schema and existing readers depend on them); Composition gets the
parallel `comp_` set. Everything routes through `_excl_get` / `_excl_set`.

Qt-free where possible, in the style of
tests/test_result_dialog_highlight_persistence.py: the methods under test are
bound onto a lightweight stub and the labels are trivial fakes.
"""

import ast
import io
import os
import sys
from types import MethodType, SimpleNamespace

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from PyQt6.QtCore import QObject, QPoint, QRect, Qt
from PyQt6.QtWidgets import (QApplication, QComboBox, QLabel, QLineEdit,
                             QMainWindow, QProgressBar, QPushButton,
                             QTableWidget, QVBoxLayout, QWidget)

import genizah_app as app
import shared.session_persistence as session_persistence
from genizah_app import GenizahGUI
from shared.config import Config
from shared.exclusion_service import ExclusionSource, serialize_sources
from shared.lists_manager import ListsManager

_APP = QApplication.instance() or QApplication([])

pytestmark = pytest.mark.gui  # imports genizah_app, which imports PyQt6

APP_PY = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "genizah_app.py")


def _method_source(name):
    tree = ast.parse(io.open(APP_PY, encoding="utf-8").read())
    cls = next(n for n in tree.body
               if isinstance(n, ast.ClassDef) and n.name == "GenizahGUI")
    fn = next(n for n in cls.body
              if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
              and n.name == name)
    lines = io.open(APP_PY, encoding="utf-8").read().splitlines()
    return "\n".join(lines[fn.lineno - 1:fn.end_lineno])


class _Label:
    def __init__(self):
        self.text = ""

    def setText(self, t):
        self.text = t


class _Stub:
    _EXCLUSION_ATTRS = GenizahGUI._EXCLUSION_ATTRS
    _EXCLUSION_LABELS = GenizahGUI._EXCLUSION_LABELS
    _excl_get = GenizahGUI._excl_get
    _excl_set = GenizahGUI._excl_set
    _clear_exclusions = GenizahGUI._clear_exclusions
    _update_exclusion_display = GenizahGUI._update_exclusion_display
    set_excluded_entries = GenizahGUI.set_excluded_entries
    _remove_exclusion_source = GenizahGUI._remove_exclusion_source
    _set_exclusion_sources = GenizahGUI._set_exclusion_sources
    _item_matches_exclusion = GenizahGUI._item_matches_exclusion
    _apply_manual_exclusions = GenizahGUI._apply_manual_exclusions

    def __init__(self):
        self.excluded_raw_entries = []
        self.excluded_sys_ids = set()
        self.excluded_shelfmarks = set()
        self.exclusion_sources = []
        self.comp_excluded_raw_entries = []
        self.comp_excluded_sys_ids = set()
        self.comp_excluded_shelfmarks = set()
        self.comp_exclusion_sources = []
        self.lbl_main_exclude_status = _Label()
        self.lbl_exclude_status = _Label()
        self.saves = 0
        self.rerenders = 0
        self.meta_mgr = self

    # --- collaborators -----------------------------------------------------
    def _schedule_session_save(self):
        self.saves += 1

    def _rerender_with_exclusions(self):
        self.rerenders += 1

    def _normalize_shelfmark(self, s):
        return (s or "").strip().upper()

    def parse_header_smart(self, header):
        return (header or "").strip(), None

    def fetch_nli_data(self, sys_id):
        return None

    def _get_meta_for_header(self, header):
        return None, None, "", None

    @property
    def nli_cache(self):
        return {"99001": {}, "99002": {}, "99003": {}}


def _src(label, sys_ids):
    return ExclusionSource(label=label, source_type="file", source_id=label,
                           sys_ids=set(sys_ids), unresolved=[])


# --------------------------------------------------------------------------
# The two lists are independent
# --------------------------------------------------------------------------

def test_the_two_surfaces_have_distinct_attributes():
    s = _Stub._EXCLUSION_ATTRS["search"]
    c = _Stub._EXCLUSION_ATTRS["composition"]
    assert set(s) == set(c) == {"sources", "sys_ids", "shelfmarks", "raw"}
    assert not (set(s.values()) & set(c.values())), (
        "a shared attribute name would re-couple the two surfaces"
    )


def test_writing_one_surface_leaves_the_other_untouched():
    w = _Stub()
    w._excl_set("search", "sys_ids", {"99001"})
    w._excl_set("search", "raw", ["99001"])
    assert w._excl_get("composition", "sys_ids") == set()
    assert w._excl_get("composition", "raw") == []

    w._excl_set("composition", "sys_ids", {"99002"})
    assert w._excl_get("search", "sys_ids") == {"99001"}, (
        "the composition write must not reach the search list"
    )


def test_clearing_one_surface_leaves_the_other_intact():
    """The reported symptom: New on either tab wiped both lists."""
    w = _Stub()
    w._excl_set("search", "sys_ids", {"99001"})
    w._excl_set("search", "sources", [_src("a", {"99001"})])
    w._excl_set("composition", "sys_ids", {"99002"})
    w._excl_set("composition", "sources", [_src("b", {"99002"})])

    w._clear_exclusions("search")

    assert w._excl_get("search", "sys_ids") == set()
    assert w._excl_get("search", "sources") == []
    assert w._excl_get("composition", "sys_ids") == {"99002"}
    assert len(w._excl_get("composition", "sources")) == 1


# --------------------------------------------------------------------------
# Each surface labels only its own control
# --------------------------------------------------------------------------

def test_each_surface_writes_only_its_own_status_label():
    w = _Stub()
    w._excl_set("search", "sources", [_src("my list", {"99001", "99002"})])
    w._update_exclusion_display("search")
    assert "2" in w.lbl_main_exclude_status.text
    assert w.lbl_exclude_status.text == "", (
        "the Search tab must not relabel the Composition tab"
    )

    w2 = _Stub()
    w2._excl_set("composition", "sources", [_src("other", {"99009"})])
    w2._update_exclusion_display("composition")
    assert "1" in w2.lbl_exclude_status.text
    assert w2.lbl_main_exclude_status.text == ""


def test_an_empty_surface_clears_only_its_own_label():
    w = _Stub()
    w.lbl_main_exclude_status.setText("stale")
    w.lbl_exclude_status.setText("keep me")
    w._update_exclusion_display("search")
    assert w.lbl_main_exclude_status.text == ""
    assert w.lbl_exclude_status.text == "keep me"


# --------------------------------------------------------------------------
# set_excluded_entries
# --------------------------------------------------------------------------

def test_set_excluded_entries_defaults_to_composition():
    """Its only caller excludes a result and switches to the Composition tab."""
    w = _Stub()
    w.set_excluded_entries("99001\n99002")
    assert w._excl_get("composition", "sys_ids") == {"99001", "99002"}
    assert w._excl_get("search", "sys_ids") == set()
    assert "2" in w.lbl_exclude_status.text
    assert w.lbl_main_exclude_status.text == ""


def test_set_excluded_entries_can_target_search():
    w = _Stub()
    w.set_excluded_entries("99001", "search")
    assert w._excl_get("search", "raw") == ["99001"]
    assert w._excl_get("composition", "raw") == []


def test_set_excluded_entries_splits_ids_from_shelfmarks():
    w = _Stub()
    w.set_excluded_entries("99001\nT-S 12.123")
    assert w._excl_get("composition", "sys_ids") == {"99001"}
    assert w._excl_get("composition", "shelfmarks") == {"T-S 12.123".upper()}


# --------------------------------------------------------------------------
# The composition render path reads the COMPOSITION list
# --------------------------------------------------------------------------

def test_composition_filtering_ignores_the_search_exclusion_list():
    """A manuscript excluded only on the Search tab must still appear here."""
    w = _Stub()
    w._excl_set("search", "sys_ids", {"99001"})
    main = [{"raw_header": "99001"}, {"raw_header": "99002"}]

    kept, _appx, known = w._apply_manual_exclusions(main, {})

    assert [i["raw_header"] for i in kept] == ["99001", "99002"]
    assert known == []


def test_composition_filtering_honours_the_composition_list():
    w = _Stub()
    w._excl_set("composition", "sys_ids", {"99001"})
    main = [{"raw_header": "99001"}, {"raw_header": "99002"}]

    kept, _appx, known = w._apply_manual_exclusions(main, {})

    assert [i["raw_header"] for i in kept] == ["99002"]
    assert [i["raw_header"] for i in known] == ["99001"]


def test_item_matches_exclusion_reads_the_composition_list():
    w = _Stub()
    w._excl_set("composition", "sys_ids", {"99003"})
    assert w._item_matches_exclusion({"raw_header": "99003"}) is True
    assert w._item_matches_exclusion({"raw_header": "99002"}) is False


def test_part_items_check_their_folios_against_the_composition_list():
    w = _Stub()
    w._excl_set("composition", "sys_ids", {"99002"})
    part = {"type": "part", "sys_id": "99001", "folios": ["99002"],
            "raw_header": "99001"}
    assert w._item_matches_exclusion(part) is True


# --------------------------------------------------------------------------
# Per-source removal
# --------------------------------------------------------------------------

def test_removing_a_source_touches_one_surface_only():
    w = _Stub()
    w._excl_set("search", "sources", [_src("keep", {"99001"}), _src("drop", {"99002"})])
    w._excl_set("composition", "sources", [_src("drop", {"99003"})])

    w._remove_exclusion_source("drop", "search")

    assert [s.source_id for s in w._excl_get("search", "sources")] == ["keep"]
    assert [s.source_id for s in w._excl_get("composition", "sources")] == ["drop"]
    assert w.rerenders == 1, "the Search tab re-renders its results table"


@pytest.mark.parametrize("surface", ["search", "composition"])
def test_a_source_taken_away_leaves_nothing_of_itself_behind(surface):
    """Its ids and shelfmarks stayed in the older lists: with the last source gone the label still
    said "Excluded", and the dialog, which reads them when there are no sources, brought them back."""
    w = _Stub()
    typed = ExclusionSource("Typed", "file", "typed", {"99002"}, ["T-S 1.1"])
    w._set_exclusion_sources(surface, [_src("keep", {"99001"}), typed])
    assert w._excl_get(surface, "raw") == ["99001", "99002"] and w._excl_get(surface, "shelfmarks")

    w._remove_exclusion_source("typed", surface)
    assert w._excl_get(surface, "raw") == ["99001"] and w._excl_get(surface, "sys_ids") == {"99001"}
    assert w._excl_get(surface, "shelfmarks") == set()

    w._remove_exclusion_source("keep", surface)
    assert w._excl_get(surface, "raw") == [] and w._excl_get(surface, "sys_ids") == set()
    assert not getattr(w, GenizahGUI._EXCLUSION_LABELS[surface]).text


def test_removing_a_composition_source_does_not_rerender_the_search_table():
    w = _Stub()
    w._excl_set("composition", "sources", [_src("drop", {"99003"})])
    w._remove_exclusion_source("drop", "composition")
    assert w._excl_get("composition", "sources") == []
    assert w.rerenders == 0


# --------------------------------------------------------------------------
# Wiring the source can't drift back to a shared list
# --------------------------------------------------------------------------

def test_each_button_binds_its_own_surface():
    src = io.open(APP_PY, encoding="utf-8").read()
    assert "lambda: self.open_exclude_dialog('search')" in src
    assert "lambda: self.open_exclude_dialog('composition')" in src
    assert "clicked.connect(self.open_exclude_dialog)" not in src, (
        "a bare connect passes Qt's bool as the surface name"
    )


def test_the_dialog_reads_and_writes_one_surface():
    s = _method_source("open_exclude_dialog") + _method_source("_set_exclusion_sources")
    assert "self.excluded_sys_ids" not in s
    assert "self.exclusion_sources" not in s
    assert "self.excluded_raw_entries" not in s
    assert "_excl_get(surface" in s and "_excl_set(surface" in s


def test_the_lab_composition_path_uses_the_composition_list():
    s = _method_source("run_composition")
    assert "self._excl_get('composition', 'raw')" in s
    assert "self._excl_get('composition', 'sys_ids')" in s
    assert "self.excluded_sys_ids" not in s
    assert "self.excluded_raw_entries" not in s


def test_neither_reset_clears_the_other_surface():
    for name, own, other in (("_reset_search", "search", "composition"),
                             ("_reset_composition", "composition", "search")):
        s = _method_source(name)
        assert f"_clear_exclusions('{own}')" in s, name
        assert f"_clear_exclusions('{other}')" not in s, name
        for attr in ("self.excluded_sys_ids = set()",
                     "self.excluded_raw_entries = []",
                     "self.exclusion_sources = []"):
            assert attr not in s, f"{name} still clears the shared attribute"


# --------------------------------------------------------------------------
# Session persistence
# --------------------------------------------------------------------------

def test_the_composition_snapshot_stores_the_composition_list():
    src = io.open(APP_PY, encoding="utf-8").read()
    assert "'excluded_sys_ids': sorted(getattr(self, 'comp_excluded_sys_ids', set()))," in src
    assert "'exclusion_sources': serialize_sources(getattr(self, 'comp_exclusion_sources', []))," in src


def test_the_regular_snapshot_still_stores_the_search_list():
    src = io.open(APP_PY, encoding="utf-8").read()
    assert "'excluded_sys_ids': sorted(getattr(self, 'excluded_sys_ids', set()))," in src
    assert "'exclusion_sources': serialize_sources(getattr(self, 'exclusion_sources', []))," in src


def test_an_old_single_list_session_migrates_into_both_surfaces():
    """Sessions written before the split carry no composition exclusion keys."""
    s = _method_source("_restore_session")
    assert "self._comp_snapshot_has_own_exclusions(comp)" in s
    assert "self.comp_exclusion_sources = list(" in s
    assert "getattr(self, 'exclusion_sources', []) or [])" in s, (
        "the fallback must copy the restored SEARCH list into composition"
    )


# The legacy/post-split decision, exercised directly. The
# first version tested the VALUES, so a composition list the user had
# deliberately emptied ([] in a post-split snapshot) was read as legacy and the
# Search list was copied back over it -- re-coupling the surfaces the split had
# just separated, silently, on the next restart.

def test_a_post_split_snapshot_with_an_empty_list_is_not_treated_as_legacy():
    empty_but_deliberate = {
        'excluded_sys_ids': [],
        'excluded_shelfmarks': [],
        'excluded_raw_entries': [],
        'exclusion_sources': [],
    }
    assert GenizahGUI._comp_snapshot_has_own_exclusions(empty_but_deliberate) is True, (
        "an intentionally empty composition list must survive a restart; "
        "migrating the Search list over it re-couples the two surfaces"
    )


def test_a_pre_split_snapshot_is_treated_as_legacy():
    """Before the split, composition_search stored only these two keys."""
    legacy = {'excluded_sys_ids': ['s1'], 'excluded_shelfmarks': ['T-S 1.1']}
    assert GenizahGUI._comp_snapshot_has_own_exclusions(legacy) is False


@pytest.mark.parametrize("comp", [
    {'exclusion_sources': []},
    {'excluded_raw_entries': []},
    {'exclusion_sources': [], 'excluded_raw_entries': []},
    {'exclusion_sources': [{'id': 'x'}]},
])
def test_either_key_alone_marks_a_post_split_snapshot(comp):
    assert GenizahGUI._comp_snapshot_has_own_exclusions(comp) is True


def test_an_empty_snapshot_is_legacy():
    assert GenizahGUI._comp_snapshot_has_own_exclusions({}) is False


def test_the_composition_restore_runs_after_the_search_restore():
    """The migration reads the search list, so ordering is load-bearing. The
    search list is restored with the persistent preferences, which run first."""
    prefs = _method_source("_apply_persistent_session_preferences")
    assert "self.exclusion_sources = deserialize_sources(reg['exclusion_sources'])" in prefs
    s = _method_source("_restore_session")
    reg = s.index("self._apply_persistent_session_preferences(state)")
    comp = s.index("self.comp_exclusion_sources = list(")
    assert reg < comp


# ---------------------------------------------------------------------------
# The status label when there are exclusions but no SOURCE
# ---------------------------------------------------------------------------
#
# set_excluded_entries -- the results-table "exclude this and work on it in
# Composition" action -- fills raw/sys_ids and builds no ExclusionSource. A
# restore then called _update_exclusion_display, which blanked the label while
# the manuscripts stayed excluded: results silently filtered, nothing on screen
# saying so.

class _LabelHarness:
    _EXCLUSION_ATTRS = GenizahGUI._EXCLUSION_ATTRS
    _EXCLUSION_LABELS = GenizahGUI._EXCLUSION_LABELS

    def __init__(self):
        self.lbl_main_exclude_status = QLabel()
        self.lbl_exclude_status = QLabel()
        for surface in ("search", "composition"):
            for field, attr in self._EXCLUSION_ATTRS[surface].items():
                setattr(self, attr, [] if field in ("sources", "raw") else set())
        for name in ("_excl_get", "_excl_set", "_update_exclusion_display"):
            setattr(self, name, MethodType(getattr(GenizahGUI, name), self))


@pytest.fixture
def labels():
    return _LabelHarness()


@pytest.mark.parametrize("surface,lbl_attr", [
    ("search", "lbl_main_exclude_status"),
    ("composition", "lbl_exclude_status"),
])
def test_raw_entries_with_no_source_still_report_a_count(labels, surface, lbl_attr):
    labels._excl_set(surface, 'raw', ['T-S 1.1', 'T-S 1.2'])
    labels._update_exclusion_display(surface)
    assert labels._excl_get(surface, 'sources') == []
    assert "2" in getattr(labels, lbl_attr).text(), (
        "manuscripts are excluded; a blank label says they are not"
    )


@pytest.mark.parametrize("surface,lbl_attr", [
    ("search", "lbl_main_exclude_status"),
    ("composition", "lbl_exclude_status"),
])
def test_no_sources_and_no_raw_entries_clears_the_label(labels, surface, lbl_attr):
    getattr(labels, lbl_attr).setText("stale")
    labels._update_exclusion_display(surface)
    assert getattr(labels, lbl_attr).text() == ""


def test_the_label_fallback_still_writes_only_its_own_surface(labels):
    labels._excl_set('composition', 'raw', ['T-S 1.1'])
    labels._update_exclusion_display('composition')
    assert labels.lbl_main_exclude_status.text() == "", (
        "the raw fallback must not re-couple the two labels"
    )


def test_the_search_restore_no_longer_hand_rolls_the_fallback():
    """One fallback, in the shared helper, or the surfaces drift again. The
    Search label is restored with the Search list, on the persistent path."""
    s = _method_source("_restore_session")
    prefs = _method_source("_apply_persistent_session_preferences")
    assert "self.lbl_main_exclude_status.setText(" not in s + prefs, (
        "the restore must go through _update_exclusion_display"
    )
    assert "self._update_exclusion_display('search')" in prefs
    assert "self._update_exclusion_display('composition')" in s


# ===========================================================================
# The Search results table, driven for real
# ===========================================================================
#
# A real GenizahGUI (__new__ + QMainWindow.__init__, no app startup) with a
# real QTableWidget, driven through the entry points the UI uses. Everything
# with side effects elsewhere (disk, threads, network) is stubbed, and the
# personal-state files point into tmp_path.

A, B, C = "990000000000100001", "990000000000200002", "990000000000300003"


@pytest.fixture(autouse=True)
def _personal_state_in_tmp(tmp_path, monkeypatch):
    """No test in this file may reach the developer's own session, config,
    language or lists file."""
    monkeypatch.setattr(Config, "INDEX_DIR", str(tmp_path))
    monkeypatch.setattr(Config, "SESSION_FILE", str(tmp_path / "session.json"))
    monkeypatch.setattr(Config, "CONFIG_FILE", str(tmp_path / "config.pkl"))
    monkeypatch.setattr(Config, "LANGUAGE_FILE", str(tmp_path / "lang.pkl"))
    monkeypatch.setattr(ListsManager, "LISTS_FILE", str(tmp_path / "lists.pkl"))
    # Derived from INDEX_DIR once, at import.
    monkeypatch.setattr(session_persistence, "HISTORY_FILE",
                        str(tmp_path / "search_history.json"))


@pytest.fixture
def slot_errors(monkeypatch):
    """An exception escaping a Qt slot (a menu action's lambda) aborts the
    process unless sys.excepthook is ours. Record it, then fail the test."""
    errors = []
    monkeypatch.setattr(sys, "excepthook", lambda et, ev, tb: errors.append(ev))
    yield errors
    assert not errors, f"exception inside a Qt slot: {errors!r}"


def _res(sid, page):
    # The shape a real Genizah hit has: NO top-level sys_id -- the id lives in
    # display['id'] and in the header.
    return {
        "display": {"id": sid, "source": "V0.8", "img": str(page),
                    "shelfmark": "", "title": ""},
        "snippet": f"*word* {sid[-2:]}/{page}",
        "full_text": "text",
        "uid": f"{sid}_{page}",
        "raw_header": f"{sid}_P{page}",
        "raw_file_hl": "",
        "highlight_pattern": "word",
        "scope": "genizah",
        "score": 1.0,
    }


class _Meta:
    def __init__(self):
        self.nli_cache = {}
        self.csv_bank = {sid: {"shelfmark": f"T-S {sid[-3:]}"} for sid in (A, B, C)}

    def parse_full_id_components(self, raw_header):
        return {"sys_id": (raw_header or "").split("_")[0], "ie_id": None,
                "p_num": "1", "fl_id": None}

    def parse_header_smart(self, raw_header):
        return (raw_header or "").split("_")[0], "1"

    def get_meta_for_id(self, sid):
        return (f"T-S {sid[-3:]}", f"title {sid[-3:]}")

    def get_library_for_id(self, sid):
        return "CUL"


class _Header:
    def set_filter_active(self, col, on):
        pass

    def blockSignals(self, b):
        return False

    def setChecked(self, b):
        pass


@pytest.fixture
def window(slot_errors, monkeypatch):
    monkeypatch.setattr(app, "_resolve_display_title",
                        lambda sid, title, **k: title or "")
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    cols = dict(COL_CHECKBOX=0, COL_ACTIONS=1, COL_SYS_ID=2, COL_LIBRARY=3,
                COL_SHELF=4, COL_IMG=5, COL_TITLE=6, COL_SNIPPET=7, COL_SRC=8,
                COL_PGP=9, COL_DOMAIN=10, COL_PRINTED=11, COL_TRANSCRIPTION=12)
    for k, v in cols.items():
        setattr(w, k, v)
    w.results_table = QTableWidget()
    w.results_table.setColumnCount(13)
    w.status_label = QLabel()
    w.lbl_search_export = QLabel()
    w.lbl_main_exclude_status = QLabel()
    w.btn_domain_filter = QPushButton()
    w.btn_search = QPushButton()
    w.search_progress = QProgressBar()
    w.query_input = QLineEdit()
    w.mode_combo, w.corpus_scope_combo = QComboBox(), QComboBox()
    w.MODE_RESPONSA, w.MODE_PGP_TAGS = 2, 7         # set by the UI builder
    w.chk_search_header = _Header()
    w.meta_mgr = _Meta()
    w.export_buttons = []
    # results state
    w.last_results = []
    w.results_loaded = 0
    w.shelfmark_items_by_sid = {}
    w.title_items_by_sid = {}
    w.result_row_by_sys_id = {}
    w._res_map_by_sid = {}
    w.refinement_chain = []
    w.refinement_restrict_sys_ids = None
    w._refine_mode = False
    w._all_terms_filter = False
    w._restoring_session = False
    w.is_searching = False
    w._responsa_expanded_count = 0
    w._search_was_cancelled = False
    w.last_search_query = "word"
    w.hovered_row = -1
    w.search_thread = None
    w.searcher = None
    w.meta_loader = None
    w._pause_search = SimpleNamespace(state="idle", elapsed=lambda t: 1.0)
    w.pre_search_filters = {}
    w.pre_search_restrict_sys_ids = None
    # filter state
    w.list_filter_state = {"active": False, "mode": "in", "lists": "all"}
    w._domain_exclusions = set()
    w._has_result_domains = False
    w._result_domain_map = {}
    w._result_domain_counts = {}
    w._domain_name_map = {}
    w._post_criteria = {}
    w._post_criteria_ids = None
    w._local_filter_state_search = "all"
    w._local_filter_inactive_chip_visible = False
    w._local_file_optouts = set()
    w.results_filters = {}
    w._printed_filter_state = "all"
    w._printed_sys_ids = set()
    w._manual_transcription_sys_ids = set()
    w._pgp_pages_by_sys_id = {}
    w._measurement_fetch_complete = True
    w._matched_in_state_search = "all"
    # exclusions: the right-click set and the Search tab's list
    w.word_excluded_sys_ids = set()
    w.excluded_sys_ids = set()
    w.excluded_shelfmarks = set()
    w.excluded_raw_entries = []
    w.exclusion_sources = []
    # collaborators with side effects elsewhere (disk, threads, network)
    w._save_session = lambda: None
    w._schedule_session_save = lambda: None
    w._write_pgp_badge_cell = lambda row, sid: None
    w._update_search_row_list_indicator = lambda row, res=None: None
    w._lookup_local_filepath = lambda sid: None
    w._prime_local_filepath_cache = lambda results: None
    w._update_local_filter_visibility_search = lambda: None
    w._update_matched_in_visibility_search = lambda: None
    w._set_local_scope_strip_visible = lambda v: None
    w._add_regular_search_to_history = lambda: None
    w._notify_search_complete = lambda n, q: None
    w._update_search_within_btn = lambda: None
    w._update_refinement_strip = lambda: None
    w._update_filter_chip_bar = lambda: None
    w._emit_search_telemetry = lambda *a, **k: None
    w._emit_pgp_tag_search_telemetry = lambda *a, **k: None
    w._emit_feature_opened = lambda **k: None
    w._apply_pause_state = lambda *a: None
    # Production's enrichment start re-runs the visibility pass
    # (_launch_enrichment_workers._start -> _apply_results_table_filters).
    w._launch_enrichment_workers = (
        lambda results, defer=False: w._apply_results_table_filters())
    return w


def _row_of(w, sid):
    return [r for r in range(w.results_table.rowCount())
            if w.results_table.item(r, w.COL_SYS_ID).text() == sid]


def _visible(w, sid):
    """How many rows of manuscript *sid* show. A result filtered out or excluded before
    its batch was drawn has no row at all (GS-9: the batches draw only the kept ones)."""
    return sum(1 for r in _row_of(w, sid) if not w.results_table.isRowHidden(r))


def _hidden(w, sid):
    rows = _row_of(w, sid)
    assert rows, f"{sid} has no row"
    return [w.results_table.isRowHidden(r) for r in rows]


def _search(w, results):
    """A search landing: what start_search's worker delivers."""
    w.on_search_finished(list(results))


@pytest.fixture
def menus(monkeypatch):
    captured = []
    monkeypatch.setattr(app.QMenu, "exec",
                        lambda self, *a, **k: captured.append(self))
    return captured


def _menu_action(w, menus, row, text):
    y = w.results_table.rowViewportPosition(row) + 2
    assert w.results_table.rowAt(y) == row
    w._show_results_context_menu(QPoint(5, y))
    [act] = [a for a in menus[-1].actions() if a.text() == text]
    return act


# --------------------------------------------------------------------------
# The results menu acts on the manuscript that was clicked
# --------------------------------------------------------------------------

_SHELF_B = f"T-S {B[-3:]}"


@pytest.mark.parametrize("label,method,expected", [
    ("View Document", "_context_view_document", (B,)),
    ("Submit Correction...", "_context_submit_correction", (B, _SHELF_B)),
    ("Add Comment...", "_context_add_comment", (B, _SHELF_B)),
    ("View Corrections...", "_context_view_corrections", (B, _SHELF_B)),
    ("View Comments...", "_context_view_comments", (B, _SHELF_B)),
    ("Share Discovery...", "_context_share_discovery", (B, _SHELF_B)),
    ("Exclude this manuscript", "_exclude_word_search_result", (B, 1)),
])
def test_every_results_menu_action_receives_the_clicked_manuscript(
        window, menus, label, method, expected):
    """A Genizah hit has no top-level sys_id; the menu read only that key, so
    all seven actions received '' (a comment or correction was filed against
    document ''; the exclusion was a silent no-op)."""
    w = window
    w.last_results = [_res(A, 1), _res(B, 1)]
    w.load_next_batch()
    calls = []
    setattr(w, method, lambda *a: calls.append(a))
    _menu_action(w, menus, 1, app.tr(label)).trigger()
    assert calls == [expected], (
        f"{label!r} received {calls!r} for the row of {B}")


# --------------------------------------------------------------------------
# An exclusion hides every row of the manuscript, and nothing brings it back
# --------------------------------------------------------------------------

tr = app.tr
EXCLUDED = tr("excluded")


def _showing(visible, total, ms, excluded=0, note=""):
    """The Search status line: "T results", or "Showing V of T results" where some are hidden,
    ", in M shelfmarks" -- the shelfmarks of the whole list, which Search within searches -- then
    *note* (the expanded terms) and the excluded count."""
    if visible == total:
        line = tr("1 result") if total == 1 else tr("{} results").format(total)
    else:
        line = (tr("Showing {} of 1 result").format(visible) if total == 1
                else tr("Showing {} of {} results").format(visible, total))
    line += (", " + tr("in 1 shelfmark") if ms == 1
             else ", " + tr("in {} shelfmarks").format(ms))
    line += f" {note}" if note else ""
    return line + (f" ({excluded} {EXCLUDED})" if excluded else "")


def test_right_click_exclude_hides_every_row_of_the_manuscript(window, menus):
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(A, 2)])
    _menu_action(w, menus, _row_of(w, A)[0], tr("Exclude this manuscript")).trigger()
    assert w.word_excluded_sys_ids == {A}
    assert _visible(w, A) == 0, "'Exclude this manuscript' left a row of it visible"
    assert _visible(w, B) == 1


def test_the_printed_cycle_does_not_bring_an_excluded_row_back(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    for state in ("hide_printed", "only_printed", "all"):
        w._open_results_filter_dialog(w.COL_PRINTED)   # the header click
        assert w._printed_filter_state == state
        assert _visible(w, A) == 0, f"excluded row came back at Printed={state}"


def test_the_printed_cycle_shows_how_many_each_state_would_leave(window):
    """_printed_filter_counts / _open_results_filter_dialog: the toast
    says how many of the whole result list the new state leaves -- left off (never 0) until
    PrintedBadgeWorker has answered for these results, as 'all' itself never gets one (the
    same convention as the "Matched in" combo's own counts)."""
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    w._open_results_filter_dialog(w.COL_PRINTED)        # all -> hide_printed: not known yet
    assert w.statusBar().currentMessage() == tr("Hiding printed")
    w._printed_sys_ids = {C}
    w._printed_badges_ready = True
    w._open_results_filter_dialog(w.COL_PRINTED)        # hide_printed -> only_printed
    assert w.statusBar().currentMessage() == f"{tr('Only printed')} (1)"
    w._open_results_filter_dialog(w.COL_PRINTED)        # only_printed -> all: no count
    assert w.statusBar().currentMessage() == tr("Showing all")


def test_the_next_batch_load_does_not_bring_an_excluded_row_back(window):
    w = window
    w.last_results = [_res(A, 1), _res(B, 1), _res(A, 2), _res(C, 1)]
    w.load_next_batch(batch_size=2)
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    w.load_next_batch(batch_size=2)                     # what scrolling does
    assert w.results_table.rowCount() == 3, "the excluded later row of A was drawn (GS-9: only kept ones are)"
    assert _visible(w, A) == 0, (
        "the scroll load showed the excluded row again, or the manuscript's later row")
    assert w.status_label.text() == _showing(2, 4, 3, excluded=2)


def test_an_exclusion_holds_across_searches_until_new(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])

    _search(w, [_res(C, 1), _res(A, 5), _res(B, 2)])   # a later search
    assert _visible(w, A) == 0, "a later search showed a manuscript excluded in an earlier one"
    assert w.status_label.text() == _showing(2, 3, 3, excluded=1), (
        "the later search hides a row and its status line does not say so")

    w._reset_search()                                   # New
    assert w.word_excluded_sys_ids == set()
    _search(w, [_res(A, 1)])
    assert _visible(w, A) == 1, "New must end the exclusion"
    assert w.status_label.text() == _showing(1, 1, 1)


def test_the_status_counts_visible_rows_with_a_filter_and_an_exclusion(window):
    w = window
    w._printed_sys_ids = {C}
    w._printed_filter_state = "hide_printed"
    w.excluded_sys_ids = {A}
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    assert _visible(w, A) == 0 and _visible(w, C) == 0
    assert w.status_label.text() == _showing(1, 3, 3, excluded=1), (
        "the first number must be the rows the table shows")


# --------------------------------------------------------------------------
# The Search tab's Exclude Manuscripts list
# --------------------------------------------------------------------------

def test_editing_the_exclude_list_keeps_filtered_rows_hidden(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    w._printed_sys_ids = {C}
    w._open_results_filter_dialog(w.COL_PRINTED)        # hide_printed: C hidden
    assert _visible(w, C) == 0
    w.excluded_sys_ids = {A}
    w._rerender_with_exclusions()                       # the dialog's OK
    assert _visible(w, A) == 0
    assert _visible(w, C) == 0, "the exclude-list re-render showed a Printed-filtered row again"


def test_editing_the_exclude_list_rewrites_the_status_when_no_row_changes(window):
    """The dialog's OK always writes the summary. An id that is not in the
    table changes no row, so the visibility pass writes nothing, and the line
    would stay whatever wrote last."""
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w.status_label.setText(tr("Loaded {} items.").format(2))   # metadata finished last
    w.excluded_sys_ids = {C}                                    # not in this table
    w._rerender_with_exclusions()
    assert w.status_label.text() == _showing(2, 2, 2)


def test_the_exclude_list_applies_to_the_next_search(window):
    w = window
    w.excluded_sys_ids = {B}
    _search(w, [_res(A, 1), _res(B, 1)])
    assert _visible(w, B) == 0, "the Search tab's Exclude list did not apply to a new search"


def test_clearing_the_last_filter_rewrites_the_status(window):
    """The pass wrote its line only while a filter was active, so the line
    that counted the rows the last filter hid stayed after it was cleared."""
    w = window
    w._printed_sys_ids = {C}
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    for state, line in (("hide_printed", _showing(2, 3, 3)), ("only_printed", _showing(1, 3, 3)),
                        ("all", _showing(3, 3, 3))):
        w._open_results_filter_dialog(w.COL_PRINTED)
        assert w._printed_filter_state == state
        assert w.status_label.text() == line, f"stale status at Printed={state}"


def test_removing_the_last_exclusion_rewrites_the_status(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w.exclusion_sources = [_src("lst", {A})]
    w.excluded_sys_ids = {A}
    w._rerender_with_exclusions()                       # the dialog's OK
    assert w.status_label.text() == _showing(1, 2, 2, excluded=1)
    w._remove_exclusion_source("lst", "search")         # and its per-source remove
    assert _visible(w, A) == 1
    assert w.status_label.text() == _showing(2, 2, 2), (
        "the status still counts an exclusion that no longer exists")


# --------------------------------------------------------------------------
# The other passes and status writers
# --------------------------------------------------------------------------

def test_domain_enrichment_does_not_bring_an_excluded_row_back(window):
    w = window
    w._domain_exclusions = {"Liturgy"}                  # remembered across searches
    _search(w, [_res(A, 1), _res(B, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    w._on_domain_enrichment_loaded({A: [{"domain": "Bible"}], B: [{"domain": "Liturgy"}]})
    assert _visible(w, B) == 0
    assert _visible(w, A) == 0, "domain enrichment showed the excluded manuscript again"


def test_clearing_the_domain_filter_keeps_exclusions_and_says_so(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    w._has_result_domains = True
    w._domain_exclusions = set()                        # the Domain dialog, cleared
    w._apply_domain_exclusions()
    assert _visible(w, A) == 0
    assert w.status_label.text() == _showing(2, 3, 3, excluded=1)


def test_the_domain_filter_line_counts_visible_rows_and_the_excluded(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    w._has_result_domains = True
    w._result_domain_map = {B: ["Liturgy"], C: ["Bible"]}
    w._domain_exclusions = {"Liturgy"}                  # the Domain dialog's OK
    w._apply_domain_exclusions()
    assert _visible(w, A) == 0 and _visible(w, B) == 0
    assert w.status_label.text() == _showing(1, 3, 3, excluded=1)     # the Domains button says how many


def test_a_responsa_search_line_keeps_its_expanded_term_count(window):
    w = window
    w.word_excluded_sys_ids = {A}
    first = dict(_res(A, 1), responsa_expanded_count=4)
    _search(w, [first, _res(B, 1)])
    assert w.status_label.text() == _showing(
        1, 2, 2, excluded=1, note=tr("(searching {} expanded terms)").format(4))


def test_a_stopped_search_line_says_its_results_are_partial(window):
    w = window
    w.word_excluded_sys_ids = {A}
    w._search_was_cancelled = True                      # Stop, with results delivered
    _search(w, [_res(A, 1), _res(B, 1)])
    assert w.status_label.text() == (
        _showing(1, 2, 2, excluded=1) + f" ({tr('Partial results')})")


def test_a_tag_search_says_that_exclusions_hide_rows(window, monkeypatch):
    import shared.document_service as ds
    import shared.transcription_service as ts
    monkeypatch.setattr(ts, "get_sys_ids_with_manual_transcriptions", lambda ids: set())
    monkeypatch.setattr(ds, "get_pgp_urls_for_pgpids", lambda ids: {})
    w = window
    w.word_excluded_sys_ids = {A}                       # standing, from an earlier search
    w._on_tag_search_results("letters", [{"sys_id": A, "pgpid": 1},
                                         {"sys_id": B, "pgpid": 2}])
    assert _visible(w, A) == 0
    assert w.status_label.text() == _showing(1, 2, 2, excluded=1)       # the tag shows in its list


def test_the_all_terms_rerender_keeps_the_excluded_note(window, monkeypatch):
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    monkeypatch.setattr(app, "compute_all_terms_filter",
                        lambda chain: {f"{A}_1", f"{B}_1"})
    monkeypatch.setattr(app, "enrich_snippet_with_chain_terms", lambda s, c, q: s)
    w.refinement_chain = [object(), object()]
    w._all_terms_filter = True
    w._apply_all_terms_filter_and_rerender()
    assert _visible(w, A) == 0
    assert w.status_label.text() == (
        _showing(1, 3, 3, excluded=1) + f" ({tr('Only results with all terms')})")


def test_the_responsa_warning_stays_in_an_honest_line(window, monkeypatch):
    """A Responsa downgrade stays in the status line with the results (it
    was a 5-second flash) -- after the honest summary, which it never replaces."""
    timers = []
    monkeypatch.setattr(app.QTimer, "singleShot",
                        staticmethod(lambda ms, fn: timers.append((ms, fn))))
    w = window
    w.word_excluded_sys_ids = {A}
    first = dict(_res(A, 1), responsa_warning="too many terms")
    _search(w, [first, _res(B, 1)])
    assert not [fn for ms, fn in timers if ms == 5000]
    assert w._search_status_summary() == _showing(1, 2, 2, excluded=1) + " · too many terms"
    _search(w, [_res(A, 1), _res(B, 1)])
    assert w._search_status_summary() == _showing(1, 2, 2, excluded=1)


@pytest.mark.parametrize("then", ["tag search", "error", "New", "a search with no rows"])
def test_the_responsa_notes_go_with_their_results(window, monkeypatch, then):
    """The downgrade and the expanded-term count belong to the Responsa results: a later
    tag search's line said the previous query's downgrade."""
    import shared.document_service as ds
    import shared.transcription_service as ts
    monkeypatch.setattr(ts, "get_sys_ids_with_manual_transcriptions", lambda ids: set())
    monkeypatch.setattr(ds, "get_pgp_urls_for_pgpids", lambda ids: {})
    w = window
    w.word_excluded_sys_ids = {A}                       # standing: the tag line keeps the summary
    first = dict(_res(A, 1), responsa_warning="too many terms", responsa_expanded_count=4)
    _search(w, [first, _res(B, 1)])
    assert "too many terms" in w.status_label.text()
    if then == "tag search":
        w._on_tag_search_results("letters", [{"sys_id": A, "pgpid": 1},
                                             {"sys_id": B, "pgpid": 2}])
        assert w.status_label.text() == _showing(1, 2, 2, excluded=1)
        return
    if then == "error":
        monkeypatch.setattr(app.QMessageBox, "critical", staticmethod(lambda *a, **k: None))
        w.on_error("bad pattern")
    elif then == "New":
        w._reset_search()
    else:
        _search(w, [])
    summary = w._search_status_summary()
    assert "too many terms" not in summary, summary
    # The plain line, not "(searching 4 expanded terms)"
    assert summary == tr("{} results").format(0) + w._search_excluded_note(), summary


@pytest.mark.parametrize("finish", ["loaded", "cancelled", "already loaded"])
def test_metadata_completion_keeps_the_summary_when_rows_are_hidden(window, finish):
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    if finish == "already loaded":
        w.meta_mgr.nli_cache = {A: {}, B: {}}
        w.start_metadata_loading([A, B])
    else:
        w.meta_cached_count, w.meta_to_fetch_count, w.meta_progress_current = 0, 2, 2
        w.on_meta_finished(finish == "cancelled")
    assert w.status_label.text() == _showing(1, 2, 2, excluded=1), (
        "metadata completion replaced the line that says rows are hidden")
    if finish == "cancelled":                       # said in passing, in the window's status bar
        assert w.statusBar().currentMessage() == tr("Metadata load cancelled. Loaded {}/{}.").format(2, 2)


@pytest.mark.parametrize("writer", ["restore finished", "restore failed", "replay"])
def test_a_refinement_replay_leaves_the_summary_not_a_blank(window, monkeypatch, writer):
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    if writer == "restore finished":
        w._on_replay_for_restore_finished(set())
    elif writer == "restore failed":
        w._on_replay_for_restore_error("boom")
    else:
        monkeypatch.setattr(app, "replay_chain", lambda chain, searcher, scope, **kw: set())
        w._replay_refinement_chain()
    assert w.status_label.text() == _showing(1, 2, 2, excluded=1)


# --------------------------------------------------------------------------
# A history click keeps the standing Exclude list
# --------------------------------------------------------------------------

_HISTORY = {"domain_exclusions": [], "printed_filter": "all"}


def test_a_history_click_does_not_drop_the_current_exclude_list(window):
    w = window
    w.exclusion_sources = [_src("my list", {B})]
    w.excluded_sys_ids = {B}
    w._update_exclusion_display("search")
    label = w.lbl_main_exclude_status.text()
    w._restore_regular_search_from_state(dict(_HISTORY, excluded_sys_ids=[]), entry=None)
    _search(w, [_res(A, 1), _res(B, 1)])
    assert w.excluded_sys_ids == {B}, "the history entry replaced the Exclude list"
    assert _visible(w, B) == 0
    assert w.lbl_main_exclude_status.text() == label


def test_a_history_click_does_not_install_an_old_exclude_list(window):
    w = window
    w._restore_regular_search_from_state(dict(_HISTORY, excluded_sys_ids=[B]), entry=None)
    _search(w, [_res(A, 1), _res(B, 1)])
    assert w.excluded_sys_ids == set(), (
        "the history entry installed ids the label and the dialog know nothing of")
    assert _visible(w, B) == 1


# --------------------------------------------------------------------------
# The exclusions survive every kind of restart
# --------------------------------------------------------------------------

class _Records(list):
    def handle(self, record):
        self.append(record)


def _session_state(results=(), word=(A,), listed=(B,)):
    return {
        "version": 1,
        "regular_search": {
            "query": "word",
            "results": list(results),
            "excluded_sys_ids": list(listed),
            "excluded_raw_entries": list(listed),
            "exclusion_sources": (serialize_sources([_src("my list", set(listed))])
                                  if listed else []),
        },
        "composition_search": {},
        "word_excluded_sys_ids": list(word),
    }


@pytest.fixture
def restore(window, monkeypatch):
    """Runs the real _restore_session over `state`. It logs and swallows its
    own exceptions, so a harness gap would pass silently: fail on any."""
    import logging
    w = window
    for name in ("_update_local_filter_btn_search", "_update_local_filter_btn_composition",
                 "_update_local_filter_btn_parallels", "_honour_deferred_comp_method",
                 "_apply_default_comp_method", "_refresh_search_history",
                 "_refresh_comp_history"):
        setattr(w, name, lambda *a, **k: None)
    w._restore_comp_passage_preferences = lambda comp, absent_method=None: None
    w._passage_snapshot_must_wait = lambda comp: False
    w._display_restored_comp_snapshot = lambda comp: False
    records = _Records()
    handler = logging.Handler(level=logging.ERROR)
    handler.emit = records.handle
    app.logger.addHandler(handler)

    def run(state, restore_mode, answer=None):
        monkeypatch.setattr(app, "load_app_config", lambda: {"restore_mode": restore_mode})
        monkeypatch.setattr(session_persistence, "load_session_state", lambda: state)
        if answer is not None:
            monkeypatch.setattr(app.QMessageBox, "exec", lambda self: answer)
        w._restore_session()
        assert not records, [r.getMessage() for r in records]
        return w

    yield run
    app.logger.removeHandler(handler)


@pytest.mark.parametrize("case", ["zero-result search", "restore_mode never", "declined"])
def test_both_exclusion_sets_and_the_label_survive_a_restart(restore, case):
    if case == "zero-result search":
        w = restore(_session_state(results=()), "ask")          # nothing to restore
    elif case == "restore_mode never":
        w = restore(_session_state(results=[_res(A, 1)]), "never")
    else:
        w = restore(_session_state(results=[_res(A, 1)]), "ask",
                    answer=app.QMessageBox.StandardButton.No)
    assert w.word_excluded_sys_ids == {A}, "the right-click exclusion did not survive the restart"
    assert w.excluded_sys_ids == {B}, "the Exclude Manuscripts list did not survive the restart"
    assert "1" in w.lbl_main_exclude_status.text(), "the Exclude label says nothing is excluded"
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    assert _visible(w, A) == 0 and _visible(w, B) == 0
    assert w.status_label.text() == _showing(1, 3, 3, excluded=2)


def test_a_restored_search_hides_what_the_restored_exclusions_exclude(restore):
    w = restore(_session_state(results=[_res(A, 1), _res(B, 1), _res(C, 1)]), "always")
    assert _visible(w, A) == 0, "the replay ran before the right-click set was restored"
    assert _visible(w, B) == 0, "the replay ignored the Exclude Manuscripts list"
    assert _visible(w, C) == 1


def test_a_saved_narrowed_transcriptions_choice_is_not_restored(restore):
    """_apply_persistent_session_preferences: the Transcriptions choice
    always starts at All on a new session -- a saved narrowed 'search_sources' is never carried
    over, unlike the corpus scope beside it (still restored as saved), and this applies even
    with restore_mode='never' (persistent prefs apply whether or not the rest restores)."""
    state = _session_state(results=[_res(A, 1)])
    state["regular_search"]["search_sources"] = "translations"
    w = restore(state, "never")
    assert w._search_sources_choice == "all"


# --------------------------------------------------------------------------
# Catalogue criteria:
# saved filters come back as they run today
# --------------------------------------------------------------------------

from PyQt6.QtCore import pyqtSignal  # noqa: E402


class _IdleFilterWorker(QObject):
    """Stands in for FilterCountWorker: connected like it, never run."""
    finished = pyqtSignal(object)
    failed = pyqtSignal(str)

    def __init__(self, *a, **k):
        super().__init__()

    def start(self):
        pass


def test_a_search_saved_with_the_old_measurement_bounds_shows_no_stale_rows(restore, monkeypatch):
    """The old bounds are not restored, so the rows they found are not shown
    either -- what is shown must be what runs. The query stays, to search again."""
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    state = _session_state(results=[_res(A, 1), _res(C, 1)])
    state["pre_search_filters"] = {"include_mode": True, "width_min": 10.0, "domains": ["Bible"]}
    state["post_measurement_filters"] = {"width_min": 12.0}
    w = restore(state, "always")
    assert w.results_table.rowCount() == 0, "rows found under a filter that is no longer shown"
    assert w.pre_search_filters == {"include_mode": True, "domains": ["Bible"]}
    assert w._post_criteria == {}, "the old post-search bounds are not restored"
    assert w.query_input.text() == "word"


def test_saved_dates_become_the_period_of_copy_and_keep_their_rows(restore, monkeypatch):
    """A saved date range and "include undated" are read into Period of
    copy. The post-search criteria come back, within their sections."""
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    state = _session_state(results=[_res(C, 1)])
    state["pre_search_filters"] = {"include_mode": True, "date_from": 1000, "date_to": 1100,
                                   "include_undated": True}
    state["post_criteria"] = {"lines": {"min": 20}, "region": {"values": ["Oriental"]}}
    w = restore(state, "always")
    assert w.pre_search_filters == {"include_mode": True, "criteria": {
        "period": {"min": 1000, "max": 1100, "not_recorded": True}}}
    assert w.results_table.rowCount() == 1
    assert w._post_criteria == {"lines": {"source": "either", "min": 20}}


def test_the_catalog_and_post_search_criteria_survive_a_restart(window, restore, monkeypatch):
    """The real _save_session, then the real _restore_session."""
    saved, timers = [], []
    monkeypatch.setattr(session_persistence, "save_session_state", saved.append)
    monkeypatch.setattr(app, "load_app_config", lambda: {"restore_mode": "always"})
    monkeypatch.setattr(app.QTimer, "singleShot", staticmethod(lambda *a: timers.append(a)))
    w = window
    catalog = {"region": {"values": ["Oriental"], "mode": "except"}}
    post = {"lines": {"source": "either", "min": 20}}
    w._catalog_criteria, w._post_criteria = dict(catalog), dict(post)
    w._catalog_text_all, w._catalog_text_phrases = ["bill of sale", "ketubba"], {"bill of sale"}
    GenizahGUI._save_session(w)
    state = saved[-1]
    assert state["browse_catalog"]["criteria"] == catalog
    assert state["browse_catalog"]["text_phrases"] == ["bill of sale"]       # a list: the file is JSON
    assert "date_from" not in state["browse_catalog"], "the date range lives in the criteria"
    assert state["post_criteria"] == post
    w._catalog_criteria, w._post_criteria = {}, {}
    state["composition_search"] = {}  # this window has no composition widgets
    state.pop("active_tab", None)      # nor tabs
    restore(state, "always")
    assert (w._catalog_criteria, w._post_criteria) == (catalog, post)
    assert timers, "the restored Catalog tab lists again"


BIBLE = {"include_mode": True, "domains": ["Bible"]}
PIYYUT = {"include_mode": True, "domains": ["Piyyut"]}


def test_each_tabs_focus_search_survives_a_restart(window, restore, monkeypatch):
    """GS-13: the Search and Composition tabs save their own Focus Search, and each
    comes back to its own tab with its own lookup. The real _save_session, then the
    real _restore_session."""
    from desktop.search_scope import COMPOSITION, SEARCH, scope_of
    saved = []
    monkeypatch.setattr(session_persistence, "save_session_state", saved.append)
    monkeypatch.setattr(app, "load_app_config", lambda: {"restore_mode": "always"})
    monkeypatch.setattr(app.QTimer, "singleShot", staticmethod(lambda *a: None))
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    w = window
    w.pre_search_filters, w.comp_pre_search_filters = dict(BIBLE), dict(PIYYUT)
    GenizahGUI._save_session(w)
    assert (saved[-1]["pre_search_filters"], saved[-1]["comp_pre_search_filters"]) == (BIBLE, PIYYUT)
    # A session with a search to restore (this window's own saves none), carrying what was saved.
    state = _session_state(results=[_res(A, 1)])
    state["pre_search_filters"] = saved[-1]["pre_search_filters"]
    state["comp_pre_search_filters"] = saved[-1]["comp_pre_search_filters"]
    w.pre_search_filters, w.comp_pre_search_filters = {}, {}
    restore(state, "always")
    assert (w.pre_search_filters, w.comp_pre_search_filters) == (BIBLE, PIYYUT)
    assert scope_of(w, SEARCH).lookup_pending and scope_of(w, COMPOSITION).lookup_pending, (
        "each tab recomputes its own scope")
    assert scope_of(w, SEARCH).worker is not scope_of(w, COMPOSITION).worker


def test_old_bounds_in_the_composition_filters_keep_the_search_rows(restore, monkeypatch):
    """GS-13: with a scope per tab, the old measurement bounds in
    the Composition tab's saved filters discard only its rows: the Search tab's,
    found under its own filters, are shown."""
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    state = _session_state(results=[_res(A, 1)])
    state["pre_search_filters"] = dict(BIBLE)
    state["comp_pre_search_filters"] = {"include_mode": True, "width_min": 10.0}
    w = restore(state, "always")
    assert len(w.last_results) == 1, "the Search rows went with the Composition tab's old bounds"
    assert w.comp_pre_search_filters == {"include_mode": True}


def test_a_session_saved_before_the_split_gives_its_filters_to_search(restore, monkeypatch):
    """GS-13: a session file with the one shared Focus Search (no Composition key)
    restores it to the Search tab; Composition starts with none."""
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    state = _session_state(results=[_res(A, 1)])
    state["pre_search_filters"] = dict(BIBLE)
    w = restore(state, "always")
    assert w.pre_search_filters == BIBLE
    assert w.comp_pre_search_filters == {}


def test_the_restore_notices_outlive_session_restored(restore, monkeypatch):
    """The "Session restored" notice replaced every notice of the
    restore -- saved criteria the file cannot answer (pre-search, Catalog tab,
    post-search) dropped silently, and the "search again" lost."""
    import desktop.dialogs_filter as dialogs_filter
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")  # the messages are compared in English
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    monkeypatch.setattr(app.QTimer, "singleShot", staticmethod(lambda *a: None))
    monkeypatch.setattr(dialogs_filter, "criteria_unavailable_keys", lambda service=None: frozenset({"lines"}))
    state = _session_state(results=[_res(A, 1)])
    state["pre_search_filters"] = {"include_mode": True, "width_min": 10.0}
    state["post_criteria"] = {"lines": {"min": 20}}
    w = restore(state, "always")
    message = w.statusBar().currentMessage()
    assert message.startswith("Session restored")
    assert "Some saved filters were removed: this catalog data is not available." in message
    assert "Search again to see them." in message
    assert w._post_criteria == {}
    assert w._restore_notices is None, "after the restore, notices go straight to the status bar"


def test_the_restore_notices_are_said_even_when_the_restore_fails(window, monkeypatch):
    """A restore that stops half-way had already dropped
    criteria; its notice was discarded with the restore."""
    import desktop.dialogs_filter as dialogs_filter
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    monkeypatch.setattr(app, "FilterCountWorker", _IdleFilterWorker)
    monkeypatch.setattr(app.QTimer, "singleShot", staticmethod(lambda *a: None))
    monkeypatch.setattr(dialogs_filter, "criteria_unavailable_keys", lambda service=None: frozenset({"lines"}))
    monkeypatch.setattr(app, "load_app_config", lambda: {"restore_mode": "always"})
    state = _session_state(results=[_res(A, 1)])
    state["post_criteria"] = {"lines": {"min": 20}}
    state["active_tab"] = "0"  # a malformed saved value: the restore stops at it
    monkeypatch.setattr(session_persistence, "load_session_state", lambda: state)
    w = window
    for name in ("_update_local_filter_btn_search", "_update_local_filter_btn_composition",
                 "_update_local_filter_btn_parallels", "_honour_deferred_comp_method",
                 "_apply_default_comp_method", "_refresh_search_history", "_refresh_comp_history"):
        setattr(w, name, lambda *a, **k: None)
    w._restore_comp_passage_preferences = lambda comp, absent_method=None: None
    w._passage_snapshot_must_wait = lambda comp: False
    w._display_restored_comp_snapshot = lambda comp: False
    w.tabs = SimpleNamespace(count=lambda: 3, setCurrentIndex=lambda i: None)
    w._restore_session()
    assert w._post_criteria == {}
    assert w.statusBar().currentMessage() == (
        "Some saved filters were removed: this catalog data is not available.")


def test_a_saved_catalog_date_range_becomes_the_period(restore, monkeypatch):
    """A Catalog tab session from before the manuscript features."""
    monkeypatch.setattr(app.QTimer, "singleShot", staticmethod(lambda *a: None))
    state = _session_state()
    state["browse_catalog"] = {"date_from": 1000, "date_to": 1200, "include_undated": True,
                               "traits": {"script_places": ["Spanish"]}}
    w = restore(state, "always")
    assert w._catalog_criteria == {"period": {"min": 1000, "max": 1200, "not_recorded": True}}, (
        "the unreleased 2.2 traits are not read")


@pytest.mark.parametrize("saved,phrases", [
    ({"text_phrases": ["bill of sale"]}, {"bill of sale"}),
    ({}, {"bill of sale", "ketubba"}),          # from before the choice: what was typed was one phrase
])
def test_a_saved_descriptions_phrases_come_back_as_phrases(restore, monkeypatch, saved, phrases):
    monkeypatch.setattr(app.QTimer, "singleShot", staticmethod(lambda *a: None))
    state = _session_state()
    state["browse_catalog"] = {"text_all": ["bill of sale", "ketubba"], **saved}
    w = restore(state, "always")
    assert w._catalog_text_all == ["bill of sale", "ketubba"] and w._catalog_text_phrases == phrases


def test_post_search_criteria_hide_the_rows_they_do_not_keep(window):
    """Once computed for these results, a
    row whose manuscript the criteria do not keep is hidden."""
    w = window
    w._post_criteria = {"width": {"min": 10.0}}
    w._post_criteria_ids = frozenset({A})
    _search(w, [_res(A, 1), _res(B, 1)])
    assert _visible(w, A) == 1 and _visible(w, B) == 0
    w._post_criteria, w._post_criteria_ids = {}, None
    w._apply_results_table_filters()
    assert _visible(w, B) == 1


# --------------------------------------------------------------------------
# Export
# --------------------------------------------------------------------------

NOTHING_TO_EXPORT = ("Nothing to export: every result in the table is hidden "
                     "by a filter or an exclusion.")


def _all_hidden(w):
    _search(w, [_res(A, 1), _res(B, 1), _res(A, 2)])
    for r in range(w.results_table.rowCount()):
        w.results_table.setRowHidden(r, True)
    return w


def test_the_collector_returns_nothing_when_every_row_is_hidden(window):
    w = _all_hidden(window)
    assert w._collect_sorted_results() == [], (
        "an empty visible set was replaced by every result, excluded ones included")


@pytest.mark.parametrize("lang", ["en", "he"])
def test_export_with_every_row_hidden_says_so_and_writes_nothing(window, monkeypatch, tmp_path, lang):
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    w._exclude_word_search_result(A, _row_of(w, A)[0])
    w._exclude_word_search_result(B, _row_of(w, B)[0])
    saves, events = [], []
    monkeypatch.setattr(app.QFileDialog, "getSaveFileName",
                        staticmethod(lambda *a, **k: saves.append(a) or ("", "")))
    ok = app.QMessageBox.StandardButton.Ok
    monkeypatch.setattr(app.QMessageBox, "exec", lambda box: events.append(
        ("message", box.text(), box.button(ok).text())))
    w._emit_feature_opened = lambda **k: events.append(("opened", k))
    w._default_report_path = lambda q, name: str(tmp_path / "never.xlsx")
    w.export_results("csv")
    assert saves == [], "offered to save an export of a table whose every row is hidden"
    # The export dialog counts as opened with or without data,
    # so the guard comes after that event and before the save dialog.
    assert events == [("opened", {"dialog_name": "export"}),
                      ("message", tr(NOTHING_TO_EXPORT), tr("OK"))], (
        "the nothing-to-export message is missing, its OK button is not in the "
        "interface language, or it suppressed the export-opened event")
    if lang == "he":
        assert "\u0590" <= events[1][2][0] <= "\u05ff", events[1]


def test_the_nothing_to_export_message_has_a_hebrew_translation():
    from shared.genizah_translations import TRANSLATIONS
    assert TRANSLATIONS.get(NOTHING_TO_EXPORT), "user-visible string without a Hebrew entry"


# Guards (green before and after): the collector's other caller, and a partial view.

def test_view_result_still_opens_the_clicked_result_when_every_row_is_hidden(window):
    w = _all_hidden(window)
    opened = []
    w._show_result_dialog = lambda results, idx: opened.append((results, idx))
    res = w.last_results[1]
    w.show_full_text_for_result(res)
    [(results, idx)] = opened
    assert results[idx] is res


def test_the_collector_returns_exactly_the_visible_rows(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1), _res(C, 1)])
    w.results_table.setRowHidden(_row_of(w, B)[0], True)
    assert [r["display"]["id"] for r in w._collect_sorted_results()] == [A, C]


# --------------------------------------------------------------------------
# "Load more results": the next batch stays reachable when nothing scrolls
# --------------------------------------------------------------------------
#
# The next batch loads on a scroll to the bottom. A table whose visible rows
# fit in the window has no scroll range, so with the first batch all excluded
# ("Showing 0 of 50") nothing further could ever load.

@pytest.fixture
def load_more(window, monkeypatch):
    """The real button, installed by the method the Search tab's builder
    calls, under the table in a container laid out as the builder's, shown
    at a known size, with 20-row batches."""
    w = window
    container = QWidget()
    layout = QVBoxLayout(container)
    layout.setContentsMargins(0, 0, 0, 0)
    layout.addLayout(w._install_load_more_button())
    monkeypatch.setattr(app, "BATCH_SIZE", 20)
    container.resize(900, 400)
    container.show()
    QApplication.processEvents()
    yield w
    container.hide()


def _resize_results(w, width, height):
    """The window around the table changes size (the table is laid out)."""
    w.results_table.parentWidget().resize(width, height)
    QApplication.processEvents()


def _load_more_state(w):
    """(shown, text) once Qt has laid the rows out."""
    QApplication.processEvents()
    btn = getattr(w, "btn_load_more_results", None)
    assert btn is not None, "the Search tab has no 'Load more results' button"
    return (not btn.isHidden(), btn.text())


def _load_more_text(n):
    return tr("Load more results ({} not loaded)").format(n)


def _rows(sid, n, start=1):
    return [_res(sid, p) for p in range(start, start + n)]


def _search_in_flight(w, results):
    w.is_searching = True                   # reset_ui clears it as the run ends
    _search(w, results)


def test_the_first_batch_skips_the_excluded_results(load_more):
    """GS-9: an excluded first batch left an empty table and a count above it. The
    batch now draws the next kept results, and the line counts the whole list."""
    w = load_more
    w.excluded_sys_ids = {A}
    _search_in_flight(w, _rows(A, 20) + _rows(B, 30))
    assert {w.results_table.item(r, w.COL_SYS_ID).text() for r in range(w.results_table.rowCount())} == {B}
    assert w.results_table.rowCount() == 20 and _visible(w, B) == 20
    assert w.status_label.text() == _showing(30, 50, 2, excluded=20)
    assert w._current_result_view().remaining_after(w.results_loaded) == 10


def test_a_restore_whose_first_batch_is_excluded_draws_the_kept_ones(load_more, restore):
    w = restore(_session_state(results=_rows(A, 50) + _rows(B, 50), word=(A,), listed=()),
                "always")
    assert w.results_table.rowCount() == 50 and _visible(w, B) == 50   # the restore's first batch
    assert _load_more_state(w)[0] is False, "nothing is left to load"


def test_load_more_is_hidden_while_the_restore_runs(load_more):
    w = load_more
    _resize_results(w, 900, 3000)                           # 50 rows fit: nothing scrolls
    w.excluded_sys_ids = {A}
    w._restoring_session = True
    _search(w, _rows(A, 50) + _rows(B, 80))                 # a restore's first batch is 50
    assert w.results_table.rowCount() == 50
    assert _load_more_state(w)[0] is False
    w._restoring_session = False
    w._update_load_more_button()                            # what the restore's end does
    assert _load_more_state(w) == (True, _load_more_text(30))


def test_load_more_is_hidden_when_the_table_can_scroll(load_more):
    w = load_more
    _resize_results(w, 900, 200)
    _search_in_flight(w, _rows(B, 40))
    assert _load_more_state(w)[0] is False, "the button showed while scrolling works"
    assert w.results_table.verticalScrollBar().maximum() > 0


def test_load_more_follows_the_scroll_range_when_the_window_changes(load_more):
    """Nothing but the scroll bar's rangeChanged recomputes it on a resize."""
    w = load_more
    _resize_results(w, 900, 2000)
    _search_in_flight(w, _rows(B, 40))
    assert _load_more_state(w) == (True, _load_more_text(20))
    _resize_results(w, 900, 200)
    assert _load_more_state(w)[0] is False, "stale after the table became scrollable"
    _resize_results(w, 900, 2000)
    assert _load_more_state(w) == (True, _load_more_text(20))


def test_load_more_is_hidden_when_nothing_remains(load_more):
    w = load_more
    w.excluded_sys_ids = {A}
    _search_in_flight(w, _rows(A, 5))
    assert _load_more_state(w)[0] is False


def test_a_click_loads_exactly_one_batch_and_updates_the_count(load_more):
    w = load_more
    _resize_results(w, 900, 2000)           # no batch here ever overflows the view
    w.excluded_sys_ids = {A}
    _search_in_flight(w, _rows(A, 40) + _rows(B, 30))
    assert _load_more_state(w) == (True, _load_more_text(10))
    w.btn_load_more_results.click()
    assert w.results_table.rowCount() == 30 and w.results_loaded == 70
    assert _load_more_state(w)[0] is False
    assert w.status_label.text() == _showing(30, 70, 2, excluded=40)


class _Signal:
    def connect(self, fn):
        pass


class _IdleSearchThread:
    """Takes start_search's run and never delivers it."""

    def __init__(self, *a, **k):
        self.results_signal = self.progress_signal = self.error_signal = _Signal()

    def start(self):
        pass

    def isRunning(self):
        return False


def _start_a_search_that_never_lands(w, monkeypatch, thread_cls=_IdleSearchThread):
    """The real start_search, with a worker that delivers nothing (unless
    the test makes it)."""
    monkeypatch.setattr(app, "SearchThread", thread_cls)
    w.searcher = SimpleNamespace(parse_query_syntax=lambda q, responsa_mode=False: (None, q))
    if w.mode_combo.count() == 0:
        w.mode_combo.addItems(["literal"] * 8)
    w.mode_combo.setCurrentIndex(0)
    w.gap_input, w.exclude_input = QLineEdit(), QLineEdit()
    w.text_position_combo = QComboBox()
    w.btn_lab_mode_toggle, w.search_within_btn = QPushButton(), QPushButton()
    w._run_seq = getattr(w, "_run_seq", 0)
    w._pause_search.reset_for_run = lambda run_id, now: None
    w.query_input.setText("other")
    w.start_search()
    w._search_elapsed_timer.stop()
    assert w.results_table.rowCount() == 0 and w.is_searching
    return w.search_thread


def _five_loaded(w, monkeypatch, more=30):
    """Five rows loaded and *more* results not: the rows fit, so "Load more" shows."""
    monkeypatch.setattr(app, "BATCH_SIZE", 5)
    _search_in_flight(w, _rows(B, 5 + more))


def test_load_more_is_hidden_while_a_search_runs(load_more, monkeypatch):
    """start_search empties the table; a click on the button then would
    render the previous run's results into the new run's table."""
    w = load_more
    _five_loaded(w, monkeypatch)
    assert _load_more_state(w)[0] is True
    _start_a_search_that_never_lands(w, monkeypatch)   # the next search, still running
    assert _load_more_state(w)[0] is False, (
        "the button offers the previous run's results during a search")


@pytest.mark.parametrize("ending", ["an error", "Stop"])
def test_load_more_offers_nothing_after_a_search_that_delivered_nothing(
        load_more, monkeypatch, ending):
    """A run that ends with no results -- a bad pattern, a Stop before any
    arrive -- ends in reset_ui, which recomputes the button. It counted the
    previous run's results, and a click rendered 20 of them under the new
    query ("Showing 20 of 50 results")."""
    w = load_more
    _five_loaded(w, monkeypatch)
    assert _load_more_state(w)[0] is True
    _start_a_search_that_never_lands(w, monkeypatch)
    if ending == "an error":
        monkeypatch.setattr(app.QMessageBox, "critical", staticmethod(lambda *a, **k: None))
        w.on_error("bad pattern")                       # the worker's error_signal
    else:
        w.stop_search()
    assert not w.is_searching
    assert _load_more_state(w)[0] is False, "the button offers the previous run's results"
    w.btn_load_more_results.click()
    assert w.results_table.rowCount() == 0, "a click rendered the previous run's rows"


def test_the_all_terms_view_shows_nothing_after_a_search_that_failed(load_more, monkeypatch):
    """The same stale results reached the table through the all-terms
    checkbox, which re-renders last_results."""
    w = load_more
    _search_in_flight(w, _rows(B, 30))
    _start_a_search_that_never_lands(w, monkeypatch)
    monkeypatch.setattr(app.QMessageBox, "critical", staticmethod(lambda *a, **k: None))
    w.on_error("bad pattern")
    w._toggle_all_terms_filter(True)
    assert w.results_table.rowCount() == 0, "the all-terms view rendered the previous run's rows"


# --- New discards the run it stops -------------------------------------------

class _QueuedSignal:
    """A worker signal whose emission the test delivers when it chooses --
    as Qt delivers a queued one, after the call that cancelled the run has
    returned."""

    def __init__(self):
        self.slots = []

    def connect(self, fn):
        self.slots.append(fn)

    def disconnect(self):
        self.slots = []

    def deliver(self, *args):
        for fn in list(self.slots):
            fn(*args)


class _RunningSearchThread:
    """Mid-run until cancelled. A cancelled search still hands back what it
    found so far, which is what Stop shows as partial results."""

    def __init__(self, *a, **k):
        self.results_signal = _QueuedSignal()
        self.progress_signal = _QueuedSignal()
        self.status_signal = _QueuedSignal()
        self.error_signal = _QueuedSignal()
        self.running = False

    def start(self):
        self.running = True

    def isRunning(self):
        return self.running

    def request_cancel(self):
        self.running = False

    def wait(self, *a):
        return True

    def terminate(self):
        self.running = False


@pytest.mark.parametrize("queued", ["results", "an error", "a status line"])
def test_new_drops_what_the_run_it_stopped_still_delivers(load_more, monkeypatch, queued):
    """The rows rendered under the cleared query box, and the debounced save
    they scheduled overwrote the cleared session New had just written."""
    w = load_more
    saves, errors = [], []
    w._schedule_session_save = lambda: saves.append("debounced")
    monkeypatch.setattr(app.QMessageBox, "critical",
                        staticmethod(lambda *a, **k: errors.append(a)))
    run = _start_a_search_that_never_lands(w, monkeypatch, _RunningSearchThread)
    w._reset_search()                                   # New
    assert not run.isRunning()
    if queued == "results":
        run.results_signal.deliver(_rows(B, 5))         # the partial results
    elif queued == "an error":
        run.error_signal.deliver("bad pattern")
    else:
        run.status_signal.deliver("Scanning chunks...")
    assert w.results_table.rowCount() == 0, "the stopped run's rows rendered after New"
    assert w.last_results == [] and w.query_input.text() == ""
    assert w.status_label.text() == tr("Ready.")
    assert errors == [], "the stopped run's error was shown after New"
    assert saves == [], "a save was scheduled over the session New cleared"

    later = _start_a_search_that_never_lands(w, monkeypatch, _RunningSearchThread)
    later.results_signal.deliver(_rows(B, 3))           # the next search lands as ever
    assert w.results_table.rowCount() == 3 and len(w.last_results) == 3
    assert saves == ["debounced"]


def test_stop_still_shows_the_partial_results_of_the_run_it_stopped(load_more, monkeypatch):
    """Dropping them is New's alone."""
    w = load_more
    run = _start_a_search_that_never_lands(w, monkeypatch, _RunningSearchThread)
    w.stop_search()
    run.results_signal.deliver(_rows(B, 3))
    assert w.results_table.rowCount() == 3 and len(w.last_results) == 3


class _QueuedTagWorker:
    def __init__(self, tag):
        self.finished = _QueuedSignal()

    def start(self):
        pass

    def isRunning(self):
        return False


def test_new_drops_a_tag_search_that_lands_after_it(load_more, monkeypatch):
    import shared.document_service as ds
    import shared.transcription_service as ts
    monkeypatch.setattr(ts, "get_sys_ids_with_manual_transcriptions", lambda ids: set())
    monkeypatch.setattr(ds, "get_pgp_urls_for_pgpids", lambda ids: {})
    monkeypatch.setattr(app, "PGPTagSearchWorker", _QueuedTagWorker)
    w = load_more
    w.tag_search_combo = QComboBox()
    w.tag_search_combo.addItem("letters", "letters")
    w._pgp_tag_search_worker = None
    w._execute_tag_search()
    run = w._pgp_tag_search_worker
    w._reset_search()                                   # New, while the tag loads
    run.finished.deliver("letters", [{"sys_id": A, "pgpid": 1}])
    assert w.results_table.rowCount() == 0, "the tag search rendered after New"
    assert w.status_label.text() == tr("Ready.")

    w._execute_tag_search()
    w._pgp_tag_search_worker.finished.deliver("letters", [{"sys_id": A, "pgpid": 1}])
    assert w.results_table.rowCount() == 1


def test_a_click_is_checked_again_and_loads_nothing_while_a_search_runs(load_more, monkeypatch):
    """The button only shows the state; a click re-checks it. With a run
    landing its results (nothing has recomputed the button yet), a click
    loads nothing."""
    w = load_more
    _five_loaded(w, monkeypatch)
    assert _load_more_state(w)[0] is True
    w.is_searching = True
    w.btn_load_more_results.click()
    assert w.results_table.rowCount() == 5 and w.results_loaded == 5, (
        "a click loaded a batch while a search was running")


def _assert_under_the_rows(w):
    """Shown whole, centred under the table, and over no visible row: a row
    it covered could not be read or clicked."""
    QApplication.processEvents()
    btn, table = w.btn_load_more_results, w.results_table
    window = btn.window()
    g = btn.geometry()
    assert btn.isVisible() and g.width() > 0 and g.height() > 0, g
    shown = QRect(btn.mapTo(window, QPoint(0, 0)), g.size())
    assert window.rect().contains(shown), f"cut off: {shown} in {window.rect()}"
    viewport = table.viewport()
    over = QRect(viewport.mapFrom(window, shown.topLeft()), g.size())
    covered = [r for r in range(table.rowCount()) if not table.isRowHidden(r)
               and over.intersects(viewport.rect().intersected(       # what shows of it
                   QRect(0, table.rowViewportPosition(r), viewport.width(),
                         table.rowHeight(r))))]
    assert covered == [], f"the button covers rows {covered}: {over} in the viewport"
    t = QRect(table.mapTo(window, QPoint(0, 0)), table.size())
    assert abs(shown.center().x() - t.center().x()) <= 1, (
        f"not centred under the table: {shown} under {t}")


def test_load_more_sits_under_the_rows_and_follows_a_resize(load_more, monkeypatch):
    w = load_more
    _five_loaded(w, monkeypatch)
    assert _load_more_state(w)[0] is True
    _assert_under_the_rows(w)
    _resize_results(w, 1300, 700)           # the scroll range stays 0
    assert _load_more_state(w)[0] is True
    _assert_under_the_rows(w)


def test_load_more_covers_no_row_when_the_rows_just_fill_the_table(load_more, monkeypatch):
    """No scroll range is not room under the rows: twelve rows in a viewport
    3 px taller than they are cannot scroll, and the button floated over the
    viewport's bottom covered the last one. Under the table it squeezes the
    rows until they overflow -- which must not hide it again, or show and
    hide it for ever."""
    w = load_more
    table = w.results_table
    overhead = table.height() - table.viewport().height()   # headers, frame, bars
    _resize_results(w, 900, 12 * table.verticalHeader().defaultSectionSize() + 3 + overhead)
    assert table.viewport().height() == 12 * table.verticalHeader().defaultSectionSize() + 3
    monkeypatch.setattr(app, "BATCH_SIZE", 12)
    _search_in_flight(w, _rows(B, 42))                      # 12 loaded, 30 not
    assert _load_more_state(w)[0] is True
    _assert_under_the_rows(w)
    assert table.verticalScrollBar().maximum() > 0, "the button's row squeezed no row out"
    for _ in range(5):                                      # and it stays so
        assert _load_more_state(w) == (True, _load_more_text(30))
        _assert_under_the_rows(w)


def test_load_more_fits_its_label_when_the_count_grows(load_more, monkeypatch):
    """A later search can count many more unloaded results than the last,
    with no resize in between to place the button again."""
    w = load_more
    _five_loaded(w, monkeypatch, more=5)
    assert _load_more_state(w) == (True, _load_more_text(5))
    _five_loaded(w, monkeypatch, more=1000)
    assert _load_more_state(w) == (True, _load_more_text(1000))
    btn = w.btn_load_more_results
    assert btn.width() >= btn.sizeHint().width(), "the label no longer fits the button"
    _assert_under_the_rows(w)


def test_load_more_stays_centred_when_the_table_scrolls_sideways(load_more, monkeypatch):
    w = load_more
    _five_loaded(w, monkeypatch)
    w.results_table.setColumnWidth(w.COL_SNIPPET, 4000)
    QApplication.processEvents()
    bar = w.results_table.horizontalScrollBar()
    assert bar.maximum() > 0
    bar.setValue(bar.maximum())
    assert _load_more_state(w)[0] is True
    _assert_under_the_rows(w)


# --- the Search tab as the app builds it ------------------------------------

class _InertPGPTagsWorker:
    """Stands in for the tag loader thread: connectable, never runs."""

    def __init__(self, *a, **k):
        self.finished = SimpleNamespace(connect=lambda *a, **k: None)

    def start(self):
        pass


@pytest.fixture
def search_tab(window, monkeypatch):
    """create_search_tab for real, over the window fixture's collaborators,
    shown at a known size, with 20-row batches."""
    w = window
    w._zero_result_refine = False
    monkeypatch.setattr(app, "BATCH_SIZE", 20)
    # The builder starts a thread reading pgp.db whose `finished` fills a
    # combo box of this tab. Nothing waits for it, so it could land after the
    # tab is gone -- in a later test, on a deleted QComboBox.
    monkeypatch.setattr(app, "PGPTagsWorker", _InertPGPTagsWorker)
    panel = w.create_search_tab()
    panel.resize(1000, 700)
    panel.show()
    QApplication.processEvents()
    yield w, panel
    # The builder makes the window an event filter of the tab's widgets. The
    # tab dies before the window here (never in the app), and its widgets'
    # last events would reach a filter reading the deleted table.
    for obj in [panel, *panel.findChildren(QObject)]:
        obj.removeEventFilter(w)
    panel.hide()


def _layout_holding(layout, widget):
    """The layout, `layout` or one nested in it, that holds `widget` itself."""
    if layout.indexOf(widget) >= 0:
        return layout
    for i in range(layout.count()):
        inner = layout.itemAt(i).layout()
        found = inner is not None and _layout_holding(inner, widget)
        if found:
            return found
    return None


def test_the_built_search_tab_puts_load_more_right_under_the_results(search_tab):
    w, _panel = search_tab
    btn = getattr(w, "btn_load_more_results", None)
    assert btn is not None, "the Search tab as built has no 'Load more results' button"
    rows = _layout_holding(w.results_table.parentWidget().layout(), w.results_table)
    assert rows is not None and rows.indexOf(btn) == rows.indexOf(w.results_table) + 1, (
        "the button is not the row right under the results table")
    assert w.search_results_box.isAncestorOf(w.status_label) and not w.search_results_box.isAncestorOf(btn), (
        "the button is in the results' line")
    assert btn.isHidden(), "the button shows at startup, with nothing to load"


def test_load_more_does_not_widen_the_search_tab(search_tab, monkeypatch):
    """On a line of controls the button raised that line's least width by
    its whole label (734 to 1,174 px), and it shows exactly when the table
    has room to spare -- the window could no longer be as narrow."""
    w, panel = search_tab
    _five_loaded(w, monkeypatch)
    assert _load_more_state(w) == (True, _load_more_text(30))
    panel.layout().activate()
    shown = panel.layout().minimumSize().width()
    w.btn_load_more_results.hide()
    panel.layout().activate()
    assert panel.layout().minimumSize().width() == shown


@pytest.mark.parametrize("ending", ["New", "a zero-result search", "a zero-result tag search"])
def test_load_more_does_not_outlive_the_results_it_counted(load_more, ending, monkeypatch):
    w = load_more
    _five_loaded(w, monkeypatch)
    assert _load_more_state(w)[0] is True
    if ending == "New":
        w._reset_search()
    elif ending == "a zero-result search":
        _search_in_flight(w, [])
    else:
        w._on_tag_search_results("letters", [])
    assert _load_more_state(w)[0] is False


def _table_uids(w):
    t = w.results_table
    return [f"{t.item(r, w.COL_SYS_ID).text()}_{t.item(r, w.COL_IMG).text()}"
            for r in range(t.rowCount())]


def test_the_all_terms_view_pages_only_the_matching_results(load_more, monkeypatch):
    """The all-terms view rendered a filtered copy of last_results and offered no
    "Load more". It is a rule of the results view now (GS-9): the count is the whole
    list's, and a click loads the next matching results, never one already shown."""
    w = load_more
    _resize_results(w, 900, 2000)           # 20 rows fit: nothing scrolls
    matching = {f"{A}_{p}" for p in range(1, 31)}
    monkeypatch.setattr(app, "compute_all_terms_filter", lambda chain: matching)
    monkeypatch.setattr(app, "enrich_snippet_with_chain_terms", lambda s, c, q: s)
    _search_in_flight(w, _rows(B, 10) + _rows(A, 20) + _rows(B, 10, start=11)
                      + _rows(A, 10, start=21))
    w.refinement_chain = [object(), object()]
    w._all_terms_filter = True
    w._apply_all_terms_filter_and_rerender()
    suffix = f" ({tr('Only results with all terms')})"
    assert _table_uids(w) == [f"{A}_{p}" for p in range(1, 21)]
    assert w.status_label.text() == _showing(30, 50, 2) + suffix

    assert _load_more_state(w) == (True, _load_more_text(10))
    w.btn_load_more_results.click()
    assert _table_uids(w) == [f"{A}_{p}" for p in range(1, 31)]
    assert w.status_label.text() == _showing(30, 50, 2) + suffix
    assert _load_more_state(w)[0] is False


def test_the_load_more_label_has_a_hebrew_translation():
    from shared.genizah_translations import TRANSLATIONS
    assert TRANSLATIONS.get("Load more results ({} not loaded)"), (
        "user-visible string without a Hebrew entry")


# --- First paint: the first FIRST_PAINT_ROWS rows are built before the
# handler returns; the rest of the first page follows on the next event-loop turn.

def _drain_events():
    for _ in range(5):
        QApplication.processEvents()


def test_a_search_paints_the_first_rows_then_fills_the_first_page(window):
    w = window
    _search(w, _rows(A, 120))
    assert w.results_table.rowCount() == app.FIRST_PAINT_ROWS, (
        "the whole first page was built before the first paint")
    _drain_events()
    assert w.results_table.rowCount() == 120 and w.results_loaded == 120


def test_the_fill_stops_when_another_search_has_replaced_the_results(window):
    w = window
    _search(w, _rows(A, 120))
    _search(w, _rows(B, 30))              # a second search lands before the fill runs
    _drain_events()
    assert w.results_table.rowCount() == 30
    assert all(w.results_table.item(r, w.COL_SYS_ID).text() == B for r in range(30))


def test_the_fill_waits_while_a_new_search_runs(window):
    w = window
    _search(w, _rows(A, 120))
    w.is_searching = True                 # the user started another search
    _drain_events()
    assert w.results_table.rowCount() == app.FIRST_PAINT_ROWS


def test_the_fill_leaves_an_all_terms_page_alone(window, monkeypatch):
    """With "only results with all terms" on, the search re-renders its own page
    from a filtered list and puts the full list back; a fill would then append
    rows that filter hides."""
    w = window
    keep = {f"{A}_{p}" for p in range(1, 61)}
    monkeypatch.setattr(app, "compute_all_terms_filter", lambda chain: keep)
    monkeypatch.setattr(app, "enrich_snippet_with_chain_terms", lambda s, c, q: s)
    from shared.refinement import RefinementStep
    w.refinement_chain = [RefinementStep("x", "literal"), RefinementStep("y", "literal")]
    for step in w.refinement_chain:
        step._result_sys_ids = {A}                  # complete: nothing to complete first
    w._all_terms_filter = True
    _search(w, _rows(A, 60) + _rows(B, 60))
    shown = w.results_table.rowCount()
    _drain_events()
    assert w.results_table.rowCount() == shown == 60
    assert all(w.results_table.item(r, w.COL_SYS_ID).text() == A for r in range(60))


# --- Search preview: the first rows while the search still runs.

def test_a_preview_shows_rows_while_searching_and_the_result_replaces_it(window):
    w = window
    w.search_thread = object()
    w.is_searching = True
    w.status_label.setText("Searching...")
    w._on_search_preview(w.search_thread, _rows(A, 5))
    assert w.results_table.rowCount() == 5
    assert w.status_label.text() == "Searching...", "the preview must not claim a result count"
    assert not w.results_table.isSortingEnabled(), "no sorting while the run is going"
    _search(w, _rows(A, 5) + _rows(B, 7))       # the run ends
    _drain_events()
    assert w.results_table.rowCount() == 12


@pytest.mark.parametrize("final", ["the same rows", "no rows"])
def test_sorting_comes_back_when_the_run_ends(window, final):
    # The preview turns sorting off; the end of the run
    # must turn it on again -- also when the preview already held every row, and
    # when the run ends with nothing (an error, or Stop before any result).
    w = window
    w.search_thread = object()
    w.is_searching = True
    w._on_search_preview(w.search_thread, _rows(A, 5))
    assert not w.results_table.isSortingEnabled()
    _search(w, _rows(A, 5) if final == "the same rows" else [])
    _drain_events()
    assert w.results_table.isSortingEnabled()


def test_a_preview_keeps_engine_order_under_a_column_sort(window):
    # With a column sort chosen, load_next_batch turned
    # sorting back on at its end, which re-sorted the preview at once; turning it
    # off again afterwards did not undo that.
    w = window
    w.results_table.setSortingEnabled(True)
    w.results_table.sortByColumn(w.COL_SYS_ID, Qt.SortOrder.DescendingOrder)   # a header click
    w.search_thread = object()
    w.is_searching = True
    engine_order = _rows(A, 2) + _rows(B, 3)          # descending by id would put B first
    w._on_search_preview(w.search_thread, engine_order)
    assert not w.results_table.isSortingEnabled()
    assert [w.results_table.item(r, w.COL_SYS_ID).text() for r in range(5)] == [A, A, B, B, B]
    w._on_search_preview(w.search_thread, engine_order + _rows(A, 2, start=3))   # it extends
    assert [w.results_table.item(r, w.COL_SYS_ID).text() for r in range(7)] == [A, A, B, B, B, A, A]


def test_an_error_after_a_preview_leaves_no_rows(window, monkeypatch):
    # The preview's rows stayed as if they were the
    # failed run's results, with sorting off; a failed run delivers nothing.
    w = window
    w.search_thread = object()
    w.is_searching = True
    w._on_search_preview(w.search_thread, _rows(A, 5))
    monkeypatch.setattr(app.QMessageBox, "critical", staticmethod(lambda *a, **k: None))
    w.on_error("the regex ran out of time")
    assert w.results_table.rowCount() == 0 and w.last_results == []
    assert w.results_table.isSortingEnabled()


@pytest.mark.parametrize("case", ["other thread", "not searching", "all-terms view"])
def test_a_preview_is_ignored_when_it_no_longer_applies(window, case):
    w = window
    w.search_thread = object()
    w.is_searching = True
    thread = w.search_thread
    if case == "other thread":
        thread = object()                       # a run that has since been replaced
    elif case == "not searching":
        w.is_searching = False
    else:
        w.refinement_chain = [object()]
        w._all_terms_filter = True
    w._on_search_preview(thread, _rows(A, 5))
    assert w.results_table.rowCount() == 0


def test_a_longer_preview_of_the_same_run_appends_rows(window):
    w = window
    w.search_thread = object()
    w.is_searching = True
    first = _rows(A, 3)
    w._on_search_preview(w.search_thread, first)
    top = w.results_table.item(0, w.COL_SYS_ID)
    w._on_search_preview(w.search_thread, first + _rows(B, 4))
    assert w.results_table.rowCount() == 7
    assert w.results_table.item(0, w.COL_SYS_ID) is top, "the rows already shown were rebuilt"


def test_a_preview_that_does_not_extend_the_table_rebuilds_it(window):
    w = window
    w.search_thread = object()
    w.is_searching = True
    w._on_search_preview(w.search_thread, _rows(A, 3))
    w._on_search_preview(w.search_thread, _rows(B, 5))
    assert w.results_table.rowCount() == 5
    assert all(w.results_table.item(r, w.COL_SYS_ID).text() == B for r in range(5))


def test_a_preview_starts_no_shelfmark_fetch_and_the_result_does(window, monkeypatch):
    # A preview's rows started a shelfmark fetch, and the
    # next preview's start_metadata_loading cancelled it and waited on the GUI
    # thread for the NLI request in flight. The rows are rebuilt when the run
    # lands, and that rebuild fetches what they lack.
    w = window
    monkeypatch.setattr(w.meta_mgr, "get_meta_for_id", lambda sid: ("Unknown", ""))
    fetched = []
    monkeypatch.setattr(w, "start_metadata_loading", lambda ids: fetched.append(list(ids)))
    w.search_thread = object()
    w.is_searching = True
    w._on_search_preview(w.search_thread, _rows(A, 3))
    w._on_search_preview(w.search_thread, _rows(A, 3) + _rows(B, 2))
    assert w.results_table.rowCount() == 5
    assert fetched == [], "a preview started a shelfmark fetch"
    _search(w, _rows(A, 3) + _rows(B, 2))
    _drain_events()
    assert {A, B} <= {sid for ids in fetched for sid in ids}, "the landed rows were not fetched"


class _FakeLoader:
    """ShelfmarkLoaderThread without a thread: records what each fetch was asked for."""
    made = []

    class _Sig:
        def __init__(self):
            self.slots = []

        def connect(self, slot):
            self.slots.append(slot)

        def disconnect(self):
            self.slots.clear()

        def emit(self, *args):
            for slot in list(self.slots):
                slot(*args)

    def __init__(self, meta_mgr, sids):
        self.sids, self.running = list(sids), False
        self.progress_signal, self.finished_signal = self._Sig(), self._Sig()
        self.error_signal, self.finished = self._Sig(), self._Sig()
        _FakeLoader.made.append(self)

    def start(self):
        self.running = True

    def isRunning(self):
        return self.running

    def request_cancel(self):
        pass

    def wait(self):
        self.running = False


_SIDS = [f"99{n:016d}" for n in range(1, 61)]      # more than FIRST_PAINT_ROWS


def test_the_first_rows_keep_their_shelfmark_fetch_when_the_rest_of_the_page_loads(window, monkeypatch):
    # The landed search starts the fetch of its first
    # FIRST_PAINT_ROWS rows, and the rest of the first page replaced it with a
    # fetch of its own ids: rows the first fetch had not reached stayed
    # "Loading..." for good. They now join the next fetch, ahead of its own.
    w = window
    monkeypatch.setattr(w.meta_mgr, "get_meta_for_id", lambda sid: ("Unknown", ""))
    # MetadataManager's fallback for an id it does not know (not on the stub).
    monkeypatch.setattr(w.meta_mgr, "get_shelfmark_from_header", lambda header: None, raising=False)
    monkeypatch.setattr(app, "ShelfmarkLoaderThread", _FakeLoader)
    monkeypatch.setattr(_FakeLoader, "made", [])
    _search(w, [_res(s, 1) for s in _SIDS])
    _drain_events()
    first, last = _FakeLoader.made
    assert first.sids == _SIDS[:app.FIRST_PAINT_ROWS]
    assert last.sids == _SIDS, "the first rows' fetch was dropped"
    assert w.meta_loader is last


def test_a_replaced_fetch_neither_reports_nor_drops_the_one_after_it(window, monkeypatch):
    from desktop.gui_threads import _ORPHANED_WORKERS
    w = window
    monkeypatch.setattr(app, "ShelfmarkLoaderThread", _FakeLoader)
    monkeypatch.setattr(_FakeLoader, "made", [])
    D = "990000000000400004"
    w.start_metadata_loading([A, B, D])
    w.meta_mgr.nli_cache = {A: {"shelfmark": "T-S 1", "title": "t"}}    # A came in before the cancel
    # A and B still have search-results rows; D's view was replaced since:
    # a rerun Composition clears its tree, not the loader.
    w.shelfmark_items_by_sid = {A: app.QTableWidgetItem(), B: app.QTableWidgetItem()}
    w.start_metadata_loading([C])
    first, second = _FakeLoader.made
    assert second.sids == [B, C], "a fetched or no longer shown id was asked again, or one not reached dropped"
    # Its finished(True) is still queued; delivered, it set meta_loader to None
    # under the running second loader and reported a cancel.
    assert not first.finished_signal.slots and not first.progress_signal.slots
    assert w.meta_loader is second
    second.finished_signal.emit(False)
    # finished(bool) comes from inside run(): the thread is kept until it ends.
    assert w.meta_loader is None and any(t is second for t in _ORPHANED_WORKERS)
    second.running = False
    second.finished.emit()
    assert not any(t is second for t in _ORPHANED_WORKERS)


# --- Refinement steps record what the run searched --------
# Both step builders read the widgets, which may have changed since the run, and kept
# some fields at their defaults: the first step of a chain lost gap, NOT-words, position
# and Responsa options, the committed step its NOT-words, both the corpus. A replay
# (session restore, a removed step, a scope change) then ran another search.

RUN = dict(query="שלום", gap=2, exclude_words=["רע"], text_position="start",
           responsa_options=None, corpus_scope="genizah")


def _refining(w):
    w.MODE_RESPONSA = 2                     # set in __init__, which the fixture skips
    w._zero_result_refine = False
    w.refine_badge, w._zero_result_back_btn = QPushButton(), QPushButton()
    return w


def _fields(step):
    return (step.query, step.gap, step.exclude_words, step.text_position, step.corpus_scope)


def test_a_committed_refinement_step_records_what_the_run_searched(window):
    w = _refining(window)
    w.query_input.setText("?שלום")          # the box still shows the mode prefix
    w._refine_mode = True
    w._last_search_params = dict(RUN)
    _search(w, _rows(A, 2))
    assert _fields(w.refinement_chain[-1]) == ("שלום", 2, ["רע"], "start", "genizah")


def test_the_first_step_of_a_chain_records_what_the_run_searched(window):
    w = _refining(window)
    w.query_input.setText("?שלום")
    w._last_search_params = dict(RUN)
    _search(w, _rows(A, 2))
    w._enter_refine_mode()
    assert _fields(w.refinement_chain[0]) == ("שלום", 2, ["רע"], "start", "genizah")


def test_results_from_no_run_here_keep_the_widgets_values(window):
    w = _refining(window)
    w.query_input.setText("שלום")
    w._last_search_params = None            # e.g. restored from a session
    _search(w, _rows(A, 2))
    w._enter_refine_mode()
    assert _fields(w.refinement_chain[0]) == ("שלום", 0, [], None, "all")


# --- "N+" counts: the display keeps the 50,000-candidate cut-off
# but says when a list was cut. The engine's signal reaches on_search_cutoff first.

def test_a_cut_off_list_shows_its_count_with_a_plus(window):
    w = window
    w._on_search_cutoff({"capped": True, "interrupted": False})
    _search(w, _rows(A, 3))
    assert w.status_label.text() == _showing(3, "3+", "1+")
    w._on_search_cutoff({"capped": False, "interrupted": False})
    _search(w, _rows(A, 3))
    assert "3+" not in w.status_label.text()


def test_the_line_counts_the_shelfmarks_with_a_plus_and_the_button_names_the_action(window):
    """The status line says how many shelfmarks the results are in -- "+" when the
    list was cut -- and the button only says "Search within the results": a count on
    it beside a different count on the line read as two numbers of the same thing."""
    w = window
    w.search_within_btn = QPushButton()
    w._on_search_cutoff({"capped": True, "interrupted": False})
    _search(w, _rows(A, 2) + _rows(B, 2))
    assert w.status_label.text() == _showing(4, "4+", "2+")
    GenizahGUI._update_search_within_btn(w)
    assert w.search_within_btn.text() == tr('Search within the results')     # the icon is drawn beside it


def test_a_step_built_on_a_cut_off_step_is_marked_too(window):
    from shared.refinement import RefinementStep
    w = _refining(window)
    w.query_input.setText("שלום")
    first = RefinementStep("ישראל", "literal", result_count=25000, result_count_capped=True)
    w.refinement_chain = [first]
    w._refine_mode = True
    w._on_search_cutoff({"capped": False, "interrupted": False})   # the narrower run was not cut
    _search(w, _rows(A, 2))
    assert w.refinement_chain[-1].result_count_capped, "restricted to an incomplete set"


def test_history_records_a_cut_off_count(window, monkeypatch):
    import shared.session_persistence as sp
    entries = []
    monkeypatch.setattr(sp, "add_history_entry", lambda kind, entry, *a, **k: entries.append(entry))
    monkeypatch.setattr(app, "load_app_config", lambda: {})
    w = window
    w.query_input.setText("שלום")
    w.gap_input, w.text_position_combo = QLineEdit(), QComboBox()
    w._refresh_search_history = lambda: None          # the history menu, not built here
    w._on_search_cutoff({"capped": True, "interrupted": False})
    _search(w, _rows(A, 2))
    GenizahGUI._add_regular_search_to_history(w)
    assert entries and entries[-1]["result_count_capped"] is True


# --- Completing a cut-off chain first --------------------
# Search-within restricts the next search to a step's manuscripts, and the all-terms
# filter intersects every step's pages. A step whose list was cut off at the
# 50,000-candidate limit would make both miss true matches, so it is completed first
# (ChainCompletionThread), in a run like a search: Stop leaves the chain as it was.

class _CompletionThread(_RunningSearchThread):
    made = []

    def __init__(self, chain, searcher, filter_restrict, upto=None, run_id=0, searcher_for_step=None):
        super().__init__()
        self.chain, self.filter_restrict, self.upto = chain, filter_restrict, upto
        self.finished_signal = _QueuedSignal()
        self.pause_ack_signal = _QueuedSignal()
        _CompletionThread.made.append(self)

    def complete(self, step_sys_ids, step_uids=None):
        """The worker finishing: the steps it completed, then its result."""
        for step, sids in zip(self.chain, step_sys_ids):
            step._result_sys_ids, step.result_count_capped = set(sids), False
            if step_uids:
                step._result_uids = set(step_uids.pop(0))
        self.running = False
        self.finished_signal.deliver({"restrict": set(step_sys_ids[-1]), "interrupted": False})


@pytest.fixture
def completing(window, monkeypatch):
    _CompletionThread.made = []
    monkeypatch.setattr(app, "ChainCompletionThread", _CompletionThread)
    w = _refining(window)
    w.search_within_btn = QPushButton()
    w._run_seq = 0
    w._pause_search = SimpleNamespace(state="idle", elapsed=lambda t: 1.0, local_phase_active=False,
                                      reset_for_run=lambda *a: None)
    w.query_input.setText("שלום")
    return w


def _cut_off_search(w, rows):
    w._on_search_cutoff({"capped": True, "interrupted": False})
    _search(w, rows)


def test_search_within_a_cut_off_list_completes_it_first(completing):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    w._enter_refine_mode()
    (t,) = _CompletionThread.made
    assert t.upto is None and t.chain is w.refinement_chain and w.is_searching
    assert not w._refine_mode, "the next search waits for the complete set"
    t.complete([[A, B, C]])
    assert w._refine_mode and not w.is_searching
    assert w.refinement_restrict_sys_ids == {A, B, C}
    assert " 3 " in w.refine_badge.text() and "+" not in w.refine_badge.text()


def test_stopping_the_completion_searches_within_the_shown_list(completing):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    w._enter_refine_mode()
    (t,) = _CompletionThread.made
    w.stop_search()
    t.finished_signal.deliver({"restrict": None, "interrupted": True})
    assert w._refine_mode and w.refinement_restrict_sys_ids == {A}
    assert " 1+ " in w.refine_badge.text(), "the set is still cut off"
    assert len(w.refinement_chain) == 1 and w.refinement_chain[0].result_count_capped
    assert not w._search_was_cancelled, "Stop ended the completion, not the shown search"


def test_a_list_that_was_not_cut_off_needs_no_completion(completing):
    w = completing
    w._on_search_cutoff({"capped": False, "interrupted": False})
    _search(w, _rows(A, 2))
    w._enter_refine_mode()
    assert _CompletionThread.made == [] and w._refine_mode
    assert w.refinement_restrict_sys_ids == {A}


def test_new_drops_a_completion_in_flight(completing):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    w._enter_refine_mode()
    (t,) = _CompletionThread.made
    w._search_new_generation = getattr(w, "_search_new_generation", 0) + 1   # what New does
    t.complete([[A, B]])
    assert not w._refine_mode and w.refine_badge.text() == ""


def _two_step_chain(w):
    from shared.refinement import RefinementStep
    first = RefinementStep("ישראל", "literal", result_count=1, result_count_capped=True)
    first._result_sys_ids, first._result_uids = {A}, {f"{A}_1", f"{A}_2"}
    w.refinement_chain = [first]
    w._refine_mode = True
    w._on_search_cutoff({"capped": False, "interrupted": False})
    return first


def test_the_all_terms_filter_completes_the_steps_before_the_shown_one(completing):
    w = completing
    first = _two_step_chain(w)
    _search(w, _rows(A, 2) + _rows(B, 2))            # the committed second step
    w._toggle_all_terms_filter(True)
    (t,) = _CompletionThread.made
    assert t.upto == 1, "the shown step needs no completing"
    t.complete([[A, B]], [[f"{A}_1", f"{A}_2", f"{B}_1", f"{B}_2"]])
    assert first._result_uids >= {f"{B}_1"}
    assert w.results_table.rowCount() == 4, "B's pages match both steps once the first is complete"


def test_a_search_landing_with_the_all_terms_filter_on_completes_first(completing):
    w = completing
    _two_step_chain(w)
    w._all_terms_filter = True
    _search(w, _rows(A, 2) + _rows(B, 2))
    (t,) = _CompletionThread.made
    assert t.upto == 1 and len(w.refinement_chain) == 2
    t.complete([[A, B]], [[f"{A}_1", f"{A}_2", f"{B}_1", f"{B}_2"]])
    assert w.results_table.rowCount() == 4


def test_a_committed_step_that_was_not_cut_off_needs_no_completion(completing):
    w = completing
    _two_step_chain(w).result_count_capped = False
    _search(w, _rows(A, 2))
    w._enter_refine_mode()
    assert _CompletionThread.made == [], "the step recorded its manuscripts when it landed"
    assert w.refinement_restrict_sys_ids == {A}


def test_the_all_terms_checkbox_waits_for_a_run_in_flight(completing):
    w = completing
    _two_step_chain(w)
    _search(w, _rows(A, 2) + _rows(B, 2))
    w.is_searching = True                   # a search or a completion is running
    w._toggle_all_terms_filter(True)
    assert _CompletionThread.made == [] and w._all_terms_filter
    assert w.results_table.rowCount() == 4, "the run re-renders when it ends"


def test_no_completion_while_a_restored_chain_is_replayed(completing):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    w._replay_restore_thread = SimpleNamespace(isRunning=lambda: True)
    w._enter_refine_mode()
    assert _CompletionThread.made == [] and not w._refine_mode and not w.is_searching


def test_a_scope_change_runs_every_step_again_before_search_within(completing):
    # The steps' manuscripts were found in the old scope; reusing them would restrict
    # the next search to the old scope's manuscripts.
    w = completing
    first = _two_step_chain(w)
    first.result_count_capped = False
    _search(w, _rows(A, 2))
    w._refinement_scope_sig = "old"
    w._on_filter_recompute_finished({A, B})
    assert w._refinement_stale and all(s._result_sys_ids is None for s in w.refinement_chain)
    w._enter_refine_mode()
    (t,) = _CompletionThread.made
    t.complete([[A, B], [A, B]])
    assert w.refinement_restrict_sys_ids == {A, B}


def test_a_scope_changed_in_the_filter_dialog_forgets_the_steps_sets_too(completing, monkeypatch):
    class _Dialog:
        def __init__(self, *a, **k):
            pass

        def exec(self):
            return app.QDialog.DialogCode.Accepted

        def get_filters(self):
            return {"libraries": ["CUL"]}

        def get_restrict_sys_ids(self):
            return {A}
    monkeypatch.setattr(app, "PreSearchFilterDialog", _Dialog)
    w = completing
    _two_step_chain(w).result_count_capped = False
    w._refinement_scope_sig = "old"
    w._open_pre_search_filter_dialog()
    assert w._refinement_stale and w.refinement_chain[0]._result_sys_ids is None


def test_a_completion_for_a_chain_changed_meanwhile_is_dropped(completing):
    # A chip removed (truncate_chain) or the chain cleared while the run was going.
    w = completing
    _cut_off_search(w, _rows(A, 2))
    w._enter_refine_mode()
    (t,) = _CompletionThread.made
    w.refinement_chain = list(w.refinement_chain)
    t.complete([[A, B, C]])
    assert not w._refine_mode and not w.is_searching
    assert w.refinement_restrict_sys_ids != {A, B, C}


def test_a_failed_completion_keeps_the_chain(completing, monkeypatch):
    monkeypatch.setattr(app.QMessageBox, "warning", staticmethod(lambda *a, **k: None))
    w = completing
    _cut_off_search(w, _rows(A, 2))
    w._enter_refine_mode()
    (t,) = _CompletionThread.made
    t.running = False
    t.error_signal.deliver("disk gone")
    assert w._refine_mode and w.refinement_restrict_sys_ids == {A}
    assert len(w.refinement_chain) == 1 and w.refinement_chain[0].result_count_capped
    assert " 1+ " in w.refine_badge.text()


# --- A preview is not judged by the previous run's enrichment ---
# Domains and measurements arrive after a run ends; until then the previous run's maps
# stood, so a preview row absent from them was hidden as "Uncategorized" or as "no
# measurements, fetch complete", and the running search showed a blank table.

def _previous_run_left(w, domains=False, measurements=False):
    if domains:
        w._result_domain_map, w._has_result_domains = {A: ["Liturgy"]}, True
        w._domain_exclusions = {"Uncategorized"}
    if measurements:
        w._post_criteria_ids, w._measurement_fetch_complete = frozenset({A}), True
        w._post_criteria = {"width": {"min": 10.0}}


@pytest.mark.parametrize("what", ["domains", "measurements"])
def test_a_preview_shows_its_rows_after_a_search_that_left_filter_data(window, monkeypatch, what):
    w = window
    _previous_run_left(w, **{what: True})
    thread = _start_a_search_that_never_lands(w, monkeypatch)
    w._on_search_preview(thread, _rows(B, 4))
    assert w.results_table.rowCount() == 4
    assert not any(w.results_table.isRowHidden(r) for r in range(4)), "the preview's rows were hidden"


def test_the_standing_filters_survive_the_launch(window, monkeypatch):
    # Only this run's data is reset: what the user chose to hide stays chosen.
    w = window
    _previous_run_left(w, domains=True, measurements=True)
    generation = getattr(w, '_post_criteria_gen', 0)
    _start_a_search_that_never_lands(w, monkeypatch)
    assert w._post_criteria_gen > generation, "a late post-search answer could judge this run's rows"
    assert w._domain_exclusions == {"Uncategorized"} and w._post_criteria == {"width": {"min": 10.0}}
    assert (w._result_domain_map, w._has_result_domains, w._measurement_fetch_complete) == ({}, False, False)
    assert w._post_criteria_ids is None, "the previous run's matches must not judge this run's rows"


# --- "Search completed in ..." leaves with its results ------------
# The status bar message has no timeout: it stood under the next search until that one
# finished, describing results already gone.

def _completed_message(w):
    _search(w, _rows(A, 2))
    assert w.statusBar().currentMessage().startswith(app.tr("Search completed in"))


def test_a_new_search_clears_the_last_completed_message(window, monkeypatch):
    w = window
    _completed_message(w)
    _start_a_search_that_never_lands(w, monkeypatch)
    assert w.statusBar().currentMessage() == ""


def test_new_clears_the_completed_message(window):
    w = window
    _completed_message(w)
    w._reset_search()
    assert w.statusBar().currentMessage() == ""


def test_a_tag_search_clears_the_completed_message(load_more, monkeypatch):
    monkeypatch.setattr(app, "PGPTagSearchWorker", _QueuedTagWorker)
    w = load_more
    _completed_message(w)
    w.tag_search_combo = QComboBox()
    w.tag_search_combo.addItem("letters", "letters")
    w._pgp_tag_search_worker = None
    w._execute_tag_search()
    assert w.statusBar().currentMessage() == ""


# --- A stopped completion, and actions during the restore replay ---

def test_a_stopped_completion_turns_the_all_terms_filter_off(completing):
    # The earlier step is still cut off: filtering with it would hide B's pages, which
    # do hold every term. The filter goes off, visibly, and every row shows.
    w = completing
    _two_step_chain(w)
    _search(w, _rows(A, 2) + _rows(B, 2))
    w._toggle_all_terms_filter(True)
    (t,) = _CompletionThread.made
    w.stop_search()
    t.finished_signal.deliver({"restrict": None, "interrupted": True})
    assert w._all_terms_filter is False
    assert w.results_table.rowCount() == 4


def test_a_search_landing_with_the_filter_on_and_a_stopped_completion_shows_every_row(completing):
    w = completing
    _two_step_chain(w)
    w._all_terms_filter = True
    _search(w, _rows(A, 2) + _rows(B, 2))
    (t,) = _CompletionThread.made
    w.stop_search()
    t.finished_signal.deliver({"restrict": None, "interrupted": True})
    assert w._all_terms_filter is False and w.results_table.rowCount() == 4


def _replaying(w):
    w._replay_restore_thread = SimpleNamespace(running=True, wait=lambda *a: True)
    w._replay_restore_thread.isRunning = lambda: w._replay_restore_thread.running


def test_search_within_asked_for_during_the_restore_replay_runs_after_it(completing):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    _replaying(w)
    w._enter_refine_mode()
    assert _CompletionThread.made == [] and not w._refine_mode
    w._replay_restore_thread.running = False
    w._on_replay_for_restore_finished(None)            # the replay's result arrives
    (t,) = _CompletionThread.made
    t.complete([[A, B]])
    assert w._refine_mode and w.refinement_restrict_sys_ids == {A, B}


def test_an_action_held_for_the_replay_runs_after_a_failed_replay_too(completing):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    _replaying(w)
    w._enter_refine_mode()
    w._replay_restore_thread.running = False
    w._on_replay_for_restore_error("disk gone")        # the chain is cleared
    assert w._refine_mode and w.refinement_restrict_sys_ids == {A}


@pytest.mark.parametrize("then", ["a new search", "New"])
def test_a_new_search_or_new_drops_the_held_action(completing, monkeypatch, then):
    w = completing
    _cut_off_search(w, _rows(A, 2))
    _replaying(w)
    w._enter_refine_mode()
    if then == "New":
        w._reset_search()
    else:
        _start_a_search_that_never_lands(w, monkeypatch)
        w.is_searching = False                          # it ended; the replay ends after
    w._replay_restore_thread.running = False
    w._on_replay_for_restore_finished(None)
    assert _CompletionThread.made == [] and not w._refine_mode


def test_a_held_action_waits_out_a_search_that_is_running(completing):
    # Completing would stop it (the completion takes the search worker's slot).
    w = completing
    _cut_off_search(w, _rows(A, 2))
    _replaying(w)
    w._enter_refine_mode()
    w.is_searching = True                               # e.g. a run not started by start_search
    w._replay_restore_thread.running = False
    w._on_replay_for_restore_finished(None)
    assert _CompletionThread.made == []


# --- Each refinement step runs again with the variant settings it ran with --
# The level and Num Changes (x1-x3) act on Variants search, and a search
# leaves them in the shared settings. Running a step again -- a chip removed, a session
# restored, a cut-off or out-of-scope chain completed -- used whatever the last search
# left there: a step searched at Basic x1 ran again at Maximum x3, another search. The
# step records its level and x1-x3; a step saved before that runs as before. A step runs
# on a view of the engine of its own: the shared settings are not written, not even
# while it runs (a value put back after it could land under a newer search).

_FIRST, _SECOND = "ראשון", "שני"


class _SettingsEngine:
    """Records, at each search, the level and x1-x3 its variant manager expands with,
    and (in shared_seen) what the shared settings hold at that moment."""

    def __init__(self, settings, var_mgr, rows):
        self.settings, self.var_mgr, self.rows, self.ran, self.shared_seen = settings, var_mgr, rows, [], []

    def parse_query_syntax(self, q, responsa_mode=False):
        return None, q

    def execute_search(self, query, mode, gap, **kw):
        self.ran.append((query, self.var_mgr.get_variant_level(),
                         self.var_mgr._max_changes_setting(2), bool(kw.get("ids_only"))))
        self.shared_seen.append((self.settings.variant_pairs_count, self.settings.variant_max_changes))
        return list(self.rows.get(query, []))


def _variants_search(w, monkeypatch, query, preset):
    """The real start_search, in Variants at *preset* (Basic 30, Maximum 150); its
    worker delivers what the engine holds for *query*."""
    monkeypatch.setattr(app, "SearchThread", _RunningSearchThread)
    if w.mode_combo.count() == 0:
        w.mode_combo.addItems(["literal"] * 8)
    w.mode_combo.setCurrentIndex(1)                     # Variants
    w.gap_input, w.exclude_input = QLineEdit(), QLineEdit()
    w.text_position_combo = QComboBox()
    w.btn_lab_mode_toggle, w.search_within_btn = QPushButton(), QPushButton()
    w._run_seq = getattr(w, "_run_seq", 0)
    w._current_variant_preset = preset
    w.query_input.setText(query)
    w.start_search()
    w._search_elapsed_timer.stop()
    run = w.search_thread
    run.running = False
    run.results_signal.deliver(w.searcher.rows[query])


def _two_variant_steps(w, monkeypatch):
    """Basic x1, then -- searching within it -- Maximum x3: the shared settings are
    left at Maximum x3."""
    from shared.variants import VariantManager
    settings = SimpleNamespace(
        variant_pairs_count=70, variant_max_changes=2, variant_min_word_len=2,
        variant_aggressive=False, custom_variants={}, variant_use_slider=False,
        variant_max_changes_by_preset={"basic": 1, "extended": 2, "maximum": 3})
    w.lab_engine = SimpleNamespace(settings=settings)
    w.var_mgr = VariantManager(settings)
    w.searcher = _SettingsEngine(settings, w.var_mgr,
                                 {_FIRST: _rows(A, 2) + _rows(B, 1), _SECOND: _rows(A, 1)})
    _variants_search(w, monkeypatch, _FIRST, 30)
    w._enter_refine_mode()
    assert w._refine_mode
    _variants_search(w, monkeypatch, _SECOND, 150)
    assert [s.query for s in w.refinement_chain] == [_FIRST, _SECOND]
    assert (settings.variant_pairs_count, settings.variant_max_changes) == (150, 3)
    assert w.var_mgr.get_variant_level() == 150
    w.searcher.ran.clear()
    w.searcher.shared_seen.clear()
    return settings


def test_a_step_records_the_level_and_changes_its_run_searched_with(completing, monkeypatch):
    w = completing
    _two_variant_steps(w, monkeypatch)
    assert [s.variant_settings for s in w.refinement_chain] == [
        {"variant_pairs_count": 30, "variant_max_changes": 1},
        {"variant_pairs_count": 150, "variant_max_changes": 3}]


def test_removing_a_chip_runs_the_steps_left_with_their_own_settings(completing, monkeypatch):
    w = completing
    settings = _two_variant_steps(w, monkeypatch)
    w._remove_refinement_step(1)
    assert w.searcher.ran == [(_FIRST, 30, 1, False)]
    assert w.searcher.shared_seen == [(150, 3)], "the shared settings are not written"
    assert (settings.variant_pairs_count, settings.variant_max_changes) == (150, 3)
    assert w.var_mgr.get_variant_level() == 150
    assert w.refinement_restrict_sys_ids == {A, B}


def test_a_step_saved_before_the_settings_were_recorded_runs_as_before(completing, monkeypatch):
    """No recorded settings: the shared ones as they are -- and they are as they were,
    not the ones the step before it ran with."""
    w = completing
    _two_variant_steps(w, monkeypatch)
    w.refinement_chain[1].variant_settings = None
    w._replay_refinement_chain()
    assert w.searcher.ran == [(_FIRST, 30, 1, False), (_SECOND, 150, 3, False)]


def test_a_restored_session_replays_each_step_with_its_own_settings(completing, monkeypatch):
    import json
    from desktop.gui_threads import RefinementReplayThread
    from shared.refinement import RefinementStep

    class _Now(RefinementReplayThread):
        def start(self):
            self.run()                              # same thread: delivered directly

    w = completing
    settings = _two_variant_steps(w, monkeypatch)
    saved = json.loads(json.dumps([s.to_dict() for s in w.refinement_chain]))  # the session file
    w.refinement_chain = [RefinementStep.from_dict(d) for d in saved]
    monkeypatch.setattr(app, "RefinementReplayThread", _Now)
    w._replay_for_restore()
    assert w.searcher.ran == [(_FIRST, 30, 1, False), (_SECOND, 150, 3, False)]
    assert w.searcher.shared_seen == [(150, 3), (150, 3)]
    assert (settings.variant_pairs_count, settings.variant_max_changes) == (150, 3)
    assert w.refinement_restrict_sys_ids == {A}


def test_completing_the_chain_runs_each_step_with_its_own_settings(completing, monkeypatch):
    from desktop.gui_threads import ChainCompletionThread

    class _Now(ChainCompletionThread):
        def start(self):
            self.run()

    w = completing
    settings = _two_variant_steps(w, monkeypatch)
    monkeypatch.setattr(app, "ChainCompletionThread", _Now)
    w._forget_chain_sets()          # the filter scope changed under the chain
    w._enter_refine_mode()          # search within: every step runs again first
    assert w.searcher.ran == [(_FIRST, 30, 1, True), (_SECOND, 150, 3, True)]
    assert w.searcher.shared_seen == [(150, 3), (150, 3)]
    assert (settings.variant_pairs_count, settings.variant_max_changes) == (150, 3)
    assert w._refine_mode and w.refinement_restrict_sys_ids == {A}


# --------------------------------------------------------------------------
# Results grouped by page (a search with the scholarly transcriptions)
# --------------------------------------------------------------------------

def _grouped(sid, page, located=True):
    """A result grouped by page: an FGP edition matched first, then the automatic page."""
    row = _res(sid, page)
    edition = {"kind": "fgp", "id": "7", "uid": "ED:fgp:7", "version": "fgp:7", "sys_id": sid,
               "located": located, "credit": {"en": "Team Seven", "he": "Team Seven"}}
    member = {"uid": "ED:fgp:7", "display": {"id": sid, "source": "FGP", "img": str(page) if located else ""},
              "edition": edition}
    members = [member, dict(row, edition=None)] if located else [member]
    row.update(members=members, sources=["fgp_edition"] + (["automatic"] if located else []),
               edition=edition, edition_match=True, page_identified=located)
    if not located:
        row["display"] = dict(row["display"], img="", source="FGP")
        row["uid"] = "ED:fgp:7"
    return row


@pytest.fixture
def english(monkeypatch):
    monkeypatch.setattr(app, "CURRENT_LANG", "en", raising=False)
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")


def test_a_result_grouped_by_page_names_every_text_that_matched_in_src(window, english):
    w = window
    _search(w, [_grouped(A, 1), _res(B, 1)])
    item = w.results_table.item(_row_of(w, A)[0], w.COL_SRC)
    assert item.text() == "FGP, MiDRASH-v0.8"
    assert item.toolTip() == "Matched in: FGP edition (Team Seven), Automatic transcription (MiDRASH-v0.8)"
    assert w.results_table.item(_row_of(w, B)[0], w.COL_SRC).text() == "MiDRASH-v0.8"
    assert not w.results_table.isColumnHidden(w.COL_SRC)          # shown for an edition match


def test_an_unplaced_edition_hit_says_its_page_is_not_identified(window, english):
    w = window
    _search(w, [_grouped(A, 1, located=False)])
    item = w.results_table.item(_row_of(w, A)[0], w.COL_IMG)
    assert item.text() == "" and item.toolTip() == "Page not identified"


def test_the_src_column_stays_hidden_for_todays_search(window):
    w = window
    _search(w, [_res(A, 1), _res(B, 1)])
    assert w.results_table.isColumnHidden(w.COL_SRC)

