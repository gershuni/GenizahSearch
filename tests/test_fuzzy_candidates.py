# -*- coding: utf-8 -*-
"""The search recall harness's two candidate modes (shared/fuzzy_profiles.py): what each
matches, and that nothing but the harness, with its switch on, can run either.

fuzzy-maxshort-v1: Variants Maximum's spellings for a word under 3 letters, near spellings for the
rest -- now Fuzzy's own rule (tests/test_fuzzy_short_words.py), kept as a candidate.
fuzzy-weighted-v1: Fuzzy's edits, the measured confusions at half an edit."""
import ast
import os
import subprocess
import sys
from unittest.mock import patch

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from scripts import search_recall as sr  # noqa: E402
from shared import fuzzy_profiles as fp  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.search_engine import (SearchEngine, _fuzzy_spellings, _fuzzy_tiers, _near_spellings,  # noqa: E402
                                  _spellings_now, _tiers_now)
from tests.responsa_index_fixture import build, engine as make_engine  # noqa: E402

CANDIDATE_IDS = ("fuzzy-maxshort-v1", "fuzzy-weighted-v1")
CANDIDATE_NAMES = ("fuzzy_maxshort", "fuzzy_weighted")


@pytest.fixture
def switch_off(monkeypatch):
    monkeypatch.delenv(fp.SWITCH_ENV, raising=False)


@pytest.fixture
def switch_on(monkeypatch):
    monkeypatch.setenv(fp.SWITCH_ENV, "1")


# --- the switch ----------------------------------------------------------------------------------

def test_the_switch_is_off_unless_exactly_one(monkeypatch):
    for value in (None, "", "0", "true", "yes", "on", "2"):
        if value is None:
            monkeypatch.delenv(fp.SWITCH_ENV, raising=False)
        else:
            monkeypatch.setenv(fp.SWITCH_ENV, value)
        assert not fp.switch_on(), value
    monkeypatch.setenv(fp.SWITCH_ENV, "1")
    assert fp.switch_on()


@pytest.mark.parametrize("profile_id", CANDIDATE_IDS)
def test_with_the_switch_off_no_candidate_can_be_started(switch_off, profile_id):
    with pytest.raises(fp.CandidateSwitchOff):
        with fp.harness_profile(profile_id, var_mgr=object()):
            pass
    assert fp.active() is None


def test_a_candidate_is_dropped_the_moment_the_switch_goes_off(switch_on, monkeypatch):
    with fp.harness_profile(fp.WEIGHTED):
        assert fp.active() is not None
        monkeypatch.delenv(fp.SWITCH_ENV)
        assert fp.active() is None
        assert _spellings_now("יי", None) == _fuzzy_spellings("יי", None)


def test_the_switch_alone_changes_nothing(switch_on):
    """On, with no candidate started: every word gets Fuzzy's own spellings and tiers."""
    assert fp.active() is None
    for word in ("יי", "על", "שלום", "הצדיק", "ש1"):
        assert _spellings_now(word, None) == _fuzzy_spellings(word, None)
        assert _tiers_now(word, None) == _fuzzy_tiers(word, None)


def test_an_unknown_candidate_is_refused(switch_on):
    with pytest.raises(ValueError, match="unknown candidate"):
        with fp.harness_profile("fuzzy-weighted-v2"):
            pass


@pytest.mark.parametrize("name", CANDIDATE_NAMES)
def test_the_harness_refuses_a_candidate_with_the_switch_off(switch_off, name):
    with pytest.raises(sr.HarnessError, match=fp.SWITCH_ENV):
        sr.mode_configs([name])


def test_the_candidates_are_never_among_the_harness_defaults(switch_on):
    assert not set(CANDIDATE_NAMES) & set(sr.MODES)
    assert {c.config_id for c in sr.mode_configs(list(sr.MODES))}.isdisjoint(CANDIDATE_IDS)
    got = {c.name: c for c in sr.mode_configs(list(CANDIDATE_NAMES))}
    assert {n: (c.config_id, c.engine_mode, c.settings["fuzzy_profile"]) for n, c in got.items()} == {
        "fuzzy_maxshort": ("fuzzy-maxshort-v1", "fuzzy", "fuzzy-maxshort-v1"),
        "fuzzy_weighted": ("fuzzy-weighted-v1", "fuzzy", "fuzzy-weighted-v1")}
    # The simple rule's short words take Variants Maximum's own pairs and changes.
    maximum = sr.mode_configs(["variants_maximum"])[0].settings
    assert {k: got["fuzzy_maxshort"].settings[k] for k in ("variant_pairs_count", "variant_max_changes")} == {
        k: maximum[k] for k in ("variant_pairs_count", "variant_max_changes")}


# --- what no app can reach --------------------------------------------------------------------------

def _tracked_python():
    out = subprocess.run(["git", "ls-files", "*.py"], cwd=ROOT, capture_output=True, text=True,
                         encoding="utf-8", check=True).stdout
    return [p for p in out.splitlines() if p]


#: The only tracked files that may name the candidates: their module, the engine's hook (which
#: asks fuzzy_profiles.active() and nothing else), the harness and the tests.
ALLOWED = {"shared/fuzzy_profiles.py", "shared/search_engine.py", "scripts/search_recall.py",
           "scripts/measure_search_recall.py"}


def test_no_app_names_the_candidates_or_their_switch():
    """The website (web/), the desktop (genizah_app.py, desktop/), the API and MCP (web/,
    integrations/) and every other shared module: none imports fuzzy_profiles, starts a
    candidate or names one."""
    needles = ("fuzzy_profiles", "harness_profile", fp.SWITCH_ENV, "fuzzy-maxshort", "fuzzy-weighted",
               "fuzzy_maxshort", "fuzzy_weighted")
    offenders = []
    for path in _tracked_python():
        if path in ALLOWED or path.startswith("tests/"):
            continue
        with open(os.path.join(ROOT, path), encoding="utf-8", errors="replace") as fh:
            text = fh.read()
        offenders += [(path, n) for n in needles if n in text]
    assert offenders == []


def test_the_engine_reaches_the_candidates_only_through_active():
    """search_engine.py imports the module and calls active() and nothing else of it."""
    tree = ast.parse(open(os.path.join(ROOT, "shared", "search_engine.py"), encoding="utf-8").read())
    used = {node.attr for node in ast.walk(tree)
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
            and node.value.id == "_fuzzy_profiles"}
    assert used == {"active"}


def _literal_strings(path, name):
    """Every string in a ``Literal[...]`` of the annotation or field named *name* in *path*."""
    tree = ast.parse(open(os.path.join(ROOT, path), encoding="utf-8").read())
    found = set()
    for node in ast.walk(tree):
        target = None
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            target, ann = node.target.id, node.annotation
        elif isinstance(node, ast.arg):
            target, ann = node.arg, node.annotation
        if target != name or ann is None:
            continue
        for sub in ast.walk(ann):
            if isinstance(sub, ast.Subscript) and getattr(sub.value, "id", None) == "Literal":
                found |= {c.value for c in ast.walk(sub.slice) if isinstance(c, ast.Constant)}
    return found


@pytest.mark.parametrize("path", ["web/search_api.py", "web/mcp_server.py"])
def test_the_api_and_mcp_accept_only_the_websites_modes(path):
    modes = _literal_strings(path, "search_mode")
    assert "fuzzy" in modes and "variants_extended" in modes
    assert not modes & set(CANDIDATE_IDS + CANDIDATE_NAMES)


def test_the_api_refuses_a_candidate_id():
    from pydantic import ValidationError
    from web.search_api import SearchRequest
    for mode in CANDIDATE_IDS + CANDIDATE_NAMES:
        with pytest.raises(ValidationError):
            SearchRequest(query="יי", search_mode=mode)


# --- the cost table and the budgets -----------------------------------------------------------------

def test_the_cost_table_is_the_reported_one():
    assert fp.HALF_SUBSTITUTIONS == {("י", "ו"), ("ו", "י"), ("ר", "ד"), ("ד", "ר"), ("כ", "ב"), ("ב", "כ"),
                                     ("ח", "ה"), ("ת", "ה")}
    assert fp.HALF_INSERTIONS == {"י", "ו"}
    assert fp.HALF_DELETIONS == {"י", "ו", "א"}
    # In half edits: 1 letter none, 2 letters half an edit, 3-4 one, 5 or more two.
    assert [fp.weighted_budget("א" * n) for n in range(1, 8)] == [0, 1, 2, 2, 4, 4, 4]


def test_a_two_letter_word_takes_one_measured_confusion():
    assert set(fp.weighted_costs("יי")) == {"יי", "ייי", "ויי", "יוי", "ייו", "י", "וי", "יו"}
    assert set(fp.weighted_costs("על")) == {"על", "עיל", "עול", "יעל", "ועל", "עלי", "עלו"}
    assert set(fp.weighted_costs("בר")) >= {"כר", "בד", "ביר", "בור"} and "בה" not in fp.weighted_costs("בר")


def test_measured_confusions_cost_half_an_edit():
    costs = fp.weighted_costs("כבוד")
    assert costs["כבוד"] == 0
    assert costs["כבד"] == 1          # a lost ו
    assert costs["בבוד"] == 1         # כ read as ב
    assert costs["בבד"] == 2          # both: one edit's worth
    assert costs["כבור"] == 1         # ד read as ר
    assert costs["כבוס"] == 2         # any other letter: a whole edit
    assert "בבדי" not in costs        # three halves: over a four-letter word's budget
    assert "גבוד" in costs and costs["גבוד"] == 2
    # Directional: the transcription reads ת as ה at half cost, not ה as ת.
    assert fp.weighted_costs("תורה")["הורה"] == 1 and fp.weighted_costs("הורה")["תורה"] == 2


def test_weighted_fuzzy_holds_every_fuzzy_spelling_and_ranks_by_cost():
    for word in ("שלום", "הצדיק", "יעקב"):
        assert _near_spellings(word) <= set(fp.weighted_costs(word))
    tiers = fp._weighted_tiers("הצדיק")
    assert [s for s, _f in tiers] == [81.0, 27.0, 9.0, 3.0, 1.0]
    assert tiers[0][1] == {"הצדיק"} and "הצדק" in tiers[1][1] and "הצריק" in tiers[1][1]
    assert "הצדיב" in tiers[2][1] and "הצדיבה" in tiers[4][1]
    assert fp.weighted_costs("abc") is None and fp.weighted_costs("ש1") is None


# --- searches on a real (tiny) index ----------------------------------------------------------------

def _sid(k):
    return f"99{k:016d}"


PAGES = {
    1: "ברוך אתה ייי אלהינו מלך העולם",       # the divine name as three yods
    2: "ברוך אתה יה אלהינו מלך העולם",        # read as יה
    3: "והשיב לו בבד גדול מאד",               # כבוד read with two measured confusions
    4: "שלום לכם ולכל ישראל",                  # holds neither word
}


@pytest.fixture(scope="module")
def tiny(tmp_path_factory):
    root = str(tmp_path_factory.mktemp("fuzzy-candidates"))
    index = build(os.path.join(root, "index"), [(_sid(k), 300 + k, 1, text) for k, text in PAGES.items()])
    patches = [patch.object(Config, "INDEX_DIR", index),
               patch.object(Config, "BROWSE_MAP", os.path.join(index, "browse_map.pkl"))]
    for p in patches:
        p.start()
    SearchEngine._shared_browse_map = None
    eng = make_engine(index)
    try:
        yield eng
    finally:
        eng.close_index()
        SearchEngine._shared_browse_map = None
        for p in reversed(patches):
            p.stop()


def _found(eng, name, word, k):
    cfg = sr.mode_configs([name])[0]
    res = sr.run_search(eng, cfg, word, sys_id=_sid(k))
    assert res["error"] is None, res["error"]
    return bool(res["rows"])


def test_what_each_mode_finds(tiny, switch_on):
    # Fuzzy is the simple rule now: it finds what fuzzy_maxshort finds.
    cases = {("יי", 1): {"fuzzy": False, "variants_maximum": False, "fuzzy_maxshort": False,
                         "fuzzy_weighted": True},
             ("יי", 2): {"fuzzy": True, "variants_maximum": True, "fuzzy_maxshort": True,
                         "fuzzy_weighted": False},
             # Two measured confusions (כ read as ב, a lost ו): one edit's worth, but two edits
             # to Fuzzy and beyond Maximum's letter pairs.
             ("כבוד", 3): {"fuzzy": False, "variants_maximum": False, "fuzzy_maxshort": False,
                           "fuzzy_weighted": True},
             ("יי", 4): {"fuzzy": False, "variants_maximum": False, "fuzzy_maxshort": False,
                         "fuzzy_weighted": False}}
    got = {key: {name: _found(tiny, name, key[0], key[1]) for name in want} for key, want in cases.items()}
    assert got == cases


def test_a_phrase_gives_each_word_its_own_set(tiny, switch_on):
    """The simple rule on a phrase that mixes a short and a long word: the short one by Maximum's
    spellings (יה), the long one by Fuzzy's (אלהינו one edit away as אלהינ). Fuzzy itself too."""
    assert _found(tiny, "fuzzy_maxshort", "יי אלהינ", 2)
    assert _found(tiny, "fuzzy", "יי אלהינ", 2)
    assert _found(tiny, "fuzzy_weighted", "יי אלהינ", 1)


def test_the_switch_off_mid_run_leaves_plain_fuzzy(tiny, switch_on, monkeypatch):
    cfg = sr.mode_configs(["fuzzy_weighted"])[0]
    monkeypatch.delenv(fp.SWITCH_ENV)
    with pytest.raises(sr.HarnessError, match=fp.SWITCH_ENV):
        sr.run_search(tiny, cfg, "יי", sys_id=_sid(1))


def test_the_candidate_ends_with_the_search(tiny, switch_on):
    assert _found(tiny, "fuzzy_weighted", "יי", 1)
    assert fp.active() is None
    assert not _found(tiny, "fuzzy", "יי", 1)


def test_a_half_cost_spelling_ranks_between_the_word_and_a_whole_edit(tiny, switch_on):
    """Retrieval scores: the word itself 81, half an edit 27, one edit (or two halves) 9."""
    tiers = dict((round(s), f) for s, f in fp._weighted_tiers("כבוד"))
    assert tiers[81] == {"כבוד"} and "בבוד" in tiers[27] and "כבוס" in tiers[9] and "בבד" in tiers[9]
    with fp.harness_profile(fp.WEIGHTED):
        rows = tiny.execute_search("אלהינ", "fuzzy", 0, corpus_scope="genizah", sources="automatic",
                                   max_rows=10)
    # Pages 1 and 2 both hold אלהינו: one measured confusion (a ו added) for both.
    assert {r.get("uid") for r in rows} >= {"IE301_P000001_FL3011", "IE302_P000001_FL3021"}
