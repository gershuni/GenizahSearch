"""The shelfmark alias rules (`shared/shelfmark_alias.py`), checked against the tracked libraries.csv.

The module only proposes spellings. These tests judge each proposal the way the resolver's exact
stage keys a shelfmark: `normalize_shelfmark` of every stored call number. A proposal counts when
it lands on the manuscript the loose spelling meant, and on no other.
"""
import ast
import collections
import csv
import re
from pathlib import Path

import pytest

from shared.browse_map_utils import normalize_shelfmark
from shared.shelfmark_alias import ALIAS_RULES, BODLEIAN, LEWIS_GIBSON, alias_candidates
from tests.shelfmark_corpus import MIN_ROWS

REPO_ROOT = Path(__file__).resolve().parent.parent
CSV_PATH = REPO_ROOT / "libraries.csv"
MODULE_PATH = REPO_ROOT / "shared" / "shelfmark_alias.py"

SAMPLE_SYS_ID = "990053927650205171"  # stored as `L-G Bib.VI.26`


@pytest.fixture(scope="module")
def catalogue():
    """`calls`: sys_id -> its call numbers; `by_key`: normalized call number -> the sys_ids storing
    it; `library`: sys_id -> its library code."""
    calls = {}
    library = {}
    by_key = collections.defaultdict(set)
    with CSV_PATH.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        next(reader)
        for row in reader:
            if len(row) < 3:
                continue
            forms = [part.strip() for part in row[2].split("|") if part.strip()]
            calls[row[0]] = forms
            library[row[0]] = row[3] if len(row) > 3 else ""
            for form in forms:
                by_key[normalize_shelfmark(form)].add(row[0])
    if len(calls) < MIN_ROWS:
        pytest.skip(f"libraries.csv has {len(calls)} rows: not the full catalogue (sparse checkout)")
    return {"calls": calls, "by_key": by_key, "library": library}


def names(catalogue, shelfmark):
    """The manuscripts whose stored call numbers normalize to this shelfmark."""
    return catalogue["by_key"].get(normalize_shelfmark(shelfmark), set())


# --- The loose spellings, in the classes the plan marks "yes" --------------------------------

LOOSE_SPELLINGS = [
    # an Arabic numeral for the volume (the most used wrong form)
    "L-G Bib. 6.26",
    "L-G Bib 6 26",
    "L-G Bib. 6/26",
    "L-G Bib. 6 26",
    "L-G Bib.6.26",
    "L-G Bib/6/26",
    # the series word written out
    "L-G Bible 6.26",
    "L-G Bible VI 26",
    # the collection written out
    "Lewis-Gibson Bible 6.26",
    # Cambridge's classmark id
    "MS-LG-BIBLE-00006-00026",
]


@pytest.mark.parametrize("spelling", LOOSE_SPELLINGS)
def test_loose_spelling_reaches_the_sample_manuscript(catalogue, spelling):
    candidates = alias_candidates(spelling)
    assert candidates, f"{spelling!r} gave no candidate"
    stored = {normalize_shelfmark(form) for form in catalogue["calls"][SAMPLE_SYS_ID]}
    assert {normalize_shelfmark(c) for c in candidates} & stored, (
        f"{spelling!r} -> {candidates}: none is a stored call number of {SAMPLE_SYS_ID}"
    )
    for candidate in candidates:
        assert names(catalogue, candidate) == {SAMPLE_SYS_ID}, (
            f"{spelling!r} -> {candidate!r} names {names(catalogue, candidate)}"
        )


@pytest.mark.parametrize("spelling", [
    "Lewis-Gibson Bib. VI 26",   # the plan's example of the collection class
    "Lewis Gibson Bible 6.26",
    "lewis-gibson bible 6.26",
    "LG Bible 6.26",
])
def test_collection_written_out_or_short(catalogue, spelling):
    assert alias_candidates(spelling) == ("L-G Bib. VI 26",)
    assert names(catalogue, "L-G Bib. VI 26") == {SAMPLE_SYS_ID}


def test_classmark_id_is_written_as_the_catalogue_does():
    assert alias_candidates("MS-LG-BIBLE-00006-00026") == ("L-G Bib. VI 26",)
    assert alias_candidates("ms-lg-bible-00006-00026") == ("L-G Bib. VI 26",)


# --- Every series of the rule, each on a real record ------------------------------------------
# Records chosen from libraries.csv on 2026-11-27. Some store only `Ms. L-G ...` forms, which the
# normalizer reads as `L-G ...`; the last column says which.

SERIES_CASES = [
    # spelling, expected candidate, sys_id
    ("L-G Bible 1.30", "L-G Bib. I 30", "990053961930205171"),           # Ms. L-G form only
    ("L-G Arabic 2.107", "L-G Ar. II 107", "990053963280205171"),        # bare L-G form too
    ("L-G Ar. 2.107", "L-G Ar. II 107", "990053963280205171"),
    ("Lewis Gibson Talmud 1.17", "L-G Talm. I 17", "990001842270205171"),  # bare L-G form only
    ("L-G Talmud 2.74", "L-G Talm. II 74", "990001843640205171"),        # Ms. L-G form only
    ("L-G Liturgy 1.164", "L-G Lit. I 164", "990053931050205171"),       # Ms. L-G form only
    ("L-G Liturgica 1.54", "L-G Lit. I 54", "990053929930205171"),       # bare L-G form only
    ("L-G Lit. 1 54", "L-G Lit. I 54", "990053929930205171"),
    # Cambridge's ids use BIBLE, ARABIC, TALM and LIT (the image names in nli_crossref.db)
    ("MS-LG-ARABIC-00002-00107", "L-G Ar. II 107", "990053963280205171"),
    ("MS-LG-TALM-00001-00017", "L-G Talm. I 17", "990001842270205171"),
    ("MS-LG-LIT-00001-00054", "L-G Lit. I 54", "990053929930205171"),
]


@pytest.mark.parametrize("spelling, expected, sys_id", SERIES_CASES)
def test_each_series_reaches_its_record(catalogue, spelling, expected, sys_id):
    assert alias_candidates(spelling) == (expected,)
    assert names(catalogue, expected) == {sys_id}


# --- Nothing for a partial shelfmark, a guess, or another collection --------------------------

@pytest.mark.parametrize("query", [
    "L-G Bib.626",
    "L-G Bib. 6.2.6",
    "626",
    "L-G Bib",
    "T-S Ar.6.26",
    "T-S AS 31.1",
    "T-S AS 3.11",
    "ARAB-YEVR 260",
    "",
    # more partials and near spellings
    "L-G Bible 6",
    "L-G Bib 26",
    "L-G Bib. 626",
    "L-G Bible 626",
    "L-G Bib. VI 2.6",
    "L-G Bib.VI.6.26",
    "Lewis-Gibson",
    "Bible 6.26",
    "West. Coll. Bib.VI.26",
    "Wm. Bibl. VI 26",
    "MS-LG-BIBLE-00006",
])
def test_no_candidates(query):
    assert alias_candidates(query) == ()


def test_no_candidates_for_none_or_blank():
    assert alias_candidates(None) == ()
    assert alias_candidates("   ") == ()


@pytest.mark.parametrize("query", [
    pytest.param("L-G Bible " + "9" * 5000 + ".1", id="volume-5000-digits"),
    pytest.param("L-G Bible 6." + "9" * 5000, id="number-5000-digits"),
    pytest.param("MS-LG-BIBLE-" + "0" * 5000 + "7-00037", id="classmark-volume-5001-digits"),
    pytest.param("MS-LG-BIBLE-00006-" + "9" * 5000, id="classmark-number-5000-digits"),
    pytest.param("L-G Bible 6.1234567890", id="number-10-digits"),
])
def test_overlong_numbers_give_nothing(query):
    """A number longer than any shelfmark's is no shelfmark: no candidate, and no error (an
    unbounded int() raises ValueError past 4,300 digits)."""
    assert alias_candidates(query) == ()


@pytest.mark.parametrize("query", [
    "L-G Bible 9.1",          # Bib. has volumes I-VII
    "L-G Bible VIII 1",
    "L-G Bib. 0.26",
    "L-G Talmud 3.5",         # Talm. has I-II
    "L-G Arabic 3.5",         # Ar. has I-II
    "L-G Liturgy 4.5",        # Lit. has I-III
    "L-G Bible IIII 26",      # not a Roman numeral the catalogue writes
    "MS-LG-BIBLE-00009-00001",
    "L-G Misc 1.5",           # Misc. and Glass have no volumes
    "L-G Glass 1.2",
])
def test_volume_outside_the_series_gives_nothing(query):
    assert alias_candidates(query) == ()


# --- An alias never changes which manuscript is meant -----------------------------------------

@pytest.mark.parametrize("stored", ["L-G Bib. V 26", "L-G Bib.VI.26"])
def test_a_stored_spelling_names_no_other_manuscript(catalogue, stored):
    meant = names(catalogue, stored)
    assert meant, f"{stored!r} is no longer in the catalogue"
    for candidate in alias_candidates(stored):
        assert names(catalogue, candidate) <= meant, (
            f"{stored!r} -> {candidate!r} names {names(catalogue, candidate)}, not {meant}"
        )


def test_no_stored_call_number_is_rewritten(catalogue):
    """Every call number of every record, as stored: the alias leaves it to the exact match."""
    rewritten = {
        form: alias_candidates(form)
        for forms in catalogue["calls"].values()
        for form in forms
        if alias_candidates(form)
    }
    assert not rewritten, f"{len(rewritten)} stored call numbers rewritten, e.g. {list(rewritten.items())[:5]}"


@pytest.mark.parametrize("query", LOOSE_SPELLINGS + [c[0] for c in SERIES_CASES])
def test_a_candidate_is_never_the_query_again(query):
    own = normalize_shelfmark(query)
    assert all(normalize_shelfmark(c) != own for c in alias_candidates(query))


# --- The table agrees with the catalogue ------------------------------------------------------

_ROMAN_VOLUME = re.compile(r"(?<![A-Za-z])L-G\s*([A-Za-z]+)\.?\s*([IVX]+)[\s.,]+\d")


def roman_volumes_in(call_numbers):
    """series abbreviation (no dot) -> the Roman volumes the `L-G` call numbers give it."""
    found = collections.defaultdict(set)
    for form in call_numbers:
        for match in _ROMAN_VOLUME.finditer(form):
            found[match.group(1)].add(match.group(2))
    return dict(found)


def roman_volumes_in_table():
    return {series.stored.rstrip("."): set(series.volumes) for series in LEWIS_GIBSON.series}


def test_lewis_gibson_is_in_the_rule_table():
    assert LEWIS_GIBSON in ALIAS_RULES


def test_table_matches_the_catalogue(catalogue):
    """Every series and volume the rule knows is in the catalogue, and every Roman-volume series
    of the catalogue is in the rule, with the same volumes."""
    in_catalogue = roman_volumes_in(f for forms in catalogue["calls"].values() for f in forms)
    assert in_catalogue == roman_volumes_in_table()


def test_table_check_fails_when_the_catalogue_gains_a_series(catalogue):
    """The comparison above is not vacuous: one new series or volume in the catalogue breaks it."""
    forms = [f for fs in catalogue["calls"].values() for f in fs]
    for extra in ("L-G Heb.II.5", "Ms. L-G Bib. VIII 1"):
        assert roman_volumes_in(forms + [extra]) != roman_volumes_in_table(), extra


def test_every_series_word_maps_to_one_series():
    seen = collections.Counter(word for series in LEWIS_GIBSON.series for word in series.words)
    assert [w for w, n in seen.items() if n > 1] == []
    for series in LEWIS_GIBSON.series:
        assert series.stored.rstrip(".").casefold() in series.words, series.stored


# --- The Bodleian: the library in front, the leaf as a folio ----------------------------------
# The agent trial of 2026-11-29 cited `MS heb. e.25/5` as the literature does and found nothing.

OXFORD_SYS_ID = "990053631110205171"  # stored as `MS heb. e.25/5`
OXFORD_SPELLING = "MS heb. e.25/5"

OXFORD_SPELLINGS = [
    # the four the trial tried
    "Bodl. MS Heb. e. 25, fol. 5",
    "MS Heb. e. 25, fol. 5",
    "Bodl. MS Heb. e. 25/5",
    "Bodleian MS Heb. e. 25 fol. 5",
    # the other ways the leaf is cited
    "MS Heb. e. 25 f. 5",
    "MS Heb. e. 25, f. 5",
    "MS Heb. e. 25, fols. 5",
    "bodl. ms heb. e. 25, fol. 5",
    # the library written out, or twice, and no `MS`
    "Oxford MS Heb. e. 25, fol. 5",
    "Bodleian Library MS Heb. e. 25/5",
    "Oxford, Bodleian Library, MS Heb. e. 25, fol. 5",
    "Bodl. Heb. e. 25/5",
]


@pytest.mark.parametrize("spelling", OXFORD_SPELLINGS)
def test_a_bodleian_citation_reaches_its_record(catalogue, spelling):
    assert alias_candidates(spelling) == (OXFORD_SPELLING,)
    assert names(catalogue, OXFORD_SPELLING) == {OXFORD_SYS_ID}


# Records chosen from libraries.csv on 2026-11-29.
OXFORD_CASES = [
    # spelling, expected candidate, sys_id
    ("Bodl. MS Heb. f. 111", "MS heb. f.111", "997008739772105171"),            # a volume, no leaf
    ("Bodl. MS Heb. f. 21, f. 21", "MS heb. f.21/21", "990053464220205171"),    # series f, leaf f.
    ("MS Heb. f. 21 fol. 21", "MS heb. f.21/21", "990053464220205171"),
    ("Bodl. MS Heb. f. 7*, fol. 30", "MS heb. f.7*/30", "990053462150205171"),  # a starred volume
]


@pytest.mark.parametrize("spelling, expected, sys_id", OXFORD_CASES)
def test_each_bodleian_case_reaches_its_record(catalogue, spelling, expected, sys_id):
    assert alias_candidates(spelling) == (expected,)
    assert names(catalogue, expected) == {sys_id}


@pytest.mark.parametrize("query", OXFORD_SPELLINGS + [c[0] for c in OXFORD_CASES])
def test_a_bodleian_candidate_is_never_the_query_again(query):
    own = normalize_shelfmark(query)
    assert all(normalize_shelfmark(c) != own for c in alias_candidates(query))


@pytest.mark.parametrize("query", [
    # the catalogue's own spellings, and spellings the resolver reads as they are
    "MS heb. e.25/5",
    "MS. Heb. e. 25/5",
    "Ms. heb. e. 25.5",
    "heb e 25 5",
    "The Bodleian Libraries, University of Oxford Ms. heb. e. 25.5",
    "MS Heb. e. 25",
    # a side or a lettered leaf (`5a` is a leaf of its own in some volumes), a range, no leaf
    "MS Heb. e. 25, fol. 5a",
    "MS Heb. e. 25, fol. 5r",
    "MS Heb. e. 25, fols. 5-6",
    "MS Heb. e. 25, fol.",
    "Bodl. MS Heb. e. 25, fol. 5, fol. 6",
    # partial, a series the catalogue does not have, another fonds
    "Bodl.",
    "Bodl. MS Heb.",
    "Bodl. MS Heb. e.",
    "Bodl. MS Heb. h. 25/5",
    "Bodl. MS Opp. 25",
    # other libraries' folios: Harvard's `Ms. Heb. 29, fol. 1` (stored), a JTS shelfmark's
    "Ms. Heb. 29, fol. 1",
    "MS 1234, fol. 5",
    "Oxford MS 1234, fol. 5",
])
def test_no_bodleian_candidates(query):
    assert alias_candidates(query) == ()


@pytest.mark.parametrize("query", [
    pytest.param("Bodl. MS Heb. e. " + "9" * 5000 + ", fol. 5", id="volume-5000-digits"),
    pytest.param("Bodl. MS Heb. e. 25, fol. " + "9" * 5000, id="leaf-5000-digits"),
])
def test_overlong_bodleian_numbers_give_nothing(query):
    assert alias_candidates(query) == ()


_BODLEIAN_STORED = re.compile(r"^MS heb\. ([a-g])\.([0-9]+\*?)(?:/([0-9]+))?$", re.IGNORECASE)


def test_every_bodleian_shelfmark_cited_by_folio_names_the_manuscript_it_names(catalogue):
    """Every `MS heb. <letter>.<volume>/<leaf>` (and leafless volume) the catalogue stores, cited
    `Bodl. MS Heb. <letter>. <volume>, fol. <leaf>`: one candidate, which names the records the
    stored spelling names, all of them Oxford's."""
    checked, wrong = 0, []
    for sys_id, forms in catalogue["calls"].items():
        for form in forms:
            match = _BODLEIAN_STORED.match(form)
            if not match:
                continue
            letter, volume, leaf = match.groups()
            cited = f"Bodl. MS Heb. {letter}. {volume}" + (f", fol. {leaf}" if leaf else "")
            meant = names(catalogue, form)
            candidates = alias_candidates(cited)
            checked += 1
            if (
                len(candidates) != 1
                or names(catalogue, candidates[0]) != meant
                or sys_id not in meant
                or {catalogue["library"][s] for s in meant} != {"Oxford"}
            ):
                wrong.append((cited, candidates, sorted(meant)))
    assert checked > 11_000, checked
    assert not wrong, f"{len(wrong)} of {checked}, e.g. {wrong[:5]}"


def test_the_bodleian_is_in_the_rule_table():
    assert BODLEIAN in ALIAS_RULES


def _bodleian_letters(call_numbers):
    return {
        match.group(1).casefold()
        for form in call_numbers
        for match in [re.match(r"^MS\.? heb\.\s*([A-Za-z])\.", form, re.IGNORECASE)]
        if match
    }


def test_bodleian_letters_match_the_catalogue(catalogue):
    """The series letters the rule reads are the ones the catalogue's `MS heb.` shelfmarks have."""
    oxford = [f for s, fs in catalogue["calls"].items() if catalogue["library"][s] == "Oxford" for f in fs]
    assert _bodleian_letters(oxford) == set(BODLEIAN.letters)
    assert _bodleian_letters(oxford + ["MS heb. h.1/1"]) != set(BODLEIAN.letters)


# --- Pure: standard library only --------------------------------------------------------------

def test_module_imports_only_the_standard_library():
    tree = ast.parse(MODULE_PATH.read_text(encoding="utf-8"))
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    assert imported <= {"__future__", "dataclasses", "re", "typing"}, imported
