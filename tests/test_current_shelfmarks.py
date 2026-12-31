# -*- coding: utf-8 -*-
"""Of two numbers that one library gave a manuscript, the one in use (shared/current_shelfmarks.csv): which
records are listed (scripts/build_current_shelfmarks.py), and that everything that names a record asks the list."""
import csv
import logging
import sqlite3

import pytest

from scripts import build_current_shelfmarks as builder
from shared import current_shelfmarks as listing
from shared import shown_shelfmark as rule
from shared.browse_map_utils import normalize_shelfmark
from shared.shown_shelfmark import shown_now, shown_shelfmark


def _both(library, *numbers):
    """A record's call numbers as the file has them: each bare and written out under the library's name."""
    return [n for number in numbers for n in (number, f"{library} {number}")]


MOSSERI = "Mosseri, Jacques"
L_241 = _both(MOSSERI, "Ms. L 241", "Ms. VII 173.3") + ["Moss. VII,173.3"]
HUC, HAIFA = "Hebrew Union College Library", "The University of Haifa Library"
KATZ = "Library at the Herbert D. Katz Center for Advanced Judaic Studies, University of Pennsylvania"
RNL, JTS = "The National Library of Russia", "The Jewish Theological Seminary of America"


# ---------------------------------------------------------------- which records are listed

@pytest.mark.parametrize("code, numbers, fgp, listed", [
    ("Mosseri", L_241, ["Moss. VII,173.3"], "Ms. VII 173.3"),
    # the same numeral-less number in both: the Roman numeral tells which FGP's is
    ("Mosseri", _both(MOSSERI, "Ms. P 16", "Ms. V 16"), ["Moss. V,16"], "Ms. V 16"),
    ("Mosseri", _both(MOSSERI, "Ms. L 8", "Ms. Ia 8"), ["Moss. Ia,8"], "Ms. Ia 8"),
    ("HUC", _both(HUC, "Ms. 28", "Ms. 1028"), ["1028"], "Ms. 1028"),
    ("RNL", _both(RNL, "Ms. EVR IV 5:3", "Ms. EVR ARAB II 2253"), ["Yevr.-Arab. II 2253"], "Ms. EVR ARAB II 2253"),
    # FGP names two, and the first is this manuscript's: 424 stands beside the numbers of five
    ("RNL", _both(RNL, "Ms. Evr. Antonin B 424", "Ms. Evr. Antonin B 442"), ["Yevr. III B 442,424"],
     "Ms. Evr. Antonin B 442"),
    ("Katz", _both(KATZ, "Ms. Genizah NS 13", "Ms. Genizah 85.126.20ab"), ["RAR MS 85.126.20a-b"],
     "Ms. Genizah 85.126.20ab"),
    ("Haifa", _both(HAIFA, "Ms. 284", "Ms. MSS-3", "Ms. GEN B 3"), ["GEN B 3"], "Ms. GEN B 3"),
    # several parts of one number: the first
    ("Mosseri", _both(MOSSERI, "Ms. P 59 II", "Ms. II 259.5", "Ms. II 259.4", "Ms. II 259.10"),
     ["Moss. II,259.10", "Moss. II,259.5", "Moss. II,259.4"], "Ms. II 259.4"),
])
def test_a_record_shown_by_its_librarys_old_number_is_listed_by_fgps(code, numbers, fgp, listed):
    assert shown_shelfmark(code, numbers) != listed
    assert builder.current(code, numbers, fgp) == listed
    # two of one length: the first in the file is shown, and where that is the right one nothing is listed
    other = list(reversed(numbers))
    assert (builder.current(code, other, fgp) or shown_shelfmark(code, other)) == listed


@pytest.mark.parametrize("code, numbers, fgp", [
    ("Mosseri", L_241, []),                                          # FGP does not have it
    ("Mosseri", L_241, ["Moss. L 241"]),                             # FGP has it by the number shown
    ("Mosseri", L_241, ["Moss. VIII,20"]),                           # by a number the catalogue does not give
    # under several unlike numbers, all of them the catalogue's: none is the manuscript's one
    ("Mosseri", _both(MOSSERI, "Ms. V 88", "Ms. III 26", "Ms. VI 39"), ["Moss. III,26", "Moss. VI,39"]),
    ("Mosseri", ["Ms. L 241", "Ms. VII 173.3"], ["Moss. VII,173.3"]),    # nothing says whose they are
    # the number shown is the library's one; FGP's is a former owner's, or a catalogue's
    ("Mosseri", _both(MOSSERI, "Ms. L 241") + ["Harkavy, Albert Ms. 99"], ["Harkavi 99"]),
    ("JTS", _both(JTS, "Ms. 6741") + ["Catalogue Brumer Rab. 929"], ["MS R929"]),
    # two of the library's are FGP's alike, and the number shown is one of them
    ("HUC", _both(HUC, "Ms. 28", "Ms. A 28"), ["28"]),
])
def test_a_record_is_otherwise_left_as_it_was(code, numbers, fgp):
    assert builder.current(code, numbers, fgp) == ""


def test_letters_before_a_number_are_part_of_it():
    assert builder.likeness("Ms. Kaufmann GEN 60", "60") > builder.likeness("Ms. M60", "60") > 0
    assert builder.likeness("Ms. 61", "60") == 0
    assert builder.likeness("Ms. Roseman C", "Roseman C") == 0           # no number to tell by


def test_the_list_is_made_from_fgps_active_rows(tmp_path):
    fist, libraries, out = tmp_path / "FIST.db", tmp_path / "libraries.csv", tmp_path / "current.csv"
    con = sqlite3.connect(fist)
    con.executescript("CREATE TABLE dbo_Inventory (InventoryId INTEGER, Shelfmark TEXT, RecordStatus INTEGER);"
                      "CREATE TABLE dbo_InventoryAlma (AlmaId INTEGER, InventoryId INTEGER);")
    con.executemany("INSERT INTO dbo_Inventory VALUES (?, ?, ?)",
                    [(1, "Moss. VII,173.3", 0), (2, "Moss. IV,20", 1), (3, "1028", 0)])
    con.executemany("INSERT INTO dbo_InventoryAlma VALUES (?, ?)",
                    [(990000000010205171, 1), (990000000010205171, 2), (990000000020205171, 3)])
    con.commit()
    con.close()
    with open(libraries, "w", encoding="utf-8", newline="\n") as f:
        csv.writer(f, lineterminator="\n").writerows([
            ["system_number", "oxford_part_id", "call_numbers", "library_code", "", "", "", "titles"],
            ["990000000020205171", "", "|".join(_both(HUC, "Ms. 28", "Ms. 1028")), "HUC", "", "", "", ""],
            ["990000000010205171", "", "|".join(L_241), "Mosseri", "", "", "", ""],
            ["990000000030205171", "", "|".join(L_241), "Mosseri", "", "", "", ""]])      # not on FGP's shelf
    args = ["--fist", str(fist), "--libraries", str(libraries), "--out", str(out)]
    assert builder.main([*args, "--check"]) == 1 and not out.exists()
    assert builder.main(args) == 0
    assert out.read_bytes() == (b"sys_id,shelfmark\n990000000010205171,Ms. VII 173.3\n"
                                b"990000000020205171,Ms. 1028\n")
    assert builder.main([*args, "--check"]) == 0
    assert builder.main(["--fist", str(tmp_path / "none.db"), "--out", str(out)]) == 2


# ---------------------------------------------------------------- who asks it

A, B, OTHER = "990000000010205171", "990000000020205171", "990000000030205171"


@pytest.fixture()
def listed(monkeypatch):
    monkeypatch.setattr(listing, "listed", lambda: {A: "Ms. VII 173.3", B: "Ms. VII 173.4", OTHER: "Ms. 77"})


def test_a_listed_number_is_shown_only_where_it_is_still_the_records(listed):
    assert shown_shelfmark("Mosseri", L_241) == "Ms. L 241"
    assert shown_shelfmark("Mosseri", L_241, listing.current_shelfmark(A)) == "Ms. VII 173.3"
    assert shown_shelfmark("Mosseri", L_241, listing.current_shelfmark(OTHER)) == "Ms. L 241"
    assert listing.current_shelfmark("990000000090205171") == listing.current_shelfmark(None) == ""


def test_the_catalogue_shows_it_and_the_old_number_still_finds_the_record(listed, tmp_path, monkeypatch):
    from shared import shelfmark_bridge as bridge
    from shared.config import Config
    from shared.metadata_manager import MetadataManager

    path = tmp_path / "libraries.csv"
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        csv.writer(f, lineterminator="\n").writerows([
            ["system_number", "oxford_part_id", "call_numbers", "library_code", "", "", "", "titles"],
            [A, "", " | ".join(L_241), "Mosseri", "", "", "", ""],
            [B, "", " | ".join(_both(MOSSERI, "Ms. L 241", "Ms. VII 173.4")), "Mosseri", "", "", "", ""]])
    monkeypatch.setattr(Config, "LIBRARIES_CSV", str(path))
    monkeypatch.setattr(bridge, "lookup_cudl", lambda text: None)
    monkeypatch.setattr(rule, "_renamed", {})
    monkeypatch.setattr(rule, "_one_records", {})
    mm = MetadataManager()
    mm.nli_cache = type(mm.nli_cache)()
    mm._load_csv_bank(build_alias=False)
    assert [(mm.csv_bank[s]["shelfmark"], mm.csv_bank[s]["former_shelfmark"]) for s in (A, B)] == [
        ("Ms. VII 173.3", "Ms. L 241"), ("Ms. VII 173.4", "Ms. L 241")]
    assert set(mm.search_by_meta("Ms. L 241", "shelfmark")) == {A, B}
    assert mm.resolve_system_by_shelfmark("Ms. VII 173.3")["sys_id"] == A
    # the old number was both manuscripts', so by itself it names neither; with the record it is the record's
    named = rule.shelfmark_map(mm.csv_bank, normalize_shelfmark)
    assert normalize_shelfmark("Ms. L 241") not in named and named[normalize_shelfmark("Ms. VII 173.4")] == B
    assert (shown_now(A, "Ms. L 241"), shown_now(None, "Ms. L 241")) == ("Ms. VII 173.3", "Ms. L 241")


def test_the_generated_rows_go_by_it(listed):
    from scripts.generate_synthetic_rows import _build_csv_bank_from_rows
    bank = _build_csv_bank_from_rows([[A, "", "|".join(L_241), "Mosseri"]])
    assert bank[A]["shelfmark"] == "Ms. VII 173.3"


@pytest.mark.parametrize("content", [
    None, b"", b"number,shelfmark\n1,Ms. 1\n", b"sys_id,shelfmark\n990000000010205171\n",
    b"sys_id,shelfmark\n990000000010205171,Ms. \xff\n", b"sys_id,shelfmark\n1,Ms. 1,more\n"])
def test_a_list_that_cannot_be_read_is_told_and_changes_nothing(monkeypatch, tmp_path, caplog, content):
    """Whatever is wrong with it: the catalogue asks it for each of its rows, and must load all the same."""
    monkeypatch.setattr(listing, "_FILE", tmp_path / "current_shelfmarks.csv")
    if content is not None:
        (tmp_path / "current_shelfmarks.csv").write_bytes(content)
    listing.listed.cache_clear()
    try:
        with caplog.at_level(logging.WARNING, logger=listing.LOGGER.name):
            assert listing.current_shelfmark(A) == ""
        assert "current_shelfmarks.csv" in caplog.text
    finally:
        listing.listed.cache_clear()


# ---------------------------------------------------------------- the list itself, on the whole catalogue

def test_every_row_is_a_number_of_the_records_own_library_and_not_the_rules():
    from shared.config import Config
    rows, seen = listing.listed(), set()
    assert len(rows) > 1_500
    with open(Config.LIBRARIES_CSV, encoding="utf-8", newline="") as f:
        for row in csv.reader(f):
            if len(row) < 4 or row[0] not in rows:
                continue
            seen.add(row[0])
            code, numbers, now = row[3].strip(), [n.strip() for n in row[2].split("|")], rows[row[0]]
            assert now in numbers and rule.key(now) in rule.own_numbers(code, numbers), row[:4]
            assert now != shown_shelfmark(code, numbers), row[:4]        # a row that changes nothing is an old one
    assert seen == set(rows)
    with open(listing._FILE, encoding="utf-8", newline="") as f:
        ids = [row["sys_id"] for row in csv.DictReader(f)]
    assert ids == sorted(set(ids))
