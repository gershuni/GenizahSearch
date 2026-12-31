# -*- coding: utf-8 -*-
"""Rebuild shared/current_shelfmarks.csv: of two numbers of a manuscript's own library, the one in use.

    python scripts/build_current_shelfmarks.py                     # writes shared/current_shelfmarks.csv
    python scripts/build_current_shelfmarks.py --check             # writes nothing, fails where the file differs

``libraries.csv`` gives some manuscripts two numbers of the library that holds them, both written out under its
name: an old one and the one in use since (Mosseri's "Ms. L 241" is "Ms. VII 173.3", the Freer's "Ms. F 43" is
"Ms. F 1908.44QQ"). It does not say which is which, and the shortest, which the apps show, is mostly the old one.
FGP has the manuscript under one of the two, so its dump decides (``fist_data/FIST.db``, active rows only).

A record is listed where all of this holds, and is otherwise shown as before:

* the shelfmark the rule of ``shared/shown_shelfmark.py`` gives is a number of its own library's, and it has another;
* FGP has the manuscript under one shelfmark, or under several parts of one, and it is not that number;
* it is exactly one of the other numbers of its own library's (of several parts, the first).

Listed is the shortest call number that writes it, so the list never holds a name the catalogue does not.
Rebuild after a new FGP dump or a change of ``libraries.csv``. A row whose call number is no longer the record's
is passed over by the reader (``shared/current_shelfmarks.py``) and fails ``tests/test_current_shelfmarks.py``.
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.build_shelfmark_tree import read_libraries  # noqa: E402
from shared.browse_map_utils import natural_sort_key  # noqa: E402
from shared.shown_shelfmark import _FILE_NAME, key, own_numbers, shown_shelfmark  # noqa: E402

OUT = ROOT / "shared" / "current_shelfmarks.csv"


def _plain(number: str) -> str:
    """FGP writes several leaves as ``20a-b``, the catalogue as ``20ab``; of FGP's ``442,424`` the first counts."""
    text = re.sub(r"(?<=\d[a-z])-(?=[a-z]\b)", "", number.casefold())
    return re.sub(r"(?<=\d)[,-]\d.*$", "", text)


def digits(number: str) -> tuple:
    """The numbers in it, each with the letters after it, without the zeros before it."""
    return tuple(p.lstrip("0") or "0" for p in re.findall(r"\d+[a-z]*", _plain(number)))


def likeness(call_number: str, fgp: str) -> int:
    """How far a call number is the one FGP writes: 0 where the numbers in it are others; more where the Roman
    numerals are the same too (``Ms. V 16``, not ``Ms. P 16``, is ``Moss. V,16``), and the letters before a
    number (``Ms. M60`` is not ``60``)."""
    if not digits(fgp) or digits(call_number) != digits(fgp):
        return 0
    a, b = _plain(call_number), _plain(fgp)
    return 1 + sum(re.findall(p, a) == re.findall(p, b) for p in (r"\b[ivx]+a?\b", r"([a-z]*)\d"))


def _letters(text: str) -> str:
    return re.sub(r"[\W_]", "", text.casefold())


def current(library_code: str, numbers: list, fgp: list) -> str:
    """The call number to show instead of the rule's, or ''. *fgp*: the shelfmarks FGP has the record under."""
    shown, own = shown_shelfmark(library_code, numbers), own_numbers(library_code, numbers)
    fgp = sorted(set(fgp), key=natural_sort_key)
    # several are one manuscript's only as parts of one number: II,259.4 to II,259.7 (the first, as elsewhere)
    if len(own) < 2 or key(shown) not in own or not fgp or len({digits(f)[:-1] or f for f in fgp}) != 1:
        return ""
    written = [n for n in numbers if key(n) in own and not _FILE_NAME.search(n)]
    best = max((likeness(n, fgp[0]) for n in written), default=0)
    if not best or any(likeness(shown, f) >= best for f in fgp):
        return ""
    found = [n for n in written if likeness(n, fgp[0]) == best]
    if len({key(n) for n in found}) > 1:            # Haifa's "Ms. GEN B 3" and "Ms. MSS-3": FGP's letters
        found = [n for n in found if _letters(fgp[0]).endswith(_letters(key(n)))]
    return min(found, key=len) if len({key(n) for n in found}) == 1 else ""


def fgp_shelfmarks(fist_path) -> dict:
    """``{sys_id: [the shelfmarks FGP has it under]}``, of its active rows."""
    con = sqlite3.connect(f"file:{Path(fist_path).resolve().as_posix()}?mode=ro", uri=True)
    try:
        out = defaultdict(list)
        for alma, shelfmark in con.execute(
                "SELECT a.AlmaId, i.Shelfmark FROM dbo_InventoryAlma a JOIN dbo_Inventory i ON i.InventoryId = "
                "a.InventoryId WHERE i.RecordStatus = 0 ORDER BY a.AlmaId, i.InventoryId"):
            if (shelfmark or "").strip():
                out[str(alma)].append(" ".join(shelfmark.split()))
        return dict(out)
    finally:
        con.close()


def build_rows(fist_path, libraries_path) -> list:
    """``(sys_id, library code, the rule's shelfmark, the one in use, FGP's)`` of every record listed."""
    fgp = fgp_shelfmarks(fist_path)
    rows = []
    for sys_id, code, numbers, _part, _title in read_libraries(libraries_path):
        now = current(code, numbers, fgp.get(sys_id, []))
        if now:
            rows.append((sys_id, code, shown_shelfmark(code, numbers), now, fgp[sys_id][0]))
    return sorted(rows)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--fist", type=Path, default=ROOT / "fist_data" / "FIST.db")
    parser.add_argument("--libraries", type=Path, default=ROOT / "libraries.csv")
    parser.add_argument("--out", type=Path, default=OUT)
    parser.add_argument("--check", action="store_true", help="write nothing; fail where the file differs")
    args = parser.parse_args(argv)
    if not args.fist.is_file():
        print(f"no FGP dump at {args.fist}", file=sys.stderr)
        return 2
    rows = build_rows(args.fist, args.libraries)
    out = io.StringIO()
    csv.writer(out, lineterminator="\n").writerows([("sys_id", "shelfmark"), *((r[0], r[3]) for r in rows)])
    text = out.getvalue()
    print(f"{len(rows)} manuscripts: " + ", ".join(f"{code} {n}" for code, n in Counter(r[1] for r in rows).most_common()))
    if args.check:
        same = args.out.is_file() and args.out.read_bytes().replace(b"\r\n", b"\n") == text.encode("utf-8")
        print("the file is this" if same else "THE FILE DIFFERS")
        return 0 if same else 1
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    print(f"written: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
