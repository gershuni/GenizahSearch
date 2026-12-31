# -*- coding: utf-8 -*-
"""Rebuild shared/same_manuscript.csv: the records without pages whose manuscript has its pages under another.

    python scripts/build_same_manuscript.py --pages <browse_map.pkl> --fjms <fjms_enrichment.db>            # writes it
    python scripts/build_same_manuscript.py --pages <browse_map.pkl> --fjms <fjms_enrichment.db> --check    # compares

Two records are one manuscript here by one of two proofs (the ``by`` column):

``number``  the catalogue says so. The record with pages has, written out under the holding library's own name,
            the only number of the record without them: the library numbered the manuscript twice, or the
            catalogue entered it twice. Only one record has pages under that number, and only one is without.
``text``    compared by hand: FGP's transcription of the record without pages runs through the other's pages in
            their order (``BY_TEXT``). A number alone says nothing there: ``II A 157/1`` can be a part of
            ``II A 157``, or the whole of it beside another manuscript, ``157/2``.

Left out, though the number is the same:

* Budapest (HAS): a bare number there is one of several numberings', and FGP's text of ``89`` is not that of the
  record that has an ``89``;
* Cambridge's ``Or. 1080 8.17``: the numbers were given again. The records without pages are piyyutim, and the
  leaves that had those numbers before (now ``Or. 1080 A3.20``) are Bible: 40 of the 45 with a subject disagree;
* any two records whose catalogue entries (FJMS) share no word of a title, or no subject, where both have them;
* a number whose parts are records of their own with pages (``II 1162`` beside ``II 1162.1`` to ``.32``): the
  record without pages is all of them.

Rebuild after a new index, a new FGP dump or a change of ``libraries.csv``.
"""
from __future__ import annotations

import argparse
import csv
import io
import pickle
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.build_shelfmark_tree import read_libraries  # noqa: E402
from shared.same_manuscript import HEADER  # noqa: E402
from shared.shown_shelfmark import own_numbers  # noqa: E402

OUT = ROOT / "shared" / "same_manuscript.csv"

BY_TEXT = {
    "990053865470205171": "990000639330205171",     # Yevr. II A 157/1: 52 headed pages, images 4-30 in order
    "990053865460205171": "990000856890205171",     # Yevr. II A 270/1: its text goes through all the images' text
    "990053844800205171": "990000465700205171",     # AIU III.C.12: also FGP's own two photographs
}
AMBIGUOUS_NUMBERS = {"HAS"}
GIVEN_AGAIN = re.compile(r"^or 1080 \d+ \d+$")


def plain(number: str) -> str:
    """What two writings of one number share: ``Yevr.-Arab. I 514`` and ``Ms. EVR ARAB I 514.``. The places where
    its parts meet are kept (``1.21`` is not ``12.1``)."""
    text = re.sub(r"^(?:(?:mss?|heb)\b\.?\s*)+", "", " ".join(number.casefold().split()))
    text = re.sub(r"\b(?:yevr|evr)\b", "evr", text)
    return re.sub(r"[^\w]+|_+", " ", text).strip()


def build_rows(records, pages, contradict=lambda a, b: False) -> list:
    """*records*: ``(sys_id, library code, call numbers, ...)``; *pages*: the sys_ids that have pages;
    *contradict*: whether the catalogue describes two records as two things."""
    without, having, parts, seen = defaultdict(set), defaultdict(set), defaultdict(set), set()
    for sys_id, code, numbers, *_rest in records:
        seen.add(sys_id)
        if code in AMBIGUOUS_NUMBERS:
            continue
        own = {plain(tail) for tail in _own(code, numbers)}
        if sys_id in pages:
            for number in own:
                having[code, number].add(sys_id)
                words = number.split()
                for n in range(1, len(words)):
                    parts[code, " ".join(words[:n])].add(sys_id)
        else:
            mine = own or {plain(n) for n in numbers}
            if len(mine) == 1:
                without[code, mine.pop()].add(sys_id)
    found = {}
    for place, ones in without.items():
        if GIVEN_AGAIN.match(place[1]):
            continue
        others = having.get(place, ())
        if len(ones) == 1 and len(others) == 1 and not parts.get(place, set()) - set(others):
            found[next(iter(ones))] = next(iter(others))
    twice = Counter(found.values())
    rows = {a: (a, b, "number") for a, b in found.items() if twice[b] == 1 and not contradict(a, b)}
    for a, b in BY_TEXT.items():
        if a in seen and b in pages and a not in pages:
            rows = {k: r for k, r in rows.items() if r[1] != b}
            rows[a] = (a, b, "text")
    return sorted(rows.values())


def _own(code, numbers):
    """The numbers written out under the library's own name, as written: ``own_numbers`` gives them without
    their spaces, which ``plain`` needs."""
    for squeezed, long in own_numbers(code, numbers).items():
        text = " ".join(long.split())
        yield next(text[at:] for at in range(len(text) - 1, -1, -1)
                   if text[at:].casefold().replace(" ", "").endswith(squeezed))


def catalogue_check(fjms_path):
    """``contradict`` of ``build_rows``, from FJMS's titles and subjects."""
    con = sqlite3.connect(f"file:{Path(fjms_path).resolve().as_posix()}?mode=ro", uri=True)
    try:
        titles, subjects = defaultdict(set), defaultdict(set)
        for column in ("TitleHeb", "AuthorText", "TextualFrameHeb"):
            for alma, text in con.execute(f"SELECT AlmaId, {column} FROM catalog WHERE {column} IS NOT NULL"):
                titles[str(alma)].update(re.findall("[א-ת]{3,}", text))
        for alma, text in con.execute("SELECT AlmaId, DomainHeb FROM domains WHERE DomainHeb IS NOT NULL"):
            subjects[str(alma)].add(text)
    finally:
        con.close()
    return lambda a, b: any(of.get(a) and of.get(b) and not of[a] & of[b] for of in (titles, subjects))


def as_csv(rows) -> str:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(rows)
    return out.getvalue()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--pages", required=True, type=Path, help="the index's browse_map.pkl (read only)")
    ap.add_argument("--fjms", required=True, type=Path, help="fjms_enrichment.db (read only)")
    ap.add_argument("--libraries", type=Path, default=ROOT / "libraries.csv")
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args(argv)
    with open(args.pages, "rb") as f:
        pages = {str(s) for s, p in pickle.load(f).items() if p}
    if len(pages) < 200_000:
        print(f"{args.pages} has {len(pages)} manuscripts: not the whole index")
        return 2
    records = list(read_libraries(args.libraries))
    code = {r[0]: r[1] for r in records}
    rows = build_rows(records, pages, catalogue_check(args.fjms))
    text = as_csv(rows)
    print(len(rows), "records:", dict(Counter(code.get(r[0]) for r in rows).most_common()), dict(Counter(r[2] for r in rows)))
    if args.check:
        same = OUT.is_file() and OUT.read_text(encoding="utf-8") == text
        print("the list is current" if same else "the list differs: rebuild it")
        return 0 if same else 1
    OUT.write_text(text, encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
