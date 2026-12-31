#!/usr/bin/env python3
"""The Hebrew of Oxford's part titles, contents and provenance, kept in libraries_translations.db.

Reads the English of oxford_full_db.json, translates each text once through the Dicta client and
stores it in the table ``oxford_translations`` by its English, which is how Browse and the Info pane
look it up. About 6,000 texts, a little over an hour with priority access. It can be stopped and
started again: what is stored is not asked for again.

A translation that does not say all its English says (``faults``) is asked for again in shorter
pieces, and is stored only when nothing is missing; the rest are listed in ``--rejected``. What is
stored and would not pass today is asked for again too, but not a row whose ``translated_at`` ends
with "by hand": a person wrote or corrected it.

Work on a copy of the file (``--db``): the applications open theirs as one that never changes.

    python scripts/translate_oxford_metadata.py --db <copy> --limit 50
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

FIELDS = ("title", "contents", "provenance")
#: How ``translated_at`` ends where a person wrote or corrected the Hebrew: never asked for again.
BY_HAND = "by hand"
#: The heading every provenance opens with; it is put into Hebrew here, the same way each time.
PROVENANCE, PROVENANCE_HE = "Provenance and Acquisition", "מקור ורכישה:"
#: The languages a text names ("Language(s): Hebrew, Aramaic"), put into Hebrew here: the service left them out of
#: one long text in ten.
LANGUAGES = {"Hebrew": "עברית", "Judeo-Arabic": "ערבית-יהודית", "Aramaic": "ארמית", "Arabic": "ערבית",
             "Undetermined": "לא ידועה", "Palestinian Syriac": "סורית ארץ-ישראלית", "Ladino": "לאדינו",
             "Judeo-Persian": "פרסית-יהודית", "Georgian": "גאורגית", "Spanish": "ספרדית", "Greek": "יוונית"}
#: How long a piece is asked for at once: as the client cuts it, then shorter.
PIECES = (None, 40, 18)

_HEBREW, _LATIN = re.compile(r"[\u05d0-\u05ea]{2,}"), re.compile(r"[A-Za-z]{4,}")
#: "Fol. 14", "Fols. 13, 14" and "Fols. 19-26" at the head of a text: the service leaves them out too.
_LEAVES = re.compile(r"Fols?\.\s*(\d+[ab]?(?:\s?[-,]\s?\d+[ab]?)*)(?![\w-])")
#: "xxviii. 43", the chapter and verse; not "l. 5", "vv. 5" and "c. 5" (a line, verses, a chapter).
_VERSE = re.compile(r"(?<![\w.])(?!(?:ll?|vv|cc?)\. )([ivxlc]+)\. (\d+)")
_NUMBER = re.compile(r"(?<![\w.])\d+(?![\d.]*(?:st|nd|rd|th)\b)")
#: "xxviii" by itself, and "17,11-13".
_CHAPTER = re.compile(r"(?<![\w.])(?!(?:cc|vv)\b)(?=[ivxlc]{2})c{0,3}(?:xc|xl|l?x{0,3})(?:ix|iv|v?i{0,3})(?!\w)")
_PAIR = re.compile(r"(?<![\d,.])(\d{1,3}),(\d\d?)(?:-(\d\d?))?(?!\d|,\d)")
_ROMAN = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}
_LANGUAGE = "(?:" + "|".join(sorted(LANGUAGES, key=len, reverse=True)) + ")"
_NAMED = re.compile(rf"Language\(s\):\s*({_LANGUAGE}(?:, {_LANGUAGE})*)(?![\w-])")
_SHELFMARK = re.compile(r"MSS?\.\s[A-Z][a-z]+\.\s[a-z]\.\s\d+(?:\s\(P\))?")


def texts_of(volumes: dict) -> dict:
    """{English: the field it is first in}, without what has no English to translate."""
    out: dict = {}
    for parts in volumes.values():
        for part in parts.values():
            for field in FIELDS:
                text = ((part.get("metadata") or {}).get(field) or "").strip()
                if re.search(r"[A-Za-z]{2}", text) and not _SHELFMARK.fullmatch(text):
                    out.setdefault(text, field)
    return out


def languages(named: str) -> str:
    """"Hebrew, Aramaic" as the Hebrew text says it."""
    names = [LANGUAGES[name] for name in dict.fromkeys(named.split(", "))]      # some are named twice
    return ("שפות: " if len(names) > 1 else "שפה: ") + ", ".join(names)


def _spelt(word: str) -> str:
    """A word without what spelling adds to it: סוטא and סוטה, פסחין and פסחים, קדושין and קידושין."""
    return re.sub("[אהוי]", "", word).replace("ן", "ם")


def _roman(numeral: str) -> int:
    worth = [_ROMAN[letter] for letter in numeral]
    return sum(-one if one < after else one for one, after in zip(worth, worth[1:] + [0]))


def _letters(number: int) -> str:
    """The number in Hebrew letters: 132 is קלב. From 500 on, a page of a printed book and no folio, in figures."""
    if not 0 < number < 500:
        return str(number)
    if number % 100 in (15, 16):
        return " קרשת"[number // 100].strip() + ("טו" if number % 100 == 15 else "טז")
    return (" קרשת"[number // 100] + " יכלמנסעפצ"[number // 10 % 10] + " אבגדהוזחט"[number % 10]).replace(" ", "")


def _says(hebrew: str, number: int) -> bool:
    """Is the number there, in figures or in letters (קלב, קל"ב, בקלב, קלב:)?"""
    if re.search(rf"(?<!\d)0*{number}(?!\d)", hebrew):
        return True
    if not 0 < number < 500:
        return False
    letters = "[\"'\u05f3\u05f4]?".join(_letters(number))
    return bool(re.search(rf"(?<![\u05d0-\u05ea])[בולמה]?{letters}(?![\u05d0-\u05ea]{{2}}|[\u05d2-\u05ea])", hebrew))


def numbers_lost(english: str, hebrew: str) -> list:
    """The chapters, verses, folios and years of *english* that *hebrew* does not have."""
    wanted = [(found.group(), number) for found in _VERSE.finditer(english)
              if int(found.group(2)) < 177 or found.group() not in hebrew      # a journal's volume and page
              for number in (_roman(found.group(1)), int(found.group(2)))]
    wanted += [(found, int(found)) for found in _NUMBER.findall(_VERSE.sub(" ", english))]
    return list(dict.fromkeys(said for said, number in wanted if not _says(hebrew, number)))


def in_letters(english: str) -> str:
    """The text with its chapters in Hebrew letters, which the service keeps: it reads "lix" as 39 at times."""
    english = _VERSE.sub(lambda found: f"{_letters(_roman(found.group(1)))}, {found.group(2)}", english)
    english = _CHAPTER.sub(lambda found: _letters(_roman(found.group())), english)
    return _PAIR.sub(lambda found: found.group() if int(found.group(1)) >= 500 else
                     ",".join(map(_letters, map(int, found.group(1, 2))))
                     + (f"-{_letters(int(found.group(3)))}" if found.group(3) else ""), english)


def leaves(named: str) -> str:
    """"13, 14" as the Hebrew text opens with it."""
    return ("דף " if named.isalnum() else "דפים ") + named.replace("a", "א").replace("b", "ב")


def faults(english: str, hebrew: str) -> list:
    """What shows that *hebrew* is not the whole of *english*, or says more than it."""
    out = []
    if not re.search(r"[\u05d0-\u05ea]", hebrew):
        return ["no Hebrew"]
    quoted, there = Counter(_HEBREW.findall(english)), Counter(_HEBREW.findall(hebrew))
    # A letter may be joined before a quoted word ("מברכות"), so it is looked for inside the words.
    spelt = {_spelt(word) for word in there}
    missing = [word for word in quoted if word not in there and word not in hebrew
               and not (len(_spelt(word)) > 1 and _spelt(word) in spelt)]
    if len(missing) > 0.1 * len(quoted):
        out.append("quoted Hebrew is missing: " + " ".join(missing[:5]))
    if any(languages(named) not in hebrew for named in _NAMED.findall(english)):
        out.append("the languages are missing")
    lost = numbers_lost(english, hebrew)
    if lost:
        out.append("numbers are missing: " + ", ".join(lost[:5]))
    left, all_ = _LATIN.findall(hebrew), _LATIN.findall(english)
    if len(left) > 1 and len(left) > 0.3 * len(all_):
        out.append("left in English: " + " ".join(left[:5]))
    share = len(hebrew) / len(english)
    if len(english) >= 40 and not 0.45 <= share <= 1.35 or share > 3:
        out.append(f"length {share:.2f} of the English")
    if _repeated(hebrew) > _repeated(english) + 2:
        out.append("repeats itself")
    return out


def _repeated(text: str) -> int:
    """How many times its commonest four words in a row are there."""
    words = text.split()
    return max(Counter(tuple(words[at:at + 4]) for at in range(len(words) - 3)).values(), default=0)


def translated(english: str, ask) -> tuple:
    """(*english* in Hebrew, its faults): the first of the ways to cut it that has none, or the one
    with the fewest. *ask*: a piece of text to its translation, or None when the service fails."""
    from shared.dicta_client import _sanitize_text, _split_by_words
    text, opening = _sanitize_text(english), ""
    if text.startswith(PROVENANCE + " "):
        text, opening = text[len(PROVENANCE):].strip(), PROVENANCE_HE + " "
    leaf = _LEAVES.match(text)
    if leaf and text[leaf.end():].strip():
        text, opening = text[leaf.end():].strip(), leaves(leaf.group(1)) + " "
    lettered = in_letters(text)
    ways = [(form, words) for words in PIECES for form in dict.fromkeys((text, lettered))]
    best, whole = None, 0
    for said_so, words in ways:
        # Every second one is the languages a text names, which the service is not asked for.
        between = [part.strip() for part in _NAMED.split(said_so)]
        pieces = [(piece, bool(at % 2)) for at, part in enumerate(between) if part
                  for piece in (_split_by_words(part, words) if words and not at % 2 else [part])]
        if words and len(pieces) == whole:              # short: there is nothing to cut
            continue
        whole = whole or len(pieces)
        said = [languages(piece) if named else ask(piece) for piece, named in pieces]
        if not all(said):
            continue
        hebrew = " ".join(said)
        wrong = faults(text, hebrew)
        if best is None or len(wrong) < len(best[1]):
            best = opening + hebrew, wrong
        if not wrong:
            break
    return best or ("", ["the service gave nothing"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", required=True, help="a copy of libraries_translations.db, written to")
    parser.add_argument("--source", default=str(PROJECT_ROOT / "oxford_full_db.json"))
    parser.add_argument("--rejected", help="where to list what was not stored (default: beside --db)")
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    from shared.dicta_client import MAX_WORKERS, PRIORITY_ACCESS, build_few_shot_prompt, load_few_shot_template, translate_text
    if not Path(args.db).is_file():
        parser.error(f"{args.db} is not there")
    texts = texts_of(json.loads(Path(args.source).read_text(encoding="utf-8")))
    prompt = build_few_shot_prompt(load_few_shot_template(str(PROJECT_ROOT / "data" / "few_shot_en2he_scholarly.json")), "en2he")

    def ask(piece: str):
        said = translate_text(piece, prompt, "en2he")
        if not PRIORITY_ACCESS:
            time.sleep(3)
        return said

    with closing(sqlite3.connect(args.db)) as db:
        db.execute("CREATE TABLE IF NOT EXISTS oxford_translations (english_text TEXT PRIMARY KEY, hebrew_text TEXT, "
                   "field_type TEXT, translated_at TEXT)")
        db.commit()
        stored = {english: str(at).endswith(BY_HAND) or not faults(english, hebrew) for english, hebrew, at
                  in db.execute("SELECT english_text, hebrew_text, translated_at FROM oxford_translations")}
        wanted = [text for text in texts if not stored.get(text)]
        if args.limit:
            wanted = wanted[:args.limit]
        print(f"{len(texts)} texts, {sum(stored.values())} stored, {len(wanted)} to translate", flush=True)
        rejected, start = [], time.time()
        with ThreadPoolExecutor(MAX_WORKERS if PRIORITY_ACCESS else 1) as pool:
            asked = {pool.submit(translated, text, ask): text for text in wanted}
            try:
                for at, one in enumerate(as_completed(asked), 1):
                    text, (hebrew, wrong) = asked[one], one.result()
                    if wrong:
                        rejected.append({"english": text, "hebrew": hebrew, "faults": wrong, "field": texts[text]})
                        db.execute("DELETE FROM oxford_translations WHERE english_text = ?", (text,))
                    else:
                        db.execute("INSERT OR REPLACE INTO oxford_translations VALUES (?, ?, ?, ?)",
                                   (text, hebrew, texts[text], datetime.now(timezone.utc).isoformat()))
                    db.commit()
                    if at % 100 == 0 or at == len(wanted):
                        each = (time.time() - start) / at
                        print(f"{at}/{len(wanted)}, {len(rejected)} not stored, "
                              f"{each * (len(wanted) - at) / 60:.0f} minutes left", flush=True)
            except KeyboardInterrupt:
                pool.shutdown(cancel_futures=True)
                print("Stopped; run it again to go on.")
    listed = Path(args.rejected or f"{args.db}.rejected.json")
    listed.write_text(json.dumps(rejected, ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
