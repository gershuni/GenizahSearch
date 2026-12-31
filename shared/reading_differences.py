# -*- coding: utf-8 -*-
"""Where a page's automatic readings differ: the words of the one on show that no other reading has.

The readings are MiDRASH-v0.8, MiDRASH-Dicta (``shared/new_readings.py``) and Kraken's, which
``word_positions.db`` holds with its word places. Lines and words are paired by the word places' own
matching (``shared/word_positions.py``), and only letters are compared: brackets, points, final forms
and spaces are no difference. Browse marks the words and shows the others on a press
(``web/components/reading_differences.py``, ``desktop/reading_differences.py``); no text is changed.

A mark says "check this word", not "this is wrong". On 459 pages that scholars edited it was put on 21% of the
words where MiDRASH-Dicta was shown and on 24% where MiDRASH-v0.8 was. Of the marked words 27% and 47% were not
as in the edition; of the others, 4%.

Fail closed: nothing without Kraken's reading of the page, for a text that is not one of the page's own
automatic readings (an edition, a correction), or where Kraken's reading is not of the same writing.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Any, Iterable, Iterator, Mapping, Optional

from shared.new_readings import SOURCE as DICTA
from shared.transcription_credits import MIDRASH_V08_NAME as V08
from shared.word_positions import MIN_SHARE, MIN_WORDS, _pair_lines, _pair_words, _shown_lines, letters
from shared.word_positions_service import KRAKEN as KRAKEN_ORIGIN
from shared.word_positions_service import get_word_positions_service, word_positions_enabled

ENV_ENABLED = "READING_DIFFERENCES_ENABLED"
KRAKEN = "Kraken"
#: The words are marked, quietly, until the reader turns the marks off (both apps keep the choice).
MARKED_AT_FIRST = True

SAME, DIFFERS, ABSENT, NO_LINE = "same", "differs", "absent", "no line"


def reading_differences_enabled() -> bool:
    """The switch, on unless turned off; and the word places', whose file has Kraken's readings."""
    return (os.environ.get(ENV_ENABLED, "").strip().lower() not in ("0", "false", "no", "off")
            and word_positions_enabled())


@dataclass(frozen=True)
class Other:
    """What another reading has where the shown one has a word (or, for ``Difference.missing``, none)."""
    state: str
    text: str = ""


@dataclass(frozen=True)
class Difference:
    """A word of the shown text that no other reading has; or, *missing*, the space between two words
    where every other reading has a word."""
    start: int
    end: int
    others: tuple[Other, ...]           # in the order of ``Differences.names``
    missing: bool = False


@dataclass(frozen=True)
class Differences:
    shown: str                          # the name of the reading on show
    names: tuple[str, ...]              # the other readings'
    words: tuple[Difference, ...]


def _pairs(a: list[Any], b: list[Any]) -> Iterator[tuple[list[int], list[int]]]:
    """``_pair_words``, which may hold one word against two, or two against one: right for a place, while here a word that
    both have stands by itself, and the word beside it is one that the other has not."""
    for s, o, _alike in _pair_words(a, b):
        after: list[tuple[list[int], list[int]]] = []
        if "".join(a[k].key for k in s) != "".join(b[k].key for k in o):
            while len(s) + len(o) > 2 and s and o and a[s[0]].key == b[o[0]].key:
                yield s[:1], o[:1]
                s, o = s[1:], o[1:]
            while len(s) + len(o) > 2 and s and o and a[s[-1]].key == b[o[-1]].key:
                after.insert(0, (s[-1:], o[-1:]))
                s, o = s[:-1], o[:-1]
        if s and o:
            yield s, o
        yield from after


def compare(shown: str, other: str) -> tuple[dict[tuple[int, int], Other], dict[int, str]]:
    """What *other* has for each word of *shown*, by the word's (start, end); and the words only *other*
    has, by the place in *shown* they would stand before. A line that only *other* has is in neither."""
    lines_s, lines_o = _shown_lines(shown), _shown_lines(other)
    out = {(w.start, w.end): Other(NO_LINE) for line in lines_s for w in line.words}
    extra: dict[int, str] = {}
    groups: list[tuple[set[int], set[int]]] = []        # lines that share a line are read together
    for i, j in sorted(_pair_lines(lines_s, lines_o)):
        hit = [g for g in groups if i in g[0] or j in g[1]]
        groups = [g for g in groups if g not in hit]
        groups.append(({i}.union(*(g[0] for g in hit)), {j}.union(*(g[1] for g in hit))))

    def said(words: Any) -> str:
        return other[words[0].start:words[-1].end].replace("\n", " ")

    for left, right in groups:
        a = [w for i in sorted(left) for w in lines_s[i].words]
        b = [w for j in sorted(right) for w in lines_o[j].words]
        at_a = at_b = 0
        for s, o in [*_pairs(a, b), ([len(a)], [len(b)])]:
            alone_a, alone_b = a[at_a:s[0]], b[at_b:o[0]]       # neither found its like: they face each other
            for k, w in enumerate(alone_a):
                facing = alone_b if len(alone_a) != len(alone_b) else alone_b[k:k + 1]
                out[w.start, w.end] = Other(DIFFERS, said(facing)) if facing else Other(ABSENT)
            if alone_b and not alone_a and at_a < len(a):
                extra[a[at_a].start] = said(alone_b)
            if s[0] < len(a):
                same = "".join(a[k].key for k in s) == "".join(b[k].key for k in o)
                for k in s:
                    out[a[k].start, a[k].end] = Other(SAME if same else DIFFERS, said([b[n] for n in o]))
            at_a, at_b = s[-1] + 1, o[-1] + 1
    return out, extra


def _is_of_this_writing(words: Mapping[tuple[int, int], Other], text: str) -> bool:
    """Do enough words agree for the two to be readings of one page? As ``word_positions.marks_for`` asks."""
    long = [other.state == SAME for (start, end), other in words.items() if len(letters(text[start:end])) >= 3]
    return sum(long) >= MIN_WORDS or bool(long) and sum(long) >= max(3, MIN_SHARE * len(long))


def differences(text: str, readings: Mapping[str, str], kraken: Iterable[str]) -> Optional[Differences]:
    """The marks of *text*, the one on show. *readings*: the page's other automatic readings by name, *text*
    itself among them. *kraken*: Kraken's readings of the page's photographs: the one nearest to *text*
    speaks for it. None where nothing can be said (the module docstring)."""
    shown = next((name for name, own in readings.items() if own and own == text), None)
    if shown is None:
        return None
    compared = max((compare(text, own) for own in kraken if own),
                   key=lambda c: sum(o.state == SAME for o in c[0].values()), default=None)
    if compared is None or not _is_of_this_writing(compared[0], text):
        return None
    names = [name for name, own in readings.items() if own and name != shown]
    all_of_them = [compare(text, readings[name]) for name in names] + [compared]
    found = []
    for start, end in compared[0]:
        others = tuple(words[start, end] for words, _extra in all_of_them)
        states = {o.state for o in others}
        if SAME not in states and states & {DIFFERS, ABSENT}:
            found.append(Difference(start, end, others))
    for at in compared[1]:
        before = len(text[:at].rstrip(" \t"))       # a missing word at a line's edge has no space to mark
        if all(at in extra for _words, extra in all_of_them) and 0 < before < at and text[before - 1] != "\n":
            found.append(Difference(before, at, tuple(Other(DIFFERS, extra[at]) for _words, extra in all_of_them), True))
    return Differences(shown, (*names, KRAKEN), tuple(sorted(found, key=lambda d: d.start)))


def page_differences(sys_id: str, ie: Any, p_num: int, text: str, v08: str, dicta: str,
                     name: str = DICTA) -> Optional[Differences]:
    """``differences`` of the page's *text* on show, with Kraken's readings from the word places' file. *name*: what
    the reading *dicta* is called (``new_readings.name_of``). Reads a file and compares whole pages: never on a
    window's own thread or a server's event loop."""
    readings = {name: dicta, V08: v08}
    if not text or text not in readings.values() or not reading_differences_enabled():
        return None
    service = get_word_positions_service()
    if not service.is_available():
        return None
    kraken = dict.fromkeys(reading.text or "" for _provider, _fit, reading in service.readings(sys_id, ie, p_num)
                           if reading.origin == KRAKEN_ORIGIN)
    return differences(text, readings, kraken)


def letter_parts(text: str, shown: str) -> list[tuple[str, bool]]:
    """*text* in pieces, each with whether its letters are ones the *shown* word does not have there. A sign that is no
    letter (a point, a bracket, a space) goes with the letter before it."""
    at = [i for i, c in enumerate(text) if letters(c)]
    same: set[int] = set()
    for _a, b, size in SequenceMatcher(None, letters(shown), "".join(letters(text[i])[:1] for i in at),
                                       autojunk=False).get_matching_blocks():
        same.update(at[b:b + size])
    out: list[tuple[str, bool]] = []

    def pieces() -> Iterator[tuple[str, bool]]:
        new = False
        for i, c in enumerate(text):
            new = i not in same if letters(c) else new
            yield c, new
    for c, new in pieces():
        if out and out[-1][1] == new:
            out[-1] = out[-1][0] + c, new
        else:
            out.append((c, new))
    return out


Row = tuple[tuple[str, ...], str, list[tuple[str, bool]]]


def card_rows(found: Differences, word: Difference, text: str) -> list[Row]:
    """What the card of a marked word says, a row for each different reading of it, the one on show first:
    (whose, the state, ``letter_parts`` of the word). Readings with the same letters share a row."""
    own = "" if word.missing else text[word.start:word.end]
    rows: list[Row] = [((found.shown,), ABSENT if word.missing else SAME, [(own, False)] if own else [])]
    known: dict[tuple[str, str], int] = {}
    for name, other in zip(found.names, word.others):
        key = (other.state, letters(other.text))
        if key in known:
            at = known[key]
            rows[at] = ((*rows[at][0], name), *rows[at][1:])
            continue
        known[key] = len(rows)
        rows.append(((name,), other.state, letter_parts(other.text, own or other.text)))
    return rows
