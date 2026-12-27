# -*- coding: utf-8 -*-
"""What a Joins Lab search asks for: a line of words as the engine takes it, and the whole search in a
sentence -- "Pages where a line has X and the next line ends with Y." The form shows it beside Find and
follows every change; once the search ran it stands in the form's place.

A line of the search is ``{"text", "mods", "place", "gap"}``: its words as typed; its options (``MODS``);
where they stand in the line (``PLACES``); how many lines stand between it and the next. A slash between
words means "or", and a ``|`` beside a word that it opens a line or closes one (``shared/line_marks.py``).

The website's are ``web/pages/joins_sentence.py`` and ``joins_simple.py``; both say the same. Pure: rich text
whose only markup is ``<b>`` round the reader's own words, escaped. Tests: tests/test_desktop_joins_forms.py.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from html import escape
from typing import Iterable, Optional

from genizah_core import tr
from shared.indexer import EDGE_LINES
from shared.joins_lab import BuilderRow, SideQuery
from shared.line_marks import edges, lines_of, marked_lines

#: A line's options and their names. ``negation`` leaves the words out, whatever else is chosen.
MODS = (("prefix", "Prefixes"), ("suffix", "Suffixes"), ("plene", "Plene/Defective"),
        ("wildcard_prefix", "Wildcard before"), ("wildcard_suffix", "Wildcard after"), ("negation", "Exclude"))
#: Where the words stand in their line: anywhere, first, last, or alone.
PLACES = ("any", "start", "end", "whole")

_FIRST = {"any": "a line has {words}", "start": "a line starts with {words}", "end": "a line ends with {words}",
          "whole": "a line is {words}"}
_NEXT = {"any": "the next line has {words}", "start": "the next line starts with {words}",
         "end": "the next line ends with {words}", "whole": "the next line is {words}"}
_LATER = {"any": "{gap}, a line has {words}", "start": "{gap}, a line starts with {words}",
          "end": "{gap}, a line ends with {words}", "whole": "{gap}, a line is {words}"}
_ON_PAGE = {"start": "The words open the page.", "end": "The words close the page."}
#: A group with its own signs, typed whole, or one word.
_WORD = re.compile(r"[-%#*]*\([^()]*\)[#*]*|\S+")


@dataclass(frozen=True)
class Ask:
    """A search as a form asks for it, ready to run. ``way``: 'search', a query of the texts (``query`` in
    ``mode``, with the Advanced syntax's ``options`` where it is one of lines, ``position`` on the page,
    ``between`` two words), and with ``other`` the leaf's other side; or 'fill', the ``places`` at a tear.
    ``hits``: ``hit_lines``, what a result marks."""
    way: str
    sentence: str = ""
    query: str = ""
    mode: str = "exact"
    options: Optional[dict] = None
    position: Optional[str] = None
    between: int = 0
    other: Optional[SideQuery] = None
    other_options: Optional[dict] = None
    combine: str = "AND"
    places: tuple = ()
    fill: dict = field(default_factory=dict)
    hits: tuple = ()


# -- a line of words, as the engine takes it --------------------------------------------------------

def _one_word(word: str, mods: dict) -> str:
    """One word, or the words a slash parts, with the line's options as the Advanced syntax writes them."""
    group = "/" in word or word.startswith("(")
    if "/" in word and not word.startswith(("(", "-", "%", "#", "*")):
        word = "(" + "/".join(part for part in word.split("/") if part) + ")"
    if mods.get("negation"):
        return "-" + word
    if mods.get("plene"):
        word = "%" + word
    if mods.get("prefix"):
        word = "#" + word
    if mods.get("suffix"):
        word += "#"
    if mods.get("wildcard_prefix") and not group:       # the syntax has none before a group
        word = "*" + word
    if mods.get("wildcard_suffix"):
        word += "*"
    return word


def line_term(text: str, mods: Optional[dict] = None) -> str:
    """The words of one line in the Advanced syntax: the options on each word, "a / b" as "(a/b)"."""
    text = re.sub(r"\s*/\s*", "/", str(text or "")).strip("/ ")
    return " ".join(_one_word(word, mods or {}) for word in _WORD.findall(text) if word.strip("/"))


def _as_marked(lines: Iterable[dict]) -> list[dict]:
    """The lines with the ``|`` typed in them read, a line that runs over a line's end as several."""
    return marked_lines([{
        "words": [{"term": line.get("text") or "", "mods": line.get("mods") or {}}],
        "line_start": line.get("place") in ("start", "whole"), "line_end": line.get("place") in ("end", "whole"),
        "gap_to_next_line": int(line.get("gap") or 0)} for line in lines])


def side_query(lines: Iterable[dict], variants: bool = False, on_page: Optional[str] = None,
               between: int = 0) -> Optional[SideQuery]:
    """The lines as the engine's query, None with nothing typed; *on_page*: 'start', 'end' or None; *between*:
    how many other words may stand between two of a line's. An empty line between two others is a line that may
    hold anything; before the first or after the last it says nothing."""
    rows: list[BuilderRow] = []
    for line in _as_marked(lines):
        term = " ".join(line_term(word["term"], word.get("mods")) for word in line["words"]).strip()
        gap = int(line["gap_to_next_line"])
        if term:
            if between:
                term = f" [{between}] ".join(term.split())
            rows.append(BuilderRow(term=term, line_start=bool(line["line_start"]), line_end=bool(line["line_end"]),
                                   gap_to_next=gap))
        elif rows:
            rows[-1] = replace(rows[-1], gap_to_next=rows[-1].gap_to_next + 1 + gap)
    return SideQuery(rows=tuple(rows), variants=variants, page_position=on_page) if rows else None


def simple_lines(text: str) -> list[dict]:
    """The simple search's text as lines, when a ``|`` in it makes it one of lines; [] otherwise."""
    lines = lines_of(text)
    if "|" not in text or not lines:
        return []
    return [{"text": words, "mods": {}, "gap": 0,
             "place": "whole" if starts and ends else "start" if starts else "end" if ends else "any"}
            for words, starts, ends in lines]


# -- the search in words ----------------------------------------------------------------------------

def said(words: str) -> str:
    """The reader's own words in the sentence, bold and read from the right whatever stands beside them."""
    return f"<b>\u2067{escape(words)}\u2069</b>"


def _place(line: dict) -> str:
    starts, ends = line.get("line_start"), line.get("line_end")
    return "whole" if starts and ends else "start" if starts else "end" if ends else "any"


def clauses(lines: Iterable[dict]) -> list[str]:
    """"a line has X", "the next line ends with Y"... of the lines with words in them."""
    out: list[str] = []
    gap = 0
    for line in _as_marked(lines):
        term = " ".join(str(word["term"]) for word in line["words"]).strip(" /")
        left_out = any((word.get("mods") or {}).get("negation") for word in line["words"])
        if not term:
            gap += 1 + int(line["gap_to_next_line"]) if out else 0
            continue
        words = tr("{words} without {others}").format(words="", others=said(term)).strip() if left_out else said(term)
        where = _place(line)
        if not out:
            out.append(tr(_FIRST[where]).format(words=words))
        elif gap == 0:
            out.append(tr(_NEXT[where]).format(words=words))
        else:
            between = tr("after one more line") if gap == 1 else tr("after {n} more lines").format(n=gap)
            out.append(tr(_LATER[where]).format(gap=between, words=words))
        gap = int(line["gap_to_next_line"])
    return out


def _joined(parts: list[str]) -> str:
    if len(parts) < 2:
        return "".join(parts)
    return tr("{first} and {last}").format(first=", ".join(parts[:-1]), last=parts[-1])


def lines_sentence(lines: Iterable[dict], on_page: Optional[str] = None, variants: bool = False,
                   other: Iterable[dict] = (), combine: str = "AND", alone: bool = False) -> str:
    """The search line by line in a sentence, '' with nothing typed. *other*: the lines of the leaf's other
    side, when it is searched too, narrowing (AND) or adding (OR); *alone*: only what is said of them."""
    own, there, parts = clauses(lines), clauses(other), []
    if not own and not alone:
        return ""
    if own:
        parts.append(tr("Pages where {clauses}.").format(clauses=_joined(own)))
    if on_page in _ON_PAGE:
        parts.append(tr(_ON_PAGE[on_page]))
    if variants:
        parts.append(tr("Other spellings count too."))
    if there:
        parts.append(tr("Or, on the other side of the leaf, {clauses}." if combine == "OR"
                        else "And on the other side of the leaf, {clauses}.").format(clauses=_joined(there)))
    return " ".join(parts)


def simple_sentence(text: str, kind: str = "exact", between: int = 0, on_page: str = "anywhere") -> str:
    """The simple search in a sentence, '' with nothing typed."""
    text = str(text or "").strip()
    if not text:
        return ""
    where = {"first": tr("Only in the first {n} lines of a page.").format(n=EDGE_LINES),
             "last": tr("Only in the last {n} lines of a page.").format(n=EDGE_LINES)}.get(on_page, "")
    lines = simple_lines(text) if kind in ("exact", "variants") else []
    if lines:
        parts = [lines_sentence(lines)]
    elif kind == "fuzzy":
        words, starts, ends = edges(text)
        parts = [tr("Pages that have {words}, or nearly: a letter or two may differ.").format(words=said(words))]
        if starts or ends:
            parts.append(tr("It is a whole line." if starts and ends else "It opens a line." if starts else "It closes a line."))
    elif kind == "regex":
        parts = [tr("Pages where something matches {words}.").format(words=f"<b>\u2068{escape(text)}\u2069</b>")]
    else:
        parts = [tr("Pages that have {words}.").format(words=said(text))]
        if between and len(text.split()) > 1:
            parts.append(tr("Up to {n} words may stand between them.").format(n=between))
    if kind == "variants":
        parts.append(tr("Other spellings count too."))
    return " ".join(part for part in [*parts, where] if part)


def hit_lines(lines: Iterable[dict], loose: bool = False) -> list[list]:
    """[line, how many words, where in the line] for each line searched, counted from the first: what a result
    marks in the lines it found. [] where that cannot be told (one line, words left out, *loose*: words with
    others between them or lines read from both ends), and the whole match is marked."""
    out: list[list] = []
    at = 0
    for line in [] if loose else _as_marked(lines):
        words = " ".join(line_term(word["term"]) for word in line["words"]).split()
        if words:
            if any((word.get("mods") or {}).get("negation") for word in line["words"]):
                return []
            out.append([at, len(words), _place(line).replace("whole", "start")])
        at += 1 + int(line["gap_to_next_line"])
    out = [[at - out[0][0], n, place] for at, n, place in out]
    if len(out) < 2 or any(place == "any" for _at, _n, place in out[1:-1]):
        return []
    return out


# -- the missing words -------------------------------------------------------------------------------

_WHERE = {"left": "on the left: {words}", "right": "on the right: {words}", "above": "above: {words}",
          "below": "below: {words}"}
_ON_IT = {("first",): "the page's first line is on the fragment", ("last",): "the page's last line is on the fragment",
          ("first", "last"): "the page's first and last lines are on the fragment"}


def _typed(words: str) -> str:
    words, starts, ends = edges(words)
    where = tr("a whole line") if starts and ends else tr("starts a line") if starts else tr("ends a line") if ends else ""
    return said(words) + (f" ({where})" if where else "")


def fill_sentence(places: Iterable[dict], on_it: Iterable[str] = ()) -> str:
    """The missing words side by side: "Missing on the left: X … Y; below: Z", and which edges of the page
    the fragment has (*on_it*: 'first', 'last')."""
    parts, places = [], list(places)
    for back in (False, True):
        for side in ("above", "right", "left", "below"):
            words = [str(p["words"]) for p in places if p["side"] == side and bool(p.get("back")) == back]
            if words:
                parts.append((tr("on the other side of the leaf, ") if back else "")
                             + tr(_WHERE[side]).format(words=" \u2026 ".join(_typed(w) for w in words)))
    if parts and tuple(on_it) in _ON_IT:
        parts.append(tr(_ON_IT[tuple(on_it)]))
    return tr("Missing {places}").format(places="; ".join(parts)) if parts else ""


__all__ = ["Ask", "MODS", "PLACES", "clauses", "fill_sentence", "hit_lines", "line_term", "lines_sentence", "side_query",
           "simple_lines", "simple_sentence"]
