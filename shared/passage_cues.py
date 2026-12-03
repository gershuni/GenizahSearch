# -*- coding: utf-8 -*-
"""Marked words in a letter-level search: parsed from the source text, found
beside the parallels.

A researcher marks a word or phrase in the source text with one asterisk on
each side, as in `*השעירים*` or `*מחוצצי טבילה*`. The marks never change what
is searched: the clean text (the same letters, without the marking asterisks)
goes to retrieval, so a word misread in a manuscript's transcription cannot
make a parallel disappear. A marked word found beside a verified match is
shown with that parallel, and the page can show only such parallels.

Parsing is deliberately conservative (a pasted transcription can hold literal
asterisks, and a lone `*` line separates pasted witnesses,
shared/passage_fusion.py::split_pasted):

- A pair counts only on one line, and only when every asterisk on that line
  makes a valid pair. An odd count, an empty pair, or a pair inside a word
  leaves the whole line as typed: no marked word, ordinary searchable text.
- The opening asterisk starts a word (no letter, mark or digit before it, a
  non-space after it); the closing one ends a word (a non-space before it, no
  letter, mark or digit after it).
- The marked text holds at least MIN_CUE_LETTERS searchable letters: two
  letters occur beside almost every match, so they would mark everything.

"Beside" (find_cue_hits) is the pilot's definition: the whole normalized word
falls inside an accepted window's matched core (unmerged, without the verify
margin -- `PassageHit.windows`), extended CUE_RADIUS letters on each side and
clipped to the page. It is an exact sequence of normalized letters, so it may
cross a word boundary or match part of a word. The radius is for finding the
word beside an accepted parallel; the verify margin (8 or 12) is for accepting
the parallel itself.
"""
from __future__ import annotations

import unicodedata
from dataclasses import dataclass

from shared.passage_normalize import norm_stream_fast

# Fewest searchable letters a marked word may have.
MIN_CUE_LETTERS = 3

# Letters on each side of a match's core within which a marked word counts.
CUE_RADIUS = 24


@dataclass(frozen=True)
class Cue:
    """One marked word or phrase of one source text.

    `text` is what was typed between the asterisks. `stream` is its
    normalized letters. `q0`/`q1` place it in the CLEAN text's letter stream
    (shared/passage_normalize.py::norm_stream), so the source excerpt can be
    cut the way a match's is.
    """
    text: str
    stream: str
    q0: int
    q1: int


def _is_word_char(ch: str) -> bool:
    return unicodedata.category(ch)[0] in ('L', 'M', 'N')


def _line_pairs(line: str):
    """The (open, close) asterisk positions of `line` when every asterisk on it
    makes a valid pair, else None."""
    stars = [i for i, ch in enumerate(line) if ch == '*']
    if not stars or len(stars) % 2:
        return None
    pairs = list(zip(stars[0::2], stars[1::2]))
    for a, b in pairs:
        inner = line[a + 1:b]
        if not inner or inner[0].isspace() or inner[-1].isspace():
            return None
        if a > 0 and _is_word_char(line[a - 1]):
            return None
        if b + 1 < len(line) and _is_word_char(line[b + 1]):
            return None
        if len(norm_stream_fast(inner)) < MIN_CUE_LETTERS:
            return None
    return pairs


def parse_cues(text: str) -> tuple[str, tuple[Cue, ...]]:
    """Return (clean text, marked words).

    The clean text is `text` without the asterisks of the valid pairs; every
    other character, literal asterisks included, is kept as typed. A text
    with no valid pair comes back unchanged (the same string), with no cues.
    """
    if not text or '*' not in text:
        return text, ()
    out: list = []
    spans: list = []           # (start, end) of each marked word in the clean text
    length = 0
    for line in text.splitlines(keepends=True):
        pairs = _line_pairs(line)
        if pairs is None:
            out.append(line)
            length += len(line)
            continue
        pos = 0
        for a, b in pairs:
            out.append(line[pos:a])
            length += a - pos
            inner = line[a + 1:b]
            spans.append((length, length + len(inner)))
            out.append(inner)
            length += len(inner)
            pos = b + 1
        out.append(line[pos:])
        length += len(line) - pos
    if not spans:
        return text, ()
    clean = ''.join(out)
    cues = []
    for start, end in spans:
        stream = norm_stream_fast(clean[start:end])
        q0 = len(norm_stream_fast(clean[:start]))
        cues.append(Cue(text=clean[start:end], stream=stream, q0=q0, q1=q0 + len(stream)))
    return clean, tuple(cues)


def cue_texts(text: str) -> list:
    """The marked words of `text`, as typed, in order and without repeats."""
    seen: list = []
    for cue in parse_cues(text)[1]:
        if cue.text not in seen:
            seen.append(cue.text)
    return seen


def find_cue_hits(page_stream: str, windows, cues, radius: int = CUE_RADIUS):
    """Where each marked word lies beside a match on one page.

    `windows` are the page's matched cores, `(r0, r1)` in `page_stream`
    (`PassageHit.windows`). Returns `[(cue, p0, p1)]`, one per marked word
    found (its first place on the page beside any core), in page order.
    """
    found = []
    n = len(page_stream)
    for cue in cues:
        if not cue.stream:
            continue
        best = None
        for r0, r1 in windows or ():
            lo = max(0, int(r0) - radius)
            hi = min(n, int(r1) + radius)
            at = page_stream.find(cue.stream, lo, hi)
            if at >= 0 and (best is None or at < best):
                best = at
        if best is not None:
            found.append((cue, best, best + len(cue.stream)))
    found.sort(key=lambda hit: hit[1])
    return found


def has_cue_hit(row: dict) -> bool:
    """True when a marked word was found beside this row's match."""
    return bool(row.get('cue_hits'))


def merge_cue_hits(rows):
    """The marked words found on one record across several rows (the
    contributors of a fused row, winner first): each word once, in the order
    first seen. None when no row was checked for marked words."""
    checked = False
    merged: list = []
    seen: set = set()
    patterns: list = []
    for row in rows:
        if 'cue_hits' not in row:
            continue
        checked = True
        for entry in row.get('cue_hits') or ():
            if entry.get('cue') not in seen:
                seen.add(entry.get('cue'))
                merged.append(entry)
        pattern = row.get('cue_pattern') or ''
        if pattern and pattern not in patterns:
            patterns.append(pattern)
    if not checked:
        return None
    return merged, '|'.join(patterns)
