# -*- coding: utf-8 -*-
"""What a correction changed: the words taken out and the words put in, in their place.

A correction keeps two whole pages of text, the automatic reading and the corrected one. Read side by
side they look the same; what a reader wants is the few words that differ.

* ``compare(original, corrected)`` -- the corrected page line by line, each line a row of pieces: words
  that stayed, words taken out (where they stood) and words put in. ``Comparison`` also counts the
  places, lists them (``changes``), and says when so much was read anew that the two texts are better
  read whole (``rewritten``).
* ``folded(lines)`` -- the lines with every long run of unchanged ones folded into its count.

Words are compared exactly as written, codepoint by codepoint: nothing is normalized, so a dot, a
bracket or a vowel sign that was added is a change. Only the space between words is not compared, so a
line broken elsewhere is no change of words (``Comparison.same_words``).

Pure Python: the website draws it now, and the desktop can. Tests: tests/test_text_changes.py.
"""
from __future__ import annotations

from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import NamedTuple, Optional, Union

SAME, OUT, IN = 'same', 'out', 'in'
#: From this share of the page's words changed, marks among the words hide the text more than they explain it.
REWRITTEN_SHARE = 0.6
#: Unchanged lines kept on each side of a change, and the shortest run worth folding.
LINES_AROUND, SHORTEST_FOLD = 1, 3


class Piece(NamedTuple):
    kind: str
    text: str


class Change(NamedTuple):
    """One place: the words before and after (either may be empty), and the word that stands on each side."""
    before: str
    after: str
    lead: str = ''
    tail: str = ''


class Fold(NamedTuple):
    """Unchanged lines left out."""
    lines: tuple


Line = tuple                    # of Piece


@dataclass(frozen=True)
class Comparison:
    lines: tuple                # of Line: the corrected page, with what was taken out where it stood
    changes: tuple              # of Change, in the page's order
    share: float                # of the longer text's words, how many changed

    @property
    def same_words(self) -> bool:
        return not self.changes

    @property
    def rewritten(self) -> bool:
        return self.share >= REWRITTEN_SHARE


def _words(text: str) -> tuple[list[str], list[int]]:
    """The words of *text*, and the line each stands on."""
    words, lines = [], []
    for n, line in enumerate((text or '').replace('\r\n', '\n').replace('\r', '\n').split('\n')):
        for word in line.split():
            words.append(word)
            lines.append(n)
    return words, lines


def compare(original: Optional[str], corrected: Optional[str]) -> Comparison:
    a, _ = _words(original or '')
    b, line_of = _words(corrected or '')
    rows: list[list[Piece]] = [[] for _ in range((line_of[-1] if line_of else 0) + 1)]
    changes: list[Change] = []
    changed = at = 0

    def put(kind: str, words: list[str], line: int) -> None:
        if not words:
            return
        row = rows[line]
        if row and row[-1].kind == kind:
            row[-1] = Piece(kind, f'{row[-1].text} {" ".join(words)}')
        else:
            row.append(Piece(kind, ' '.join(words)))

    # autojunk off: it drops the commonest words of a long page from the comparison
    for op, i1, i2, j1, j2 in SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
        if op != 'equal':
            # what was taken out stands before what took its place, or after the word it followed
            at = line_of[j1] if j2 > j1 else at
            put(OUT, a[i1:i2], at)
            changes.append(Change(' '.join(a[i1:i2]), ' '.join(b[j1:j2]),
                                  b[j1 - 1] if j1 else '', b[j2] if j2 < len(b) else ''))
            changed += max(i2 - i1, j2 - j1)
        for j in range(j1, j2):
            at = line_of[j]
            put(SAME if op == 'equal' else IN, [b[j]], at)
    return Comparison(tuple(tuple(row) for row in rows if row), tuple(changes),
                      min(1.0, changed / max(len(a), len(b), 1)))


def _unchanged(line: Line) -> bool:
    return all(piece.kind == SAME for piece in line)


def folded(lines: tuple, around: int = LINES_AROUND, shortest: int = SHORTEST_FOLD) -> list[Union[Line, Fold]]:
    """*lines* with each run of at least *shortest* unchanged ones, beyond *around* beside a change, as a
    ``Fold``. A page with no change is not folded."""
    marked = [n for n, line in enumerate(lines) if not _unchanged(line)]
    if not marked:
        return list(lines)
    keep = {k for n in marked for k in range(n - around, n + around + 1)}
    out: list[Union[Line, Fold]] = []
    run: list = []

    def close() -> None:
        out.extend([Fold(tuple(run))] if len(run) >= shortest else run)
        run.clear()

    for n, line in enumerate(lines):
        if n in keep:
            close()
            out.append(line)
        else:
            run.append(line)
    close()
    return out


__all__ = ['Change', 'Comparison', 'Fold', 'IN', 'OUT', 'Piece', 'SAME', 'compare', 'folded']
