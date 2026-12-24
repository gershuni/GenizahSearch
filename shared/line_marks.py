# -*- coding: utf-8 -*-
"""The ``|`` a reader types beside a word to say where in its line it stands: ``|word`` starts a line, ``word|``
ends one, and between two words it is the line's end itself. The Advanced syntax has always read it
(shared/responsa.py); the Joins Lab reads it in Exact and Variants too, and beside the words at a tear.

Pure. Tests: tests/test_line_marks.py.
"""
from __future__ import annotations

import re
from typing import Any

_TOKEN = re.compile(r'\|?[^\s|]+\|?|\|')
#: The Advanced sign for lines apart, ``[|3]``: its | is no mark, and beside it the Advanced syntax reads the others.
_LINES_APART = re.compile(r'\[\|\d+\]')


def lines_of(text: Any) -> list[tuple[str, bool, bool]]:
    """*text*'s lines, ``[(words, starts a line, ends a line), ...]``. A ``|`` before the first word or after
    the last one marks it with a space between them as well: people leave one."""
    text = re.sub(r'^\s*\|\s+', '|', str(text or ''))
    text = re.sub(r'\s+\|\s*$', '|', text)
    out: list = []
    words: list = []
    starts = False

    def _close(ends: bool) -> None:
        nonlocal words, starts
        if words:
            out.append((' '.join(words), starts, ends))
        words, starts = [], False

    for token in _TOKEN.findall(text):
        if token == '|':
            _close(False)
            continue
        if token.startswith('|'):
            _close(False)
            starts = True
        words.append(token.strip('|'))
        if token.endswith('|'):
            _close(True)
    _close(False)
    return out


def edges(text: Any) -> tuple[str, bool, bool]:
    """(the words, do they start a line, do they end one) of a box that is one line, whatever is inside it."""
    lines = lines_of(text)
    if not lines:
        return '', False, False
    return ' '.join(words for words, _s, _e in lines), lines[0][1], lines[-1][2]


def _split(words: list) -> list[tuple[list, bool, bool]]:
    """The boxes of one line as the lines their marks make of them, ``[(boxes, starts a line, ends one), ...]``."""
    out: list = []
    boxes: list = []
    starts = over = False       # the line being read starts at a mark; it is over, and the next word is another's

    def _close(ends: bool) -> None:
        nonlocal boxes, starts, over
        if boxes:
            out.append((boxes, starts, ends))
        boxes, starts, over = [], False, False

    for word in words:
        parts = lines_of(word.get('term'))
        if not parts and '|' in str(word.get('term') or ''):      # a | alone in its box
            over, starts = bool(boxes), starts or not boxes
        for n, (text, begins, ends) in enumerate(parts):
            if boxes and (over or begins or n):
                _close(False)
            starts = starts or (begins and not boxes)
            boxes.append({**word, 'term': text})
            if ends:
                _close(True)
    _close(over)
    return out


def marked_lines(lines: Any) -> list[dict]:
    """The search form's lines (``lines_state``) with the marks typed in their boxes read: out of the words, into
    ``line_start`` / ``line_end``. A line whose words run over a line's end, in one box or from one to the next,
    becomes several; one with lines apart typed in it (``[|3]``) stays as it is."""
    out: list = []
    for line in lines or []:
        typed = [w for w in line.get('words') or [] if str(w.get('term') or '').strip()]
        if not any('|' in str(w['term']) for w in typed) or any(_LINES_APART.search(str(w['term'])) for w in typed):
            out.append(line)
            continue
        parts = _split(typed)
        for n, (words, starts, ends) in enumerate(parts):
            first, last = n == 0, n == len(parts) - 1
            out.append({**line, 'words': words,
                        'line_start': starts or bool(first and line.get('line_start')),
                        'line_end': ends or bool(last and line.get('line_end')),
                        'gap_to_next_line': line.get('gap_to_next_line', 0) if last else 0})
    return out


__all__ = ['edges', 'lines_of', 'marked_lines']
