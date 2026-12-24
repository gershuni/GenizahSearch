# -*- coding: utf-8 -*-
"""What a Joins Lab search will find, in a sentence: "Pages where a line ends with X and the next line ends
with Y." The search form (web/components/joins_builder.py) shows it under the lines and follows every change,
so the lines, their places and the lines between them can be checked before the search runs.

Pure: takes the form's state (``get_state``), gives HTML whose only markup is ``<b>`` round the reader's own
words, escaped. Tests: tests/test_joins_sentence.py.
"""
from __future__ import annotations

from html import escape

from shared.line_marks import edges, marked_lines
from web.translations import tr

#: (where the words stand in the line, first line or a later one) -> the clause.
_FIRST = {'any': 'a line has {words}', 'start': 'a line starts with {words}', 'end': 'a line ends with {words}',
          'whole': 'a line is {words}'}
_NEXT = {'any': 'the next line has {words}', 'start': 'the next line starts with {words}',
         'end': 'the next line ends with {words}', 'whole': 'the next line is {words}'}
_LATER = {'any': '{gap}, a line has {words}', 'start': '{gap}, a line starts with {words}',
          'end': '{gap}, a line ends with {words}', 'whole': '{gap}, a line is {words}'}
_PLACE = {'start': 'The words open the page.', 'end': 'The words close the page.'}


def place_in_line(line: dict) -> str:
    if line.get('line_start') and line.get('line_end'):
        return 'whole'
    return 'start' if line.get('line_start') else 'end' if line.get('line_end') else 'any'


def _bold(text: str) -> str:
    return f'<b dir="rtl" translate="no">{escape(text)}</b>'


def line_words(line: dict) -> tuple[str, str]:
    """(the words the line must have, the words it must not), as typed."""
    have, without = [], []
    for word in line.get('words') or []:
        term = str(word.get('term') or '').strip()
        if term:
            (without if (word.get('mods') or {}).get('negation') else have).append(term)
    return ' '.join(have), ' '.join(without)


def _clauses(lines: list) -> list[str]:
    out: list[str] = []
    gap = 0
    for line in marked_lines(lines):
        have, without = line_words(line)
        if not have:
            gap += 1 + int(line.get('gap_to_next_line') or 0) if out else 0
            continue
        where = place_in_line(line)
        words = _bold(have)
        if without:
            words = tr('{words} without {others}').format(words=words, others=_bold(without))
        if not out:
            out.append(tr(_FIRST[where]).format(words=words))
        elif gap == 0:
            out.append(tr(_NEXT[where]).format(words=words))
        else:
            between = tr('after one more line') if gap == 1 else tr('after {n} more lines').format(n=gap)
            out.append(tr(_LATER[where]).format(gap=between, words=words))
        gap = int(line.get('gap_to_next_line') or 0)
    return out


def _joined(clauses: list[str]) -> str:
    if len(clauses) < 2:
        return ''.join(clauses)
    return tr('{first} and {last}').format(first=', '.join(clauses[:-1]), last=clauses[-1])


def search_sentence(state: dict, other: dict | None = None, combine: str = 'AND') -> str:
    """The sentence for the form's *state* ('' while nothing is typed); *other*: the form of the leaf's other
    side when it is searched too, narrowing (AND) or adding (OR)."""
    kind = state.get('search_type') or 'responsa'
    if kind in ('fuzzy', 'regex'):
        text, place = str(state.get('single_text') or '').strip(), state.get('text_position')
        if kind == 'fuzzy':
            text, starts, ends = edges(text)
            place = 'line_start' if starts else 'line_end' if ends else place
        if not text:
            return ''
        first = tr('Pages that have {words}, or nearly: a letter or two may differ.' if kind == 'fuzzy'
                   else 'Pages where something matches {words}.').format(words=_bold(text))
        where = {'line_start': 'It opens a line.', 'line_end': 'It closes a line.'}.get(place)
        if where:
            first += ' ' + tr(where)
    else:
        clauses = _clauses(state.get('lines_state') or [])
        if not clauses:
            return ''
        first = tr('Pages where {clauses}.').format(clauses=_joined(clauses))
    parts = [first]
    place = _PLACE.get(state.get('text_position') or '')
    if place:
        parts.append(tr(place))
    if kind == 'variants' or (kind == 'responsa' and state.get('variants_on')):
        parts.append(tr('Other spellings count too.'))
    if other:
        there = _clauses(other.get('lines_state') or [])
        if there:
            parts.append(tr('And on the other side of the leaf, {clauses}.' if combine != 'OR'
                            else 'Or, on the other side of the leaf, {clauses}.').format(clauses=_joined(there)))
    return ' '.join(parts)


def hit_lines(state: dict) -> list[list]:
    """[line, how many words, where in the line] for each line searched, counted from the first: what a result
    marks in the lines it found. [] where that cannot be told (one line, Fuzzy and Regex, words with others
    between them, lines read from both ends), and the whole match is marked."""
    lines = marked_lines(state.get('lines_state'))
    if state.get('search_type') in ('fuzzy', 'regex') or state.get('flex_spacing') or state.get('bidirectional'):
        return []
    out: list[list] = []
    at = 0
    for line in lines:
        words = [w for w in line.get('words') or [] if str(w.get('term') or '').strip()]
        if words:
            if any((w.get('mods') or {}).get('negation') for w in words) or any(
                    w.get('gap_to_next_word') for w in words[:-1]):
                return []
            out.append([at, sum(len(str(w['term']).split()) for w in words),
                        place_in_line(line).replace('whole', 'start')])
        at += 1 + int(line.get('gap_to_next_line') or 0)
    out = [[at - out[0][0], n, place] for at, n, place in out]
    if len(out) < 2 or any(place == 'any' for _at, _n, place in out[1:-1]):
        return []
    return out


__all__ = ['hit_lines', 'line_words', 'place_in_line', 'search_sentence']
