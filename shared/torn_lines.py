# -*- coding: utf-8 -*-
"""Find the other piece of a torn leaf from the words that stood at the tear.

The reader says, place by place, what is missing: at the left of the fragment's third line, under its last
line. The other piece has those words where the leaf was torn (Hebrew runs from right to left):

* missing on the **left**: near the *start* of the other piece's lines; on the **right**: near their *end*;
* missing **above** the first line: in the other piece's last lines, or those of the page before; **below** the
  last one: in its first lines, or those of the page after.

One tear can run along a side and a corner, so the places of one side and those above and below are read as one
piece, which has them the same distance apart. That is a measure of a page, not a condition. The lines come from
a machine reading and drift by one or two between two pieces, a torn word is seldom read right, and the words
are the reader's guess. So a page needs any two of the places (all the words of the only one), and the pages
are ordered by how much they have, how rare it is, and how well it stands where the tear would put it.

Measured 2026-12-23 on 47 real joins torn between right and left, read out of the Princeton Geniza Project's
editions (437 lines): the first word past the tear is the first or the second of its line on the left piece in
90% of them and never the last; the distance between two lines differs by one in 7%. With two words in each of
four lines, the true left piece came first for 28 of the 47 and in the first ten for 34; the right piece, for 23
and 26. With three lines, 21 and 25 of the left ones. Spelling variants found no more of them, and took longer.

A ``|`` typed beside the words says exactly where in their line they stand (shared/line_marks.py), whatever the
side: ``|two words`` are the first two of their line, ``two words|`` the last two, with both they are all of it.
Then every word typed must be there, a single letter too, in that order, and the lines beside a marked one stand
before and after it as on the leaf.

A bracket typed on a word is looked for as typed, as in the regular search: ``]word`` is a word that a transcription
has right after a hole, ``word`` the word with any brackets or none. The words typed with it stand side by side.

A reader who sees that the fragment has the first line of its page, or the last, says how far from that edge the
words stand: the other piece has them as far from it (``Place.from_top``, ``from_end``), give or take what a
transcription's lines drift. What was *above* a page's first line ends the page before, what was *below* its last one
opens the page after. Measured on the 33 of those joins whose pieces share their first line: with words in one line
alone, the true piece came first for 8 instead of 4; with two lines nothing much changed.

*prefixes*, *suffixes*: a word also counts with a grammatical prefix or suffix (Advanced's own lists,
shared/responsa.py). *gap*: so many other words may stand between two words of a place, where they otherwise stand
side by side (beside a sign) or are worth more when they do.

``search`` reads the open main index of a SearchEngine (``SearchEngine.search_torn_lines``). Tests:
tests/test_torn_lines.py.
"""
from __future__ import annotations

import heapq
import itertools
import logging
import math
import re
import time
from typing import Any, Callable, NamedTuple, Optional

from shared.line_marks import edges
from shared.responsa import expand_grammatical_prefixes, expand_grammatical_suffixes
from shared.text_corrections import shown_row

LOGGER = logging.getLogger(__name__)

SIDES = ('left', 'right', 'above', 'below')
#: How many pages are read, the best by their words first; and how many come back.
PAGES_READ = 4000
MAX_ROWS = 100
#: Rows handed over while the search runs, and how often.
PREVIEW_ROWS, PREVIEW_SECONDS = 24, 0.4
MAX_PLACES, MAX_WORDS = 24, 12
#: What the form says beside its boxes when more than that is written in them (``limits_note``).
WORDS_LIMIT, PLACES_LIMIT = 'Only the first {n} words of a box are searched.', 'Only the first {n} boxes are searched.'
#: What a word is worth as another spelling, against the word as typed.
VARIANT_WORTH = 0.55
#: And with a prefix or a suffix that was allowed.
AFFIX_WORTH = 0.85
#: How far a line may stand from where the page's top (bottom) edge puts it, and a line more for every so many lines.
TOP_SLACK, END_SLACK, SLACK_EVERY = 2, 3, 10
#: The words of one place standing side by side; a page that opens (closes) with what is missing below (above).
TOGETHER, AT_THE_EDGE = 1.25, 1.3
#: Which pages are read first: those the index knows to have a marked line's words where the | puts them.
AT_THE_MARK = 100.0
#: Pages of the leaf's two sides, found together.
BOTH_SIDES = 1.2
#: What a result shows: so many lines, and so many letters on each side of the words found in a long one.
MOST_LINES, AROUND = 5, 26

# A word with what the scribe or the machine put inside it: brackets, quotes, points, abbreviation marks.
_INSIDE = '\\[\\]()"\'\u05f3\u05f4\u2018\u2019\u0300-\u036f\u0591-\u05bd\u05bf\u05c1\u05c2\u05c4\u05c5\u05c7'
_TOKEN = re.compile(rf'[^\W\d_](?:[{_INSIDE}]*[^\W\d_])*')
_MARKS = re.compile(rf'[{_INSIDE}]')
_NOT_BRACKETS = re.compile(rf'(?![\[\]])[{_INSIDE}]')
_BRACKETS = re.compile(r'[\[\]]+')


class Place(NamedTuple):
    """One place at the tear. *line*: on the leaf, the fragment's first line being 0 (above it: negative)."""
    side: str
    line: int
    words: tuple
    back: bool = False
    opens: bool = False         # written |word: the words start their line, wherever the tear is
    closes: bool = False        # word|: they end it
    typed: tuple = ()           # the words with the brackets typed on them, '' for a word without; () when none has
    from_top: Optional[int] = None      # how many lines from the page's first line, where the reader knows
    from_end: Optional[int] = None      # and from its last

    @property
    def exact(self) -> bool:
        """Typed with a | or a bracket: its words stand as typed."""
        return self.opens or self.closes or bool(self.typed)

    @property
    def elsewhere(self) -> bool:
        """What was above a page's first line, or below its last: on another page than the words beside its lines."""
        return (self.side == 'above' and self.from_end is not None) or (
            self.side == 'below' and self.from_top is not None)

    def at_height(self, row: int, count: int) -> bool:
        """Whether *row*, of the page's *count* lines, is where the page's edge puts the words. With both edges
        known the nearer one says: the lines of a transcription drift on the way."""
        known = [(far, abs(at - far) <= slack + far // SLACK_EVERY) for far, at, slack in (
            (self.from_top, row, TOP_SLACK), (self.from_end, count - 1 - row, END_SLACK)) if far is not None]
        return min(known)[1] if known else True


class _Term(NamedTuple):
    word: str
    forms: frozenset
    worth: float            # as typed
    other: float            # as another spelling
    typed: str = ''         # with the brackets typed on it
    affixed: frozenset = frozenset()    # those of its forms that have a prefix or a suffix
    near: float = 0.0       # what they are worth

    def value(self, word: str) -> float:
        """What *word* on a page is worth as this one; 0 when it is another word."""
        return (self.worth if word == self.word else self.near if word in self.affixed
                else self.other if word in self.forms else 0.0)

    @property
    def asked(self) -> frozenset:
        """Its forms as the index is asked for them: with the brackets typed on it."""
        if not self.typed:
            return self.forms
        before, core, after = _around(self.typed)
        return frozenset([self.typed] if _BRACKETS.search(core) else (before + form + after for form in self.forms))


class _Fit(NamedTuple):
    score: float
    places: tuple           # which of the group's places
    marks: tuple            # (line, from, to) of each word found


def split_words(text: str) -> list[str]:
    """The words of *text*, their inner marks out."""
    return [_MARKS.sub('', m.group()) for m in _TOKEN.finditer(text or '')]


def _affixed(word: str, prefixes: bool, suffixes: bool) -> frozenset:
    """*word* with every grammatical prefix and suffix allowed, without the word itself."""
    if len(word) < 2 or not (prefixes or suffixes):
        return frozenset()
    ends = expand_grammatical_suffixes(word) if suffixes else [word]
    return frozenset(form for end in ends for form in (expand_grammatical_prefixes(end) if prefixes else [end])) - {word}


def _stems(term: _Term) -> set[str]:
    """What every affixed form of the word has in it: the word, and as it is written before a suffix."""
    if not term.affixed:
        return set()
    stems = {term.word, next(iter(expand_grammatical_suffixes(term.word)[1:]), term.word)[:len(term.word)]}
    return stems | {form for form in term.affixed if not any(stem in form for stem in stems)}


def _around(typed: str) -> tuple[str, str, str]:
    """(the brackets before the word, the word, those after it)."""
    core = typed.strip('[]')
    at = typed.index(core)
    return typed[:at], core, typed[at + len(core):]


def _bracketed(word: str) -> set[str]:
    """*word* with one bracket anywhere in it, or a pair: as the index holds a word that a hole runs into."""
    size = len(word) + 1
    return {word[:i] + b + word[i:] for i in range(size) for b in '[]'} | {
        word[:i] + a + word[i:j] + b + word[j:] for i in range(size) for j in range(i + 1, size) for a, b in ('[]', '][')}


def _beside(typed: str) -> list[str]:
    """A word typed with brackets, as typed and with one more on a side that has none."""
    before, _core, after = _around(typed)
    return [b + typed + a for b in ([''] if before else ['', '[', ']']) for a in ([''] if after else ['', '[', ']'])]


def _with_brackets(text: str) -> tuple:
    """The words of *text* with the brackets typed on them, '' for one without; () when none has any. A bracket
    typed apart belongs to the word after it, at the end to the last word."""
    out, at = [], 0
    found = list(_TOKEN.finditer(text))
    for n, m in enumerate(found):
        between = text[at:m.start()]
        before = _BRACKETS.findall(between.lstrip('[]') if n else between)[-1:]
        at = m.end()
        after = re.match(r'[\[\]]*' if n + 1 < len(found) else r'\s*([\[\]]*)', text[at:]).group().strip()
        word = ''.join(before) + _NOT_BRACKETS.sub('', m.group()) + after
        out.append(word if _BRACKETS.search(word) else '')
    return tuple(out) if any(out) else ()


def _lines_away(value: Any) -> Optional[int]:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def clean_places(raw: Any) -> list[Place]:
    """The places with words in them, from ``{'side', 'line', 'words' (text), 'back', 'from_top', 'from_end'}`` dicts."""
    out: list[Place] = []
    for item in raw or []:
        if not isinstance(item, dict) or item.get('side') not in SIDES:
            continue
        try:
            line = int(item.get('line') or 0)
        except (TypeError, ValueError):
            continue
        text, opens, closes = edges(item.get('words'))
        words = tuple(split_words(text)[:MAX_WORDS])
        if words:
            out.append(Place(item['side'], line, words, bool(item.get('back')), opens, closes,
                             _with_brackets(text)[:MAX_WORDS],
                             _lines_away(item.get('from_top')), _lines_away(item.get('from_end'))))
    return sorted(out[:MAX_PLACES], key=lambda p: (p.back, p.line, SIDES.index(p.side)))


def limits_note(raw: Any, tr: Callable[[str], str]) -> str:
    """What the search leaves out of *raw*, the form's places as ``clean_places`` takes them, in the reader's
    language; '' when it reads all of them."""
    counts = [n for item in raw or [] if (n := len(split_words(edges(item.get('words'))[0])))]
    return ' '.join(tr(said).format(n=most) for said, most, there_are in (
        (WORDS_LIMIT, MAX_WORDS, max(counts, default=0)), (PLACES_LIMIT, MAX_PLACES, len(counts))) if there_are > most)


# -- one page against the places ----------------------------------------------------

def _telling(terms: tuple) -> tuple:
    """*terms* without the single letters, which are on every page; the letters when there is nothing else."""
    return tuple(t for t in terms if len(t.word) > 1) or terms


def finder(places: list[tuple[Place, tuple]]) -> 're.Pattern':
    """Whether a line can hold a word of *places* at all: most lines of a page need no closer look."""
    forms = sorted({form for _p, terms in places for t in _telling(terms) for form in (t.forms - t.affixed) | _stems(t)},
                   key=len, reverse=True)
    return re.compile('|'.join(map(re.escape, forms)))


def _lines(text: str, maybe: 're.Pattern') -> tuple[int, dict[int, list[tuple[str, int, int]]]]:
    """(how many written lines, the words of those that can hold one of ours: (word, where it stands in *text*))."""
    out: dict = {}
    n = at = 0
    for line in text.split('\n'):
        if line.strip():
            if maybe.search(line) or (_MARKS.search(line) and maybe.search(_MARKS.sub('', line))):
                out[n] = [(_MARKS.sub('', m.group()), at + m.start(), at + m.end()) for m in _TOKEN.finditer(line)]
            n += 1
        at += len(line) + 1
    return n, out


def _has_brackets(text: str, start: int, end: int, typed: str) -> bool:
    """Whether the word at [*start*, *end*) of *text* has the brackets *typed* on it; it may have others as well."""
    before, core, after = _around(typed)
    return (text[:start].endswith(before) and text.startswith(after, end)
            and (not _BRACKETS.search(core) or _NOT_BRACKETS.sub('', text[start:end]) == core))


def _from_tear(k: int, side: str) -> float:
    """What a word is worth *k* words from the tear, of a piece beside it."""
    if side not in ('left', 'right'):
        return 1.0
    return 1.0 if k <= 1 else 0.85 if k == 2 else 0.45 if k <= 4 else 0.2


def _runs(where: list, gap: int, start: Optional[int] = None):
    """Every way to take one of each list of *where* (word numbers) in order, at most *gap* words between two."""
    for k in where[0]:
        if start is None or 0 < k - start <= gap + 1:
            if len(where) == 1:
                yield (k,)
            else:
                yield from ((k, *rest) for rest in _runs(where[1:], gap, k))


def _as_typed(text: str, words: list, terms: tuple, place: Place, gap: int = 0) -> Optional[tuple[float, tuple]]:
    """``_in_line`` for a place typed with ``|`` or brackets: all its words in order, side by side (or at most *gap*
    words apart), with the brackets typed on them, exactly where a ``|`` puts them; without one, the nearest to the
    tear."""
    last = len(words) - 1
    where = []
    for i, term in enumerate(terms):
        at = [k for k, (word, start, end) in enumerate(words)
              if (word == term.word or word in term.forms)
              and (not term.typed or _has_brackets(text, start, end, term.typed))
              and (k == 0 or i or not place.opens) and (k == last or i < len(terms) - 1 or not place.closes)]
        if not at:
            return None
        where.append(at)
    best = None
    for run in _runs(where, gap):
        value = sum(term.value(words[k][0]) for k, term in zip(run, terms))
        if not (place.opens or place.closes):
            value *= _from_tear(run[0] if place.side == 'left' else last - run[-1], place.side)
        if best is None or value > best[0]:
            best = value, run
    if best is None:
        return None
    marks = []
    for k, term in zip(best[1], terms):       # the brackets typed are marked with the word
        before, _core, after = _around(term.typed) if term.typed else ('', '', '')
        marks.append((words[k][1] - len(before), words[k][2] + len(after)))
    return best[0] * (TOGETHER if len(terms) > 1 else 1.0), tuple(marks)


def _in_line(text: str, words: list, terms: tuple, place: Place, gap: int = 0) -> Optional[tuple[float, tuple]]:
    """(what the place's words are worth in this line of *text*, their marks); None when none of them is there."""
    if place.exact:
        return _as_typed(text, words, terms, place, gap)
    n, side = len(words), place.side
    value, at = 0.0, {}
    for term in terms:
        order = range(n - 1, -1, -1) if side == 'right' else range(n)
        k = next((i for some in ({term.word}, term.affixed, term.forms) for i in order if words[i][0] in some), None)
        if k is None:
            continue
        value += term.value(words[k][0]) * _from_tear(k if side == 'left' else n - 1 - k, side)
        at[term.word] = k
    if not at:
        return None
    rows = set(at.values())
    for a, b in zip(place.words, place.words[1:]):      # a single letter counts right beside the word it was typed by
        for letter, word, step in ((a, b, -1), (b, a, 1)):
            k = at.get(word, -9) + step
            if len(letter) == 1 < len(word) and 0 <= k < n and words[k][0] == letter:
                rows.add(k)
    if len(rows) > 1 and max(rows) - min(rows) <= (len(rows) - 1) * (gap + 1):
        value *= TOGETHER
    return value, tuple((words[k][1], words[k][2]) for k in sorted(rows))


def _in_order(place: Place, row: int, stood: list) -> bool:
    """Whether *place* at *row* keeps the leaf's order with those that already *stood*, where either is exact:
    the lines of a transcription drift, but the reader who marks a line says what comes after what."""
    return all((row - r) * (place.line - p.line) > 0 for p, r in stood
               if (p.exact or place.exact) and p.line != place.line)


def _pieces(places: list[tuple[Place, tuple]]) -> list[list[int]]:
    """The places one missing piece would hold: a side with what is above and below it. What stood on the page before
    or after is a page of its own."""
    beside = [s for s in ('left', 'right') if any(p.side == s for p, _t in places)]
    pieces = [[i for i, (p, _t) in enumerate(places)
               if p.side == s or (p.side in ('above', 'below') and not p.elsewhere)] for s in beside or ('',)]
    return [piece for piece in pieces + [[i for i, (p, _t) in enumerate(places) if p.elsewhere and p.side == s]
                                         for s in ('above', 'below')] if piece]


def fit(text: str, places: list[tuple[Place, tuple]], maybe: Optional['re.Pattern'] = None,
        gap: int = 0) -> Optional[_Fit]:
    """How well a page's *text* would stand at the tear; None when it has too little of the words.
    *maybe*: ``finder(places)``, when many pages are read. *gap*: how many other words may stand between two."""
    count, lines = _lines(text, maybe or finder(places))
    found: list[dict] = []
    for place, terms in places:
        here = {}
        for j, words in lines.items():
            hit = _in_line(text, words, terms, place, gap) if place.at_height(j, count) else None
            if hit:
                here[j] = hit
        found.append(here)
    if len(places) == 1:
        # The only place: all its words, or two of them when there are more.
        need = min(2, len({t.word for t in places[0][1]}))
        found[0] = {j: hit for j, hit in found[0].items() if len(hit[1]) >= need}
    best: Optional[_Fit] = None
    for piece in _pieces(places):
        need = min(2, len(places))
        for a in piece:
            for j in found[a]:
                shift = j - places[a][0].line
                score, got, marks, rows, stood = 0.0, [], [], [], []
                for i in [a, *(i for i in piece if i != a)] if places[a][0].exact else piece:
                    away = abs(places[i][0].line - places[a][0].line)
                    slack = 0 if i == a and places[a][0].exact else 2 + away // 6
                    choices = [(value * (1.0 if off <= 1 else 0.75), -off, j2, spans)
                               for j2, (value, spans) in found[i].items()
                               if (off := abs(j2 - places[i][0].line - shift)) <= slack
                               and _in_order(places[i][0], j2, stood)]
                    if choices:
                        value, _off, row, spans = max(choices)
                        score += value
                        got.append(i)
                        rows.append(row)
                        stood.append((places[i][0], row))
                        marks += [(row, s, e) for s, e in spans]
                if len(got) < need:
                    continue
                sides = {places[i][0].side for i in got}
                if (sides == {'below'} and min(rows) <= 3) or (sides == {'above'} and max(rows) >= count - 4):
                    score *= AT_THE_EDGE
                if best is None or score > best.score:
                    best = _Fit(score, tuple(got), tuple(sorted(set(marks))))
    return best


def _cut(line: str, spans: list) -> list:
    """A long line cut to what stands round the words found (its beginning, with none), whole words, with an
    ellipsis where it was cut."""
    begin = spans[0][0] - AROUND if spans else 0
    end = spans[-1][1] + AROUND if spans else 2 * AROUND
    if begin <= 0:
        begin = 0
    else:
        begin = line.rfind(' ', 0, begin) + 1
    if end < len(line):
        end = line.find(' ', end)
    end = len(line) if end < 0 or end > len(line) else end
    lead = '…' if begin else ''
    return [lead + line[begin:end] + ('…' if end < len(line) else ''),
            [[a - begin + len(lead), b - begin + len(lead)] for a, b in spans]]


def shown_lines(text: str, marks: tuple) -> list:
    """What a result shows: the lines with the words found, and one or two beside them, at most MOST_LINES,
    each ``[text, [[from, to], ...]]``; None where lines were left out between two."""
    starts, at = [], 0
    for line in text.split('\n'):
        if line.strip():
            starts.append((at, line))
        at += len(line) + 1
    wanted = sorted({row for row, _s, _e in marks})[:MOST_LINES]
    for near in (wanted[-1] + 1, wanted[0] - 1):
        if len(wanted) < 4 and 0 <= near < len(starts) and near not in wanted:
            wanted = sorted([*wanted, near])
    out: list = []
    for n, row in enumerate(wanted):
        if n and row > wanted[n - 1] + 1:
            out.append(None)
        begin, line = starts[row]
        spans: list = []
        for r, s, e in marks:
            if r != row:
                continue
            # Words side by side are marked as one.
            if spans and not line[spans[-1][1]:s - begin].strip():
                spans[-1][1] = e - begin
            else:
                spans.append([s - begin, e - begin])
        out.append(_cut(line, spans))
    return out


# -- the index ------------------------------------------------------------------------

def _terms(engine: Any, places: list[Place], variants: bool, query_of: Callable, pages: Any,
           prefixes: bool = False, suffixes: bool = False) -> list:
    total = engine.searcher.search(pages, 1, count=True).count
    counted: dict = {}

    def worth(term: _Term) -> float:
        forms = term.asked
        if forms not in counted:
            import tantivy
            both = tantivy.Query.boolean_query([(tantivy.Occur.Must, query_of(term)), (tantivy.Occur.Must, pages)])
            counted[forms] = math.log(1 + total / (1 + engine.searcher.search(both, 1, count=True).count))
        return counted[forms]

    out = []
    for place in places:
        # A single letter is on every page: it counts only where nothing else was typed (and beside a sign).
        words = place.words if place.exact else tuple(dict.fromkeys(
            [w for w in place.words if len(w) > 1] or place.words))
        terms = []
        for word, raw in zip(words, place.typed or itertools.repeat('')):
            alone = frozenset([word])
            forms = alone | frozenset(engine.var_mgr.get_variants(word, 'variants') or () if variants and len(word) > 1 else ())
            affixed = _affixed(word, prefixes, suffixes)
            typed = worth(_Term(word, alone, 0.0, 0.0, raw))
            other = min(typed, worth(_Term(word, forms, 0.0, 0.0, raw)) * VARIANT_WORTH) if len(forms) > 1 else 0.0
            near = min(typed, worth(_Term(word, alone | affixed, 0.0, 0.0, raw)) * AFFIX_WORTH) if affixed else 0.0
            terms.append(_Term(word, forms | affixed, typed, other, raw, affixed, near))
        out.append((place, tuple(terms)))
    return out


def _candidates(places: list, query_of: Callable, phrase_of: Callable, pages: Any) -> Any:
    """The pages with any two of the places (all of the only one), those with the rarest words first; before
    them, those where the index has the words of a place typed with a sign together, its first (last) word opening
    (closing) a line, and the words of a page's first (last) line in its head (tail). Only an order: the index would
    lose a page."""
    import tantivy
    Q, must, should = tantivy.Query, tantivy.Occur.Must, tantivy.Occur.Should

    def one(term: _Term) -> Any:
        alone = frozenset([term.word])
        ways = [Q.boost_query(query_of(term._replace(forms=forms)), value) for forms, value in (
            (alone, term.worth), (alone | term.affixed, term.near), (term.forms - term.affixed, term.other)) if value]
        return Q.disjunction_max_query(ways) if len(ways) > 1 else ways[0]

    def has(place: Place, terms: tuple) -> Any:
        return Q.boolean_query([(must if place.exact else should, query_of(t)) for t in terms])

    scored = [(should, one(t)) for _place, terms in places for t in _telling(terms)]
    for place, terms in places:
        at = [query_of(terms[n], field) for on, n, field in (
            (place.opens, 0, 'line_starts'), (place.closes, -1, 'line_ends')) if on]
        at += [query_of(t, field) for far, field in (
            (place.from_top, 'content_head'), (place.from_end, 'content_tail')) if far == 0 for t in _telling(terms)]
        if place.exact and len(terms) > 1:
            at.append(phrase_of([t.typed or t.word for t in terms]))
        scored += [(should, Q.const_score_query(q, AT_THE_MARK)) for q in at]
    if len(places) == 1:
        place, terms = places[0]
        asked = [Q.boolean_query([(must, query_of(t)) for t in some])
                 for some in ([terms] if place.exact else itertools.combinations(terms, min(2, len(terms))))]
    else:
        asked = [Q.boolean_query([(must, has(*a)), (must, has(*b))]) for a, b in itertools.combinations(places, 2)]
    condition = Q.boolean_query([(must, pages), (must, Q.boolean_query([(should, q) for q in asked]))])
    return Q.boolean_query([(must, Q.const_score_query(condition, 0.0)), *scored])


def search(engine: Any, places: Any, variants: bool = False, exclude_sys_id: Optional[str] = None,
           max_rows: int = MAX_ROWS, progress_callback: Optional[Callable] = None,
           preview_callback: Optional[Callable] = None, also: Any = None, prefixes: bool = False,
           suffixes: bool = False, gap: int = 0, restrict_sys_ids: Any = None) -> list[dict]:
    """The pages that could hold the missing words, the best fit first: the engine's result rows, each with
    ``torn``: ``{'places': how many it has, 'of', 'sides', 'lines' (shown_lines), 'back'}``.

    *exclude_sys_id*: the fragment itself. *progress_callback(read, all)* may raise InterruptedError: the best
    of what was read comes back. *preview_callback(rows)*: the best so far, while the search runs.
    *also*: manuscripts (the fragments that look alike) all of whose pages with two of the places are read,
    however common the words; the best page of each comes back too, after the *max_rows* best.
    *restrict_sys_ids*: manuscripts that alone are searched, each as those of *also* are.
    *prefixes*, *suffixes*, *gap*: see the module's own text."""
    import tantivy

    from shared.search_engine import _add_bracket_variants, _note_search_cutoff
    wanted = clean_places(places)
    if not wanted or not engine.searcher:
        return []
    content = 'content_search' if getattr(engine, '_has_content_search', False) else 'content'
    schema = engine.index.schema

    def query_of(term: _Term, field: str = content) -> Any:
        # The index holds a word together with its brackets, and beside a tear many have one: a word typed without
        # is asked for with them too (its other forms, hundreds of them, with those at their edges only).
        asked = {token for form in term.asked for token in (
            _beside(form) if _BRACKETS.search(form) else _add_bracket_variants(form))}
        if not term.typed and term.word in term.forms:
            asked |= _bracketed(term.word)
        return tantivy.Query.term_set_query(schema, field, sorted(asked))

    def phrase_of(words: list) -> Any:
        return tantivy.Query.phrase_query(schema, content, words, slop=gap * (len(words) - 1))

    pages = engine.index.parse_query('scope:page', ['content'])
    also = {str(s) for s in restrict_sys_ids or also or ()}
    theirs = engine._restriction_query(also, pages_only=True) if also else None
    kept: set[tuple] = set()            # (back, uid) of the pages of *also* that fit
    groups = []
    for back in (False, True):
        group = _terms(engine, [p for p in wanted if p.back == back], variants, query_of, pages, prefixes, suffixes)
        if group:
            asked = _candidates(group, query_of, phrase_of, pages)
            hits, there_are = [], 0
            if not restrict_sys_ids:
                found = engine.searcher.search(asked, PAGES_READ, count=True)
                hits, there_are = [(address, False) for _score, address in found.hits], found.count
            if theirs is not None:      # read first: they are few, and a stop then loses none of them
                must = tantivy.Occur.Must
                own = [a for _s, a in engine.searcher.search(
                    tantivy.Query.boolean_query([(must, asked), (must, theirs)]), PAGES_READ).hits]
                read_already = {(a.segment_ord, a.doc) for a in own}
                hits = [(a, True) for a in own] + [
                    (a, False) for a, _own in hits if (a.segment_ord, a.doc) not in read_already]
            groups.append((back, group, hits))
            if there_are > PAGES_READ:
                LOGGER.info('Torn lines: %d pages have two places, the best %d are read', there_are, PAGES_READ)
    of = len(wanted)
    in_all = sum(len(hits) for _b, _g, hits in groups)
    best: dict[tuple, tuple] = {}       # (back, uid) -> (score, header, source, text, fit)
    read, last = 0, time.monotonic()

    def rows(limit: int) -> list[dict]:
        return _rows(engine, best, dict((b, g) for b, g, _h in groups), of, limit, also, kept)

    try:
        for back, group, hits in groups:
            maybe = finder(group)
            for address, own in hits:
                if progress_callback and read % 25 == 0:
                    progress_callback(read, in_all)
                read += 1
                doc = engine.searcher.doc(address)
                header = engine._get_field(doc, 'full_header', [''])[0]
                if exclude_sys_id and str(exclude_sys_id) in header:
                    continue
                text = engine._get_field(doc, 'content', [''])[0]
                found_fit = fit(text, group, maybe, gap)
                if found_fit is not None:
                    key = (back, engine._get_field(doc, 'unique_id', [''])[0])
                    if own:
                        kept.add(key)
                    if key not in best or found_fit.score > best[key][0]:
                        best[key] = (found_fit.score, header, engine._get_field(doc, 'source', [''])[0], text, found_fit)
                if preview_callback and best and time.monotonic() - last >= PREVIEW_SECONDS:
                    preview_callback(rows(PREVIEW_ROWS))
                    last = time.monotonic()
    except InterruptedError:
        _note_search_cutoff(interrupted=True)
    if progress_callback:
        try:
            progress_callback(in_all, in_all)
        except InterruptedError:
            pass
    return rows(max_rows)


def _leaf_backs(leaves: Any) -> dict:
    """{a page: the page that is its leaf's other side} of the *leaves* found, ``(side, manuscript, page)``, each in
    one pair at most. The back is the image that is it where recto and verso alternate; for the pages left, the next
    image or the one before (shared/joins_lab.py::resolve_other_side_pages: a cover or a missing image shifts them)."""
    out: dict = {}
    for own in (True, False):
        for back, sys_id, page in leaves:
            if (back, sys_id, page) in out or not isinstance(page, int):
                continue
            step = 1 if page % 2 else -1
            other = (not back, sys_id, page + (step if own else -step))
            if other in leaves and other not in out:
                out[(back, sys_id, page)], out[other] = other, (back, sys_id, page)
    return out


def _rows(engine: Any, best: dict, groups: dict, of: int, limit: int, also: Any = (), kept: Any = ()) -> list[dict]:
    """The *limit* best rows; a page of one side of the leaf with the page of the other side counts as both.
    After them the best row of each manuscript of *also* that has none there (*kept*: its pages in *best*)."""
    from shared.joins_lab import page_of
    top = heapq.nlargest(limit * 6, best.items(), key=lambda item: item[1][0])
    in_top = {key for key, _found in top}
    top += sorted(((key, best[key]) for key in kept if key not in in_top), key=lambda item: -item[1][0])
    made = []
    for (back, uid), (score, header, source, text, found) in top:
        display = engine.meta_mgr.get_display_data(header, source)
        made.append((score, back, {
            'display': display, 'uid': uid, 'raw_header': header, 'scope': 'page', 'full_text': text,
            'snippet': '', 'highlight_pattern': None, 'score': round(score, 2)}, found, text))
    leaves: dict = {}               # (side of the leaf, manuscript, page) -> its best reading, for a page read twice
    for item in made:
        row = item[2]
        leaves.setdefault((item[1], str(row['display'].get('id') or ''), page_of(row) or row['uid']), item)
    turned_to = _leaf_backs(leaves)
    out, used = [], set()
    for (back, sys_id, page), (score, _back, row, found, text) in leaves.items():
        if (back, sys_id, page) in used:
            continue
        have, sides = len(found.places), {groups[back][i][0].side for i in found.places}
        lines = shown_lines(text, found.marks)
        turned = turned_to.get((back, sys_id, page))
        if turned is not None:
            used.add(turned)
            other = leaves[turned]
            score = (score + other[0]) * BOTH_SIDES
            have += len(other[3].places)
            if back:                    # the fragment's own side of the leaf is the one shown
                row, found, text, back = other[2], other[3], other[4], False
                sides, lines = {groups[back][i][0].side for i in found.places}, shown_lines(text, found.marks)
        row['score'] = round(score, 2)
        row['torn'] = {'places': have, 'of': of, 'sides': [s for s in SIDES if s in sides], 'back': back,
                       'lines': lines}
        out.append(shown_row(row))
    out.sort(key=lambda row: -row['score'])
    rows, rest = out[:limit], out[limit:]
    seen = {str(row['display'].get('id') or '') for row in rows}
    for row in rest:
        sys_id = str(row['display'].get('id') or '')
        if sys_id in also and sys_id not in seen:
            seen.add(sys_id)
            rows.append(row)
    return rows


__all__ = ['MAX_ROWS', 'PAGES_READ', 'Place', 'SIDES', 'clean_places', 'fit', 'search', 'shown_lines', 'split_words']
