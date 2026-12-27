# -*- coding: utf-8 -*-
"""How many letters fit a gap (``shared/gap_letters.py``), on pages written here letter by letter: the width of
every letter is known, so what the estimate says of a hole can be checked."""
from __future__ import annotations

import random
from math import cos, hypot, radians, sin

import pytest

from shared import gap_letters as g
from shared.word_positions import PlacedLine, PlacedWord, Reading

WORDS = ('אמר רבי יוחנן משום רבי שמעון בן יוחי כל המקבל עליו עול תורה מעבירין ממנו עול מלכות ועול דרך ארץ '
         'והפורק ממנו נותנין עליו שלום ושמחה וברכה לכל ישראל אשר בארץ ההיא בימים ההם ולא היה מלך').split()


def page(sizes, *, seed=1, words=8, uneven=0.0, turn=0.0, hide=None):
    """A page of lines, each letter ``sizes[line]`` pixels wide for width 1, turned *turn* degrees about its corner.
    *hide*: (line, first word, last word) that a hole took. Returns the reading and the texts by line."""
    rng = random.Random(seed)
    text, lines, placed, said = '', [], [], []
    a = radians(turn)

    def at(x, y):
        return x * cos(a) - y * sin(a), x * sin(a) + y * cos(a)
    for n, size in enumerate(sizes):
        x, y, start = 2000.0, 100.0 + 90 * n, len(text)
        row = [rng.choice(WORDS) for _ in range(words)]
        said.append(row)
        for k, word in enumerate(row):
            wide = g.usual_width(word) * size * (1 + rng.uniform(-uneven, uneven))
            if not (hide and hide[0] == n and hide[1] <= k <= hide[2]):
                corners = ((x - wide, y - 20), (x - wide, y + 20), (x, y + 20), (x, y - 20))
                placed.append(PlacedWord(len(text), len(text) + len(word), n, tuple(at(*p) for p in corners)))
            text += word + ' '
            x -= wide + g.MODEL['space'] * size
        lines.append(PlacedLine(start, len(text) - 1, None))
        text = text[:-1] + '\n'
    return Reading('kraken', text, tuple(lines), tuple(placed)), said


def hole(reading, line):
    """The widest space between two neighbours of a line: from the last letter in sight to the next."""
    words = sorted((w for w in reading.words if w.line == line), key=lambda w: w.start)
    gaps = [(hypot(a.polygon[0][0] - b.polygon[3][0], a.polygon[0][1] - b.polygon[3][1])) for a, b in zip(words, words[1:])]
    return max(gaps)


def test_letters_and_spaces_are_counted_and_nothing_else():
    assert g.count_letters('וַיֹּ֥אמֶר אֱלֹהִ֖ים') == 11          # no vowels, no signs
    assert g.count_letters("ר'[..]12") == 1
    assert g.count_letters(' אמר  רבי ') == 10                  # every space, as it was typed
    assert g.usual_width(' אמר  רבי ') == pytest.approx(g.usual_width('אמררבי') + 4 * g.MODEL['space'])
    assert g.usual_width('וַיֹּ֥אמֶר') == pytest.approx(g.usual_width('ויאמר'))
    assert g.usual_width('אבג אבג') == pytest.approx(2 * g.usual_width('אבג') + g.MODEL['space'])
    assert g.usual_width('..') == 0


@pytest.mark.parametrize('turn', [0, 7, 90, 180])
def test_a_hole_in_an_even_hand(turn):
    """The missing letters are in the range, wherever the hole is and whichever way the page lies."""
    for seed in range(12):
        first = 1 + seed % 4
        reading, said = page([20] * 12, seed=seed, turn=turn, hide=(5, first, first + seed % 3))
        hand = g.hand_of(reading)
        lost = said[5][first:first + seed % 3 + 1]
        n = len(' '.join(lost)) + 2
        got = g.letters_in(hole(reading, 5), hand.lines[5].scale, hand.mix, hand.spread)
        assert got.low <= n <= got.high and got.high - got.low <= 2 + n * 0.5
        assert g.fits(' '.join(lost), hole(reading, 5), hand.lines[5].scale, hand.mix, hand.spread).how == g.FITS


def test_a_line_in_a_larger_hand_is_measured_by_itself():
    """A heading twice as large: a hole in it held half as many letters as one of that width in the text."""
    hand = g.hand_of(page([20] * 6 + [40] * 3 + [20] * 6)[0])
    small, large = hand.lines[0].scale, hand.lines[7].scale
    assert small == pytest.approx(20, rel=0.12) and large == pytest.approx(40, rel=0.2)
    assert g.letters_in(400, large, hand.mix).high < g.letters_in(400, small, hand.mix).high


def test_an_uneven_hand_gets_a_wider_range():
    even, uneven = (g.hand_of(page([20] * 16, uneven=u)[0]) for u in (0.0, 0.7))
    assert 0.9 <= even.spread <= 1 < 1.2 < uneven.spread <= 1.6
    a, b = (g.letters_in(300, 20, 1.27, h.spread) for h in (even, uneven))
    assert b.high - b.low > a.high - a.low


def test_a_hole_already_on_the_line_does_not_make_the_letters_wide():
    whole = g.hand_of(page([20] * 8)[0])
    torn = g.hand_of(page([20] * 8, hide=(3, 2, 5))[0])
    assert torn.lines[3].scale == pytest.approx(whole.lines[3].scale, rel=0.08)


def test_too_little_to_learn_from():
    assert g.hand_of(page([20] * 3)[0]) is None                      # three lines
    assert g.hand_of(Reading('kraken', '', (), ())) is None
    reading, _ = page([20] * 8)
    arabic = Reading('kraken', ''.join('ب' if c.isalpha() else c for c in reading.text), reading.lines, reading.words)
    assert g.hand_of(arabic) is None                                 # not this alphabet: the reader shows the hand


def test_the_words_are_given_with_their_lines_and_in_the_callers_units():
    reading, said = page([20] * 5)
    hand = g.hand_of(reading, lambda x, y: (x / 2000, y / 2000))
    assert len(hand.words) == len(reading.words)
    assert [[word for _, n, word in hand.words if n == line] for line in range(5)] == said
    assert hand.lines[0].scale == pytest.approx(20 / 2000, rel=0.05)
    left, right = hand.lines[2].middle[0], hand.lines[2].middle[-1]
    assert left[0] < right[0] == pytest.approx(1.0)


def test_the_hand_from_a_stretch_the_reader_shows():
    """By the words or by their number; the fewer the letters, the wider the range."""
    shown = 'אמר רבי יוחנן משום רבי שמעון'
    scale, mix, n = g.hand_by(g.usual_width(shown) * 20, shown)
    assert scale == pytest.approx(20) and n == g.count_letters(shown)
    by_number = g.hand_by(g.usual_width(shown) * 20, ' 28 ')
    assert by_number[2] == n == 28 and by_number[0] == pytest.approx(20, rel=0.12)
    few, many = g.letters_in(400, 20, mix, learned=5), g.letters_in(400, 20, mix, learned=60)
    assert few.high - few.low > many.high - many.low >= g.letters_in(400, 20, mix).high - g.letters_in(400, 20, mix).low
    for nothing in ('', ' .. ', '0'):
        assert g.hand_by(300, nothing) is None
    assert g.hand_by(0, 'אמר') is None


def test_words_too_long_too_short_and_in_between():
    scale, gap = 20, g.usual_width('אמר רבי יוחנן') * 20 + 2 * g.MODEL['space'] * 20
    assert g.fits('אמר רבי יוחנן', gap, scale) == g.Fitting(g.FITS, True, 0, pytest.approx(g.usual_width('אמר רבי יוחנן') * 20))
    long = g.fits('אמר רבי יוחנן משום רבי שמעון', gap, scale)
    assert (long.how, long.sure) == (g.LONG, True) and 10 <= long.by <= 14
    short = g.fits('אמר', gap, scale)
    assert (short.how, short.sure) == (g.SHORT, True) and 6 <= short.by <= 9
    assert g.fits('?', gap, scale) is None
    doubt = [g.fits('אמר רבי יוחנן' + ' ' + 'א' * k, gap, scale) for k in range(1, 9)]
    assert [f.how for f in doubt] == sorted((f.how for f in doubt)) and any(f.how == g.LONG and not f.sure for f in doubt)


def test_a_gap_too_narrow_for_a_letter():
    assert g.letters_in(0, 20) == g.Letters(0, 0)
    assert g.letters_in(10, 20).high <= 1                      # half a letter wide
    narrow = [g.letters_in(w, 20) for w in range(0, 900, 7)]
    assert all(0 <= r.low <= r.high for r in narrow)
    assert [r.high for r in narrow] == sorted(r.high for r in narrow) and [r.low for r in narrow] == sorted(r.low for r in narrow)
