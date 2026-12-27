# -*- coding: utf-8 -*-
"""The lengths of a photograph's lines of writing, their distances and the written area (shared/line_measure.py)."""
from __future__ import annotations

from math import cos, radians, sin

import pytest

from shared.line_measure import Page, measure, strips_of
from shared.word_positions import PlacedLine, PlacedWord, Reading

TALL = 20


def box(left, right, middle, tall=TALL):
    """A word's box as Kraken has it: top left, bottom left, bottom right, top right."""
    top, foot = middle - tall / 2, middle + tall / 2
    return ((left, top), (left, foot), (right, foot), (right, top))


def words(left, right, middle, *, each=80, space=20, tall=TALL, curve=None):
    """Boxes for the words of a line, from its right end, as they are read."""
    out, x = [], right
    while x - left > space:
        a = x - each if x - each - space > left else left
        level = middle(((a + x) / 2 - left) / (right - left)) if callable(middle) else middle
        out.append(box(a, x, level, tall))
        x = a - space
    return out


def reading(lines, texts=None, outlines=None):
    """*lines*: the boxes of each line's words. Every word is four letters, unless *texts* has the line's."""
    text, placed, found = '', [], []
    for n, boxes in enumerate(lines):
        start = len(text)
        said = (texts or {}).get(n)
        for b in boxes:
            found.append(PlacedWord(len(text), len(text) + 4, n, b))
            text += 'אבגד '
        if said is not None:
            text = text[:start] + said
        outline = (outlines or {}).get(n) or tuple(p for b in boxes for p in b) or None
        placed.append(PlacedLine(start, len(text), outline))
        text += '\n'
    return Reading('kraken', text, tuple(placed), tuple(found))


def page_of(lines, **more) -> Page:
    return measure(strips_of(reading(lines, **more)))


def turned(boxes, degrees):
    c, s = cos(radians(degrees)), sin(radians(degrees))
    return [tuple((x * c - y * s, x * s + y * c) for x, y in b) for b in boxes]


def test_a_plain_page():
    page = page_of([words(100, 700, 100 + 50 * n) for n in range(5)])
    assert [(line.number, line.block, round(line.length)) for line in page.lines] == [(n, 0, 600) for n in range(1, 6)]
    assert [line.next for line in page.lines] == [pytest.approx(50)] * 4 + [None]
    [block] = page.blocks
    assert (block.lines, block.spacing, block.width, block.height) == (5, pytest.approx(50), pytest.approx(600), pytest.approx(220))


@pytest.mark.parametrize('degrees', [7, 90, 180, -100])
def test_lines_are_measured_along_themselves_and_apart_across(degrees):
    page = page_of([turned(words(100, 700, 100 + 50 * n), degrees) for n in range(5)])
    assert [round(line.length) for line in page.lines] == [600] * 5
    assert [line.number for line in page.lines] == [1, 2, 3, 4, 5]
    [block] = page.blocks
    assert (block.spacing, block.width, block.height) == (pytest.approx(50), pytest.approx(600, rel=0.01), pytest.approx(220, rel=0.01))
    # from the first line of the text to the last, whichever way up the photograph is
    down = (-sin(radians(degrees)), cos(radians(degrees)))
    first, last = page.lines[0].middle[0], page.lines[-1].middle[0]
    assert (last[0] - first[0]) * down[0] + (last[1] - first[1]) * down[1] == pytest.approx(200, rel=0.01)


def test_a_curved_line_is_as_long_as_its_writing():
    def bow(level):
        return lambda t: level + 60 * sin(radians(180) * t)
    page = page_of([words(100, 700, bow(100 + 60 * n), each=40, space=10) for n in range(4)])
    assert all(line.length == pytest.approx(614.6, abs=4) for line in page.lines)      # a chord of 600, a bow of 60


def test_the_distance_is_across_the_writing_where_it_slopes():
    """Lines that go down and up again, one in three: 60 down the page is 57 across them."""
    page = page_of([words(100, 700, lambda t, n=n: 100 + 60 * n + 200 * abs(t - 0.5), each=20, space=5) for n in range(4)])
    assert page.blocks[0].spacing == pytest.approx(60 * 3 / 10 ** 0.5, abs=1)      # one of its five places is the bend


def test_two_columns_are_two_blocks_the_right_one_first():
    rows = [150 + 50 * n for n in range(6)]
    # each outline runs over both columns, as a detector often has it
    page = page_of([words(460, 740, y) + words(100, 380, y) for y in rows])
    assert [(b.lines, round(b.width)) for b in page.blocks] == [(6, 280), (6, 280)]
    assert [b.spacing for b in page.blocks] == [pytest.approx(50), pytest.approx(50)]
    assert {line.block for line in page.lines if line.middle[0][0] > 400} == {0}
    assert all(line.length == pytest.approx(280) for line in page.lines)


def test_no_distance_is_taken_between_columns():
    right = [words(460, 740, 150 + 50 * n) for n in range(6)]
    left = [words(100, 380, 175 + 50 * n) for n in range(6)]          # its lines stand between the other's
    page = page_of([line for pair in zip(right, left) for line in pair])
    assert [(b.lines, b.spacing) for b in page.blocks] == [(6, pytest.approx(50)), (6, pytest.approx(50))]


def test_a_line_that_a_hole_broke_is_one():
    lines = [words(100, 700, 100 + 50 * n) for n in range(6)]
    lines[2:3] = [words(500, 700, 200), words(100, 380, 200)]         # torn in the middle: two outlines
    page = page_of(lines)
    assert [(b.lines, b.spacing) for b in page.blocks] == [(6, pytest.approx(50))]
    assert [(line.parts, round(line.length)) for line in page.lines] == [(1, 600)] * 2 + [(2, 600)] + [(1, 600)] * 3


def test_spaces_under_one_another_that_other_lines_cross_are_no_columns():
    lines = [words(100, 700, 100 + 50 * n) for n in range(9)]
    for n in (3, 4, 5):
        lines[n] = words(500, 700, 100 + 50 * n) + words(100, 380, 100 + 50 * n)        # a tear through three lines
    page = page_of(lines)
    assert [b.lines for b in page.blocks] == [9]


def test_an_addition_between_two_lines_is_measured_and_not_counted():
    lines = [words(100, 700, 100 + 60 * n) for n in range(5)]
    lines.insert(2, words(300, 380, 190, each=70, tall=12))
    page = page_of(lines)
    assert [line.number for line in page.lines] == [1, 2, 0, 3, 4, 5]
    addition = page.lines[2]
    assert (round(addition.length), addition.next) == (80, None)
    assert (page.blocks[0].lines, page.blocks[0].spacing) == (5, pytest.approx(60))
    assert page.lines[1].next == pytest.approx(60)


def test_a_short_last_line_is_a_line():
    page = page_of([words(100, 700, 100 + 50 * n) for n in range(4)] + [words(620, 700, 300)])
    assert page.blocks[0].lines == 5


def test_a_speck_inside_a_line_is_not_a_line_beside_it():
    page = page_of([words(100, 700, 100 + 50 * n) for n in range(4)] + [[box(300, 340, 155, 8)]])
    assert ([line.number for line in page.lines], page.blocks[0].lines) == ([1, 2, 3, 4], 4)


def test_a_gap_between_paragraphs_does_not_widen_the_spacing():
    page = page_of([words(100, 700, y) for y in (100, 150, 200, 350, 400, 450)])
    assert page.blocks[0].spacing == pytest.approx(50)
    assert [round(line.next) for line in page.lines[:-1]] == [50, 50, 150, 50, 50]


def test_a_few_words_in_the_margin_do_not_widen_the_written_area():
    lines = [words(100, 700, 100 + 50 * n) for n in range(12)]
    lines[5] = words(40, 700, 350)
    page = page_of(lines)
    assert page.blocks[0].width == pytest.approx(600)
    assert page.lines[5].length == pytest.approx(660)


def test_the_outline_goes_on_where_the_last_words_were_not_read():
    lines = [words(100, 700, 100 + 50 * n) for n in range(4)]
    long = ((60, 140), (60, 160), (700, 160), (700, 140))
    assert page_of(lines, outlines={1: long}).lines[1].length == pytest.approx(640)


def test_what_is_not_writing():
    lines = [words(100, 700, 100 + 50 * n) for n in range(5)]
    # an outline without words: a stain as wide as high, and a line that could not be read
    stain = ((300, 500), (300, 520), (330, 520), (330, 500))
    page = page_of([*lines, [], []], outlines={5: stain, 6: ((100, 340), (100, 360), (700, 360), (700, 340))})
    assert page.blocks[0].lines == 6
    # the shelfmark in pencil, and the ruler's label
    lines = [words(100, 700, 100 + 50 * n) for n in range(8)]
    page = page_of([*lines, words(300, 460, 530), words(100, 140, 580, each=40)], texts={8: 'T-S AS 137.200', 9: 'cm'})
    assert page.blocks[0].lines == 8
    # on a page of two lines too; but Latin letters that are the page's own stay
    assert page_of([words(100, 700, 100), words(300, 460, 150)], texts={1: 'T-S NS 181.47'}).blocks[0].lines == 1
    assert page_of(lines[:3], texts={n: 'de la meme' for n in range(3)}).blocks[0].lines == 3


def test_nothing_is_measured_where_nothing_was_read():
    assert measure([]) == Page()
    assert page_of([words(100, 700, 100 + 50 * n) for n in range(5)], texts={n: '[' for n in range(5)}) == Page()
    assert page_of([[]]) == Page()


def test_lengths_come_in_the_units_of_the_place():
    """Shares of the image's width, as long down as across: a photograph 800 wide."""
    page = measure(strips_of(reading([words(100, 700, 100 + 50 * n) for n in range(3)]), lambda x, y: (x / 800, y / 800)))
    assert page.lines[0].length == pytest.approx(0.75)
    assert page.blocks[0].spacing == pytest.approx(0.0625)
