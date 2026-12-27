# -*- coding: utf-8 -*-
"""A pressed line of writing (``shared/line_press.py``), and that the website's script
(``web/static/js/line_measure.js``) gives the same numbers."""
from __future__ import annotations

import numpy as np
import pytest

from shared import line_press as press
from shared.fgp_writing import Writing
from shared.line_measure import Block, Line, Page
from shared.word_positions import standing
from tests.js_calls import answers

PAGE = Page((Line(((0.1, 0.2), (0.4, 0.2), (0.7, 0.25)), 0.04, 0.6041, 0, 1, 0.07),
             Line(((0.1, 0.23), (0.2, 0.23)), 0.02, 0.1, 0, 0),              # an addition
             Line(((0.1, 0.27), (0.7, 0.32)), 0.04, 0.6021, 0, 2)),
            (Block(2, 0.07, 0.6, 0.12),))
LINES = press.press_lines(PAGE)
WORDS = {"long": "Length {cm} cm", "letters": "Letters {mm} mm high", "next": "Next line {mm} mm away",
         "unknown": "The size is not known", "one": "1 line", "lines": "{n} lines", "spacing": "Line spacing {mm} mm",
         "area": "Written area {width} cm wide, {height} cm high"}


def same(text):
    return text


def _script(*asked):
    return answers("line_measure.js", asked)


def _sent(line):
    """As the website sends a line to its script (``web/components/line_measure.py::payload``)."""
    return {"p": [round(v * press.UNIT) for point in line.path for v in point], "t": round(line.tall * press.UNIT),
            "l": round(line.long * press.UNIT), "d": round(line.next * press.UNIT), "n": line.below}


def _theirs(line):
    return {"path": [list(p) for p in line.path], "tall": line.tall, "long": line.long, "next": line.next, "below": line.below}


def test_the_lines_of_a_page():
    assert [(line.next, line.below) for line in LINES] == [(0.07, 2), (0, -1), (0, -1)]
    for ours, theirs in zip(LINES, _script(*(("lineOf", [_sent(line)]) for line in LINES))):
        assert _theirs(ours) == {**theirs, "path": theirs["path"]}
    [theirs] = _script(("turnedRound", [[_theirs(line) for line in LINES], 0.8]))
    for ours, its in zip(press.turned_round(LINES, 0.8), theirs):
        assert np.allclose(ours.path, its["path"])


def test_the_line_under_a_press():
    points = [(x / 40, y / 100) for x in range(0, 40, 3) for y in range(10, 45)]
    ours = [press.line_at(LINES, *p) for p in points]
    assert ours == _script(*(("lineAt", [[_theirs(line) for line in LINES], *p]) for p in points))
    assert {0, 1, 2, -1} == set(ours)
    assert press.line_at((), 0.5, 0.5) == -1


def test_what_is_drawn_round_a_line():
    paths = [line.path for line in LINES] + [((0.2, 0.2), (0.2, 0.2), (0.5, 0.1))]
    for ours, theirs in zip([press.band_of(path, 0.02) for path in paths], _script(*(("bandOf", [path, 0.02]) for path in paths))):
        assert np.allclose(ours, theirs)
    shares = [(path, share) for path in paths for share in (0, 0.13, 0.5, 0.9, 1)]
    assert np.allclose([press.along(*one) for one in shares], _script(*(("along", one) for one in shares)))
    pairs = [(paths[0], paths[2]), (paths[0], paths[1]), (paths[2], paths[0]), (((0, 0), (4, 0)), ((9, 1), (12, 1)))]
    for pair, theirs in zip(pairs, _script(*(("stepTo", pair) for pair in pairs))):
        ours = press.step_to(*pair)
        assert (ours is None) == (theirs is None) and (ours is None or np.allclose(ours, theirs))
    assert press.step_to(*pairs[-1]) is None


def test_what_a_tag_keeps_off():
    [theirs] = _script(("piecesOf", [[_theirs(line) for line in LINES]]))
    ours = press.pieces_of(LINES)
    assert len(ours) == sum(len(line.path) - 1 for line in LINES) and np.allclose(ours, theirs)
    asked = [((line.path[0], line.path[-1]), press.band_of(line.path, line.tall / 2)) for line in LINES]
    asked.append((((0.3, 0.3), (0.3, 0.3)), [(0.3, 0.5)]))          # a line without a length
    reach = [press.reach_of(*one) for one in asked]
    assert np.allclose(reach, _script(*(("reachOf", one) for one in asked)))
    assert reach[0] > reach[2] == pytest.approx(0.02, abs=1e-6)     # the first one is bent


def _writing(slope, high=20, noise=0):
    """Rows of letters *high* pixels high, with strokes above and below them."""
    w, h = 600, 200
    grey = np.random.default_rng(5).integers(200 - noise, 201 + noise, (h, w))
    for x in range(40, 560):
        top, at = int(80 + slope * x + 0.5), x % 20
        for y in range(high):
            if at < 5 or (at < 15 and (y < 4 or y > high - 5)):
                grey[top + y, x] = 40
        if x % 120 < 4:
            grey[top - 14:top + high + 14, x] = 40
    return grey.astype(np.uint8), [(40, 80 + high / 2 + slope * 40), (560, 80 + high / 2 + slope * 560)]


@pytest.mark.parametrize("slope,high,noise", [(0, 20, 0), (0.08, 20, 0), (-0.03, 14, 30), (0, 26, 12)])
def test_the_height_of_the_letters(slope, high, noise):
    grey, path = _writing(slope, high, noise)
    got = press.letters_height(grey, path, 40)
    assert got == pytest.approx(high, abs=3)
    path = [path[0], (300.0, path[0][1] + slope * 260), path[1]]
    [theirs] = _script(("lettersHeight", [grey.ravel().tolist(), 600, 200, path, 37.4]))
    assert press.letters_height(grey, path, 37.4) == theirs > 0


def test_no_height_where_there_is_no_telling():
    blank, half = np.full((200, 600), 200, np.uint8), np.full((200, 600), 200, np.uint8)
    half[:, :300] = 30
    path = [(40, 90), (560, 90)]
    assert [press.letters_height(grey, path, 40) for grey in (blank, half)] == [0, 0]
    assert press.letters_height(blank, [(40, 90)], 40) == 0
    assert press.letters_height(_writing(0)[0], [(-900, 90), (-300, 90)], 40) == 0       # outside the image


def test_the_width_the_image_is_read_at():
    lines = [press.PressLine(((0, 0), (1, 0)), tall, 1.0) for tall in (0.02, 0.025, 0.04)]
    assert press.reading_width(lines, 2000) == 1600             # a line forty pixels high
    assert press.reading_width(lines, 1000) == 1000             # never larger than it is
    assert press.reading_width(lines, 400) == 0                 # the small image that comes first
    assert press.reading_width((), 2000) == 0


def test_the_letters_in_shares_of_the_width():
    grey, path = _writing(0)
    line = press.PressLine(tuple((x / 600, y / 600) for x, y in path), 40 / 600, 520 / 600)
    assert press.letters_of([line, line], grey) == (press.letters_height(grey, path, 40) / 600,) * 2


def test_a_line_in_words():
    cases = [(LINES[0], 0.02, 200.0), (LINES[0], 0, 200.0), (LINES[1], 0.0123, 87.3), (LINES[2], 0.02, 0)]
    ours = [press.line_text(*case, same) for case in cases]
    assert ours == _script(*(("lineText", [_theirs(line), letters, mm, WORDS]) for line, letters, mm in cases))
    assert ours[0] == "Length 12.1 cm \u00b7 Letters 4.0 mm high \u00b7 Next line 14.0 mm away"
    assert ours[3] == "The size is not known"


def test_the_page_in_figures():
    pages = [[(20, 7.5, 3.2, 104.4, 146)], [(20, 6, 3, 100, 120), (10, 9, 6, 90, 80)], [(20, 6, 3, 100, 120), (1, 0, 3, 50, 5)],
             [(1, 0, 0, 50, 4)], [(12, 0, 0, 0, 0)], []]
    ours = [press.page_figures([press.Figures(*block) for block in page], same) for page in pages]
    assert ours == _script(*(("pageFigures", [page, WORDS]) for page in pages))
    assert ours[1] == ["20 + 10 lines", "Line spacing 7.0 mm", "Letters 4.0 mm high", "Written area 10.0 + 9.0 cm wide, 12.0 + 8.0 cm high"]


def test_the_figures_of_marked_lines_and_of_fgp():
    [found] = press.figures_of(PAGE, (0.02, 0, 0.03), 200.0)
    assert (found.lines, found.letters) == (2, 6.0)
    assert (found.spacing, found.width, found.height) == pytest.approx((14.0, 120.0, 24.0))
    assert press.figures_of(PAGE, (0.02,), 0) == [press.Figures(2)]
    assert press.fgp_figures([Writing(11, None, 4.044, 90.04, 104.0)]) == [press.Figures(11, 0, 4.04, 90.0, 104.0)]


def test_the_lines_as_words_for_telling_which_way_is_up():
    marks = press.as_words(LINES, 0.5)
    assert len(marks) == 4 and np.allclose(marks[0].polygon, ((0.1, 0.09), (0.4, 0.09), (0.4, 0.11), (0.1, 0.11)))
    # Lines that run down the image, on a photograph taken sideways, are as thick as the letters too.
    down = [press.PressLine(((0.2 + n / 10, 0.7), (0.2 + n / 10, 0.1)), 0.04, 0.6, 0.1, -1) for n in range(6)]
    marks = press.as_words(down, 0.5)
    assert np.allclose(marks[0].polygon, ((0.18, 0.05), (0.22, 0.05), (0.22, 0.35), (0.18, 0.35)))
    grey = np.full((200, 400), 220, np.uint8)
    for line in down:
        x = round(line.path[0][0] * 400)
        grey[20:140:4, x - 5:x + 5] = 30
    assert (standing(marks, grey.tobytes(), 400, 200), standing(marks, grey[::-1, ::-1].copy().tobytes(), 400, 200)) == (1, -1)
