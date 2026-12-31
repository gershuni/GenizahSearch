# -*- coding: utf-8 -*-
"""The lines of writing drawn on past the fragments in the desktop's Compare (desktop/joins_line_guides.py): the real
window, drawn hidden, and what is seen on its images. Where a line goes on: test_line_guides.py."""
from __future__ import annotations

import sys
import time

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QColor  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

import joins_compare_images as t  # noqa: E402
from tests.test_desktop_image_scale_qt import _drag  # noqa: E402
from tests.test_desktop_joins_pair import compare, world  # noqa: E402,F401  (fixtures)

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

OWN_INK, FOUND_INK = QColor("#ff9f1c"), QColor("#2ec4ff")


def switch(window):
    return window.pair.guides.controls[0]


def turn_on(window):
    QTest.mouseClick(switch(window), Qt.MouseButton.LeftButton)
    return known(window)


def known(window):
    """The window, once the lines of both images have been read (on their own thread) and drawn."""
    guides, until = window.pair.guides, time.monotonic() + 10
    while guides.on and any(guides.ends(side.pages) is None for side in (window.anchor, window.found)) and time.monotonic() < until:
        t.settle(20)
    t.settle()
    return window


def crossings(side, x, ink):
    """How far down the view, at *x*, lines of this colour are seen: the middle of each."""
    image, found = side.pages.scroll_area.grab().toImage(), []
    for y in range(image.height()):
        at = image.pixelColor(round(x), y)
        if abs(at.hue() - ink.hue()) < 12 and at.saturation() > 120 and at.value() > 110:
            if found and y - found[-1][-1] <= 1:
                found[-1].append(y)
            else:
                found.append([y])
    return [sum(one) / len(one) for one in found]


def rows(side, page):
    """Where the lines of writing are in the view, down it."""
    return [side.pages.image_scale.to_view(line.middle[0]).y() for line in page.lines]


def near(found, expected, by=1.6):
    return len(found) == len(expected) and all(abs(a - b) <= by for a, b in zip(found, expected))


def across(window, y, a, b):
    """A height of the view of *a* in that of *b*."""
    return b.pages.scroll_area.mapFrom(window, a.pages.scroll_area.mapTo(window, QPointF(0, y))).y()


def apart(window):
    """The scrap is dragged till its lines are half way between the leaf's: where two lie at one height only one is
    seen, and the heights of the two views hang on the fonts of the machine."""
    leaf, scrap = window.anchor, window.found
    own = [across(window, y, leaf, scrap) for y in rows(leaf, t.LEAF_LINES)]
    by = (own[4] + own[5]) / 2 - rows(scrap, t.SCRAP_LINES)[0]
    _drag(t.host(scrap.pages), QPointF(300, 60), QPointF(300, 60 + by))
    t.settle()
    return window


def test_nothing_is_drawn_or_read_until_the_reader_asks(compare, world):  # noqa: F811
    window = compare()
    assert not switch(window).isChecked() and switch(window).text() == "Extend the lines" and not world.asked
    assert crossings(window.anchor, 40, OWN_INK) == crossings(window.found, 40, OWN_INK) == []
    turn_on(window)
    assert switch(window).isChecked() and sorted(world.asked) == [(t.OWN, 1), (t.SCRAP, 1)]
    assert crossings(window.anchor, 40, OWN_INK)
    turn_on(window)                                         # a second press takes them away
    assert crossings(window.anchor, 40, OWN_INK) == crossings(window.found, 40, OWN_INK) == []


def test_each_line_goes_on_from_its_writing_and_across_into_the_other_image(compare):  # noqa: F811
    window = apart(turn_on(compare()))
    leaf, scrap = window.anchor, window.found
    own = rows(leaf, t.LEAF_LINES)
    writing = leaf.pages.image_scale.to_view((0.12, 0)).x(), leaf.pages.image_scale.to_view((0.8, 0)).x()
    assert near(crossings(leaf, 5, OWN_INK), own) and near(crossings(leaf, writing[0] - 6, OWN_INK), own)
    assert near(crossings(leaf, writing[1] + 6, OWN_INK), own)
    assert crossings(leaf, sum(writing) / 2, OWN_INK) == [], 'not over the writing'
    # On the scrap, which is on the right, they are at the same heights in the window ...
    there = scrap.pages.image_scale.to_view((0.2, 0)).x()
    came = [across(window, y, leaf, scrap) for y in own]
    assert near(crossings(scrap, 5, OWN_INK), came) and near(crossings(scrap, there - 6, OWN_INK), came)
    assert crossings(scrap, there + 6, OWN_INK) == [], 'as far as its writing'
    # ... and the scrap's own go to the right on it, and to the left across the leaf's margin, up to its writing.
    mine = rows(scrap, t.SCRAP_LINES)
    assert near(crossings(scrap, scrap.pages.scroll_area.width() - 5, FOUND_INK), mine)
    back = [across(window, y, scrap, leaf) for y in mine]
    assert near(crossings(leaf, leaf.pages.scroll_area.width() - 5, FOUND_INK), back)
    assert crossings(leaf, writing[1] - 6, FOUND_INK) == [] == crossings(leaf, 5, FOUND_INK)


def test_in_a_hebrew_window_the_fragment_is_on_the_right(compare):  # noqa: F811
    window = compare()
    window.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    t.settle()
    apart(turn_on(window))
    leaf, scrap = window.anchor, window.found
    assert leaf.mapTo(window, QPointF(0, 0)).x() > scrap.mapTo(window, QPointF(0, 0)).x()
    far, came = scrap.pages.scroll_area.width() - 5, [across(window, y, leaf, scrap) for y in rows(leaf, t.LEAF_LINES)]
    assert near(crossings(scrap, far, OWN_INK), came) and crossings(scrap, 5, OWN_INK) == []
    assert near(crossings(leaf, 5, FOUND_INK), [across(window, y, scrap, leaf) for y in rows(scrap, t.SCRAP_LINES)])


def test_the_reader_drags_a_scrap_till_its_lines_meet(compare):  # noqa: F811
    window = turn_on(compare())
    leaf, scrap = window.anchor, window.found
    # The first line of the scrap to the height of the fifth of the leaf: both have their lines 12 mm apart.
    by = across(window, rows(leaf, t.LEAF_LINES)[4], leaf, scrap) - rows(scrap, t.SCRAP_LINES)[0]
    _drag(t.host(scrap.pages), QPointF(300, 120), QPointF(300, 120 + by))
    t.settle()
    met, came = rows(scrap, t.SCRAP_LINES), [across(window, y, leaf, scrap) for y in rows(leaf, t.LEAF_LINES)]
    assert near(met, came[4:8])
    assert near(crossings(leaf, leaf.pages.scroll_area.width() - 5, FOUND_INK), [])         # one lies on the other: the leaf's is over it
    assert near(crossings(leaf, leaf.pages.scroll_area.width() - 5, OWN_INK), rows(leaf, t.LEAF_LINES))


def test_an_image_is_drawn_again_when_the_other_moves(compare):  # noqa: F811
    """Without a press on it: ``grab`` draws anew, and would hide that it was not."""
    window = turn_on(compare())
    leaf, scrap = window.anchor, window.found
    painted = []
    scrap.pages.image_scale.over.layers.append(lambda _painter: painted.append(leaf.pages.image_scale.to_view((0, 0))))
    for move in (lambda: _drag(t.host(leaf.pages), QPointF(300, 150), QPointF(300, 180)), lambda: leaf.pages.scroll_area.set_rotation(4)):
        painted.clear()
        move()
        t.settle()
        assert painted and painted[-1] == leaf.pages.image_scale.to_view((0, 0))


def test_what_comes_across_follows_the_other_image(compare):  # noqa: F811
    """Dragged, zoomed or turned, without a press on this one."""
    window = turn_on(compare())
    leaf, scrap = window.anchor, window.found
    _drag(t.host(leaf.pages), QPointF(300, 150), QPointF(300, 180))
    apart(window)
    assert near(crossings(scrap, 5, OWN_INK), [across(window, y, leaf, scrap) for y in rows(leaf, t.LEAF_LINES)])
    window.resize(1280, 800)
    t.settle()
    assert near(crossings(scrap, 5, OWN_INK), [across(window, y, leaf, scrap) for y in rows(leaf, t.LEAF_LINES)])
    leaf.pages.scroll_area.rotate_view(90)
    t.settle()
    assert crossings(scrap, 5, OWN_INK) == [], 'they go up and down now'
    top = leaf.pages.scroll_area.grab().toImage()
    columns = [x for x in range(top.width()) if abs(top.pixelColor(x, 4).hue() - OWN_INK.hue()) < 12 and top.pixelColor(x, 4).saturation() > 120]
    expected = [leaf.pages.image_scale.to_view(line.middle[0]).x() for line in t.LEAF_LINES.lines]
    assert columns and all(min(abs(x - at) for x in columns) <= 1.6 for at in expected)


def test_writing_that_is_itself_behind_the_other_image_sends_nothing_from_there(compare):  # noqa: F811
    window = turn_on(compare(t.OTHER))
    leaf = window.anchor
    for _ in range(9):
        leaf.pages.scroll_area.zoom_in()                    # the leaf's writing goes on past its view's edge
    t.settle()
    assert leaf.pages.image_scale.to_view((0.8, 0)).x() > leaf.pages.scroll_area.width()
    _drawn, come = window.pair.guides.lines_on(1)
    assert come == []


def test_an_image_upside_down(compare, world, monkeypatch):  # noqa: F811
    window = compare(t.SCRAP, images=False)
    t.arrive(world, window.anchor.pages, window.lab.made, world.image(t.OWN, turned=True))
    t.arrive(world, window.found.pages, window.lab.made)
    turn_on(window)
    high = t.LEAF_PX[1] / t.LEAF_PX[0]
    down = sorted(window.anchor.pages.image_scale.to_view((0, high - line.middle[0][1])).y() for line in t.LEAF_LINES.lines)
    assert near(crossings(window.anchor, 5, OWN_INK), down)


@pytest.mark.parametrize("why", ["not read", "another library's photograph", "other proportions"])
def test_where_the_lines_are_not_known_the_image_says_so(compare, world, why):  # noqa: F811
    if why == "not read":
        del world.written[t.OTHER]
    window = compare(t.OTHER, images=False)
    t.arrive(world, window.anchor.pages, window.lab.made)
    if why == "another library's photograph":
        lines = world.lines
        world.lines = lambda sys_id, *page: [t.replace(one, provider="cambridge") for one in lines(sys_id, *page)] \
            if sys_id == t.sid(t.OTHER) else lines(sys_id, *page)
    t.arrive(world, window.found.pages, window.lab.made, t.picture((1200, 1300), t.LEAF_LINES) if why == "other proportions" else None)
    turn_on(window)
    guides, view = window.pair.guides, window.found.pages.scroll_area
    assert guides.ends(window.found.pages) == () and len(guides.ends(window.anchor.pages)) == 24
    assert [one.isVisible() for one in guides.unknown] == [False, True]
    assert guides.unknown[1].words.text() == "The lines of this photograph are not known."
    # and the fragment's lines go right across it
    came = [across(window, y, window.anchor, window.found) for y in rows(window.anchor, t.LEAF_LINES)]
    assert near(crossings(window.found, view.width() - 5, OWN_INK), came) and crossings(window.found, 5, FOUND_INK) == []


def test_while_they_are_read_nothing_is_said(compare, world):  # noqa: F811
    window = compare(t.OTHER)
    reader, asked = window.found.pages.image_scale.reader, []
    reader.ask = lambda key, find: asked.append((key, find))
    window.pair.guides.turn(True)
    t.settle()
    assert window.pair.guides.ends(window.found.pages) is None and asked
    assert window.pair.guides.unknown[1].isHidden()


def test_the_next_result_has_lines_of_its_own(compare, world):  # noqa: F811
    window = turn_on(compare(t.SCRAP, t.OTHER))
    window.nxt_btn.click()
    t.settle()
    assert crossings(window.anchor, window.anchor.pages.scroll_area.width() - 5, FOUND_INK) == [], 'none of the last one'
    assert near(crossings(window.anchor, 5, OWN_INK), rows(window.anchor, t.LEAF_LINES))
    t.arrive(world, window.found.pages, window.lab.made)
    known(window)
    assert switch(window).isChecked()
    view = window.found.pages.scroll_area
    assert near(crossings(window.found, view.width() - 5, FOUND_INK), rows(window.found, t.LEAF_LINES))


def test_they_are_there_at_two_scales_too(compare):  # noqa: F811
    window = turn_on(compare(t.BARE))
    assert not window.pair.linked and near(crossings(window.anchor, 5, OWN_INK), rows(window.anchor, t.LEAF_LINES))


def test_under_the_line_that_measures(compare):  # noqa: F811
    window = turn_on(compare())
    side = t.host(window.anchor.pages)
    side.measure.button.click()
    t.settle()
    height = t.LEAF_LINES.lines[2].middle[0][1]
    _drag(side, (0.01, height), (0.11, height))
    t.settle()
    # Half-way between its two handles. The line is two pixels thick, and may lie half on a third one.
    middle, image = side.scale.to_view((0.06, height)), side.view.grab().toImage()
    at = max((image.pixelColor(round(middle.x()), round(middle.y()) + down) for down in (-1, 0, 1)), key=QColor.lightness)
    assert at.lightness() > 230 and at.saturation() < 40


@pytest.mark.parametrize("off", ["WORD_POSITIONS_ENABLED", "the file"])
def test_without_the_lines_there_is_no_switch(monkeypatch, compare, world, off):  # noqa: F811
    if off == "the file":
        monkeypatch.setattr("desktop.puzzle_line_guides.file_is_here", lambda: False)
    else:
        monkeypatch.setenv(off, "0")
    window = compare()
    assert window.pair.guides.controls == () and window.pair.switch.isVisible() and window.pair.linked
    assert not world.asked and crossings(window.anchor, 5, OWN_INK) == []
