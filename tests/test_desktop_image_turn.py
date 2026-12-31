# -*- coding: utf-8 -*-
"""The free rotation of the images in the desktop's Compare (desktop/image_turn.py): the real window, drawn hidden, the
slider moved by the mouse, the wheel and the keys, and what is seen on the images read back."""
from __future__ import annotations

import sys
from math import atan2, degrees, hypot

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import QPoint, QPointF, QRect, Qt  # noqa: E402
from PyQt6.QtGui import QPixmap, QWheelEvent  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QAbstractButton, QApplication, QLabel  # noqa: E402

import joins_compare_images as t  # noqa: E402
from desktop.image_turn import TurnSlider, angle_at, place_of  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_desktop_image_scale_qt import _drag  # noqa: E402
from tests.test_desktop_joins_line_guides import OWN_INK, across, apart, crossings, near, turn_on  # noqa: E402
from tests.test_desktop_joins_pair import at_one_scale, compare, per_mm, world  # noqa: E402,F401  (fixtures)

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only


def drawn(side):
    """The angle the image is seen at, from where its top edge is in the view."""
    scale = side.pages.image_scale
    along = scale.to_view((1.0, 0.0)) - scale.to_view((0.0, 0.0))
    return degrees(atan2(along.y(), along.x()))


def middle_of_image(side):
    scale = side.pages.image_scale
    return scale.to_view((0.5, 0.5 / scale.aspect))


def away(a, b):
    return hypot(a.x() - b.x(), a.y() - b.y())


def number(side):
    return next(label for label in side.turn.parentWidget().findChildren(QLabel) if "\u00b0" in label.text())


def words(side):
    """The angle in numbers, beside the slider."""
    return number(side).text().strip("\u2066\u2069")


def tool(side, name):
    return next(b for b in side.pages.tools.findChildren(QAbstractButton) if b.accessibleName() == tr(name))


def wheel(slider, by, times=1):
    at = QPointF(slider.rect().center())
    for _ in range(times):
        _app.sendEvent(slider, QWheelEvent(at, QPointF(slider.mapToGlobal(at.toPoint())), QPoint(), QPoint(0, by),
                                           Qt.MouseButton.NoButton, Qt.KeyboardModifier.NoModifier,
                                           Qt.ScrollPhase.NoScrollPhase, False))


def test_the_places_on_the_slider():
    assert (place_of(0), place_of(180), place_of(-180), place_of(45)) == (0, 1, -1, 0.5)
    for angle in (0, 0.5, -0.5, 3.5, -9.5, 10, 37, -90, 179, 180, -180):
        assert angle_at(place_of(angle)) == angle
    assert angle_at(1.4) == 180 and angle_at(-7) == -180
    assert {angle_at(n / 1000) % 1 for n in range(-1000, 1001)} == {0, 0.5}
    assert all(angle_at(n / 1000) % 1 == 0 for n in range(240, 1001))


def test_half_a_degree_by_the_wheel_and_by_the_keys(compare):  # noqa: F811
    window = compare()
    side = window.found
    wheel(side.turn, 120)
    assert drawn(side) == pytest.approx(0.5, abs=0.01) and words(side) == "0.5\u00b0"
    wheel(side.turn, -120, 5)
    assert drawn(side) == pytest.approx(-2, abs=0.01) and words(side) == "-2\u00b0"
    wheel(side.turn, 40, 3)                                 # a touchpad's parts of a notch
    assert drawn(side) == pytest.approx(-1.5, abs=0.01)
    side.turn.setFocus()
    shown = window.idx
    QTest.keyClick(side.turn, Qt.Key.Key_Right)
    QTest.keyClick(side.turn, Qt.Key.Key_Right)
    assert drawn(side) == pytest.approx(-0.5, abs=0.01) and window.idx == shown, "its own key, not the next result's"
    QTest.keyClick(side.turn, Qt.Key.Key_Left)
    assert drawn(side) == pytest.approx(-1, abs=0.01) and window.idx == shown
    QTest.keyClick(side.turn, Qt.Key.Key_PageUp)
    assert drawn(side) == pytest.approx(4, abs=0.01)
    assert drawn(window.anchor) == 0, "the other image is not turned"


def test_the_arrow_keys_still_turn_to_another_result_from_elsewhere(compare):  # noqa: F811
    window = compare()
    window.activateWindow()
    window.pair.switch.setFocus()
    QTest.keyClick(window.pair.switch, Qt.Key.Key_Right)
    assert window.idx == 1


def test_a_drag_is_fine_about_the_middle_and_reaches_the_ends(compare):  # noqa: F811
    side = compare().found
    slider = side.turn
    y, middle = slider.height() // 2, slider.handle().center()
    seen = []
    side.pages.scroll_area.turned.connect(lambda: seen.append(drawn(side)))
    QTest.mousePress(slider, Qt.MouseButton.LeftButton, pos=middle)
    for by in range(1, 9):
        QTest.mouseMove(slider, QPoint(middle.x() + by, y))
    assert seen and max(b - a for a, b in zip([0, *seen], seen)) <= 1.55, "an even slider would go by nearly four"
    assert 3 <= drawn(side) <= 7 and words(side) == f"{slider.angle():g}\u00b0"
    assert abs(slider.handle().center().x() - middle.x() - 8) <= 1, "the handle is under the pointer"
    QTest.mouseMove(slider, QPoint(400, y))
    assert slider.angle() == 180 and abs(drawn(side)) == pytest.approx(180)
    QTest.mouseMove(slider, QPoint(-300, y))
    assert slider.angle() == -180 and words(side) == "-180\u00b0", "it stays at the end it was dragged to"
    QTest.mouseMove(slider, QPoint(middle.x(), y))
    QTest.mouseRelease(slider, Qt.MouseButton.LeftButton, pos=QPoint(middle.x(), y))
    assert drawn(side) == 0
    QTest.mouseMove(slider, QPoint(middle.x() + 30, y))
    assert drawn(side) == 0, "let go"
    QTest.mouseClick(slider, Qt.MouseButton.LeftButton, pos=QPoint(slider.width() - 3, y))       # beside the handle
    assert drawn(side) == pytest.approx(5)


def test_the_slider_goes_with_the_buttons(compare):  # noqa: F811
    side = compare().anchor
    for name, angle in (("Rotate Right 90", 90), ("Rotate Right 90", 180), ("Rotate Right 90", -90), ("Rotate Left 90", 180),
                        ("Rotate Left 90", 90)):
        tool(side, name).click()
        assert side.turn.angle() == angle and words(side) == f"{angle}\u00b0"
        assert drawn(side) == pytest.approx(angle) or abs(drawn(side)) == pytest.approx(180) == abs(angle)
    wheel(side.turn, 120, 3)
    assert drawn(side) == pytest.approx(91.5)
    tool(side, "Rotate Left 90").click()
    assert drawn(side) == pytest.approx(1.5) and side.turn.angle() == 1.5
    tool(side, "Reset View").click()
    assert drawn(side) == 0 == side.turn.angle() and words(side) == "0\u00b0"


def test_the_two_stay_at_one_size_while_one_is_turned(compare):  # noqa: F811
    """Turned askew it needs more room to be whole: neither gets smaller for that, under the slider or after it."""
    window = compare()
    leaf, scrap = window.anchor, window.found
    before = per_mm(leaf)
    for side in (leaf, scrap):
        for _ in range(12):
            wheel(side.turn, 120)
            assert per_mm(leaf) == pytest.approx(before) and at_one_scale(window)
    scrap.pages.scroll_area.zoom_in()
    assert at_one_scale(window) and per_mm(leaf) == pytest.approx(before * 1.2, rel=1e-3)
    assert (drawn(leaf), drawn(scrap)) == pytest.approx((6, 6), abs=0.01), "a zoom turns nothing"
    bar = window.pair.bar.drawn
    assert bar[1] == pytest.approx(bar[0] * per_mm(leaf), rel=1e-3)


def test_it_turns_about_what_is_seen(compare):  # noqa: F811
    window = compare()
    side = window.anchor
    before = middle_of_image(side)
    wheel(side.turn, 120, 20)
    assert away(middle_of_image(side), before) < 2, "the whole image, about its own middle"
    wheel(side.turn, -120, 20)
    for _ in range(9):
        side.pages.scroll_area.zoom_in()
    _drag(t.host(side.pages), QPointF(300, 60), QPointF(300, 280))
    _drag(t.host(side.pages), QPointF(300, 60), QPointF(300, 280))
    view, scale = side.pages.scroll_area.viewport(), side.pages.image_scale
    centre = QPointF(view.width() / 2, view.height() / 2)
    assert not view.rect().contains(middle_of_image(side).toPoint())
    place = scale.to_image(centre, inside=False)
    wheel(side.turn, 120, 40)
    wheel(side.turn, -120, 60)
    at = scale.to_view(place)
    assert drawn(side) == pytest.approx(-10) and away(at, centre) < 3
    wheel(side.turn, 120, 20)
    assert drawn(side) == pytest.approx(0) and away(scale.to_view(place), centre) < 3


def test_the_lines_go_with_it_and_can_be_laid_level(compare, world):  # noqa: F811
    """The reader's own aim: a photograph that hangs askew is turned till its lines run on in the other's."""
    window = turn_on(compare(t.SCRAP))
    leaf, other = window.anchor, window.found
    wheel(leaf.turn, 120, 8)
    t.settle()
    scale = leaf.pages.image_scale
    expected = [scale.to_view(line.middle[-1]) for line in t.LEAF_LINES.lines]
    left = [p if p.x() < scale.to_view(line.middle[0]).x() else scale.to_view(line.middle[0])
            for p, line in zip(expected, t.LEAF_LINES.lines)]
    slope = 0.069926811943510                               # 4 degrees
    drawn_at = crossings(leaf, 40, OWN_INK)
    assert near(drawn_at, [p.y() + (40 - p.x()) * slope for p in left if 0 <= p.y() + (40 - p.x()) * slope < leaf.pages.scroll_area.height()], by=2)
    first, second = crossings(other, 5, OWN_INK), crossings(other, 65, OWN_INK)
    assert first and second and second[0] - first[0] == pytest.approx(60 * slope, abs=1.6), "and on the other image too"
    wheel(leaf.turn, -120, 8)
    apart(window)
    level = [across(window, scale.to_view(line.middle[0]).y(), leaf, other) for line in t.LEAF_LINES.lines]
    assert near(crossings(other, 5, OWN_INK), level)


def test_measures_line_goes_with_it(compare):  # noqa: F811
    window = compare()
    side = t.host(window.anchor.pages)
    side.measure.button.click()
    t.settle()
    _drag(side, (0.2, 0.5), (0.7, 0.5))
    said = side.measure.row.result.text()
    wheel(window.anchor.turn, 120, 20)
    t.settle()
    image = side.view.grab().toImage()
    for x in (0.3, 0.45, 0.6):
        at = side.scale.to_view((x, 0.5)).toPoint()
        assert max(image.pixelColor(at.x(), at.y() + by).lightness() for by in (-1, 0, 1)) > 230, x
        assert image.pixelColor(at.x(), at.y() + 9).lightness() < 230
    now = side.measure.row.result.text()
    assert "12.0 cm" in said and "12.0 cm" in now and "10.0" in now, "as long as it was, at the angle it is seen at"


def test_another_page_and_another_result_are_upright(compare, world):  # noqa: F811
    window = compare()
    for side, turn_over in ((window.anchor, window.anchor.pages.next.click), (window.found, window.nxt_btn.click)):
        for turned in (lambda: wheel(side.turn, 120, 9), tool(side, "Rotate Right 90").click):
            turned()
            turn_over()
            t.arrive(world, side.pages, window.lab.made)
            t.settle()
            assert drawn(side) == 0 == side.turn.angle() and words(side) == "0\u00b0"


def test_the_whole_window_opens_at_the_same_angle(compare, monkeypatch):  # noqa: F811
    from desktop.viewers import FullscreenImageWindow
    monkeypatch.setattr(FullscreenImageWindow, "showFullScreen", lambda self: self.setAttribute(
        Qt.WidgetAttribute.WA_DontShowOnScreen, True) or self.show())
    window = compare()
    side = window.anchor
    wheel(side.turn, -120, 5)
    side.pages.open_fullscreen()
    full = side.pages._fullscreen
    view = full._scroll_area
    assert view._pixmap_item.rotation() == 357.5 and full._slider_rotation.value() == 357
    full._adjust_rotation(90)
    assert view._pixmap_item.rotation() == 87.5
    assert drawn(side) == pytest.approx(-2.5), "what is turned there stays there"
    page = QPixmap(300, 200)
    page.fill()
    full.set_image(page)                                    # another page: the slider there keeps its place, as the adjustments do
    assert view._pixmap_item.rotation() == 87.5 == view._rotation and full._slider_rotation.value() == 87
    full.close()


@pytest.mark.parametrize("size, unknown", [((1280, 720), False), ((960, 540), False), ((960, 540), True)])
def test_it_is_in_sight_and_the_image_keeps_its_height(compare, size, unknown):  # noqa: F811
    window = compare(t.BARE if unknown else t.SCRAP, size=size)
    t.settle()
    for side in (window.anchor, window.found):
        pane = side.pages
        view = pane.scroll_area
        image = QRect(view.mapTo(window, QPoint(0, 0)), view.size())
        for part in (side.turn, number(side)):
            box = QRect(part.mapTo(window, QPoint(0, 0)), part.size())
            assert part.isVisible() and window.rect().contains(box) and not box.intersects(image)
        lines = pane.foot.height() - pane.foot.sizeHint().height()
        assert lines == 0 or size[0] < 1280
        with_it = view.height()
        side.turn.parentWidget().hide()
        t.settle()
        assert abs(view.height() - with_it) <= 2, "the text gave the room of a second line"
        side.turn.parentWidget().show()
        t.settle()
        assert abs(view.height() - with_it) <= 2


def test_by_keyboard_and_by_name(compare):  # noqa: F811
    side = compare().found
    assert side.turn.accessibleName() == side.turn.toolTip() == "Rotation"
    assert side.turn.focusPolicy() & Qt.FocusPolicy.TabFocus
    assert tool(side, "Rotate Right 90").nextInFocusChain() is side.turn


def test_only_compare_has_it(monkeypatch, world):  # noqa: F811
    lab = t.lab_with(monkeypatch, t.SCRAP)
    assert not lab._panel.findChildren(TurnSlider)
    lab.close()


def test_it_is_there_without_the_scale(monkeypatch, compare):  # noqa: F811
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    side = compare().found
    wheel(side.turn, 120, 7)
    assert side.pages.scroll_area._pixmap_item.rotation() == 3.5 and words(side) == "3.5\u00b0"
