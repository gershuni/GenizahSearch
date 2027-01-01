# -*- coding: utf-8 -*-
"""The desktop Joins Lab's Compare at one scale (desktop/joins_pair.py): the real window, drawn hidden, two photographs
of known size in it, zoomed, dragged and turned as a reader does. The website's: test_image_scale_pair_browser.py."""
from __future__ import annotations

import sys

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6 import sip  # noqa: E402
from PyQt6.QtCore import QPoint, QPointF, QRect, Qt  # noqa: E402
from PyQt6.QtGui import QWheelEvent  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QAbstractButton  # noqa: E402

import joins_compare_images as t  # noqa: E402
from desktop import new_controls  # noqa: E402
from desktop.over_image import Notice  # noqa: E402
from tests.test_desktop_image_scale_qt import _drag  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

UNKNOWN = "The scale of this photograph is not known."


@pytest.fixture
def world(monkeypatch):
    monkeypatch.setattr(Notice, "closed", set())
    return t.make_world(monkeypatch)


@pytest.fixture
def compare(monkeypatch, world):
    """compare(results, size): Compare open on the first of them, both images come."""
    labs = []

    def make(*results, size=(1280, 720), images=True):
        lab = t.lab_with(monkeypatch, *(results or (t.SCRAP, t.OTHER, t.BARE)))
        labs.append(lab)
        lab.pane.open_compare(0)
        window = lab.pane._compare
        window.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
        window.resize(*size)
        window.show()
        window.lab = lab
        if images:
            for side in (window.anchor, window.found):
                t.arrive(world, side.pages, lab.made)
            t.settle(80)
        return window
    yield make
    for lab in labs:
        lab.pane.close_compare()
        lab.close()


def per_mm(side):
    """The pixels of the screen to a millimetre of the fragment, as it is drawn."""
    return side.pages.image_scale.pixels() / side.pages.image_scale.mm


def middle(side):
    """What is seen in the middle of the view, in shares of the image's width."""
    view = side.pages.scroll_area.viewport()
    return side.pages.image_scale.to_image(QPointF(view.width() / 2, view.height() / 2), inside=False)


def at_one_scale(window):
    return per_mm(window.anchor) == pytest.approx(per_mm(window.found), rel=1e-3)


def whole(side):
    """The image is whole in its view, in the middle of it, and as large as it can be there: how much room is left."""
    view = side.pages.scroll_area
    seen = view._pixmap_item.deviceTransform(view.viewportTransform()).mapRect(view._pixmap_item.boundingRect())
    room = view.viewport().rect()
    assert abs(seen.center().x() - room.width() / 2) < 2.5 and abs(seen.center().y() - room.height() / 2) < 2.5
    return max(seen.width() / room.width(), seen.height() / room.height())


def each_whole(window):
    return whole(window.anchor) == pytest.approx(0.94, abs=0.02) and whole(window.found) == pytest.approx(0.94, abs=0.02)


def drawn_bar(side):
    side.pages.scroll_area.repaint()
    side.pages.image_scale.over.repaint()
    return side.pages.image_scale.over.bar


def test_both_are_shown_at_one_scale_and_whole(compare):
    window = compare()
    leaf, scrap = window.anchor, window.found
    assert (leaf.pages.image_scale.mm, scrap.pages.image_scale.mm) == (240.0, 90.0)
    assert at_one_scale(window)
    assert whole(leaf) == pytest.approx(0.94, abs=0.02) and whole(scrap) < 0.3       # the larger one fills its view
    assert window.pair.switch.isChecked() and window.pair.switch.isEnabled() and window.pair.switch.text() == "Same scale"


def test_one_bar_for_the_two(compare):
    window = compare()
    bar = window.pair.bar
    millimetres, long = bar.drawn
    assert long == pytest.approx(millimetres * per_mm(window.anchor), rel=1e-3) and 40 < long <= 220
    assert bar.isVisible() and bar.text() == "10 cm" and bar.accessibleName() == "Scale: 10 cm"
    assert window.pair.credit.isVisible() and window.pair.credit.full_text == "Scale: FGP measurements"
    assert drawn_bar(window.anchor) is None and drawn_bar(window.found) is None
    # as long on the screen as it says: from the first dark pixel of the line to the last
    image = bar.grab().toImage()
    row = image.height() // 2 + 3
    ratio, ground = image.devicePixelRatio(), image.pixel(image.width() - 1, 0)
    dark = [x for x in range(round((long + 6) * ratio)) if image.pixel(x, round(row * ratio)) != ground]
    assert (dark[-1] - dark[0]) / ratio == pytest.approx(long, abs=3)


def test_a_zoom_of_either_is_a_zoom_of_both(compare):
    window = compare()
    leaf, scrap = window.anchor, window.found
    before, seen = per_mm(leaf), middle(leaf)
    scrap.pages.scroll_area.zoom_in()
    assert per_mm(leaf) == pytest.approx(before * 1.2, rel=1e-3) and at_one_scale(window)
    assert middle(leaf) == pytest.approx(seen, abs=0.01), 'about the middle of what is seen of it'
    leaf.pages.scroll_area.zoom_in()
    leaf.pages.scroll_area.zoom_out()
    assert per_mm(scrap) == pytest.approx(before * 1.2 * 1.2 * 0.8, rel=1e-3) and at_one_scale(window)
    view = scrap.pages.scroll_area
    at = QPointF(100, 80)
    under = scrap.pages.image_scale.to_image(at, inside=False)
    _app.sendEvent(view.viewport(), QWheelEvent(at, QPointF(view.viewport().mapToGlobal(at.toPoint())), QPoint(), QPoint(0, 120),
                                                Qt.MouseButton.NoButton, Qt.KeyboardModifier.ControlModifier,
                                                Qt.ScrollPhase.NoScrollPhase, False))
    assert per_mm(leaf) == pytest.approx(before * 1.2 * 1.2 * 0.8 * 1.1, rel=1e-3) and at_one_scale(window)
    assert window.pair.bar.drawn[1] == pytest.approx(window.pair.bar.drawn[0] * per_mm(leaf), rel=1e-3)
    assert under is not None


def test_both_stop_where_one_of_them_does(compare, world):
    """A small photograph beside one of many pixels: far out, and far in."""
    world.sizes[t.SCRAP], world.pixels[t.SCRAP] = t.PhotoSize(9.0, 6.0), (1800, 1200)      # 200 pixels to the millimetre
    window = compare()
    assert at_one_scale(window) and window.found.pages.scroll_area.transform().m11() < 0.02
    for _ in range(40):
        window.anchor.pages.scroll_area.zoom_in()
    assert at_one_scale(window) and window.anchor.pages.scroll_area.transform().m11() == pytest.approx(5.0)
    for _ in range(60):
        window.anchor.pages.scroll_area.zoom_out()
    assert at_one_scale(window) and window.found.pages.scroll_area.transform().m11() == pytest.approx(0.01)


def test_a_drag_moves_one_alone_also_where_it_is_whole(compare):
    window = compare()
    leaf, scrap = window.anchor, window.found
    others, before = middle(leaf), scrap.pages.image_scale.to_view((0, 0))
    _drag(t.host(scrap.pages), QPointF(320, 130), QPointF(220, 160))
    moved = scrap.pages.image_scale.to_view((0, 0)) - before
    assert (moved.x(), moved.y()) == pytest.approx((-100, 30), abs=1) and middle(leaf) == others and at_one_scale(window)
    for _ in range(12):                                     # and never out of sight
        _drag(t.host(scrap.pages), QPointF(600, 130), QPointF(10, 130))
    view = scrap.pages.scroll_area
    right = scrap.pages.image_scale.to_view((1.0, 0)).x()
    assert 35 <= right <= 45 and view.viewport().width() > 300


def test_one_that_is_turned_still_fits_and_the_other_goes_with_it(compare):
    window = compare(t.OTHER)
    leaf = window.anchor
    before = per_mm(leaf)
    window.found.pages.scroll_area.rotate_view(90)
    # (The two views are not of one height where the fonts make the heads over them differ by a few pixels.)
    assert per_mm(leaf) == pytest.approx(before, rel=0.02) and whole(window.found) < 0.95, 'the upright one still sets the scale'
    leaf.pages.scroll_area.rotate_view(90)                  # both lie on their side: there is more room
    assert per_mm(leaf) > before * 1.05 and at_one_scale(window)
    assert whole(leaf) == pytest.approx(0.94, abs=0.02)
    leaf.pages.scroll_area.zoom_in()
    now = per_mm(leaf)
    leaf.pages.scroll_area.rotate_view(90)                  # zoomed by the reader: a rotation changes nothing of it
    assert per_mm(leaf) == pytest.approx(now) and at_one_scale(window)


def test_reset_view_of_either_shows_both_whole(compare):
    from desktop.reading_desk_images import reset_view
    window = compare()
    before = per_mm(window.anchor)
    for side in (window.anchor, window.found):
        side.pages.scroll_area.zoom_in()
        side.pages.scroll_area.zoom_in()
        _drag(t.host(side.pages), QPointF(300, 150), QPointF(200, 100))
        reset_view(side.pages.scroll_area)
        assert per_mm(window.anchor) == pytest.approx(before, rel=1e-3) and at_one_scale(window)
        whole(window.anchor), whole(window.found)


def test_the_switch(compare):
    window = compare()
    leaf, scrap, switch = window.anchor, window.found, window.pair.switch
    QTest.mouseClick(switch, Qt.MouseButton.LeftButton)
    assert not switch.isChecked() and switch.isEnabled()
    assert each_whole(window), 'each as it is without the other'
    assert not at_one_scale(window) and not window.pair.bar.isVisible() and not window.pair.credit.isVisible()
    assert drawn_bar(leaf)[0] and drawn_bar(scrap)[0]       # each its own bar again
    before = per_mm(leaf)
    scrap.pages.scroll_area.zoom_in()
    assert per_mm(leaf) == before
    QTest.mouseClick(switch, Qt.MouseButton.LeftButton)
    assert at_one_scale(window) and whole(leaf) == pytest.approx(0.94, abs=0.02) and window.pair.bar.isVisible()
    scrap.pages.scroll_area.zoom_in()
    now = per_mm(leaf), per_mm(scrap)
    QTest.mouseClick(switch, Qt.MouseButton.LeftButton)     # zoomed by the reader: they stay as they are
    assert (per_mm(leaf), per_mm(scrap)) == now


def test_the_window_grows(compare):
    window = compare()
    before = per_mm(window.anchor)
    window.resize(1280, 960)
    t.settle()
    assert per_mm(window.anchor) > before * 1.1 and at_one_scale(window) and whole(window.anchor) == pytest.approx(0.94, abs=0.02)
    window.found.pages.scroll_area.zoom_in()
    now = per_mm(window.anchor)
    window.resize(1100, 720)
    t.settle()
    assert per_mm(window.anchor) == pytest.approx(now) and at_one_scale(window)


def test_the_next_result(compare, world):
    """The fragment does not jump while the next result's image is on its way, nor does the strip."""
    window = compare(t.SCRAP, t.OTHER, t.BARE)
    before = per_mm(window.anchor)
    window.found.pages.scroll_area.zoom_in()
    window.nxt_btn.click()
    t.settle()
    assert per_mm(window.anchor) == pytest.approx(before * 1.2) and window.pair.bar.isVisible()
    assert window.pair.switch.isChecked() and window.pair.switch.isEnabled()
    window.anchor.pages.scroll_area.zoom_in()                # the bar goes on telling the truth of the one that is there
    assert window.pair.bar.drawn[1] == pytest.approx(window.pair.bar.drawn[0] * per_mm(window.anchor))
    t.arrive(world, window.found.pages, window.lab.made)
    t.settle()
    assert at_one_scale(window) and each_whole(window)
    window.nxt_btn.click()                                  # one whose size is not known
    t.arrive(world, window.found.pages, window.lab.made)
    t.settle()
    assert not window.pair.linked and not window.pair.switch.isEnabled() and not window.pair.switch.isChecked()
    assert whole(window.anchor) == pytest.approx(0.94, abs=0.02) and drawn_bar(window.anchor)
    window.prev_btn.click()                                 # and back: the reader never turned it off
    t.arrive(world, window.found.pages, window.lab.made)
    t.settle()
    assert at_one_scale(window) and window.pair.switch.isChecked()


def test_a_result_with_no_image_leaves_the_fragment_to_itself(compare):
    window = compare(t.SCRAP, t.OTHER)
    window.nxt_btn.click()
    window.found.pages._reader.text_ready.emit({"text": "", "total_pages": 1})
    window.found.pages._reader.images_ready.emit({"images": []})
    t.send(window.found.pages, None)
    t.settle()
    assert not window.pair.linked and not window.pair.bar.isVisible() and not window.pair.switch.isEnabled()
    assert drawn_bar(window.anchor) and window.pair._asks[1].isHidden()


@pytest.mark.parametrize("what", ["never measured", "not that photograph"])
def test_where_the_scale_is_not_known_the_image_says_so(compare, world, what):
    window = compare(t.BARE if what == "never measured" else t.SCRAP, images=False)
    t.arrive(world, window.anchor.pages, window.lab.made)
    # the photograph of the scrap is wide: this image is not it
    t.arrive(world, window.found.pages, window.lab.made, t.picture((900, 900), t.SCRAP_LINES) if what != "never measured" else None)
    t.settle(80)
    pair = window.pair
    assert not pair.switch.isEnabled() and not pair.switch.isChecked() and not pair.linked
    assert each_whole(window)
    said, view = pair.unknown[1], window.found.pages.scroll_area
    assert said.isVisible() and said.words.text() == UNKNOWN and pair.unknown[0].isHidden()
    assert said.x() < 20 and view.height() - said.geometry().bottom() < 20, 'said in the corner where the bar would be'
    ask, own = pair._asks[1], pair._asks[0]
    assert ask.isVisible() and ask.text() == "Set the scale by hand" == ask.accessibleName() and own.isHidden()
    foot = ask.mapTo(window, QPoint(0, 0))
    view = window.found.pages.scroll_area
    assert foot.y() >= view.mapTo(window, QPoint(0, view.height())).y(), 'under the image, never over it'


def test_what_is_said_on_the_images_can_be_closed(compare, world):
    """The scale's for as long as the program runs, the lines' until their switch is turned again."""
    window = compare(t.BARE, t.SCRAP, t.BARE)
    guides, size = window.pair.guides, window.size()
    scale, lines = window.pair.unknown[1], guides.unknown[1]
    QTest.mouseClick(guides.controls[0], Qt.MouseButton.LeftButton)
    t.settle(80)
    assert scale.isVisible() and lines.isVisible()
    assert lines.geometry().center().x() == pytest.approx(window.found.pages.scroll_area.width() / 2, abs=8) and lines.y() < 20
    scale.words.setText(f"{UNKNOWN} {UNKNOWN}")               # wider than the view in every font ...
    window.resize(720, size.height())                       # ... which is narrower now: on two rows, and inside
    t.settle(80)
    assert scale.geometry().right() <= window.found.pages.scroll_area.width() and scale.words.wordWrap()
    assert scale.words.height() >= scale.words.heightForWidth(scale.words.width())
    for one in (scale, lines):
        assert one.close_button.accessibleName() == "Close"
        QTest.mouseClick(one.close_button, Qt.MouseButton.LeftButton)
        assert one.isHidden()
    assert window.pair._asks[1].isVisible(), 'the button under the image stays'
    for n in range(2):
        window.nxt_btn.click()
        t.arrive(world, window.found.pages, window.lab.made)
        t.settle(80)
        assert scale.isHidden() and lines.isHidden(), n
    for _ in range(2):
        QTest.mouseClick(guides.controls[0], Qt.MouseButton.LeftButton)
        t.settle()
    assert lines.isVisible() and scale.isHidden()


def test_the_scale_set_by_hand_brings_them_together(compare, world):
    window = compare(t.BARE)
    pair, side = window.pair, t.host(window.found.pages)
    pair.on = False                                         # turned off before: what the reader does now asks for it
    pair._asks[1].setFocus()
    QTest.keyClick(pair._asks[1], Qt.Key.Key_Space)
    assert side.measure.on and side.measure.marking and pair._asks[1].isHidden()
    _drag(side, (0.1, 0.9), (0.6, 0.9))
    QTest.keyClicks(side.measure.row.typed, "10")
    QTest.keyClick(side.measure.row.typed, Qt.Key.Key_Return)
    t.settle()
    assert side.scale.mm == pytest.approx(200, rel=0.01) and side.scale.by == "hand"
    assert not side.measure.on and not side.measure.row.isVisible(), 'its work is done'
    assert at_one_scale(window) and pair.switch.isChecked() and pair.credit.full_text == "Scale: set by hand"


@pytest.mark.parametrize("how", ["cancel", "escape", "another image"])
def test_the_tool_asked_for_the_scale_goes_when_it_is_not_set(compare, world, how):
    window = compare(t.BARE, t.SCRAP)
    side = t.host(window.found.pages)
    window.pair._asks[1].click()
    if how == "cancel":
        next(b for b in side.measure.row.findChildren(QAbstractButton) if b.text() == "Cancel").click()
    elif how == "escape":
        QTest.keyClick(side.measure.row.typed, Qt.Key.Key_Escape)
        assert window.isVisible()
    else:
        window.nxt_btn.click()
    assert not side.measure.on
    if how != "another image":
        assert window.pair._asks[1].isVisible()
        side.measure.button.click()                         # turned on by the reader it stays after a marking
        side.measure.row.mark.click()
        side.measure.leave_marking()
        assert side.measure.on


def test_the_switch_of_the_lines_is_marked_as_new(compare, monkeypatch):
    monkeypatch.setattr(new_controls, "_marked", {"btn_compare_lines"})
    monkeypatch.setattr(new_controls, "save_app_config", lambda _kept: None)
    window = compare()
    assert new_controls.dot_of(window.btn_compare_lines) is not None and window.btn_compare_lines.text() == "Extend the lines"
    QTest.mouseClick(window.btn_compare_lines, Qt.MouseButton.LeftButton)
    assert "btn_compare_lines" not in new_controls._marked


def test_a_tools_row_changes_nothing_of_the_two(compare):
    window = compare()

    def settle_layout():
        # Resizing queues the scale adjustment for the next event loop turn.
        # A slow paint can consume the whole wait before that turn runs.
        t.settle()
        for _ in range(10):
            QApplication.processEvents()
            if not window.pair._soon.isActive():
                return
        assert not window.pair._soon.isActive()

    settle_layout()
    seen = per_mm(window.anchor), per_mm(window.found), middle(window.anchor), middle(window.found)
    for side in (window.anchor, window.found):
        measure = t.host(side.pages).measure
        measure.button.click()
        settle_layout()
        assert measure.row.isVisible()
        assert (per_mm(window.anchor), per_mm(window.found)) == pytest.approx(seen[:2])
        assert middle(window.anchor) == pytest.approx(seen[2], abs=0.02) and middle(window.found) == pytest.approx(seen[3], abs=0.02)
        measure.button.click()
        settle_layout()


@pytest.mark.parametrize("size", [(1280, 720), (960, 700)])
def test_everything_is_in_sight_and_off_the_images(compare, size):
    window = compare(t.SCRAP, t.BARE, size=size)
    pair, inside = window.pair, QRect(QPoint(0, 0), window.size())
    images = [QRect(side.pages.scroll_area.mapTo(window, QPoint(0, 0)), side.pages.scroll_area.size()) for side in (window.anchor, window.found)]
    assert all(image.height() >= 200 for image in images)

    def there(widget):
        box = QRect(widget.mapTo(window, QPoint(0, 0)), widget.size())
        assert widget.isVisible() and inside.contains(box) and widget.width() >= widget.minimumSizeHint().width()
        assert not any(box.intersects(image) for image in images)
        return box
    boxes = [there(widget) for widget in (pair.switch, *pair.guides.controls, pair.credit, pair.bar)]
    assert not any(a.intersects(b) for n, a in enumerate(boxes) for b in boxes[n + 1:])
    for control in (pair.switch, *pair.guides.controls):
        assert control.toolTip() and control.focusPolicy() & Qt.FocusPolicy.TabFocus
    window.nxt_btn.click()
    assert pair.switch.mapTo(window, QPoint(0, 0)) == boxes[0].topLeft()


def test_the_switches_come_after_the_questions_by_keyboard(compare):
    window = compare()
    at = window.puzzle.nextInFocusChain()
    seen = []
    while at is not window.puzzle and len(seen) < 60:
        if isinstance(at, QAbstractButton) and at.isVisible():
            seen.append(at)
        at = at.nextInFocusChain()
    assert seen[1:3] == [window.pair.switch, *window.pair.guides.controls]


def test_switched_off_there_is_nothing_of_it(monkeypatch, compare, world):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    window = compare()
    view = window.found.pages.scroll_area
    assert window.pair is None and not world.sized and not world.asked
    assert view.zoom_range == (0.1, 5.0) and view.keeps_in_sight is None
    before = window.anchor.pages.scroll_area.transform().m11()
    view.zoom_in()
    assert window.anchor.pages.scroll_area.transform().m11() == before
    assert view.sceneRect() == view._pixmap_item.sceneBoundingRect()


def test_what_comes_after_it_closed_is_dropped(compare, world):
    window = compare(t.SCRAP, images=False)
    t.arrive(world, window.anchor.pages, window.lab.made)
    pair, readers = window.pair, [side.pages.image_scale.reader for side in (window.anchor, window.found)]
    window.close()
    t.settle()
    assert all(reader._pool is None for reader in readers if not sip.isdeleted(reader))
    pair.heard()                                            # a signal that was on its way
