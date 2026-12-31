# -*- coding: utf-8 -*-
""""Measure it on the image" in the desktop's Joins Lab (desktop/measure_spacing.py): the real lab, drawn hidden, a
drag across the lines of its fragment and the number of gaps typed. What the lab makes of the number:
test_desktop_joins_measures.py."""
from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import QPoint, QRect, Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QAbstractButton, QApplication, QGraphicsView  # noqa: E402

import joins_compare_images as t  # noqa: E402
from tests.test_desktop_image_scale_qt import _drag, _press  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

COUNT = "Drag straight down across ten lines or fewer, and type the number of gaps between them."
MARK = "Drag along a known length on the ruler in the photograph, and type that length."
OWN_NOT = "Line spacing was not measured on your fragment."
TOP, FOOT = (0.4, 0.2), (0.4, 0.6)          # of the leaf's lines the first and the ninth: 96 mm, 8 gaps


@pytest.fixture
def world(monkeypatch):
    out = t.make_world(monkeypatch)
    monkeypatch.setattr("shared.lab_measures._lines_and_photos", lambda: None)
    empty = SimpleNamespace(get_line_pages_batch=lambda ids: {s: [] for s in ids}, get_measurement_summaries_batch=lambda _ids: {},
                            get_domains_for_sys_ids=lambda _ids: {}, get_domain_hierarchy=dict)
    monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda *_a, **_k: empty)
    return out


@pytest.fixture
def lab(monkeypatch, world):
    from desktop.joins_workers import EnrichWorker
    out = t.lab_with(monkeypatch, t.SCRAP, t.OTHER)

    def read_now(*args, **kwargs):
        worker = EnrichWorker(*args, **kwargs)
        worker.start = worker.run               # on this thread
        return worker
    monkeypatch.setattr("desktop.joins_pane.EnrichWorker", read_now)
    out.resize(1280, 720)
    out.show()
    t.arrive(world, out._panel.pages, out.made)
    out.pane._start_enrich()
    t.settle(80)
    yield out
    out.close()


def tool_of(lab):
    from desktop.measure_spacing import MeasureSpacing
    side = t.host(lab._panel.pages)
    [side.tool] = [tool for tool in side.scale.tools if isinstance(tool, MeasureSpacing)]
    return side


def ask(lab):
    """The button over the results is pressed."""
    note = lab.pane.view.measured
    assert not note.measure.isHidden(), note.said()
    QTest.mouseClick(note.measure, Qt.MouseButton.LeftButton)
    t.settle()
    return tool_of(lab)


def labels(side):
    row = side.tool.row
    return [part.text() for part in (row.result, row.hint, row.more) if not part.isHidden() and part.text()]


def test_the_distance_between_the_lines_is_measured_and_the_lab_has_it(lab):
    from desktop.joins_fragment_panel import IMAGE, KNOWN
    assert lab.pane.view.measured.said() == [OWN_NOT]
    lab._panel.show_tab(KNOWN)
    side = ask(lab)
    assert lab._panel.stack.currentIndex() == IMAGE and side.view.tool is side.tool
    row, tool = side.tool.row, side.tool
    assert row.isVisible() and labels(side) == [COUNT] and tool.counting.isVisible() and not row.length.isVisible()
    assert not tool.ok.isEnabled() and not row.mark.isVisible() and not row.second.isVisible()
    _drag(side, TOP, FOOT)
    assert tool.gaps.hasFocus() or QApplication.focusWidget() is None       # the number is typed at once
    assert not tool.ok.isEnabled() and labels(side) == [COUNT]
    QTest.keyClicks(tool.gaps, "8")
    assert labels(side)[0] == "12.0 mm" and tool.ok.isEnabled()
    _drag(side, FOOT, (0.4, 0.55))                          # an end moved: seven gaps now, and the number typed is 8
    assert labels(side)[0] == "10.5 mm"
    tool.gaps.clear()
    QTest.keyClicks(tool.gaps, "7")
    assert labels(side)[0] == "12.0 mm"
    QTest.keyClick(tool.gaps, Qt.Key.Key_Return)
    assert lab.isVisible() and not tool.on and not row.isVisible()
    assert side.view.dragMode() == QGraphicsView.DragMode.ScrollHandDrag
    said = lab.pane.view.measured
    assert said.said() == ["Your fragment's line spacing: 12.0 mm, measured by you."] and said.measure.text() == "Measure again"
    assert lab.pane.measures.by_hand == pytest.approx(12.0, abs=0.1)


def test_measured_again_it_begins_anew(lab):
    side = ask(lab)
    _drag(side, TOP, FOOT)
    QTest.keyClicks(side.tool.gaps, "8")
    side.tool.ok.click()
    side = ask(lab)
    assert side.tool.on and side.tool.line is None and side.tool.gaps.text() == "" and labels(side) == [COUNT]
    _drag(side, TOP, (0.4, 0.3))
    QTest.keyClicks(side.tool.gaps, "3")
    side.tool.ok.click()
    assert lab.pane.measures.by_hand == pytest.approx(8.0, abs=0.1)


@pytest.mark.parametrize("typed, line, ok", [("8", True, True), ("1", True, False), ("0", True, False), ("8", False, False),
                                             ("99", True, False), ("2", True, False)])
def test_what_cannot_be_a_line_spacing_is_not_taken(lab, typed, line, ok):
    """One gap alone may be a third off; and 1 to 40 mm is what a line spacing can be."""
    side = ask(lab)
    if line:
        _drag(side, TOP, FOOT)
    QTest.keyClicks(side.tool.gaps, typed)
    assert side.tool.ok.isEnabled() is ok and bool(side.tool.outcome()) is ok
    QTest.keyClick(side.tool.gaps, Qt.Key.Key_Return)
    assert (lab.pane.measures.by_hand is not None) is ok and side.tool.on is not ok


@pytest.mark.parametrize("how", ["escape", "cancel", "close", "the ruler"])
def test_it_is_left(lab, how):
    side = ask(lab)
    _drag(side, TOP, FOOT)
    if how == "escape":
        QTest.keyClick(side.tool.gaps, Qt.Key.Key_Escape)
    elif how == "the ruler":
        side.measure.button.click()
        assert side.measure.on
    else:
        next(b for b in side.tool.row.findChildren(QAbstractButton)
             if b.isVisible() and (b.text() == "Cancel" if how == "cancel" else b.accessibleName() == "Close")).click()
    assert lab.isVisible() and not side.tool.on and not side.tool.row.isVisible() and lab.pane.measures.by_hand is None


def test_where_the_scale_is_not_known_the_ruler_comes_first(world, lab):
    world.sizes.clear()
    pages = lab._panel.pages
    pages.image_scale.reader._read.clear()
    pages.image_scale.look()
    t.settle()
    side = ask(lab)
    tool, row = side.tool, side.tool.row
    assert side.scale.mm == 0 and tool.marking and labels(side) == [MARK]
    assert row.length.isVisible() and not tool.counting.isVisible()
    _drag(side, (0.1, 0.9), (0.6, 0.9))
    QTest.keyClicks(row.typed, "10")
    QTest.keyClick(row.typed, Qt.Key.Key_Return)
    t.settle()
    assert side.scale.mm == pytest.approx(200, rel=0.01)
    assert tool.on and tool.line is None and labels(side) == [COUNT] and tool.counting.isVisible() and not row.length.isVisible()
    _drag(side, TOP, FOOT)
    QTest.keyClicks(tool.gaps, "8")
    tool.ok.click()
    assert lab.pane.measures.by_hand == pytest.approx(10.0, abs=0.1)


def test_leaving_the_ruler_leaves_the_tool(world, lab):
    world.sizes.clear()
    lab._panel.pages.image_scale.reader._read.clear()
    lab._panel.pages.image_scale.look()
    t.settle()
    side = ask(lab)
    QTest.keyClick(side.tool.row.typed, Qt.Key.Key_Escape)
    assert not side.tool.on and lab.isVisible()


def test_another_page_begins_anew(world, lab):
    side = ask(lab)
    _drag(side, TOP, FOOT)
    QTest.keyClicks(side.tool.gaps, "8")
    pages = lab._panel.pages
    pages.next.click()
    t.arrive(world, pages, lab.made)
    t.settle()
    assert side.tool.on and side.tool.line is None and side.tool.gaps.text() == "" and not side.tool.ok.isEnabled()
    side.tool.send()
    assert lab.pane.measures.by_hand is None


def test_the_row_is_whole_and_the_image_keeps_its_size(lab):
    side = t.host(lab._panel.pages)
    before = side.scale.pixels()
    side = ask(lab)
    row, view = side.tool.row, side.view
    box = QRect(row.mapTo(lab, QPoint(0, 0)), row.size())
    assert side.scale.pixels() == pytest.approx(before)
    assert not box.intersects(QRect(view.mapTo(lab, QPoint(0, 0)), view.size())) and QRect(QPoint(0, 0), lab.size()).contains(box)
    for part in (row.hint, side.tool.gaps, side.tool.ok):
        there = QRect(part.mapTo(row, QPoint(0, 0)), part.size())
        assert part.isVisible() and row.rect().contains(there), part
    assert row.hint.height() >= row.hint.heightForWidth(row.hint.width())
    assert row.hint.mapTo(row, QPoint(0, row.hint.height())).y() <= side.tool.gaps.mapTo(row, QPoint(0, 0)).y(), "over them, not beside"
    _drag(side, TOP, FOOT)
    QTest.keyClicks(side.tool.gaps, "8")
    assert side.scale.pixels() == pytest.approx(before)
    side.tool.turn_off()
    t.settle()
    assert side.scale.pixels() == pytest.approx(before)


def test_a_press_on_a_line_measures_nothing_here(lab, world):
    side = ask(lab)
    _press(side, (0.4, 0.25))
    assert side.tool.line is None and side.tool.picked == -1 and not world.asked


def test_switched_off_there_is_no_tool(monkeypatch, world):
    from desktop.gap_tool import GapTool
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    lab = t.lab_with(monkeypatch, t.SCRAP)
    assert lab.measure_tool is None and [type(tool) for tool in lab._panel.pages.image_scale.tools] == [GapTool]
    lab.close()
