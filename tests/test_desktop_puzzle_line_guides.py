# -*- coding: utf-8 -*-
"""The desktop Fragment Puzzle's "Extend the lines" (``desktop/puzzle_line_guides.py``): the real window, drawn hidden,
and what is painted on it read back from its pixels; and the exported picture, bar and lines."""
from __future__ import annotations

import io

import pytest

pytest.importorskip("PyQt6")

import puzzle_window_harness as pwh  # noqa: E402
from PIL import Image  # noqa: E402
from PyQt6.QtCore import QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QColor, QImage, QPainter, QTransform  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QGraphicsView  # noqa: E402
from test_desktop_puzzle_true_size import add, at_view, drag, env, folios, fragment, open_saved, wait  # noqa: E402, F401

import desktop.puzzle_line_guides as line_guides  # noqa: E402
from desktop import new_controls  # noqa: E402
from shared.line_measure import Block, Line, Page  # noqa: E402
from shared.puzzle_model import PuzzleDocument  # noqa: E402
from shared.word_positions_service import PageLines  # noqa: E402

pytestmark = pytest.mark.gui

LINES = {"990001": (0.75, (0.2, 0.3, 0.4)), "990002": (1.25, (0.3, 0.6, 0.9))}      # how high its picture is; its lines


class Places:
    """Stands for the word places: straight lines from 0.2 to 0.8 of the width."""

    def __init__(self):
        self.asked = []

    def lines(self, sys_id, volume, page):
        self.asked.append((sys_id, volume, page))
        if sys_id not in LINES:
            return []
        high, downs = LINES[sys_id]
        lines = tuple(Line(((0.2, y), (0.4, y), (0.6, y), (0.8, y)), 0.04, 0.6, 0, n + 1) for n, y in enumerate(downs))
        return [PageLines("nli", 1 / high, Page(lines, (Block(len(lines), 0.1, 0.6, 0.4),)))]


@pytest.fixture()
def asked():
    return []


@pytest.fixture()
def places(monkeypatch):
    service = Places()
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.setattr(line_guides, "file_is_here", lambda: True)
    monkeypatch.setattr(line_guides, "get_word_positions_service", lambda: service)
    monkeypatch.setattr(pwh.Host, "searcher", type("S", (), {"page_count": staticmethod(lambda sys_id: 2)})(), raising=False)
    return service


@pytest.fixture()
def lines(places, env):  # noqa: F811
    return env


def seen(env, item, x, y):  # noqa: F811
    """The colour painted at a point given in shares of a fragment's width."""
    wide = item.whole_pixmap().width()
    at = at_view(env, item.mapToScene(QPointF(x * wide, y * wide)))
    shot = env.win.canvas_view.viewport().grab().toImage()
    near = [shot.pixelColor(at.x(), at.y() + dy) for dy in (-1, 0, 1)]
    return max(near, key=lambda c: c.saturation())


def is_ink(tone):
    return tone.saturation() > 120


def png(image):
    from PyQt6.QtCore import QBuffer, QByteArray, QIODevice
    data = QByteArray()
    buffer = QBuffer(data)
    buffer.open(QIODevice.OpenModeFlag.WriteOnly)
    image.save(buffer, "PNG")
    return bytes(data)


def turn(env, on=True):  # noqa: F811
    switch = env.win.line_guides.switch
    if switch.isChecked() != on:
        QTest.mouseClick(switch, Qt.MouseButton.LeftButton)
    wait(env)


def test_off_when_the_window_opens_and_nothing_is_asked(lines, places):
    first = add(lines, "990001")
    guides = lines.win.line_guides
    assert not guides.switch.isChecked() and guides.switch.isVisible() and guides.switch.toolTip()
    assert not guides.note.isVisible() and not guides.draw_button.isVisible()
    assert places.asked == [] and not is_ink(seen(lines, first, 1.2, 0.2))


def test_on_each_line_goes_on_past_the_fragments_two_sides(lines, places):
    first, second = add(lines, "990001"), add(lines, "990002")
    turn(lines)
    assert places.asked == [("990001", None, 1), ("990002", None, 1)]
    for x in (-0.05, 1.05):
        assert is_ink(seen(lines, first, x, 0.2)) and not is_ink(seen(lines, first, x, 0.25))
    ink = seen(lines, first, -0.05, 0.3), seen(lines, second, 1.05, 0.6)
    assert abs(ink[0].hue() - ink[1].hue()) > 60                             # each fragment's own colour
    faint = seen(lines, first, 0.5, 0.2)
    assert 0 < faint.saturation() < ink[0].saturation()
    turn(lines, False)
    assert not is_ink(seen(lines, first, 1.05, 0.2))
    assert lines.win.canvas_view.viewportUpdateMode() == QGraphicsView.ViewportUpdateMode.MinimalViewportUpdate


def test_they_move_turn_and_flip_with_the_fragment(lines):
    first = add(lines, "990001")
    turn(lines)
    first.setRotation(35)
    first.setPos(first.pos() + QPointF(120, 60))
    first.flip_vertical()
    lines.win._fit_all_fragments()
    wait(lines)
    assert is_ink(seen(lines, first, 1.06, 0.3)) and not is_ink(seen(lines, first, 1.06, 0.25))


def test_a_crop_moves_where_they_leave_the_fragment(lines):
    first = add(lines, "990001")
    turn(lines)
    lines.select_only(first)
    lines.win._crop_edge("left", 120)
    wait(lines)
    shapes = lines.win.line_guides._drawn[first]
    starts = sorted({round(at.x()) for at, _ in shapes.ends})
    assert starts[0] in (0, 1, 2) and starts[-1] in (277, 278, 279, 280)


def test_the_transparent_border_is_not_the_fragment(lines):
    win = lines.win
    win._start_meta_resolve("990001", "T-S 1")
    pwh.FakeMetaLoader.made[-1].meta_ready.emit("990001", "T-S 1", folios("990001"))
    image = QImage(400, 300, QImage.Format.Format_ARGB32)
    image.fill(Qt.GlobalColor.transparent)
    painter = QPainter(image)
    painter.fillRect(60, 0, 300, 300, QColor("gray"))
    painter.end()
    pwh.take_started()[-1].deliver(png(image))
    wait(lines)
    turn(lines)
    first = win._fragment_items[("990001", "1r")]
    starts = sorted({round(at.x()) for at, _ in win.line_guides._drawn[first].ends})
    assert starts == [pytest.approx(60, abs=3), pytest.approx(360, abs=3)]


@pytest.mark.parametrize("ground", ["#d8d0c0", "transparent"])
@pytest.mark.parametrize("over", [False, True])
def test_a_librarys_photograph_that_is_upside_down_has_its_lines_turned_with_it(lines, ground, over):
    """Its proportions do not show it; its writing does."""
    image = QImage(400, 300, QImage.Format.Format_ARGB32)
    image.fill(QColor(ground))
    painter = QPainter(image)
    painter.fillRect(20, 10, 360, 280, QColor("#d8d0c0"))
    for y in LINES["990001"][1]:
        for x in range(80, 320, 16):
            painter.fillRect(x, round(y * 400) - 6, 9, 12, QColor("#40342a"))
    painter.end()
    lines.win._start_meta_resolve("990001", "T-S 1")
    pwh.FakeMetaLoader.made[-1].meta_ready.emit("990001", "T-S 1", folios("990001"))
    wait(lines)
    pwh.take_started()[-1].deliver(png(image.transformed(QTransform().rotate(180)) if over else image))
    wait(lines)
    turn(lines)
    first, high = lines.item("990001"), 0.75
    for y in LINES["990001"][1]:
        here, other = (high - y, y) if over else (y, high - y)
        for x in (-0.05, 1.05):
            assert is_ink(seen(lines, first, x, here)) and not is_ink(seen(lines, first, x, other))
    assert not lines.win.line_guides.draw_button.isVisible()


def test_one_that_comes_after_its_list_failed_is_not_waited_for(lines):
    """A saved puzzle: the manuscript's list of images fails first, and then the image comes. The reader may draw."""
    doc_id = lines.svc.save_document(PuzzleDocument(title="saved", fragments=[fragment("990001")]))
    lines.win._load_document(doc_id)
    loader = pwh.FakeMetaLoader.made[-1]
    loader.meta_failed.emit("990001", "offline")
    pwh.take_started()[-1].deliver(pwh.png_bytes(400, 300))
    turn(lines)
    guides = lines.win.line_guides
    assert guides.draw_button.isVisible() and guides.note.text().endswith(": 1")
    lines.win._load_document(doc_id)                        # opened again, and now the list comes
    pwh.FakeMetaLoader.made[-1].meta_ready.emit("990001", "", folios("990001"))
    pwh.take_started()[-1].deliver(pwh.png_bytes(400, 300))
    turn(lines, False)
    turn(lines)
    assert is_ink(seen(lines, lines.item("990001"), 1.05, 0.2)) and not guides.draw_button.isVisible()


def test_nothing_of_them_is_in_the_scene_or_saved(lines):
    doc_id = open_saved(lines, [fragment("990001", x=10.0, y=20.0)], True)
    lines.settle()
    before, count = lines.stored_doc(doc_id).to_json(), len(lines.win.canvas_view.scene.items())
    writes = []
    save = lines.svc.save_document
    lines.svc.save_document = lambda *a, **k: (writes.append(1), save(*a, **k))[1]
    turn(lines)
    lines.settle()
    assert is_ink(seen(lines, lines.item("990001"), 1.1, 0.2))
    assert writes == [] and len(lines.win.canvas_view.scene.items()) == count
    assert lines.stored_doc(doc_id).to_json() == before


# ---- where they are not known ----

def test_how_many_are_not_known_is_said_and_one_is_drawn_by_hand(lines):
    first, bare = add(lines, "990001"), add(lines, "990003")
    turn(lines)
    guides = lines.win.line_guides
    assert guides.note.text() == "Fragments whose lines are not known: 1" and guides.note.isVisible()
    assert guides.draw_button.isVisible() and guides.draw_button.text() == "Draw a line"
    QTest.mouseClick(guides.draw_button, Qt.MouseButton.LeftButton)
    assert guides.note.text() == "Drag along a line of writing." and guides.draw_button.text() == "Cancel"
    place = bare.pos()

    def at(item, x, y):
        return at_view(lines, item.mapToScene(QPointF(x * 400, y * 400)))
    drag(lines, at(first, 0.3, 0.3), at(first, 0.7, 0.3))                # its lines are known: nothing is drawn
    assert guides._pen and guides._own == {}
    drag(lines, at(bare, 0.5, 0.4), at(bare, 0.53, 0.4))                 # too short: once more
    assert guides._pen
    drag(lines, at(bare, 0.7, 0.45), at(bare, 0.3, 0.4))
    wait(lines)
    assert not guides._pen and bare.pos() == place and first.scale() == 1.0
    assert is_ink(seen(lines, bare, 1.1, 0.5)) and is_ink(seen(lines, bare, -0.1, 0.35))
    assert not guides.note.isVisible() and guides.draw_button.isVisible()       # it may be drawn again
    turn(lines, False)
    turn(lines)
    assert is_ink(seen(lines, bare, 1.1, 0.5))


def test_escape_puts_the_pen_down_and_leaves_the_window_open(lines):
    add(lines, "990003")
    turn(lines)
    guides = lines.win.line_guides
    guides.draw_button.click()
    assert lines.win.canvas_view.viewport().cursor().shape() == Qt.CursorShape.CrossCursor
    QTest.keyClick(guides.draw_button, Qt.Key.Key_Escape)
    wait(lines)
    assert lines.win.isVisible() and not guides._pen and guides.draw_button.text() == "Draw a line"
    assert lines.win.canvas_view.viewport().cursor().shape() != Qt.CursorShape.CrossCursor


def test_what_failed_is_asked_again_when_the_switch_is_turned(lines, places, monkeypatch):
    add(lines, "990001")
    working = places.lines
    monkeypatch.setattr(places, "lines", lambda *a: 1 / 0)
    turn(lines)
    assert lines.win.line_guides.note.text().endswith(": 1")
    monkeypatch.setattr(places, "lines", working)
    turn(lines, False)
    turn(lines)
    assert is_ink(seen(lines, lines.item("990001"), 1.1, 0.2))


def test_closed_and_opened_again_it_is_off(lines):
    first = add(lines, "990001")
    turn(lines)
    lines.win.close()
    lines.win.show()
    wait(lines)
    assert not lines.win.line_guides.switch.isChecked() and not is_ink(seen(lines, first, 1.1, 0.2))


@pytest.mark.parametrize("off", ["IMAGE_SCALE_ENABLED", "WORD_POSITIONS_ENABLED", "the file"])
def test_without_either_switch_or_the_file_there_is_none(places, tmp_path, monkeypatch, off):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    if off == "the file":
        monkeypatch.setattr(line_guides, "file_is_here", lambda: False)
    else:
        monkeypatch.setenv(off, "0")
    one = pwh.PuzzleEnv.create(tmp_path, monkeypatch)
    try:
        assert one.win.line_guides is None and one.win.canvas_view.guides is None
    finally:
        one.close()


# ---- the exported picture ----

class Images:
    """Stands for the image service: the fragments' pictures, as they are on the canvas."""
    missing = ""

    @staticmethod
    def resolve_fragment_image(fl_id, **_):
        if Images.missing and fl_id.startswith(Images.missing):
            return None
        high = 1000 if fl_id.startswith("990002") else 600
        out = io.BytesIO()
        Image.new("RGBA", (800, high), (150, 150, 150, 255)).save(out, "PNG")
        return out.getvalue()


def exported(env, tmp_path, monkeypatch):  # noqa: F811
    path = tmp_path / "out.png"
    import shared.puzzle_image_service as images
    monkeypatch.setattr(images, "get_puzzle_image_service", lambda: Images)
    env.static_answers = {"Export PNG": ("Draft (1000 px)", True), "Export Composite Image": (str(path), "")}
    env.host._get_default_save_folder = lambda: str(tmp_path / "Results")
    env.win._on_export_png()
    env.win._export_thread.wait(10000)
    pwh.pump(20)
    return Image.open(path).convert("RGB")


def coloured(picture, x):
    """The rows of a picture where a column has the colour of a line."""
    rows = []
    for y in range(picture.height):
        r, g, b = picture.getpixel((x, y))
        if max(r, g, b) - min(r, g, b) > 90:
            rows.append(y)
    return rows


def test_an_exported_picture_has_the_bar_and_the_lines_only_while_they_are_on(lines, tmp_path, monkeypatch):
    first, second = add(lines, "990001", wide=800), add(lines, "990002", wide=800)
    second.setPos(first.pos().x() + 1000, 50)
    turn(lines)
    picture = exported(lines, tmp_path, monkeypatch)
    # 1000 pixels to 800 of the canvas, no margin left round them, and between the two are 200 of the canvas
    gap = round(900 * 1.25)
    rows = coloured(picture, gap)
    wanted = [200, 300, 400, 600, 900]
    assert all(any(abs(row - one) <= 2 for row in rows) for one in wanted)
    assert all(any(abs(row - one) <= 2 for one in wanted) for row in rows)
    turn(lines, False)
    plain = exported(lines, tmp_path, monkeypatch)
    assert plain.size == picture.size and coloured(plain, gap) == []

    # the bar: 4 canvas pixels to a millimetre, 5 to one in the file; 0.4 of its width is over 100 mm
    dark = [y for y in range(1300, plain.height) if plain.getpixel((300, y)) == (48, 48, 48)]
    assert dark, "no bar under the picture"
    row = [x for x in range(plain.width) if plain.getpixel((x, dark[0])) == (48, 48, 48)]
    assert row[-1] - row[0] + 1 == pytest.approx(500, abs=1)


def test_the_lines_of_a_fragment_that_is_not_in_the_picture_are_not_either(lines, tmp_path, monkeypatch):
    first, second = add(lines, "990001", wide=800), add(lines, "990002", wide=800)
    second.setPos(first.pos().x() + 1000, 50)
    turn(lines)
    monkeypatch.setattr(Images, "missing", "990001")
    picture = exported(lines, tmp_path, monkeypatch)
    assert picture.width < 1100                             # the second alone
    rows = sorted({round(row / 25) * 25 for row in coloured(picture, 4)})
    assert rows == [300, 600, 900]                          # its own lines, not the first's at 200 and 400


@pytest.fixture()
def both_new(monkeypatch):
    monkeypatch.setattr(new_controls, "_marked", {"btn_same_scale", "btn_extend_lines"})


def test_while_they_are_new_both_switches_have_the_dot(both_new, lines):
    win = lines.win
    assert [new_controls.dot_of(button) is not None for button in (win.btn_same_scale, win.btn_extend_lines)] == [True, True]
    assert win.btn_extend_lines is win.line_guides.switch
