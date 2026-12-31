# -*- coding: utf-8 -*-
"""What fits in a gap, on the desktop (desktop/gap_tool.py), in the windows that have it: Browse, the Manuscript
Viewer and the Joins Lab's own fragment.

The real windows, drawn hidden, with the leaf of tests/test_gap_tool_browser.py: a block for every word of a page
whose letters' widths are known, with a hole in one line. The presses are sent to the image's own view.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import threading
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import QEvent, QPointF, QRectF, Qt
from PyQt6.QtGui import QColor, QImage, QKeySequence, QPainter, QPixmap, QShortcut
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QMainWindow, QPushButton

from joins_lab_desktop import english, stub_readers
from shared import gap_letters, gap_tool
from shared.genizah_translations import TRANSLATIONS
from shared.word_positions import Fit
from tests.test_desktop_image_scale_qt import _default_button, _drag, _press, _send, _shown_by
from tests.test_edit_mode_page_change_qt import answers, viewer as result_viewer  # noqa: F401  (fixtures)
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: F401
from tests.test_gap_letters import page as written

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID = "990000000010205171"
W, H = 2100, 1400
LINE, FIRST, LAST = 6, 3, 4                    # the hole: two words of the seventh line
READING, SAID = written([20] * 12, words=9, hide=(LINE, FIRST, LAST))
LOST = " ".join(SAID[LINE][FIRST:LAST + 1])
COUNT = len(LOST) + 2                          # with the spaces, and those beside the hole
NAME = "What fits in a gap"
MIDDLE = Qt.MouseButton.MiddleButton


def _leaf(*, turned=False, ground="#d6c4a0", wide=W, high=H):
    image = QImage(W, H, QImage.Format.Format_RGB32)
    image.fill(QColor("#d6c4a0"))
    pen = QPainter(image)
    (left, y), (right, _y) = _hole(1)
    pen.fillRect(QRectF(left + 6, y - 26, right - left - 12, 52), QColor(ground))
    for w in READING.words:
        (x0, y0), _, (x1, y1), _ = w.polygon
        pen.fillRect(QRectF(x0 + 3, y0 + 8, x1 - x0 - 6, y1 - y0 - 16), QColor(50, 40, 30))
    pen.end()
    if turned:
        image = image.mirrored(True, True)
    return QPixmap.fromImage(image.scaled(wide, high))


def _row(line):
    return sorted((w for w in READING.words if w.line == line), key=lambda w: w.start)


def _hole(wide=W):
    """The hole's two ends: the left end of the word before it, the right end of the one after. *wide* = 1: in pixels."""
    before, after = _row(LINE)[FIRST - 1].polygon, _row(LINE)[FIRST].polygon
    y = (before[0][1] + before[1][1]) / 2
    ends = [(before[0][0] / wide, y / wide), (after[3][0] / wide, y / wide)]
    return ends if wide != 1 else ends[::-1]


def _middle(word):
    (x0, y0), _, (x1, y1), _ = word.polygon
    return (x0 + x1) / 2 / W, (y0 + y1) / 2 / W


def _stretch(first, last):
    """From the right end of a word to the left end of another."""
    y = _middle(first)[1]
    return (first.polygon[3][0] / W, y), (last.polygon[0][0] / W, y)


class _Places:
    """The file of the words' places."""

    def __init__(self):
        self.asked, self.origin, self.provider, self.gate = [], "kraken", "nli", None

    def is_available(self):
        return True

    def _rows(self, origin):
        return [(self.provider, Fit.same_photo(W, H), replace(READING, origin=origin))] if self.origin == origin else []

    def readings(self, *page):
        self.asked.append(page)
        if self.gate is not None:
            self.gate.wait(5)
        return self._rows("kraken")

    def editions(self, *_page):
        return self._rows("fgp")


@pytest.fixture(autouse=True)
def world(monkeypatch, tmp_path):
    """The switches as each test wants them (at first this tool's own, and the words' places), and a folder of its own."""
    import genizah_core
    from desktop import gap_tool as desktop_tool, image_scale
    from shared import word_positions_service
    english(monkeypatch)
    out = SimpleNamespace(places=_Places(), folder=tmp_path, sized=[], settings={})
    monkeypatch.setattr(genizah_core, "load_app_config", lambda: dict(out.settings))
    monkeypatch.setattr(genizah_core, "save_app_config", out.settings.update)
    monkeypatch.setenv("GAP_TOOL_ENABLED", "1")
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    monkeypatch.setattr(word_positions_service, "_on_when_unset", False)
    monkeypatch.setattr(gap_tool, "get_word_positions_service", lambda: out.places)
    monkeypatch.setattr(gap_tool, "_editions", lambda _sid: [])
    monkeypatch.setattr(image_scale, "page_photo_size", lambda *a, **_k: out.sized.append(a))
    monkeypatch.setattr(image_scale, "get_volumes_for_sys_id", lambda _sid: [])
    monkeypatch.setattr(desktop_tool, "_keeping", None)
    monkeypatch.setattr(desktop_tool.Config, "INDEX_DIR", str(tmp_path))
    yield out
    if out.places.gate is not None:
        out.places.gate.set()
    if desktop_tool._keeping is not None:
        desktop_tool._keeping._soon.stop()                  # it would write into the next test's folder


# ---- the windows ----

def _tool(scale):
    from desktop.gap_tool import GapTool
    return next((tool for tool in scale.tools if isinstance(tool, GapTool)), None) if scale is not None else None


def _host(window, view, viewer):
    scale = viewer.image_scale
    return SimpleNamespace(window=window, view=view, viewer=viewer, scale=scale, tool=_tool(scale))


@pytest.fixture
def browse(monkeypatch):
    import genizah_app as app
    w = app.GenizahGUI.__new__(app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.current_browse_sid, w.current_browse_p, w.current_browse_volume_ie = SID, 2, None
    w.browse_highlight_data, w.browse_highlight_pattern = [], None
    w.setCentralWidget(w.create_browse_tab())
    w.resize(1300, 800)
    w.show()
    viewer = w.browse_viewer
    _shown_by(viewer, SID)
    viewer.scroll_area.set_image(_leaf())
    QTest.qWait(60)
    yield _host(w, viewer.scroll_area, viewer)
    w.browse_word_places.stop()
    w._pdf_render_worker.stop()
    viewer.stop_threads()
    w.close()


@pytest.fixture
def dialog(result_viewer):  # noqa: F811
    dlg = result_viewer
    dlg.load_page(offset=1)
    viewer = dlg.ms_viewer
    _shown_by(viewer, dlg.current_sys_id)
    dlg.resize(1300, 800)
    dlg.show()
    dlg.external_pane.show()
    viewer.scroll_area.set_image(_leaf())
    QTest.qWait(60)
    yield _host(dlg, viewer.scroll_area, viewer)
    dlg.hide()


@pytest.fixture
def lab(monkeypatch):
    """The Joins Lab's own fragment, in its real panel."""
    from desktop.joins_fragment_panel import FragmentPanel
    made = stub_readers(monkeypatch)
    panel = FragmentPanel(SimpleNamespace(searcher=None, meta_mgr=None), *[lambda *_a: None] * 4)
    panel.resize(520, 900)
    panel.show()
    pane = panel.pages
    pane.open(SID, 2)
    made["PageReader"][0].text_ready.emit({"text": "אבג", "total_pages": 3})
    made["PageReader"][0].images_ready.emit({"images": [{"url": f"https://iiif.nli.org.il/IIIFv21/FL{500 + n}"} for n in range(3)]})
    made["ImageLoaderThread"][0].url = "https://iiif.nli.org.il/IIIFv21/FL501/full/2000,/0/default.jpg"
    made["ImageLoaderThread"][0].image_loaded.emit(_leaf().toImage())
    QTest.qWait(60)
    yield _host(panel, pane.scroll_area, pane)
    pane.stop()
    panel.close()


@pytest.fixture(params=["browse", "dialog", "lab"])
def host(request):
    return request.getfixturevalue(request.param)


# ---- the reader ----

def _on(h):
    h.tool.button.click()
    QTest.qWait(40)
    for _ in range(100):                                    # a loaded computer reads it later
        if not h.tool.waiting:
            break
        QTest.qWait(30)
    assert h.tool.on and h.tool.button.isChecked() and h.tool.row.isVisible() and not h.tool.waiting


def _drag_hole(h):
    _drag(h, *_hole())
    return _range(h)


def _range(h):
    return [int(v) for v in re.findall(r"\d+", h.tool.row.result.text())]


def _hints(h):
    row = h.tool.row
    return " ".join(label.text() for label in (row.hint, row.more) if not label.isHidden())


def _copies(h):
    """The box of each copy on the screen."""
    from PyQt6.QtGui import QPolygonF
    return [QPolygonF([h.scale.to_view(corner) for corner in gap_tool.piece_now(piece)]).boundingRect() for piece in h.tool.laid.pieces]


def _seen(h):
    """The view as it is drawn, with what is over it; its pixels are the viewport's."""
    return h.view.grab(h.view.viewport().geometry()).toImage()


def _turn_page(h, page=3, picture=None):
    h.window.current_browse_p, h.viewer.current_idx = page, page - 1
    h.view.set_image(picture or _leaf())
    QTest.qWait(200)


# ---- where it is ----

@pytest.mark.parametrize("name", ["browse", "dialog", "lab"])
def test_switched_off_there_is_nothing(name, monkeypatch, request, world):
    monkeypatch.setenv("GAP_TOOL_ENABLED", "0")
    h = request.getfixturevalue(name)
    assert h.scale is None and h.tool is None and not world.places.asked and not world.sized
    assert NAME not in [button.accessibleName() for button in h.window.findChildren(QPushButton)]


def test_without_the_size_of_photographs_it_is_there_alone(host, world):
    """It needs no size: none is asked for, and there is no Measure, no bar and none in the fullscreen window."""
    from desktop.viewers import FullscreenImageWindow
    names = [button.accessibleName() for button in host.window.findChildren(QPushButton)]
    assert names.count(NAME) == 1 and "Measure" not in names and host.tool.button.isVisible()
    assert not world.places.asked                           # nothing is read before it is opened
    _on(host)
    low, high = _drag_hole(host)
    assert low <= COUNT <= high and not world.sized and host.scale.mm == 0 and world.places.asked[0][0]
    host.view.repaint()
    assert host.scale.over.bar is None
    window = FullscreenImageWindow(_leaf(), parent_viewer=host.viewer)
    window.show()
    QTest.qWait(40)
    from desktop.image_scale import ImageScale
    assert not window._scroll_area.findChildren(ImageScale)
    window.close()


def test_measure_and_this_turn_each_other_off(monkeypatch, request):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    for name in ("browse", "dialog", "lab"):
        h = request.getfixturevalue(name)
        measure = next(tool for tool in h.scale.tools if tool is not h.tool)
        _on(h)
        measure.button.click()
        QTest.qWait(60)
        assert measure.on and not h.tool.on and not h.tool.button.isChecked() and h.tool.row.isHidden() and measure.row.isVisible()
        h.tool.button.click()
        QTest.qWait(60)
        assert h.tool.on and not measure.on and not measure.button.isChecked() and measure.row.isHidden()
        h.tool.button.click()
        assert h.view.tool is None


def test_the_pages_compare_shows_have_it_not(monkeypatch):
    """It is the tool of the lab's own fragment, not of every page the lab shows."""
    from desktop.joins_page_pane import PagePane
    stub_readers(monkeypatch)
    pane = PagePane(SimpleNamespace(searcher=None, meta_mgr=None))
    assert _tool(pane.image_scale) is None
    assert NAME not in [button.accessibleName() for button in pane.findChildren(QPushButton)]
    pane.stop()


# ---- the letters of a gap ----

def test_the_letters_of_a_gap_and_the_words_that_fit_it(host):
    before = host.scale.pixels()
    _on(host)
    row = host.tool.row
    assert _hints(host).startswith("Drag across a gap") and "Press a word" in _hints(host)
    low, high = _drag_hole(host)
    assert low <= COUNT <= high and row.hint.isHidden()
    for text, said in ((LOST, "Yes, they fit"), ("אמר רבי יוחנן משום רבי שמעון בן יוחי", "Too long by about"), ("בן", "Too short: room for")):
        row.typed.setText(text)
        assert row.fit.text().startswith(said) and row.fit.isVisible()
    QTest.qWait(30)
    assert host.scale.pixels() == before                    # the image stayed as large as it was
    row.typed.clear()
    assert row.fit.isHidden()


def test_the_number_does_not_depend_on_zoom_rotation_or_the_way_of_the_drag(browse):
    _on(browse)
    first = _drag_hole(browse)
    for turn in (90, 90, 45):
        browse.view.rotate_view(turn)
        browse.view.zoom_in()
        browse.view.centerOn(browse.view._pixmap_item.mapToScene(QPointF(_hole()[0][0] * W, _hole()[0][1] * W)))
        QTest.qWait(20)
        browse.tool._set(gap=None)
        _drag(browse, *_hole()[::-1])
        assert _range(browse) == first


def test_an_end_is_moved_and_the_other_stays(browse):
    _on(browse)
    right, left = _hole()
    first = _drag_hole(browse)
    _drag(browse, left, (left[0] - 0.1, left[1]))
    a, b = browse.tool.laid.gap
    assert {round(a[0], 2), round(b[0], 2)} == {round(right[0], 2), round(left[0] - 0.1, 2)} and _range(browse)[1] > first[1]
    _drag(browse, (0.4, 0.2), (0.5, 0.2))                   # and far from both, a new one
    assert min(end[1] for end in browse.tool.laid.gap) == pytest.approx(0.2, abs=0.01)


def test_the_typed_words_are_as_wide_on_the_image_as_the_scribe_would_write_them(browse):
    from desktop.gap_tool import words_path
    _on(browse)
    _drag_hole(browse)
    bare = _seen(browse)
    browse.tool.row.typed.setText(LOST)
    drawn = _seen(browse)
    (right, y), (left, _) = ((p.x(), p.y()) for p in map(browse.scale.to_view, _hole()))
    ink = [x for x in range(int(left) - 20, int(right) + 20) for dy in range(-8, 9)
           if (one := drawn.pixelColor(x, int(y) + dy)) != bare.pixelColor(x, int(y) + dy) and one.blue() > one.red() + 60]
    assert max(ink) - min(ink) == pytest.approx(right - left, rel=0.2) and left - 4 < min(ink) and max(ink) < right + 4
    path, wide = words_path(LOST)
    assert path.boundingRect().right() <= 5 and path.boundingRect().width() == pytest.approx(wide, rel=0.1)


def test_the_answers_are_the_websites_in_hebrew_too(monkeypatch, request):
    english(monkeypatch, "he")
    h = request.getfixturevalue("browse")
    _on(h)
    assert h.tool.button.accessibleName() == TRANSLATIONS[NAME] == "מה נכנס בפער"
    _drag_hole(h)
    assert h.tool.row.result.text() == TRANSLATIONS["About {low} to {high} letters"].format(low=_range(h)[0], high=_range(h)[1])
    h.tool.row.typed.setText(LOST)
    assert h.tool.row.fit.text() == TRANSLATIONS["Yes, they fit"]
    said = [part.text() for part in h.tool.row.findChildren(QPushButton)] + [part.toolTip() for part in h.tool.row.findChildren(QPushButton)]
    assert not re.search("[A-Za-z]", " ".join(said).replace("Ctrl", "").replace("Delete", ""))


def test_every_text_of_it_is_the_websites(browse):
    from desktop import gap_tool as desktop_tool
    from web.components import gap_tool as web_tool
    from web.translations import using_language
    from html import unescape
    with using_language("en"):
        row = " ".join(unescape(re.sub(r"<[^>]*>", " ", web_tool.row_html("p", "r")) + web_tool.row_html("p", "r")).split())
    mine = {desktop_tool.DRAG, desktop_tool.BY_MARK, desktop_tool.PRESS, desktop_tool.FIRST, desktop_tool.CHECK}
    mine |= {part.accessibleName() or part.text() for part in browse.tool.row.findChildren(QPushButton)}
    assert [text for text in mine if text not in row and text.rstrip(".") not in row] == []
    assert mine | {desktop_tool.MOVE, desktop_tool.TITLE} <= set(TRANSLATIONS)


# ---- the number on the image ----

def _row_of(line, first, last):
    """The ends of a drag over some words of a line, from its right end."""
    row = _row(line)[first:last + 1]
    return (row[0].polygon[3][0] / W, _middle(row[0])[1]), (row[-1].polygon[0][0] / W, _middle(row[-1])[1])


def _hidden_words(h):
    """How many of the leaf's words the number is on."""
    boxes = [QRectF(h.scale.to_view((w.polygon[0][0] / W, (w.polygon[0][1] + 8) / W)), h.scale.to_view((w.polygon[2][0] / W, (w.polygon[2][1] - 8) / W)))
             for w in READING.words]
    return sum(box.normalized().intersects(h.tool.tag.box) for box in boxes)


def test_the_number_on_the_image_hides_no_writing_where_there_is_room(host):
    host.window.resize(host.window.width(), 1100)            # room over the leaf and under it, in any font
    QTest.qWait(30)
    _on(host)
    last = max(w.line for w in READING.words)
    for line, under in ((last, True), (0, False)):
        ends = _row_of(line, 3, 5)
        _drag(host, *ends)
        _seen(host)
        box = host.tool.tag.box
        assert not box.isEmpty() and (box.center().y() > host.scale.to_view(ends[0]).y()) is under and _hidden_words(host) == 0


def test_the_number_is_dragged_elsewhere_and_another_gap_has_its_own(host):
    _on(host)
    _drag_hole(host)
    _seen(host)
    tool, laid = host.tool, host.tool.laid
    box = QRectF(tool.tag.box)
    by = QPointF(-35, 60)                                  # away from the image's edge, which holds it
    start = box.center() - QPointF(20, 0)
    _send(host.view, QEvent.Type.MouseMove, start, held=Qt.MouseButton.NoButton)
    assert host.view.viewport().cursor().shape() == Qt.CursorShape.SizeAllCursor
    _drag(host, start, start + by)
    _seen(host)
    assert tool.tag.box.center().x() == pytest.approx(box.center().x() + by.x(), abs=1)
    assert tool.tag.box.center().y() == pytest.approx(box.center().y() + by.y(), abs=1)
    assert tool.laid == laid and tool.row.result.text()      # the gap is as it was, and no word was copied
    place = tool.tag.place
    _send(host.view, QEvent.Type.MouseMove, QPointF(3, 3), held=Qt.MouseButton.NoButton)
    assert host.view.viewport().cursor().shape() == Qt.CursorShape.CrossCursor
    # it is at that place of the image when that is larger; Esc in a drag takes it back
    host.view.zoom_in()
    _seen(host)
    want = host.scale.to_view(place)
    over = host.scale.over
    if box.width() < want.x() < over.width() - box.width() and box.height() < want.y() < over.height() - box.height():
        assert tool.tag.box.center().x() == pytest.approx(want.x(), abs=1)
    host.view.zoom_out()
    _seen(host)
    _drag(host, tool.tag.box.center() - QPointF(20, 0), QPointF(60, 60), release=False)
    assert tool.tag.place != place
    QTest.keyClick(host.view, Qt.Key.Key_Escape)
    assert tool.tag.place == place and tool.on
    _send(host.view, QEvent.Type.MouseButtonRelease, QPointF(60, 60))
    # an end that is moved leaves it there; a gap that is drawn elsewhere has its number beside it
    left = _hole()[1]
    _drag(host, left, (left[0] - 0.03, left[1]))
    assert tool.tag.place == place
    _drag(host, *_row_of(0, 3, 5))
    assert tool.tag.place is None


def test_the_number_is_closed_and_asked_for_again(host, world):
    from desktop.gap_tool import GapTool
    from desktop.image_tag import HIDE
    _on(host)
    tool = host.tool
    said = _drag_hole(host)
    _seen(host)
    assert tool.row.number.isHidden() and not tool.tag.cross.isEmpty()
    cross = tool.tag.cross.center()
    _send(host.view, QEvent.Type.MouseMove, cross, held=Qt.MouseButton.NoButton)
    assert host.view.viewport().cursor().shape() == Qt.CursorShape.PointingHandCursor and host.view.viewport().toolTip() == HIDE
    laid = tool.laid
    _drag(host, cross, cross)
    _seen(host)
    assert tool.tag.box.isEmpty() and _range(host) == said and tool.laid == laid and tool.row.number.isVisible()
    assert host.view.viewport().toolTip() == "" and world.settings == {GapTool.number: True}
    # for good, but for the time a gap is drawn
    tool.turn_off()
    _on(host)
    _seen(host)
    assert tool.tag.box.isEmpty() and _range(host) == said
    _drag(host, *_row_of(0, 3, 5), release=False)
    _seen(host)
    assert not tool.tag.box.isEmpty()
    _send(host.view, QEvent.Type.MouseButtonRelease, host.scale.to_view(_row_of(0, 3, 5)[1]))
    _seen(host)
    assert tool.tag.box.isEmpty()
    tool.row.number.click()
    _seen(host)
    assert not tool.tag.box.isEmpty() and tool.row.number.isHidden() and world.settings == {GapTool.number: False}


def test_in_hebrew_its_cross_is_at_the_left(monkeypatch, request):
    english(monkeypatch, "he")
    h = request.getfixturevalue("browse")
    h.window.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    _on(h)
    _drag_hole(h)
    _seen(h)
    assert h.tool.tag.cross.left() == h.tool.tag.box.left() and h.tool.tag.cross.right() < h.tool.tag.box.center().x()


# ---- copies ----

def test_copies_of_words_go_into_the_gap_side_by_side(host):
    _on(host)
    _drag_hole(host)
    for word in READING.words[:2]:
        _press(host, _middle(word))
    one, two = _copies(host)
    (right, y), (left, _) = ((p.x(), p.y()) for p in map(host.scale.to_view, _hole()))
    assert one.right() == pytest.approx(right, abs=2) and two.right() < one.left() and two.right() > one.left() - 12
    assert one.top() < y < one.bottom() and host.tool.row.copy.isVisible() and "Press a word" not in _hints(host)
    # The gap's line, its number and the typed words are not drawn over the copies; the answer is still in the row.

    def there():                                            # the row may move an image that is smaller than its view
        at = host.scale.to_view(_hole()[1])
        return _seen(host).copy(QRectF(at.x() - 5, at.y() - 40, right - left + 10, 80).toRect())
    def changed():
        now = there()
        return sum(now.pixel(x, y) != drawn.pixel(x, y) for x in range(drawn.width()) for y in range(drawn.height()))
    drawn = there()
    host.tool.row.typed.setText("אמר")                      # a pixel or two may be rounded otherwise at the new place
    assert changed() < 10 and host.tool.row.fit.text().startswith("Too short")


def test_a_copy_is_the_ink_alone_in_blue_and_the_photograph_is_as_it_was(browse):
    before = browse.view._pixmap.toImage()
    _on(browse)
    _press(browse, _middle(READING.words[0]))
    [piece] = browse.tool.laid.pieces
    there, picture = browse.tool._copy(piece)
    ink = picture.toImage()
    assert ink.pixelColor(ink.width() // 2, ink.height() // 2) == QColor(18, 58, 188, 255)
    assert ink.pixelColor(ink.width() // 2, 1).alpha() == 0 and there.width() == picture.width()
    at = browse.scale.to_view(piece.at).toPoint()
    assert _seen(browse).pixelColor(at) == QColor(18, 58, 188) and browse.view._pixmap.toImage() == before
    browse.tool.button.click()
    assert _seen(browse).pixelColor(at) != QColor(18, 58, 188)


@pytest.mark.parametrize("ground", ["#141414", "#0068c8"])          # the second is Cambridge's blue, on which blue ink was lost
def test_a_copy_over_a_dark_hole_is_pale(browse, ground):
    _turn_page(browse, 3, _leaf(ground=ground))
    _on(browse)
    _drag_hole(browse)
    _press(browse, _middle(READING.words[0]))
    [piece] = browse.tool.laid.pieces
    at = browse.scale.to_view(piece.at).toPoint()
    assert _seen(browse).pixelColor(at) == QColor(255, 226, 120)
    browse.view.set_adjustments(invert=True)
    QTest.qWait(400)
    assert _seen(browse).pixelColor(browse.scale.to_view(piece.at).toPoint()) == QColor(18, 58, 188)      # the hole is light on an inverted image


def test_a_copy_is_moved_turned_and_removed_by_the_mouse(host):
    _on(host)
    _press(host, _middle(READING.words[0]))
    [was] = _copies(host)
    _drag(host, was.center(), was.center() - QPointF(40, 20))
    [now] = _copies(host)
    assert (round(now.left() - was.left()), round(now.top() - was.top())) == (-40, -20)
    assert len(host.tool.laid.pieces) == 1 and host.tool.laid.gap is None
    for _ in range(6):
        host.tool.row.right.click()
    assert host.tool.laid.pieces[0].turn == 6 and _copies(host)[0].height() > now.height()
    host.tool.row.left.click()
    assert host.tool.laid.pieces[0].turn == 5
    host.tool.row.remove.setFocus()
    QTest.keyClick(host.tool.row.remove, Qt.Key.Key_Space)      # the button goes with the copy, and the keys are the image's
    assert not host.tool.laid.pieces and host.tool.row.copy.isHidden() and host.view.hasFocus()


@pytest.mark.parametrize("others", [0, 1])
@pytest.mark.parametrize("key", [Qt.Key.Key_Delete, Qt.Key.Key_Backtab, Qt.Key.Key_Left])
def test_a_key_in_the_middle_of_a_drag_leaves_the_copy_in_the_hand(browse, key, others):
    _on(browse)
    for word in READING.words[:others + 1]:
        _press(browse, _middle(word))
    before = _copies(browse)
    at = before[-1].center()
    _drag(browse, at, at - QPointF(40, 20), release=False)
    QTest.keyClick(browse.view, key)
    _send(browse.view, QEvent.Type.MouseMove, at - QPointF(60, 20), held=Qt.MouseButton.LeftButton)
    _send(browse.view, QEvent.Type.MouseButtonRelease, at - QPointF(60, 20))
    after = _copies(browse)
    assert len(after) == others + 1 and after[:-1] == before[:-1]
    assert (round(after[-1].left() - before[-1].left()), round(after[-1].top() - before[-1].top())) == (-60, -20)
    QTest.keyClick(browse.view, Qt.Key.Key_Delete)
    assert len(_copies(browse)) == others


def test_copies_by_the_keyboard(host):
    _on(host)
    _press(host, _middle(READING.words[0]))
    _press(host, _middle(READING.words[1]))
    first, second = _copies(host)
    taken = []
    for name in ("Left", "Delete", "Shift+Right"):          # a window's own use of the keys does not come first
        QShortcut(QKeySequence(name), host.window, activated=lambda: taken.append(1))
    QTest.keyClick(host.view, Qt.Key.Key_Left)
    QTest.keyClick(host.view, Qt.Key.Key_Up, Qt.KeyboardModifier.ShiftModifier)
    now = _copies(host)[1]
    assert (round(now.left() - second.left(), 1), round(now.top() - second.top(), 1)) == (-1, -10) and _copies(host)[0] == first
    QTest.keyClick(host.view, Qt.Key.Key_Backtab, Qt.KeyboardModifier.ShiftModifier)
    assert host.tool.picked == 0 and host.view.hasFocus()
    QTest.keyClick(host.view, Qt.Key.Key_Right, Qt.KeyboardModifier.ShiftModifier)
    assert round(_copies(host)[0].left() - first.left(), 1) == 10
    QTest.keyClick(host.view, Qt.Key.Key_Tab)
    assert host.tool.picked == 1
    QTest.keyClick(host.view, Qt.Key.Key_Tab)               # past the last one the focus goes on
    assert not host.view.hasFocus()
    host.view.setFocus()
    QTest.keyClick(host.view, Qt.Key.Key_Delete)
    assert len(host.tool.laid.pieces) == 1 and not taken


def test_a_box_round_any_piece_gives_a_copy(host):
    _on(host)
    host.tool.row.cut.click()
    assert host.tool.row.cut.isChecked()
    x, y = _middle(READING.words[3])
    _drag(host, (x - 0.05, y - 0.03), (x + 0.05, y + 0.03))
    [box] = _copies(host)
    assert box.width() == pytest.approx(0.1 * host.scale.pixels(), abs=2) and not host.tool.row.cut.isChecked()
    _drag(host, (0.2, 0.07), (0.3, 0.07))                   # one box for one press of the button
    assert len(host.tool.laid.pieces) == 1 and host.tool.laid.gap


def test_the_copies_are_all_removed(browse):
    _on(browse)
    for word in READING.words[:3]:
        _press(browse, _middle(word))
    assert len(browse.tool.laid.pieces) == 3 and browse.tool.row.clear.isVisible()
    browse.tool.row.clear.click()
    assert not browse.tool.laid.pieces and browse.tool.row.clear.isHidden()


# ---- a page whose words have no places, and other writing ----

def _mark(h, first, last, text, enter=True):
    _drag(h, *_stretch(first, last))
    if text is not None:
        h.tool.row.shown.setText(text)
    if enter:
        QTest.keyClick(h.tool.row.shown, Qt.Key.Key_Return)


def test_a_page_without_places_is_measured_by_writing_the_reader_marks(host, world):
    world.places.origin = ""
    _on(host)
    row, words = host.tool.row, _row(2)
    assert "First mark some clear writing" in _hints(host) and row.marking.isVisible() and row.trying.isHidden() and row.cancel.isHidden()
    pressed = _default_button(host.window)
    _mark(host, words[0], words[-1], None, enter=False)
    assert not row.ok.isEnabled() and QApplication.focusWidget() is row.shown       # to type at once
    row.shown.insert(" ".join(READING.text[w.start:w.end] for w in words))         # (QTest types Latin letters alone)
    assert row.ok.isEnabled()
    QTest.keyClick(row.shown, Qt.Key.Key_Return)
    assert not pressed and row.marking.isHidden() and row.trying.isVisible() and "by the writing you marked" in _hints(host)
    low, high = _drag_hole(host)
    assert low <= COUNT <= high
    _press(host, _middle(READING.words[0]))                 # no word is known to be there
    assert not host.tool.laid.pieces
    row.forget.click()
    assert row.marking.isVisible() and host.tool.laid.hand is None


def test_a_number_of_letters_is_enough(browse, world):
    world.places.origin = ""
    _on(browse)
    words = _row(2)
    text = " ".join(READING.text[w.start:w.end] for w in words)
    _mark(browse, words[0], words[-1], str(len(text)))
    low, high = _drag_hole(browse)
    assert low <= COUNT <= high
    gap = browse.tool.measured()
    assert gap.right[0] > gap.left[0]


def test_the_marked_writing_runs_as_the_reader_sees_it(browse, world):
    """The photograph of a leaf upside down, turned by the reader: right is where the reader has it."""
    world.places.origin = ""
    browse.view.rotate_view(180)
    _on(browse)
    words = _row(2)
    _mark(browse, words[0], words[-1], "40")
    _drag_hole(browse)
    gap = browse.tool.measured()
    assert browse.scale.to_view(gap.right).x() > browse.scale.to_view(gap.left).x() and gap.right[0] < gap.left[0]


def test_what_is_known_to_be_written_there_is_filled_in(browse):
    _on(browse)
    row, words = browse.tool.row, _row(2)
    said = [READING.text[w.start:w.end] for w in words]
    row.other.click()
    assert "correct the words" in _hints(browse) and row.cancel.isVisible()
    y = _middle(words[0])[1]
    _drag(browse, (_middle(words[1])[0] + 0.01, y), (_middle(words[4])[0] - 0.01, y + 0.005))
    assert row.shown.text() == " ".join(said[1:5])
    assert sorted(end[0] for end in browse.tool.stretch) == pytest.approx([words[4].polygon[0][0] / W, words[1].polygon[3][0] / W], abs=0.001)
    browse.tool.stretch = None
    _drag(browse, (_middle(words[5])[0] + 0.01, y), (_middle(words[6])[0] - 0.01, y))
    assert row.shown.text() == " ".join(said[5:7])          # marked again, the words are those that lie there
    row.shown.setText("אמר רבי")
    browse.tool.stretch = None
    _drag(browse, (_middle(words[1])[0] + 0.01, y), (_middle(words[4])[0] - 0.01, y))
    assert row.shown.text() == "אמר רבי"                    # and the reader's own stay
    row.shown.setText(" ".join(said[1:5]))
    row.ok.click()
    assert row.another.isVisible() and row.forget.isVisible() and row.other.isHidden()
    low, high = _drag_hole(browse)
    assert low <= COUNT <= high
    row.another.click()
    row.cancel.click()
    assert browse.tool.laid.hand is not None and row.trying.isVisible()
    row.forget.click()                                      # back to the page's own words
    assert browse.tool.laid.hand is None and browse.tool.hand is browse.tool.page and row.trying.isVisible()


@pytest.mark.parametrize("origin", ["fgp", "kraken"])
def test_words_that_do_not_lie_on_the_writing(browse, world, monkeypatch, origin):
    """An edition's are as wide as the words though they lie beside them: they measure, and are not pressed. A
    recogniser's that lie elsewhere are not this image's."""
    world.places.origin = origin
    monkeypatch.setattr(gap_tool, "standing", lambda *_a: 0)
    _on(browse)
    if origin == "kraken":
        assert browse.tool.marking and browse.tool.row.marking.isVisible()
        return
    assert "Press a word" not in _hints(browse)
    low, high = _drag_hole(browse)
    assert low <= COUNT <= high
    _press(browse, _middle(READING.words[0]))
    assert not browse.tool.laid.pieces


def test_the_words_of_another_image_do_not_measure_this_one(browse, world):
    world.places.provider = "cambridge"
    _on(browse)
    assert browse.tool.marking and browse.tool.page is None
    browse.tool.button.click()
    world.places.provider = "nli"
    _turn_page(browse, 3, _leaf(high=2100))                 # other proportions
    _on(browse)
    assert browse.tool.marking and browse.tool.page is None


def test_an_image_upside_down_has_its_words_where_they_are(browse):
    _turn_page(browse, 3, _leaf(turned=True))
    _on(browse)
    (x, y), high = _middle(READING.words[0]), H / W
    _press(browse, (1 - x, high - y))
    [box] = _copies(browse)
    assert len(browse.tool.laid.pieces) == 1 and box.width() == pytest.approx(
        (READING.words[0].polygon[3][0] - READING.words[0].polygon[0][0]) / W * browse.scale.pixels(), abs=2)
    ends = [(1 - x, high - y) for x, y in _hole()]
    _drag(browse, *ends)
    low, low_high = _range(browse)
    assert low <= COUNT <= low_high


def test_in_the_dark_without_the_switch_of_places_the_reader_marks(monkeypatch, request, world):
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "0")
    h = request.getfixturevalue("browse")
    _on(h)
    assert not world.places.asked and h.tool.marking and h.tool.row.marking.isVisible()


# ---- the image, the row and the other pages ----

def test_while_the_words_are_read_it_says_so_and_a_late_answer_is_not_this_pages(browse, world):
    world.places.gate = threading.Event()
    browse.tool.button.click()
    QTest.qWait(40)
    assert browse.tool.waiting and _hints(browse) == "Loading..." and browse.tool.row.trying.isHidden()
    _drag(browse, *_hole())                                 # nothing to measure by yet
    assert browse.tool.laid.gap is None
    world.places.origin = ""
    first = browse.tool._of
    browse.window.current_browse_p, browse.viewer.current_idx = 3, 2
    browse.view.set_image(_leaf())
    world.places.gate.set()
    QTest.qWait(250)
    assert browse.tool._of != first and not browse.tool.waiting and browse.tool.page is None
    assert [asked[2] for asked in world.places.asked] == [2, 3]


def test_a_sharper_image_of_the_page_keeps_the_gap_and_the_words(browse, world):
    _turn_page(browse, 3, _leaf(wide=700, high=467))
    _on(browse)
    browse.tool.row.typed.setText(LOST)
    was = _drag_hole(browse)
    _press(browse, _middle(READING.words[0]))
    _seen(browse)
    browse.view.set_image(_leaf())
    assert _range(browse) == was and not browse.tool.waiting
    QTest.qWait(200)
    assert _range(browse) == was and browse.tool.row.typed.text() == LOST and len(world.places.asked) == 1
    _seen(browse)
    assert {key[2] for key in browse.tool._copies} == {browse.view._pixmap.cacheKey()}


def test_what_was_laid_is_kept_for_that_page_alone(browse, world):
    _on(browse)
    was = _drag_hole(browse)
    _press(browse, _middle(READING.words[0]))
    browse.tool.row.typed.setText(LOST)
    pieces = browse.tool.laid.pieces
    _turn_page(browse, 3)
    assert browse.tool.on and browse.tool.laid == gap_tool.Laid() and browse.tool.row.typed.text() == ""
    _turn_page(browse, 2)
    assert _range(browse) == was and browse.tool.laid.pieces == pieces and browse.tool.picked == -1
    browse.tool.button.click()
    assert _seen(browse) is not None and browse.tool.row.isHidden()
    browse.tool.button.click()
    QTest.qWait(100)
    assert browse.tool.laid.pieces == pieces


def test_it_is_kept_in_a_file_of_the_programs_own(browse, world, monkeypatch):
    from desktop import gap_tool as desktop_tool
    _on(browse)
    _drag_hole(browse)
    _press(browse, _middle(READING.words[0]))
    laid = browse.tool.laid
    assert not (world.folder / "gaps.json").exists()        # not at every movement of the hand
    desktop_tool.keeping().write()
    kept = json.loads((world.folder / "gaps.json").read_text(encoding="utf-8"))
    assert list(kept) == [browse.tool._of] and set(kept[browse.tool._of]) == {"hand", "gap", "pieces"}
    monkeypatch.setattr(desktop_tool, "_keeping", None)     # the program is opened again
    assert desktop_tool.keeping().get(browse.tool._of) == laid
    (world.folder / "gaps.json").write_text("{broken", encoding="utf-8")
    monkeypatch.setattr(desktop_tool, "_keeping", None)
    assert desktop_tool.keeping().get(browse.tool._of) == gap_tool.Laid()


def test_a_file_that_cannot_be_read_is_not_written_over(world, monkeypatch):
    from desktop import gap_tool as desktop_tool

    def held(*_a, **_k):
        raise PermissionError("another program has it")
    (world.folder / "gaps.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(desktop_tool, "read_bytes", held)
    monkeypatch.setattr(desktop_tool, "write_bytes_atomic", lambda *_a: pytest.fail("written over"))
    kept = desktop_tool.keeping()
    kept.set("one", gap_tool.Laid(gap=((0.1, 0.1), (0.2, 0.1))), None)
    kept.write()


def test_the_same_page_in_two_windows(browse, lab):
    for h in (browse, lab):
        _on(h)
    assert browse.tool._of == lab.tool._of
    _drag_hole(browse)
    assert lab.tool.laid.gap == browse.tool.laid.gap and _range(lab) == _range(browse)
    _press(lab, _middle(READING.words[0]))
    assert browse.tool.laid.pieces == lab.tool.laid.pieces != ()


def test_the_image_keeps_its_size_and_the_gap_stays_in_sight(host):
    for _ in range(3):
        host.view.zoom_in()
    ends = _hole()
    host.view.centerOn(host.view._pixmap_item.mapToScene(QPointF(ends[0][0] * W, ends[0][1] * W)))
    _on(host)
    before, at = host.scale.pixels(), host.scale.to_view(ends[0])
    _drag(host, *ends)
    _press(host, _middle(READING.words[0])) if host.view.viewport().rect().contains(host.scale.to_view(_middle(READING.words[0])).toPoint()) else None
    host.tool.row.typed.setText(LOST)
    QTest.qWait(30)
    after = host.scale.to_view(ends[0])
    assert host.scale.pixels() == before and 0 < after.y() < host.view.viewport().height()
    assert (after - at).manhattanLength() <= 2 or after.y() < at.y()
    host.tool.button.click()
    QTest.qWait(30)
    assert host.scale.pixels() == before and host.tool.row.isHidden()


def test_a_gap_at_the_lower_edge_is_not_hidden_by_the_row(browse, monkeypatch):
    """What the row takes from the image, when an answer needs a line more, is not the gap's place."""
    from desktop import gap_tool as desktop_tool
    monkeypatch.setattr(desktop_tool, "fit_text", lambda fit, _tr: "Too long by about " * 12 if fit else "")     # in any font
    view, row = browse.view, browse.tool.row
    for _ in range(9):
        view.zoom_in()
    _on(browse)
    _drag(browse, *_hole())
    high = view.viewport().height()
    (right, y), (left, _) = ((p.x(), p.y()) for p in map(browse.scale.to_view, _hole()))
    view.verticalScrollBar().setValue(view.verticalScrollBar().value() + round(y - high + 14))
    view.horizontalScrollBar().setValue(view.horizontalScrollBar().value() + round((left + right) / 2 - view.viewport().width() / 2))
    assert browse.scale.to_view(_hole()[0]).y() == pytest.approx(high - 14, abs=2)
    row.typed.setText("אמר רבי יוחנן משום רבי שמעון בן יוחי")
    QTest.qWait(30)
    assert view.viewport().height() < high
    assert max(browse.scale.to_view(end).y() for end in browse.tool.laid.gap) < view.viewport().height()


def test_the_row_does_not_change_under_a_drag(browse):
    _on(browse)
    row = browse.tool.row
    said = _hints(browse), row.height()
    _drag(browse, *_hole(), release=False)
    browse.scale.reader.came.emit(None)
    QTest.qWait(20)
    assert browse.tool.laid.gap and (_hints(browse), row.height()) == said and row.result.isHidden()
    _send(browse.view, QEvent.Type.MouseButtonRelease, browse.scale.to_view(_hole()[1]))
    assert row.result.isVisible()


def test_the_middle_button_and_space_move_the_image(browse):
    for _ in range(4):
        browse.view.zoom_in()
    browse.view.centerOn(browse.view._pixmap_item)
    _on(browse)
    middle = QPointF(browse.view.viewport().rect().center())
    at = browse.view.horizontalScrollBar().value()
    _drag(browse, middle, middle + QPointF(60, 0), MIDDLE)
    assert browse.view.horizontalScrollBar().value() == at - 60
    QTest.keyPress(browse.view, Qt.Key.Key_Space)
    _drag(browse, middle, middle - QPointF(60, 0))
    QTest.keyRelease(browse.view, Qt.Key.Key_Space)
    assert browse.view.horizontalScrollBar().value() == at and browse.tool.laid == gap_tool.Laid()


def test_escape_takes_back_one_thing_at_a_time(dialog):
    _on(dialog)
    tool, view = dialog.tool, dialog.view

    def esc(widget=view):
        QTest.keyClick(widget, Qt.Key.Key_Escape)
    _drag_hole(dialog)
    gap = tool.laid.gap
    _drag(dialog, (0.2, 0.1), (0.4, 0.1), release=False)
    esc()
    assert tool.laid.gap == gap and tool.on
    _send(view, QEvent.Type.MouseButtonRelease, QPointF(50, 50))
    _press(dialog, _middle(READING.words[0]))
    tool.row.cut.click()
    tool.row.typed.setText("אמר")
    tool.row.typed.setFocus()
    esc(tool.row.typed)
    assert tool.row.typed.text() == "" and tool.boxing
    esc(tool.row.typed)
    assert not tool.boxing and tool.picked == 0
    tool.row.other.click()
    esc()
    assert not tool.showing and tool.picked == 0
    esc()
    assert tool.picked == -1 and tool.on and len(tool.laid.pieces) == 1
    esc()
    assert not tool.on and dialog.window.isVisible()


def test_a_drag_that_begins_beside_the_image_ends_on_it(browse):
    _on(browse)
    edge = browse.scale.to_view((0, 0.4))
    assert edge.x() > 10
    _drag(browse, edge - QPointF(8, 0), browse.scale.to_view((0.1, 0.4)))
    assert min(end[0] for end in browse.tool.laid.gap) == 0


def test_every_control_has_a_name_a_tooltip_and_the_keyboard(browse):
    from PyQt6.QtWidgets import QLineEdit
    _on(browse)
    controls = [browse.tool.button, *browse.tool.row.findChildren(QPushButton)]
    assert len(controls) == 13
    for control in controls:
        assert control.toolTip() and (control.accessibleName() or control.text()), control.text()
        assert control.focusPolicy() & Qt.FocusPolicy.TabFocus and not control.autoDefault()
    assert all(box.accessibleName() for box in browse.tool.row.findChildren(QLineEdit))


def test_the_words_are_typed_from_their_own_side(browse):
    _on(browse)
    typed = browse.tool.row.typed
    typed.setText("אמר")
    assert typed.layoutDirection() == Qt.LayoutDirection.RightToLeft
    typed.setText("abc")
    assert typed.layoutDirection() == Qt.LayoutDirection.LeftToRight


def test_what_is_read_after_the_window_closed_is_dropped(host, world):
    world.places.gate = threading.Event()
    host.tool.button.click()
    QTest.qWait(20)
    host.viewer.stop() if hasattr(host.viewer, "stop") else host.viewer.stop_threads()
    world.places.gate.set()
    QTest.qWait(60)
    assert host.scale.reader._pool is None and host.tool.page is None


# ---- the font ----

def test_the_font_is_the_released_file_with_its_licence():
    from PyQt6.QtGui import QFontInfo
    from desktop.gap_tool import FACE, face
    folder = (Path(__file__).resolve().parents[1] / FACE).parent
    known = re.search(r"\b[0-9a-f]{64}\b", (folder / "README.md").read_text(encoding="utf-8")).group()
    assert hashlib.sha256((folder / "KeterAramTsova.ttf").read_bytes()).hexdigest() == known
    assert "Yoram Gnat" in (folder / "LICENSE.txt").read_text(encoding="utf-8")
    assert "Version 2, June 1991" in (folder / "GPL-2.txt").read_text(encoding="utf-8")
    assert QFontInfo(face()).family() == "Keter Aram Tsova"


def test_a_hand_is_found_in_the_drawn_leaf():
    """The leaf of these tests has the hand it was drawn with."""
    hand = gap_letters.hand_of(READING, lambda x, y: (x / W, y / W))
    assert len(hand.words) == len(READING.words) and hand.lines[LINE].scale * W == pytest.approx(20, rel=0.1)
