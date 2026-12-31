# -*- coding: utf-8 -*-
"""The desktop's scale bar and Measure (desktop/image_scale.py, desktop/image_measure.py) in the windows that have
them: Browse, the Manuscript Viewer, a page of the Joins Lab, the fullscreen window, All pages, the Reading Desk.

The real windows, drawn hidden, with an image of drawn "writing"; the presses are sent to the image's own view.
"""
from __future__ import annotations

import os
import time
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import numpy as np
import pytest
from PyQt6.QtCore import QEvent, QPoint, QPointF, QRectF, Qt
from PyQt6.QtGui import QImage, QKeySequence, QMouseEvent, QPixmap, QShortcut
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QDialog, QGraphicsView, QMainWindow, QPushButton

from joins_lab_desktop import english, stub_readers
from shared.image_scale import PhotoSize
from shared.line_measure import Block, Line, Page
from shared.word_positions import WORD, Mark
from shared.word_positions_service import Overlay, PageLines
from tests.test_edit_mode_page_change_qt import answers, viewer as result_viewer  # noqa: F401  (fixtures)
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: F401

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID = "990000000010205171"
WIDE, HIGH, MM = 1200, 1500, 240.0          # the image, and what its width covers
TOPS = (0.12, 0.20, 0.28, 0.36)             # the lines of writing, in shares of the width
WRITTEN = Page(tuple(Line(tuple((x / 10, y) for x in (1, 3, 5, 7, 9)), 0.04, 0.8, 0, n, 0.08 if n < 3 else None) for n, y in enumerate(TOPS)),
               (Block(4, 0.08, 0.8, 0.28),))
TEXT = "אבג דהו"
LEFT, MIDDLE = Qt.MouseButton.LeftButton, Qt.MouseButton.MiddleButton


def _picture(width=WIDE, height=HIGH, turned=False):
    """Four rows of letters 20 pixels high, in the upper half of a page."""
    grey = np.full((HIGH, WIDE), 225, np.uint8)
    for y in TOPS:
        top = round(y * WIDE) - 10
        for x in range(120, 1080):
            at = x % 20
            for down in range(20):
                if at < 5 or (at < 15 and (down < 4 or down > 15)):
                    grey[top + down, x] = 30
    if turned:
        grey = grey[::-1, ::-1].copy()
    image = QImage(grey.tobytes(), WIDE, HIGH, WIDE, QImage.Format.Format_Grayscale8).copy()
    return QPixmap.fromImage(image.scaled(width, height))


class _Lines:
    """The file of the lines' places."""

    def __init__(self):
        self.asked, self.there, self.provider = [], True, "nli"

    def is_available(self):
        return True

    def lines(self, *page):
        self.asked.append(page)
        return [PageLines(self.provider, WIDE / HIGH, WRITTEN)] if self.there else []

    def overlays(self, *asked):
        box = ((0.4, 0.05), (0.6, 0.05), (0.6, 0.1), (0.4, 0.1))
        return [Overlay("nli", "kraken", WIDE / HIGH, (Mark(0, 3, WORD, box),))] if asked[3] == TEXT else []


@pytest.fixture(autouse=True)
def world(monkeypatch):
    """The switches on, settings of its own, and a photograph of known size (``sizes``: page -> size)."""
    import genizah_core
    from desktop import image_measure, image_scale, word_places
    from shared import word_positions_service
    english(monkeypatch)
    out = SimpleNamespace(settings={}, busy=False, sizes={}, size=PhotoSize(MM, 300.0), asked=[], lines=_Lines(), fgp=[])

    def size(sys_id, p_num, total, *, volume_suffix):
        out.asked.append((sys_id, p_num, total, volume_suffix))
        return out.sizes.get(p_num, out.size)
    monkeypatch.setattr(genizah_core, "_read_app_config", lambda: ({}, "busy") if out.busy else (dict(out.settings), None))
    monkeypatch.setattr(genizah_core, "save_app_config", out.settings.update)
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.setattr(word_positions_service, "_on_when_unset", False)
    monkeypatch.setattr(image_scale, "page_photo_size", size)
    monkeypatch.setattr(image_scale, "get_volumes_for_sys_id", lambda _sid: [])
    monkeypatch.setattr(image_scale, "_by_hand", None)
    monkeypatch.setattr(image_measure, "page_writing", lambda *_a, **_k: out.fgp)
    for module in (image_measure, word_places):
        monkeypatch.setattr(module, "file_is_here", lambda: True)
        monkeypatch.setattr(module, "get_word_positions_service", lambda: out.lines)
    return out


# ---- the windows ----

def _shown_by(viewer, sid, at=1, count=3, provider=""):
    """The viewer's lists as they are with this page on show."""
    viewer.active_list = [{"url": f"https://iiif.nli.org.il/IIIFv21/FL{500 + n}", "fl_id": str(500 + n)} for n in range(count)]
    viewer.images_nli, viewer.images_ext = (viewer.active_list, []) if not provider else ([], viewer.active_list)
    viewer.current_idx, viewer.current_source, viewer.external_provider = at, "ext" if provider else "nli", provider
    viewer._current_meta = {"sys_id": sid}


def _host(window, view, scale, **more):
    return SimpleNamespace(window=window, view=view, scale=scale, measure=scale.tools[0] if scale else None, **more)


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
    viewer.scroll_area.set_image(_picture())
    QTest.qWait(60)
    yield _host(w, viewer.scroll_area, viewer.image_scale, viewer=viewer)
    w.browse_word_places.stop()
    w._pdf_render_worker.stop()
    viewer.stop_threads()
    w.close()


@pytest.fixture
def dialog(result_viewer):  # noqa: F811
    dlg = result_viewer
    dlg.texts[2] = TEXT
    dlg.load_page(offset=1)
    viewer = dlg.ms_viewer
    _shown_by(viewer, dlg.current_sys_id)
    dlg.resize(1300, 800)
    dlg.show()
    dlg.external_pane.show()
    viewer.scroll_area.set_image(_picture())
    QTest.qWait(60)
    yield _host(dlg, viewer.scroll_area, viewer.image_scale, viewer=viewer)
    dlg.hide()


@pytest.fixture
def pane(monkeypatch):
    from desktop.joins_page_pane import PagePane
    made = stub_readers(monkeypatch)
    out = PagePane(SimpleNamespace(searcher=None, meta_mgr=None))
    out.resize(460, 800)
    out.show()
    out.open(SID, 2)
    made["PageReader"][0].text_ready.emit({"text": TEXT, "total_pages": 3})
    made["PageReader"][0].images_ready.emit({"images": [{"url": f"https://iiif.nli.org.il/IIIFv21/FL{500 + n}"} for n in range(3)]})
    made["ImageLoaderThread"][0].url = "https://iiif.nli.org.il/IIIFv21/FL501/full/2000,/0/default.jpg"
    made["ImageLoaderThread"][0].image_loaded.emit(_picture().toImage())
    QTest.qWait(60)
    yield _host(out, out.scroll_area, out.image_scale, viewer=out)
    out.stop()
    out.close()


@pytest.fixture(params=["browse", "dialog", "pane"])
def host(request):
    return request.getfixturevalue(request.param)


# ---- the reader ----

def _send(view, kind, at, button=LEFT, held=None):
    held = held if held is not None else Qt.MouseButton.NoButton if kind == QEvent.Type.MouseButtonRelease else button
    if kind == QEvent.Type.MouseMove:
        button = Qt.MouseButton.NoButton
    at = QPointF(at)
    _APP.sendEvent(view.viewport(), QMouseEvent(kind, at, QPointF(view.viewport().mapToGlobal(at.toPoint())), button, held,
                                                Qt.KeyboardModifier.NoModifier))


def _drag(h, a, b, button=LEFT, release=True):
    a, b = (p if isinstance(p, (QPoint, QPointF)) else h.scale.to_view(p) for p in (a, b))
    _send(h.view, QEvent.Type.MouseButtonPress, a, button)
    _send(h.view, QEvent.Type.MouseMove, (a + b) / 2, held=button)
    _send(h.view, QEvent.Type.MouseMove, b, held=button)
    if release:
        _send(h.view, QEvent.Type.MouseButtonRelease, b, button)


def _press(h, place):
    at = h.scale.to_view(place)
    _send(h.view, QEvent.Type.MouseButtonPress, at)
    _send(h.view, QEvent.Type.MouseButtonRelease, at)


def _all_read(h, seconds=10):
    """What was asked for is read on a thread of its own: however busy the computer is, it is there after this."""
    end = time.monotonic() + seconds
    while h.scale.reader._asked and time.monotonic() < end:
        QTest.qWait(10)


def _on(h, wait=150):
    _all_read(h)
    h.measure.button.click()
    QTest.qWait(wait)
    _all_read(h)
    assert h.measure.on and h.measure.button.isChecked() and h.measure.row.isVisible()


def _default_button(window):
    button, pressed = QPushButton(window), []
    button.clicked.connect(lambda: pressed.append(1))
    button.setDefault(True)
    button.show()
    return pressed


def _bar(h):
    """The bar as drawn: (its millimetres, its line's length in pixels), or None."""
    h.view.repaint()
    h.scale.over.repaint()
    drawn = h.scale.over.bar
    return (drawn[0], drawn[1].width()) if drawn and not h.scale.over.isHidden() else None


# ---- the bar ----

def test_the_bar_is_as_long_as_it_says(host, world):
    assert (host.scale.mm, host.scale.by) == (MM, "fgp")
    mm, long = _bar(host)
    pixels = host.view.transform().m11() * WIDE            # how wide the image is on the screen
    assert mm in (10, 20, 50, 100) and long == pytest.approx(mm * pixels / MM)
    assert world.asked and all(asked[1:2] == (2,) and asked[3] == 1 for asked in world.asked)
    host.view.zoom_in()
    host.view.zoom_in()
    host.view.rotate_view(90)
    QTest.qWait(20)
    mm, long = _bar(host)
    assert host.scale.pixels() == pytest.approx(pixels * 1.44) and long == pytest.approx(mm * pixels * 1.44 / MM)


def test_the_bar_is_really_on_the_image(browse):
    """White on a dark ground, in the image's left lower corner."""
    drawn = browse.view.grab().toImage()
    _mm, line = browse.scale.over.bar
    assert drawn.pixelColor(int(line.center().x()), int(line.bottom())).lightness() > 240
    assert drawn.pixelColor(int(line.center().x()), int(line.top()) + 2).lightness() < 90
    assert line.left() < 40 and line.bottom() > browse.view.viewport().height() - 40


def test_a_preview_and_the_sharp_image_have_one_scale(host, world):
    before = _bar(host)
    asked = len(world.asked)
    host.view.set_image(_picture(400, 500))
    QTest.qWait(30)
    assert _bar(host) == pytest.approx(before) and len(world.asked) == asked


def test_no_bar_where_the_image_is_not_the_photograph(host, world):
    host.view.set_image(_picture(1200, 1200))               # other proportions
    QTest.qWait(30)
    assert host.scale.mm == 0 and _bar(host) is None
    host.view.set_image(_picture())
    QTest.qWait(30)
    assert _bar(host)
    host.view.set_status_message("Loading...")
    host.scale.look()
    assert _bar(host) is None and host.scale.photo is None


def test_no_bar_on_an_image_that_is_not_known_to_be_the_pages(browse, world):
    browse.viewer.current_idx = 2                           # page 3's image beside page 2's text
    browse.view.set_image(_picture())
    QTest.qWait(30)
    assert browse.scale.mm == 0 and browse.scale.sure and _bar(browse) is None


def test_a_late_answer_for_another_page_is_dropped(browse, world, monkeypatch):
    from desktop import image_scale
    import threading
    gate = threading.Event()

    def slow(_sid, p_num, _total, *, volume_suffix):
        gate.wait(5)
        return PhotoSize(999.0 if p_num == 1 else 100.0, 1248.75 if p_num == 1 else 125.0)
    monkeypatch.setattr(image_scale, "page_photo_size", slow)
    for page in (1, 3):
        browse.window.current_browse_p, browse.viewer.current_idx = page, page - 1
        browse.view.set_image(_picture())
        assert browse.scale.mm == 0 and not browse.scale.sure
    gate.set()
    QTest.qWait(100)
    assert browse.scale.mm == pytest.approx(100.0)


def test_whose_the_scale_is_said_beside_the_images_credit_or_on_the_bar(browse):
    line = browse.viewer.lbl_attribution
    browse.window.resize(1900, 800)
    assert browse.scale.credit_on_bar                       # there is no credit to say it beside
    browse.viewer._attr_nli = "A library"
    browse.viewer._apply_attribution_for_source()
    _APP.processEvents()
    assert line.beside.isVisible() and line.beside.text().endswith("Scale: FGP measurements") and not browse.scale.credit_on_bar
    assert line.text() == "A library"
    browse.viewer._attr_nli = "A library of a long name " * 12
    browse.viewer._apply_attribution_for_source()
    _APP.processEvents()
    assert not line.beside.isVisible() and browse.scale.credit_on_bar


def test_the_last_pages_image_is_not_opened_in_full_under_this_pages_scale(browse, monkeypatch):
    """While a page loads, or has no image, the view keeps the last page's image under what it says."""
    from desktop.viewers import FullscreenImageWindow
    monkeypatch.setattr(FullscreenImageWindow, "showFullScreen", lambda self: None)
    viewer = browse.viewer
    for said in ("Loading...", "No Image"):
        viewer.scroll_area.set_status_message(said)
        viewer._open_fullscreen()
        assert viewer._fullscreen_window is None
    viewer.scroll_area.set_image(_picture())
    viewer._open_fullscreen()
    assert viewer._fullscreen_window is not None
    viewer._fullscreen_window.close()


def test_the_fullscreen_window_has_the_bar_too(host, monkeypatch):
    from desktop.viewers import FullscreenImageWindow
    window = FullscreenImageWindow(_picture(), parent_viewer=host.viewer)
    window.resize(900, 700)
    window.show()
    QTest.qWait(60)
    from desktop.image_scale import ImageScale
    [scale] = window._scroll_area.findChildren(ImageScale)
    full = SimpleNamespace(view=window._scroll_area, scale=scale)
    assert scale.mm == MM and _bar(full)[1] == pytest.approx(_bar(full)[0] * scale.pixels() / MM)
    window.close()


def test_switched_off_there_is_nothing(monkeypatch, request, world):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    monkeypatch.setenv("GAP_TOOL_ENABLED", "0")             # it stands here without a scale too
    for name in ("browse", "dialog", "pane"):
        h = request.getfixturevalue(name)
        assert h.scale is None and h.view.children() and not world.asked and not world.lines.asked
        assert "Measure" not in [button.accessibleName() for button in h.window.findChildren(QPushButton)]


# ---- Measure: a drag ----

def test_a_drag_shows_how_far_and_at_what_angle(host):
    _on(host)
    _drag(host, (0.2, 0.6), (0.7, 0.6))
    assert host.measure.row.result.text() == "12.0 cm \u00b7 0.0\u00b0"
    _drag(host, (0.2, 0.6), (0.5, 0.9))                     # one end again: the other is kept
    assert host.measure.line == (pytest.approx((0.5, 0.9), abs=0.004), pytest.approx((0.7, 0.6), abs=0.004))
    host.view.rotate_view(90)
    host.view.zoom_in()
    QTest.qWait(40)
    a, b = map(host.scale.to_view, host.measure.line)
    assert host.scale.to_image(a) == pytest.approx(host.measure.line[0])
    length, turned = host.measure.row.result.text().split(" \u00b7 ")
    assert length == "8.7 cm" and float(turned[:-1]) == pytest.approx(33.7, abs=0.4)
    assert abs(b.x() - a.x()) > abs(b.y() - a.y())          # as it is drawn


def test_while_it_is_on_a_drag_does_not_move_the_image(host):
    for _ in range(5):
        host.view.zoom_in()
    bars = host.view.horizontalScrollBar(), host.view.verticalScrollBar()
    host.view.centerOn(host.view._pixmap_item)
    middle = QPointF(host.view.viewport().rect().center())
    _on(host)
    at = [bar.value() for bar in bars]
    _drag(host, middle, middle + QPointF(60, 40))
    assert [bar.value() for bar in bars] == at and host.measure.line
    line = host.measure.line
    _drag(host, middle, middle + QPointF(30, 20), MIDDLE)       # the middle button moves it
    moved = [bar.value() for bar in bars]
    assert moved == [at[0] - 30, at[1] - 20] and host.measure.line == line
    QTest.keyPress(host.view, Qt.Key.Key_Space)
    _drag(host, middle, middle - QPointF(30, 20))               # and a drag with Space
    QTest.keyRelease(host.view, Qt.Key.Key_Space)
    assert [bar.value() for bar in bars] == at and host.measure.line == line and host.measure.on
    host.measure.button.click()
    assert host.view.dragMode() == QGraphicsView.DragMode.ScrollHandDrag
    _drag(host, middle, middle - QPointF(30, 20))
    assert [bar.value() for bar in bars] != at and host.measure.line is None


def test_the_image_keeps_its_size_and_place(host):
    def seen():
        return host.scale.pixels(), host.scale.to_view((0.5, 0.6))
    host.view.zoom_in()                                     # larger than its view: every part of it can be scrolled to
    host.view.zoom_in()
    host.view.zoom_in()
    host.view.centerOn(host.view._pixmap_item)
    before = seen()
    _on(host)
    _drag(host, (0.4, 0.5), (0.6, 0.5))
    _press(host, (0.5, 0.36))
    QTest.qWait(30)
    assert seen()[0] == before[0] and (seen()[1] - before[1]).manhattanLength() <= 2
    host.measure.button.click()
    QTest.qWait(30)
    assert seen()[0] == before[0] and (seen()[1] - before[1]).manhattanLength() <= 2
    assert not host.measure.row.isVisible()


def test_a_fitted_image_keeps_its_size_when_the_row_opens(host):
    before = host.scale.pixels()
    _on(host)
    assert host.scale.pixels() == before and host.view._auto_fit_enabled
    host.measure.button.click()
    QTest.qWait(30)
    assert host.scale.pixels() == before


def test_the_row_does_not_change_under_a_drag(host):
    """A row that grew would move the image under the pointer: also when something was read meanwhile."""
    _on(host)
    row = host.measure.row
    said = row.hint.text(), row.result.isHidden(), row.height()
    _drag(host, (0.2, 0.6), (0.7, 0.6), release=False)
    host.scale.reader.came.emit(None)
    QTest.qWait(20)
    assert host.measure.line and (row.hint.text(), row.result.isHidden(), row.height()) == said
    _send(host.view, QEvent.Type.MouseButtonRelease, host.scale.to_view((0.7, 0.6)))
    assert not row.result.isHidden()


@pytest.mark.parametrize("focus", ["view", "text"])
def test_escape_ends_it_and_nothing_else(dialog, focus):
    _on(dialog)
    widget = dialog.view if focus == "view" else dialog.window.text_ms
    widget.setFocus()
    taken = []
    shortcut = QShortcut(QKeySequence("Esc"), dialog.window, activated=lambda: taken.append(1))
    QTest.keyClick(widget, Qt.Key.Key_Escape)
    assert not taken and not dialog.measure.on and dialog.window.isVisible() and not dialog.measure.button.isChecked()
    QTest.keyClick(widget, Qt.Key.Key_Escape)
    assert taken and dialog.window.isVisible()              # the window's own again
    shortcut.setEnabled(False)
    QTest.keyClick(widget, Qt.Key.Key_Escape)
    assert not dialog.window.isVisible()


def test_another_page_takes_the_line_away_and_the_tool_stays(browse):
    _on(browse)
    _drag(browse, (0.2, 0.6), (0.7, 0.6))
    browse.view.set_image(_picture(600, 750))
    QTest.qWait(30)
    assert browse.measure.line and browse.measure.row.result.text() == "12.0 cm \u00b7 0.0\u00b0"     # the same photograph
    browse.window.current_browse_p, browse.viewer.current_idx = 3, 2
    browse.view.set_image(_picture())
    QTest.qWait(30)
    assert browse.measure.line is None and browse.measure.on and browse.measure.row.result.isHidden()


def test_one_tool_has_the_pointer(host):
    _on(host)
    other = SimpleNamespace(put_down=lambda: None)
    host.view.take_tool(other)
    assert not host.measure.on and not host.measure.button.isChecked() and host.view.tool is other
    _on(host)
    assert host.view.tool is host.measure


# ---- the scale by hand ----

def test_the_scale_is_set_on_the_photographs_ruler(host, world):
    world.size = None
    host.scale.reader._read.clear()
    host.scale.look()
    QTest.qWait(40)
    assert host.scale.sure and _bar(host) is None
    _on(host)
    row = host.measure.row
    assert "is not known" in row.hint.text() and row.mark.isVisible()
    _drag(host, (0.2, 0.6), (0.5, 0.6))
    assert row.result.text() == "0.0\u00b0"
    row.mark.click()
    assert host.measure.marking and host.measure.line is None and row.typed.isVisible() and not row.ok.isEnabled()
    _drag(host, (0.2, 0.6), (0.6, 0.6))
    assert host.measure.row.result.isHidden()               # the length is the reader's to say
    QTest.keyClicks(row.typed, "8")
    assert row.ok.isEnabled()
    pressed = _default_button(host.window) if isinstance(host.window, QDialog) else []
    QTest.keyClick(row.typed, Qt.Key.Key_Return)
    assert not pressed                                      # Enter is the field's, not the window's button's
    assert (host.scale.mm, host.scale.by) == (pytest.approx(200.0, rel=0.01), "hand") and host.window.isVisible()
    assert row.result.text() == "8.0 cm \u00b7 0.0\u00b0" and _bar(host) and not host.measure.marking
    assert list(world.settings["image_scales_by_hand"]) == ["nli FL501"]
    row.forget.click()
    assert host.scale.mm == 0 and not world.settings["image_scales_by_hand"] and _bar(host) is None


def test_a_scale_set_by_hand_is_that_of_every_view_of_the_photograph(browse, pane, world):
    from desktop.image_scale import hand_scales
    world.size = None
    for h in (browse, pane):
        h.scale.reader._read.clear()
        h.scale.look()
    QTest.qWait(40)
    assert browse.scale.mm == pane.scale.mm == 0
    browse.scale.set_by_hand(180.0)
    assert (pane.scale.mm, pane.scale.by) == (180.0, "hand") and _bar(pane)
    pane.scale.forget_hand()
    assert browse.scale.mm == 0
    hand_scales().set("nli FL502", 90.0, WIDE / HIGH)       # the next page's
    assert browse.scale.mm == 0


def test_settings_that_cannot_be_read_yet_lose_no_scale(world):
    """Another program (antivirus, a backup) holds the settings while a scale is looked for, and one is set."""
    from desktop.image_scale import SETTING, hand_scales
    before = {"mm": 90.0, "aspect": WIDE / HIGH, "at": 1.0}
    world.settings[SETTING], world.busy = {"nli FL1": before, "nli FL2": before}, True
    assert hand_scales().get("nli FL1", WIDE / HIGH) is None
    hand_scales().set("nli FL3", 50.0, WIDE / HIGH)
    assert hand_scales().get("nli FL3", WIDE / HIGH) == 50.0 and len(world.settings[SETTING]) == 2
    world.busy = False
    assert [hand_scales().get(f"nli FL{n}", WIDE / HIGH) for n in (1, 2, 3)] == [90.0, 90.0, 50.0]
    assert sorted(world.settings[SETTING]) == ["nli FL1", "nli FL2", "nli FL3"]


def test_a_known_size_goes_before_one_set_by_hand(browse, world):
    from desktop.image_scale import hand_scales
    hand_scales().set("nli FL501", 90.0, WIDE / HIGH)
    assert (browse.scale.mm, browse.scale.by) == (MM, "fgp")


def test_escape_leaves_the_marking_first(browse, world):
    world.size = None
    browse.scale.reader._read.clear()
    browse.scale.look()
    _on(browse)
    browse.measure.row.mark.click()
    QTest.keyClick(browse.measure.row.typed, Qt.Key.Key_Escape)
    assert browse.measure.on and not browse.measure.marking
    QTest.keyClick(browse.view, Qt.Key.Key_Escape)
    assert not browse.measure.on


# ---- a press on a line of writing ----

def test_a_press_measures_the_line_of_writing(host, world):
    assert not world.lines.asked                            # only once the tool is on
    _on(host)
    assert world.lines.asked == [(host.scale.photo.page)]
    _press(host, (0.5, 0.20))
    assert host.measure.picked == 1
    long, letters, after = host.measure.row.result.text().split(" \u00b7 ")
    assert (long, after) == ("Length 19.2 cm", "Next line 19.2 mm away")
    assert float(letters.split()[1]) == pytest.approx(4.0, abs=0.4)         # drawn 20 of the width's 1,200 pixels
    assert host.measure.row.figures.text().split("   ") == [
        "4 lines", "Line spacing 19.2 mm", letters, "Written area 19.2 cm wide, 6.7 cm high"]
    source = host.measure.row.source                        # whose the lines are, whole in a pane of any width
    QTest.qWait(30)
    assert source.text().startswith("Lines: Kraken, with the PP-OCRv6 model (B. Kiessling).") and "Ktiv" in source.text()
    assert source.height() >= source.heightForWidth(source.width()) > source.fontMetrics().height()
    assert source.parentWidget().rect().contains(source.geometry()) and host.window.rect().contains(
        source.mapTo(host.window, source.rect().bottomRight()))
    _drag(host, (0.2, 0.6), (0.7, 0.6))
    assert host.measure.picked == -1                        # one result at a time
    _press(host, (0.5, 0.20))
    assert host.measure.line is None
    _press(host, (0.5, 0.8))                                # off every line
    assert host.measure.picked == -1 and host.measure.row.result.isHidden()


def test_the_line_under_the_pointer_is_marked(browse):
    _on(browse)
    clean = browse.view.grab().toImage()
    at = browse.scale.to_view((0.5, 0.345)).toPoint()
    _send(browse.view, QEvent.Type.MouseMove, at, held=Qt.MouseButton.NoButton)
    assert browse.measure.over == 3
    marked = browse.view.grab().toImage()
    edge = browse.scale.to_view((0.5, 0.34)).toPoint()
    assert any(marked.pixel(edge.x(), edge.y() + d) != clean.pixel(edge.x(), edge.y() + d) for d in range(-2, 3))
    _APP.sendEvent(browse.view.viewport(), QEvent(QEvent.Type.Leave))
    assert browse.measure.over == -1


def test_an_image_upside_down_has_its_lines_where_they_are(browse):
    browse.view.set_image(_picture(turned=True))
    _on(browse)
    _press(browse, (0.5, HIGH / WIDE - 0.20))
    assert browse.measure.picked == 1


def test_lines_of_another_provider_or_none_are_not_shown(host, world):
    world.lines.provider = "cambridge"
    _on(host)
    _press(host, (0.5, 0.20))
    assert host.measure.picked == -1 and "The lines of writing are not marked on this image." in host.measure.row.hint.text()


def test_fgps_figures_where_there_are_no_lines(browse, world):
    from shared.fgp_writing import Writing
    world.lines.there, world.fgp = False, [Writing(11, 7.2, 4.0, 90.0, 104.0)]
    _on(browse)
    assert browse.measure.row.figures.text().startswith("11 lines   Line spacing 7.2 mm")
    assert browse.measure.row.source.text() == "Measured by the Friedberg Genizah Project"


def test_a_line_is_not_measured_without_the_size(browse, world):
    world.size = None
    browse.scale.reader._read.clear()
    browse.scale.look()
    _on(browse)
    assert "Set the scale by hand, and a press on a line" in browse.measure.row.hint.text()
    _press(browse, (0.5, 0.20))
    assert browse.measure.row.result.text() == "The size is not known"


def test_without_the_file_of_places_there_is_no_word_of_lines(monkeypatch, request, world):
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "0")
    h = request.getfixturevalue("browse")
    _on(h)
    _press(h, (0.5, 0.20))
    assert not world.lines.asked and h.measure.picked == -1
    assert "line of writing" not in h.measure.row.hint.text() + h.measure.button.toolTip()


# ---- what is said on the image: off the writing, moved, closed ----

def _tag(h):
    h.view.repaint()
    h.scale.over.repaint()
    return QRectF(h.measure.tag.box)


def _hides(h, box):
    """How many of the lines of writing are under it, by their letters."""
    rows = [QRectF(h.scale.to_view((0.1, y - 0.008)), h.scale.to_view((0.9, y + 0.008))).normalized() for y in TOPS]
    return sum(row.intersects(box) for row in rows)


def test_what_was_measured_hides_no_writing_where_there_is_room(browse):
    host = browse
    host.window.resize(1900, 1500)           # room between the lines and under them, in any font
    QTest.qWait(80)
    host.view.fit_zoom()
    _on(host)
    bar = lambda: host.scale.over.bar_box          # noqa: E731
    for y in TOPS:
        _press(host, (0.5, y))
        box = _tag(host)
        assert not box.isEmpty() and _hides(host, box) == 0 and not box.intersects(bar()), y
    _drag(host, (0.2, 0.24), (0.7, 0.24))
    box = _tag(host)
    assert not box.isEmpty() and _hides(host, box) == 0 and not box.intersects(bar())


@pytest.mark.parametrize("kind", ["pressed", "drawn"])
def test_the_tag_is_dragged_elsewhere_and_another_line_has_its_own(browse, kind):
    h, tool = browse, browse.measure
    _on(h)

    def measured(y):
        _press(h, (0.5, y)) if kind == "pressed" else _drag(h, (0.3, y), (0.6, y))
        return tool.row.result.text(), tool.picked, tool.line
    before = measured(TOPS[1])
    box = _tag(h)
    start, by = QPointF(box.left() + 12, box.center().y()), QPointF(-30, 200)            # under the writing
    _send(h.view, QEvent.Type.MouseMove, start, held=Qt.MouseButton.NoButton)
    assert h.view.viewport().cursor().shape() == Qt.CursorShape.SizeAllCursor and tool.over == -1
    _drag(h, start, start + by)
    moved = _tag(h)
    assert (moved.center().x(), moved.center().y()) == (pytest.approx(box.center().x() + by.x(), abs=1), pytest.approx(box.center().y() + by.y(), abs=1))
    assert (tool.row.result.text(), tool.picked, tool.line) == before       # nothing was drawn or pressed under it
    place = tool.tag.place
    _drag(h, QPointF(moved.left() + 12, moved.center().y()), QPointF(60, 60), release=False)
    assert tool.tag.place != place
    QTest.keyClick(h.view, Qt.Key.Key_Escape)                                # Esc in a drag takes it back, and no more
    assert tool.tag.place == place and tool.on
    _send(h.view, QEvent.Type.MouseButtonRelease, QPointF(60, 60))
    if kind == "drawn":                                                      # an end that is moved leaves it there
        _drag(h, tool.line[1], (0.62, TOPS[1]))
        assert tool.tag.place == place
    measured(TOPS[3])
    assert tool.tag.place is None and _hides(h, _tag(h)) == 0


def test_the_tag_is_closed_and_asked_for_again(host, world):
    from desktop.image_tag import HIDE
    _on(host)
    tool = host.measure
    _press(host, (0.5, 0.20))
    _tag(host)
    said, cross = tool.row.result.text(), tool.tag.cross.center()
    assert tool.row.number.isHidden()
    _send(host.view, QEvent.Type.MouseMove, cross, held=Qt.MouseButton.NoButton)
    assert host.view.viewport().cursor().shape() == Qt.CursorShape.PointingHandCursor and host.view.viewport().toolTip() == HIDE
    _drag(host, cross, cross)
    assert _tag(host).isEmpty() and tool.picked == 1 and tool.row.result.text() == said and tool.row.number.isVisible()
    assert host.view.viewport().toolTip() == "" and world.settings == {"measure_number_hidden": True}
    # for good, and for a drawn line too, but for the time it is drawn
    tool.turn_off()
    _on(host)
    _drag(host, (0.2, 0.6), (0.7, 0.6), release=False)
    assert not _tag(host).isEmpty()
    _send(host.view, QEvent.Type.MouseButtonRelease, host.scale.to_view((0.7, 0.6)))
    assert _tag(host).isEmpty() and tool.row.result.text().startswith("12.0 cm")
    tool.row.number.click()
    assert not _tag(host).isEmpty() and tool.row.number.isHidden() and world.settings == {"measure_number_hidden": False}


def test_the_tag_goes_while_the_scale_is_set_and_when_it_is_off(browse, world):
    world.size = None
    browse.scale.reader._read.clear()
    browse.scale.look()
    _on(browse)
    _press(browse, (0.5, 0.20))
    assert not _tag(browse).isEmpty()                                        # that the size is not known
    browse.measure.start_marking()
    _drag(browse, (0.2, 0.6), (0.7, 0.6))
    assert _tag(browse).isEmpty()                                            # its length is the reader's to say
    browse.measure.turn_off()
    assert _tag(browse).isEmpty()


# ---- beside the places of the words ----

def test_the_words_are_quiet_on_the_image_while_it_measures(pane, monkeypatch):
    from desktop import word_place_mark
    from shared.word_positions import ENLARGE_NO, ENLARGE_WORD, Look
    monkeypatch.setattr("desktop.word_places.look", lambda: Look(enlarge=ENLARGE_WORD))
    places, over = pane.window.places, (0.5, 0.075 * HIGH / WIDE)
    assert len(places._rows) == 1 and word_place_mark
    _send(pane.view, QEvent.Type.MouseMove, pane.scale.to_view(over), held=Qt.MouseButton.NoButton)
    assert places._active == [0] and places._shown.places[0].look.enlarge == ENLARGE_WORD
    places._mark([])
    _on(pane)
    _send(pane.view, QEvent.Type.MouseMove, pane.scale.to_view(over), held=Qt.MouseButton.NoButton)
    assert places._active == []
    places._mark([0])                                       # from the text it is marked, and covers nothing
    assert places._shown.places[0].look.enlarge == ENLARGE_NO
    pane.measure.button.click()
    assert places._shown.places[0].look.enlarge == ENLARGE_WORD


# ---- room, and the end ----

def test_the_result_over_a_small_image_is_whole(browse):
    """In less room than one row needs, its parts are one under the other: none is cut."""
    from PyQt6.QtGui import QPainter
    from desktop.image_scale import said
    into = QPixmap(500, 200)
    painter = QPainter(into)
    text = "Length 19.2 cm \u00b7 Letters 4.0 mm high \u00b7 Next line 19.2 mm away"
    one = said(painter, text, lambda *_size: QPointF(0, 0))
    many = said(painter, text, lambda *_size: QPointF(0, 0), one.width() - 1)
    painter.end()
    assert many.width() < one.width() * 0.6 and many.height() > one.height() * 2


def test_what_is_read_after_the_window_closed_is_dropped(host):
    reader, came = host.scale.reader, []
    reader.came.connect(came.append)
    host.viewer.stop_threads() if hasattr(host.viewer, "stop_threads") else host.viewer.stop()
    reader.ask("late", lambda: 1)
    reader._done.emit("later", 1)                           # it was being read when the window closed
    QTest.qWait(30)
    assert reader._pool is None and not came and not reader.has("late") and not reader.has("later")


def test_whats_new_finds_measure_in_browse_by_its_name(browse):
    assert browse.window.btn_b_measure is browse.measure.button
