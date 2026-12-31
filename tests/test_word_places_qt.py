# -*- coding: utf-8 -*-
"""Desktop Browse: a word of the text and its place on the image (desktop/word_places.py).

A real text pane and the real image view, with a service that answers as the position file would;
and the real Browse tab for the places it is called from.
"""
from __future__ import annotations

import os
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import QEvent, QPoint, QPointF, Qt
from PyQt6.QtGui import QFocusEvent, QMouseEvent, QPixmap
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QHBoxLayout, QSlider, QTextEdit

from tests.test_edit_mode_page_change_qt import answers, viewer as result_viewer  # noqa: F401  (fixtures)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID = "990000000010205171"
TEXT = "אבג  דהו\nזחט יכל\nמנס"


@pytest.fixture(autouse=True)
def _own_settings(monkeypatch):
    import genizah_core
    kept = {}
    monkeypatch.setattr(genizah_core, "load_app_config", lambda: dict(kept))
    monkeypatch.setattr(genizah_core, "save_app_config", kept.update)
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    from desktop import word_places
    from shared import word_positions_service
    monkeypatch.setattr(word_positions_service, "_on_when_unset", False)     # a Browse tab sets it for the process
    monkeypatch.setattr(word_places, "file_is_here", lambda: True)      # the fixtures' service has no file
    return kept


def _box(x, y, w, h):
    return ((x, y), (x + w, y), (x + w, y + h), (x, y + h))


def _overlay(provider="nli", aspect=2.0):
    from shared.word_positions import LINE, WORD, Mark
    from shared.word_positions_service import Overlay
    line = _box(0.1, 0.7, 0.8, 0.1)
    return Overlay(provider, "kraken", aspect, (
        Mark(0, 3, WORD, _box(0.7, 0.1, 0.2, 0.1)), Mark(5, 8, WORD, _box(0.4, 0.1, 0.2, 0.1)),
        Mark(9, 12, WORD, _box(0.7, 0.4, 0.2, 0.1)), Mark(17, 20, LINE, line)))


class _Service:
    def __init__(self, found):
        self.found, self.asked = found, []

    def overlays(self, *asked):
        self.asked.append(asked)
        return self.found if asked[3] == TEXT else []


def _viewer(count=2):
    from desktop.viewers import ManuscriptViewerWidget
    viewer = ManuscriptViewerWidget()
    viewer.active_list = viewer.images_nli = [{"url": "", "fl_id": str(n)} for n in range(count)]
    viewer.images_ext = []
    viewer.current_idx, viewer.current_source, viewer.external_provider = 1, "nli", ""
    viewer._current_meta = {"sys_id": SID}
    return viewer


def _pixmap(width=800, height=400):
    pixmap = QPixmap(width, height)
    pixmap.fill(Qt.GlobalColor.white)
    return pixmap


@pytest.fixture
def made(monkeypatch):
    from desktop import word_places
    from desktop.widgets import text_lines_to_html
    service = _Service([_overlay()])
    monkeypatch.setattr(word_places, "get_word_positions_service", lambda: service)
    edit, viewer = QTextEdit(), _viewer()
    edit.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    edit.setReadOnly(True)
    page = [SID, None, 2]
    places = word_places.WordPlaces(edit, viewer, lambda: tuple(page))
    edit.resize(500, 300)
    viewer.resize(900, 700)
    edit.show()
    viewer.show()

    def draw(text=TEXT):
        edit.setHtml(f"<div dir='rtl'>{text_lines_to_html(text)}</div>")
        places.show(text)
        asked = len(service.asked)
        QTest.qWait(60)
        return asked
    viewer.scroll_area.set_image(_pixmap())
    draw()
    yield SimpleNamespace(edit=edit, viewer=viewer, view=viewer.scroll_area, places=places, page=page,
                          service=service, draw=draw)
    places.stop()
    viewer.stop_threads()
    edit.close()
    viewer.close()


def _event(widget, kind, pos, button=Qt.MouseButton.NoButton):
    held = button if kind == QEvent.Type.MouseButtonPress else Qt.MouseButton.NoButton
    _APP.sendEvent(widget, QMouseEvent(kind, QPointF(pos), QPointF(widget.mapToGlobal(pos)), button, held,
                                       Qt.KeyboardModifier.NoModifier))


def _over_word(m, i):
    row, start, end, _ = m.places._rows[i]
    a, b = (m.edit.cursorRect(m.places._text_cursor(row, at, at)) for at in (start, end))
    return QPoint((a.left() + b.left()) // 2, a.center().y())


def _over_place(m, i, dy=0.0):
    polygon = m.places._rows[i][3].polygon
    u, v = (sum(p[k] for p in polygon) / len(polygon) for k in (0, 1))
    size = m.view._pixmap
    return m.view.mapFromScene(m.view._pixmap_item.mapToScene(QPointF(u * size.width(), (v + dy) * size.height())))


def _marked_text(m):
    from desktop.word_places import _OURS
    return [s.cursor.selectedText() for s in m.edit.extraSelections() if s.format.hasProperty(_OURS)]


def test_the_pane_drops_spaces_and_the_words_are_still_the_right_ones(made):
    assert made.edit.toPlainText() == "אבג דהו\nזחט יכל\nמנס"
    seen = []
    for i in range(3):
        _event(made.edit.viewport(), QEvent.Type.MouseMove, _over_word(made, i))
        seen += _marked_text(made)
    assert seen == ["אבג", "דהו", "זחט"]


@pytest.mark.parametrize("turn, zoom", [(0, 1), (90, 1.5), (180, 1), (270, 2), (33, 1.2)])
def test_a_place_on_the_turned_and_zoomed_image_marks_its_word(made, turn, zoom):
    made.viewer.slider_rotation.setValue(turn)
    made.view.scale(zoom, zoom)
    for i, word in enumerate(("אבג", "דהו", "זחט", "מנס")):
        made.places._mark([i])
        made.places._bring_image()
        at = _over_place(made, i)
        made.places._mark([])
        _event(made.view.viewport(), QEvent.Type.MouseMove, at)
        assert _marked_text(made) == [word]
        (item,) = made.places._shown.places
        assert item.path.contains(item.mapFromScene(made.view.mapToScene(at)))


def _drawn(made, look, i=0, scale=1.0):
    """The image pane with mark *i* shown as *look*, and without it."""
    made.view.resetTransform()
    made.view.scale(scale, scale)
    made.places._mark([])
    before = made.view.grab().toImage()
    made.places._mark([i])
    return made.view.grab().toImage(), before


def _look(monkeypatch, **choice):
    from desktop import word_place_mark, word_places
    from shared.word_positions import Look
    for module in (word_place_mark, word_places):
        monkeypatch.setattr(module, "look", lambda: Look(**choice))


def test_the_band_lightens_the_paper_and_keeps_the_ink(made, monkeypatch):
    from PyQt6.QtGui import QColor, QImage, QPainter
    from shared.word_positions import ENLARGE_NO
    _look(monkeypatch, enlarge=ENLARGE_NO)
    made.places._mark([0])
    (place,) = made.places._shown.places
    image = QImage(800, 400, QImage.Format.Format_ARGB32_Premultiplied)
    image.fill(QColor("#a58a6c"))
    painter = QPainter(image)
    painter.fillRect(600, 50, 20, 20, QColor("#1c1510"))            # ink of the word; the paper beside it, before the next
    place.paint(painter, None)
    painter.end()
    ink, paper, outside = (image.pixelColor(x, y).lightness() for x, y in ((610, 60), (520, 60), (610, 200)))
    assert paper > outside + 25
    assert ink < QColor("#1c1510").lightness() + 12
    assert outside == QColor("#a58a6c").lightness()


def test_a_small_word_grows_in_its_place_and_a_large_one_less(made, monkeypatch):
    _look(monkeypatch, enlarge="word", zoom=3.0)
    made.places._mark([0])
    (place,) = made.places._shown.places
    small, times = place.grown(0.3)
    assert times == 3.0 and small.contains(place.word.center())
    _, less = place.grown(1.8)
    assert 1.15 <= less < 3.0
    assert place.grown(6.0) is None                         # large already: only its border
    assert place._all.contains(small), "the image's edge does not cut it"


def test_an_enlarged_word_at_the_images_edge_stays_on_the_image(made, monkeypatch):
    _look(monkeypatch, enlarge="word")
    from shared.word_positions import WORD, Mark
    from shared.word_positions_service import Overlay
    made.service.found = [Overlay("nli", "kraken", 2.0, (Mark(0, 3, WORD, _box(0.93, 0.0, 0.07, 0.05)),))]
    made.draw("another text\n\n")
    made.draw()
    made.places._mark([0])
    (place,) = made.places._shown.places
    there, times = place.grown(1.0)
    assert times > 2 and place._all.contains(there)


def test_each_choice_draws_what_it_says(made, monkeypatch):
    from desktop.word_place_mark import LIT
    from shared.word_positions import ENLARGE_CORNER, ENLARGE_NO

    def lit(image):
        return sum(image.pixelColor(x, y) == LIT for x in range(image.width()) for y in range(0, image.height(), 3))
    _look(monkeypatch, enlarge=ENLARGE_NO)
    with_mark, without = _drawn(made, None)
    assert lit(with_mark) > 200 and not lit(without)        # the white paper takes the yellow as it is
    assert made.places._shown.corner is None and made.places._shown.places[0].grown(0.5) is None
    _look(monkeypatch, enlarge=ENLARGE_CORNER)
    _drawn(made, None)
    corner = made.places._shown.corner
    assert corner.isVisible() and made.places._shown.places[0].grown(0.5) is None
    word = made.view.mapFromScene(made.places._shown.places[0].middle())
    assert not corner.geometry().contains(word)
    made.places._mark([])
    assert corner.isHidden() and made.places._shown.corner is None
    _look(monkeypatch, enlarge="word", line=False)
    made.places._mark([0])
    assert made.places._shown.places[0].band is None and made.places._shown.places[0].grown(0.5)


def test_the_band_runs_along_the_words_own_line(made):
    made.places._mark([0])
    band = made.places._shown.places[0].band.boundingRect()
    assert band.left() < 0.4 * 800 and band.right() > 0.9 * 800         # both words of the first line
    assert band.bottom() < 0.3 * 400                                    # and not the next line's


def test_a_word_beside_it_from_another_line_of_the_text_is_not_in_the_band(made):
    from shared.word_positions import WORD, Mark
    from shared.word_positions_service import Overlay
    made.service.found = [Overlay("nli", "kraken", 2.0, (
        Mark(5, 8, WORD, _box(0.7, 0.1, 0.1, 0.1)), Mark(9, 12, WORD, _box(0.5, 0.1, 0.1, 0.1))))]
    made.draw("another text\n\n")
    made.draw()
    made.places._mark([0])
    assert made.places._shown.places[0].band.boundingRect().left() > 0.65 * 800


def test_the_choices_are_kept_and_the_marked_word_takes_them(made, _own_settings):
    from desktop.word_place_mark import look
    from shared.word_positions import ENLARGE_CORNER
    made.places._mark([0])
    menu = made.places.options.menu()
    assert menu.actions()[0].isChecked()                        # words are shown
    where = [a for a in menu.actions() if a.actionGroup()]
    assert [a.isChecked() for a in where] == [True, False, False]
    assert not menu.findChild(QSlider).isEnabled()              # nothing to enlarge yet
    where[2].trigger()
    assert look().enlarge == ENLARGE_CORNER and made.places._shown.corner is not None
    menu = made.places.options.menu()
    slider = menu.findChild(QSlider)
    assert slider.isEnabled()
    slider.setValue(slider.maximum())
    menu.actions()[-1].trigger()
    assert (look().zoom, look().line, look().enlarge) == (4.0, False, ENLARGE_CORNER)
    again = made.places.options.menu()
    assert [a.isChecked() for a in again.actions() if a.actionGroup()] == [False, False, True]
    assert again.findChild(QSlider).value() == slider.maximum() and not again.actions()[-1].isChecked()


def test_the_places_turn_with_an_image_that_is_upside_down(made):
    from PyQt6.QtGui import QColor, QPainter
    from shared.word_positions import WORD, Mark, turned_round
    from shared.word_positions_service import Overlay
    places = [_box(0.75, 0.1, 0.15, 0.08), _box(0.5, 0.1, 0.15, 0.08), _box(0.75, 0.3, 0.15, 0.08),
              _box(0.5, 0.3, 0.15, 0.08), _box(0.75, 0.5, 0.15, 0.08)]
    marks = tuple(Mark(at, at + 3, WORD, place) for at, place in zip((0, 5, 9, 13, 17), places))
    made.service.found = [Overlay("nli", "kraken", 2.0, marks)]
    made.draw("אחר")
    made.draw()

    def image(drawn):
        pixmap = _pixmap()
        painter = QPainter(pixmap)
        for m in drawn:
            (x, y), (x1, y1) = m.polygon[0], m.polygon[2]
            for u in range(round(min(x, x1) * 800), round(max(x, x1) * 800), 6):
                painter.fillRect(u, round(min(y, y1) * 400), 4, round(abs(y1 - y) * 400), QColor("#333333"))
        painter.end()
        made.view.set_image(pixmap)
        QTest.qWait(20)
        return tuple(row[3] for row in made.places._rows)
    upside_down = turned_round(marks)
    assert image(marks) == marks
    assert image(upside_down) == upside_down
    assert image(marks[:3] + upside_down[:3]) == () and made.places.button.isHidden()


def test_a_word_without_a_place_clears_the_mark_and_a_gap_keeps_it(made):
    first, second = _over_word(made, 0), _over_word(made, 1)
    row, _start, end, _ = made.places._rows[0]
    space = made.edit.cursorRect(made.places._text_cursor(row, end, end + 1))
    _event(made.edit.viewport(), QEvent.Type.MouseMove, first)
    _event(made.edit.viewport(), QEvent.Type.MouseMove, QPoint(space.left() + 1, second.y()))
    assert _marked_text(made) == ["אבג"]
    _event(made.edit.viewport(), QEvent.Type.MouseMove, _over_word(made, 2))
    row, _start, end, _ = made.places._rows[2]
    beyond = made.edit.cursorRect(made.places._text_cursor(row, end + 2, end + 2))
    _event(made.edit.viewport(), QEvent.Type.MouseMove, QPoint(beyond.left() - 3, beyond.center().y()))
    assert _marked_text(made) == []
    _event(made.edit.viewport(), QEvent.Type.MouseMove, first)
    assert made.places._shown.places
    _APP.sendEvent(made.edit.viewport(), QEvent(QEvent.Type.Leave))
    assert not made.places._shown.places and not _marked_text(made)


def test_the_find_boxs_marks_stay(made):
    find = QTextEdit.ExtraSelection()
    find.cursor = made.places._text_cursor(1, 0, 3)
    made.edit.setExtraSelections([find])
    _event(made.edit.viewport(), QEvent.Type.MouseMove, _over_word(made, 0))
    assert len(made.edit.extraSelections()) == 2
    made.places._mark([])
    assert [s.cursor.selectedText() for s in made.edit.extraSelections()] == ["זחט"]


def test_nothing_on_another_image_page_text_or_shape(made):
    def on():
        return bool(made.places._rows), not made.places.button.isHidden()

    assert on() == (True, True)
    made.viewer.current_idx = 0
    made.view.set_image(_pixmap())
    assert on() == (False, False)
    made.viewer.current_idx = 1
    made.view.set_image(_pixmap(800, 460))
    assert on() == (False, False)
    made.view.set_image(_pixmap(400, 200))       # the preview, before the sharp image
    assert on() == (True, True)
    made.view.set_image(None)
    assert on() == (False, False)
    made.view.set_image(_pixmap())
    made.viewer._current_meta = {"sys_id": "990000000020205171"}
    made.view.set_image(_pixmap())
    assert on() == (False, False)
    made.viewer._current_meta = {"sys_id": SID}
    made.view.set_image(_pixmap())
    assert on() == (True, True)
    made.edit.setPlainText("אבג דהו\nזחט יכל\nמנס\n\nנוסף")      # View All, drawn by something else
    assert on() == (False, False)


def test_the_answer_for_a_page_already_left_is_dropped(made):
    from desktop.word_places import Placed
    left = made.places._texts[0]
    made.page[2] = 1
    made.places.show("אחר")
    QTest.qWait(60)
    made.places._take(left, [Placed(left.pages[0], TEXT, {"nli": _overlay()}, range(3))])
    assert not any(text.placed for text in made.places._texts) and not made.places._rows


def test_the_same_text_drawn_again_is_not_looked_up_again(made):
    """Browse draws a page more than once as it opens; while the program starts, a lookup is slow."""
    before = len(made.service.asked)
    for _n in range(3):
        made.draw()
        assert made.places._rows and made.places.button.isVisible()
    assert len(made.service.asked) == before
    _event(made.edit.viewport(), QEvent.Type.MouseMove, _over_word(made, 0))
    assert made.places._active == [0]
    made.page[2] = 1        # the same words on another page are another question
    made.draw()
    assert len(made.service.asked) == before + 1


def test_a_text_drawn_again_while_it_is_looked_up_keeps_its_answer(made):
    made.draw("אחר")
    before = len(made.service.asked)
    for _n in range(3):     # faster than the answer
        made.edit.setHtml(made.edit.toHtml())
        made.places.show(TEXT)
    made.draw()
    assert made.places._rows and len(made.service.asked) == before + 1


def test_the_switch_says_what_it_is(made):
    """Off, it is the only sign that there is something to turn on."""
    from genizah_core import tr
    assert made.places.button.text() == tr("Words on image") and not made.places.button.icon().isNull()


def test_a_press_opens_the_menu_and_changes_nothing(made, _own_settings):
    from PyQt6.QtWidgets import QMenu
    made.places.button.show()
    made.places.button.click()
    (menu,) = made.places.button.findChildren(QMenu)
    assert menu.isVisible() and made.places.button.isChecked() and not _own_settings
    menu.close()


def test_the_switch_is_kept_and_editing_shows_nothing(made, _own_settings):
    made.places.options.menu().actions()[0].trigger()
    assert _own_settings == {"word_places": False} and not made.places.button.isChecked()
    _event(made.edit.viewport(), QEvent.Type.MouseMove, _over_word(made, 0))
    assert not made.places._active
    menu = made.places.options.menu()                           # nothing to choose while no word is shown
    assert [a.isEnabled() for a in (menu.actions()[2], menu.actions()[-1])] == [False, False]
    assert not menu.findChild(QSlider).isEnabled()
    menu.actions()[0].trigger()
    assert made.places.button.isChecked()
    made.edit.setReadOnly(False)
    _event(made.edit.viewport(), QEvent.Type.MouseMove, _over_word(made, 0))
    assert not made.places._active


def test_off_by_default_nothing_is_asked(made, monkeypatch):
    monkeypatch.delenv("WORD_POSITIONS_ENABLED")
    before = len(made.service.asked)
    made.draw("אחר")
    made.draw()
    assert len(made.service.asked) == before and made.places.button.isHidden()


def test_without_the_file_no_worker_is_started(made, monkeypatch, tmp_path):
    from desktop import word_places
    from shared import word_positions_service as wps
    monkeypatch.setattr(word_places, "file_is_here", wps.file_is_here)
    monkeypatch.setenv(wps.ENV_DB_PATH, str(tmp_path / "absent.db"))
    places, started = made.places, []
    monkeypatch.setattr(places._pool, "submit", started.append)
    places.show("a text")
    assert started == []
    (tmp_path / "absent.db").write_bytes(b"x")       # downloaded while the program runs
    places.show("a text")
    assert len(started) == 1


def test_the_program_shows_them_to_whoever_has_the_file_unless_switched_off(monkeypatch):
    from desktop import word_places
    from shared import word_positions_service as wps
    monkeypatch.setattr(wps, "_on_when_unset", False)
    monkeypatch.setattr(word_places, "WordPlaces", lambda *a: SimpleNamespace(button=None))
    monkeypatch.delenv("WORD_POSITIONS_ENABLED")
    assert not wps.word_positions_enabled()               # the website's default
    owner = SimpleNamespace(browse_text=None, browse_viewer=None, _browse_page_key=None)
    monkeypatch.setattr(word_places, "beside_line_numbers", lambda *a: None)
    word_places.browse_places(owner)
    assert wps.word_positions_enabled()
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "0")
    assert not wps.word_positions_enabled()


def test_the_keyboard_walks_the_words(made):
    def focus(kind, reason):
        _APP.sendEvent(made.edit, QFocusEvent(kind, reason))

    focus(QEvent.Type.FocusIn, Qt.FocusReason.MouseFocusReason)
    QTest.keyClick(made.edit, Qt.Key.Key_Left)
    assert not made.places._active, "the arrows are the pane's own after a click"
    focus(QEvent.Type.FocusIn, Qt.FocusReason.TabFocusReason)
    seen = []
    for key in (Qt.Key.Key_Left, Qt.Key.Key_Left, Qt.Key.Key_Down, Qt.Key.Key_End, Qt.Key.Key_Home):
        QTest.keyClick(made.edit, key)
        seen += _marked_text(made)
    assert seen == ["אבג", "דהו", "זחט", "מנס", "אבג"]
    QTest.keyClick(made.edit, Qt.Key.Key_Escape)
    assert not made.places._active


def test_a_click_brings_the_other_pane_to_the_word(made):
    font = made.edit.font()
    font.setPointSize(40)
    made.edit.setFont(font)
    made.edit.resize(500, 100)
    QTest.qWait(10)
    at = _over_place(made, 3)
    for kind in (QEvent.Type.MouseButtonPress, QEvent.Type.MouseButtonRelease):
        _event(made.view.viewport(), kind, at, Qt.MouseButton.LeftButton)
    row = made.edit.cursorRect(made.places._text_cursor(2, 0, 3))
    assert 0 <= row.top() < made.edit.viewport().height()
    assert made.edit.verticalScrollBar().value() > 0


def test_the_panes_can_be_destroyed_in_either_order(made, monkeypatch):
    """An error inside an event filter stops the process, so none may escape while a pane goes."""
    from PyQt6 import sip
    from desktop.word_places import WordPlaces
    raised, real = [], WordPlaces.eventFilter

    def watched(self, *args):
        try:
            return real(self, *args)
        except Exception as error:
            raised.append(error)
            return False
    monkeypatch.setattr(WordPlaces, "eventFilter", watched)
    for first in ("edit", "viewer"):
        edit, viewer = QTextEdit(), _viewer()
        places = WordPlaces(edit, viewer, lambda: (SID, None, 2))
        edit.show()
        viewer.show()
        sip.delete(edit if first == "edit" else viewer)
        for widget in (edit, viewer):
            if not sip.isdeleted(widget):
                port = widget.viewport() if widget is edit else widget.scroll_area.viewport()
                _event(port, QEvent.Type.MouseMove, QPoint(9, 9))
                viewer.stop_threads() if widget is viewer else None
                sip.delete(widget)
        places.stop() if not sip.isdeleted(places) else None
    assert not raised


def test_cambridges_own_image_is_the_pages_by_leaf_and_side(monkeypatch):
    from desktop.word_places import shown_provider
    from shared import nli_crossref_service as crossref
    viewer = _viewer()
    viewer.images_ext = viewer.active_list = [{"url": "", "folio_num": n} for n in range(4)]
    viewer.current_source, viewer.external_provider, viewer.current_idx = "ext", "cambridge", 3
    for answer, shown in (({"canvas_index": 3}, "cambridge"), ({"canvas_index": 1}, None), (None, None),
                          ({"degraded": True}, None)):      # by position alone: another leaf's, for all we know
        monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda *_a, _r=answer: _r)
        assert shown_provider(viewer, SID, 2) == shown
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda *_a: {"degraded": True})
    assert shown_provider(viewer, SID, 4) is None, "at the page's own place, and still not known to be its image"
    viewer.active_list[3]["is_nli_fallback"] = True
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda *_a: {"canvas_index": 3})
    assert shown_provider(viewer, SID, 2) is None
    assert shown_provider(viewer, SID, 4) is None, "an image put in for another page"
    viewer.close()


def test_a_katz_pages_image_is_the_scan_chosen_for_it():
    """By its id, not its place; NLI's list goes with the scans. Turning only the image leaves it."""
    from desktop.word_places import shown_provider
    viewer = _viewer()
    meta = {"sys_id": SID, "external_provider": "katz",
            "images_ext": [{"url": "", "fl_id": str(n)} for n in (10, 20, 30, 40)],
            "images_nli": [{"url": "", "fl_id": str(n)} for n in (10, 20, 30, 40)]}
    assert viewer.katz_place is None
    seen = []
    viewer.set_page = lambda index, _set=viewer.set_page: (seen.append(viewer.katz_place), _set(index))
    viewer.set_katz_page(meta, "40", 2)
    assert viewer.current_idx == 3 and shown_provider(viewer, SID, 2) == "katz"
    assert seen and set(seen) == {(SID, 2, 3)}, "known before the image is drawn"
    assert shown_provider(viewer, SID, 4) is None, "the scan at the place of page 4 is page 2's"
    viewer.current_idx = 1
    assert shown_provider(viewer, SID, 2) is None
    viewer.current_idx, viewer.current_source, viewer.active_list = 3, "nli", viewer.images_nli
    assert shown_provider(viewer, SID, 2) == "nli"
    viewer.set_katz_page(meta, "99", 9)     # no scan of it: NLI's own list
    assert viewer.external_provider != "katz" and shown_provider(viewer, SID, 9) is None
    viewer.set_katz_page({**meta, "images_ext": []}, "30", 1)
    assert viewer.current_idx == 2 and shown_provider(viewer, SID, 1) == "nli"
    viewer.load_images({**meta, "sys_id": "990000000020205171", "external_provider": "", "images_ext": []}, 1)
    assert shown_provider(viewer, "990000000020205171", 2) == "nli", "another manuscript's place says nothing of it"
    viewer.close()


def test_a_place_in_oxfords_list_is_no_page():
    from desktop.word_places import shown_provider
    viewer = _viewer()
    viewer.current_source, viewer.external_provider = "ext", "oxford"
    assert viewer.current_idx == 1 and shown_provider(viewer, SID, 2) is None
    viewer.external_provider = "jts"
    assert shown_provider(viewer, SID, 2) == "jts"
    viewer.close()


@pytest.mark.parametrize("raw, shown, columns", [
    ("אב  ג ", "אב ג", [0, 1, 2, 3, 3, 4, 4]), (" אב", "אב", [0, 0, 1, 2]), ("𐤀ב", "𐤀ב", [0, 2, 3]),
    ("אב", "אבג", None), ("אבג", "אב", None), ("אב", "אג", None), ("שׁב", "שב", None), ("", "", [0])])
def test_a_line_of_the_text_in_the_panes_own_columns(raw, shown, columns):
    from desktop.word_places import shown_columns
    assert shown_columns(raw, shown) == columns


# ── the real Browse tab ──────────────────────────────────────────────────────────────────────────

@pytest.fixture
def browse(monkeypatch):
    import genizah_app as app
    from desktop import word_places
    from PyQt6.QtWidgets import QMainWindow
    service = _Service([_overlay()])
    monkeypatch.setattr(word_places, "get_word_positions_service", lambda: service)
    w = app.GenizahGUI.__new__(app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.current_browse_sid, w.current_browse_p, w.current_browse_volume_ie = SID, 2, "IE7"
    w.browse_highlight_data, w.browse_highlight_pattern = [], None
    w.setCentralWidget(w.create_browse_tab())
    yield w, service
    w.browse_word_places.stop()
    w._pdf_render_worker.stop()
    w.browse_viewer.stop_threads()
    w.close()


def test_browse_asks_for_the_text_it_shows(browse):
    w, service = browse
    w._browse_display_version_text(TEXT)
    w._browse_display_pgp_text("מהדורה")
    QTest.qWait(80)
    assert service.asked == [(SID, "IE7", 2, TEXT), (SID, "IE7", 2, "מהדורה")]


def test_browse_asks_for_the_page_without_the_searchs_stars(browse):
    w, service = browse
    w.browse_original_page_text, w.browse_original_marked_text = TEXT, TEXT.replace("זחט", "*זחט*")
    w.browse_highlight_pattern = "זחט"
    w._browse_display_version_text(w.browse_original_marked_text)
    QTest.qWait(80)
    assert service.asked == [(SID, "IE7", 2, TEXT)]
    assert "*" not in w.browse_text.toPlainText()


@pytest.mark.parametrize("lang", ["he", "en"])
def test_the_buttons_are_beside_the_line_numbers_switch(monkeypatch, request, lang):
    """On its inner side: "#" stays at the edge, over the numbers it shows. "Where the readings differ" is between."""
    from desktop import browse_bars
    monkeypatch.setattr(browse_bars, "CURRENT_LANG", lang)
    w, _ = request.getfixturevalue("browse")
    places, differ, lines = w.browse_word_places, w.browse_reading_differences, w.btn_b_line_numbers
    row = lines.parentWidget().layout()
    assert places.button.isHidden() and differ.button.isHidden()
    assert places.button.parentWidget() is lines.parentWidget() is differ.button.parentWidget()
    last = row.count() - 1
    assert [row.indexOf(b) for b in (places.button, differ.button, lines)] == ([2, 1, 0] if lang == "he" else [last - 2, last - 1, last])


# ---- the Manuscript Viewer ----

@pytest.fixture
def dialog(monkeypatch, request):
    """The real Manuscript Viewer on a page whose text is TEXT, with that page's image on screen."""
    from desktop import word_places
    service = _Service([_overlay()])
    monkeypatch.setattr(word_places, "get_word_positions_service", lambda: service)
    dlg = request.getfixturevalue("result_viewer")
    dlg.texts[2] = TEXT
    dlg.load_page(offset=1)
    image = dlg.ms_viewer
    image.active_list = image.images_nli = [{"url": "", "fl_id": str(n)} for n in range(3)]
    image.images_ext, image.current_idx, image.current_source, image.external_provider = [], 1, "nli", ""
    image._current_meta = {"sys_id": dlg.current_sys_id}
    image.scroll_area.set_image(_pixmap())
    QTest.qWait(80)
    return dlg, service


def _pages_asked(service):
    return [(asked[2], asked[3]) for asked in service.asked]


def test_the_viewer_shows_the_words_of_its_page(dialog):
    dlg, service = dialog
    assert (dlg.current_sys_id, None, 2, TEXT) in service.asked
    places = dlg.rd_word_places
    assert len(places._rows) == 4 and not places.button.isHidden()
    places._mark([0])
    assert len(places._shown.places) == 1 and dlg.text_ms.extraSelections()


def test_the_viewer_asks_without_the_searchs_stars(dialog):
    """At the page, at a version chosen, and back at the automatic text."""
    dlg, service = dialog
    word = TEXT.split()[0]
    dlg.data["highlight_pattern"] = word
    for draw in (lambda: dlg.load_page(target=2),
                 lambda: dlg._rd_display_text(dlg._rd_original_marked_text),
                 lambda: dlg._rd_display_text(TEXT),
                 lambda: dlg._rd_display_pgp_text(TEXT)):
        dlg.rd_word_places.show("")             # a text the pane still has is not asked for again
        del service.asked[:]
        draw()
        QTest.qWait(80)
        assert set(_pages_asked(service)) == {(2, TEXT)}
        assert dlg.rd_word_places._rows and "*" not in dlg.text_ms.toPlainText()
    assert dlg._rd_original_marked_text != TEXT                     # the page was marked
    edition = word + " במהדורה"
    for draw in (dlg._rd_display_text, dlg._rd_display_pgp_text):
        dlg.rd_word_places.show("")
        del service.asked[:]
        draw(edition)
        QTest.qWait(80)
        assert _pages_asked(service) == [(2, edition)]


def test_another_page_of_the_viewer_has_no_places_of_the_last(dialog):
    dlg, _service = dialog
    dlg.load_page(offset=1)
    QTest.qWait(80)
    assert dlg.rd_word_places._rows == [] and dlg.rd_word_places.button.isHidden()


def test_a_text_being_edited_in_the_viewer_marks_nothing(dialog):
    dlg, _service = dialog
    assert dlg.rd_word_places._ready()
    dlg._rd_toggle_edit_mode()
    assert dlg._rd_edit_mode and not dlg.rd_word_places._ready()


def test_closing_the_viewer_stops_its_worker(dialog):
    dlg, _service = dialog
    dlg.close()
    with pytest.raises(RuntimeError):
        dlg.rd_word_places._pool.submit(int)


@pytest.mark.parametrize("lang", ["he", "en"])
def test_the_viewers_button_is_beside_the_line_numbers_switch(monkeypatch, request, lang):
    from desktop import browse_bars
    monkeypatch.setattr(browse_bars, "CURRENT_LANG", lang)
    dlg = request.getfixturevalue("result_viewer")
    places, lines = dlg.rd_word_places, dlg.btn_rd_line_numbers
    row = next(layout for layout in dlg.findChildren(QHBoxLayout) if layout.indexOf(lines) >= 0)
    last = row.count() - 1
    assert [row.indexOf(b) for b in (places.button, lines)] == ([1, 0] if lang == "he" else [last - 1, last])


def test_the_viewers_two_switches_show_that_they_are_on(request):
    """In the green the other switches have, and without it when off."""
    from collections import Counter
    from desktop import theme
    dlg = request.getfixturevalue("result_viewer")
    for button in (dlg.rd_word_places.button, dlg.btn_rd_line_numbers):
        button.show()
        button.resize(60, 30)
        ground = {}
        for on in (True, False):
            button.setChecked(on)
            seen = button.grab().toImage()
            ground[on] = Counter(seen.pixelColor(x, 15).name() for x in range(seen.width())).most_common(1)[0][0]
        assert ground[True] in {theme.shades(dark).toggle_on_bg.lower() for dark in (False, True)}
        assert ground[True] != ground[False]
