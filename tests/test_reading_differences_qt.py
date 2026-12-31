# -*- coding: utf-8 -*-
"""Desktop Browse: the words no other automatic reading has, and what the others have there
(desktop/reading_differences.py). Made-up words only."""
from __future__ import annotations

import os
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import QEvent, QPoint, QPointF, Qt
from PyQt6.QtGui import QMouseEvent, QTextCharFormat
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QLabel, QLineEdit, QTextBrowser, QVBoxLayout, QWidget

from tests.test_reading_differences import DICTA_TEXT, KRAKEN_TEXT, V08_TEXT

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
PAGE = ("990000000010205171", "IE1", 2)


@pytest.fixture(autouse=True)
def _own_settings(monkeypatch):
    import genizah_core
    kept = {}
    monkeypatch.setattr(genizah_core, "load_app_config", lambda: dict(kept))
    monkeypatch.setattr(genizah_core, "save_app_config", kept.update)
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.setenv("READING_DIFFERENCES_ENABLED", "1")
    return kept


class _Service:
    def __init__(self):
        self.asked, self.kraken = [], KRAKEN_TEXT

    def is_available(self):
        return True

    def readings(self, *page):
        self.asked.append(page)
        return [("nli", None, SimpleNamespace(origin="kraken", text=self.kraken))]


@pytest.fixture
def made(monkeypatch):
    from desktop import reading_differences
    from desktop.widgets import text_lines_to_html
    from shared import reading_differences as shared_part
    service = _Service()
    monkeypatch.setattr(shared_part, "get_word_positions_service", lambda: service)
    window = QWidget()
    edit, below = QTextBrowser(), QLineEdit()
    edit.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    column = QVBoxLayout(window)
    column.addWidget(edit)
    column.addWidget(below)
    pointed, held = [], []
    places = SimpleNamespace(at=None, point=lambda start, end: pointed.append((start, end)), current=lambda: places.at,
                             hold=lambda *of: held.append(of), cut=lambda *_of: None)
    at = SimpleNamespace(page=PAGE)
    marks = reading_differences.ReadingDifferences(edit, lambda: at.page, lambda: (V08_TEXT, DICTA_TEXT), places, window)
    column.insertWidget(1, marks.line)
    column.addWidget(marks.button)
    window.resize(600, 420)
    window.show()

    def draw(text=DICTA_TEXT, say=True):
        edit.setHtml(f"<div dir='rtl'>{text_lines_to_html(text)}</div>")
        if say:
            marks.show(text)
        for _ in range(40):
            QTest.qWait(10)
            if marks._pool._work_queue.empty() and (marks._differences is not None or not say):
                break
    draw()
    yield SimpleNamespace(window=window, edit=edit, below=below, marks=marks, service=service, draw=draw,
                          places=places, pointed=pointed, held=held, at=at)
    marks.stop()
    window.close()


def _marked(m):
    from desktop.widgets import KEPT_MARK
    return [(s.cursor.selectedText(), s.format.underlineStyle() == QTextCharFormat.UnderlineStyle.DotLine)
            for s in m.edit.extraSelections() if s.format.hasProperty(KEPT_MARK)]


def _press(m, i, widget=None):
    view = widget or m.edit.viewport()
    pos = QPointF(m.marks._rect(i).center()) if widget is None else QPointF(3, 3)
    for kind, held in ((QEvent.Type.MouseButtonPress, Qt.MouseButton.LeftButton), (QEvent.Type.MouseButtonRelease, Qt.MouseButton.NoButton)):
        _APP.sendEvent(view, QMouseEvent(kind, pos, QPointF(view.mapToGlobal(pos.toPoint())), Qt.MouseButton.LeftButton, held,
                                         Qt.KeyboardModifier.NoModifier))


def _said(m):
    """(a reading's name, its word) for each on the line."""
    from desktop.browse_bars import QuietLabel
    from PyQt6.QtWidgets import QLabel
    rows = m.marks.line.rows.flow
    said = [[rows.itemAt(k).widget().layout().itemAt(n).widget() for n in range(2)] for k in range(rows.count())]
    assert all(isinstance(name, QuietLabel) and isinstance(word, QLabel) for word, name in said)
    return [(name.full_text, word.text()) for word, name in said]


def test_the_same_text_is_compared_again_only_on_another_page(made):
    made.draw()                                 # the line numbers draw it again
    assert made.service.asked == [PAGE] and made.marks.button.isVisible()
    made.at.page = other = (PAGE[0], PAGE[1], 3)
    made.service.kraken = ""
    made.draw()
    assert made.service.asked == [PAGE, other] and not made.marks.button.isVisible()


def test_the_words_are_marked_until_the_reader_turns_it_off_and_the_choice_is_kept(made, _own_settings):
    assert made.marks.button.isVisible() and made.marks.button.isChecked() and _own_settings == {}
    assert _marked(made) == [("חדש", True), (" ", False), ("כלממ", True)]
    made.marks.button.click()
    assert _marked(made) == [] and _own_settings == {"reading_differences": False}
    made.marks.button.click()
    assert len(_marked(made)) == 3 and _own_settings == {"reading_differences": True}


def test_the_switch_of_the_feature_takes_the_button_away(made, monkeypatch):
    monkeypatch.setenv("READING_DIFFERENCES_ENABLED", "0")
    asked = len(made.service.asked)
    made.draw(V08_TEXT)
    assert not made.marks.button.isVisible() and len(made.service.asked) == asked


def test_a_text_that_is_no_automatic_reading_has_no_button(made):
    made.draw("אבגד הוזח\nיכל")
    assert not made.marks.button.isVisible() and _marked(made) == []


def test_another_text_drawn_in_the_pane_has_no_marks(made):
    """The Reading Desk and All pages draw in the same pane and say nothing here."""
    made.draw("משהו אחר", say=False)
    assert not made.marks.button.isVisible() and _marked(made) == []


def test_the_find_box_marks_over_ours_and_leaves_them(made):
    from desktop.widgets import apply_find_highlight
    ours = _marked(made)
    apply_find_highlight(made.edit, "הוזח")
    assert _marked(made) == ours and len(made.edit.extraSelections()) == len(ours) + 1
    apply_find_highlight(made.edit, "")
    assert _marked(made) == ours and len(made.edit.extraSelections()) == len(ours)


def test_a_press_on_a_marked_word_says_what_each_reading_has(made):
    from genizah_core import tr
    line = made.marks.line
    made.marks.button.click()
    _press(made, 0)
    assert not line.isVisible()                      # the marks are off
    made.marks.button.click()
    _press(made, 0)
    assert _said(made) == [("MiDRASH-Dicta", "חדש"), ("MiDRASH-v0.8, Kraken", f"<i>{tr('no word here')}</i>")]
    assert line.count.text() == "1 / 3" and line.isVisible()
    assert made.held == [made.marks._rows[0][:2]]        # the word stays marked on the image
    _press(made, 2)
    said = _said(made)
    assert said[0] == ("MiDRASH-Dicta", "כלממ")
    assert said[1][1].startswith("כלמ<span") and ">נ</span>" in said[1][1]
    assert not line.credit.isVisible()
    line.about.click()
    assert line.credit.isVisible() and "PP-OCRv6" in line.credit.text()


def test_next_goes_round_and_shows_each_word_on_the_image(made):
    _press(made, 2)
    made.marks.line.next.click()
    assert made.marks.line.count.text() == "1 / 3" and made.pointed == [made.marks._rows[0][:2]]
    made.marks.line.previous.click()
    assert made.marks.line.count.text() == "3 / 3"


def test_the_line_takes_its_room_from_the_text_and_the_word_stays_in_sight(made):
    """It covers nothing: under the text, inside the window, with the word chosen over it."""
    made.draw("\n".join([DICTA_TEXT] + [""] * 4), say=False)
    made.draw()
    whole = made.edit.height()
    for i in range(3):
        _press(made, i)
        line = made.marks.line
        assert line.geometry().top() > made.edit.geometry().bottom() and made.window.rect().contains(line.geometry())
        assert made.edit.height() + line.height() <= whole
        assert made.edit.viewport().rect().contains(made.marks._rect(i))
    made.marks.close()
    _APP.processEvents()
    assert made.edit.height() == whole


def test_the_arrows_stay_where_they_are_and_every_label_has_its_room(made):
    """They are pressed again and again: no word's length, and no missing word, moves them."""
    _press(made, 0)
    line, places = made.marks.line, set()
    for _ in range(4):
        _APP.processEvents()
        corner = line.next.mapTo(made.window, line.next.rect().bottomRight())
        places.add((corner.x(), corner.y()))
        for label in line.findChildren(QLabel):
            if label.isVisible():
                assert label.height() >= label.fontMetrics().height(), label.text()
        line.next.click()
    line.about.click()
    _APP.processEvents()
    corner = line.next.mapTo(made.window, line.next.rect().bottomRight())
    assert places == {(corner.x(), corner.y())}


@pytest.mark.parametrize("how", ["escape", "escape on the line", "unmarked", "closer", "text", "switch", "off", "hidden"])
def test_what_closes_the_line(made, how):
    _press(made, 0)
    line = made.marks.line
    assert line.isVisible()
    if how == "escape":
        QTest.keyClick(made.edit, Qt.Key.Key_Escape)
    elif how == "escape on the line":
        QTest.keyClick(line.next, Qt.Key.Key_Escape)
    elif how == "unmarked":
        _press(made, 0, made.edit.viewport())
    elif how == "closer":
        line.closer.click()
    elif how == "text":
        made.draw("אבגד")
    elif how == "switch":
        made.marks.button.click()
    elif how == "off":
        line.off.click()
        assert not made.marks.button.isChecked() and _marked(made) == []
    else:
        made.edit.hide()
    assert not line.isVisible() and made.held[-1] == (None,)


def test_the_line_stays_for_a_press_elsewhere(made):
    """The image's own buttons, say: the reader looks at the word there."""
    _press(made, 0)
    _press(made, 0, made.below)
    assert made.marks.line.isVisible()


def test_the_keyboard_opens_the_line_walks_and_gives_the_focus_back(made):
    made.window.activateWindow()
    made.edit.setFocus()
    made.places.at = made.marks._rows[1][0]
    line = made.marks.line
    QTest.keyClick(made.edit, Qt.Key.Key_Return)
    assert line.count.text() == "2 / 3"
    QTest.keyClick(line.next, Qt.Key.Key_Space)
    assert line.count.text() == "3 / 3"
    QTest.keyClick(line.next, Qt.Key.Key_Escape)
    assert not line.isVisible()


def test_the_pointer_is_a_hand_over_a_marked_word_only(made):
    from desktop.reading_desk_bar import LinkPointer
    LinkPointer(made.edit)
    view = made.edit.viewport()
    made.edit.viewport().removeEventFilter(made.marks)
    made.edit.viewport().installEventFilter(made.marks)       # as in Browse: installed after the links' own

    def over(pos):
        _APP.sendEvent(view, QMouseEvent(QEvent.Type.MouseMove, QPointF(pos), QPointF(view.mapToGlobal(pos)), Qt.MouseButton.NoButton,
                                         Qt.MouseButton.NoButton, Qt.KeyboardModifier.NoModifier))
        return view.cursor().shape()
    assert over(made.marks._rect(0).center()) == Qt.CursorShape.PointingHandCursor
    assert over(QPoint(3, view.height() - 3)) == Qt.CursorShape.IBeamCursor


def test_browse_shows_the_pages_own_text_to_both(monkeypatch):
    """V0.8 comes with its search hits between stars: the marks, like the places, are for the text itself."""
    from desktop import word_places
    seen = []
    shows = SimpleNamespace(show=seen.append)
    owner = SimpleNamespace(browse_word_places=shows, browse_reading_differences=shows,
                            browse_original_marked_text="אבג *דהו*", browse_original_page_text="אבג דהו")
    word_places.show_browse_text(owner, "אבג *דהו*")
    word_places.show_browse_text(owner, "זחט")
    assert seen == ["אבג דהו", "אבג דהו", "זחט", "זחט"]


def test_the_window_makes_and_stops_them():
    """The main window's own lines: made after the word places, which show the word; stopped with them."""
    from pathlib import Path
    source = (Path(__file__).resolve().parents[1] / "genizah_app.py").read_text(encoding="utf-8")
    made = "self.browse_word_places, self.browse_reading_differences = reading_differences.browse_marks(self)"
    assert source.index("self.browse_viewer = ManuscriptViewerWidget()") < source.index(made)
    closing = source[source.index("def closeEvent(self, event):"):]
    assert "reading_differences.stop_browse(self)" in closing


def test_the_program_stops_both_marks_and_may_have_neither():
    from desktop import reading_differences
    stopped = []
    owner = SimpleNamespace(browse_word_places=SimpleNamespace(stop=lambda: stopped.append("places")),
                            browse_reading_differences=SimpleNamespace(stop=lambda: stopped.append("differences")))
    reading_differences.stop_browse(owner)
    reading_differences.stop_browse(SimpleNamespace())          # it closes before Browse was made
    assert stopped == ["places", "differences"]
