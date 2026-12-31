# -*- coding: utf-8 -*-
"""Browse: the words of the automatic reading on show that no other reading of the page has, marked; a
press on one shows the others.

The desktop's side of ``shared/reading_differences.py``, which says what a mark means; the website's is
``web/components/reading_differences.py`` with ``web/static/js/reading_differences.js``. The text is not
changed: a mark is an extra selection, which the "Find in text" box keeps under its own. The marks are on
(``MARKED_AT_FIRST``) until the reader turns them off; the choice is kept. What the readings have stands on one
line under the text (``ReadingsLine``), which gives it the room: nothing is covered.

Fail closed: the pane must have the lines of the text the marks are for.
"""
from __future__ import annotations

import html
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QPoint, QRect, Qt, pyqtSignal
from PyQt6.QtGui import QColor, QFont, QPainter, QPalette, QPixmap, QTextCharFormat, QTextCursor
from PyQt6.QtWidgets import QApplication, QGridLayout, QLabel, QPushButton, QTextEdit, QVBoxLayout, QWidget

import genizah_core  # its load/save, looked up when called (tests patch them there)
from desktop import theme
from desktop.browse_bars import QuietLabel, beside_line_numbers, flat
from desktop.reading_desk_bar import PRESSABLE
from desktop.widgets import KEPT_MARK
from desktop.widgets.flow_layout import FlowWidget
from desktop.widgets.icons import set_icon
from desktop.word_places import WordPlaces, browse_places, document_lines, shown_columns
from genizah_core import tr
from shared.new_readings import name_of
from shared.reading_differences import (ABSENT, MARKED_AT_FIRST, NO_LINE, Difference, Differences, card_rows,
                                        page_differences, reading_differences_enabled)
from shared.word_positions import line_columns
from shared.word_positions_service import kraken_credit

logger = logging.getLogger("genizah." + __name__)

SETTING = "reading_differences"
# As on the website: the letters that differ; the line under a word, paler; a missing word's place; the word chosen.
_TONE, _TONE_DARK, _GAP, _CHOSEN = "#b45309", "#fbbf24", "#40f59e0b", "#60f59e0b"
_PALE, _PALE_DARK = "#99b45309", "#80fbbf24"
_HIGH, _MOST = 4.2, 11.5                              # the word's image, in lines of the program's text


def _tone() -> str:
    return _TONE_DARK if theme.is_dark(QApplication.palette()) else _TONE


def _pale() -> str:
    return _PALE_DARK if theme.is_dark(QApplication.palette()) else _PALE


class ReadingsLine(QWidget):
    """Under the text: the word marked, cut from the image, what each automatic reading has for it, and the way to
    the next one. The arrows stay in its corner, whatever the word's length: they are pressed again and again."""

    def __init__(self, walk: Callable[[int], None], off: Callable[[], None], close: Callable[[], None]):
        super().__init__()
        self.setAccessibleName(tr("The word in each automatic reading"))
        self.hide()
        self._close = close
        self.picture, self.rows, self.count = QLabel(), FlowWidget(margin=0, h_spacing=14, v_spacing=4), QLabel()
        he = self.isRightToLeft()
        self.previous = flat(QPushButton(), "chevron_right" if he else "chevron_left", tip=tr("Previous marked word"))
        self.next = flat(QPushButton(), "chevron_left" if he else "chevron_right", tip=tr("Next marked word"))
        self.about = flat(QPushButton(), "info", tip=tr("About the readings"))
        self.off = flat(QPushButton(), "visibility_off", tip=tr("Turn the marks off"))
        self.closer = flat(QPushButton(), "close", tip=tr("Close"))
        self.count.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.count.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        # Qt lays a text out by its first letter, and this one begins with a name in Latin letters.
        said = html.escape(kraken_credit(tr)).replace("\n", "<br>")
        self.credit = QLabel(f'<div dir="{"rtl" if he else "ltr"}">{said}</div>')
        self.credit.setWordWrap(True)
        self.credit.hide()
        theme.follow_text_size(self.credit, -0.75)
        self.previous.clicked.connect(lambda: walk(-1))
        self.next.clicked.connect(lambda: walk(1))
        self.about.clicked.connect(lambda: self.credit.setVisible(self.credit.isHidden()))
        self.off.clicked.connect(lambda: off())
        self.closer.clicked.connect(lambda: close())
        foot = QGridLayout()
        foot.setSpacing(0)
        for at, part in enumerate((self.previous, self.count, self.next, self.about, self.off, self.closer)):
            foot.addWidget(part, at // 3, at % 3)
        whole = QGridLayout(self)
        whole.setContentsMargins(6, 4, 6, 2)
        whole.setHorizontalSpacing(10)
        whole.setVerticalSpacing(4)
        whole.setColumnStretch(1, 1)
        whole.addWidget(self.credit, 0, 0, 1, 3)
        whole.addWidget(self.picture, 1, 0)
        whole.addWidget(self.rows, 1, 1, Qt.AlignmentFlag.AlignVCenter)
        whole.addLayout(foot, 1, 2, Qt.AlignmentFlag.AlignBottom)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        painter = QPainter(self)
        painter.fillRect(self.rect(), self.palette().color(QPalette.ColorRole.Base))
        painter.setPen(QColor(theme.shades(theme.is_dark(self.palette())).disabled_border))
        painter.drawLine(0, 0, self.width(), 0)

    def event(self, event: QEvent) -> bool:
        """Esc closes the line: the key comes here from its buttons, not to a shortcut of the window."""
        if event.type() in (QEvent.Type.ShortcutOverride, QEvent.Type.KeyPress) and event.key() == Qt.Key.Key_Escape:
            event.accept()
            if event.type() == QEvent.Type.KeyPress:
                self._close()
            return True
        return super().event(event)

    def room(self) -> tuple[int, int]:
        """The word's image: at most so high, and so wide."""
        line = self.fontMetrics().height()
        return round(_HIGH * line), round(_MOST * line)

    def say(self, rows: list, at: int, count: int, font: Any, picture: Optional[QPixmap]) -> None:
        """*rows*: ``card_rows``; *font*: the text pane's own, in the size of a heading."""
        while self.rows.flow.count():
            part = self.rows.flow.takeAt(0).widget()
            part.hide()
            part.deleteLater()
        letters, none = QFont(font), {ABSENT: tr("no word here"), NO_LINE: tr("line not found")}
        letters.setPointSizeF(theme.text_pt(8))
        for names, state, parts in rows:
            word = QLabel()
            if state in none:
                word.setText(f"<i>{html.escape(none[state])}</i>")
            else:
                word.setText("".join(f'<span style="color: {_tone()}">{html.escape(piece)}</span>' if new else html.escape(piece)
                                     for piece, new in parts))
                word.setFont(letters)
            word.setTextFormat(Qt.TextFormat.RichText)
            name = QuietLabel(", ".join(names), whole=True)
            theme.follow_text_size(name, -0.75)
            reading = QWidget()
            column = QVBoxLayout(reading)
            column.setContentsMargins(0, 0, 0, 0)
            column.setSpacing(0)
            for part in (word, name):       # both begin at the side the line is read from
                part.setAlignment(Qt.AlignmentFlag.AlignAbsolute | Qt.AlignmentFlag.AlignVCenter
                                  | (Qt.AlignmentFlag.AlignRight if self.isRightToLeft() else Qt.AlignmentFlag.AlignLeft))
                column.addWidget(part)
            self.rows.add_widget(reading)
            reading.show()                  # a line on screen measures only what is shown already
        self.setMinimumHeight(self.room()[0] + 10)       # the same for most words: the text over it is still
        self.picture.setVisible(picture is not None)
        if picture is not None:
            self.picture.setPixmap(picture)
        self.count.setText(f"{at + 1} / {count}")
        self.count.setMinimumWidth(self.count.fontMetrics().horizontalAdvance(f" {count} / {count} "))


class ReadingDifferences(QObject):
    """The marks of Browse's text pane. *page* gives (sys_id, volume, page); *readings* the page's own text,
    its newer reading and what that is called; *places*, ``desktop/word_places.py``'s, shows where a word is on the image."""

    _found = pyqtSignal(int, object)

    def __init__(self, edit: QTextEdit, page: Callable[[], tuple], readings: Callable[[], tuple[str, ...]], places: Any,
                 parent: Optional[QObject] = None):
        super().__init__(parent or edit)
        self._edit, self._page, self._readings, self._places = edit, page, readings, places
        self._asked = 0                                # counts the texts shown
        self._text: Optional[str] = None
        self._of: Optional[tuple] = None               # the text, its page and the page's readings
        self._differences: Optional[Differences] = None
        self._rows: list[tuple[int, int, Difference]] = []       # each mark's place in the pane, in Qt's units
        self._at = -1                                  # the mark the line is on
        self._pressed: Any = None
        self._back: Any = None                         # what had the keyboard before the line
        self.line = ReadingsLine(self.walk, lambda: self.button.setChecked(False), self.close)      # under *edit*
        name = tr("Where the readings differ")
        self.button = QPushButton()
        set_icon(self.button, "difference")
        self.button.setCheckable(True)
        self.button.setChecked(bool((genizah_core.load_app_config() or {}).get(SETTING, MARKED_AT_FIRST)))
        self.button.setAccessibleName(name)
        self.button.setToolTip("\n".join([
            name, tr("Underlined: no other automatic reading of this page has the word. It may still be right."),
            tr("Press a marked word to see the other readings.")]))
        self.button.toggled.connect(self._switched)
        self.button.hide()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="reading-differences")
        self._found.connect(self._take)
        for widget in (edit, edit.viewport()):
            widget.installEventFilter(self)
        edit.viewport().setMouseTracking(True)
        edit.textChanged.connect(self._look)           # the pane drawn by something else: no marks

    # ---- the text on show ----

    def show(self, text: str) -> None:
        """The pane shows *text* now. The same text of the same page drawn again (the line numbers) keeps its marks."""
        page, readings = self._page(), self._readings()
        same = text and (text, page, readings) == self._of
        if not same:
            self._of, self._text, self._differences = (text, page, readings), text, None
            self._asked += 1
        self._look()
        if same:
            return
        if not text or text not in readings[:2] or not reading_differences_enabled():
            return
        asked = self._asked

        def find() -> None:
            found = None
            try:
                if asked == self._asked:
                    found = page_differences(*page, text, *readings)
            except Exception:
                logger.warning("reading differences failed for %s p. %s", page[0], page[2], exc_info=True)
            try:
                self._found.emit(asked, found)
            except (RuntimeError, AttributeError):        # the window closed meanwhile
                pass
        self._pool.submit(find)

    def stop(self) -> None:
        self._asked += 1
        self.close()
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _take(self, asked: int, found: Optional[Differences]) -> None:
        if asked == self._asked:
            self._differences = found
            self._look()

    def _look(self) -> None:
        """The marks of the text the pane has now."""
        if sip.isdeleted(self._edit):
            return
        self._rows = []
        self.close()
        placed = self._places_in_pane() if self._differences is not None else None
        self._rows = placed or []
        self.button.setVisible(placed is not None)
        self._draw()

    def _places_in_pane(self) -> Optional[list[tuple[int, int, Difference]]]:
        raw, shown = self._text.split("\n"), document_lines(self._edit.document())
        if len(raw) != len(shown):
            return None
        columns = [shown_columns(line, there) for line, (_at, there) in zip(raw, shown)]
        if any(c is None for c in columns):
            return None
        return [(shown[row][0] + columns[row][start], shown[row][0] + columns[row][end], word)
                for row, start, end, word in line_columns(self._text, self._differences.words)
                if columns[row][end] > columns[row][start]]

    def _ready(self) -> bool:
        return bool(self._rows) and self.button.isChecked() and self._edit.isReadOnly()

    def _switched(self, on: bool) -> None:
        genizah_core.save_app_config({SETTING: on})
        if not on:
            self.close()
        self._draw()

    def _draw(self) -> None:
        ours = []
        for i, (start, end, word) in enumerate(self._rows if self.button.isChecked() else ()):
            choice = QTextEdit.ExtraSelection()
            choice.cursor = self._cursor(start, end)
            if i == self._at:
                choice.format.setBackground(QColor(_CHOSEN))
            elif word.missing:
                choice.format.setBackground(QColor(_GAP))
            if not word.missing:
                choice.format.setUnderlineStyle(QTextCharFormat.UnderlineStyle.DotLine)
                choice.format.setUnderlineColor(QColor(_pale()))
            choice.format.setProperty(KEPT_MARK, True)
            ours.append(choice)
        others = [s for s in self._edit.extraSelections() if not s.format.hasProperty(KEPT_MARK)]
        self._edit.setExtraSelections(ours + others)

    def _cursor(self, start: int, end: int) -> QTextCursor:
        cursor = QTextCursor(self._edit.document())
        cursor.setPosition(start)
        cursor.setPosition(end, QTextCursor.MoveMode.KeepAnchor)
        return cursor

    # ---- the line under the text ----

    def _rect(self, i: int) -> QRect:
        """The word in the pane's own pixels; one broken over two rows: its first letter."""
        start, end, _word = self._rows[i]
        a, b = (self._edit.cursorRect(self._cursor(at, at)) for at in (start, end))
        if a.top() != b.top():
            b = a
        return QRect(min(a.left(), b.left()), a.top(), abs(a.left() - b.left()) + 1, a.height())

    def _under(self, pos: QPoint) -> int:
        at = self._edit.cursorForPosition(pos).position()
        for i, (start, end, _word) in enumerate(self._rows):
            if start <= at <= end:
                a, b = (self._edit.cursorRect(self._cursor(x, x)) for x in (start, end))
                if a.top() != b.top() and a.top() <= pos.y() <= b.bottom() or self._rect(i).adjusted(-1, 0, 1, 0).contains(pos):
                    return i
        return -1

    def open(self, i: int, keyboard: bool = False) -> None:
        """The line, on the mark *i*. *keyboard*: it takes the focus, and gives it back when it closes."""
        if keyboard:
            self._back = self._edit
        self._at = i
        start, end, word = self._rows[i]
        picture = self._places.cut(start, end, *self.line.room()) if self._places is not None else None
        self.line.say(card_rows(self._differences, word, self._text), i, len(self._rows), self._edit.document().defaultFont(),
                      picture)
        self.line.show()
        if self._places is not None:
            self._places.hold(start, end)
        self._draw()
        around = self._edit.parentWidget()
        if around is not None and around.layout() is not None:
            around.layout().activate()              # the text is shorter now
        self._in_sight(i)
        if keyboard:
            self.line.next.setFocus(Qt.FocusReason.ShortcutFocusReason)

    def _in_sight(self, i: int) -> None:
        rect, height, bar = self._rect(i), self._edit.viewport().height(), self._edit.verticalScrollBar()
        if rect.top() < 8 or rect.bottom() > height - 8:
            bar.setValue(bar.value() + rect.top() - height // 3)

    def walk(self, by: int) -> None:
        """The line goes to the mark *by* places on, round the page's ends; the text and the image follow."""
        self._go((self._at + by) % len(self._rows))

    def _go(self, i: int, keyboard: bool = False) -> None:
        self._in_sight(i)
        if self._places is not None:
            self._places.point(*self._rows[i][:2])
        self.open(i, keyboard)

    def close(self) -> None:
        was, back, self._at, self._back = self._at, self._back, -1, None
        if was < 0 or sip.isdeleted(self.line):
            return
        focus = QApplication.focusWidget()
        held = focus is not None and self.line.isAncestorOf(focus)
        self.line.hide()
        if self._places is not None:
            self._places.hold(None)
        if self._rows and not sip.isdeleted(self._edit):
            self._draw()
        if held and back is not None and not sip.isdeleted(back):
            back.setFocus(Qt.FocusReason.ShortcutFocusReason)

    # ---- the pointer and the keys ----

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        kind = event.type()
        if sip.isdeleted(self._edit):
            return False
        if watched is self._edit:
            if self._at >= 0 and kind in (QEvent.Type.ShortcutOverride, QEvent.Type.KeyPress) and event.key() == Qt.Key.Key_Escape:
                event.accept()              # the key comes here, not to a shortcut of the window
                if kind == QEvent.Type.KeyPress:
                    self.close()
                return True
            if (kind == QEvent.Type.KeyPress and event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter)
                    and event.modifiers() in (Qt.KeyboardModifier.NoModifier, Qt.KeyboardModifier.KeypadModifier)
                    and self._ready()):
                self._go((self._at + 1) % len(self._rows) if self._at >= 0 else self._from_here(), keyboard=True)
                return True
            if kind == QEvent.Type.Hide:
                self.close()
        elif watched is self._edit.viewport():
            if kind == QEvent.Type.MouseButtonPress:
                self._pressed = event.position().toPoint()
            elif kind == QEvent.Type.MouseMove and event.buttons() == Qt.MouseButton.NoButton:
                self._point(self._ready() and self._under(event.position().toPoint()) >= 0)
            elif kind == QEvent.Type.MouseButtonRelease and event.button() == Qt.MouseButton.LeftButton and self._ready():
                pos, was, self._pressed = event.position().toPoint(), self._pressed, None
                if was is not None and (pos - was).manhattanLength() <= QApplication.startDragDistance():
                    i = self._under(pos)
                    self.open(i) if i >= 0 else self.close()
        return False

    def _point(self, on: bool) -> None:
        view = self._edit.viewport()
        if on != bool(view.property(PRESSABLE)):
            view.setProperty(PRESSABLE, on)
            view.setCursor(Qt.CursorShape.PointingHandCursor if on else Qt.CursorShape.IBeamCursor)

    def _from_here(self) -> int:
        """The mark the keyboard opens: at the word walked to or pressed, else the first in sight."""
        at = self._places.current() if self._places is not None else None
        if at is None:
            at = self._edit.cursorForPosition(QPoint(self._edit.viewport().width() - 1, 1)).position()
        return next((i for i, (_start, end, _word) in enumerate(self._rows) if end > at), 0)


# ---- Browse (genizah_app.py) ----

def browse_marks(owner: Any) -> tuple[WordPlaces, ReadingDifferences]:
    """Both marks of Browse's text: the words' places on the image, and where the readings differ, whose button
    stands beside "#", the line numbers' switch."""
    places = browse_places(owner)

    def readings() -> tuple[str, ...]:
        held = getattr(owner.browse_version_combo, "page_reading", None)
        own = getattr(owner, "browse_original_page_text", None) or ""
        return (own, "") if not held else ("" if held.reading.get("only") else own, held.reading["text"],
                                           name_of(held.reading))

    differences = ReadingDifferences(owner.browse_text, owner._browse_page_key, readings, places, owner)
    owner.btn_b_reading_differences = differences.button          # What's New points at it (shared/whats_new_stops.py)
    beside_line_numbers(owner, differences.button)
    column = owner.browse_text.parentWidget().layout()
    column.insertWidget(column.indexOf(owner.browse_text) + 1, differences.line)
    before = owner.browse_text                      # Tab goes from the text to the line
    line = differences.line
    for button in (line.previous, line.next, line.about, line.off, line.closer):
        QWidget.setTabOrder(before, button)
        before = button
    return places, differences


def stop_browse(owner: Any) -> None:
    """The program closes: nothing more is looked up."""
    for name in ("browse_word_places", "browse_reading_differences"):
        marks = getattr(owner, name, None)
        if marks is not None:
            marks.stop()
