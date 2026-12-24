# -*- coding: utf-8 -*-
"""Browse: a word of the text shows its place on the image, and a place its word.

The desktop's side of ``shared/word_positions_service.py``; the website's is
``web/components/word_positions.py`` with ``web/static/js/word_positions.js``, and both follow the
same rules (``shared/word_positions.py``). ``WordPlaces`` watches a text pane and an image viewer it
did not make and changes neither: the word is an extra selection, the place a polygon laid on the
image's own item, which turns and zooms with it.

Fail closed: the pane must have the lines of the text the places are for, and the image on screen
must be the page's, from a provider with places, in the proportions they were made for.
"""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from math import hypot
from typing import Any, Callable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QPointF, Qt, pyqtSignal
from PyQt6.QtGui import QColor, QImage, QPainter, QPainterPath, QPen, QTextCharFormat, QTextCursor
from PyQt6.QtWidgets import QApplication, QGraphicsPathItem, QPushButton, QTextEdit

import genizah_core  # its load/save, looked up when called (tests patch them there)
from desktop.browse_bars import beside_line_numbers
from desktop.widgets.icons import set_icon
from genizah_core import tr
from shared.word_positions import WORD, Row, aspect_agrees, line_columns, marks_at, next_mark, standing, turned_round
from shared.word_positions_service import FGP, Overlay, get_word_positions_service, word_positions_enabled

logger = logging.getLogger("genizah." + __name__)

SETTING = "word_places"
_OURS = QTextCharFormat.Property.UserProperty + 77      # tells our selection from the find box's
_EDGE, _MARKER, _PALE_MARKER = "#e08a00", "#ffe98a", "#fff3c4"       # as on the website
_WORD_GROUND, _WORD_INK = "#ffd84d", "#111827"
_MOVES = {Qt.Key.Key_Left: "next", Qt.Key.Key_Right: "previous", Qt.Key.Key_Up: "up",
          Qt.Key.Key_Down: "down", Qt.Key.Key_Home: "first", Qt.Key.Key_End: "last"}
_EVENTS = {QEvent.Type.MouseMove, QEvent.Type.MouseButtonPress, QEvent.Type.MouseButtonRelease, QEvent.Type.Leave,
           QEvent.Type.FocusIn, QEvent.Type.FocusOut, QEvent.Type.KeyPress}
_BY_KEYBOARD = (Qt.FocusReason.TabFocusReason, Qt.FocusReason.BacktabFocusReason,
                Qt.FocusReason.ShortcutFocusReason)


def _units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def document_lines(document: Any) -> list[tuple[int, str]]:
    """(position in Qt's units, text) of every line of a text pane: a ``<br>`` ends a line inside
    a block."""
    lines, block = [], document.begin()
    while block.isValid():
        at = block.position()
        for part in block.text().split("\u2028"):
            lines.append((at, part))
            at += _units(part) + 1
        block = block.next()
    return lines


def shown_columns(raw: str, shown: str) -> Optional[list[int]]:
    """Where each character of a line of the text stands in the pane's line, in Qt's units (one more
    than its characters: the end); None when the pane shows another line. Rich text drops the spaces
    at a line's ends and all but one in a row."""
    at, unit, columns = 0, 0, []
    for c in raw:
        columns.append(unit)
        if at < len(shown) and (shown[at] == c or (c.isspace() and shown[at] == " ")):
            unit += _units(c)
            at += 1
        elif not c.isspace():
            return None
    columns.append(unit)
    return columns if at == len(shown) else None


def shown_provider(viewer: Any, sys_id: str, p_num: int) -> Optional[str]:
    """Whose image of this page is on screen; None when it is another page's, or cannot be told."""
    try:
        entry = viewer.active_list[viewer.current_idx]
    except (AttributeError, IndexError, TypeError):
        return None
    meta = getattr(viewer, "_current_meta", None) or {}
    if str(meta.get("sys_id") or "") != str(sys_id) or entry.get("is_nli_fallback"):
        return None
    provider, katz = viewer.external_provider or None, viewer.katz_place
    if provider == "katz" or (katz and str(katz[0]) == str(sys_id)):
        # Its image is chosen by id, and NLI's list goes with the scans.
        if not katz or (str(katz[0]), *katz[1:]) != (str(sys_id), p_num, viewer.current_idx):
            return None
        return "nli" if viewer._showing_nli_image() else provider
    if viewer._showing_nli_image():
        return "nli" if viewer.current_idx == p_num - 1 else None
    if provider == "oxford":                # its list is the whole part's: a place in it is no page
        return None
    if provider == "cambridge":
        from shared.nli_crossref_service import resolve_cambridge_canvas_for_page
        found = resolve_cambridge_canvas_for_page(sys_id, p_num - 1, viewer.active_list) or {}
        return provider if found.get("canvas_index") == viewer.current_idx else None
    return provider if viewer.current_idx == p_num - 1 else None


def credit(overlay: Overlay) -> str:
    return tr("Word places: Friedberg Genizah Project") if overlay.origin == FGP \
        else tr("Word places: Kraken, with the PP-OCRv6 model")


def rounded(points: list[QPointF]) -> QPainterPath:
    """The outline of a place with its corners rounded (``rounded`` in word_positions.js)."""
    after = points[1:] + points[:1]
    area = abs(sum(p.x() * q.y() - q.x() * p.y() for p, q in zip(points, after))) / 2
    length = sum(hypot(q.x() - p.x(), q.y() - p.y()) for p, q in zip(points, after))
    radius = 0.6 * area / length if length else 0.0

    def toward(p: QPointF, q: QPointF) -> QPointF:
        far = hypot(q.x() - p.x(), q.y() - p.y())
        return p + (q - p) * (min(radius / far, 0.5) if far else 0.0)
    path = QPainterPath()
    for i, (p, q) in enumerate(zip(points, after)):
        start = toward(p, points[i - 1])
        path.lineTo(start) if i else path.moveTo(start)
        path.quadTo(p, toward(p, q))
    path.closeSubpath()
    return path


class _Place(QGraphicsPathItem):
    """A place on the image, as with a highlighter pen: the paper takes the colour and the ink stays
    dark. A thin edge keeps it in sight on a dark image, where the colour does not show."""

    def __init__(self, path: QPainterPath, word: bool, parent: Any) -> None:
        super().__init__(path, parent)
        pen = QPen(QColor(_EDGE), 1.5, Qt.PenStyle.SolidLine if word else Qt.PenStyle.DashLine)
        pen.setCosmetic(True)       # the same line at every zoom
        self.setPen(pen)
        self.setBrush(QColor(_MARKER if word else _PALE_MARKER))

    def paint(self, painter: Any, option: Any, widget: Any = None) -> None:
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_Multiply)
        painter.fillPath(self.path(), self.brush())
        painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_SourceOver)
        painter.strokePath(self.path(), self.pen())


class WordPlaces(QObject):
    """The places of one text pane and one viewer. *page* gives (sys_id, volume, page) on show."""

    _found = pyqtSignal(int, object)

    def __init__(self, edit: QTextEdit, viewer: Any, page: Callable[[], tuple], parent: Optional[QObject] = None):
        super().__init__(parent or edit)
        self._edit, self._viewer, self._page = edit, viewer, page
        self._view = viewer.scroll_area
        self._asked, self._text, self._key = 0, "", (None, None, None)
        self._overlays: dict[str, Overlay] = {}
        self._rows: list[Row] = []
        self._lines: list[int] = []        # where each line of the pane starts
        self._active: list[int] = []
        self._cursor, self._keys = -1, False
        self._pressed: Any = None
        self._items: list[_Place] = []
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="word-places")
        self._found.connect(self._take)
        self.button = QPushButton()
        set_icon(self.button, "highlight_alt", label=False)
        self.button.setAccessibleName(tr("Show words on the image"))
        self.button.setCheckable(True)
        self.button.setChecked(bool((genizah_core.load_app_config() or {}).get(SETTING, True)))
        self.button.clicked.connect(self._switched)
        self.button.hide()
        for widget in (edit, edit.viewport(), self._view.viewport()):
            widget.installEventFilter(self)
        edit.viewport().setMouseTracking(True)
        self._view.viewport().setMouseTracking(True)
        self._view.image_changed.connect(self._look)
        edit.textChanged.connect(self._look)      # the pane drawn by something else: no places

    # ---- the text and the image on screen ----

    def show(self, text: str) -> None:
        """The pane shows *text* now."""
        self._asked += 1
        self._overlays, self._text, self._key = {}, text or "", self._page()
        self._look()
        if not text or not word_positions_enabled():
            return
        asked, key = self._asked, self._key

        def find() -> None:
            found: list[Overlay] = []
            try:
                sys_id, volume, page = key
                if sys_id and page:
                    found = get_word_positions_service().overlays(sys_id, volume, int(page), text)
            except Exception:
                logger.warning("word places failed for %s", key, exc_info=True)
            try:
                self._found.emit(asked, found)
            except RuntimeError:        # the window closed meanwhile
                pass
        self._pool.submit(find)

    def stop(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _take(self, asked: int, found: list[Overlay]) -> None:
        if asked == self._asked:
            self._overlays = {o.provider: o for o in found}
            self._look()

    def _gone(self) -> bool:
        return sip.isdeleted(self._edit) or sip.isdeleted(self._view)

    def _look(self) -> None:
        """Which places hold for the text and the image now on screen."""
        if self._gone():
            return
        self._mark([])
        self._cursor, self._rows, self._lines = -1, [], []
        overlay = self._overlays.get(self._provider() or "")
        pixmap = self._view._pixmap
        if overlay is not None and pixmap and not pixmap.isNull() \
                and aspect_agrees(overlay.aspect, pixmap.width(), pixmap.height()):
            self._place_rows(self._upright(overlay, pixmap))
            self.button.setToolTip(f"{tr('Show words on the image')}\n{credit(overlay)}")
        self.button.setVisible(bool(self._rows))

    def _upright(self, overlay: Overlay, pixmap: Any) -> Overlay:
        """The places as this image has them: a library's image may be upside down."""
        small = pixmap.scaledToWidth(400, Qt.TransformationMode.SmoothTransformation).toImage()
        small = small.convertToFormat(QImage.Format.Format_Grayscale8)
        width, height, step = small.width(), small.height(), small.bytesPerLine()
        raw = small.constBits().asstring(step * height)
        way = standing(overlay.marks, b"".join(raw[k * step:k * step + width] for k in range(height)), width, height)
        if way == 1:
            return overlay
        return replace(overlay, marks=turned_round(overlay.marks) if way else ())

    def _place_rows(self, overlay: Overlay) -> None:
        raw, shown = self._text.split("\n"), document_lines(self._edit.document())
        if len(raw) != len(shown):
            return
        columns = [shown_columns(r, s) for r, (_at, s) in zip(raw, shown)]
        if any(c is None for c in columns):
            return
        self._lines = [at for at, _ in shown]
        for row, start, end, mark in line_columns(self._text, overlay.marks):
            first, last = columns[row][start], columns[row][end]
            if last > first:
                self._rows.append((row, first, last, mark))

    def _provider(self) -> Optional[str]:
        sys_id, _volume, page = self._key
        if not self._overlays or not page or self._page() != self._key:
            return None
        return shown_provider(self._viewer, sys_id, int(page))

    def _ready(self) -> bool:
        return bool(self._rows) and self.button.isChecked() and self._edit.isReadOnly()

    def _switched(self) -> None:
        genizah_core.save_app_config({SETTING: self.button.isChecked()})
        self._mark([])

    # ---- marking ----

    def _mark(self, chosen: list[int]) -> None:
        if chosen == self._active:
            return
        self._active = chosen
        for item in self._items:
            if not sip.isdeleted(item):
                self._view.scene.removeItem(item)
        self._items = []
        ours, drawn = [], set()
        for i in chosen:
            row, start, end, mark = self._rows[i]
            choice = QTextEdit.ExtraSelection()
            choice.cursor = self._text_cursor(row, start, end)
            choice.format.setBackground(QColor(_WORD_GROUND))
            choice.format.setForeground(QColor(_WORD_INK))
            choice.format.setProperty(_OURS, True)
            ours.append(choice)
            if mark.polygon not in drawn:
                drawn.add(mark.polygon)
                self._items.append(self._place(mark))
        others = [s for s in self._edit.extraSelections() if not s.format.hasProperty(_OURS)]
        self._edit.setExtraSelections(others + ours)

    def _place(self, mark: Any) -> _Place:
        size = self._view._pixmap
        points = [QPointF(u * size.width(), v * size.height()) for u, v in mark.polygon]
        return _Place(rounded(points), mark.level == WORD, self._view._pixmap_item)

    def _text_cursor(self, row: int, start: int, end: int) -> QTextCursor:
        cursor = QTextCursor(self._edit.document())
        cursor.setPosition(self._lines[row] + start)
        cursor.setPosition(self._lines[row] + end, QTextCursor.MoveMode.KeepAnchor)
        return cursor

    def _bring_text(self, i: int) -> None:
        rect = self._edit.cursorRect(self._text_cursor(*self._rows[i][:3]))
        height = self._edit.viewport().height()
        if rect.top() < 8 or rect.bottom() > height - 8:
            bar = self._edit.verticalScrollBar()
            bar.setValue(bar.value() + rect.top() - height // 3)

    def _bring_image(self) -> None:
        if not self._items:
            return
        middle = self._items[0].sceneBoundingRect().center()
        if not self._view.viewport().rect().adjusted(20, 20, -20, -20).contains(self._view.mapFromScene(middle)):
            self._view.centerOn(middle)

    # ---- the pointer and the keys ----

    def _at_text(self, pos: Any) -> Optional[list[int]]:
        """The mark under the pointer; [] on a word without a place; None between words, where the
        last one stays marked."""
        cursor = self._edit.cursorForPosition(pos)
        at = cursor.position()
        for i, (row, start, end, _mark) in enumerate(self._rows):
            first = self._lines[row]
            if not first + start <= at <= first + end:
                continue
            a = self._edit.cursorRect(self._text_cursor(row, start, start))
            b = self._edit.cursorRect(self._text_cursor(row, end, end))
            if a.top() == b.top():
                across = min(a.left(), b.left()) <= pos.x() <= max(a.left(), b.left())
                if across and a.top() <= pos.y() <= a.bottom():
                    return [i]
            elif a.top() <= pos.y() <= b.bottom():      # a word broken over two rows of the pane
                return [i]
        near = self._edit.document()
        letters = (near.characterAt(at), near.characterAt(at - 1) if at else " ")
        return [] if all(c.strip("\u2028\u2029\x00 ") for c in letters) else None

    def _at_image(self, pos: Any) -> list[int]:
        item, size = self._view._pixmap_item, self._view._pixmap
        if not item.isVisible():
            return []
        p = item.mapFromScene(self._view.mapToScene(pos))
        return marks_at(self._rows, p.x() / size.width(), p.y() / size.height())

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        kind = event.type()
        if kind not in _EVENTS or self._gone():      # a pane being destroyed still sends events here
            return False
        if watched is self._edit:
            return self._key_event(kind, event)
        on_text = watched is self._edit.viewport()
        if kind == QEvent.Type.MouseButtonPress:
            self._pressed, self._keys, self._cursor = event.position().toPoint(), False, -1
        if not self._ready():
            return False
        if kind == QEvent.Type.MouseMove and event.buttons() == Qt.MouseButton.NoButton:
            pos = event.position().toPoint()
            chosen = self._at_text(pos) if on_text else self._at_image(pos)
            if chosen is not None:
                self._mark(chosen)
        elif kind == QEvent.Type.Leave and self._cursor < 0:
            self._mark([])
        elif kind == QEvent.Type.MouseButtonRelease and event.button() == Qt.MouseButton.LeftButton:
            pos = event.position().toPoint()
            still = self._pressed is not None and (pos - self._pressed).manhattanLength() \
                <= QApplication.startDragDistance()
            chosen = (self._at_text(pos) if on_text else self._at_image(pos)) if still else None
            if chosen:
                self._mark(chosen)
                if on_text:
                    self._bring_image()
                else:
                    self._bring_text(chosen[0])
        return False

    def _key_event(self, kind: QEvent.Type, event: Any) -> bool:
        """The arrow keys walk the words when the keyboard brought the focus here (Tab)."""
        if kind == QEvent.Type.FocusIn:
            self._keys = event.reason() in _BY_KEYBOARD
        elif kind == QEvent.Type.FocusOut:
            self._keys = False
            if self._cursor >= 0:
                self._cursor = -1
                self._mark([])
        elif kind == QEvent.Type.KeyPress and self._keys and self._ready():
            if event.key() == Qt.Key.Key_Escape and self._cursor >= 0:
                self._cursor = -1
                self._mark([])
                return True
            plain = event.modifiers() in (Qt.KeyboardModifier.NoModifier, Qt.KeyboardModifier.KeypadModifier)
            if plain and event.key() in _MOVES:
                self._cursor = next_mark(self._rows, self._cursor, _MOVES[event.key()])
                self._mark([self._cursor])
                self._bring_text(self._cursor)
                self._bring_image()
                return True
        return False


# ---- Browse (genizah_app.py) ----

def browse_places(owner: Any) -> WordPlaces:
    """Browse's places, and their button beside "#", the line numbers' switch."""
    places = WordPlaces(owner.browse_text, owner.browse_viewer, owner._browse_page_key, owner)
    beside_line_numbers(owner, places.button)
    return places


def show_browse_text(owner: Any, text: str) -> None:
    """Browse has drawn *text*. V0.8 comes with its search hits between stars, which the pane shows
    as bold: the places are for the page's own text."""
    places = getattr(owner, "browse_word_places", None)
    if places is not None:
        marked = getattr(owner, "browse_original_marked_text", None)
        places.show(owner.browse_original_page_text if text and text == marked else text)
