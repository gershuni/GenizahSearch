# -*- coding: utf-8 -*-
"""A tool of one manuscript's image: what Measure (``desktop/image_measure.py``) and What fits in a gap
(``desktop/gap_tool.py``) have in common.

While a tool is on, the pointer is its own (``ZoomableScrollArea.take_tool``: one at a time), the wheel with Ctrl
zooms as before, and the middle button, or Space with a drag, moves the image. Esc ends it. Its row stands beside the
image, and the image keeps its size and its place when the row comes, changes or goes. What it draws is a layer of
``desktop/image_scale.py``'s, which also knows where a place of the image is in the view.
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Callable, Iterator, Optional

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QPoint, QPointF, Qt
from PyQt6.QtGui import QImage, QPainter
from PyQt6.QtWidgets import QGraphicsView, QWidget

from desktop.image_scale import ImageScale
from desktop.image_tag import Tag


def grey_of(image: QImage, width: int) -> Any:
    """The image's shades, so many pixels wide, as the website takes them."""
    import numpy as np
    small = image.scaledToWidth(width, Qt.TransformationMode.SmoothTransformation).convertToFormat(QImage.Format.Format_RGB888)
    wide, high, step = small.width(), small.height(), small.bytesPerLine()
    rows = np.frombuffer(small.constBits().asstring(step * high), np.uint8).reshape(high, step)
    return (rows[:, :3 * wide].reshape(high, wide, 3) @ np.array([0.299, 0.587, 0.114])).astype(np.uint8)


class ImageTool(QObject):
    """The tool of *scale*'s image. *make_room(pixels)*: gives the image's side of the window so many pixels more,
    where the host can take them from elsewhere. A tool has its ``row``, and says what a press, a drag and Esc do."""

    on = False              # also of one that Python has emptied while Qt still sends it events
    name = ""               # as What's New knows it
    number = ""             # the setting that keeps its tag closed
    row: QWidget

    def __init__(self, scale: ImageScale, make_room: Optional[Callable[[int], None]] = None) -> None:
        super().__init__(scale)
        self.scale, self.view, self._make_room = scale, scale.view, make_room
        self._drag: Optional[dict] = None
        self._moving: Optional[QPoint] = None               # the image follows the pointer
        self._space = False
        self._window: Any = None
        self._told: set[str] = set()                        # the hints the reader has followed
        self.tag = Tag(self, self.number)                   # what it says on the image, which has the pointer first
        scale.tools.append(self)
        scale.over.layers.append(self._paint)
        for watched in (self.view, self.view.viewport()):
            watched.installEventFilter(self)
        self.view.viewport().setMouseTracking(True)

    def _paint(self, painter: QPainter) -> None:
        self.tag.rub_out()
        self.paint(painter)

    # -- the tool's own --

    def paint(self, painter: QPainter) -> None:
        """What it draws on the image, in the view's pixels."""

    def escape(self) -> None:
        """Esc was pressed, wherever the focus is."""
        self.turn_off()

    def _draw(self) -> None:
        """The row, the button and what is on the image, as things are now."""

    def _begin(self, at: QPointF) -> None:
        """The left button went down."""

    def _go_on(self, at: QPointF) -> None:
        """The pointer moved, while ``_drag`` is not None."""

    def _end(self, at: QPointF) -> None:
        """The left button came up."""

    def _look_under(self, at: QPointF) -> None:
        """The pointer moved with no button down."""

    def _leave(self) -> None:
        """The pointer left the image, or went on to the tag."""

    # -- on and off --

    def turn_on(self) -> None:
        if self.on:
            return
        self.on = True
        self.tag.read()
        self._told.clear()
        self.view.take_tool(self)                           # the tool before this one is put down
        self.view.setDragMode(QGraphicsView.DragMode.NoDrag)
        self.view.viewport().setCursor(Qt.CursorShape.CrossCursor)
        self.view.setFocus(Qt.FocusReason.OtherFocusReason)     # for Space, and the arrows, which move the image
        self._window = self.view.window()
        self._window.installEventFilter(self)               # for Esc, wherever the focus is

    def turn_off(self) -> None:
        if self.on:
            self.view.take_tool(None)

    def put_down(self) -> None:
        """``ZoomableScrollArea.take_tool``: the pointer is another tool's now, or moves the image again."""
        self.on = self._space = False
        self._drag = self._moving = None
        self.tag.put_down()
        if self._window is not None and not sip.isdeleted(self._window) and self._window is not self.view:
            self._window.removeEventFilter(self)
        self._window = None
        self.view.setDragMode(QGraphicsView.DragMode.ScrollHandDrag)
        self._draw()

    # -- the image stays where it is --

    @contextmanager
    def _image_keeps_its_size(self) -> Iterator[None]:
        """The row changes; the image, fitted to its view or not, stays as large as it is."""
        view = self.view
        fitted, high, corner = view._auto_fit_enabled, view.height(), view.mapToScene(QPoint(0, 0))
        view._auto_fit_enabled = False
        try:
            yield
            self._settle_layout()
            if self._make_room is not None and view.height() != high:
                self._make_room(high - view.height())
                self._settle_layout()
            self._scroll(-view.mapFromScene(corner))        # and where it was
        finally:
            view._auto_fit_enabled = fitted

    def _settle_layout(self) -> None:
        inside = [part for part in self.row.findChildren(QWidget) if part.layout() is not None]
        for part in [*reversed(inside), self.row]:          # the innermost first: each tells the one it is in
            part.layout().activate()
        among = self.row.parentWidget()
        while among is not None and among.layout() is not None:
            among.layout().activate()
            if among.isWindow():
                break
            among = among.parentWidget()

    # -- the reader --

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if not self.on or sip.isdeleted(self.view):
            return False
        kind = event.type()
        if kind in (QEvent.Type.KeyPress, QEvent.Type.KeyRelease, QEvent.Type.ShortcutOverride):
            return self._key(watched, kind, event)
        if watched is self.view.viewport():
            return self._pointer(kind, event)
        return False

    def _key(self, watched: QObject, kind: QEvent.Type, event: Any) -> bool:
        if event.key() == Qt.Key.Key_Escape and watched is self._window and self.view.isVisible():
            # Taken as it passes the window, after whatever has the focus: before the window's own use of it.
            if kind == QEvent.Type.ShortcutOverride:
                event.accept()
            elif kind == QEvent.Type.KeyPress:
                self.escape() if self.tag.held is None else self.tag.undo()
            return True
        if event.key() == Qt.Key.Key_Space and watched is self.view and kind != QEvent.Type.ShortcutOverride:
            if not event.isAutoRepeat():
                self._space = kind == QEvent.Type.KeyPress
                self._cursor()
            return True
        return False

    def _cursor(self) -> None:
        shape = Qt.CursorShape.ClosedHandCursor if self._moving is not None else \
            Qt.CursorShape.OpenHandCursor if self._space else self.tag.cursor() or Qt.CursorShape.CrossCursor
        self.view.viewport().setCursor(shape)

    def _pointer(self, kind: QEvent.Type, event: Any) -> bool:
        if kind == QEvent.Type.Leave:
            self.tag.look(None)
            self._leave()
            return False
        if kind in (QEvent.Type.MouseButtonPress, QEvent.Type.MouseButtonDblClick):
            left = event.button() == Qt.MouseButton.LeftButton
            if event.button() == Qt.MouseButton.MiddleButton or (left and self._space):
                self._moving = event.position().toPoint()
                self._cursor()
                return True
            if left and not self.tag.press(event.position()):
                self._begin(event.position())
            return left
        if kind == QEvent.Type.MouseMove:
            if self._moving is not None:
                self._move_image(event.position().toPoint())
            elif self.tag.held is not None:
                self.tag.move(event.position())
            elif self._drag is not None:
                self._go_on(event.position())
            elif not event.buttons():
                self._leave() if self.tag.look(event.position()) else self._look_under(event.position())
            return False                    # the view keeps where the pointer is, and zooms about it
        if kind == QEvent.Type.MouseButtonRelease:
            if self._moving is not None:
                self._moving = None
                self._told.add("move")
                self._cursor()
                self._draw()
                return True
            if self.tag.held is not None and event.button() == Qt.MouseButton.LeftButton:
                self.tag.let_go()
                return True
            if self._drag is not None and event.button() == Qt.MouseButton.LeftButton:
                self._end(event.position())
                return True
        return False

    def _move_image(self, to: QPoint) -> None:
        by, self._moving = to - self._moving, to
        self._scroll(by)

    def _scroll(self, by: QPoint) -> None:
        """The image so many pixels further, as far as it goes."""
        across, down = self.view.horizontalScrollBar(), self.view.verticalScrollBar()
        across.setValue(across.value() + (by.x() if self.view.isRightToLeft() else -by.x()))
        down.setValue(down.value() - by.y())

    # -- on the image --

    def _inside(self, x: float, y: float, width: float, height: float) -> QPointF:
        """Where a label that wants to be at (x, y) goes, to be whole in the view."""
        over = self.scale.over
        return QPointF(max(4.0, min(over.width() - width - 4, x)), max(4.0, min(over.height() - height - 4, y)))


__all__ = ["ImageTool", "grey_of"]
