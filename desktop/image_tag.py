# -*- coding: utf-8 -*-
"""A tag on a manuscript's image: what a tool of the image says of what was measured. The number of a gap
(``desktop/gap_tool.py``), and the length of a line drawn or of a line of writing pressed (``desktop/image_measure.py``).

It stands where it hides the least writing (``shared/image_tag.py``). The reader may drag it elsewhere, which is then
a place of the image, or close it: then it is on no image until it is asked for in the tool's row, which says the same.
Each ``ImageTool`` has one, and hands it the pointer first. The website's: ``web/static/js/image_tag.js``.

Tests: tests/test_desktop_gap_tool_qt.py, tests/test_desktop_image_scale_qt.py.
"""
from __future__ import annotations

from math import hypot
from typing import Any, Optional, Sequence

from PyQt6.QtCore import QPointF, QRectF, Qt
from PyQt6.QtGui import QColor, QPainter, QPen

import genizah_core
from desktop.image_scale import DOT, said, size_of
from genizah_core import tr
from shared.image_tag import Box, Place, in_sight, tag_spot

HIDE, SHOW = "Hide the number on the image", "Show the number on the image"

_CLOSE = 18                 # pixels: the room of its close button
_STILL = 4                  # pixels a press may move and still be a press


class Tag:
    """The tag of *tool* (``desktop.image_tool.ImageTool``). *key*: the setting that keeps it closed."""

    def __init__(self, tool: Any, key: str) -> None:
        self._tool, self._key = tool, key
        self.quiet = False                                  # the reader closed it
        self.place: Optional[Place] = None                  # the middle the reader dragged it to, on the image
        self.held: Optional[dict] = None                    # the drag of it
        self.box, self.cross = QRectF(), QRectF()           # it and its close button, as they are drawn
        self._side, self._apart = -1, False                 # where it stands by itself, and whether in rows
        self._over = ""                                     # which of the two the pointer is on

    def read(self) -> None:
        self.quiet = bool(genizah_core.load_app_config().get(self._key))

    def anew(self) -> None:
        """Another thing was measured: its tag finds its own place."""
        self.place, self.held, self._side, self._apart = None, None, -1, False

    def show(self, on: bool = True) -> None:
        """On every image, and the next time too; else what it says is in the row alone."""
        self.quiet = not on
        self.anew()
        genizah_core.save_app_config({self._key: self.quiet})
        self.look(None)
        self._tool._draw()
        self._tool.scale.over.update()

    def put_down(self) -> None:
        self.held = None
        self.rub_out()
        self.look(None)

    # -- the pointer --

    def look(self, at: Optional[QPointF]) -> bool:
        """Whether the pointer is on it; None: it is nowhere on the image."""
        over = "" if at is None else "hide" if self.cross.contains(at) else "tag" if self.box.contains(at) else ""
        if over != self._over:
            self._over = over
            self._tool.view.viewport().setToolTip(tr(HIDE) if over == "hide" else "")
            self._tool._cursor()
        return bool(over)

    def cursor(self) -> Optional[Qt.CursorShape]:
        return {"hide": Qt.CursorShape.PointingHandCursor, "tag": Qt.CursorShape.SizeAllCursor}.get(self._over)

    def press(self, at: QPointF) -> bool:
        """The left button went down on it: it is closed, or held."""
        if self.cross.contains(at):
            self.show(False)
        elif self.box.contains(at):
            self.held = {"from": QPointF(at), "off": self.box.center() - at, "before": self.place, "moved": False}
        else:
            return False
        return True

    def move(self, at: QPointF) -> None:
        held, far = self.held, at - self.held["from"]
        if held["moved"] or hypot(far.x(), far.y()) > _STILL:
            held["moved"] = True
            self.place = self._tool.scale.to_image(at + held["off"], inside=False)
            self._tool.scale.over.update()

    def let_go(self) -> None:
        self.held = None

    def undo(self) -> None:
        """The drag is taken back."""
        self.place, self.held = self.held["before"], None
        self._tool.scale.over.update()

    # -- on the image --

    def rub_out(self) -> None:
        self.box, self.cross = QRectF(), QRectF()

    def paint(self, painter: QPainter, text: str, ends: Sequence[QPointF], high: float, words: Sequence[Box], *,
              past: float = 6.0, far: bool = False, drawing: bool = False) -> None:
        """*text* beside the line between *ends*, drawn *high* to either side, off the *words* where there is room;
        *past*, *far*: as ``tag_spot`` has them. Its parts may stand in rows. It is left to the row while the line is
        out of sight, and where the reader closed it but for the time the line is drawn (*drawing*): the row waits for
        the end of a drag."""
        scale = self._tool.scale
        over, line = scale.over, tuple((end.x(), end.y()) for end in ends)
        frame, room = (float(over.width()), float(over.height())), over.width() - 8.0
        if (self.quiet and not drawing) or not in_sight(line, high, frame):
            return
        rows = text.replace(DOT, "\n")

        def spot(width: float, height: float) -> Any:
            return tag_spot(line, high, (width, height), frame, words, self._side, past, far)
        if self.place is None and self._side < 0 and rows != text:
            self._apart = spot(*size_of(painter, rows, room, _CLOSE)).cost < 0.8 * spot(*size_of(painter, text, room, _CLOSE)).cost

        def at(width: float, height: float) -> QPointF:
            if self.place is not None:
                middle = scale.to_view(self.place)
                return self._tool._inside(middle.x() - width / 2, middle.y() - height / 2, width, height)
            here = spot(width, height)
            self._side = here.side
            return QPointF(*here.at)
        mirrored = self._tool.row.isRightToLeft()
        self.box = box = said(painter, rows if self._apart else text, at, room, aside=_CLOSE, mirrored=mirrored)
        tall = min(box.height(), 26.0)
        self.cross = QRectF(box.left() if mirrored else box.right() - _CLOSE - 4, box.top(), _CLOSE + 4, tall)
        middle = self.cross.center()
        painter.setPen(QPen(QColor(255, 255, 255, 215), 1.5, cap=Qt.PenCapStyle.RoundCap))
        for down in (4, -4):
            painter.drawLine(middle + QPointF(-4, -down), middle + QPointF(4, down))


__all__ = ["HIDE", "SHOW", "Tag"]
