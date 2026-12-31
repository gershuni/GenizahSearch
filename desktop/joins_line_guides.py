# -*- coding: utf-8 -*-
"""The Joins Lab's Compare: each fragment's lines of writing drawn on, as thin lines, past its writing and across into
the other image, for the reader who drags one piece till its lines meet the other's. A switch beside "Same scale", off
at first; it says nothing of whether they fit.

Each fragment has a colour of its own, as in the Fragment Puzzle. A line of one goes on over the other image until it
comes to the writing there, or right across it where its lines are not known. The lines turn, zoom and move with their
image.

The lines are those of ``word_positions.db``, on the image they were found on, the right way up or upside down
(``image_measure.read_page``, which the measuring tool shares). They are read off the window's thread, and only once
the switch is on. Without that file, or while ``IMAGE_SCALE_ENABLED`` or ``WORD_POSITIONS_ENABLED`` is off, there is no
switch. Where they go on: ``shared/line_guides.py``. The website's side: ``web/components/line_guides.py``.

Tests: tests/test_desktop_joins_line_guides.py.
"""
from __future__ import annotations

from typing import Any, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QLineF, QObject, QPointF, Qt
from PyQt6.QtGui import QImage, QPainter

from desktop.image_measure import page_key, read_page, way_up
from desktop.joins_parts import toggle
from desktop.over_image import Notice
from desktop.puzzle_line_guides import Stroke, available, draw_strokes
from genizah_core import tr
from shared.line_guides import End, comes_to, goes_to, line_ends, turned_round
from shared.line_press import press_lines
from shared.puzzle_line_guides import COLOURS
from shared.word_positions_service import PageLines, kraken_credit

#: A line as it goes on, on a view: where its writing ends, and another place on its way.
Way = tuple[tuple[float, float], tuple[float, float]]


def _ends_on(image: QImage, found: PageLines) -> tuple[End, ...]:
    """Where the page's lines end on this image, of the proportions they were found in; none when it does not look
    right."""
    way = way_up(image, press_lines(found.page))
    ends = line_ends(found.page) if way else []
    return tuple(ends if way > 0 else turned_round(ends, image.width() / image.height()))


class LineGuides(QObject):
    """See the module docstring. *panes*: two ``joins_page_pane.PagePane``; ``controls``: the switch, where there is
    one."""

    def __init__(self, panes: Sequence[Any]) -> None:
        super().__init__()
        self.on = False
        self._panes = tuple(panes)
        self.controls: tuple = ()
        self.unknown: list[Notice] = []
        if not available():
            return
        self.switch = toggle(tr("Extend the lines"), "density_medium", tip=(
            tr("Each line of writing goes on, as a thin line, past the fragment's edges.")
            + "\n" + kraken_credit(tr, "Word places: {who}")))
        self.switch.clicked.connect(self.turn)
        self.controls = (self.switch,)
        self.unknown = [Notice(pane.scroll_area, "lines", tr("The lines of this photograph are not known."), True, self._update)
                        for pane in self._panes]
        for n, pane in enumerate(self._panes):
            scale = pane.image_scale
            scale.over.layers.insert(0, lambda painter, n=n: self.paint(painter, n))       # under all else
            scale.changed.connect(self._draw)
            scale.reader.came.connect(lambda _key: self._draw())
            # What of one is on the other moves with it. Queued: this comes while the view is painted.
            scale.moved.connect(self._draw, Qt.ConnectionType.QueuedConnection)
            pane.scroll_area.viewport().installEventFilter(self)

    def turn(self, on: bool) -> None:
        """The switch."""
        self.on = on
        Notice.again("lines")
        self._update()

    def _draw(self) -> None:
        if self.on:
            self._update()

    def _update(self) -> None:
        for pane, unknown in zip(self._panes, self.unknown):
            if not sip.isdeleted(pane) and not sip.isdeleted(pane.image_scale.over):
                pane.image_scale.over.update()
                unknown.say(self.on and pane.image_scale.on_screen() is not None and self.ends(pane) == ())

    def eventFilter(self, _watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.Resize:
            self._draw()
        return False

    # -- the lines --

    def ends(self, pane: Any) -> Optional[tuple[End, ...]]:
        """Where the lines of writing end on the image that is there, in shares of its width: none where they are not
        known, None while that is not known yet, or there is no image."""
        scale = pane.image_scale
        photo, reader, pixmap = scale.photo, scale.reader, pane.scroll_area._pixmap
        if photo is None or pixmap is None or pixmap.isNull():
            return None
        if not photo.page[0] or not photo.page[2]:
            return ()
        reader.ask(page_key(photo), lambda: read_page(photo))
        if not reader.has(page_key(photo)):
            return None
        written = reader.read(page_key(photo))
        found = written.on(photo.whose, pixmap.width(), pixmap.height()) if written else None
        if found is None:
            return ()
        key = "ends", photo.page, photo.whose, pixmap.cacheKey()
        if not reader.has(key):
            image = pixmap.toImage()
            reader.ask(key, lambda: _ends_on(image, found))
        return (reader.read(key) or ()) if reader.has(key) else None

    @staticmethod
    def _ways(pane: Any, ends: Sequence[End]) -> list[Way]:
        """The lines on the view, in its pixels."""
        now = pane.image_scale.on_screen()
        if now is None:
            return []
        wide = pane.scroll_area._pixmap.width()

        def there(x: float, y: float) -> tuple[float, float]:
            at = now.map(QPointF(x * wide, y * wide))
            return at.x(), at.y()
        return [(there(end.x, end.y), there(end.x + end.dx, end.y + end.dy)) for end in ends]

    def lines_on(self, n: int) -> tuple[list[QLineF], list[QLineF]]:
        """What is drawn on the image *n*: its own lines, and those that come across from the other."""
        mine, other = self._panes[n], self._panes[1 - n]
        view, beside = mine.scroll_area.viewport(), other.scroll_area.viewport()
        wide, high = view.width(), view.height()
        own = self._ways(mine, self.ends(mine) or ())
        drawn = [QLineF(*start, *goes_to(start, on, wide, high)) for start, on in own]
        # The two views in the window: the other's pixels in this one's.
        top = mine.window()
        by = beside.mapTo(top, QPointF(0, 0)) - view.mapTo(top, QPointF(0, 0))
        come, to_right = [], by.x() < 0
        for start, on in self._ways(other, self.ends(other) or ()):
            start, on = ((at[0] + by.x(), at[1] + by.y()) for at in (start, on))
            if (on[0] > start[0]) != to_right:
                continue                # it goes the other way
            if start[0] > 0 if to_right else start[0] < wide:
                continue                # that end of its writing is itself out of sight, behind this image
            come.append(QLineF(*start, *(comes_to(start, on, own) or goes_to(start, on, wide, high))))
        return drawn, come

    def paint(self, painter: QPainter, n: int) -> None:
        """The lowest layer over the image *n*."""
        if not self.on:
            return
        own, come = self.lines_on(n)
        # Dark edges, so that they are seen on paper and on a white ground too: not see-through, which is slow, and all
        # under the colours, or two lines that nearly meet would hide one another.
        draw_strokes(painter, [Stroke(one, 3.0, "#000000", 1.0) for one in (*come, *own)]
                     + [Stroke(one, 2.0, ink, 1.0) for lines, ink in ((come, COLOURS[1 - n]), (own, COLOURS[n])) for one in lines])


__all__ = ["LineGuides"]
