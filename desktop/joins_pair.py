# -*- coding: utf-8 -*-
"""The two images of the Joins Lab's Compare at one scale: a centimetre of one is as long as a centimetre of the
other. The switch "Same scale", one bar for both, and whose the scale is.

While the scale of both photographs is known (``desktop/image_scale.py``), and the reader has not turned the switch
off, a zoom of either is a zoom of both; the drag and the rotation stay each its own. They are first shown at the
largest scale at which both are whole, and again so for another image, and after Reset View of either. Where the scale
of one is not known, both are as they would be without the switch, and the image says so; the button under it opens the
tool that sets it (``image_measure.Measure.ask_scale``).

The sums are ``shared/image_ruler.py``'s. The website's side: ``web/static/js/image_scale.js`` (Pair).

Tests: tests/test_desktop_joins_pair.py.
"""
from __future__ import annotations

from typing import Any, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QRectF, QSize, Qt, QTimer
from PyQt6.QtGui import QPainter, QPalette, QPen
from PyQt6.QtWidgets import QSizePolicy, QWidget

from desktop.browse_bars import Group, line
from desktop.image_scale import CREDITS, FGP, HAND, hand_scales
from desktop.joins_line_guides import LineGuides
from desktop.joins_parts import flat_button, quiet, toggle
from desktop.over_image import Notice
from genizah_core import tr
from shared.image_ruler import Side, bar_for, bar_text, together

#: How far a pair is zoomed: a scrap beside a large leaf goes far below what one image alone does.
ZOOM = (0.01, 5.0)
IN_SIGHT = 40               # so many pixels of an image stay in its view, however far it is dragged
_ROOM = 220                 # the longest the bar is drawn


class Bar(QWidget):
    """How long a length is on both images: the line, and its length beside it."""

    TALL = 7

    def __init__(self) -> None:
        super().__init__()
        self.drawn: Optional[tuple[int, float]] = None      # its millimetres and its pixels
        self.setSizePolicy(QSizePolicy.Policy.Fixed, QSizePolicy.Policy.Fixed)
        self.hide()

    def show_scale(self, per_mm: float, wide: float) -> None:
        """*per_mm*: the screen's pixels to the millimetre, 0 for no bar; *wide*: the room of one image."""
        self.drawn = bar_for(per_mm, min(wide * 0.4, _ROOM), wide * 0.8) if per_mm else None
        self.setVisible(self.drawn is not None)
        if self.drawn is not None:
            self.setAccessibleName(tr("Scale: {length}").format(length=self.text()))
            self.setToolTip(self.accessibleName())
            self.updateGeometry()
            self.update()

    def text(self) -> str:
        return bar_text(self.drawn[0], tr("cm"), tr("mm")) if self.drawn is not None else ""

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        """The same for every bar, or what is beside it would move with each zoom."""
        measure = self.fontMetrics()
        words = max(measure.horizontalAdvance(f"{mm} {tr(unit)}") for mm, unit in ((10, "cm"), (5, "mm")))
        return QSize(max(_ROOM, round(self.drawn[1]) if self.drawn else 0) + 10 + words, measure.height())

    def paintEvent(self, _event: Any) -> None:  # noqa: N802 - Qt API
        if self.drawn is None:
            return
        long, there, back = self.drawn[1], QRectF(self.rect()), self.isRightToLeft()
        top = round(there.center().y() - self.TALL / 2) + 0.5
        rule = QRectF(there.right() - 1 - long if back else there.left() + 1, top, long, self.TALL)
        painter = QPainter(self)
        ink = self.palette().color(QPalette.ColorRole.WindowText)
        painter.setPen(QPen(ink, 2, cap=Qt.PenCapStyle.FlatCap, join=Qt.PenJoinStyle.MiterJoin))
        painter.drawPolyline([rule.topLeft(), rule.bottomLeft(), rule.bottomRight(), rule.topRight()])
        words = there.adjusted(0, 0, -(long + 10), 0) if back else there.adjusted(long + 10, 0, 0, 0)
        side = Qt.AlignmentFlag.AlignRight if back else Qt.AlignmentFlag.AlignLeft
        painter.drawText(words, int(side | Qt.AlignmentFlag.AlignAbsolute | Qt.AlignmentFlag.AlignVCenter), self.text())
        painter.end()


class Pair(QObject):
    """See the module docstring. *panes*: two ``joins_page_pane.PagePane``, each with its ``image_scale``; ``strip``
    is what the window places above them."""

    def __init__(self, panes: Sequence[Any], *beside: QWidget) -> None:
        super().__init__()
        self._panes = tuple(panes)
        self.on = True                          # the reader's: they are to be at one scale
        self.linked = False                     # they are
        self.k = 0.0                            # their pixels to the millimetre
        self._whole = True                      # as first shown; the reader has not zoomed
        self._of: Any = None                    # the images ``k`` was found for,
        self._room: Any = None                  # and the room they had
        self._busy = False
        self.switch = toggle(tr("Same scale"), "straighten", tip=tr(
            "The two fragments at their true sizes beside each other: zooming one zooms the other."))
        self.switch.clicked.connect(self.turn)
        self.guides = LineGuides(self._panes)
        self.bar, self.credit = Bar(), quiet(whole=True)
        self.strip = line(Group(self.switch, *self.guides.controls, gap=6),
                          Group(self.credit, self.bar, gap=8, watch=(self.bar,)), *beside)
        self._asks: list[Any] = []
        self.unknown: list[Notice] = []
        for pane in self._panes:
            scale, view = pane.image_scale, pane.scroll_area
            view.zoom_range, view.keeps_in_sight = ZOOM, IN_SIGHT
            scale.more_is_drawn = True
            self.unknown.append(Notice(view, "scale", tr("The scale of this photograph is not known."), False, self._tell))
            name = tr("Set the scale by hand")
            ask = flat_button(name, "straighten", scale.tools[0].ask_scale, tip=name, name=name)
            ask.hide()
            pane.foot.flow.insertWidget(1, ask)         # after the page's arrows, before the image's tools
            self._asks.append(ask)
            scale.changed.connect(self.heard)
            view.zoomed.connect(lambda view=view: self.heard(view))
            view.turned.connect(self._turned)
            view.tool_changed.connect(self._tell)
            pane.images_changed.connect(self.heard)     # also that a page has none
            view.viewport().installEventFilter(self)
        hand_scales().changed.connect(self._set_by_hand)
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.timeout.connect(self.heard)
        self.heard()

    def _gone(self) -> bool:
        return sip.isdeleted(self) or any(sip.isdeleted(pane) or sip.isdeleted(pane.scroll_area) for pane in self._panes)

    # -- one scale --

    def _side(self, pane: Any) -> Optional[Side]:
        """What ``together`` asks of an image; None while its scale is not known."""
        scale, view = pane.image_scale, pane.scroll_area
        if not scale.mm or scale.on_screen() is None:
            return None
        return Side(view._pixmap.width() / scale.mm, view.fit_zoom(), *view.zoom_range)

    def heard(self, zoomed: Any = None) -> None:
        """Something of them changed: an image, its scale, the room it has, or its zoom (*zoomed*: whose)."""
        if self._busy or self._gone():
            return
        views = [pane.scroll_area for pane in self._panes]
        sides = [self._side(pane) for pane in self._panes]
        known = all(sides)
        if known and self.on:
            of = [(pane.image_scale.mm, pane.scroll_area._pixmap.cacheKey()) for pane in self._panes]
            room = [side[:2] for side in sides]
            if of != self._of or any(view._auto_fit_enabled for view in views):         # another image, or Reset View
                self._to(0, sides, whole=True)
            elif not self.linked or room != self._room:         # the window's size, or a rotation, and not a zoom
                self._to(0 if self._whole else self.k, sides, whole=self._whole)
            elif zoomed is not None:
                now = zoomed.transform().m11() * sides[views.index(zoomed)].one
                if abs(now / self.k - 1) > 1e-3:
                    self._to(now, sides, whole=False)
            self.linked, self._of, self._room = True, of, room
        elif self.linked and not (self.on and any(map(self._waits, self._panes))):
            self.linked, self._of = False, None
            if self._whole:                                     # each to its own size, as it is without the other
                self._apart(views)
        self._tell()

    def _turned(self) -> None:
        """An image was turned, which is its own: at an angle it needs more room to be whole, and still neither of them
        changes its size under the slider. (After a quarter turn ``heard`` was here first.)"""
        if self.linked and not self._gone():
            sides = [self._side(pane) for pane in self._panes]
            self._room = [side[:2] for side in sides] if all(sides) else self._room

    @staticmethod
    def _waits(pane: Any) -> bool:
        """Another image is on its way, or its scale is."""
        return pane.waiting or (pane.image_scale.photo is not None and not pane.image_scale.sure)

    def _to(self, k: float, sides: Sequence[Side], whole: bool) -> None:
        self.k, self._whole, self._busy = together(sides, k), whole, True
        try:
            for pane, side in zip(self._panes, sides):
                view, zoom = pane.scroll_area, self.k / side.one
                if whole or abs(zoom / view.transform().m11() - 1) > 1e-6:
                    view.zoom_to(zoom, whole)
        finally:
            self._busy = False

    def _apart(self, views: Sequence[Any]) -> None:
        self._busy = True
        try:
            for view in views:
                if view._pixmap_item.isVisible():
                    view._auto_fit_enabled = True
                    view._apply_fit_to_viewport()
        finally:
            self._busy = False

    def turn(self, on: bool) -> None:
        """The switch."""
        self.on = on
        if on:
            self._of = None
        self.heard()

    def _set_by_hand(self, name: str) -> None:
        """The scale of one of them was set by hand: that is asked for to see them at one scale."""
        if not self._gone() and any(scale.by == HAND and scale.photo.name == name for scale in self._scales() if scale.photo):
            self.turn(True)

    def _scales(self) -> list[Any]:
        return [pane.image_scale for pane in self._panes]

    def eventFilter(self, _watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.Resize and not self._gone():
            self._soon.start(0)         # once its size is settled: a tool's row opens, and gives the image its room back
        return False

    # -- what is said of it --

    def _tell(self) -> None:
        if self._gone():
            return
        scales = self._scales()
        known = all(scale.mm for scale in scales)
        # While another image is on its way the strip stays as it is, and the bar is that of the image that is there.
        self.switch.setChecked(self.on and (known or self.linked))
        self.switch.setEnabled(known or self.linked)
        if known:
            self.credit.setText(tr(CREDITS[HAND if any(scale.by == HAND for scale in scales) else FGP]))
        per_mm = next((scale.pixels() / scale.mm for scale in scales if scale.mm), 0) if self.linked else 0
        self.bar.show_scale(per_mm, self._panes[0].scroll_area.width())
        for scale, ask, unknown in zip(scales, self._asks, self.unknown):
            ask.setVisible(self._unknown(scale))
            unknown.say(self._unknown(scale))        # on the image itself, in the place of its bar
            if scale.with_bar == self.linked:
                scale.with_bar = not self.linked
            scale.over.update()

    @staticmethod
    def _unknown(scale: Any) -> bool:
        """The scale of the image that is there is not known, and no tool is on that says so."""
        return scale.photo is not None and scale.sure and not scale.mm and scale.view.tool is None


def pair_of(panes: Sequence[Any], *beside: QWidget) -> Optional[Pair]:
    """The pair of Compare's two; None while the scale of images is switched off."""
    return Pair(panes, *beside) if all(pane.image_scale is not None for pane in panes) else None


__all__ = ["Bar", "Pair", "pair_of"]
