# -*- coding: utf-8 -*-
"""Free rotation of an image, a slider among its tools: in the Joins Lab's Compare, where the lines of two fragments
are laid level with each other.

It runs from -180 to 180 degrees with the page upright in its middle, as the website's does. Half a degree at a time by
the arrow keys and the wheel. Under the mouse it is fine about its middle, where a page is set straight, and coarse
towards its ends: a slider this short would otherwise go by three degrees with each pixel.

It turns about the middle of the image, or, where that is out of sight, about the middle of what is seen: the lines a
reader has come close to stay before them.

Tests: tests/test_desktop_image_turn.py.
"""
from __future__ import annotations

from math import copysign, sqrt
from typing import Any

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QRect, QSignalBlocker, QSize, Qt, QTimer
from PyQt6.QtWidgets import QAbstractButton, QLabel, QSlider, QStyle, QStyleOptionSlider, QWidget

from desktop.browse_bars import Group
from desktop.joins_parts import ltr
from desktop.widgets.icons import IconLabel
from genizah_core import tr

HALF = 180                  # degrees, either way
_FINE = 10                  # up to so many degrees a drag goes by halves, and by whole degrees past them
_STEPS = 10_000             # what the slider's place is drawn by, either side of its middle
#: Compare turns to another result with some of these.
_KEYS = (Qt.Key.Key_Left, Qt.Key.Key_Right, Qt.Key.Key_Up, Qt.Key.Key_Down, Qt.Key.Key_Home, Qt.Key.Key_End,
         Qt.Key.Key_PageUp, Qt.Key.Key_PageDown)


def place_of(angle: float) -> float:
    """Where an angle is on the slider, -1 to 1."""
    return copysign(sqrt(min(1.0, abs(angle) / HALF)), angle)


def angle_at(place: float) -> float:
    """The angle of a place on the slider, by halves of a degree near the middle and whole ones past it."""
    angle = copysign(HALF * min(1.0, abs(place)) ** 2, place)
    return round(angle * 2) / 2 if abs(angle) < _FINE else float(round(angle))


def said(angle: float) -> str:
    return f"{angle:g}\u00b0"


class TurnSlider(QSlider):
    """Its value is in halves of a degree, clockwise."""

    def __init__(self, view: Any) -> None:
        super().__init__(Qt.Orientation.Horizontal)
        self._view = view
        self._held = 0.0            # how far from the middle of the handle it was taken hold of
        self._wheel = 0
        self._about: Any = None     # the place on the image it was last turned about, and how the view stood after it
        self.setLayoutDirection(Qt.LayoutDirection.LeftToRight)     # to the right is clockwise in either language
        self.setRange(-2 * HALF, 2 * HALF)
        self.setSingleStep(1)
        self.setPageStep(10)
        self.setFixedWidth(110)
        self.setAccessibleName(tr("Rotation"))
        self.setToolTip(tr("Rotation"))
        self.follow()
        self.valueChanged.connect(self._turn)
        view.turned.connect(self.follow)

    def angle(self) -> float:
        return self.value() / 2

    def follow(self) -> None:
        """The image was turned, by whatever."""
        now = round(2 * self._view._rotation)
        if (self.value() - now) % (4 * HALF):           # -180 and 180 are one angle: the slider stays at its end
            with QSignalBlocker(self):
                self.setValue(now - 4 * HALF if now > 2 * HALF else now)

    def _turn(self) -> None:
        view, item = self._view, self._view._pixmap_item
        if not item.isVisible():
            view.set_rotation(self.angle())
            return
        room = view.viewport().rect()
        if room.contains(view.mapFromScene(item.mapToScene(item.boundingRect().center()))):
            self._about = None
            view.set_rotation(self.angle())
            return
        # The same place through a whole drag: found again at each step it would wander by the rounding.
        if self._about is None or self._about[1] != self._stands():
            self._about = item.mapFromScene(view.mapToScene(room.center())), None
        at = self._about[0]
        view.set_rotation(self.angle())
        view.centerOn(item.mapToScene(at))
        self._about = at, self._stands()

    def _stands(self) -> tuple:
        view = self._view
        return (view.horizontalScrollBar().value(), view.verticalScrollBar().value(), view.transform().m11(),
                view._pixmap.cacheKey(), view.viewport().size())

    # -- its places are not even: Qt's own are --

    def initStyleOption(self, option: QStyleOptionSlider) -> None:  # noqa: N802 - Qt API
        super().initStyleOption(option)
        option.minimum, option.maximum = -_STEPS, _STEPS
        option.sliderPosition = option.sliderValue = round(place_of(self.sliderPosition() / 2) * _STEPS)

    def handle(self) -> QRect:
        option = QStyleOptionSlider()
        self.initStyleOption(option)
        return self.style().subControlRect(QStyle.ComplexControl.CC_Slider, option, QStyle.SubControl.SC_SliderHandle, self)

    def _angle_under(self, x: float) -> float:
        half = (self.width() - self.handle().width()) / 2
        return angle_at((x - self.width() / 2) / half)

    def mousePressEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        if event.button() != Qt.MouseButton.LeftButton:
            event.ignore()
            return
        event.accept()
        handle, x = self.handle(), event.position().x()
        if handle.left() <= x <= handle.right():
            self._held = x - (handle.left() + handle.width() / 2)
            self.setSliderDown(True)
        else:
            more = x > handle.right()
            self.triggerAction(self.SliderAction.SliderPageStepAdd if more else self.SliderAction.SliderPageStepSub)

    def mouseMoveEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        event.accept()
        if self.isSliderDown():
            self.setSliderPosition(round(2 * self._angle_under(event.position().x() - self._held)))

    def mouseReleaseEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        event.accept()
        self.setSliderDown(False)

    def wheelEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        event.accept()
        self._wheel += event.angleDelta().y()
        steps = int(self._wheel / 120)                  # a touchpad gives a notch in parts
        self._wheel -= steps * 120
        self.setValue(self.value() + steps)

    def event(self, event: QEvent) -> bool:
        if event.type() == QEvent.Type.ShortcutOverride and event.key() in _KEYS \
                and not event.modifiers() & ~Qt.KeyboardModifier.KeypadModifier:
            event.accept()                              # its own keys, before the window's shortcuts
            return True
        return super().event(event)


class _Angle(QLabel):
    """The angle in numbers, in a room that does not change with it: by the slider in either language."""

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return QSize(self.fontMetrics().horizontalAdvance(said(-179.5)) + 2, super().sizeHint().height())

    minimumSizeHint = sizeHint  # noqa: N815 - Qt API


class _Room(QObject):
    """The image keeps its height where the tools under it take a second line: the text gives the room."""

    def __init__(self, pane: Any) -> None:
        super().__init__(pane)
        self._pane, self._given = pane, 0
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.timeout.connect(self._give)
        pane.foot.installEventFilter(self)

    def eventFilter(self, _watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.Resize and not sip.isdeleted(self):
            self._soon.start(0)
        return False

    def _give(self) -> None:
        foot = self._pane.foot
        more = max(0, foot.height() - foot.sizeHint().height())
        if foot.isVisible() and more != self._given:
            by, self._given = more - self._given, more
            self._pane.give_image(by)


def turn_slider(pane: Any) -> TurnSlider:
    """The slider and its angle among the tools of *pane*'s image (``joins_page_pane.PagePane``), after the buttons
    that turn it by a quarter."""
    slider, angle = TurnSlider(pane.scroll_area), _Angle()

    def say(*_of: Any) -> None:
        angle.setText(ltr(said(slider.angle())))
        side = Qt.AlignmentFlag.AlignRight if angle.isRightToLeft() else Qt.AlignmentFlag.AlignLeft
        angle.setAlignment(side | Qt.AlignmentFlag.AlignAbsolute | Qt.AlignmentFlag.AlignVCenter)
    slider.valueChanged.connect(say)
    pane.scroll_area.turned.connect(say)
    tools = pane.tools.flow
    parts: list[QWidget] = [tools.itemAt(n).widget() for n in range(tools.count())]
    quarter = next(n for n, part in enumerate(parts)
                   if isinstance(part, QAbstractButton) and part.accessibleName() == tr("Rotate Right 90"))
    group = Group(IconLabel("crop_rotate", tip=tr("Rotation")), slider, angle, gap=4)
    tools.insertWidget(quarter + 1, group)
    say()
    QWidget.setTabOrder(parts[quarter], slider)
    _Room(pane)
    return slider


__all__ = ["TurnSlider", "angle_at", "place_of", "said", "turn_slider"]
