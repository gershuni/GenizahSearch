# -*- coding: utf-8 -*-
"""One notification bar for the lines over the tabs.

The main window's bars (a new version, What's New and its tour, the usage-statistics question, the
tip and the search index's line) had each its own colours, height and buttons: five colour
schemes and three heights. Each is now an ``InfoBar``: one height, one row of spacing, and one
look per kind (``desktop/theme.py``: info, action needed, success), in a light and a dark
window.

A bar is a row: the kind's mark, the message, then the bar's own parts in the order it adds
them (its main button with a role, links, a progress bar), and last the close button. What each
bar says and does is its own (``desktop/update_ui.py``, ``desktop/whats_new_tour.py``,
``desktop/startup_tips.py``, ``desktop/index_rebuild_bar.py``).

* A one-line bar (the default) is as tall as its row asks, at least ``theme.BAR_HEIGHT``; its
  message may be cut short and never holds the main window wide (a label that does not wrap
  asks for its whole line as its least width, and the bar would pass that on).
* A bar made with ``wrap=True`` (the tip, What's New and its tour, and the usage-statistics
  question, which must be read whole before Enable) wraps its message and grows a line at a time.
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QPointF, QRectF, QSize, Qt
from PyQt6.QtGui import QColor, QPainter, QPainterPath, QPen
from PyQt6.QtWidgets import QFrame, QHBoxLayout, QLabel, QPushButton, QSizePolicy, QWidget

from desktop import theme


class KindMark(QWidget):
    """The round sign before a bar's message: "i" for info, "!" for action needed, a tick for
    success, white on the kind's colour. Drawn, not a glyph, so it looks the same in every font;
    as tall as a line of the bar's text, so it follows the text size."""

    def __init__(self, bar: "InfoBar"):
        super().__init__(bar)
        self._bar = bar
        self.setSizePolicy(QSizePolicy.Policy.Fixed, QSizePolicy.Policy.Fixed)

    def sizeHint(self):
        side = self.fontMetrics().height()
        return QSize(side, side)

    def minimumSizeHint(self):
        return self.sizeHint()

    def paintEvent(self, _event):
        tones = theme.bar_tones(self._bar.kind, theme.dark_now())
        side = min(self.width(), self.height())
        box = QRectF((self.width() - side) / 2, (self.height() - side) / 2, side, side)
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        p.setPen(Qt.PenStyle.NoPen)
        p.setBrush(QColor(tones.accent))
        p.drawEllipse(box)
        pen = QPen(QColor(theme.BAR_MARK_SIGN), max(1.5, side * 0.14))
        pen.setCapStyle(Qt.PenCapStyle.RoundCap)
        pen.setJoinStyle(Qt.PenJoinStyle.RoundJoin)
        p.setPen(pen)
        p.setBrush(Qt.BrushStyle.NoBrush)
        x, y, s = box.x(), box.y(), side

        def at(fx, fy):
            return QPointF(x + fx * s, y + fy * s)

        kind = self._bar.kind
        if kind == theme.SUCCESS_KIND:
            tick = QPainterPath(at(0.28, 0.52))
            tick.lineTo(at(0.44, 0.68))
            tick.lineTo(at(0.73, 0.36))
            p.drawPath(tick)
        else:
            dot_y, bar_from, bar_to = (0.29, 0.45, 0.73) if kind == theme.INFO_KIND else (0.73, 0.27, 0.55)
            p.drawLine(at(0.5, bar_from), at(0.5, bar_to))
            p.setPen(Qt.PenStyle.NoPen)
            p.setBrush(QColor(theme.BAR_MARK_SIGN))
            r = max(1.0, s * 0.085)
            p.drawEllipse(at(0.5, dot_y), r, r)
        p.end()


class InfoBar(QFrame):
    """A notification bar of *kind* (``theme.INFO_KIND``, ``ACTION_KIND``, ``SUCCESS_KIND``),
    hidden until its owner shows it. ``lbl_msg`` is the message; ``add_button``, ``add_link``,
    ``add_widget`` and ``add_close`` put the bar's parts after it, in that row's order."""

    def __init__(self, kind: str = theme.INFO_KIND, parent=None, *, wrap: bool = False):
        super().__init__(parent)
        self.kind = kind
        self.setObjectName(theme.BAR_OBJECT_NAME)
        self.setFrameShape(QFrame.Shape.NoFrame)
        self._row = QHBoxLayout(self)
        self._row.setContentsMargins(theme.BAR_PADDING_H, theme.BAR_PADDING_V,
                                     theme.BAR_PADDING_H, theme.BAR_PADDING_V)
        self._row.setSpacing(theme.BAR_SPACING)
        self.mark = KindMark(self)
        self.lbl_msg = QLabel()
        if wrap:
            self.lbl_msg.setWordWrap(True)
            self.lbl_msg.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        else:
            self.lbl_msg.setMinimumWidth(1)
            self.setSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Fixed)
        self.setMinimumHeight(theme.BAR_HEIGHT)
        self._row.addWidget(self.mark, 0, Qt.AlignmentFlag.AlignVCenter)
        self._row.addWidget(self.lbl_msg, 1)
        theme.set_bar_kind(self, kind)
        self.hide()

    def paintEvent(self, event):
        """The stylesheet's ground, then the line under the bar (``theme.info_bar_sheet`` says
        why it is drawn here)."""
        super().paintEvent(event)
        p = QPainter(self)
        p.setPen(QColor(theme.bar_tones(self.kind, theme.dark_now()).border))
        bottom = self.height() - theme.BORDER
        p.drawLine(0, bottom, self.width(), bottom)
        p.end()

    def event(self, event):  # noqa: D102 - Qt API
        """A message that asks for another height, or a bar that goes, has the window laid out again at once.
        Left to itself the window's layout can miss it: after a search it waits for a request that was already
        lost, and the second line of a message stayed cut off until the window was resized."""
        done = super().event(event)
        if event.type() in (QEvent.Type.LayoutRequest, QEvent.Type.HideToParent):
            around = self.parentWidget()
            if around is not None and around.isVisible() and around.layout() is not None:
                around.layout().activate()
        return done

    def set_kind(self, kind: str) -> None:
        """Another kind's look, now (the index bar: action needed with no index, info while it
        builds)."""
        self.kind = kind
        theme.set_bar_kind(self, kind)

    def add_button(self, button: QPushButton) -> QPushButton:
        """A button of the bar's row: give it a role (``theme.set_role``) first."""
        button.setCursor(Qt.CursorShape.PointingHandCursor)
        self._row.addWidget(button, 0, Qt.AlignmentFlag.AlignVCenter)
        return button

    def add_link(self, text: str) -> QPushButton:
        """A button drawn as an underlined word in the bar's text colour."""
        button = QPushButton(text)
        button.setFlat(True)
        button.setProperty(theme.BAR_PART_PROPERTY, theme.BAR_LINK)
        return self.add_button(button)

    def add_widget(self, widget: QWidget) -> QWidget:
        self._row.addWidget(widget, 0, Qt.AlignmentFlag.AlignVCenter)
        return widget

    def add_close(self, tooltip: str) -> QPushButton:
        """The ✕ at the row's end."""
        button = QPushButton("\u2715")
        button.setToolTip(tooltip)
        button.setAccessibleName(tooltip)
        button.setFlat(True)
        button.setProperty(theme.BAR_PART_PROPERTY, theme.BAR_CLOSE)
        font = button.font()
        font.setBold(True)
        if font.pointSizeF() > 0:
            font.setPointSizeF(font.pointSizeF() * theme.BAR_CLOSE_SCALE)
        button.setFont(font)
        self._row.addSpacing(theme.BAR_CLOSE_GAP)
        return self.add_button(button)
