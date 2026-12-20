# -*- coding: utf-8 -*-
"""How the Personal Lists tab draws a list's colour, and its preview's picture box, in either theme.

A list's name was drawn in the list's own colour. The default colour is gold (#FFD700), and on a
white tree gold, yellow or light orange read at 1.2-1.7:1. Now the colour is the icon's, exactly:
a dot for a list, a folder for a project. The name is the same hue at the lightness that reads
at 4.5:1 or more on the tree's background, darker on a light tree and lighter on a dark one. A
colour that already reads is drawn as it is.

The shade is worked out for one background, so the rows and the picture box are drawn again when
Windows switches between light and dark while the program is open (``follow_theme``).
"""
from __future__ import annotations

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QPointF, Qt
from PyQt6.QtGui import QColor, QIcon, QPainter, QPainterPath, QPalette, QPen, QPixmap
from PyQt6.QtWidgets import QTreeWidgetItemIterator

#: WCAG's ratio for body text.
MIN_CONTRAST = 4.5
#: The colour a list without a valid one is drawn in: the lists' own default (shared/lists_manager.py).
_FALLBACK = "#FFD700"
_ICON_SIZE = 16
#: Where a row keeps the colour it was given, to draw it again after a theme switch. The tree's
#: rows use UserRole (a list's id) and UserRole + 1 (a project's id).
_COLOR_ROLE = Qt.ItemDataRole.UserRole + 20


def _channel(value: float) -> float:
    return value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055) ** 2.4


def luminance(color: QColor) -> float:
    """WCAG relative luminance, 0 (black) to 1 (white)."""
    return (0.2126 * _channel(color.redF()) + 0.7152 * _channel(color.greenF())
            + 0.0722 * _channel(color.blueF()))


def contrast_ratio(a: QColor, b: QColor) -> float:
    """WCAG contrast ratio of two colours, 1 to 21."""
    hi, lo = sorted((luminance(a), luminance(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def _color(value) -> QColor:
    color = QColor(value) if value else QColor()
    return color if color.isValid() else QColor(_FALLBACK)


def readable_color(color, background: QColor, minimum: float = MIN_CONTRAST) -> QColor:
    """``color``'s hue and saturation at the nearest lightness that reads at ``minimum`` on
    ``background``: toward black on a light background, toward white on a dark one."""
    color = _color(color)
    if contrast_ratio(color, background) >= minimum:
        return color
    hue, saturation, lightness, _alpha = color.getHslF()
    hue = max(hue, 0.0)  # -1 for a grey
    step = -0.01 if luminance(background) > 0.18 else 0.01
    while 0.0 <= lightness + step <= 1.0:
        lightness += step
        candidate = QColor.fromHslF(hue, saturation, lightness)
        if contrast_ratio(candidate, background) >= minimum:
            return candidate
    return QColor("#000000") if step < 0 else QColor("#ffffff")


def _icon(draw, dpr: float) -> QIcon:
    pixmap = QPixmap(round(_ICON_SIZE * dpr), round(_ICON_SIZE * dpr))
    pixmap.setDevicePixelRatio(dpr)
    pixmap.fill(Qt.GlobalColor.transparent)
    painter = QPainter(pixmap)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    draw(painter)
    painter.end()
    icon = QIcon(pixmap)
    icon.addPixmap(pixmap, QIcon.Mode.Selected)  # the list's own colour on a selected row too
    return icon


def dot_icon(color, outline: QColor, dpr: float = 1.0) -> QIcon:
    """A dot in the list's own colour, ringed in its readable shade so a pale one shows on white."""
    def draw(painter):
        painter.setPen(QPen(outline, 1.0))
        painter.setBrush(_color(color))
        painter.drawEllipse(QPointF(_ICON_SIZE / 2, _ICON_SIZE / 2), 4.5, 4.5)
    return _icon(draw, dpr)


def folder_icon(color, outline: QColor, dpr: float = 1.0) -> QIcon:
    """A folder in the project's own colour, outlined in its readable shade."""
    def draw(painter):
        path = QPainterPath()
        path.moveTo(1.5, 4.0)
        path.lineTo(6.0, 4.0)
        path.lineTo(7.5, 5.5)
        path.lineTo(14.5, 5.5)
        path.lineTo(14.5, 13.0)
        path.lineTo(1.5, 13.0)
        path.closeSubpath()
        painter.setPen(QPen(outline, 1.0))
        painter.setBrush(_color(color))
        painter.drawPath(path)
        painter.drawLine(QPointF(1.5, 7.0), QPointF(14.5, 7.0))
    return _icon(draw, dpr)


def paint_item(item, color, tree, folder: bool = False) -> None:
    """Column 0 of a list's (or, with ``folder``, a project's) tree row: the icon in its colour,
    the name in the readable shade of it on ``tree``'s background."""
    background = tree.palette().color(QPalette.ColorRole.Base)
    text = readable_color(color, background)
    make = folder_icon if folder else dot_icon
    item.setIcon(0, make(color, text, tree.devicePixelRatioF()))
    item.setForeground(0, text)
    item.setData(0, _COLOR_ROLE, [color or "", folder])


def repaint_tree(tree) -> None:
    """Every row ``paint_item`` drew, drawn again for the tree's background as it is now."""
    rows = QTreeWidgetItemIterator(tree)
    while rows.value() is not None:
        item = rows.value()
        kept = item.data(0, _COLOR_ROLE)
        if kept:
            paint_item(item, kept[0] or None, tree, folder=bool(kept[1]))
        rows += 1


class _ThemeFollower(QObject):
    """Draws the tree's rows and the preview's picture box again when the tree's palette changes,
    which is when Windows has switched theme: Qt changes the palette after it says so."""

    def __init__(self, tree, preview_image):
        super().__init__(tree)
        self._tree, self._preview = tree, preview_image
        tree.installEventFilter(self)
        self._paint_preview()

    def eventFilter(self, obj, event):
        if obj is self._tree and event.type() == QEvent.Type.PaletteChange:
            repaint_tree(self._tree)
            if not sip.isdeleted(self._preview):
                self._paint_preview()
        return False

    def _paint_preview(self):
        # Probed on the tree: the picture box's own palette is the stylesheet's once it has one.
        style = preview_image_style(self._tree)
        if self._preview.styleSheet() != style:
            self._preview.setStyleSheet(style)


def follow_theme(tree, preview_image) -> QObject:
    """Give the picture box its style now and keep both it and the tree's rows in the window's
    theme. The returned object belongs to the tree."""
    return _ThemeFollower(tree, preview_image)


def preview_image_style(widget) -> str:
    """The preview's picture box in the window's theme, as the image viewers (desktop/viewers.py).
    It was near-black on every theme, and its "No image" black on it in a light window."""
    from desktop.viewers import image_ground_colors
    ground, message = image_ground_colors(widget)
    dark = widget.palette().color(QPalette.ColorRole.Window).lightness() < 128
    return (f"background-color: {ground}; border: 1px solid {'#333333' if dark else '#cbd5e1'}; "
            f"color: {message};")
