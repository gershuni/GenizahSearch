"""Fusion, with check boxes and radio buttons that show in a dark window.

Fusion draws a box's edge from the window's colour, darkened. In a dark window (Qt 6.10 on Windows)
that is ``#333333`` on ``#1e1e1e`` or on a ``#2d2d2d`` card, and the ring of a radio button is darker
than the window. The fill of a ``QCheckBox`` and a ``QRadioButton`` comes from the user's Windows
accent colour, at its darkest; a box in a list, a table or a menu has the list's own ground and no
fill to see. An unticked box was close to invisible in every window.

``BoxStyle`` lets Fusion draw the box, with the fill of the text boxes, and draws the edge again in
``theme.BOX_EDGE``. Everything Qt draws with a box in it asks the style for one of the two
primitives below, so one place answers for check boxes, group boxes, the ticks of lists, trees and
tables, the table header's and the menus'. Not reached: a widget whose own stylesheet has an
``::indicator`` rule.

A light window gets Fusion's own boxes, and so does Windows' high contrast, whose colours are the
user's choice. Light or dark is read from the palette at each drawing, so a switch of Windows' theme
while the program is open needs nothing here: Qt draws the windows again with the new palette.

``genizah_app.py`` gives it to the application (``theme.fusion``)."""
from __future__ import annotations

from PyQt6.QtCore import QPointF, Qt
from PyQt6.QtGui import QColor, QPainter, QPalette, QPen
from PyQt6.QtWidgets import QApplication, QCheckBox, QProxyStyle, QRadioButton, QStyle, QStyleOptionButton

from desktop import theme

_CHECK = QStyle.PrimitiveElement.PE_IndicatorCheckBox
_RADIO = QStyle.PrimitiveElement.PE_IndicatorRadioButton
_State = QStyle.StateFlag


def high_contrast() -> bool:
    """Whether Windows' high contrast is on."""
    return QApplication.styleHints().accessibility().contrastPreference() == Qt.ContrastPreference.HighContrast


def edge(option) -> QColor:
    """The colour of the edge of the box *option* describes, in a dark window."""
    if not option.state & _State.State_Enabled:
        return QColor(theme.BOX_EDGE_OFF)
    if option.state & _State.State_HasFocus and option.state & _State.State_KeyboardFocusChange:
        return QColor(theme.DARK.quiet_focus)
    return QColor(theme.BOX_EDGE)


class BoxStyle(QProxyStyle):
    """Fusion; in a dark window, with boxes that show."""

    def __init__(self):
        super().__init__("Fusion")
        self.setObjectName("fusion")       # as the style it stands for: QApplication.setStyle(name) finds it

    def drawPrimitive(self, element, option, painter, widget=None):   # noqa: N802 -- Qt's name
        if (element not in (_CHECK, _RADIO) or not isinstance(option, QStyleOptionButton)
                or not theme.is_dark(option.palette) or high_contrast()):
            super().drawPrimitive(element, option, painter, widget)
            return
        box = QStyleOptionButton(option)
        if isinstance(widget, (QCheckBox, QRadioButton)):      # their own Base is the accent colour
            on = box.state & _State.State_Enabled
            group = QPalette.ColorGroup.Active if on else QPalette.ColorGroup.Disabled
            palette = QPalette(option.palette)
            palette.setColor(QPalette.ColorRole.Base, QApplication.palette().color(group, QPalette.ColorRole.Base))
            box.palette = palette
        super().drawPrimitive(element, box, painter, widget)

        painter.save()
        painter.setRenderHint(QPainter.RenderHint.Antialiasing, True)
        painter.setPen(QPen(edge(box), 1))
        painter.setBrush(Qt.BrushStyle.NoBrush)
        rect = box.rect
        if element is _CHECK:              # the line Fusion drew the edge on
            painter.translate(0.5, 0.5)
            painter.drawRect(rect.adjusted(0, 0, -1, -1))
        else:                              # the circle Fusion drew
            radius = (rect.width() + (rect.width() + 1) % 2) / 2.0 - 1
            painter.drawEllipse(QPointF(rect.center().x() + 1, rect.center().y() + 1), radius, radius)
        painter.restore()
