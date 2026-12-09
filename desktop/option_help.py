"""The "?" beside a search option, and the short popup it opens (desktop).

The text is `shared/option_help.py`, the same as the website's. `wrap()` puts a control and its
"?" (and, for the letter-level dropdowns, its name) into one widget, so a wrapping row moves them
together. The control keeps a one-line tooltip, the popup's lead line, which is also its
accessible description; each dropdown item's tooltip is its own line. `help_button()` is a "?"
alone, for a row of controls that share one entry; each control's tooltip is its line (`line()`).

The widget follows the control's own visibility: the page hides and shows the control itself
(`_apply_passage_mode_ui`, `_set_passage_options_visible`), and its "?" and name go with it.
"""
from __future__ import annotations

import html

from PyQt6.QtCore import QEvent, QObject, QPoint, QRectF, Qt
from PyQt6.QtGui import QColor, QFont, QPainter, QPalette, QPen
from PyQt6.QtWidgets import (
    QApplication, QComboBox, QFrame, QHBoxLayout, QLabel, QToolButton, QVBoxLayout, QWidget,
)

from genizah_core import tr
from shared import option_help as oh

POPUP_WIDTH = 380
_WARNING = '#e74c3c'   # the colour of the page's other warnings
# A sign's code box in the popup: a shade of grey that suits the light and the dark theme.
_SIGN_BOX = 'background-color: rgba(128, 128, 128, 56);'


def lead(key: str) -> str:
    """The option's one line (what it decides), translated: the control's tooltip."""
    return tr(oh.entry(key).lead)


def line(key: str, match: str) -> str:
    """One line of the option's popup, translated (`oh.Entry.find`): the tooltip of the
    control it describes."""
    return tr(oh.entry(key).find(oh.DESKTOP, match).text)


def current_value(entry: oh.Entry, control):
    """The value of the control's current choice, or None (a control with no choices)."""
    values = entry.values()
    if not values or not isinstance(control, QComboBox):
        return None
    data = control.currentData()
    data = oh.DESCRIBED_AS.get(data, data)   # the mode list's hidden Regex row: Advanced
    if data in values:
        return data
    i = control.currentIndex()
    return values[i] if 0 <= i < len(values) else None


def offered_values(entry: oh.Entry, control):
    """The values of the choices the control has, in the order it shows them; None for a
    control whose items do not carry the entry's values (it is read by position)."""
    if not isinstance(control, QComboBox):
        return None
    values = set(entry.values())
    # QComboBox's own itemData: by the row shown, also for a combo that answers by index.
    shown = [QComboBox.itemData(control, row) for row in range(control.count())]
    offered = [v for v in shown if v in values]
    return offered or None


def describe(control, entry: oh.Entry) -> None:
    """The control's one-line tooltip and accessible description, and each item's own line."""
    lead = tr(entry.lead)
    control.setToolTip(lead)
    control.setAccessibleDescription(lead)
    if isinstance(control, QComboBox):
        values = entry.values()
        lines = {ln.value: tr(ln.text) for ln in entry.lines if ln.value is not None}
        for i in range(control.count()):
            data = oh.DESCRIBED_AS.get(control.itemData(i), control.itemData(i))
            value = data if data in lines else (values[i] if i < len(values) else None)
            if value in lines:
                control.setItemData(i, lines[value], Qt.ItemDataRole.ToolTipRole)


def popup_html(entry: oh.Entry, current=None, offered=None) -> list:
    """The popup's lines as rich text, in order: the lead, then each line of this app (only
    the choices `offered`, when given)."""
    out = [html.escape(tr(entry.lead))]
    for ln in entry.lines_for(oh.DESKTOP, offered):
        text = html.escape(tr(ln.text))
        if ln.label:
            text = f'{oh.label_html(ln, tr, _SIGN_BOX, pad="&nbsp;")} {text}'
        if ln.value is not None:
            text = ('✓ ' if ln.value == current else ' ') + text
        if ln.warning:
            text = f'<span style="color: {_WARNING};">{text}</span>'
        out.append(text)
    return out


class OptionPopup(QFrame):
    """Name, lead, one line per choice with the current one ticked, and "Learn more"."""

    def __init__(self, entry: oh.Entry, current, open_help, parent=None, offered=None):
        super().__init__(parent, Qt.WindowType.Popup)
        self.setFrameShape(QFrame.Shape.StyledPanel)
        self.setAccessibleName(tr(entry.name))
        lay = QVBoxLayout(self)
        lay.setContentsMargins(12, 10, 12, 10)
        lay.setSpacing(6)
        title = QLabel(f'<b>{html.escape(tr(entry.name))}</b>')
        lay.addWidget(title)
        width = POPUP_WIDTH
        screen = QApplication.primaryScreen()
        if screen is not None:
            width = min(width, screen.availableGeometry().width() - 24)
        for text in popup_html(entry, current, offered):
            # Qt takes a line's direction from its first letter and ignores the isolates around a
            # sign, so a Hebrew line that opens with one (\b) would be laid out left to right.
            lbl = QLabel(f'<div dir="rtl">{text}</div>' if self.isRightToLeft() else text)
            lbl.setWordWrap(True)
            lbl.setTextFormat(Qt.TextFormat.RichText)
            lbl.setFixedWidth(width)
            lay.addWidget(lbl)
        more = QLabel(f'<a href="#">{html.escape(tr(oh.LEARN_MORE))}</a>')
        more.setTextInteractionFlags(Qt.TextInteractionFlag.LinksAccessibleByMouse
                                     | Qt.TextInteractionFlag.LinksAccessibleByKeyboard)
        more.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        more.linkActivated.connect(lambda _href: self._learn_more(open_help, entry.anchor))
        lay.addWidget(more, 0, Qt.AlignmentFlag.AlignTrailing)
        self.more = more

    def _learn_more(self, open_help, anchor):
        self.close()
        if open_help is not None:
            open_help(anchor)

    def keyPressEvent(self, event):
        if event.key() == Qt.Key.Key_Escape:
            self.close()
            return
        super().keyPressEvent(event)

    def show_below(self, button: QWidget) -> None:
        """Under the button, its leading edge in line with the button's, kept on screen."""
        self.adjustSize()
        size = self.sizeHint()
        rtl = button.layoutDirection() == Qt.LayoutDirection.RightToLeft
        anchor = button.mapToGlobal(QPoint(button.width() if rtl else 0, button.height()))
        x = anchor.x() - size.width() if rtl else anchor.x()
        y = anchor.y() + 2
        screen = button.screen() or QApplication.primaryScreen()
        if screen is not None:
            area = screen.availableGeometry()
            x = max(area.left(), min(x, area.right() - size.width()))
            if y + size.height() > area.bottom():
                y = max(area.top(), button.mapToGlobal(QPoint(0, 0)).y() - size.height() - 2)
        self.move(x, y)
        self.show()
        self.more.setFocus()


class HelpButton(QToolButton):
    """The "?" itself: a small circled mark in a muted colour, full colour under the mouse or
    with the keyboard focus, so a row of options does not read as a row of question marks.
    Always enabled: help stays open to a control that is greyed out."""

    SIZE = 14          # the button, px
    MUTED = 0.32       # the mark's opacity at rest
    PEN = 1.0          # the circle's line width; 0 draws no circle at rest
    GLYPH_PX = 9
    BOLD = False

    def __init__(self, entry: oh.Entry, control, open_help, parent=None, current=None):
        super().__init__(parent)
        self.entry, self.control, self.open_help = entry, control, open_help
        self.current = current   # returns the value to tick, for a "?" with no one control
        name = tr(oh.HELP_BUTTON).format(name=tr(entry.name))
        self.setText('?')
        self.setToolTip(name)
        self.setAccessibleName(name)
        self.setAutoRaise(True)
        self.setFixedSize(self.SIZE, self.SIZE)
        self.setCursor(Qt.CursorShape.WhatsThisCursor)
        self.popup = None
        self.clicked.connect(self.open_popup)

    def _active(self) -> bool:
        return self.underMouse() or self.hasFocus() or self.isDown()

    def _colour(self) -> QColor:
        text = self.palette().color(QPalette.ColorRole.WindowText)
        if self._active():
            return text
        muted = QColor(text)
        muted.setAlphaF(self.MUTED)
        return muted

    def enterEvent(self, event):
        self.update()
        super().enterEvent(event)

    def leaveEvent(self, event):
        self.update()
        super().leaveEvent(event)

    def paintEvent(self, _event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        colour = self._colour()
        pen = self.PEN or (1.0 if self._active() else 0)
        if pen:
            p.setPen(QPen(colour, pen))
            p.drawEllipse(QRectF(1.5, 1.5, self.SIZE - 3, self.SIZE - 3))
        p.setPen(QPen(colour, 1))
        font = QFont(self.font())
        font.setBold(self.BOLD)
        font.setPixelSize(self.GLYPH_PX)
        p.setFont(font)
        p.drawText(QRectF(0, 0, self.SIZE, self.SIZE), Qt.AlignmentFlag.AlignCenter, '?')
        p.end()

    def open_popup(self):
        value = (self.current() if self.current is not None
                 else current_value(self.entry, self.control))
        self.popup = OptionPopup(self.entry, value, self.open_help, self,
                                 offered_values(self.entry, self.control))
        self.popup.show_below(self)
        return self.popup


class _FollowVisibility(QObject):
    """Hides and shows `box` when the control inside it is hidden or shown by the page."""

    def __init__(self, control, box):
        super().__init__(box)
        self.box = box
        control.installEventFilter(self)

    def eventFilter(self, obj, event):
        kind = event.type()
        if kind == QEvent.Type.HideToParent:
            self.box.setVisible(False)
        elif kind == QEvent.Type.ShowToParent and self.box.parentWidget() is not None:
            self.box.setVisible(True)   # never before it is in a row: it would open as a window
        return False


def help_button(key: str, open_help, current=None) -> HelpButton:
    """A "?" of its own, for a row of controls that share one entry (the Responsa switches,
    the Variants level and its x1-x3), placed by the page in that row so it hides with it.
    `current`, if given, returns the value to tick."""
    return HelpButton(oh.entry(key), None, open_help, current=current)


def variant_level_button(open_help, pairs_count) -> HelpButton:
    """The Variants level's "?": ticks the level of the pair count `pairs_count()` returns (the
    preset's, or the slider's), read each time it opens."""
    from shared.variants import variant_preset_of
    return help_button('variant_options', open_help, lambda: variant_preset_of(pairs_count()))


def wrap(control, key: str, open_help, *, named: bool = False) -> QWidget:
    """The control and its "?" (its name first, when `named`) as one item for a row."""
    entry = oh.entry(key)
    box = QWidget()
    lay = QHBoxLayout(box)
    lay.setContentsMargins(0, 0, 0, 0)
    lay.setSpacing(2)
    if named:
        name = QLabel(tr(entry.name) + ':')
        name.setBuddy(control)
        lay.addWidget(name)
    explicitly_hidden = (control.testAttribute(Qt.WidgetAttribute.WA_WState_ExplicitShowHide)
                         and control.isHidden())
    lay.addWidget(control)
    box.help_button = HelpButton(entry, control, open_help)
    # Close against its own control; the row's own gap comes after it.
    lay.addWidget(box.help_button, 0, Qt.AlignmentFlag.AlignVCenter)
    describe(control, entry)
    if explicitly_hidden:
        box.setVisible(False)
    _FollowVisibility(control, box)
    return box
