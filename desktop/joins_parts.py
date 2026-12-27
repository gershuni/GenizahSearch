# -*- coding: utf-8 -*-
"""The small widgets the Joins Lab's window is made of: the card a form or a result stands in, the drop-down
that shows its own value, the box the words are typed in, and labels.

Everything is drawn in the program's own look (desktop/theme.py, desktop/browse_bars.py): what is the same in
Browse and the Reading Desk is taken from there. Tests: tests/test_desktop_joins_forms.py.
"""
from __future__ import annotations

from typing import Any, Callable, Iterable, Optional

from PyQt6.QtCore import QCoreApplication, QEvent, QRectF, QSize, Qt, pyqtSignal
from PyQt6.QtGui import QColor, QPainter, QPainterPath, QPalette, QPen, QPixmap
from PyQt6.QtWidgets import (
    QApplication, QCheckBox, QHBoxLayout, QLabel, QLineEdit, QMenu, QPushButton, QSizePolicy, QToolButton,
    QVBoxLayout, QWidget,
)

from desktop import theme
from desktop.browse_bars import Group, QuietLabel, flat
from desktop.widgets.icons import set_icon
from genizah_core import CURRENT_LANG, tr

#: The words typed and read here are Hebrew at any size of the program's text: points over it.
WORDS_OFFSET = 2.0
#: The arrow of a drop-down that has no frame.
_DOWN = "\u25be"
#: Under the words of a flat button's text: the room between it and its arrow.
_GAP = "\u2002"


def tones(widget=None):
    """The colours of *widget*'s window as it is now, light or dark."""
    return theme.shades(theme.is_dark((widget or QApplication).palette()))


def light_or_dark_turned(widget: QWidget, event: Any) -> bool:
    """Whether *widget*, told of *event*, is now in the other of light and dark: a colour written into a text
    is not the palette's to change. Asked in its ``changeEvent``."""
    if event.type() not in (QEvent.Type.PaletteChange, QEvent.Type.ApplicationPaletteChange):
        return False
    before, now = getattr(widget, "_was_dark", None), theme.is_dark(widget.palette())
    widget._was_dark = now
    return before != now


def plain(text: str) -> str:
    """*text*, a name or a shelfmark, kept whole and in its own direction beside others."""
    return f"\u2068{text}\u2069" if text else ""


def ltr(text: Any) -> str:
    """A shelfmark or a count that reads from the left in either language."""
    return f"\u2066{text}\u2069"


def said_size(width: Any, height: Any) -> str:
    """"18x34 cm", '' when either is not known."""
    try:
        w, h = float(width or 0), float(height or 0)
    except (TypeError, ValueError):
        return ""
    size = f"{round(w, 1):g}\u00d7{round(h, 1):g}"
    return f"{ltr(size)} {tr('cm')}" if w > 0 and h > 0 else ""


def in_one_line(*parts: str) -> str:
    """"library \u00b7 domain \u00b7 size" of the *parts* there are, read in the program's direction."""
    mark = "\u200f" if CURRENT_LANG == "he" else "\u200e"
    return mark + " \u00b7 ".join(plain(part) for part in parts if part) if any(parts) else ""


# -- labels -----------------------------------------------------------------------------------------

def strong(text: str = "", offset: float = 0.0) -> QLabel:
    """A name or a heading, *offset* points over the program's text."""
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.PlainText)
    font = label.font()
    font.setBold(True)
    label.setFont(font)
    if offset:
        theme.follow_text_size(label, offset)
    return label


def quiet(text: str = "", whole: bool = True) -> QuietLabel:
    return QuietLabel(text, whole=whole)


def _as_tall_as_it_needs(label: QLabel) -> None:
    label.setWordWrap(True)
    policy = QSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)
    policy.setHeightForWidth(True)
    label.setSizePolicy(policy)


def wrapping(text: str = "", rich: bool = False) -> QLabel:
    """A text that takes the lines it needs and is never cut."""
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.RichText if rich else Qt.TextFormat.PlainText)
    _as_tall_as_it_needs(label)
    return label


# -- buttons ----------------------------------------------------------------------------------------

def flat_button(text: str = "", icon: Optional[str] = None, clicked: Optional[Callable[[], Any]] = None, *,
                tip: str = "", name: str = "") -> QPushButton:
    button = flat(QPushButton(text), icon, tip=tip or None, name=name or None)
    if icon == "star_border":
        set_icon(button, icon, colour=theme.LIST_STAR)
    if clicked is not None:
        button.clicked.connect(lambda _checked=False: clicked())
    return button


def main_button(text: str, icon: Optional[str] = None, clicked: Optional[Callable[[], Any]] = None) -> QPushButton:
    button = QPushButton(text)
    if icon:
        set_icon(button, icon)
    theme.set_role(button, theme.PRIMARY_ROLE)
    if clicked is not None:
        button.clicked.connect(lambda _checked=False: clicked())
    return button


def toggle(text: str, icon: Optional[str] = None, *, on: bool = False, tip: str = "") -> QPushButton:
    button = QPushButton(text)
    button.setCheckable(True)
    button.setChecked(on)
    if icon:
        set_icon(button, icon)
    if tip:
        button.setToolTip(tip)
    theme.set_role(button, theme.TOGGLE_ROLE, narrow=True)
    return button


def tick(text: str, changed: Optional[Callable[[], Any]] = None, *, tip: str = "", on: bool = False) -> QCheckBox:
    box = QCheckBox(text)
    box.setChecked(on)
    if tip:
        box.setToolTip(tip)
    if changed is not None:
        box.toggled.connect(lambda _on: changed())
    return box


class _StaysOpen(QMenu):
    """A menu of ticks that stays open while several are chosen."""

    def mouseReleaseEvent(self, event):  # noqa: N802 - Qt API
        action = self.actionAt(event.position().toPoint())
        if action is not None and action.isCheckable() and action.isEnabled():
            action.trigger()
            return
        super().mouseReleaseEvent(event)


class FlatDrop(QToolButton):
    """A drop-down with no frame that shows its value and an arrow."""

    def __init__(self, name: str) -> None:
        super().__init__()
        self._name = name
        self.setToolButtonStyle(Qt.ToolButtonStyle.ToolButtonTextOnly)
        self.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
        flat(self)

    @property
    def name(self) -> str:
        return self._name

    def say(self, value: str) -> None:
        self.setText(f"{value}{_GAP}{_DOWN}")
        self.setAccessibleName(f"{self._name}: {value}" if self._name and self._name not in value else value)


class ValueDrop(FlatDrop):
    """One of several values. *choices*: ``(key, label)``; ``changed`` when the reader chose another."""

    changed = pyqtSignal()

    def __init__(self, choices: Iterable[tuple], key: Any = None, *, name: str = "",
                 other: Optional[Callable] = None, menu_labels: Optional[dict] = None) -> None:
        """*other(key)*: the label of a value that is not among the choices (one kept from before).
        *menu_labels*: what the menu calls a value which the button calls something else."""
        super().__init__(name)
        self._choices = list(choices)
        self._menu_labels = menu_labels or {}
        self._other = other
        self._key = self._choices[0][0] if key is None else key
        self._menu = QMenu(self)
        self._menu.aboutToShow.connect(self._fill)
        self.setMenu(self._menu)
        self.say(self._label())

    def _label(self) -> str:
        for key, label in self._choices:
            if key == self._key:
                return label
        return self._other(self._key) if self._other else str(self._key)

    def _fill(self) -> None:
        self._menu.clear()
        for key, label in self._choices:
            action = self._menu.addAction(self._menu_labels.get(key, label).replace("&", "&&"))
            action.setCheckable(True)
            action.setChecked(key == self._key)
            action.triggered.connect(lambda _checked=False, k=key: self.choose(k))

    def value(self) -> Any:
        return self._key

    def shown(self) -> str:
        """What the button says of its value."""
        return self._label()

    def set_value(self, key: Any) -> None:
        """Shows *key*, saying nothing: a form being filled."""
        self._key = key
        self.say(self._label())

    def choose(self, key: Any) -> None:
        if key != self._key:
            self.set_value(key)
            self.changed.emit()


class OptionsDrop(FlatDrop):
    """Any of several options: it shows those that are on, and its own name while none is."""

    changed = pyqtSignal()

    def __init__(self, options: Iterable[tuple], *, title: str, name: str = "") -> None:
        """*options*: ``(key, label, tip)``."""
        super().__init__(name or title)
        self._title = title
        self._menu = _StaysOpen(self)
        self._menu.setToolTipsVisible(True)
        self.actions_by_key: dict = {}
        for key, label, tip in options:
            action = self._menu.addAction(label.replace("&", "&&"))
            action.setCheckable(True)
            action.setToolTip(tip)
            action.toggled.connect(self._chosen)
            self.actions_by_key[key] = action
        self.setMenu(self._menu)
        self._show()

    def _show(self) -> None:
        on = [action.text().replace("&&", "&") for action in self.actions_by_key.values() if action.isChecked()]
        self.say(", ".join(on) or self._title)

    def _chosen(self, _on: bool) -> None:
        self._show()
        self.changed.emit()

    def value(self) -> dict:
        return {key: action.isChecked() for key, action in self.actions_by_key.items()}

    def set_value(self, chosen: Optional[dict]) -> None:
        for key, action in self.actions_by_key.items():
            action.blockSignals(True)
            action.setChecked(bool((chosen or {}).get(key)))
            action.blockSignals(False)
        self._show()


class MarkButtons(Group):
    """The reader's own mark of a result: does it fit? *chosen(value)* on a press; the window decides what the
    mark is then (a second press takes it off) and says so with ``set_mark``."""

    MARKS = (("yes", "Fits"), ("maybe", "Maybe"), ("no", "No"))

    def __init__(self, chosen: Callable[[str], Any]) -> None:
        self.buttons = {}
        for value, word in self.MARKS:
            button = self.buttons[value] = toggle(tr(word))
            button.clicked.connect(lambda _checked=False, v=value: self._pressed(v))
        self._chosen = chosen
        self._value: Optional[str] = None
        super().__init__(*self.buttons.values(), gap=3)

    def _pressed(self, value: str) -> None:
        self.set_mark(self._value)          # as it was, until the window says otherwise
        self._chosen(value)

    def set_mark(self, value: Optional[str]) -> None:
        self._value = value
        for key, button in self.buttons.items():
            button.setChecked(key == value)

    def value(self) -> Optional[str]:
        return self._value


# -- where words are typed --------------------------------------------------------------------------

class WordsBox(QLineEdit):
    """A box for Hebrew words. *dotted*: an empty one is a dotted place to write in, and a full one a box."""

    entered = pyqtSignal()

    def __init__(self, text: str = "", *, name: str = "", dotted: bool = False, longest: int = 500) -> None:
        super().__init__(text)
        self._dotted = dotted
        self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.setMaxLength(longest)
        self.setAccessibleName(name)
        theme.follow_text_size(self, WORDS_OFFSET)
        self.returnPressed.connect(self.entered)
        if dotted:
            self.textChanged.connect(lambda _text: self._reframe())
            self._reframe()

    def _reframe(self) -> None:
        framed = bool(self.text()) or self.hasFocus()
        if self.hasFrame() != framed:
            self.setFrame(framed)

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        """As tall with its frame as without it: a word typed moves no line."""
        hint = super().sizeHint()
        if self._dotted:
            hint.setHeight(self.fontMetrics().height() + 10)
        return hint

    def minimumSizeHint(self) -> QSize:  # noqa: N802 - Qt API
        least = super().minimumSizeHint()
        if self._dotted:
            least.setHeight(self.sizeHint().height())
        return least

    def focusInEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().focusInEvent(event)
        if self._dotted:
            self._reframe()

    def focusOutEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().focusOutEvent(event)
        if self._dotted:
            self._reframe()

    def paintEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().paintEvent(event)
        if self._dotted and not self.hasFrame():
            painter = QPainter(self)
            painter.setRenderHint(QPainter.RenderHint.Antialiasing)
            painter.setPen(QPen(QColor(tones(self).quiet_border), 1, Qt.PenStyle.DashLine))
            painter.drawRoundedRect(QRectF(self.rect()).adjusted(1.5, 1.5, -1.5, -1.5), 3, 3)
            painter.end()


# -- cards and pictures -----------------------------------------------------------------------------

class Card(QWidget):
    """The frame a form or a result stands in, on the ground a text is read on. ``mark``: the colour of its
    edge, a result's mark; '' for none."""

    def __init__(self, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self._mark = ""

    def set_mark(self, colour: str) -> None:
        if colour != self._mark:
            self._mark = colour
            self.update()

    def mark(self) -> str:
        return self._mark

    def paintEvent(self, _event) -> None:  # noqa: N802 - Qt API
        width = 2.0 if self._mark else 1.0
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setPen(QPen(QColor(self._mark or tones(self).disabled_border), width))
        painter.setBrush(self.palette().base())
        half = width / 2
        painter.drawRoundedRect(QRectF(self.rect()).adjusted(half, half, -half, -half), 5, 5)
        painter.end()


class Picture(QWidget):
    """A small picture of a page: all of it on a quiet ground, or (*cover*) as much as fills its place.
    A press gives ``pressed``."""

    pressed = pyqtSignal()

    def __init__(self, side: int = 0, *, height: int = 0, cover: bool = False) -> None:
        super().__init__()
        self._pixmap: Optional[QPixmap] = None
        self._drawn: Optional[QPixmap] = None
        self._text = ""
        self._cover = cover
        if side:
            self.setFixedSize(side, height or side)
        elif height:
            self.setFixedHeight(height)
            self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Fixed)

    def set_pixmap(self, pixmap: Optional[QPixmap], down: bool = False) -> None:
        """The picture, or that there is none: *down*, that a library's server did not give it."""
        self._pixmap = pixmap if pixmap is not None and not pixmap.isNull() else None
        self._drawn = None
        self._text = "" if self._pixmap else tr("The library's image server is not answering." if down else "No image")
        self.setToolTip(self._text if down else "")
        self.update()

    def pixmap(self) -> Optional[QPixmap]:
        return self._pixmap

    def say(self, text: str) -> None:
        """What stands in the picture's place meanwhile, or instead of it."""
        self._pixmap = self._drawn = None
        self._text = text
        self.update()

    def said(self) -> str:
        return self._text

    def resizeEvent(self, event) -> None:  # noqa: N802 - Qt API
        self._drawn = None
        super().resizeEvent(event)

    def _scaled(self) -> QPixmap:
        """The picture at the size and the screen it is drawn on, kept until either changes."""
        ratio = self.devicePixelRatioF()
        if self._drawn is None or self._drawn.devicePixelRatio() != ratio:
            how = (Qt.AspectRatioMode.KeepAspectRatioByExpanding if self._cover
                   else Qt.AspectRatioMode.KeepAspectRatio)
            room = QSize(round(self.width() * ratio), round(self.height() * ratio))
            self._drawn = self._pixmap.scaled(room, how, Qt.TransformationMode.SmoothTransformation)
            self._drawn.setDevicePixelRatio(ratio)
        return self._drawn

    def paintEvent(self, _event) -> None:  # noqa: N802 - Qt API
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        room = QRectF(self.rect())
        path = QPainterPath()
        path.addRoundedRect(room, 4, 4)
        painter.setClipPath(path)
        painter.fillRect(room, QColor("#2b2f34" if theme.is_dark(self.palette()) else "#e1e7ef"))
        if self._pixmap is not None:
            shown = self._scaled()
            size = shown.deviceIndependentSize()
            # A page that fills its place is shown from near its top, where its writing begins.
            down = (room.height() - size.height()) * (0.15 if size.height() > room.height() else 0.5)
            painter.drawPixmap(int((room.width() - size.width()) / 2), int(down), shown)
        elif self._text:
            painter.setPen(QColor(tones(self).muted_text))
            inside, how = room.adjusted(4, 4, -4, -4), int(Qt.AlignmentFlag.AlignCenter | Qt.TextFlag.TextWordWrap)
            needed = painter.boundingRect(inside, how, self._text)
            fits = needed.height() <= inside.height() and needed.width() <= inside.width()
            painter.drawText(inside, how, self._text if fits else tr("No image"))       # its tooltip has it whole
        painter.end()

    def mousePressEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.button() == Qt.MouseButton.LeftButton:
            self.pressed.emit()
        super().mousePressEvent(event)


# -- places -----------------------------------------------------------------------------------------

def column(*widgets, gap: int = 6, margins: tuple = (0, 0, 0, 0)) -> QWidget:
    """*widgets* one under the other; one given as ``(widget, stretch)`` takes the room that is left."""
    holder = QWidget()
    layout = QVBoxLayout(holder)
    layout.setContentsMargins(*margins)
    layout.setSpacing(gap)
    for widget in widgets:
        layout.addWidget(*widget) if isinstance(widget, tuple) else layout.addWidget(widget)
    return holder


def row(*widgets, gap: int = 6) -> QWidget:
    """*widgets* side by side; one given as ``(widget, stretch)`` takes the room that is left."""
    holder = QWidget()
    layout = QHBoxLayout(holder)
    layout.setContentsMargins(0, 0, 0, 0)
    layout.setSpacing(gap)
    for widget in widgets:
        layout.addWidget(*widget) if isinstance(widget, tuple) else layout.addWidget(widget)
    return holder


class Muted(QLabel):
    """A wrapping text in the muted colour, in light and dark."""

    def __init__(self, text: str = "") -> None:
        super().__init__(text)
        self.setTextFormat(Qt.TextFormat.PlainText)
        _as_tall_as_it_needs(self)
        self._tint()

    def _tint(self) -> None:
        tone = QColor(theme.shades(theme.is_dark(QApplication.palette())).muted_text)
        palette = self.palette()
        if palette.color(QPalette.ColorRole.WindowText) != tone:
            palette.setColor(QPalette.ColorRole.WindowText, tone)
            self.setPalette(palette)

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() in (QEvent.Type.PaletteChange, QEvent.Type.ApplicationPaletteChange):   # Qt sends the first
            self._tint()


def lay_out_now() -> None:
    """Every layout that waits for its turn is done now: what was just added or renamed is never drawn squeezed
    into the room of what was there before. A widget tells the one around it only when its own is done, so there
    is a round for each of the few that stand one in another."""
    for _round in range(8):
        QCoreApplication.sendPostedEvents(None, QEvent.Type.LayoutRequest.value)


def first_on_the_right(layout: Any) -> None:
    """No margins, for what stands first in a splitter: in a window read from the right, Qt places it one pixel
    past the window's edge, and its frame would be cut."""
    layout.setContentsMargins(0, 0, 1 if CURRENT_LANG == "he" else 0, 0)


def drop_all(layout) -> None:
    """Every widget out of *layout*, hidden now and deleted when Qt next can."""
    while layout.count():
        item = layout.takeAt(0)
        widget = item.widget()
        if widget is not None:
            widget.hide()
            widget.setParent(None)
            widget.deleteLater()


__all__ = ["Card", "FlatDrop", "MarkButtons", "Muted", "OptionsDrop", "Picture", "ValueDrop", "WordsBox", "column", "drop_all", "first_on_the_right", "flat_button",
           "in_one_line", "lay_out_now", "light_or_dark_turned", "ltr", "main_button", "plain", "quiet", "row", "said_size", "strong", "tick", "toggle",
           "tones", "wrapping"]
