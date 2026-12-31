# -*- coding: utf-8 -*-
"""A bar's line, which stays one line: its buttons give their words up, a few at a time, before anything wraps.

Browse's three bars took six rows in a narrow window or with large letters, each button with its words. ``Line`` lays
groups side by side and wraps whole groups; told in what order its buttons may show their icon alone (*steps*), it does
that first, as far as the room asks and no further, and gives the words back when there is room. Every control stays in
sight, and says its name when the pointer rests on it.

A button's words are written by its own code while they are away ("Joins (3)"): ``Words`` keeps what was written last,
and a number in brackets stays beside the icon.
"""
from __future__ import annotations

import html
import re
from typing import Callable, Optional, Sequence

from PyQt6.QtCore import QEvent, QObject, Qt
from PyQt6.QtGui import QColor, QPainter, QPen
from PyQt6.QtWidgets import QAbstractButton, QHBoxLayout, QPushButton, QSizePolicy, QToolButton, QToolTip, QWidget

from desktop import theme
from desktop.widgets.flow_layout import FlowWidget
from desktop.widgets.overflow_row import RESTORE_SLACK, _push_button_width, _tool_button_width

#: The room between two groups on a line, and between a line's lines.
GROUP_GAP, LINE_GAP = 12, 3
_NUMBER = re.compile(r"\((\d[\d,]*)\)\s*$")
_NO_GREATEST = 16777215                             # QWIDGETSIZE_MAX


class Group(FlowWidget):
    """Controls that wrap together, onto the next line as one; in a line narrower than all of them,
    among themselves. Hidden while every one of its controls is (*watch*: every one of these), so it
    leaves no gap."""

    def __init__(self, *widgets, gap=2, watch=()):
        super().__init__(margin=0, h_spacing=gap, v_spacing=LINE_GAP)
        self._watched = ()
        for widget in widgets:
            self.add_widget(widget)
        self.watch(*watch)

    def watch(self, *widgets):
        """Hidden, from now on, while every one of *widgets* is."""
        self._watched = widgets
        for widget in widgets:
            widget.installEventFilter(self)
        if widgets and not self._any_shown():
            self.setVisible(False)          # told so: a new widget is only hidden until it is placed

    def _any_shown(self):
        return any(not widget.isHidden() for widget in self._watched)

    def _sync(self):
        shown = self._any_shown()
        if self.isHidden() == shown:
            self.setVisible(shown)

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            self._sync()
        return super().eventFilter(watched, event)


class About(FlowWidget):
    """What is said of the manuscript, beside its tools: it gives way to them down to some 40
    letters, then they take the next line. Before it does, they give up their words, for as much of
    it as ``WANTED`` letters."""

    LEAST, WANTED = 40, 90

    def __init__(self, *widgets):
        super().__init__(margin=0, h_spacing=GROUP_GAP, v_spacing=0)
        for widget in widgets:
            self.add_widget(widget)

    def _letters(self, count: int) -> int:
        return min(self.sizeHint().width(), count * self.fontMetrics().averageCharWidth())

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        least = super().minimumSizeHint()
        least.setWidth(max(least.width(), self._letters(self.LEAST)))
        return least

    def wanted(self) -> int:
        return max(self.minimumSizeHint().width(), self._letters(self.WANTED))

    def narrowest(self) -> int:
        """On a line of its own it wraps at its words."""
        return super().minimumSizeHint().width()


class Yielding(QWidget):
    """Widgets side by side, one of which can be narrower (a library's long name, a list of versions): as wide
    as they ask where the line has the room, less where it has not. *whole*: the line's buttons give up their
    words before it is cut."""

    def __init__(self, *widgets, gap=6, whole=True):
        super().__init__()
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(gap)
        for widget in widgets:
            row.addWidget(widget)
        self._asks = whole
        self.setSizePolicy(QSizePolicy.Policy.Maximum, QSizePolicy.Policy.Preferred)

    def wanted(self) -> int:
        return (self.sizeHint() if self._asks else self.minimumSizeHint()).width()


class Words(QObject):
    """The words beside a button's icon, which can be away: then the icon stands alone, with the number the words
    end in, if any, and the tooltip begins with the words. *keep*: while it answers True they stay."""

    def __init__(self, button: QAbstractButton, keep: Optional[Callable[[], bool]] = None):
        super().__init__(button)
        self.widget, self.away, self._keep = button, False, keep
        self._whole, self._put = button.text(), None    # the words; what stands for them while they are away
        self._named = False                             # the button's accessible name is ours
        button.installEventFilter(self)

    @property
    def whole(self) -> str:
        text = self.widget.text()
        if text != self._put:                           # written by the button's own code
            self._whole, self._put = text, None
        return self._whole

    def _shown(self, away: bool) -> str:
        words = self.whole
        if not away or self.widget.icon().isNull() or (self._keep is not None and self._keep()):
            return words
        number = _NUMBER.search(words)
        return number.group(1) if number else ""

    def width(self, away: bool) -> int:
        text = self._shown(away)
        if isinstance(self.widget, QToolButton):
            width = _tool_button_width(self.widget, text, self._style(text))
        else:
            width = _push_button_width(self.widget, text)
        # measured with the sides it has now
        return width + 2 * (theme.NARROW_PADDING_H - theme.BARE_PADDING_H) * (bool(self.widget.property(theme.BARE_PROPERTY)) - self._bare(text))

    def _bare(self, text: str) -> bool:
        """Whether the button is an icon alone with *text*."""
        return not text and theme.role_of(self.widget) == theme.FLAT_ROLE

    @staticmethod
    def _style(text: str) -> Qt.ToolButtonStyle:
        return Qt.ToolButtonStyle.ToolButtonTextBesideIcon if text else Qt.ToolButtonStyle.ToolButtonIconOnly

    def put(self, away: bool) -> None:
        """The words away, or back. Said again of a button as it is, it changes nothing."""
        words, text = self.whole, self._shown(away)
        self.away = away and text != words
        if self.widget.text() != text:
            self.widget.setText(text)
        self._put = text if self.away else None
        if isinstance(self.widget, QToolButton):
            self.widget.setToolButtonStyle(self._style(text))
        theme.set_bare(self.widget, self._bare(text))
        if self.away and (self._named or not self.widget.accessibleName()):
            self._named = True
            if self.widget.accessibleName() != words:
                self.widget.setAccessibleName(words)
        elif self._named and not self.away:
            self._named = False
            self.widget.setAccessibleName("")

    def eventFilter(self, button, event):  # noqa: N802 - Qt API
        if self.away and event.type() == QEvent.Type.ToolTip:
            words, tip = self.whole, button.toolTip()
            if words.casefold() not in tip.casefold():
                rich = Qt.mightBeRichText(tip)
                tip = f"{html.escape(words)}<br>{tip}" if rich else "\n".join(filter(None, (words, tip)))
            QToolTip.showText(event.globalPos(), tip, button)
            return True
        return False


class Room:
    """The room of a label that can do without: what it says is said elsewhere too. *then*: told when it goes
    (True) and comes back."""

    def __init__(self, label: QWidget, then: Optional[Callable[[bool], None]] = None):
        self.widget, self.away, self._then = label, False, then

    def width(self, away: bool) -> int:
        return 0 if away else self.widget.sizeHint().width()

    def put(self, away: bool) -> None:
        if away != self.away:
            self.away = away
            self.widget.setMaximumWidth(0 if away else _NO_GREATEST)
            if self._then is not None:
                self._then(away)


class Line(FlowWidget):
    """A line of groups, with a thin upright line before each of *ruled* that has a group before it on
    its line of the window. *steps*: what goes, in this order, so that all of it stays one line: the
    ``Words`` and the ``Room`` of each step go together. *always*: words that are always away."""

    def __init__(self, ruled=(), steps: Sequence[Sequence] = (), always: Sequence[Words] = ()):
        super().__init__(margin=0, h_spacing=GROUP_GAP, v_spacing=LINE_GAP)
        self._ruled, self._steps, self._always = tuple(ruled), [tuple(step) for step in steps], tuple(always)
        self._level = 0                                 # how many of the steps are taken
        for words in self._always:
            words.put(True)

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        """The letters that are said of the manuscript add nothing to the window's least width."""
        least = super().minimumSizeHint()
        least.setWidth(max((widget.narrowest() if isinstance(widget, About) else widget.minimumSizeHint().width()
                            for widget in self._shown()), default=0))
        return least

    # -- one line --------------------------------------------------------------------------------

    def _shown(self):
        return [widget for widget in (self.flow.itemAt(at).widget() for at in range(self.flow.count()))
                if widget is not None and not widget.isHidden()]

    def wanted(self) -> int:
        """The width of its groups side by side, as they are now."""
        shown = self._shown()
        return (sum(widget.wanted() if isinstance(widget, (About, Yielding)) else widget.sizeHint().width()
                    for widget in shown) + max(0, len(shown) - 1) * max(0, self.flow.horizontalSpacing()))

    def _widths(self) -> list[int]:
        """The width it wants after no step, after one, and so on."""
        steps = [[part for part in step if part.widget.isVisibleTo(self)] for step in self._steps]
        width = self.wanted() + sum(part.width(False) - part.width(part.away) for step in steps for part in step)
        widths = [width]
        for step in steps:
            width -= sum(part.width(False) - part.width(True) for part in step)
            widths.append(width)
        return widths

    def _level_for(self, width: int) -> tuple[int, bool]:
        """How many steps a line *width* wide asks for, and whether everything is on one line then."""
        wanted = self._widths()
        for level, want in enumerate(wanted):
            if want + (RESTORE_SLACK if level < self._level else 0) <= width:
                return level, True
        return len(self._steps), False

    def _fit(self) -> None:
        if not self.isVisible():
            return
        for words in self._always:
            words.put(True)
        if self._steps:
            self._level, _one = self._level_for(self.width())
            for at, step in enumerate(self._steps):
                for part in step:
                    part.put(at < self._level)

    def heightForWidth(self, width):  # noqa: N802 - Qt API
        if self._steps and self.isVisible():
            level, one = self._level_for(width)
            if one and level != self._level and not any(isinstance(widget, About) for widget in self._shown()):
                return self.sizeHint().height()         # one line, once the words have gone
        return super().heightForWidth(width)

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._fit()

    def showEvent(self, event):  # noqa: N802 - Qt API
        super().showEvent(event)
        self._fit()

    def event(self, event):
        done = super().event(event)
        if event.type() == QEvent.Type.LayoutRequest:       # a group came, went or changed its width
            self._fit()
            self.update()
        return done

    # -- the upright lines -----------------------------------------------------------------------

    def rules(self):
        """Where the upright lines stand: (x, top, bottom) of each."""
        rtl, places = self.isRightToLeft(), []
        shown = [widget.geometry() for widget in self._shown()]
        for group in self._ruled:
            box = group.geometry()
            if group.isHidden() or not any(
                    other.top() <= box.bottom() and other.bottom() >= box.top()
                    and (other.left() > box.right() if rtl else other.right() < box.left()) for other in shown):
                continue
            x = box.right() + GROUP_GAP // 2 if rtl else box.left() - GROUP_GAP // 2
            places.append((x, box.top() + 4, box.bottom() - 4))
        return places

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        draw_rules(self, self.rules())


def draw_rules(widget: QWidget, rules) -> None:
    painter = QPainter(widget)
    painter.setPen(QPen(QColor(theme.shades(theme.is_dark(widget.palette())).disabled_border)))
    for x, top, bottom in rules:
        painter.drawLine(x, top, x, bottom)
    painter.end()


def line(*before, after=(), ruled=(), steps=(), always=()):
    """One line of groups, *after* at its far end; what does not fit goes to the next line. *ruled*, *steps*,
    *always*: ``Line``'s."""
    row = Line(ruled, steps, always)
    for group in before:
        row.flow.addWidget(group, 1 if isinstance(group, (About, Yielding)) else 0)
    if after:
        if not any(isinstance(group, About) for group in before):
            row.flow.addStretch()
        for group in after:
            row.add_widget(group)
    return row


def words(*buttons: QPushButton | QToolButton) -> tuple[Words, ...]:
    return tuple(Words(button) for button in buttons)
