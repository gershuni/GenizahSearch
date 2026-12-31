# -*- coding: utf-8 -*-
"""A dependency-free, wrapping "flow" layout for the PyQt6 desktop app.

Qt ships no flow layout out of the box -- only the Qt documentation's own
"Flow Layout" C++ example, which every Python port copies verbatim, bugs and
all. We need one because several desktop toolbars and filter rows (library
chips, filter pills, Composition witness controls) hold a variable number of
small controls: on a low-resolution screen, or at 300% Windows display
scaling, a fixed QHBoxLayout either clips those controls or pushes the whole
window wider than the screen. A flow layout wraps them onto additional rows
instead, growing the container's height rather than its width.

This is a corrected reimplementation, not a straight port: it skips hidden
widgets (so toggling a control's visibility does not leave a gap or reserve
space for it) unless a widget keeps its room when hidden (its size policy's
retainSizeWhenHidden, as Qt's own layouts honour it), and it is RTL-aware,
because large parts of this app's UI are Hebrew and read right-to-left -- a
flow layout that always fills left-to-right would misorder rows for those
screens.

A row that was a QHBoxLayout keeps its look where it fits on one line: an item
given a stretch (``addWidget(w, 1)``, ``insertWidget``, ``setStretchFactor``)
takes the room its line has left, at least its own least width, and a stretch
(``addStretch``, ``insertStretch``) pushes what follows it on its line to the
far end, as in a box layout; where the line is too short, what does not fit
goes to the next line, last item first. An item with a stretch that wraps its
own text or controls (``FlowText``, a FlowWidget) is as tall as it needs at the
width its line gives it.
"""

from __future__ import annotations

import math

from PyQt6.QtCore import QEvent, QPoint, QRect, QSize, Qt
from PyQt6.QtGui import QGuiApplication, QTextDocument, QTextOption
from PyQt6.QtWidgets import QFrame, QLabel, QLayout, QScrollArea, QSizePolicy, QSpacerItem, QStyle, QWidget


class FlowLayout(QLayout):
    """A QLayout that arranges its items left-to-right (or right-to-left),
    wrapping onto additional rows when it runs out of horizontal space.
    """

    def __init__(self, parent=None, margin=-1, h_spacing=-1, v_spacing=-1):
        super().__init__(parent)
        self._h_space = h_spacing
        self._v_space = v_spacing
        self._items = []
        self._stretch = {}      # item -> its stretch factor, as a box layout's
        self._at_end = None     # add_at_end's widget
        self.centred = False    # each line in the middle of the room (a page's few choices)
        if margin >= 0:
            self.setContentsMargins(margin, margin, margin, margin)

    # No __del__ draining the items (the C++ example has a destructor that does):
    # a Python wrapper can be collected while Qt still owns and uses the layout,
    # and emptying it then would strip the controls out of a live window.

    def addItem(self, item):
        self._items.append(item)

    def addWidget(self, widget, stretch=0):  # noqa: N802 - Qt API
        super().addWidget(widget)
        if stretch:
            self._stretch[self._items[-1]] = stretch

    def insertWidget(self, index, widget, stretch=0):  # noqa: N802 - QBoxLayout's
        self.addWidget(widget, stretch)
        self._move_last_to(index)

    def addStretch(self, stretch=0):  # noqa: N802 - QBoxLayout's
        self.insertStretch(-1, stretch)

    def insertStretch(self, index, stretch=0):  # noqa: N802 - QBoxLayout's
        """A stretch, held here (no widget owns it): on its line it takes the room the line has
        left where no item there has a stretch, as a box layout's does."""
        self._items.append(QSpacerItem(0, 0, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum))
        if stretch:
            self._stretch[self._items[-1]] = stretch
        self._move_last_to(index)

    def setStretchFactor(self, widget, stretch):  # noqa: N802 - QBoxLayout's
        for item in self._items:
            if item.widget() is widget:
                self._stretch.pop(item, None)
                if stretch:
                    self._stretch[item] = stretch
                self.invalidate()
                return True
        return False

    def _move_last_to(self, index):
        if 0 <= index < len(self._items) - 1:
            self._items.insert(index, self._items.pop())
        self.invalidate()

    def add_at_end(self, widget):
        """Add *widget* as the last item, placed at the far end of the line it ends (the left
        edge in a right-to-left window) when it fits there after that line's other items, so
        what is set once and left (a settings button, a mode switch) sits apart from what is
        set for each search. Where it does not fit it wraps, as one item, to the start of the
        next line: never a line's lone control pushed to the far side."""
        self.addWidget(widget)
        self._at_end = widget

    def horizontalSpacing(self):
        if self._h_space >= 0:
            return self._h_space
        return self._smart_spacing(QStyle.PixelMetric.PM_LayoutHorizontalSpacing)

    def verticalSpacing(self):
        if self._v_space >= 0:
            return self._v_space
        return self._smart_spacing(QStyle.PixelMetric.PM_LayoutVerticalSpacing)

    def count(self):
        return len(self._items)

    def itemAt(self, index):
        if 0 <= index < len(self._items):
            return self._items[index]
        return None

    def takeAt(self, index):
        if 0 <= index < len(self._items):
            item = self._items.pop(index)
            self._stretch.pop(item, None)
            return item
        return None

    def expandingDirections(self):
        if self._stretch or any(item.widget() is None for item in self._items):
            return Qt.Orientation.Horizontal     # it has room to give out, as a box layout with a stretch
        return Qt.Orientation(0)

    def hasHeightForWidth(self):
        return True

    def heightForWidth(self, width):
        return self._do_layout(QRect(0, 0, width, 0), True)

    def setGeometry(self, rect):
        super().setGeometry(rect)
        self._do_layout(rect, False)

    def sizeHint(self):
        return self._one_row_size()

    def minimumSize(self):
        size = QSize()
        for item in self._visible_items():
            size = size.expandedTo(item.minimumSize())
        margins = self.contentsMargins()
        size += QSize(
            margins.left() + margins.right(), margins.top() + margins.bottom()
        )
        return size

    # -- internals ---------------------------------------------------

    def _visible_items(self):
        """The items laid out: every one but a hidden widget, unless it keeps its room hidden."""
        for item in self._items:
            widget = item.widget()
            if widget is not None and widget.isHidden() and not widget.sizePolicy().retainSizeWhenHidden():
                continue
            yield item

    def _one_row_size(self):
        """The size of laying every visible item out on a single row."""
        margins = self.contentsMargins()
        h_space = self.horizontalSpacing()
        if h_space < 0:
            h_space = self._fallback_spacing()
        v_space = self.verticalSpacing()
        if v_space < 0:
            v_space = self._fallback_spacing()

        total_width = 0
        max_height = 0
        first = True
        for item in self._visible_items():
            if item.widget() is None:
                continue                    # a stretch: no room of its own, no spacing beside it
            item_size = item.sizeHint().expandedTo(item.minimumSize())
            if not first:
                total_width += h_space
            total_width += item_size.width()
            max_height = max(max_height, item_size.height())
            first = False

        size = QSize(total_width, max_height)
        size += QSize(
            margins.left() + margins.right(), margins.top() + margins.bottom()
        )
        return size

    def _is_rtl(self):
        parent = self.parentWidget()
        if parent is not None:
            return parent.layoutDirection() == Qt.LayoutDirection.RightToLeft
        return QGuiApplication.layoutDirection() == Qt.LayoutDirection.RightToLeft

    def _fallback_spacing(self):
        return 6

    def _smart_spacing(self, pm):
        parent = self.parent()
        if parent is None:
            return self._fallback_spacing()
        if isinstance(parent, QWidget):
            style = parent.style()
            spacing = style.pixelMetric(pm, None, parent)
            if spacing < 0:
                return self._fallback_spacing()
            return spacing
        # A parent QLayout: fall back to its own geometry-owning widget.
        spacing = parent.spacing()
        if spacing < 0:
            return self._fallback_spacing()
        return spacing

    def _do_layout(self, rect, test_only):
        margins = self.contentsMargins()
        effective_rect = rect.adjusted(
            margins.left(), margins.top(), -margins.right(), -margins.bottom()
        )
        rtl = self._is_rtl()

        h_space = self.horizontalSpacing()
        v_space = self.verticalSpacing()
        if h_space < 0:
            h_space = self._fallback_spacing()
        if v_space < 0:
            v_space = self._fallback_spacing()

        # The lines: each item in turn on the current line while it fits, a stretch (no widget) on
        # the line it falls on. An item with a stretch counts its least width here; what its line
        # has left is its own when the line is placed.
        lines, line, used = [], [], 0
        for item in self._visible_items():
            if item.widget() is None:
                line.append((item, QSize(0, 0)))
                continue
            least = item.minimumSize()
            item_size = item.sizeHint().expandedTo(least)
            if item in self._stretch:
                item_size.setWidth(least.width())
            if item_size.width() > effective_rect.width() > 0:
                # Wider than a whole line: as wide as the line where the item can be narrower (a
                # chip that shortens its label, desktop/widgets: ElidingChip). Laid out at its own
                # width it ran past the line's edge, cut, or pushed the window wider.
                item_size.setWidth(max(least.width(), effective_rect.width()))
                if item.hasHeightForWidth():
                    # A row that wraps its own controls (the Search tab's Variants row) takes
                    # the lines it needs at that width.
                    item_size.setHeight(max(item_size.height(), item.heightForWidth(item_size.width())))
            started = any(it.widget() is not None for it, _size in line)
            need = used + (h_space if started else 0) + item_size.width()
            # An exactly-full line keeps its last item.
            if need > effective_rect.width() and started:
                lines.append(line)
                line, need = [], item_size.width()
            line.append((item, item_size))
            used = need
        lines.append(line)

        y = effective_rect.y()
        for n, line in enumerate(lines):
            if any(item in self._stretch and item.hasHeightForWidth() for item, _size in line):
                for (item, size), width in zip(line, self._widths(line, effective_rect, h_space)):
                    if item in self._stretch and item.hasHeightForWidth():
                        size.setHeight(max(item.minimumSize().height(), item.heightForWidth(width)))
            line_height = max((size.height() for _item, size in line), default=0)
            if not test_only:
                self._place(line, effective_rect, y, line_height, h_space, rtl)
            if n < len(lines) - 1:
                y += line_height + v_space
        return y + line_height - rect.y() + margins.bottom()

    def _fill(self, line):
        """What takes the room *line* has left: (its place in the line, its factor), its items with a
        stretch, else its stretches."""
        fill = [(k, self._stretch[item]) for k, (item, _size) in enumerate(line) if self._stretch.get(item, 0) > 0]
        return fill or [(k, 1) for k, (item, _size) in enumerate(line) if item.widget() is None]

    def _widths(self, line, effective_rect, h_space):
        """The width of each of *line*'s items: the room the line has left goes to its items with a
        stretch (by their factors, each up to its greatest width), and what these do not take to its
        stretches, as in a box layout."""
        widths, fill = [size.width() for _item, size in line], self._fill(line)
        shown = sum(1 for item, _size in line if item.widget() is not None)
        for fill in (fill, [(k, 1) for k, (item, _size) in enumerate(line) if item.widget() is None]):
            spare = effective_rect.width() - sum(widths) - h_space * max(0, shown - 1)
            if spare <= 0 or not fill:
                continue
            total, given = sum(factor for _k, factor in fill), 0
            for n, (k, factor) in enumerate(fill):
                share = spare - given if n == len(fill) - 1 else spare * factor // total
                given += share
                widths[k] = min(widths[k] + share, line[k][0].maximumSize().width())
        return widths

    def _place(self, line, effective_rect, y, line_height, h_space, rtl):
        """Place one line's items at ``_widths``; on a line with no stretch, ``add_at_end``'s widget
        goes to the far end. Items are laid out left-to-right first; for RTL each item's x is then
        mirrored around the layout's own rect -- not per line -- so every line's leading edge (first
        inserted item) lands on the same right edge, exactly like QStyle.visualRect would, without
        calling it per item."""
        widths, fill = self._widths(line, effective_rect, h_space), self._fill(line)
        shown = [k for k, (item, _size) in enumerate(line) if item.widget() is not None]
        lefts, x = [], effective_rect.x()
        if self.centred and not fill:
            x += max(0, effective_rect.width() - sum(widths) - h_space * max(0, len(shown) - 1)) // 2
        for k, (item, _size) in enumerate(line):
            if item.widget() is not None and k != shown[0]:
                x += h_space
            lefts.append(x)
            x += widths[k]
        if not fill and self._at_end is not None and len(shown) > 1 and line[shown[-1]][0].widget() is self._at_end:
            # After other items on this line, and it fits: to the line's far end
            lefts[shown[-1]] = effective_rect.right() - widths[shown[-1]] + 1
        for k in shown:
            item, size = line[k]
            left, width = lefts[k], widths[k]
            x0 = effective_rect.left() + effective_rect.right() - (left + width - 1) if rtl else left
            item.setGeometry(QRect(QPoint(x0, y + (line_height - size.height()) // 2), QSize(width, size.height())))


class FlowWidget(QWidget):
    """A QWidget that owns a FlowLayout and reports height-for-width to its
    own parent layout, so a QVBoxLayout containing it grows the widget's
    height instead of clipping wrapped rows.
    """

    def __init__(self, parent=None, margin=-1, h_spacing=-1, v_spacing=-1):
        super().__init__(parent)
        self.flow = FlowLayout(self, margin, h_spacing, v_spacing)
        self.setLayout(self.flow)
        policy = QSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Preferred)
        policy.setHeightForWidth(True)
        self.setSizePolicy(policy)

    def add_widget(self, widget):
        self.flow.addWidget(widget)

    def add_at_end(self, widget):
        self.flow.add_at_end(widget)

    def hasHeightForWidth(self):
        return True

    def heightForWidth(self, width):
        return self.flow.heightForWidth(width)


class FlowText(QLabel):
    """A label for a flow layout's line: as wide as its text on one line where the line has the room,
    wrapped at its words where it has not. (A QLabel that wraps asks for a width of its own choosing:
    any text over some 20 letters asked for two lines.) *least*: the letters it gives way to."""

    def __init__(self, text: str = "", parent=None, *, least: int = 12):
        super().__init__(text, parent)
        self._least, self._measured = least, None
        self.setWordWrap(True)
        policy = QSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Preferred)
        policy.setHeightForWidth(True)
        self.setSizePolicy(policy)

    def one_line(self) -> int:
        """The width of its text with no line broken but at a line break of its own."""
        key = (self.text(), self.font().toString())
        if self._measured is None or self._measured[0] != key:
            doc = QTextDocument()
            doc.setDocumentMargin(0)
            doc.setDefaultFont(self.font())
            option = QTextOption()
            option.setWrapMode(QTextOption.WrapMode.NoWrap)
            doc.setDefaultTextOption(option)
            if self.textFormat() == Qt.TextFormat.RichText or Qt.mightBeRichText(self.text()):
                doc.setHtml(self.text())
            else:
                doc.setPlainText(self.text())
            self._measured = (key, math.ceil(doc.idealWidth()) + 2)
        margins = self.contentsMargins()
        return self._measured[1] + margins.left() + margins.right() + 2 * self.margin()

    def sizeHint(self):  # noqa: N802 - Qt API
        width = self.one_line()
        return QSize(width, max(self.heightForWidth(width), self.fontMetrics().height()))

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        return QSize(min(self.one_line(), self._least * self.fontMetrics().averageCharWidth()),
                     self.fontMetrics().height())


class CappedScroll(QScrollArea):
    """*inner*, a widget whose height follows its width (a FlowWidget, a column holding one),
    shown at its own height up to *share* of its parent's height, scrolling beyond: rows whose
    items have no limit (a filter's chips, a sentence of its words) take no more of the window
    than that at any text size, every item stays reachable, and what is below keeps the rest. It
    never scrolls sideways: its least width is *inner*'s and room for the scroll bar."""

    def __init__(self, inner: QWidget, share: float = 0.45, parent=None):
        super().__init__(parent)
        self._share = share
        self._watched = None
        self.setWidget(inner)
        inner.setAutoFillBackground(False)               # setWidget paints it; the window shows
        self.setWidgetResizable(True)
        self.setFrameShape(QFrame.Shape.NoFrame)
        self.viewport().setAutoFillBackground(False)     # the window's own background shows
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        policy = QSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Maximum)
        policy.setHeightForWidth(True)
        self.setSizePolicy(policy)
        inner.installEventFilter(self)
        self._watch_parent()

    def most(self) -> int:
        """*share* of the parent's height; no limit before it has one."""
        parent = self.parentWidget()
        return int(parent.height() * self._share) if parent is not None and parent.height() > 0 else 1 << 24

    def _watch_parent(self):
        parent = self.parentWidget()
        if parent is not self._watched:
            if self._watched is not None:
                self._watched.removeEventFilter(self)
            if parent is not None:
                parent.installEventFilter(self)
            self._watched = parent

    def event(self, event):
        if event.type() == QEvent.Type.ParentChange and hasattr(self, "_watched"):   # not while made
            self._watch_parent()
        return super().event(event)

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if ((watched is self.widget() and event.type() == QEvent.Type.LayoutRequest)
                or (watched is getattr(self, "_watched", None) and event.type() == QEvent.Type.Resize)):
            self.updateGeometry()          # what it holds, or the room it may take, changed
        return super().eventFilter(watched, event)

    def _content(self, width: int) -> int:
        inner = self.widget()
        height = inner.heightForWidth(width)
        return height if height >= 0 else inner.sizeHint().height()

    def hasHeightForWidth(self):  # noqa: N802 - Qt API
        return True

    def heightForWidth(self, width):  # noqa: N802 - Qt API
        return min(self._content(width), self.most())

    def sizeHint(self):  # noqa: N802 - Qt API
        hint = self.widget().sizeHint()
        return QSize(hint.width(), self.heightForWidth(self.width() if self.width() > 0 else hint.width()))

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        width = self.widget().minimumSizeHint().width() + self.verticalScrollBar().sizeHint().width()
        return QSize(width, self.sizeHint().height())


class ScrollPane(QScrollArea):
    """*inner*, a pane whose rows wrap (a column holding FlowWidgets), scrolling down where its place
    is shorter than its rows need: a splitter, and a window, take a widget's least height from its
    layout's least size, which counts one line of each wrapping row, so a pane given that ran its
    lines over what follows it, and a pane held at its rows' height (some 850 px for Parallels
    Search's at 800 px wide and the largest text) made the window taller than the screen allows.

    Its content is as wide as it and as tall as its place, never shorter than its layout needs at
    that width (each row as tall as its lines), and never scrolls sideways: the pane's least width is
    *inner*'s and room for the scroll bar. Its least height is *lines* lines of text, or the whole
    pane where that is less. Its size hint is *inner*'s at its width, so where its place has room
    (the usual sizes) it is shown whole and as tall as before, with no scroll bar."""

    def __init__(self, inner: QWidget, lines: int = 4, parent=None):
        super().__init__(parent)
        self._lines, self._hint = lines, None
        self.setWidget(inner)                            # not resizable: _fit gives it its size
        inner.setAutoFillBackground(False)               # setWidget paints it; the window shows
        self.setFrameShape(QFrame.Shape.NoFrame)
        self.viewport().setAutoFillBackground(False)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Preferred)   # not a scroll area's Expanding
        inner.installEventFilter(self)

    def need(self, width: int) -> int:
        """*inner*'s least height at *width*: each wrapping row as tall as its lines, the rest at its least."""
        inner = self.widget()
        layout, m = inner.layout(), inner.contentsMargins()
        width = max(width, inner.minimumSizeHint().width()) - m.left() - m.right()
        height = layout.minimumHeightForWidth(width) if layout.hasHeightForWidth() else -1
        return (height if height >= 0 else layout.totalMinimumSize().height()) + m.top() + m.bottom()

    def _width(self) -> int:
        return self.viewport().width() if self.isVisible() else self.widget().sizeHint().width()

    def _fit(self):
        port, width = self.viewport(), self.viewport().width()
        size = QSize(width, max(port.height(), self.need(width)))
        if self.widget().size() != size:
            self.widget().resize(size)
        hint = self.sizeHint()
        if hint != self._hint:                          # its rows took more or fewer lines
            self._hint = hint
            self.updateGeometry()

    def resizeEvent(self, event):  # noqa: N802 - Qt API (also the viewport's, as a scroll bar comes or goes)
        super().resizeEvent(event)
        self._fit()

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if watched is self.widget() and event.type() == QEvent.Type.LayoutRequest:
            self._fit()                                  # what it holds changed
        return super().eventFilter(watched, event)

    def sizeHint(self):  # noqa: N802 - Qt API
        hint = self.widget().sizeHint()
        return QSize(hint.width(), max(hint.height(), self.need(self._width())))

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        width = self.widget().minimumSizeHint().width() + self.verticalScrollBar().sizeHint().width()
        return QSize(width, min(self._lines * self.fontMetrics().lineSpacing(), self.need(self._width())))


def flow_group(*widgets, spacing=4):
    """*widgets* side by side in one box, which a FlowWidget wraps as one: a label with its
    field, or a field with the buttons that act on it, never split across two lines."""
    from PyQt6.QtWidgets import QHBoxLayout

    box = QWidget()
    row = QHBoxLayout(box)
    row.setContentsMargins(0, 0, 0, 0)
    row.setSpacing(spacing)
    for widget in widgets:
        row.addWidget(widget)
    return box
