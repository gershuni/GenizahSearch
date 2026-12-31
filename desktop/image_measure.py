# -*- coding: utf-8 -*-
"""Measure: a drag between two points of a manuscript's image shows how far apart they are, and a press on a line
of writing how long it is, how high its letters are, and how far the next line is.

One tool of one image (``desktop/image_scale.py``, which knows the image's scale). While it is on, the pointer
measures; the wheel with Ctrl zooms as before, and the middle button, or Space with a drag, moves the image. The
row under the image says what to do, what was measured, and sets the scale by hand. It is there only while the
tool is on, and the image keeps its size when it comes and goes. The website's side:
``web/static/js/image_scale.js`` and ``web/static/js/line_measure.js``.

What it measured is a tag on the image (``desktop/image_tag.py``), off the writing where there is room: the reader may
drag it elsewhere, or close it, and then it is in the row alone, on every image, until it is asked for there.

The lines of writing are ``word_positions.db``'s, so a press measures one only where that file is, and the image
shown is the one they were found on, the right way up. Their letters are measured on the image itself. All of it
is read off the window's thread, when the tool is first turned on for a page.

Tests: tests/test_desktop_image_scale_qt.py.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import hypot
from typing import Any, Callable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QPointF, Qt
from PyQt6.QtGui import QColor, QImage, QPainter, QPainterPath, QPen, QPolygonF
from PyQt6.QtWidgets import QLineEdit, QPushButton, QSizePolicy, QVBoxLayout, QWidget

from desktop.browse_bars import Group, QuietLabel, QuietText, flat
from desktop.image_scale import FGP, HAND, ImageScale, Photo, suffix_of
from desktop.image_tag import SHOW
from desktop.image_tool import ImageTool, grey_of
from desktop.widgets.flow_layout import FlowText, FlowWidget
from genizah_core import tr
from shared.fgp_writing import page_writing
from shared.image_ruler import Place, angle, fixed, length_text, share, typed_mm
from shared.image_tag import Box, box_of
from shared.line_press import (Figures, PressLine, as_words, band_of, fgp_figures, figures_of, letters_of, line_at, line_text,
                               page_figures, pieces_of, press_lines, reach_of, reading_width, step_to, turned_round)
from shared.word_positions import aspect_agrees, standing
from shared.word_positions_service import (PageLines, file_is_here, get_word_positions_service, kraken_credit,
                                           word_positions_enabled)

STILL = 4                   # pixels a press may move and still be a press
REACH = 12                  # how near an end of the line takes hold of it
_END = 6                    # the circle at an end

DRAG = "Drag between two points on the image: the distance, and the angle to the horizontal."
PRESS = "Press a line of writing: its length, the height of its letters and the distance to the next line."
MOVE = "Ctrl and the wheel zoom. The middle button, or Space with a drag, moves the image."
UNKNOWN = "The scale of this photograph is not known. A drag between two points shows the angle to the horizontal."
MARK = "Drag along a known length on the ruler in the photograph, and type that length."
BY_HAND = "The scale was set by hand, for this photograph only."
PRESS_LATER = "Set the scale by hand, and a press on a line of writing shows its length."
NO_LINES = "The lines of writing are not marked on this image."


# ---- the page's lines, read off the window's thread ----

@dataclass(frozen=True)
class Written:
    """What is known of a page's writing: its lines on each provider's image, and FGP's figures without any."""
    images: tuple[PageLines, ...] = ()
    fgp: tuple[Figures, ...] = ()

    def on(self, whose: Optional[str], width: int, height: int) -> Optional[PageLines]:
        """The lines found on the image of the provider *whose* of these proportions."""
        return next((one for one in self.images if one.provider == whose and aspect_agrees(one.aspect, width, height)), None)


@dataclass(frozen=True)
class Lines:
    """The lines as they are on the image shown, their letters' heights beside them (0: not told)."""
    lines: tuple[PressLine, ...] = ()
    letters: tuple[float, ...] = ()
    of: Any = None              # the page's ``shared.line_measure.Page``


def page_key(photo: Photo) -> tuple:
    """What the page's lines are kept under in the image's ``Reader``, for every tool that asks for them."""
    return "lines", photo.page, photo.pages


def read_page(photo: Photo) -> Optional[Written]:
    service = get_word_positions_service()
    if not service.is_available():
        return None
    sys_id, volume, p_num = photo.page
    images = service.lines(sys_id, volume, p_num)
    return Written(tuple(images), () if images else tuple(fgp_figures(
        page_writing(sys_id, p_num, photo.pages, volume_suffix=suffix_of(photo.page)))))


def way_up(image: QImage, lines: tuple[PressLine, ...]) -> int:
    """1: the image stands as the one these lines were found on; -1: upside down; 0: it cannot be told."""
    small = grey_of(image, 400)
    return standing(as_words(lines, image.width() / image.height()), small.tobytes(), small.shape[1], small.shape[0])


def _read_image(image: QImage, found: PageLines) -> Lines:
    """The page's lines on this image, of the proportions they were found in; none when it does not look right."""
    aspect, lines = image.width() / image.height(), press_lines(found.page)
    way = way_up(image, lines)
    if not way:
        return Lines()
    if way < 0:
        lines = turned_round(lines, aspect)
    wide = reading_width(lines, image.width())
    return Lines(lines, letters_of(lines, grey_of(image, wide)) if wide else (0.0,) * len(lines), found.page)


# ---- the row under the image ----

class Typed(QLineEdit):
    """The known length, or another number, *name*, of so many characters. Enter is its own, not the window's button's."""

    def __init__(self, enter: Callable[[], None], name: str = "Length in cm", most: int = 6) -> None:
        super().__init__()
        self._enter = enter
        self.setMaxLength(most)
        self.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        self.setFixedWidth((most + 1) * self.fontMetrics().horizontalAdvance("0") + 12)
        self.setAccessibleName(tr(name))
        self.setToolTip(tr(name))

    def keyPressEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
            self._enter()
            return
        super().keyPressEvent(event)


class Row(QWidget):
    """What the tool says, and the scale by hand. Its presses are *tool*'s."""

    def __init__(self, tool: "Measure") -> None:
        super().__init__()

        def button(text: str, act: Callable[[], None], icon: Optional[str] = None) -> QPushButton:
            made = flat(QPushButton("" if icon else tr(text)), icon, tip=tr(text), name=tr(text))
            made.setAutoDefault(False)
            made.clicked.connect(lambda _checked=False: act())
            return made
        self.setAccessibleName(tr("Measure"))
        policy = self.sizePolicy()
        policy.setHorizontalPolicy(QSizePolicy.Policy.Ignored)      # it never makes the image's side wider
        self.setSizePolicy(policy)
        self.result = FlowText()
        font = self.result.font()
        font.setBold(True)
        self.result.setFont(font)
        self.hint, self.more = FlowText(), FlowText()      # what to do: in the result's place, and under it
        self.mark = button("Set the scale by hand", tool.start_marking)
        self.typed = Typed(tool.set_by_hand)
        self.typed.textChanged.connect(lambda _text: tool.typed())
        self.ok = button("OK", tool.set_by_hand)
        self.length = Group(QuietLabel(tr("Length in cm"), whole=True), self.typed, self.ok, button("Cancel", tool.leave_marking), gap=4)
        self.forget, self.number = button("Remove", tool.forget), button(SHOW, tool.tag.show)
        self.close_button = button("Close", tool.turn_off, "close")
        first = FlowWidget(margin=0, h_spacing=10, v_spacing=2)
        first.flow.addWidget(self.result, 1)
        first.flow.addWidget(self.hint, 1)
        self.buttons = Group(self.mark, self.length, self.forget, self.number, self.close_button, gap=4)
        first.add_widget(self.buttons)
        self.figures, self.source = FlowText(), QuietText()
        self.second = FlowWidget(margin=0, h_spacing=10, v_spacing=0)
        self.second.add_widget(self.figures)
        self.second.add_widget(self.source)
        column = QVBoxLayout(self)
        column.setContentsMargins(6, 2, 6, 2)
        column.setSpacing(1)
        for part in (first, self.more, self.second):
            column.addWidget(part)
        self.hide()


# ---- the tool ----

class Measure(ImageTool):
    """The tool, its ``button`` and its ``row``, which the host places."""

    name, number = "measure", "measure_number_hidden"

    def __init__(self, scale: ImageScale, make_room: Optional[Callable[[int], None]] = None) -> None:
        super().__init__(scale, make_room)
        self.marking = False                                # the reader draws along a known length
        self.asked = False                                  # the tool is on for that alone (ask_scale)
        self.line: Optional[tuple[Place, Place]] = None
        self.picked, self.over = -1, -1                     # of ``lines``: the pressed one, and the one under the pointer
        self.lines = Lines()
        self._of = ""                                       # the photograph all this is of
        self._lines_of: Any = None                          # and the image ``lines`` are on
        self._presses = word_positions_enabled() and file_is_here()
        self.button = flat(QPushButton(), "straighten", tip=tr("Measure"))
        self.button.setCheckable(True)
        self.button.setToolTip("\n".join([tr("Measure"), tr(DRAG), *([tr(PRESS)] if self._presses else []), tr(MOVE)]))
        self.button.clicked.connect(lambda on: self.turn_on() if on else self.turn_off())
        self.row = Row(self)
        scale.changed.connect(self._image_changed)
        # A turned image gives the line another angle. Queued: this comes while the view is painted.
        scale.moved.connect(self._moved, Qt.ConnectionType.QueuedConnection)
        scale.reader.came.connect(lambda _key: self._image_changed() if self.on else None)

    # -- on and off --

    def turn_on(self) -> None:
        if not self.on:
            super().turn_on()
            self._image_changed()

    def put_down(self) -> None:
        self.marking, self.asked, self.line = False, False, None
        self.picked = self.over = -1
        super().put_down()

    # -- the image, and its lines --

    def _image_changed(self) -> None:
        """Another photograph, another size of the same one, or its scale is known now."""
        if sip.isdeleted(self.view) or sip.isdeleted(self.row):
            return
        photo = self.scale.photo
        name = f"{photo.name} {photo.page}" if photo is not None else ""
        if self.asked and (name != self._of or self.scale.mm):
            self.turn_off()
        if name != self._of:
            self._of, self.line, self._drag, self.marking = name, None, None, False
            self.picked = self.over = -1
            self.tag.anew()
            self.row.typed.clear()
        if self.scale.mm:
            self.marking = False
        self._find_lines()
        self._draw()

    def written(self) -> Optional[Written]:
        """What was read of the page; None before it was, and where there is no file of lines."""
        return self.scale.reader.read(page_key(self.scale.photo)) if self.scale.photo is not None else None

    def _find_lines(self) -> None:
        """``lines``, once they are read; asked for only while the tool is on."""
        photo, reader = self.scale.photo, self.scale.reader
        pixmap = self.view._pixmap
        there = (self._of, pixmap.cacheKey()) if photo is not None else None
        if there != self._lines_of:
            if there is None or self._lines_of is None or there[0] != self._lines_of[0]:
                self.lines = Lines()                        # a sharper image of the page has the same lines
            self._lines_of = there
        if not self.on or not self._presses or photo is None or not photo.page[0] or not photo.page[2]:
            return
        reader.ask(page_key(photo), lambda: read_page(photo))
        written = self.written()
        found = written.on(photo.whose, pixmap.width(), pixmap.height()) if written else None
        if found is None:
            return
        key = "image", photo.page, photo.whose, pixmap.cacheKey()
        if not reader.has(key):
            image = pixmap.toImage()
            reader.ask(key, lambda: _read_image(image, found))
            return
        lines = reader.read(key) or Lines()
        if lines is not self.lines:
            if len(lines.lines) != len(self.lines.lines):
                self.picked = self.over = -1
            self.lines = lines

    def _moved(self) -> None:
        if self.on and self.line is not None and not sip.isdeleted(self.view) and not sip.isdeleted(self.row):
            self._draw()

    # -- what the row says --

    def _hints(self) -> list[str]:
        scale, told = self.scale, self._told
        if self.marking:
            return [MARK]
        if not scale.sure:
            return []
        out = [UNKNOWN] if not scale.mm else [DRAG] if "drag" not in told else []
        written = self.written() if self._presses else None
        if written is not None:
            if not self.lines.lines:
                out.append(NO_LINES)
            elif not scale.mm:
                out.append(PRESS_LATER)
            elif "press" not in told:
                out.append(PRESS)
        if not out and "move" not in told:
            out.append(MOVE)
        return ([BY_HAND] if scale.by == HAND else []) + out

    def _figures(self) -> tuple[list[Figures], str]:
        """The page's blocks in millimetres, and whose they are."""
        written = self.written() if self._presses else None
        if written is None:
            return [], ""
        if self.lines.lines:
            return figures_of(self.lines.of, self.lines.letters, self.scale.mm), kraken_credit(tr, "Lines: {who}")
        if written.fgp and self.scale.by == FGP:
            return list(written.fgp), tr("Measured by the Friedberg Genizah Project")
        return [], ""

    def _draw(self) -> None:
        """The row, the button and what is on the image, as things are now."""
        row, scale = self.row, self.scale
        self.button.setChecked(self.on)
        self.scale.over.update()
        if self._drag is not None and self._drag["moved"]:
            return                                          # a row that grew would move the image under the pointer
        if not self.on:
            if not row.isHidden():
                with self._image_keeps_its_size():
                    row.hide()
            return
        blocks, whose = self._figures()
        result, hint = self.outcome(), " ".join(map(tr, self._hints()))
        texts = {row.result: result, row.hint: "" if result else hint, row.more: hint if result else "",
                 row.figures: "   ".join(page_figures(blocks, tr)), row.source: whose}
        shown = {**{part: bool(texts[part]) for part in (row.result, row.hint, row.more)}, row.mark: scale.sure and not scale.mm and not self.marking,
                 row.length: self.marking, row.forget: scale.by == HAND, row.number: self.tag.quiet and not self.marking,
                 row.second: bool(blocks)}
        row.ok.setEnabled(self.line is not None and typed_mm(row.typed.text()) is not None)
        if row.isVisibleTo(row.parentWidget()) and all(label.text() == text for label, text in texts.items()) \
                and all(part.isHidden() != on for part, on in shown.items()):
            return
        with self._image_keeps_its_size():
            for label, text in texts.items():
                label.setText(text)
            for part, on in shown.items():
                part.setVisible(on)
            row.show()

    def result(self) -> str:
        """The last measurement in words: of the line drawn, or of the line of writing pressed."""
        if self.marking or self.scale.on_screen() is None:
            return ""
        if self.line is not None:
            a, b = self.line
            turned = fixed(angle(*((p.x(), p.y()) for p in map(self.scale.to_view, self.line))), 1) + "\u00b0"
            return f"{length_text(share(a, b) * self.scale.mm, tr('cm'))} \u00b7 {turned}" if self.scale.mm else turned
        if 0 <= self.picked < len(self.lines.lines):
            return line_text(self.lines.lines[self.picked], self.lines.letters[self.picked], self.scale.mm, tr)
        return ""

    def outcome(self) -> str:
        """What the row says of it."""
        return self.result()

    # -- the scale by hand --

    def ask_scale(self) -> None:
        """"Set the scale by hand" was pressed beside the image: a tool that was not on is on for that alone."""
        asked = not self.on
        self.turn_on()
        self.start_marking()
        self.asked = asked

    def start_marking(self) -> None:
        self.marking, self.line, self.picked = True, None, -1
        self.row.typed.clear()
        self._draw()
        self.view.setFocus(Qt.FocusReason.OtherFocusReason)

    def leave_marking(self) -> None:
        if self.asked:
            self.turn_off()
            return
        self.marking = False
        self._draw()

    def typed(self) -> None:
        self.row.ok.setEnabled(self.line is not None and typed_mm(self.row.typed.text()) is not None)

    def set_by_hand(self) -> None:
        """The line drawn is the length typed: the width of the image follows from it."""
        mm = typed_mm(self.row.typed.text())
        long = share(*self.line) if self.line is not None else 0.0
        if self.marking and mm and long:
            self.row.typed.clear()
            self.view.setFocus(Qt.FocusReason.OtherFocusReason)
            self.scale.set_by_hand(mm / long)

    def forget(self) -> None:
        self.scale.forget_hand()

    # -- the reader --

    def escape(self) -> None:
        self.leave_marking() if self.marking else self.turn_off()

    def _leave(self) -> None:
        if self.over >= 0:
            self.over = -1
            self.scale.over.update()

    def _begin(self, at: QPointF) -> None:
        if self.scale.on_screen() is None:
            return
        held, reach, off = -1, float(REACH), QPointF()
        for n, end in enumerate(self.line or ()):
            to = self.scale.to_view(end) - at
            if hypot(to.x(), to.y()) <= reach:
                held, reach, off = n, hypot(to.x(), to.y()), to
        self._drag = {"from": QPointF(at), "off": off, "moved": False, "first": held == 0, "anew": held < 0,
                      "fixed": self.scale.to_image(at) if held < 0 else self.line[1 - held]}

    def _go_on(self, at: QPointF) -> None:
        drag, far = self._drag, at - self._drag["from"]
        if self.scale.on_screen() is None or not (drag["moved"] or hypot(far.x(), far.y()) > STILL):
            return
        if drag["anew"] and not drag["moved"]:
            self.tag.anew()
        drag["moved"], self.picked, self.over = True, -1, -1
        end = self.scale.to_image(at + drag["off"])
        self.line = (end, drag["fixed"]) if drag["first"] else (drag["fixed"], end)
        self.scale.over.update()

    def _end(self, at: QPointF) -> None:
        self._go_on(at)
        moved, self._drag = self._drag["moved"], None
        if moved:
            self._told.add("drag")
        elif not self.marking and self.scale.on_screen() is not None:
            picked, self.picked = self.picked, self._line_under(at)
            if self.picked >= 0:            # one result at a time
                if self.picked != picked:
                    self.tag.anew()
                self.line = None
                self._told.add("press")
        self._draw()
        if moved and self.marking:
            self.row.typed.setFocus(Qt.FocusReason.OtherFocusReason)

    def _line_under(self, at: QPointF) -> int:
        if self.marking or not self.lines.lines or self.scale.on_screen() is None:
            return -1
        return line_at(self.lines.lines, *self.scale.to_image(at, inside=False))

    def _look_under(self, at: QPointF) -> None:
        over = self._line_under(at)
        if over != self.over:
            self.over = over
            self.scale.over.update()

    # -- on the image --

    def paint(self, painter: QPainter) -> None:
        """The scale's layer of this tool: in the view's pixels."""
        if not self.on:
            return
        lines = () if self.marking else self.lines.lines
        if 0 <= self.over < len(lines) and self.over != self.picked:
            painter.setPen(QPen(QColor(255, 255, 255, 178), 1))
            painter.setBrush(QColor(255, 255, 255, 41))
            painter.drawPolygon(self._polygon(band_of(lines[self.over].path, lines[self.over].tall / 2)))
        if self.line is not None:
            self._paint_drawn(painter, *map(self.scale.to_view, self.line))
        elif 0 <= self.picked < len(lines):
            self._paint_picked(painter, lines, lines[self.picked])

    def _polygon(self, places: Any) -> QPolygonF:
        return QPolygonF([self.scale.to_view(place) for place in places])

    def _paint_drawn(self, painter: QPainter, a: QPointF, b: QPointF) -> None:
        for pen in (QPen(QColor(0, 0, 0, 191), 5), QPen(QColor("white"), 2)):
            pen.setCapStyle(Qt.PenCapStyle.RoundCap)
            painter.setPen(pen)
            painter.drawLine(a, b)
        for end in (a, b):
            painter.setBrush(Qt.BrushStyle.NoBrush)
            painter.setPen(QPen(QColor(0, 0, 0, 150), 4))
            painter.drawEllipse(end, _END, _END)
            painter.setBrush(QColor(255, 255, 255, 64))
            painter.setPen(QPen(QColor("white"), 2))
            painter.drawEllipse(end, _END, _END)
        text, drawing = self.result(), self._drag is not None and self._drag["moved"]
        if text:                            # else its length is the reader's to say
            self.tag.paint(painter, text, (a, b), _END, self._written(self.lines.lines), past=_END + 6, far=not drawing, drawing=drawing)

    def _written(self, lines: Any) -> list[Box]:
        """The boxes in the view of these lines of writing, in pieces, and of the scale bar: what the tag keeps off."""
        boxes = [box_of([(p.x(), p.y()) for p in map(self.scale.to_view, piece)]) for piece in pieces_of(lines)]
        bar = self.scale.over.bar_box
        return boxes if bar is None else [*boxes, (bar.left(), bar.top(), bar.right(), bar.bottom())]

    def _paint_picked(self, painter: QPainter, lines: tuple[PressLine, ...], line: PressLine) -> None:
        band = self._polygon(band_of(line.path, line.tall / 2))
        below = lines[line.below] if line.next and 0 <= line.below < len(lines) else None
        step = step_to(line.path, below.path) if below is not None else None
        path = QPainterPath()
        path.addPolygon(band)
        path.closeSubpath()
        next_line = QPainterPath()
        if step is not None:
            path.moveTo(self.scale.to_view(step[0]))
            path.lineTo(self.scale.to_view(step[1]))
            next_line.addPolygon(self._polygon(below.path))
        painter.setBrush(Qt.BrushStyle.NoBrush)
        for shape, colour, width, dashes in ((path, QColor(0, 0, 0, 178), 4, None), (path, QColor("white"), 1.75, None),
                                             (next_line, QColor(0, 0, 0, 178), 3.5, (0.6, 1.7)),
                                             (next_line, QColor("white"), 1.75, (1.2, 3.4))):
            pen = QPen(colour, width, cap=Qt.PenCapStyle.RoundCap, join=Qt.PenJoinStyle.RoundJoin)
            if dashes:
                pen.setDashPattern(dashes)
            painter.setPen(pen)
            painter.drawPath(shape)
        # Most of all it keeps off the next line, which is drawn too.
        a, b = self.scale.to_view(line.path[0]), self.scale.to_view(line.path[-1])
        high = reach_of(((a.x(), a.y()), (b.x(), b.y())), [(p.x(), p.y()) for p in band]) + 2
        self.tag.paint(painter, self.result(), (a, b), high, self._written([*lines, *([below] if step is not None else [])]), past=8, far=True)


__all__ = ["Lines", "Measure", "Row", "Written"]
