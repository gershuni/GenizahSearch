# -*- coding: utf-8 -*-
"""What fits in a gap of the manuscript, on its image: a drag across a hole, a stain or a torn edge says about how
many letters it took in this scribe's hand; words the reader types are drawn over it as wide as this hand writes them,
and said to fit or not; and a press on a word, or a box round any piece, gives a copy of its ink to lay there.

One tool of one image (``desktop/image_tool.py``), in Browse, the Manuscript Viewer and the Joins Lab's own fragment
(``desktop/image_scale.py`` places it). It asks for no size of the photograph. The hand that measures is the page's own,
from the places of its words (``word_positions.db``); where they are not known, and wherever the reader wants another,
it is learned from a stretch of clear writing the reader marks. The sums are ``shared/gap_tool.py``'s and
``shared/gap_letters.py``'s, as the website's (``web/static/js/gap_tool.js``).

The photograph is never changed: a copy is its ink in another colour, there while the tool is on. What was laid on an
image is kept for that image alone, in a small file of the program's own (``Keeping``).

The number on the image is a tag (``desktop/image_tag.py``): the reader may drag it elsewhere, or close it.

Tests: tests/test_desktop_gap_tool_qt.py.
"""
from __future__ import annotations

import json
import logging
import os
from dataclasses import replace
from math import ceil, hypot
from typing import Any, Callable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QCoreApplication, QEvent, QObject, QPoint, QPointF, QRectF, QSize, Qt, QTimer, pyqtSignal
from PyQt6.QtGui import QColor, QFont, QFontDatabase, QFontMetricsF, QImage, QPainter, QPainterPath, QPen, QPixmap, QPolygonF, QTransform
from PyQt6.QtWidgets import QLineEdit, QPushButton, QSizePolicy, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import Group, QuietLabel, flat
from desktop.image_scale import ImageScale
from desktop.image_tag import SHOW
from desktop.image_tool import ImageTool, grey_of
from desktop.widgets import _right_to_left
from desktop.widgets.flow_layout import FlowText, FlowWidget
from genizah_core import Config, tr
from shared.atomic_io import read_bytes, write_bytes_atomic
from shared.gap_letters import FITS, Fitting, Hand
from shared.gap_tool import (FONT, INK, PALE, WORDS, Gap, KeptGaps, Laid, Marked, Outline, Piece, Place, Stretch, as_shown, box_of,
                             count_text, covered, fit_text, gap_of, grown, ink_of, inside, is_dark, laid, marked, mean, middle_of,
                             off_line, page_hands, piece_now, under, word_at, words_from)
from shared.word_positions import aspect_agrees

logger = logging.getLogger("genizah." + __name__)

#: The hand the typed words are drawn in, as on the website: a square hand of the Genizah's time. The released file,
#: since Qt does not read the website's packed one; its licence is beside it.
FACE = os.path.join("shared", "fonts", "keter-aram-tsova", "KeterAramTsova.ttf")
#: Where the file cannot be read, and for letters it has not.
NEXT_FACES = ("David", "Frank Ruehl", "Noto Serif Hebrew", "Noto Sans Hebrew")

STILL = 4                   # pixels a press may move and still be a press
REACH = 12                  # how near an end of the gap takes hold of it
STEP = 1                    # degrees a press on Turn turns a copy
_LEAST_BOX = 8              # pixels: a smaller box is a slip of the hand
_MOST_SIDE = 1600           # pixels of a copy's picture
_DRAWN = 200                # pixels: the size the typed words are laid out in, then drawn as large as the hand

TITLE = "What fits in a gap"
DRAG = "Drag across a gap, from one letter in sight to the next: about how many letters it held, counting spaces."
BY_MARK = ("Drag across a gap, from one letter in sight to the next: about how many letters it held, counting spaces, by the "
           "writing you marked.")
PRESS = "Press a word for a copy of it, to lay over the gap."
FIRST = ("First mark some clear writing: drag along it, and type what is written there, or how many letters it has, counting "
         "spaces.")
CHECK = "Drag along some clear writing, and correct the words if they were misread."
BOX = "Drag a box round a piece of the image, for a copy of the ink in it, to lay over the gap."
MOVE = "Ctrl and the wheel zoom. The middle button, or Space with a drag, moves the image."

_WORDS_INK, _WRONG_INK, _EDGE = QColor("#123abc"), QColor("#a11212"), QColor("#1d4ed8")


# ---- what was laid on each image ----

class Keeping(QObject):
    """One for the program. ``changed``: the image whose copies are others now, and the tool that changed them. Its own
    file, beside the settings and not in them: the settings are read whole in many places and written whole at every
    change, and this changes with every copy that is moved."""

    changed = pyqtSignal(str, object)
    FILE = "gaps.json"
    SOON = 400                  # milliseconds: a copy that is being moved is written once

    def __init__(self) -> None:
        super().__init__()
        self._all: Any = None               # read once, when the tool is first opened
        self._waits = False
        self._kept = KeptGaps(self._read, self._hold)
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.timeout.connect(self.write)
        app = QCoreApplication.instance()
        if app is not None:
            app.aboutToQuit.connect(self.write)

    def path(self) -> str:
        return os.path.join(Config.INDEX_DIR, self.FILE)

    def _read(self) -> Any:
        if self._all is None:
            try:
                self._all = json.loads(read_bytes(self.path(), budget=0).decode("utf-8"))
            except (FileNotFoundError, ValueError):
                self._all = {}
            except OSError as error:        # another program holds it: asked for again the next time, and not written over
                logger.warning("could not read %s: %s", self.path(), error)
                return {}
        return self._all

    def _hold(self, everything: dict) -> None:
        if self._all is not None:
            self._all, self._waits = everything, True
            self._soon.start(self.SOON)

    def get(self, name: str) -> Laid:
        return self._kept.get(name)

    def set(self, name: str, one: Laid, by: Any) -> None:
        self._kept.set(name, one)
        self.changed.emit(name, by)

    def write(self) -> None:
        """What waits to be written."""
        self._soon.stop()
        if self._waits:
            self._waits = False
            try:
                write_bytes_atomic(self.path(), json.dumps(self._all, separators=(",", ":")).encode("utf-8"))
            except OSError as error:
                logger.warning("could not write %s: %s", self.path(), error)


_keeping: Optional[Keeping] = None


def keeping() -> Keeping:
    global _keeping
    if _keeping is None:
        _keeping = Keeping()
    return _keeping


# ---- the typed words, and the picture of a copy ----

_face: Optional[QFont] = None


def face() -> QFont:
    """The font of the typed words. Its file is read when the tool is first opened."""
    global _face
    if _face is None:
        there = QFontDatabase.addApplicationFont(Config.resource_path(FACE))
        if there < 0:
            logger.warning("the font %s could not be read", FACE)
        _face = QFont()
        _face.setFamilies([*(QFontDatabase.applicationFontFamilies(there) if there >= 0 else ()), *NEXT_FACES])
        _face.setPixelSize(_DRAWN)
        _face.setHintingPreference(QFont.HintingPreference.PreferNoHinting)
    return _face


def words_path(text: str) -> tuple[QPainterPath, float]:
    """The words as a shape, their right end at 0 and their middle's height at 0; and how wide they are."""
    text = "\u200f" + text                  # from the right also where a point or a figure comes first
    size, path = QFontMetricsF(face()), QPainterPath()
    wide = size.horizontalAdvance(text)
    path.addText(-wide, (size.ascent() - size.descent()) / 2, face(), text)
    return path, wide


def cut_out(pixmap: QPixmap, outline: Outline, colour: tuple[int, int, int]) -> tuple[QRectF, QPixmap]:
    """The ink of the image inside *outline*, in *colour*: where it was, in the image's pixels, and its picture."""
    wide = pixmap.width()
    shape = QPolygonF([QPointF(x * wide, y * wide) for x, y in outline])
    there = shape.boundingRect().toAlignedRect().intersected(pixmap.rect())
    if there.isEmpty():
        return QRectF(), QPixmap()
    small = min(1.0, _MOST_SIDE / max(there.width(), there.height()))
    image = QImage(ceil(there.width() * small), ceil(there.height() * small), QImage.Format.Format_RGBA8888)
    image.fill(Qt.GlobalColor.transparent)
    painter = QPainter(image)
    painter.setRenderHints(QPainter.RenderHint.Antialiasing | QPainter.RenderHint.SmoothPixmapTransform)
    painter.scale(image.width() / there.width(), image.height() / there.height())
    painter.translate(-there.topLeft())
    path = QPainterPath()
    path.addPolygon(shape)
    painter.setClipPath(path)
    painter.drawPixmap(there.topLeft(), pixmap, there)
    painter.end()
    import numpy as np
    size = image.sizeInBytes()
    ink = ink_of(np.frombuffer(image.constBits().asstring(size), np.uint8), colour).tobytes()
    made = QImage(ink, image.width(), image.height(), image.bytesPerLine(), QImage.Format.Format_RGBA8888)
    return QRectF(there), QPixmap.fromImage(made)


def _on_image(image: QImage, hand: Optional[Hand]) -> tuple[Optional[Hand], Any]:
    """The page's hand as it is on this image, and the image's shades, small (``is_dark``)."""
    small = grey_of(image, 400)
    if hand is not None:
        hand = as_shown(hand, image.width() / image.height(), small.tobytes(), small.shape[1], small.shape[0])
    return hand, small[::2, ::2]


# ---- the row ----

class _Words(QLineEdit):
    """Words the reader types. Enter is its own, not the window's button's."""

    def __init__(self, name: str, enter: Optional[Callable[[], None]] = None) -> None:
        super().__init__()
        self._enter = enter
        self.setMaxLength(120)
        self.setAccessibleName(name)
        self.setToolTip(name)
        self.textChanged.connect(self._turn_to)

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        """Room for some four words, in letters of its font."""
        hint = super().sizeHint()
        hint.setWidth(self.fontMetrics().horizontalAdvance("\u05d0" * 22))
        return hint

    def _turn_to(self, text: str) -> None:
        """Written from the side its letters run from."""
        if text.strip():
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft if _right_to_left(text) else Qt.LayoutDirection.LeftToRight)
        else:
            self.unsetLayoutDirection()

    def keyPressEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
            if self._enter is not None:
                self._enter()
            return
        super().keyPressEvent(event)


class Row(QWidget):
    """What the tool says and asks. Its presses are *tool*'s."""

    def __init__(self, tool: "GapTool") -> None:
        super().__init__()

        def button(text: str, act: Callable[[], None], icon: Optional[str] = None) -> QPushButton:
            made = flat(QPushButton("" if icon else tr(text)), icon, tip=tr(text), name=tr(text))
            made.setAutoDefault(False)
            made.clicked.connect(lambda _checked=False: act())
            return made

        def turning(text: str, by: int, icon: str) -> QPushButton:
            made = button(text, lambda: tool.turn(by), icon)
            made.setAutoRepeat(True)            # held, it goes on turning
            made.setAutoRepeatDelay(400)
            made.setAutoRepeatInterval(60)
            return made
        self.setAccessibleName(tr(TITLE))
        policy = self.sizePolicy()
        policy.setHorizontalPolicy(QSizePolicy.Policy.Ignored)      # it never makes the image's side wider
        self.setSizePolicy(policy)
        self.result, self.fit = FlowText(), FlowText()
        for answer in (self.result, self.fit):
            font = answer.font()
            font.setBold(True)
            answer.setFont(font)
        self.hint, self.more = FlowText(), FlowText()       # what to do: in the answer's place, and under it
        self.typed = _Words(tr("Do these words fit?"))
        self.typed.textChanged.connect(lambda _text: tool._draw())
        self.trying = Group(QuietLabel(tr("Do these words fit?"), whole=True), self.typed, self.fit, gap=6)
        self.shown = _Words(tr("What is written there"), tool.show_hand)
        self.shown.textChanged.connect(lambda _text: tool._draw())
        self.ok, self.cancel = button("OK", tool.show_hand), button("Cancel", tool.leave_marking)
        self.marking = Group(QuietLabel(tr("What is written there"), whole=True), self.shown, self.ok, self.cancel, gap=6)
        self.cut = QPushButton(tr("Copy a piece"))
        self.cut.setToolTip(tr(BOX))
        self.cut.setCheckable(True)
        self.cut.setAutoDefault(False)
        theme.set_role(self.cut, theme.TOGGLE_ROLE, narrow=True)
        self.cut.clicked.connect(tool.set_boxing)
        self.other, self.another = button("Measure by other writing", tool.start_marking), button("Mark other writing", tool.start_marking)
        self.forget, self.clear = button("Remove the mark", tool.forget_mark), button("Remove the copies", tool.clear)
        self.number = button(SHOW, tool.tag.show)
        self.left, self.right = turning("Turn the copy left", -STEP, "rotate_left"), turning("Turn the copy right", STEP, "rotate_right")
        self.remove = button("Remove the copy", tool.remove, "delete")
        self.copy = Group(self.left, self.right, self.remove, gap=0)
        self.close_button = button("Close", tool.turn_off, "close")
        first = FlowWidget(margin=0, h_spacing=10, v_spacing=2)
        first.flow.addWidget(self.result, 1)
        first.flow.addWidget(self.hint, 1)
        first.add_widget(self.close_button)
        second = FlowWidget(margin=0, h_spacing=8, v_spacing=2)
        for part in (self.trying, self.marking, self.copy, self.cut, self.other, self.another, self.forget, self.clear, self.number):
            second.add_widget(part)
        column = QVBoxLayout(self)
        column.setContentsMargins(6, 2, 6, 2)
        column.setSpacing(1)
        for part in (first, self.more, second):
            column.addWidget(part)
        self.hide()


# ---- the tool ----

class GapTool(ImageTool):
    """The tool, its ``button`` and its ``row``, which the host places."""

    name, number = "gap", "gap_number_hidden"

    def __init__(self, scale: ImageScale, make_room: Optional[Callable[[int], None]] = None) -> None:
        super().__init__(scale, make_room)
        self.laid = Laid()                                  # what the reader did on this image
        self.page: Optional[Hand] = None                    # the page's own hand on it
        self.waiting = True                                 # whether there is one is not known yet
        self.showing = self.boxing = False                  # the reader marks other writing; draws a box round a piece
        self.stretch: Optional[Stretch] = None              # the writing being marked
        self.picked = -1                                    # of ``laid.pieces``
        self._of = self._typed_on = ""                      # the image all this is of, and the one the words were typed on
        self._page_on: Any = None                           # whose image ``page`` is on
        self._ground: Any = None                            # the image's shades, small
        self._box: Optional[tuple[QPointF, QPointF]] = None
        self._filled = ""                                   # what was put in "What is written there" for the reader
        self._copies: dict[tuple, tuple[QRectF, QPixmap]] = {}
        self._path: tuple[str, Any] = "", None
        self.button = flat(QPushButton(), "space_bar", tip="\n".join([tr(TITLE), tr(DRAG), tr(MOVE)]), name=tr(TITLE))
        self.button.setCheckable(True)
        self.button.clicked.connect(lambda on: self.turn_on() if on else self.turn_off())
        self.row = Row(self)
        scale.changed.connect(self._image_changed)
        scale.view.image_changed.connect(self._image_changed)       # a sharper image of the page, too
        scale.reader.came.connect(self._came)
        keeping().changed.connect(self._changed_elsewhere)

    # -- on and off --

    def turn_on(self) -> None:
        if not self.on:
            super().turn_on()
            self._of = ""                                   # as it was left, here or in another window
            self._image_changed()

    def put_down(self) -> None:
        self.showing = self.boxing = False
        self.stretch, self._box, self.picked = None, None, -1
        self._copies.clear()
        super().put_down()

    def escape(self) -> None:
        """One thing at a time, the last one first."""
        box = next((box for box in (self.row.typed, self.row.shown) if box.hasFocus() and box.text()), None)
        if self._drag is not None:
            self._undo()
        elif box is not None:
            box.clear()
        elif self.boxing:
            self.set_boxing(False)
        elif self.showing:
            self.leave_marking()
        elif self.picked >= 0:
            self.pick(-1)
        else:
            self.turn_off()

    # -- the image, and the hand on it --

    def _gone(self) -> bool:
        return sip.isdeleted(self.view) or sip.isdeleted(self.row)

    def _came(self, _key: Any) -> None:
        self._image_changed()

    def _image_changed(self) -> None:
        """Another photograph, another size of the same one, or its hand is known now."""
        if not self.on or self._gone():
            return
        photo = self.scale.photo
        name = f"{photo.name} {photo.page}" if photo is not None else ""
        if name != self._of:
            self._of, self.page, self._page_on, self._ground, self.waiting = name, None, None, None, True
            self.stretch = self._drag = self._box = None
            self.tag.anew()
            self.showing = self.boxing = False
            self.picked, self.laid = -1, keeping().get(name) if name else Laid()
            self.row.shown.clear()
            if name and name != self._typed_on:             # a page drawn anew keeps the words
                self._typed_on = name
                self.row.typed.clear()
        self._find_hand()
        self._draw()

    def _find_hand(self) -> None:
        """``page``, once it is read: the hand of the page's words where the image is known to be the page's own, in the
        proportions they were found in."""
        photo, reader, pixmap = self.scale.photo, self.scale.reader, self.view._pixmap
        self.waiting = True
        if photo is None:
            return
        if self._page_on != photo.whose:
            self.page, self._page_on = None, photo.whose
        hand = None
        if photo.whose and photo.page[0] and photo.page[2]:
            key = "gap hands", photo.page
            reader.ask(key, lambda: page_hands(*photo.page))
            if not reader.has(key):
                self.waiting = self.page is None
                return
            aspect, hand = (reader.read(key) or {}).get(photo.whose) or (0.0, None)
            if hand is not None and not aspect_agrees(aspect, pixmap.width(), pixmap.height()):
                hand = None
        key = "gap image", photo.page, photo.whose, pixmap.cacheKey()
        if reader.has(key):
            self.page, self._ground = reader.read(key) or (None, None)
        else:
            image = pixmap.toImage()
            reader.ask(key, lambda: _on_image(image, hand))
        self.waiting = hand is not None and self.page is None and not reader.has(key)

    def _changed_elsewhere(self, name: str, by: Any) -> None:
        """The same image is on show in another window, and the reader moved a copy there."""
        if by is not self and self.on and name == self._of and self._drag is None and not self._gone():
            self.laid = keeping().get(name)
            self.picked = -1
            self._draw()

    def _set(self, *, keep: bool = True, **changes: Any) -> None:
        self.laid = replace(self.laid, **changes)
        if keep and self._of:
            keeping().set(self._of, self.laid, self)

    @property
    def hand(self) -> Any:
        """The hand that measures: the one the reader marked on this image, else the page's."""
        return self.laid.hand or self.page

    @property
    def marking(self) -> bool:
        """The reader is to mark some writing to measure by."""
        return self.showing or self.hand is None

    @property
    def known(self) -> bool:
        """Where the words of the page are is known."""
        return self.page is not None and bool(self.page.words)

    def measured(self) -> Optional[Gap]:
        return None if self.showing or self.waiting else gap_of(self.hand, self.laid.gap)

    def fitting(self, gap: Optional[Gap]) -> Optional[Fitting]:
        return gap.fits(self.row.typed.text()) if gap is not None and self.row.typed.text() else None

    # -- what the row says --

    def _hints(self) -> list[str]:
        told = self._told
        if self.waiting:
            return [tr("Loading...")] if self.scale.photo is not None else []
        if self.marking:
            return [tr(CHECK if self.known else FIRST)]
        if self.picked >= 0:
            return [tr(WORDS["copy"]).format(n=self.picked + 1)]
        out = [] if self.laid.gap else [tr(BY_MARK if self.laid.hand else DRAG)]
        if self.known and not self.laid.pieces and "copy" not in told:
            out.append(tr(PRESS))
        return out or ([tr(MOVE)] if "move" not in told else [])

    def _draw(self) -> None:
        """The row, the button and what is on the image, as things are now."""
        row = self.row
        self.button.setChecked(self.on)
        self.scale.over.update()
        if self._drag is not None:
            return                                          # a row that grew would move the image under the pointer
        if not self.on:
            if not row.isHidden():
                with self._image_keeps_its_size():
                    row.hide()
            return
        gap, there, marking, laid_here = self.measured(), not self.waiting, self.marking, self.laid
        result, hint = count_text(gap.letters(), tr) if gap else "", " ".join(self._hints())
        texts = {row.result: result, row.hint: "" if result else hint, row.more: hint if result else "",
                 row.fit: fit_text(self.fitting(gap), tr)}
        shown = {**{part: bool(texts[part]) for part in (row.result, row.hint, row.more)},
                 row.fit: bool(texts[row.fit]), row.trying: there and not marking, row.marking: there and marking,
                 row.cancel: self.showing and self.hand is not None, row.copy: there and self.picked >= 0, row.cut: there,
                 row.other: there and not marking and laid_here.hand is None, row.another: there and not marking and laid_here.hand is not None,
                 row.forget: there and not marking and laid_here.hand is not None, row.clear: there and bool(laid_here.pieces),
                 row.number: self.tag.quiet and gap is not None}
        row.cut.setChecked(self.boxing)
        row.ok.setEnabled(self.stretch is not None and self._from_mark() is not None)
        if row.isVisibleTo(row.parentWidget()) and all(label.text() == text for label, text in texts.items()) \
                and all(part.isHidden() != on for part, on in shown.items()):
            return
        hidden = self._below()
        with self._image_keeps_its_size():
            for label, text in texts.items():
                label.setText(text)
            for part, on in shown.items():
                part.setVisible(on)
            row.show()
        if hidden <= 0 < self._below():                     # the row took the room the gap was seen in
            self._scroll(QPoint(0, -ceil(self._below())))

    def _below(self) -> float:
        """How many pixels under the view's lower edge the gap, or the writing being marked, reaches."""
        line = self.stretch if self.marking else self.laid.gap
        if line is None or self.scale.on_screen() is None:
            return 0.0
        return max(self.scale.to_view(end).y() for end in line) + REACH - self.view.viewport().height()

    # -- writing to measure by --

    def start_marking(self) -> None:
        self.showing, self.boxing, self.stretch = True, False, None
        self._draw()
        self.view.setFocus(Qt.FocusReason.OtherFocusReason)

    def leave_marking(self) -> None:
        self.showing, self.stretch = False, None
        self._draw()

    def _from_mark(self) -> Optional[Marked]:
        if self.stretch is None:
            return None
        a, b = map(self.scale.to_view, self.stretch)        # to the right as the reader sees it
        left, right = self.stretch if a.x() < b.x() else self.stretch[::-1]
        far = hypot(right[0] - left[0], right[1] - left[1])
        return marked(self.stretch, self.row.shown.text(), ((right[0] - left[0]) / far, (right[1] - left[1]) / far)) if far else None

    def show_hand(self) -> None:
        """What is written along the stretch was typed: the hand is learned from it."""
        got = self._from_mark() if self.marking else None
        if got is not None:
            self.showing, self.stretch = False, None
            self._set(hand=got)
            self.row.shown.clear()
            self._draw()
            self.view.setFocus(Qt.FocusReason.OtherFocusReason)

    def forget_mark(self) -> None:
        self._set(hand=None)
        self._draw()

    def _ask(self) -> None:
        """What is written along the stretch: the words the page is known to have there, for the reader to correct."""
        found, box = under(self.page, *self.stretch) if self.known else None, self.row.shown
        if found is not None:
            self.stretch = found[1]
        if not box.text() or box.text() == self._filled:
            self._filled = found[0] if found is not None else ""
            box.setText(self._filled)
        self._draw()
        box.setFocus(Qt.FocusReason.OtherFocusReason)

    # -- copies --

    def set_boxing(self, on: bool) -> None:
        self.boxing = on
        self._draw()

    def pick(self, n: int) -> None:
        self.picked = n
        self._draw()

    def _add(self, outline: Outline, way: Optional[Place]) -> None:
        self._set(pieces=(*self.laid.pieces, laid(outline, way, self.measured(), self.laid.pieces, self.scale.aspect)))
        self.picked = len(self.laid.pieces) - 1
        self._told.add("copy")

    def _change(self, *, keep: bool = True, **changes: Any) -> None:
        """The picked copy, moved or turned."""
        pieces = list(self.laid.pieces)
        pieces[self.picked] = replace(pieces[self.picked], **changes)
        self._set(keep=keep, pieces=tuple(pieces))

    def turn(self, by: int) -> None:
        if self.picked >= 0:
            self._change(turn=self.laid.pieces[self.picked].turn + by)
            self._draw()

    def _nudge(self, across: int, down: int) -> None:
        if self.scale.on_screen() is not None:
            self._change(at=self.scale.to_image(self.scale.to_view(self.laid.pieces[self.picked].at) + QPointF(across, down)))
            self._draw()

    def remove(self) -> None:
        if self.picked >= 0:
            self._set(pieces=self.laid.pieces[:self.picked] + self.laid.pieces[self.picked + 1:])
            self.pick(-1)
            self.view.setFocus(Qt.FocusReason.OtherFocusReason)     # its button is gone

    def clear(self) -> None:
        self._set(pieces=())
        self.pick(-1)

    # -- the keyboard --

    def _key(self, watched: QObject, kind: QEvent.Type, event: Any) -> bool:
        if watched is self.view and kind != QEvent.Type.KeyRelease and not self.waiting:
            act = self._act_of(event.key(), event.modifiers())
            if act is not None:
                # Claimed before a shortcut of the window's has it, then done; not in the middle of a drag, which
                # holds the picked copy.
                if kind == QEvent.Type.ShortcutOverride:
                    event.accept()
                elif self._drag is None:
                    act()
                return True
        return super()._key(watched, kind, event)

    def _act_of(self, key: int, held: Qt.KeyboardModifier) -> Optional[Callable[[], None]]:
        """What a key does on the image: Tab goes from copy to copy, and then on; the arrows move the picked one."""
        shift, many = bool(held & Qt.KeyboardModifier.ShiftModifier), len(self.laid.pieces)
        if held & (Qt.KeyboardModifier.ControlModifier | Qt.KeyboardModifier.AltModifier | Qt.KeyboardModifier.MetaModifier):
            return None
        if key in (Qt.Key.Key_Tab, Qt.Key.Key_Backtab) and many:
            to = self.picked - 1 if shift or key == Qt.Key.Key_Backtab else self.picked + 1
            if 0 <= to < many:
                return lambda: self.pick(to)
            return None
        if self.picked < 0:
            return None
        if key in (Qt.Key.Key_Delete, Qt.Key.Key_Backspace):
            return self.remove
        way = {Qt.Key.Key_Left: (-1, 0), Qt.Key.Key_Right: (1, 0), Qt.Key.Key_Up: (0, -1), Qt.Key.Key_Down: (0, 1)}.get(key)
        far = 10 if shift else 1
        return (lambda: self._nudge(far * way[0], far * way[1])) if way else None

    # -- the pointer --

    def _piece_at(self, place: Place) -> int:
        """The uppermost copy there."""
        pieces = self.laid.pieces
        return next((n for n in range(len(pieces) - 1, -1, -1) if inside(place, piece_now(pieces[n]))), -1)

    def _begin(self, at: QPointF) -> None:
        if self.scale.on_screen() is None or self.waiting:
            return
        place = self.scale.to_image(at)
        self._drag = drag = {"from": QPointF(at), "moved": False, "kind": "box", "laid": self.laid, "stretch": self.stretch,
                             "picked": self.picked, "place": self.tag.place}
        n = -1 if self.boxing else self._piece_at(self.scale.to_image(at, inside=False))
        if n >= 0:
            pieces = self.laid.pieces
            self._set(keep=False, pieces=pieces[:n] + pieces[n + 1:] + (pieces[n],))        # on top of the others
            drag.update(kind="piece", off=self.scale.to_view(pieces[n].at) - at)
            self.picked = len(pieces) - 1
        elif not self.boxing:
            self._take_hold(drag, at, place)
        self._draw()

    def _take_hold(self, drag: dict, at: QPointF, place: Place) -> None:
        """A new line from here; or, near an end of the one there is, that end of it."""
        drag.update(kind="stretch" if self.marking else "gap", fixed=place, off=QPointF(), start=None, anew=0.0)
        line, reach = self.stretch if self.marking else self.laid.gap, float(REACH)
        for n, end in enumerate(line or ()):
            to = self.scale.to_view(end) - at
            if hypot(to.x(), to.y()) <= reach:
                reach = hypot(to.x(), to.y())
                drag.update(fixed=line[1 - n], off=to, start=place)
        if drag["start"] is not None:       # an end that is brought to the other end: the same gap, drawn anew from there
            long = self.scale.to_view(line[0]) - self.scale.to_view(line[1])
            drag["anew"] = min(float(REACH), hypot(long.x(), long.y()) / 2)

    def _go_on(self, at: QPointF) -> None:
        drag, far = self._drag, at - self._drag["from"]
        if self.scale.on_screen() is None or not (drag["moved"] or hypot(far.x(), far.y()) > STILL):
            return
        drag["moved"] = True
        if drag["kind"] == "box":
            self._box = drag["from"], QPointF(at)
        elif drag["kind"] == "piece":
            self._change(keep=False, at=self.scale.to_image(at + drag["off"]))
        else:
            back = at - self.scale.to_view(drag["fixed"])
            line = (drag["start"], self.scale.to_image(at)) if hypot(back.x(), back.y()) < drag["anew"] \
                else (drag["fixed"], self.scale.to_image(at + drag["off"]))
            if drag["kind"] == "gap":
                if drag["start"] is None:                   # another gap: its number finds its own place
                    self.tag.place = None
                self._set(keep=False, gap=line)
            else:
                self.stretch = line
        self.scale.over.update()

    def _end(self, at: QPointF) -> None:
        self._go_on(at)
        drag, box, self._drag, self._box = self._drag, self._box, None, None
        there = self.scale.on_screen() is not None
        if drag["kind"] == "box":
            if box is not None:
                self.boxing = False
                if there and hypot(box[1].x() - box[0].x(), box[1].y() - box[0].y()) > _LEAST_BOX:
                    (left, top), (right, foot) = ((p.x(), p.y()) for p in box)
                    corners = ((left, top), (left, foot), (right, foot), (right, top))
                    self._add(tuple(self.scale.to_image(QPointF(x, y)) for x, y in corners), None)
        elif drag["kind"] == "piece":
            self._set()
        elif not drag["moved"]:
            self.picked = -1
            n = word_at(self.page, self.scale.to_image(drag["from"], inside=False)) if there and drag["kind"] == "gap" and self.known else -1
            if n >= 0:
                outline, line, _word = self.page.words[n]
                self._add(grown(outline), off_line(self.page.lines[line].middle, mean(outline))[2])
        elif drag["kind"] == "gap":
            self.picked = -1
            self._set()
        else:
            self._ask()
        self._draw()

    def _undo(self) -> None:
        """The drag is taken back."""
        self.laid, self.stretch, self.picked, self.tag.place = (self._drag[name] for name in ("laid", "stretch", "picked", "place"))
        self._drag = self._box = None
        self._draw()

    # -- on the image --

    def paint(self, painter: QPainter) -> None:
        """The scale's layer of this tool: the copies, the gap and its number, the typed words; in the view's pixels."""
        if not self.on or self.waiting:
            return
        gap = self.measured()
        fit, full = self.fitting(gap), covered(gap, self.laid.pieces)
        for n, piece in enumerate(self.laid.pieces):
            self._paint_copy(painter, piece, n == self.picked)
        self._paint_line(painter, gap, full or fit is not None)
        if gap is not None and not full:
            self._paint_count(painter, gap)
        if gap is not None and fit is not None and not full:
            self._paint_words(painter, gap, fit)

    def _paint_copy(self, painter: QPainter, piece: Piece, picked: bool) -> None:
        there, picture = self._copy(piece)
        now, wide = self.scale.on_screen(), self.view._pixmap.width()
        x, y = middle_of(piece.outline)
        moved = QTransform()
        moved.translate(piece.at[0] * wide, piece.at[1] * wide)
        moved.rotate(piece.turn)
        moved.translate(-x * wide, -y * wide)
        painter.save()
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        painter.setTransform(moved * now, True)
        painter.drawPixmap(there, picture, QRectF(picture.rect()))
        painter.restore()
        edge = QPolygonF([self.scale.to_view(corner) for corner in piece_now(piece)])
        painter.setBrush(Qt.BrushStyle.NoBrush)
        painter.setPen(QPen(QColor(255, 255, 255, 217), 3.5 if picked else 2.5))
        painter.drawPolygon(edge)
        pen = QPen(_EDGE, 2 if picked else 1.25)
        if not picked:
            pen.setDashPattern([4 / 1.25, 3 / 1.25])
        painter.setPen(pen)
        painter.drawPolygon(edge)

    def _copy(self, piece: Piece) -> tuple[QRectF, QPixmap]:
        """Its picture, pale where it lies on a dark ground: the hole shows a dark table, or the image is inverted."""
        pixmap = self.view._pixmap
        dark = self._ground is not None and is_dark(piece, 255 - self._ground if self.view._invert else self._ground)
        key = piece.outline, dark, pixmap.cacheKey()
        if key not in self._copies:
            for old in [one for one in self._copies if one[2] != key[2]]:       # of the page's small image
                del self._copies[old]
            self._copies[key] = cut_out(pixmap, piece.outline, PALE if dark else INK)
        return self._copies[key]

    def _stroke(self, gap: Optional[Gap]) -> float:
        """Half as high as a line of writing there, on the screen: the stroke across an end of the gap."""
        return max(7.0, gap.tall * self.scale.pixels() / 2 if gap is not None else 10.0)

    def _paint_line(self, painter: QPainter, gap: Optional[Gap], full: bool) -> None:
        """The gap, or the stretch being marked: a line with a stroke across each end; the strokes alone when the gap is
        *full*. And the box being drawn."""
        line = self.stretch if self.marking else self.laid.gap
        if line is not None:
            a, b = map(self.scale.to_view, line)
            far = hypot(b.x() - a.x(), b.y() - a.y())
            way = QPointF((b.x() - a.x()) / far, (b.y() - a.y()) / far) if far else QPointF(1, 0)
            up, path = QPointF(way.y(), -way.x()) * self._stroke(gap), QPainterPath()
            for end in (a, b):
                path.moveTo(end + up)
                path.lineTo(end - up)
            if not full:
                path.moveTo(a)
                path.lineTo(b)
            painter.setBrush(Qt.BrushStyle.NoBrush)
            for pen in (QPen(QColor(0, 0, 0, 191), 5), QPen(QColor("white"), 2)):
                pen.setCapStyle(Qt.PenCapStyle.RoundCap)
                painter.setPen(pen)
                painter.drawPath(path)
        if self._box is not None:
            painter.setBrush(QColor(255, 255, 255, 31))
            painter.setPen(QPen(QColor(0, 0, 0, 150), 3))
            painter.drawRect(QRectF(*self._box).normalized())
            pen = QPen(QColor("white"), 1.5)
            pen.setDashPattern([5 / 1.5, 4 / 1.5])
            painter.setPen(pen)
            painter.drawRect(QRectF(*self._box).normalized())

    def _paint_count(self, painter: QPainter, gap: Gap) -> None:
        """The gap's number, beside it."""
        words = self._words_near(gap, painter.fontMetrics().horizontalAdvance(text := count_text(gap.letters(), tr)) + 60)
        self.tag.paint(painter, text, [*map(self.scale.to_view, self.laid.gap)], self._stroke(gap), words,
                       drawing=self._drag is not None and self._drag["kind"] == "gap")

    def _words_near(self, gap: Gap, away: float) -> list[tuple[float, float, float, float]]:
        """The boxes, in the view, of the page's words that a label so many pixels long could hide."""
        far, (x, y) = gap.width + (away + 40) / (self.scale.pixels() or 1.0), gap.left
        return [box_of([(p.x(), p.y()) for p in map(self.scale.to_view, outline)])
                for outline, _line, _word in (self.page.words if self.page is not None else ())
                if abs(outline[0][0] - x) < far + 0.1 and abs(outline[0][1] - y) < far + 0.1]

    def _paint_words(self, painter: QPainter, gap: Gap, fit: Fitting) -> None:
        """The typed words as wide as this hand would write them, from the gap's right end."""
        text = self.row.typed.text()
        if self._path[0] != text:
            self._path = text, words_path(text)
        path, wide = self._path[1]
        k, start = self.scale.pixels(), self.scale.to_view(words_from(gap, fit, text))
        before = self.scale.to_view((gap.right[0] - gap.way[0], gap.right[1] - gap.way[1]))
        way = self.scale.to_view(gap.right) - before
        far = hypot(way.x(), way.y()) or 1.0
        across, down = fit.width * k / (wide or 1.0), max(6.0, FONT * gap.scale * k) / _DRAWN
        c, s = way.x() / far, way.y() / far
        drawn = QTransform(c * across, s * across, -s * down, c * down, start.x(), start.y()).map(path)
        painter.setPen(QPen(QColor(255, 255, 255, 210), 4, join=Qt.PenJoinStyle.RoundJoin))
        painter.setBrush(Qt.BrushStyle.NoBrush)
        painter.drawPath(drawn)
        painter.setPen(Qt.PenStyle.NoPen)
        painter.setBrush(_WRONG_INK if fit.sure and fit.how != FITS else _WORDS_INK)
        painter.drawPath(drawn)


__all__ = ["FACE", "GapTool", "Keeping", "Row", "cut_out", "face", "keeping", "words_path"]
