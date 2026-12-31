# -*- coding: utf-8 -*-
"""The Fragment Puzzle's switch "Extend the lines": each fragment's lines of writing go on, as thin lines, past its
two sides, so that the reader sees where they meet a neighbour's.

The desktop's side of ``shared/puzzle_line_guides.py``; the website's is ``web/static/js/puzzle_line_guides.js``, and
both follow the same rules. The lines are those of ``word_positions.db``, asked in ``Photographs``' thread. The switch
changes only what is drawn: they are painted over the canvas's fragments (``PuzzleCanvasView.drawForeground``), are
nothing of its scene, and are not kept with the puzzle; an exported picture has them only while it is on.

Where a photograph's lines are not known the reader draws one along a line of writing. It is kept while the window
lives, for the photograph it was drawn on.
"""
from __future__ import annotations

from typing import Any, Callable, Mapping, NamedTuple, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QLineF, QObject, QPointF, QRectF, Qt, QTimer
from PyQt6.QtGui import QColor, QImage, QPainter, QPen, QPixmap, QPolygonF, QTransform
from PyQt6.QtWidgets import QGraphicsView, QPushButton

from desktop import theme
from desktop.image_measure import way_up
from desktop.joins_parts import toggle
from desktop.puzzle_photos import Photo
from desktop.widgets.flow_layout import FlowText
from genizah_core import tr
from shared.image_scale import image_scale_enabled
from shared.line_press import press_lines
from shared.puzzle_line_guides import COLOURS, by_hand, colour, guides, lines_for, shape, upside_down, written_on
from shared.word_positions_service import (file_is_here, get_word_positions_service, kraken_credit,
                                           on_when_unset, word_positions_enabled)


def available() -> bool:
    on_when_unset()
    return image_scale_enabled() and word_positions_enabled() and file_is_here()


def lines_known(photo: Photo, images: Sequence[Any], pages_of: Callable[[str], int]) -> Optional[Mapping[str, Any]]:
    """The lines of a photograph, or None (``Photographs`` asks it, in its thread). ``writing``: as ``way_up`` asks
    for them."""
    from genizah_core import get_volumes_for_sys_id
    one = written_on(get_word_positions_service(), *photo, fl_ids_of=lambda _: images, images_of=lambda _: images,
                     pages_of=pages_of, volumes=get_volumes_for_sys_id(photo.sys_id))
    return {"aspect": one.aspect, "lines": guides(one.page), "writing": press_lines(one.page)} if one else None


def _lines_on(picture: QPixmap, said: Optional[Mapping[str, Any]]) -> Optional[Sequence[Mapping[str, Any]]]:
    """The lines on this picture. A library's photograph is sometimes upside down, which its proportions do not show:
    then they are turned with it, and there are none where the writing does not lie under them either way."""
    lines = lines_for(said, picture.width(), picture.height())
    if not said or not lines:
        return None
    image = QImage(picture.size(), QImage.Format.Format_RGB32)
    image.fill(QColor("#c8c8c8"))               # where its background was taken away: a ground, not ink
    painter = QPainter(image)
    painter.drawPixmap(0, 0, picture)
    painter.end()
    way = way_up(image, said["writing"])
    return upside_down(lines, picture.height() / picture.width()) if way < 0 else lines if way else None


class Stroke(NamedTuple):
    points: Any                                 # a polygon, or a straight line
    width: float
    ink: str
    alpha: float


class _Shapes(NamedTuple):
    """A fragment's lines in the pixels of its picture as it is shown, and what they were worked out from."""
    key: tuple
    on: list[QPolygonF]
    ends: list[tuple[QPointF, QPointF]]         # where one leaves the fragment, and its way


class _State(NamedTuple):
    known: bool
    waiting: bool
    drawn: bool


def _clear_of(item: Any) -> Callable[[float, float], bool]:
    """Where a fragment's picture is transparent, in shares of its width."""
    whole = item.whole_pixmap().toImage()
    if whole.isNull() or not whole.hasAlphaChannel():
        return lambda x, y: False
    small = whole.scaledToWidth(min(400, whole.width()), Qt.TransformationMode.SmoothTransformation) \
        .convertToFormat(QImage.Format.Format_Alpha8)
    wide, high, row = small.width(), small.height(), small.bytesPerLine()
    alpha = small.constBits().asstring(small.sizeInBytes())

    def clear(x: float, y: float) -> bool:
        return alpha[min(high - 1, max(0, int(y * wide))) * row + min(wide - 1, max(0, int(x * wide)))] < 128
    return clear


def _shapes(item: Any, lines: Sequence[Mapping[str, Any]], key: tuple) -> _Shapes:
    wide, (top, _bottom, left, _right), now = item.whole_pixmap().width(), item.crop_offsets(), item.pixmap()
    box, clear = (left / wide, top / wide, (left + now.width()) / wide, (top + now.height()) / wide), _clear_of(item)

    def here(at: Sequence[float]) -> QPointF:
        return QPointF(at[0] * wide - left, at[1] * wide - top)
    drawn = [one for one in (shape(line, box, clear) for line in lines) if one]
    return _Shapes(key, [QPolygonF([here(at) for at in one["on"]]) for one in drawn],
                   [(here(end["from"]), QPointF(*end["way"])) for one in drawn for end in (one["l"], one["r"]) if end])


def draw_strokes(painter: QPainter, strokes: Sequence[Stroke]) -> None:
    """The long ones as straight lines with flat ends: Qt draws those twenty times as fast as any others, and a
    puzzle has hundreds, drawn again with every step of a drag."""
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    for points, width, ink, alpha in strokes:
        tone = QColor(ink)
        tone.setAlphaF(alpha)
        painter.setPen(QPen(tone, width, Qt.PenStyle.SolidLine, Qt.PenCapStyle.FlatCap, Qt.PenJoinStyle.RoundJoin))
        if isinstance(points, QLineF):
            painter.drawLine(points)
        else:
            painter.drawPolyline(points)


def draw_on_picture(picture: Any, strokes: Sequence[Sequence[Stroke]], frame: Mapping[str, Any]) -> Any:
    """The puzzle as it was drawn for a file (*frame*: where the canvas lies in it, and which fragments are in it,
    ``shared.puzzle_export.compose_puzzle_export``) with these fragments' lines on it, as thick beside them as they are
    on the canvas at no zoom. Called in the export's thread."""
    from PIL import Image
    picture = picture.convert("RGBA")
    wide, high = picture.size
    data = picture.tobytes()
    image = QImage(data, wide, high, 4 * wide, QImage.Format.Format_RGBA8888).copy()
    painter = QPainter(image)
    painter.translate(-frame["left"], -frame["top"])
    painter.scale(frame["scale"], frame["scale"])
    for n in frame["drawn"]:
        draw_strokes(painter, strokes[n])
    painter.end()
    return Image.frombuffer("RGBA", (wide, high), image.constBits().asstring(image.sizeInBytes()), "raw", "RGBA",
                            image.bytesPerLine(), 1)


class LineGuides(QObject):
    """The switch, what it says beside itself, and the lines. *items*: the fragments on the canvas, in order."""

    def __init__(self, view: Any, photographs: Any, items: Callable[[], list], parent: Any = None) -> None:
        super().__init__(parent)
        self.on = False                         # when the window opens; nothing of it is saved
        self._view, self._photographs, self._items = view, photographs, items
        self._own: dict[Any, dict] = {}         # the lines drawn by hand
        self._colours: dict[Any, int] = {}
        self._drawn: dict[Any, _Shapes] = {}
        self._known: dict[tuple, Any] = {}      # the lines on each picture (``_lines_on``)
        self._pen = False                       # the reader is about to draw a line
        self._under: Any = None                 # ... on this fragment,
        self._from = self._to = QPointF()       # ... in the view's pixels
        self.switch = toggle(tr("Extend the lines"), "density_medium", tip=(
            tr("Each line of writing goes on, as a thin line, past the fragment's edges.")
            + "\n" + kraken_credit(tr, "Word places: {who}")))
        self.switch.clicked.connect(self.turn)
        self.note = FlowText()
        self.note.setTextFormat(Qt.TextFormat.PlainText)
        self.draw_button = QPushButton(tr("Draw a line"))
        self.draw_button.setToolTip(tr("Drag along a line of writing."))
        self.draw_button.clicked.connect(lambda: self._pen_pressed())
        theme.set_role(self.draw_button, theme.QUIET_ROLE, narrow=True)
        self.note.hide()
        self.draw_button.hide()
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.timeout.connect(self.refresh)
        photographs.answered.connect(self._answered)
        view.painted.connect(self._soon_if_on)
        view.viewport().installEventFilter(self)

    def turn(self, on: bool) -> None:
        """The reader turned the switch. Turned on, what could not be answered before is asked again."""
        self.on = bool(on)
        # past the fragments' own places, which are all that is painted again otherwise
        self._view.setViewportUpdateMode(QGraphicsView.ViewportUpdateMode.FullViewportUpdate if self.on
                                         else QGraphicsView.ViewportUpdateMode.MinimalViewportUpdate)
        if self.on:
            for item in self._items():
                self._photographs.ask("lines", _photo(item), again=True)
        else:
            self.put_down()
            self._drawn = {}
        self.refresh()
        self._view.viewport().update()

    def _answered(self, what: str, photo: Photo) -> None:
        if what == "lines":
            self._soon_if_on()

    def _soon_if_on(self) -> None:
        if self.on and not self._soon.isActive():
            self._soon.start(0)

    # ---- what is drawn ----

    def _state(self, item: Any) -> tuple[_State, Optional[Sequence[Mapping[str, Any]]]]:
        photo, key = _photo(item), self._picture(item)
        if key not in self._known:
            self._known[key] = _lines_on(item.whole_pixmap(), self._photographs.get("lines", photo))
        known, own = self._known[key], self._own.get(_name(item))
        return (_State(bool(known), self._photographs.is_awaited("lines", photo), bool(known or own)),
                known or (own and [own]))

    def _picture(self, item: Any) -> tuple:
        return item.whole_pixmap().cacheKey(), id(self._photographs.get("lines", _photo(item)))

    def refresh(self) -> None:
        """What is known of the fragments as they are now, and what there is to say of it."""
        if sip.isdeleted(self._view):
            return
        items, states, drawn = self._items() if self.on else [], [], {}
        for item in items:
            self._photographs.ask("lines", _photo(item))
            state, lines = self._state(item)
            states.append(state)
            if lines:
                key = _key(item, lines)
                before = self._drawn.get(item)
                drawn[item] = before if before and before.key == key else _shapes(item, lines, key)
        there = {self._picture(item) for item in items}
        self._known = {key: lines for key, lines in self._known.items() if key in there}
        colours = colour(self._colours, items) if self.on else self._colours
        if drawn != self._drawn or colours != self._colours:
            self._drawn, self._colours = drawn, colours
            self._view.viewport().update()
        self._say(states)

    def _say(self, states: Sequence[_State]) -> None:
        unknown = [one for one in states if not one.known and not one.waiting]
        bare = sum(1 for one in unknown if not one.drawn)
        if not unknown:
            self.put_down()
        said = tr("Drag along a line of writing.") if self._pen else \
            tr("Fragments whose lines are not known: {n}").format(n=bare) if bare else ""
        if self.note.text() != said:
            self.note.setText(said)
        self.note.setVisible(bool(said))
        label = tr("Cancel") if self._pen else tr("Draw a line")
        if self.draw_button.text() != label:
            self.draw_button.setText(label)
        self.draw_button.setVisible(bool(unknown))

    def _strokes(self, view: QTransform) -> list[list[Stroke]]:
        """Each fragment's, in their order. *view*: from the canvas to what is drawn on."""
        items = self._items()
        reach = max((max(box.width(), box.height()) * item.scale() for item in items
                     for box in (item.pixmap().rect(),)), default=0) * view.m11()
        every = []
        for item in items:
            out: list[Stroke] = []
            every.append(out)
            one, (_, lines) = self._drawn.get(item), self._state(item)
            if not one or not lines or one.key != _key(item, lines):    # its picture changed: worked out anew by ``refresh``
                continue
            to, ink = item.sceneTransform() * view, COLOURS[self._colours[item]]
            out += [Stroke(to.map(line), 1.0, ink, 0.35) for line in one.on]
            for start, way in one.ends:
                end = QLineF(to.map(start), to.map(start + way * 100))
                end.setLength(reach)
                # The dark one so that it is seen on paper and on a white ground too: as dark as the website's,
                # 2.75 wide and a third opaque, but quick to draw.
                out += [Stroke(end, 1.8, "#000000", 1.0), Stroke(end, 1.25, ink, 1.0)]
        return every

    def draw(self, painter: QPainter) -> None:
        """Over the canvas, in the view's own pixels."""
        if not self.on:
            return
        painter.save()
        painter.resetTransform()
        for strokes in self._strokes(self._view.viewportTransform()):
            draw_strokes(painter, strokes)
        if self._under is not None:
            painter.setPen(QPen(QColor("#ffffff"), 2))
            painter.drawLine(self._from, self._to)
        painter.restore()

    def for_export(self) -> list[list[Stroke]]:
        """What an exported picture shows of them, for each fragment: [] while the switch is off."""
        if not self.on:
            return []
        self.refresh()
        return self._strokes(QTransform())

    # ---- a line drawn by hand ----

    def _pen_pressed(self) -> None:
        if self._pen:
            self.put_down()
        else:
            self._pen = True
            self._view.viewport().setCursor(Qt.CursorShape.CrossCursor)
        self.refresh()

    def put_down(self) -> bool:
        """The pen is put down (Escape, Cancel, a line drawn). Was it up?"""
        was, self._pen, self._under = self._pen, False, None
        if was:
            self._view.viewport().unsetCursor()
            self._view.viewport().update()
            self._soon_if_on()
        return was

    def eventFilter(self, watched: Any, event: Any) -> bool:  # noqa: N802 - Qt API
        """While the pen is up the left button draws, and moves no fragment; zooming and the middle button's pan
        are the canvas's still."""
        kind = event.type()
        if not self._pen or kind not in (QEvent.Type.MouseButtonPress, QEvent.Type.MouseMove,
                                         QEvent.Type.MouseButtonRelease, QEvent.Type.MouseButtonDblClick):
            return False
        if kind == QEvent.Type.MouseMove:
            if self._under is not None:
                self._to = event.position()
                self._view.viewport().update()
                return True
            return not event.buttons()
        if event.button() != Qt.MouseButton.LeftButton:
            return False
        if kind == QEvent.Type.MouseButtonRelease:
            self._drew(event.position())
        else:
            self._under, self._from, self._to = self._at(event.position()), event.position(), event.position()
        return True

    def _in_picture(self, item: Any, at: QPointF) -> QPointF:
        """A point of the view, in the pixels of the fragment's picture as it is shown."""
        back, _ = self._view.viewportTransform().inverted()
        return item.mapFromScene(back.map(at))

    def _at(self, at: QPointF) -> Any:
        """The topmost fragment there whose lines are not known."""
        there = self._items()
        for item in self._view.items(at.toPoint()):
            if item in there and QRectF(item.pixmap().rect()).contains(self._in_picture(item, at)):
                state, _ = self._state(item)
                if not state.known and not state.waiting:
                    return item
        return None

    def _drew(self, at: QPointF) -> None:
        item, self._under = self._under, None
        self._view.viewport().update()
        if item is None or item not in self._items():
            return
        wide, (top, _bottom, left, _right) = item.whole_pixmap().width(), item.crop_offsets()
        ends = [((p.x() + left) / wide, (p.y() + top) / wide)
                for p in (self._in_picture(item, one) for one in (self._from, at))]
        line = by_hand(*ends)
        if line:
            self._own[_name(item)] = line
            self.put_down()
            self.refresh()


def _photo(item: Any) -> Optional[Photo]:
    return item.measured.photo if item.measured else None


def _name(item: Any) -> tuple:
    """Whose a line drawn by hand is."""
    return item.puzzle_frag.sys_id, item.puzzle_frag.folio_label, _photo(item)


def _key(item: Any, lines: Any) -> tuple:
    return item.whole_pixmap().cacheKey(), tuple(item.crop_offsets()), id(lines if len(lines) > 1 else lines[0])


__all__ = ["LineGuides", "Stroke", "available", "draw_on_picture", "draw_strokes", "lines_known"]
