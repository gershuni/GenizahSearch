# -*- coding: utf-8 -*-
"""The Fragment Puzzle at true size: fragments whose photographs were measured are laid at one scale.

The desktop's side of ``shared/puzzle_true_size.py``; the website's is ``web/static/js/puzzle_true_size.js``, and
both follow the same rules. The canvas has a scale, ``per_mm``: its pixels to a millimetre. The first measured
fragment sets it, at the size any fragment comes in at; the next ones come in at it. An arrangement that was saved is
never resized: its scale is the one most of its fragments share, worked out from the scales it holds.

"Same scale" is a switch on the toolbar. Turned on, it brings the measured fragments to the canvas's scale, each
where it stands; while it is on, one that is resized takes all the others with it. Turned off it changes nothing,
and each is resized alone. It is kept with the puzzle (``PuzzleDocument.same_scale``).

The bar, the marks and the line above lie over the canvas, not on it: nothing of them is in the scene, whose every
change is saved, nor in an exported picture. While ``IMAGE_SCALE_ENABLED`` is off nothing is asked and nothing drawn,
and the switch only holds what a saved puzzle had, so that saving it again loses nothing.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Iterable, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QObject, QPointF, QRect, QRectF, Qt, QTimer
from PyQt6.QtGui import QColor, QPainter
from PyQt6.QtWidgets import QHBoxLayout, QVBoxLayout, QWidget

from desktop import theme
from desktop.over_image import Panel, button, closer, label
from desktop.puzzle_photos import Photo, photo_of
from genizah_core import tr
from shared.image_scale import image_scale_enabled
from shared.puzzle_true_size import (alike, bar_for, common_of, length_text, photo_size, place_in_list, together,
                                     width_of)

#: How long a fragment waits for its size before it is marked as not known, in seconds.
PATIENCE = 4.0
UNDO_FOR = 15.0
#: Steps of the slider or the wheel this near are one resize, in seconds.
SLIDE = 1.5
#: Between new fragments, in canvas pixels, and their top.
GAP, TOP = 50.0, 50.0
#: No common resize: every point p goes to 1 * p + (0, 0).
UNMOVED = (1.0, 0.0, 0.0)


def size_of(photo: Photo, images: Sequence[Any]) -> Any:
    """The size of a photograph in millimetres, or None (``Photographs`` asks it, in its thread)."""
    from genizah_core import get_volumes_for_sys_id
    at = place_in_list(*photo, fl_ids_of=lambda _: images, images_of=lambda _: images,
                       volumes=get_volumes_for_sys_id(photo.sys_id))
    return photo_size(photo.sys_id, *at) if at else None


@dataclass
class Measured:
    """What is known of the size of a fragment on the canvas."""
    photo: Optional[Photo]
    width: int                                  # its picture's, before any crop
    height: int
    kept: Optional[int] = None                  # its place in the saved arrangement it came with
    swapped: bool = False                       # its picture took another's place
    mm: Optional[float] = None                  # the millimetres of one pixel of its picture; None: not known
    last: Optional[float] = None                # the same of the last picture of it that was known, which its scale goes by
    taken: bool = False
    since: float = 0.0
    scale: float = 1.0                          # as its picture came
    slot: Optional[float] = None                # a new one: where it was to stand,
    put: Optional[tuple] = None                 # ... and where it was put, until the reader touches it
    closed_line: bool = False                   # the reader closed the line that says it is off the others' scale,
    closed_mark: bool = False                   # ... or its own mark


@dataclass
class Look:
    """What there is to say of the canvas as it is now."""
    per_mm: Optional[float] = None
    unknown: list = field(default_factory=list)
    off: list = field(default_factory=list)
    mixed: bool = False
    warn: bool = False                          # mixed, and the reader did not close the line that says so
    said: str = ""
    undo: bool = False


@dataclass
class _Undo:
    said: str
    until: float
    take: Optional[Callable[[], None]] = None
    holds: Callable[[], bool] = lambda: True
    after: Any = None
    closed: bool = False                        # not said any more; the keys still take it back
    # a common resize: every point p went to by * p + (dx, dy)
    held: Any = None
    gesture: Any = None
    step: float = 0.0
    by: float = 1.0
    dx: float = 0.0
    dy: float = 0.0


class TrueSize(QObject):
    """The sizes of the fragments of one Puzzle window. *items*: the fragments on the canvas, in order. *switched*
    is told how the switch stands, and whether the reader turned it here; *resized*, that sizes changed."""

    def __init__(self, view: Any, photographs: Any, items: Callable[[], list], *,
                 fit: Callable[[], None], switched: Callable[[bool, bool], None], resized: Callable[[], None],
                 parent: Any = None) -> None:
        super().__init__(parent)
        self.on = image_scale_enabled()
        self.same = self.on                     # a new puzzle starts with the switch on
        self.per_mm: Optional[float] = None
        self.next_x = 0.0                       # the right end of the new fragments laid side by side
        self._view, self._photographs, self._items = view, photographs, items
        self._fit, self._switched, self._resized = fit, switched, resized
        self._kept: dict[Any, int] = {}
        self._undo: Optional[_Undo] = None
        self._quiet = False                     # the reader closed the line of a common resize: it is not said again
        self.moved = UNMOVED                    # all the common resizes since the puzzle was opened, as one
        self._layer = _Layer(view, self) if self.on else None
        # with the next turn of the event loop; when a size was waited for long enough; when the line has been read
        self._soon, self._waits, self._fades = (QTimer(self) for _ in range(3))
        for timer in (self._soon, self._waits, self._fades):
            timer.setSingleShot(True)
            timer.timeout.connect(self.refresh)
        if self.on:
            view.painted.connect(self._draw_soon)
            photographs.answered.connect(self._answered)

    # ---- the puzzle ----

    def open(self, same: bool, keys: Sequence[Any] = ()) -> None:
        """A saved puzzle is opened, its fragments under these keys, or a new one is begun (``begin``)."""
        self.same, self._quiet = bool(same), False
        self.per_mm, self._undo, self.moved, self.next_x = None, None, UNMOVED, 0.0
        self._kept = {key: n for n, key in enumerate(keys)}
        self._switched(self.same, False)
        self._draw_soon()

    def begin(self) -> None:
        self.open(self.on)

    def leads(self) -> bool:
        """Is resizing one fragment resizing them all?"""
        return self.on and self.same

    # ---- a fragment's picture ----

    def ask(self, frag: Any) -> None:
        """The size of the picture that was sent for is asked with it, so that it mostly comes first."""
        if self.on:
            self._photographs.ask("size", photo_of(frag), again=True)

    def landed(self, item: Any, key: Any) -> None:
        """A fragment is on the canvas. It has a place of its own if it came with the puzzle; a new one came in at
        the usual size."""
        if not self.on:
            return
        if not any(o is not item and o.measured and o.measured.last for o in self._items()):
            self.per_mm = None
        kept = self._kept.pop(key, None)
        if kept is not None:                    # the others were resized while it loaded
            self.follow(item)
        item.sizes = self
        item.measured = self._measure(item, kept=kept)
        if kept is None:
            item.measured.slot = item.pos().x()
            item.measured.put = _where(item)
            self._lay_out(item)
        self._begin(item)

    def follow(self, item: Any, since: tuple = None) -> None:
        """A fragment that was not on the canvas goes through the common resizes made without it: *since* ``moved``
        was so, or the puzzle was opened."""
        if self.moved != (since or UNMOVED):
            (was, x, y), (by, dx, dy) = since or UNMOVED, self.moved
            by /= was
            item.put(item.scale() * by, item.centre() * by + QPointF(dx - by * x, dy - by * y))

    def to_store(self, fragments: Sequence[Any], off: Iterable[Any]) -> list:
        """The canvas's *fragments* as a saved puzzle is to hold them. While one that came with it is not here (*off*:
        the keys that are not), they are stored without the common resizes, which that one did not go through: so
        all keep their places to one another."""
        if self.moved == UNMOVED or not any(key in self._kept for key in off):
            return list(fragments)
        by, dx, dy = self.moved
        middles = {id(item.puzzle_frag): item.centre() for item in self._items()}
        return [replace(frag, scale=frag.scale / by, x=frag.x + (at.x() - dx) / by - at.x(),
                        y=frag.y + (at.y() - dy) / by - at.y())
                for frag, at in ((frag, middles[id(frag)]) for frag in fragments)]

    def swapped(self, item: Any) -> None:
        """Its picture was replaced: by the other side, another page, or the same one processed otherwise."""
        if not self.on or item.measured is None:
            return
        before = item.measured
        item.measured = self._measure(item, kept=before.kept)
        item.measured.last, item.measured.swapped = before.last, True
        item.measured.closed_line, item.measured.closed_mark = before.closed_line, before.closed_mark
        self._begin(item)

    def _measure(self, item: Any, kept: Optional[int]) -> Measured:
        whole = item.whole_pixmap()
        return Measured(photo_of(item.puzzle_frag), whole.width(), whole.height(), kept=kept,
                        since=time.monotonic(), scale=item.scale())

    def _begin(self, item: Any) -> None:
        self._photographs.ask("size", item.measured.photo, again=True)
        self._take(item)
        if not item.measured.taken:
            self._waits.start(int(PATIENCE * 1000) + 50)
        self._draw_soon()

    def lists_came(self) -> None:
        """A manuscript's list of images came: what waited for it is asked."""
        if self.on:
            for item in self._items():
                if item.measured and not item.measured.mm:
                    item.measured.taken = False
                    self._photographs.ask("size", item.measured.photo, again=True)
                    self._take(item, late=True)
            self._draw_soon()

    def _answered(self, what: str, photo: Photo) -> None:
        if what == "size":
            self.look_again(photo)

    def look_again(self, photo: Optional[Photo] = None) -> None:
        """The answers that came are taken (*photo*: only of this one): also when a deleted fragment is back."""
        if self.on and not sip.isdeleted(self._view):
            for item in self._items():
                if item.measured and (photo is None or item.measured.photo == photo):
                    self._take(item, late=True)
            self._draw_soon()

    def _take(self, item: Any, late: bool = False) -> None:
        """What the photograph covers is known: the fragment is given its scale by it."""
        one = item.measured
        if one.taken or self._photographs.is_awaited("size", one.photo):
            return
        one.taken = True
        mm = width_of(self._photographs.get("size", one.photo), one.width, one.height)
        if not mm:
            return
        one.mm, before = mm / one.width, one.last
        one.last = one.mm
        if one.kept is not None and not one.swapped:
            self._scale_of_kept()
        elif item.scale() != one.scale and not self.same:             # sized by the reader meanwhile, alone
            self.per_mm = self.per_mm or item.scale() / one.mm
        elif before:                                                  # as many canvas pixels to a millimetre as before
            item.put(item.scale() * one.mm / before)
        elif self.per_mm and one.kept is None:
            self._size_new(item)
        if not self.per_mm:
            self.per_mm = item.scale() / one.mm
        if late and one.kept is None:
            self._bring_into_view(item)
        self._resized()

    def _size_new(self, item: Any) -> None:
        untouched = item.measured.put == _where(item)
        item.put(self.per_mm * item.measured.mm)
        if untouched:
            item.measured.put = _where(item)
            self._lay_out(item)

    def _scale_of_kept(self) -> None:
        """The saved arrangement's own scale. A new fragment that came before its pictures did follows it."""
        before = self.per_mm
        kept = sorted((o for o in self._known() if o.measured.kept is not None), key=lambda o: o.measured.kept)
        self.per_mm = common_of([_scale(o) for o in kept])
        if before and before != self.per_mm:
            for item in self._known():
                if item.measured.kept is None and alike(_scale(item), before):
                    self._size_new(item)

    def _lay_out(self, newcomer: Any) -> None:
        """New fragments stand side by side in the order they were added, each at its size, as long as the reader
        has not touched them; one that comes covers nothing that is there."""
        fresh = [o for o in self._items() if o.measured and o.measured.put]
        for item in fresh:
            if item.measured.put != _where(item):
                item.measured.put = None
        fresh = sorted((o for o in fresh if o.measured.put), key=lambda o: o.measured.slot)
        others = sorted((o.shown_rect() for o in self._items() if o not in fresh and o is not newcomer),
                        key=lambda box: box.left())
        right = None
        for item in fresh:
            box, slot = item.shown_rect(), item.measured.slot
            left = slot if right is None else max(slot, right + GAP)
            if item is newcomer:
                for other in others:
                    if other.intersects(QRectF(left, TOP, box.width(), box.height())):
                        left = other.right() + GAP
                item.measured.slot = left
            if (left, TOP) != (box.left(), box.top()):
                item.put(item.scale(), QPointF(left + box.width() / 2, TOP + box.height() / 2))
            item.measured.put = _where(item)
            right = left + box.width()
        if right is not None:
            self.next_x = max(self.next_x, right + GAP)

    # ---- resizing ----

    def resize(self, held: Sequence[Any], by: float, gesture: Any = None) -> None:
        """The reader resizes *held* by a factor, with the switch on: all the fragments are resized by it, about the
        middle of what is held, so that what was laid together stays together. *gesture*: steps with the same one,
        else steps on the same fragment that follow closely, are one resize."""
        if not held or by <= 0 or by == 1.0:
            return
        by = together(by, [item.scale() for item in self._items()])
        if by == 1.0:
            self._resized()                     # the slider goes back to where they are
            return
        at = _middle(held)
        dx, dy = at.x() * (1 - by), at.y() * (1 - by)
        self._spread(by, dx, dy)
        now, did = time.monotonic(), self._undo
        same = did and did.held is held[0] and (did.gesture is gesture if gesture is not None
                                                else did.gesture is None and now < did.step + SLIDE)
        if not same:
            did = self._undo = _Undo(tr("All were resized together."), 0.0, held=held[0], gesture=gesture,
                                     closed=self._quiet)
        did.by, did.dx, did.dy = did.by * by, did.dx * by + dx, did.dy * by + dy
        did.until, did.step, did.after = now + UNDO_FOR, now, self._places()
        did.take = lambda: self._spread(1 / did.by, -did.dx / did.by, -did.dy / did.by)
        if len(self._items()) < 2:
            self._undo = None
        self._fade()

    def _spread(self, by: float, dx: float, dy: float) -> None:
        for item in self._items():
            item.put(item.scale() * by, item.centre() * by + QPointF(dx, dy))
        self.per_mm = self.per_mm and self.per_mm * by
        self.next_x = self.next_x * by + dx
        was, x, y = self.moved
        self.moved = (was * by, x * by + dx, y * by + dy)
        self._resized()
        self._draw_soon()

    def turn(self, on: bool) -> bool:
        """The reader turned the switch. Turned on, what is not at the canvas's scale is brought to it."""
        turned, self.same, self._undo = bool(on) != self.same, bool(on), None
        if on and self.on:
            self._quiet = False                 # what was closed is said again
            for item in self._items():
                if item.measured:
                    item.measured.closed_line = item.measured.closed_mark = False
            now, there = self.look(), len(self._items())
            left = len(now.unknown)
            if left and left == there:
                self._bring([], tr("No fragment here has a known size, so there is nothing to align by."))
            elif now.off:
                more = " " + tr("Size not known, left as they are: {n}").format(n=left) if left else ""
                self._bring(now.off, tr("Brought to one scale.") + more, turned)
        self._draw_soon()
        return turned

    def turn_here(self) -> None:
        """... on the line over the canvas."""
        if self.turn(True):
            self._switched(True, True)

    def restore(self, item: Any) -> None:
        """One fragment at its true size again."""
        if item in self.look().off:
            self._bring([item], tr("Brought to true size"))

    def _bring(self, off: Sequence[Any], said: str, turned: bool = False) -> None:
        at, were = self.per_mm, [(item, item.scale()) for item in off]
        seen = [item for item in off if self._is_in_view(item)]
        for item in off:
            item.put(at * item.measured.mm)
        for item in seen:
            self._bring_into_view(item)

        def take() -> None:
            for item, scale in were:
                item.put(scale)
            if turned:
                self.same = False
                self._switched(False, True)

        def holds() -> bool:
            there = self._items()
            return all(item in there and item.measured.mm and alike(_scale(item), at) for item, _ in were)

        self._undo = _Undo(said, time.monotonic() + UNDO_FOR, take if were else None, holds, self._places())
        self._resized()
        self._fade()
        self._draw_soon()

    # ---- what the reader closes ----

    def close_line(self) -> None:
        """The line over the canvas. That the scales differ is not said again while no other fragment is off them, nor a
        common resize at all; until the switch is turned on, or a puzzle is opened."""
        now = self.look()
        if now.said and self._undo:
            self._undo.closed = True
            self._quiet = self._quiet or self._undo.held is not None
        for item in now.unknown + now.off:
            item.measured.closed_line = True
        self._draw_soon()

    def close_mark(self, item: Any) -> None:
        """The mark of one fragment."""
        item.measured.closed_mark = True
        self._draw_soon()

    # ---- taking back ----

    def can_undo(self) -> bool:
        """Is the last thing done here a resize that Ctrl+Z takes back? For as long as the line offers it, and after
        that while everything stands as it left it."""
        did = self._undo
        return bool(did and did.take and did.holds() and (time.monotonic() < did.until or did.after == self._places()))

    def take_back(self) -> bool:
        if not self.can_undo():
            return False
        did, self._undo = self._undo, None
        did.take()
        self._resized()
        self._draw_soon()
        return True

    def forget_undo(self) -> None:
        self._undo = None
        self._draw_soon()

    def _places(self) -> list:
        return [(id(item), *_where(item)) for item in self._items()]

    def _fade(self) -> None:
        self._fades.start(int(UNDO_FOR * 1000) + 50)

    # ---- what is seen ----

    def _known(self) -> list:
        return [item for item in self._items() if item.measured and item.measured.mm]

    def look(self) -> Look:
        now = time.monotonic()
        there = [item for item in self._items() if item.measured
                 and (item.measured.taken or now >= item.measured.since + PATIENCE)]
        known = [item for item in there if item.measured.mm]
        if len(known) > 1:                      # sized together, they are still at one scale: the canvas's
            first = _scale(known[0])
            if not alike(first, self.per_mm) and all(alike(_scale(item), first) for item in known):
                self.per_mm = first
        off = [item for item in known if not alike(_scale(item), self.per_mm)]
        did = self._undo
        if did and not did.holds():
            did = self._undo = None
        fresh = bool(did and now < did.until and not did.closed)
        unknown = [item for item in there if not item.measured.mm]
        mixed = len(there) > 1 and bool(known) and bool(unknown or off)
        return Look(per_mm=self.per_mm if len(known) > len(off) else None, unknown=unknown, off=off, mixed=mixed,
                    warn=mixed and any(not item.measured.closed_line for item in unknown + off),
                    said=did.said if fresh else "", undo=bool(fresh and did.take))

    def for_export(self) -> Optional[dict]:
        """The canvas's scale, for the bar under an exported picture (``shared...add_scale_bar``). A size still waited
        for is one not known: the picture stays as it is."""
        now, there = self.look() if self.on else Look(), self._items()
        waited = len(there) > 1 and any(item.measured and not item.measured.taken for item in there)
        return {"per_mm": now.per_mm, "mixed": now.mixed or waited} if now.per_mm else None

    def _is_in_view(self, item: Any) -> bool:
        view = self._view
        return QRectF(view.viewport().rect()).contains(view.viewportTransform().mapRect(item.shown_rect()))

    def _bring_into_view(self, item: Any) -> None:
        """Zoomed out, never in, until everything is in view."""
        view = self._view
        if self._is_in_view(item):
            return
        zoom = view.transform().m11()
        self._fit()
        now, middle = view.transform().m11(), view.mapToScene(view.viewport().rect().center())
        if now > zoom > 0:
            view.scale(zoom / now, zoom / now)
            view.centerOn(middle)

    def _draw_soon(self) -> None:
        if self.on and not self._soon.isActive():
            self._soon.start(0)

    def refresh(self) -> None:
        if self._layer is not None and not sip.isdeleted(self._view):
            self._layer.show_look(self.look())


def _scale(item: Any) -> float:
    """The canvas pixels to a millimetre of a measured fragment, as it is shown now."""
    return item.scale() / item.measured.mm


def _where(item: Any) -> tuple:
    return item.pos().x(), item.pos().y(), item.scale(), item.rotation(), item.pixmap().width(), item.pixmap().height()


def _middle(items: Sequence[Any]) -> QPointF:
    box = items[0].shown_rect()
    for item in items[1:]:
        box = box.united(item.shown_rect())
    return box.center()


# --------------------------------------------------------------------------- over the canvas

def _set(widget: Any, text: str) -> None:
    if widget.text() != text:
        widget.setText(text)


class _Rule(QWidget):
    """The bar itself: a line with a tick up at each end."""

    TALL, PEN = 7, 2

    def __init__(self, parent: QWidget) -> None:
        super().__init__(parent)
        self.setFixedHeight(self.TALL)

    def paintEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        painter, wide, pen = QPainter(self), self.width(), self.PEN
        for box in (QRect(0, 0, pen, self.TALL), QRect(wide - pen, 0, pen, self.TALL),
                    QRect(0, self.TALL - pen, wide, pen)):
            painter.fillRect(box, QColor(theme.ON_FILLED))


class _Bar(Panel):
    """How long a length is on the canvas, in its left corner in both languages, as on the website."""

    def __init__(self, view: QWidget) -> None:
        super().__init__(view)
        self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.length, self.rule = label(self, 0.75), _Rule(self)
        credit = label(self, -0.75, tr("Scale: FGP measurements"))
        column = QVBoxLayout(self)
        column.setContentsMargins(8, 3, 8, 4)
        column.setSpacing(2)
        for one in (self.length, self.rule, credit):
            column.addWidget(one, 0, Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignAbsolute)

    def show_scale(self, per_mm: Optional[float], view: Any) -> None:
        """*per_mm*: the screen's pixels to a millimetre."""
        wide = view.viewport().width()
        bar = bar_for(per_mm, min(wide * 0.4, 220), wide * 0.8) if per_mm else None
        if bar is None:
            self.hide()
            return
        text = length_text(bar[0], tr("cm"), tr("mm"))
        _set(self.length, text)
        self.setAccessibleName(tr("Scale: {length}").format(length=text))
        self.rule.setFixedWidth(max(2 * _Rule.PEN, round(bar[1])))
        self.resize(self.sizeHint())
        port = view.viewport().geometry()
        self.move(port.left() + 10, port.bottom() - 10 - self.height())
        self.show()


class _Tag:
    """The mark of one fragment, under it."""

    def __init__(self, view: Any, kind: str, name: str, act: Callable[[], Any], close: Callable[[], Any]) -> None:
        self.kind, self.panel = kind, Panel(view)
        row = QHBoxLayout(self.panel)
        row.setContentsMargins(8, 3, 8, 3)
        row.setSpacing(8)
        row.addWidget(label(self.panel, 0.0, tr("Not at true size") if kind == "off" else tr("Size not known")))
        self.button = None
        if kind == "off":
            self.button = button(self.panel, tr("True size"), act, tip=f"{tr('True size')}: {name}")
            row.addWidget(self.button)
        self.close = closer(self.panel, close)
        row.addWidget(self.close)

    def place(self, box: QRectF, port: QRect, taken: list[QRect]) -> None:
        """Under its fragment (*box*, in the view's pixels), inside the view, and clear of the other marks: joined
        fragments are close."""
        seen = box.right() >= 0 and box.left() <= port.width() and box.bottom() >= 0 and box.top() <= port.height()
        self.panel.setVisible(seen)
        if not seen:
            return
        size = self.panel.sizeHint()
        wide, high = size.width(), size.height()
        left = max(4, min(port.width() - wide - 4, round(box.center().x() - wide / 2)))
        top = max(4, min(port.height() - high - 4, round(box.bottom()) + 6))
        for other in sorted(taken, key=lambda one: one.top()):
            if QRect(left, top, wide, high).intersects(other):
                top = other.bottom() + 3
        taken.append(QRect(left, top, wide, high))
        self.panel.setGeometry(port.left() + left, port.top() + top, wide, high)

    def remove(self) -> None:
        self.panel.hide()
        self.panel.deleteLater()


class _Layer:
    """The bar, the marks by the fragments and the line above, over the canvas: children of the view and not of its
    viewport, which carries its own along when it scrolls."""

    def __init__(self, view: Any, sizes: TrueSize) -> None:
        self._view, self._sizes = view, sizes
        self.bar = _Bar(view)
        self.tags: dict[Any, _Tag] = {}
        self.line, self._line_is = Panel(view), None
        row = QHBoxLayout(self.line)
        row.setContentsMargins(8, 3, 8, 3)
        row.setSpacing(10)
        self.text = label(self.line, 0.75)
        self.fix = button(self.line, tr("Same scale"), sizes.turn_here, offset=0.75)
        self.undo = button(self.line, tr("Undo"), sizes.take_back, offset=0.75)
        self.close = closer(self.line, sizes.close_line)
        for one in (self.text, self.fix, self.undo, self.close):
            row.addWidget(one)

    def show_look(self, now: Look) -> None:
        view = self._view
        port = view.viewport().geometry()
        zoom = view.transform().m11()
        self.bar.show_scale(now.per_mm and now.per_mm * zoom, view)
        _set(self.text, now.said or (tr("Not all fragments are at one scale: a fit may mislead.") if now.warn else ""))
        self.fix.setVisible(now.warn and bool(now.off))
        self.undo.setVisible(now.undo)
        self._place_line(port, bool(now.said or now.warn))
        marks = [(item, "unknown") for item in now.unknown] + [(item, "off") for item in now.off]
        marks = [(item, kind) for item, kind in marks if not item.measured.closed_mark]
        there = dict(marks)
        for item in [one for one, tag in self.tags.items() if there.get(one) != tag.kind]:
            self.tags.pop(item).remove()
        taken: list[QRect] = []
        for item, kind in marks:
            if item not in self.tags:
                frag = item.puzzle_frag
                self.tags[item] = _Tag(view, kind, frag.shelfmark or frag.sys_id, lambda one=item: self._sizes.restore(one),
                                       lambda one=item: self._sizes.close_mark(one))
            self.tags[item].place(view.viewportTransform().mapRect(item.shown_rect()), port, taken)

    def _place_line(self, port: QRect, shown: bool) -> None:
        if not shown:
            self.line.hide()
            return
        room = max(80, port.width() - 20)
        # measured only when it changed: each measuring lays it out again, and that paints the canvas again
        now = (room, self.text.text(), self.fix.isVisibleTo(self.line), self.undo.isVisibleTo(self.line), theme.text_pt())
        if self._line_is is None or self._line_is[0] != now:
            self.text.setWordWrap(False)
            size = self.line.sizeHint()
            wide, high = size.width(), size.height()
            if wide > room:
                self.text.setWordWrap(True)
                wide, high = room, self.line.layout().totalHeightForWidth(room)
            self._line_is = now, wide, high
        _, wide, high = self._line_is
        self.line.setGeometry(port.left() + (port.width() - wide) // 2, port.top() + 10, wide, high)
        self.line.show()
