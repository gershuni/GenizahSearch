# -*- coding: utf-8 -*-
"""The scale of a manuscript's image: a scale bar on it, and what the tools that measure on it ask.

``ImageScale`` attaches to one image view (``desktop.viewers.ZoomableScrollArea``) and is told by its host which
page is there, whose image it is and its address (``Photo``). The size of the photograph is
``shared/image_scale.py``'s, read off the window's thread; the sums are ``shared/image_ruler.py``'s. The website's
side: ``web/components/image_scale.py`` with ``web/static/js/image_scale.js``.

Fail closed, for a wrong scale is worse than none: the size is used only on an image the host knows to be the
page's own, in the photograph's proportions, or the same turned a quarter. Without it the reader may set the scale
from a ruler in the photograph (``hand_scales``): kept in the program's settings for that photograph, and at once
the scale of every view that shows it.

What the tools use:

* ``scale.mm``: the millimetres the image's width covers, 0 while not known; ``scale.by``: who said so, ``FGP`` or
  ``HAND``; ``scale.changed``: either is another now, or the image is;
* ``scale.to_image(point)`` and ``scale.to_view(place)``: from a point of the view to a place on the image, in
  shares of its width, and back; ``scale.pixels()``: how wide the image is on the screen;
* ``scale.over.layers``: what each tool draws on the image, in the view's own pixels, under the bar;
* ``view.take_tool(tool)``: the pointer is this tool's now, and the tool before it is put down.

What fits in a gap (``desktop/gap_tool.py``) needs no size: it stands here also while ``IMAGE_SCALE_ENABLED`` is off,
and then no size is read and no bar is drawn.
"""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from math import hypot, inf
from typing import Any, Callable, Hashable, Iterator, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QPointF, QRectF, QSizeF, Qt, QTimer, pyqtSignal
from PyQt6.QtGui import QColor, QFontMetricsF, QPainter, QPen, QTransform
from PyQt6.QtWidgets import QWidget

import genizah_core  # its load/save, looked up when called (tests patch them there)
from desktop.word_places import shown_provider
from genizah_core import get_volumes_for_sys_id, resolve_volume_suffix, tr
from shared.gap_tool import gap_tool_enabled
from shared.image_ruler import KeptScales, Place, bar_for, bar_text, photograph_of, width_mm
from shared.image_scale import image_scale_enabled, page_photo_size
from shared.local_sys_id import is_local_sys_id

logger = logging.getLogger("genizah." + __name__)

SETTING = "image_scales_by_hand"
FGP, HAND = "fgp", "hand"
CREDITS = {FGP: "Scale: FGP measurements", HAND: "Scale: set by hand"}

_GROUND, _INK = QColor(0, 0, 0, 184), QColor("white")
DOT = " \u00b7 "              # between the parts of what is said on an image
_EDGE = 10                  # the bar's distance from the view's corner, in pixels
_ROOM = 220                 # the longest a bar is drawn


@dataclass(frozen=True)
class Photo:
    """The image a view shows. ``page``: (sys_id, volume, page) it is drawn for; ``pages``: how many the
    manuscript has, 0 when not known; ``whose``: the provider whose image of that very page it is, None where that
    cannot be told; ``address``: where it came from, '' for one with none (a PDF of My Library)."""
    page: tuple
    pages: int = 0
    whose: Optional[str] = None
    address: str = ""

    @property
    def name(self) -> str:
        """The photograph, in whichever size it was loaded: what a scale set by hand is kept under."""
        return photograph_of(self.address) or "page " + " ".join(str(part or "") for part in self.page)


def suffix_of(page: tuple) -> int:
    """Which of the manuscript's volumes the page is in, from 1. A view that shows a manuscript as a whole names
    none: past the first one's pages it is another's."""
    sys_id, volume, p_num = page
    volumes = get_volumes_for_sys_id(sys_id)
    if len(volumes) < 2:
        return 1
    if volume:
        return resolve_volume_suffix(sys_id, volume)
    return 1 if p_num <= (volumes[0].get("page_count") or 0) else 2


# ---- the scales set by hand ----

class HandScales(QObject):
    """One for the program: ``changed`` with the photograph's name when its scale was set or removed."""

    changed = pyqtSignal(str)

    def __init__(self) -> None:
        super().__init__()
        self._all: Any = None               # read once: the settings are a file. None: not read yet
        self._late: dict = {}               # set before they could be read
        self._kept = KeptScales(self._read, self._write, time.time)

    def _read(self) -> Any:
        if self._all is None:
            config, problem = genizah_core._read_app_config()
            if problem == "busy":           # another program holds the file: asked again the next time
                return self._late
            self._all = config.get(SETTING) or {}
            if self._late:
                self._write({**self._all, **self._late})
        return self._all

    def _write(self, all_of_them: dict) -> None:
        if self._all is None:               # what is kept could not be read: it is not written over
            self._late = all_of_them
            return
        self._all = all_of_them
        genizah_core.save_app_config({SETTING: all_of_them})

    def get(self, name: str, aspect: float) -> Optional[float]:
        return self._kept.get(name, aspect)

    def set(self, name: str, mm: float, aspect: float) -> None:
        self._kept.set(name, mm, aspect)
        self.changed.emit(name)

    def drop(self, name: str) -> None:
        self._kept.drop(name)
        self.changed.emit(name)


_by_hand: Optional[HandScales] = None


def hand_scales() -> HandScales:
    global _by_hand
    if _by_hand is None:
        _by_hand = HandScales()
    return _by_hand


# ---- reading off the window's thread ----

class Reader(QObject):
    """One thread that reads for the views of a window, and what it has read: ``ask`` once for each thing, and
    ``came`` says it is there (``read``)."""

    came = pyqtSignal(object)
    _done = pyqtSignal(object, object)
    MOST = 400

    def __init__(self, parent: Optional[QObject] = None) -> None:
        super().__init__(parent)
        self._read: dict[Hashable, Any] = {}
        self._asked: set[Hashable] = set()
        self._pool: Optional[ThreadPoolExecutor] = ThreadPoolExecutor(max_workers=1, thread_name_prefix="image-scale")
        self._done.connect(self._take)

    def ask(self, key: Hashable, find: Callable[[], Any]) -> None:
        """Have *find* called on the thread, unless it was asked for before."""
        if self._pool is None or key in self._read or key in self._asked:
            return
        self._asked.add(key)

        def work() -> None:
            try:
                got = find()
            except Exception:  # noqa: BLE001 - an aid never stops the page: as if there were nothing to find
                logger.warning("image scale: could not read %s", key, exc_info=True)
                got = None
            try:
                self._done.emit(key, got)
            except RuntimeError:            # the window closed meanwhile
                pass
        self._pool.submit(work)

    def has(self, key: Hashable) -> bool:
        return key in self._read

    def read(self, key: Hashable) -> Any:
        return self._read.get(key)

    def _take(self, key: Hashable, got: Any) -> None:
        self._asked.discard(key)
        if self._pool is None:
            return
        while len(self._read) >= self.MOST:
            self._read.pop(next(iter(self._read)))
        self._read[key] = got
        self.came.emit(key)

    def stop(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)


# ---- what is drawn over the image ----

def _set_in(painter: QPainter, text: str, room: float) -> tuple[str, int, QSizeF]:
    """*text* as it is written in so much *room*, how, and its size."""
    measure, how = QFontMetricsF(painter.font()), int(Qt.AlignmentFlag.AlignCenter)
    size = measure.size(0, text)
    if size.width() + 16 > room:
        text = text.replace(DOT, "\n")
        size = measure.size(0, text)
    if size.width() + 16 > room:
        how |= int(Qt.TextFlag.TextWordWrap)
        size = measure.boundingRect(QRectF(0, 0, max(1.0, room - 17), 1e4), how, text).size()
    return text, how, size


def size_of(painter: QPainter, text: str, room: float = inf, aside: float = 0.0) -> tuple[float, float]:
    """The width and the height of what ``said`` draws."""
    size = _set_in(painter, text, room - aside)[2]
    return size.width() + 16 + aside, size.height() + 6


def said(painter: QPainter, text: str, at: Callable[[float, float], QPointF], room: float = inf, *, aside: float = 0.0,
         mirrored: bool = False) -> QRectF:
    """*text* on a dark ground. *at(width, height)*: where its top left corner goes. In less *room* than it needs,
    each of its parts is on a row of its own, or on several. *aside*: so many pixels are left free after it, at its right
    or, *mirrored*, at its left."""
    text, how, size = _set_in(painter, text, room - aside)
    box = QRectF(0, 0, size.width() + 16 + aside, size.height() + 6)
    box.moveTopLeft(at(box.width(), box.height()))
    painter.setPen(Qt.PenStyle.NoPen)
    painter.setBrush(_GROUND)
    painter.drawRoundedRect(box, 4, 4)
    painter.setPen(_INK)
    painter.drawText(box.adjusted(aside if mirrored else 0, 0, 0 if mirrored else -aside, 0), how, text)
    return box


class Over(QWidget):
    """Laid over a view and never in the pointer's way. Not a part of the view's own contents, which scroll: the
    bar keeps its corner. Everything is placed when it is painted, so it follows whatever moved the image."""

    def __init__(self, scale: "ImageScale") -> None:
        super().__init__(scale.view)
        self._scale = scale
        self.layers: list[Callable[[QPainter], None]] = []      # the first is the lowest
        self.bar: Optional[tuple[int, QRectF]] = None           # the bar as drawn: its millimetres and its line
        self.bar_box: Optional[QRectF] = None                   # its whole ground, also while the layers under it are drawn
        self.drawn_at: Optional[QTransform] = None
        self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.setAttribute(Qt.WidgetAttribute.WA_NoSystemBackground)
        self.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self.settle()

    def settle(self) -> None:
        self.setGeometry(self._scale.view.viewport().geometry())
        self.raise_()

    def paintEvent(self, _event: Any) -> None:  # noqa: N802 - Qt API
        scale = self._scale
        self.bar, self.drawn_at = None, scale.on_screen()
        if self.drawn_at is None:
            return
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        for draw in self.layers:
            painter.save()
            draw(painter)
            painter.restore()
        self._draw_bar(painter)
        painter.end()

    def _draw_bar(self, painter: QPainter) -> None:
        """At the left corner in both languages: Cambridge's label, with its own ruler, is at the lower right."""
        scale, wide = self._scale, self.width()
        bar = bar_for(scale.pixels() / scale.mm, min(wide * 0.4, _ROOM), wide * 0.8) if scale.mm and scale.with_bar else None
        self.bar_box = None
        if bar is None:
            return
        mm, long = bar
        text = bar_text(mm, tr("cm"), tr("mm"))
        font, small = painter.font(), painter.font()
        small.setPointSizeF(font.pointSizeF() * 0.85)
        whose = tr(CREDITS[scale.by]) if scale.credit_on_bar else ""
        line, under = QFontMetricsF(font), QFontMetricsF(small)
        width = max(long, line.horizontalAdvance(text), under.horizontalAdvance(whose)) + 16
        height = 3 + line.height() + 2 + 7 + (2 + under.height() if whose else 0) + 6
        box = QRectF(_EDGE, self.height() - _EDGE - height, width, height)
        painter.setPen(Qt.PenStyle.NoPen)
        painter.setBrush(_GROUND)
        painter.drawRoundedRect(box, 4, 4)
        painter.setPen(QPen(_INK))
        painter.drawText(QRectF(box.left(), box.top() + 3, width, line.height()), int(Qt.AlignmentFlag.AlignCenter), text)
        there = QRectF(box.center().x() - long / 2, box.top() + 5 + line.height(), long, 7)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing, False)      # its two ends are what is read
        painter.setPen(QPen(_INK, 2, cap=Qt.PenCapStyle.FlatCap, join=Qt.PenJoinStyle.MiterJoin))
        painter.drawPolyline([there.topLeft(), there.bottomLeft(), there.bottomRight(), there.topRight()])
        if whose:
            painter.setFont(small)
            painter.drawText(QRectF(box.left(), there.bottom() + 2, width, under.height()), int(Qt.AlignmentFlag.AlignCenter), whose)
        self.bar, self.bar_box = (mm, there), box
        name = tr("Scale: {length}").format(length=text)
        if self.accessibleName() != name:
            self.setAccessibleName(name)


# ---- one image ----

class ImageScale(QObject):
    """The scale of what *view* shows. *photo* says what that is, None when it is no page's image: asked again
    whenever the view's image changes, and at ``look``. *reader*: a window with several views gives them one.
    *credit*: the line under or over the image that says whose it is (``desktop.viewers.CreditLine``), and whose the
    scale is where it has the room; else the bar does."""

    changed = pyqtSignal()
    moved = pyqtSignal()            # the image was turned, zoomed or moved in its view
    over: Any = None                # what is drawn over it; None also once Python has emptied this and Qt still sends events

    def __init__(self, view: Any, photo: Callable[[], Optional[Photo]], *, reader: Optional[Reader] = None,
                 credit: Any = None, parent: Optional[QObject] = None) -> None:
        super().__init__(parent or view)
        self.view, self._photo, self._credit = view, photo, credit
        self.photo: Optional[Photo] = None
        self.mm, self.by, self.aspect = 0.0, "", 0.0
        self.sure = False                   # whether a size is known for the photograph has been told
        self._sized = image_scale_enabled()
        self._was: Optional[Photo] = None
        self.credit_on_bar = credit is None
        self.with_bar = True                # False: the bar is elsewhere, one for this image and another (joins_pair.py)
        self.more_is_drawn = False          # something is drawn over it whether its scale is known or not
        self.tools: list[QObject] = []      # the tools of this image, kept with it
        self._own_reader, self.reader = reader is None, reader or Reader(self)
        self.over = over = Over(self)
        over.hide()
        self.reader.came.connect(self._came)
        hand_scales().changed.connect(self._set_by_hand)
        view.image_changed.connect(self.look)
        view.tool_changed.connect(self._show)
        view.viewport().installEventFilter(self)
        if credit is not None:
            credit.beside_shown.connect(self._credit_beside)
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.timeout.connect(self.look)
        self.look()

    def _gone(self) -> bool:
        return self.over is None or sip.isdeleted(self) or sip.isdeleted(self.view) or sip.isdeleted(self.over)

    def look_soon(self) -> None:
        """``look``, once what is being drawn now is done: for a host's signals that come in numbers."""
        if not self._gone():
            self._soon.start(0)

    # -- which image, and its scale --

    def look(self) -> None:
        """What is on screen, and what its width covers."""
        if self._gone():
            return
        pixmap = self.view._pixmap
        # A view that says "Loading..." still has the last page's.
        there = pixmap is not None and not pixmap.isNull() and self.view._pixmap_item.isVisible()
        self.photo = self._photo() if there else None
        self.aspect = pixmap.width() / pixmap.height() if there else 0.0
        self._settle()

    def _size_key(self) -> tuple:
        return "size", self.photo.page, self.photo.pages

    def _settle(self) -> None:
        before, photo, size = (self.mm, self.by, self.sure, self._was), self.photo, None
        self.mm, self.by, self.sure = 0.0, "", photo is not None
        if photo is not None and photo.whose and self._sized:
            key = self._size_key()
            sys_id, _volume, p_num = photo.page
            self.reader.ask(key, lambda: page_photo_size(sys_id, p_num, photo.pages, volume_suffix=suffix_of(photo.page)))
            self.sure, size = self.reader.has(key), self.reader.read(key)
        if self.sure and self._sized:
            pixmap = self.view._pixmap
            mm, by = width_mm(size, pixmap.width(), pixmap.height()), FGP
            if not mm:
                mm, by = hand_scales().get(photo.name, self.aspect), HAND
            if mm:
                self.mm, self.by = mm, by
        self._was = photo
        self._show()
        if before != (self.mm, self.by, self.sure, photo):
            self.changed.emit()

    def _came(self, key: Any) -> None:
        if not self._gone() and self.photo is not None and key == self._size_key():
            self._settle()

    def _set_by_hand(self, name: str) -> None:
        if not self._gone() and self.photo is not None and self.photo.name == name:
            self._settle()

    def set_by_hand(self, mm: float) -> None:
        """The reader measured: the image's width covers *mm*."""
        if self.photo is not None and self.sure and mm > 0:
            hand_scales().set(self.photo.name, mm, self.aspect)

    def forget_hand(self) -> None:
        if self.photo is not None:
            hand_scales().drop(self.photo.name)

    # -- the image on the screen --

    def on_screen(self) -> Optional[QTransform]:
        """From the image's pixels to the view's; None while there is no image to be seen."""
        item, pixmap = self.view._pixmap_item, self.view._pixmap
        if sip.isdeleted(item) or pixmap is None or pixmap.isNull() or not item.isVisible():
            return None
        return item.deviceTransform(self.view.viewportTransform())

    def pixels(self) -> float:
        """How wide the image is on the screen, in the view's pixels, whichever way it is turned."""
        now = self.on_screen()
        return hypot(now.m11(), now.m12()) * self.view._pixmap.width() if now is not None else 0.0

    def to_view(self, place: Place) -> QPointF:
        """Where a place on the image (shares of its width, along it and down it) is in the view."""
        wide = self.view._pixmap.width()
        return (self.on_screen() or QTransform()).map(QPointF(place[0] * wide, place[1] * wide))

    def to_image(self, point: QPointF, *, inside: bool = True) -> Place:
        """The place on the image under a point of the view; from beside the image the nearest on it, unless
        *inside* is False."""
        wide = self.view._pixmap.width()
        back, _can = (self.on_screen() or QTransform()).inverted()
        at = back.map(QPointF(point))
        x, y = at.x() / wide, at.y() / wide
        return (min(1.0, max(0.0, x)), min(1.0 / self.aspect, max(0.0, y))) if inside else (x, y)

    # -- what is seen of it --

    def _show(self) -> None:
        if self._gone():
            return
        if self._credit is not None:
            self._credit_beside(self._credit.say_beside(tr(CREDITS[self.by]) if self.by else ""))
        self.over.setVisible(bool(self.mm) or self.view.tool is not None or self.more_is_drawn)
        self.over.update()

    def _credit_beside(self, there: bool) -> None:
        if not self._gone() and self.credit_on_bar == there:
            self.credit_on_bar = not there
            self.over.update()

    def also_on(self, view: Any) -> Optional["ImageScale"]:
        """The bar on another view that shows the same image (the fullscreen window), which goes with that view."""
        return ImageScale(view, self._photo, reader=self.reader) if self._sized else None

    def eventFilter(self, _watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        kind = event.type()
        if kind == QEvent.Type.Resize and not self._gone():
            self.over.settle()
        elif kind == QEvent.Type.Paint and not self._gone() and not self.over.isHidden() \
                and self.on_screen() != self.over.drawn_at:
            self.over.update()              # the view paints only what it moved
            self.moved.emit()
        return False

    def stop(self) -> None:
        """The window is closing."""
        if self._own_reader and not sip.isdeleted(self.reader):
            self.reader.stop()


# ---- the hosts ----

def viewer_photo(viewer: Any, page: Callable[[], tuple], pages: Callable[[], int]) -> Callable[[], Optional[Photo]]:
    """What a ``ManuscriptViewerWidget`` shows, for a window whose page *page* gives as (sys_id, volume, page) and
    how many there are *pages*."""
    def photo() -> Optional[Photo]:
        sys_id, volume, p_num = page()
        there = str(sys_id or ""), volume, int(p_num or 0)
        if not sys_id or is_local_sys_id(there[0]):        # a file of the reader's own
            return Photo(there)
        images, at = viewer.active_list or [], viewer.current_idx
        address = (images[at].get("url") or "") if 0 <= at < len(images) else ""
        return Photo(there, int(pages() or 0), shown_provider(viewer, there[0], there[2]) if there[2] else None, address)
    return photo


def _tools(scale: ImageScale) -> Iterator[Any]:
    """The tools of one image in a window of its own, each behind its switch."""
    if image_scale_enabled():
        from desktop.image_measure import Measure
        yield Measure(scale)
    if gap_tool_enabled():
        from desktop.gap_tool import GapTool
        yield GapTool(scale)


def _on_viewer(viewer: Any, text: Any, page: Callable[[], tuple], pages: Callable[[], int]) -> Optional[ImageScale]:
    if not (image_scale_enabled() or gap_tool_enabled()):
        return None
    scale = viewer.image_scale = ImageScale(viewer.scroll_area, viewer_photo(viewer, page, pages),
                                            credit=viewer.lbl_attribution, parent=viewer)
    text.textChanged.connect(scale.look_soon)       # the page's text is drawn after its image, or with no new one
    tools = viewer._image_tools.layout()
    for tool in _tools(scale):
        tools.insertWidget(tools.indexOf(viewer.btn_adjust), tool.button)
        viewer.layout().addWidget(tool.row)
    return scale


def browse_scale(owner: Any) -> Optional[ImageScale]:
    """The scale bar, Measure and What fits in a gap on Browse's image; None while all of them are off."""
    scale = _on_viewer(owner.browse_viewer, owner.browse_text, owner._browse_page_key,
                       lambda: owner.combo_browse_page.count())
    for tool in scale.tools if scale is not None else ():
        setattr(owner, f"btn_b_{tool.name}", tool.button)       # by these names What's New finds them, and their dots
    return scale


def dialog_scale(dialog: Any) -> Optional[ImageScale]:
    """The same in the Manuscript Viewer (desktop/result_dialog.py)."""
    return _on_viewer(dialog.ms_viewer, dialog.text_ms, dialog._rd_page_key, lambda: dialog.current_total_pages)


def pane_scale(pane: Any) -> Optional[ImageScale]:
    """The bar and Measure in a page of the Joins Lab (desktop/joins_page_pane.py), whose image is under its own tools."""
    if not image_scale_enabled():
        return None
    from desktop.image_measure import Measure
    return _on_pane(pane, Measure)


def pane_gap(pane: Any) -> None:
    """What fits in a gap, in the pane of the lab's own fragment (desktop/joins_fragment_panel.py)."""
    if gap_tool_enabled():
        from desktop.gap_tool import GapTool
        _on_pane(pane, GapTool)


def _on_pane(pane: Any, tool: Callable[..., Any]) -> ImageScale:
    def photo() -> Optional[Photo]:
        shown = pane._image_of(pane._key())
        return Photo(pane._key(), pane.pages, shown[1] if shown else None,
                     getattr(pane._loader, "url", None) or "")
    scale = getattr(pane, "image_scale", None)
    if scale is None:
        scale = pane.image_scale = ImageScale(pane.scroll_area, photo, parent=pane)
        pane.text_shown.connect(lambda *_page: scale.look_soon())       # how many pages there are may come after the image
    made = tool(scale, make_room=pane.give_image)
    pane.tools.flow.insertWidget(pane.tools.flow.count() - 1, made.button)
    pane.foot.parentWidget().layout().addWidget(made.row)
    return scale


class Bars(QObject):
    """The bar alone on every image of a pane that shows several (the Reading Desk, All pages), as they come and go:
    ``pane.images_changed``. One of these to a pane."""

    def __init__(self, pane: Any, reader: Reader) -> None:
        super().__init__(pane)
        self._reader = reader
        self._pages: Sequence[tuple] = ()
        self._image: Callable[[tuple], Optional[tuple]] = lambda _page: None
        self._address: Callable[[tuple], str] = lambda _page: ""
        pane.images_changed.connect(self.look)

    def show(self, pages: Sequence[tuple], image: Callable[[tuple], Optional[tuple]], address: Callable[[tuple], str]) -> None:
        """*image*: as ``WordPlaces.show_texts``'s; *address*: where a page's image came from."""
        self._pages, self._image, self._address = pages, image, address
        self.look()

    def look(self) -> None:
        for page in self._pages:
            view = (self._image(page) or (None,))[0]
            if view is None or sip.isdeleted(view):
                continue
            scale = view.findChild(ImageScale, options=Qt.FindChildOption.FindDirectChildrenOnly)
            if scale is None:
                ImageScale(view, partial(self._photo, page, view), reader=self._reader)
            else:
                scale.look_soon()           # the manuscript's record may have come, and with it whose the image is

    def _photo(self, page: tuple, view: Any) -> Optional[Photo]:
        there = self._image(page)
        return Photo(page, 0, there[1], self._address(page)) if there is not None and there[0] is view else None


def bars(owner: Any, pane: Any, pages: Sequence[tuple], image: Callable, address: Callable) -> None:
    """The bar on the images of *pane*, which stands in the place of Browse's one image."""
    if image_scale_enabled():
        there = pane.findChild(Bars, options=Qt.FindChildOption.FindDirectChildrenOnly)
        (there or Bars(pane, owner.browse_viewer.image_scale.reader)).show(pages, image, address)


__all__ = ["CREDITS", "FGP", "HAND", "Bars", "HandScales", "ImageScale", "Photo", "Reader", "bars", "browse_scale", "dialog_scale",
           "hand_scales", "pane_gap", "pane_scale", "said", "suffix_of", "viewer_photo"]
