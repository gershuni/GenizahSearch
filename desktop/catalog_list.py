# -*- coding: utf-8 -*-
"""Browse by Identification: the manuscripts of the list's page, in one of three views, and the ones
ticked.

* **Image and text** (the default): a line for each, with its picture, what the catalogue or PGP says
  it is, and the first words of its text, the best there is, with whose it is (``shared/best_text.py``);
* **Images**: the pictures, in four sizes, with the shelfmark and what it is under each;
* **Table**: the table of before (``desktop/catalog_browse.py``), its shelfmarks with a box to tick.

``ManuscriptList`` holds the three. The first two draw the same rows (``Rows``) with a delegate each
(``Lines``, ``Cards``): a delegate says where each part of a manuscript is (``zones``), and the view
(``View``) asks it what the pointer is on, so what is drawn is what is pressed. A press makes a
manuscript the current one, with a line around it, and the keys act on that: the arrows move, Space
ticks, Enter opens, the menu key gives the menu. A double click opens a manuscript, a press of the
right button gives all that is done with it (``catalog_chosen.menu_of``).

``Chosen`` is the ticked ones, in the order ticked, from any page and any list, until they are
cleared, and the list each was ticked in. The box over the list ticks all of it, on every page
(``ManuscriptList.tick_all``): what is not on this page is read off the UI thread.

``Pictures`` gives the pictures, the shelf picker's own (``shelfmark_tree_picker``): fetched a
few at a time when they come into sight, and kept for both.

What a manuscript is, its text and its signs are read off the UI thread after the page is shown
(``shared/shelfmark_tree_rows.py::row_details``, as the shelf picker and the website read them).
"""
from __future__ import annotations

import html
import time
from collections import OrderedDict
from typing import Callable, Iterable, Optional

from PyQt6.QtCore import (
    QAbstractListModel, QEvent, QItemSelectionModel, QModelIndex, QObject, QPoint, QRect, QRectF, QSize, Qt, QTimer,
    pyqtSignal,
)
from PyQt6.QtGui import QColor, QContextMenuEvent, QFont, QFontMetrics, QPainter, QPainterPath, QPalette, QPen, QPixmap
from PyQt6.QtWidgets import (
    QAbstractItemView, QApplication, QListView, QStackedWidget, QStyle, QStyledItemDelegate, QStyleOptionViewItem, QToolTip, QVBoxLayout,
    QWidget,
)

import genizah_core
from desktop import theme
from desktop.search_results_line import tell
from desktop.widgets import shelfmark_tree_picker as shelf
from desktop.widgets.icons import icon
from genizah_core import tr
from shared.best_text import BestTexts
from shared.shelfmark_tree_rows import SIZES, SNIPPET_CHARS, about, choice_value, read_choice, row_details

#: The views: their key (the shelf picker's, which stores them), icon and name.
VIEWS = (("list", "fact_check", "Image and text"), ("gallery", "image", "Images"), ("table", "menu", "Table"))
#: Where the view and the pictures' size are kept (the program's settings).
STORAGE_KEY = "catalog_browse_view"
#: A row's dict (``read_row``), in both models.
ROW = Qt.ItemDataRole.UserRole
#: A line's picture; a card's narrowest picture by size, and a picture's height as a share of its width.
LINE_PICTURE = QSize(76, 78)
CARD_WIDTHS = {"s": 150, "m": 208, "l": 300, "xl": 440}
CARD_SHAPE = 0.72
#: The buttons on a manuscript, and the side of their drawing.
BUTTON, DRAWING = QSize(26, 22), 17
#: The parts that open the manuscript, and the buttons with their icons and names.
OPENS = ("picture", "name")
BUTTONS = {"catalog": ("tool:catalogue", "Catalog Records"), "bib": ("menu_book", "Bibliography FJMS"),
           "view": ("visibility", "View result"), "browse": ("auto_stories", "Browse manuscript"),
           "star": ("star_border", "Add to List")}
#: The buttons that say how many there are and stand only where there are some: their words, and short
#: ones for a narrow place.
COUNTED = {"catalog": ("Catalog", "Cat."), "bib": ("Bibliography", "Bib.")}
#: The most that are ticked together: more than any domain has, fewer than the whole catalogue.
TICK_MOST = 60_000
#: The keys that go from a manuscript to another in the table.
_MOVES = (Qt.Key.Key_Up, Qt.Key.Key_Down, Qt.Key.Key_PageUp, Qt.Key.Key_PageDown, Qt.Key.Key_Home, Qt.Key.Key_End)
#: How many of the pictures' pixmaps are kept scaled.
SCALED_KEPT = 240
_FSI, _PDI = "\u2068", "\u2069"


# -- the rows -----------------------------------------------------------------------------------

def read_row(listed: dict, meta_mgr, lang: str) -> dict:
    """A manuscript of ``FjmsService.get_browse_results`` as the views draw it: what the list itself and
    the catalogue in memory say. ``describe`` adds the rest."""
    sid, he = listed.get("sys_id", ""), lang == "he"
    shelfmark = library = called = ""
    if meta_mgr:
        shelfmark, called = (one or "" for one in meta_mgr.get_meta_for_id(sid)[:2])
        library = meta_mgr.get_library_for_id(sid) or ""
    in_english, in_hebrew = listed.get("title") or "", listed.get("title_heb") or ""
    title = (in_hebrew or in_english) if he else (in_english or in_hebrew)
    return {
        "sys_id": sid, "shelfmark": (shelfmark or sid).strip(), "library": library,
        "domain": ", ".join((listed.get("domains_heb") if he else listed.get("domains")) or []),
        "identification": " - ".join(part for part in (listed.get("author") or "", title) if part),
        "title": called.strip(),                   # the library's own
        "catalogued": listed.get("catalogued") is not False,
        # The copy span over the records ('944–1100'), else the year the first one begins.
        "date": str((listed["copy_span"] if "copy_span" in listed else listed.get("copy_date")) or ""),
        "about": "", "text": "", "credit": None, "printed": False, "pgp": False, "edition": False, "read": False,
        "catalog": 0, "bib": 0, "pages": 0,
    }


#: What ``describe`` adds to a row: it is of the manuscript, whatever the list is of.
DESCRIBED = ("about", "text", "credit", "printed", "pgp", "edition", "read", "pages", *COUNTED)


def describe(rows: Iterable[dict], details: dict, lang: str) -> None:
    """What ``row_details`` found, into the rows themselves."""
    for row in rows:
        found = details.get(row["sys_id"])
        if found is not None:
            row.update(about=about(found, lang), text=found.get("snippet") or "", credit=found.get("credit"), read=True,
                       pages=found.get("pages") or 0,
                       **{sign: bool(found.get(sign)) for sign in ("printed", "pgp", "edition")},
                       **{name: found.get(name) or 0 for name in COUNTED})


def reader(window, lang: str, chars: int = SNIPPET_CHARS) -> Callable[[list], dict]:
    """``row_details`` with this window's catalogue and texts, *chars* letters of the best text of each,
    and how many catalogues and publications each manuscript is in. BLOCKING: call it off the UI thread."""
    meta, pages, texts = window.meta_mgr, window._shelf_page_count, window._shelf_page_texts
    best = BestTexts(lambda: getattr(window, "searcher", None))

    def read(ids: list) -> dict:
        from shared.fjms_service import get_fjms_service
        found, fjms = (row_details(ids, lang, meta_mgr=meta, page_count=pages, page_texts=texts, chars=chars, best=best),
                       get_fjms_service(thread_safe=True))
        for name, count in (("catalog", fjms.get_catalog_source_counts), ("bib", fjms.get_bibliography_counts)):
            for sid, n in count(list(ids)).items():
                found.setdefault(sid, {})[name] = n
        return found
    return read


def count_tip(name: str, row: dict) -> str:
    """The name of a button of ``COUNTED`` with its number: "Catalog Records (3)"."""
    return f"{tr(BUTTONS[name][1])} ({row[name]:,})"


def what_it_is(row: dict) -> str:
    """The line that says what the manuscript is: its author and work, and what is said of it."""
    known, said = row["identification"], row["about"]
    if known and known in said:
        known = ""
    if not known and not said and not row["catalogued"]:
        return tr("No catalogue record")
    return " · ".join(part for part in (known, said) if part)


def facts(row: dict) -> str:
    """The quiet words beside the shelfmark, each in its own direction."""
    said = [row["library"], row["domain"], row["date"], tr("Printed") if row["printed"] else "",
            "PGP" if row["pgp"] else "", tr("Scholarly transcription") if row["edition"] else ""]
    return " · ".join(f"{_FSI}{one}{_PDI}" for one in said if one)


class Rows(QAbstractListModel):
    """The manuscripts drawn, a row's dict (``read_row``) each."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.rows: list = []
        self._place: dict = {}

    def rowCount(self, parent=QModelIndex()):  # noqa: N802, B008 - Qt API
        return 0 if parent.isValid() else len(self.rows)

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid():
            return None
        row = self.rows[index.row()]
        if role == ROW:
            return row
        if role == Qt.ItemDataRole.DisplayRole:
            return row["shelfmark"]
        if role == Qt.ItemDataRole.AccessibleTextRole:
            return ", ".join(part for part in (row["shelfmark"], row["library"], what_it_is(row)) if part)
        return None

    def put(self, rows: list) -> None:
        self.beginResetModel()
        self.rows = rows
        self._place = {row["sys_id"]: i for i, row in enumerate(rows)}
        self.endResetModel()

    def index_of(self, sys_id: str) -> QModelIndex:
        at = self._place.get(sys_id)
        return QModelIndex() if at is None else self.index(at)

    def changed(self, sys_id: Optional[str] = None) -> None:
        """Draw *sys_id* again, or every row."""
        first, last = (self.index_of(sys_id),) * 2 if sys_id else (self.index(0), self.index(len(self.rows) - 1))
        if first.isValid():
            self.dataChanged.emit(first, last)


class Chosen(QObject):
    """The manuscripts ticked: ``rows``, by sys_id, in the order ticked; ``of``, the list each was ticked
    in (``ManuscriptList.named``), kept when it is unticked for one that is ticked again."""

    changed = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.rows: dict = {}
        self.of: dict = {}

    def __contains__(self, sys_id) -> bool:
        return sys_id in self.rows

    def __len__(self) -> int:
        return len(self.rows)

    def tick(self, rows: Iterable[dict], on: bool, of: Optional[tuple] = None) -> None:
        """*of*: the list they are ticked in; None: the one they were ticked in before."""
        for row in rows:
            sid = row["sys_id"]
            if not on:
                self.rows.pop(sid, None)
            elif sid not in self.rows:
                self.rows[sid], self.of[sid] = row, of or self.of.get(sid) or ("", "")
        self.changed.emit()

    def clear(self) -> None:
        self.rows.clear()
        self.of.clear()
        self.changed.emit()

    def lists(self) -> dict:
        """The ones ticked by the list they were ticked in, both in the order ticked."""
        out: dict = {}
        for sid, row in self.rows.items():
            out.setdefault(self.of[sid], []).append(row)
        return out


class Pictures(QObject):
    """The manuscripts' pictures. ``came``: a manuscript's is here, or it is known to have none."""

    came = pyqtSignal(str)

    def __init__(self, meta: Callable, parent=None):
        super().__init__(parent)
        self.width = shelf.THUMB_WIDTH
        self._pool = shelf._ThumbPool(self._answer, self, skip=self._here, width=lambda: self.width, meta=meta)
        self._none: set = set()
        self._tries: dict = {}                     # sys_id -> (times it did not come, when last)
        self._scaled: OrderedDict = OrderedDict()

    def want(self, ids: Iterable[str]) -> None:
        """Fetch these, the ones in sight now, and no others."""
        self._pool.want([sid for sid in ids if not self._here(sid)])

    def _here(self, sid: str) -> bool:
        tries, when = self._tries.get(sid, (0, 0.0))
        return (sid in self._none or shelf.cached_width(sid) >= self.width or tries >= shelf.THUMB_TRIES
                or bool(tries) and time.monotonic() - when < shelf.THUMB_RETRY_S)

    def _answer(self, sid: str, image, width: int = shelf.THUMB_WIDTH) -> None:
        if image is shelf.NOT_COME:
            self._tries[sid] = (self._tries.get(sid, (0, 0.0))[0] + 1, time.monotonic())
        elif image is None:
            self._none.add(sid)
        else:
            shelf.keep_thumbnail(sid, image, width)
            self._tries.pop(sid, None)
        self.came.emit(sid)

    def has_none(self, sid: str) -> bool:
        return sid in self._none or self._tries.get(sid, (0, 0.0))[0] >= shelf.THUMB_TRIES

    def pixmap(self, sid: str, size: QSize, ratio: float) -> Optional[QPixmap]:
        """The picture filling *size* from its top, sharp on a scaled screen; None when it is not here."""
        image = shelf.cached_thumbnail(sid)
        if image is None:
            return None
        key = (sid, size.width(), size.height(), ratio, image.cacheKey())
        if key not in self._scaled:
            self._scaled[key] = filling(image, size, ratio)
            while len(self._scaled) > SCALED_KEPT:
                self._scaled.popitem(last=False)
        self._scaled.move_to_end(key)
        return self._scaled[key]


def filling(image, size: QSize, ratio: float, part: Optional[QRectF] = None, middle: bool = False) -> QPixmap:
    """*image* (or its *part*) covering *size*: a tall one from its top (*middle*: about its middle), a
    wide one about its middle."""
    part, want = QRectF(part or image.rect()), size.width() / size.height()
    if part.width() / part.height() > want:
        width = part.height() * want
        part = QRectF(part.x() + (part.width() - width) / 2, part.y(), width, part.height())
    else:
        height = part.width() / want
        part = QRectF(part.x(), part.y() + ((part.height() - height) / 2 if middle else 0), part.width(), height)
    piece = image.copy(part.toAlignedRect()).scaled(
        size * ratio, Qt.AspectRatioMode.IgnoreAspectRatio, Qt.TransformationMode.SmoothTransformation)
    pixmap = QPixmap.fromImage(piece)
    pixmap.setDevicePixelRatio(ratio)
    return pixmap


# -- how a manuscript is drawn ------------------------------------------------------------------

def bold(font: QFont) -> QFont:
    font = QFont(font)
    font.setBold(True)
    return font


def tint(palette, tones) -> QColor:
    """The ground of a ticked manuscript: the toggles' own, on a dark theme half way to it (a whole row
    of it drowned its quiet words)."""
    on, base = QColor(tones.toggle_on_bg), palette.color(QPalette.ColorRole.Base)
    if not theme.is_dark(palette):
        return on
    return QColor(*((a + b) // 2 for a, b in zip(on.getRgb()[:3], base.getRgb()[:3])))


def _side(rtl: bool) -> Qt.AlignmentFlag:
    return Qt.AlignmentFlag.AlignAbsolute | (Qt.AlignmentFlag.AlignRight if rtl else Qt.AlignmentFlag.AlignLeft)


def written(painter, rect, text, font, colour, rtl, reads_rtl=None) -> None:
    """One line of *text* at the near side, shortened to *rect*, in its own direction."""
    if rect.isEmpty():
        return
    painter.setLayoutDirection(Qt.LayoutDirection.RightToLeft if (rtl if reads_rtl is None else reads_rtl)
                               else Qt.LayoutDirection.LeftToRight)
    painter.setFont(font)
    painter.setPen(QColor(colour))
    painter.drawText(rect, int(_side(rtl) | Qt.AlignmentFlag.AlignVCenter | Qt.TextFlag.TextSingleLine),
                     QFontMetrics(font).elidedText(text, Qt.TextElideMode.ElideRight, rect.width()))


class Drawn(QStyledItemDelegate):
    """What the two views share: the box, the picture, the buttons, and which of them the pointer is on."""

    def __init__(self, view: "View"):
        super().__init__(view)
        self.view = view

    def zones(self, rect: QRect, row: dict, rtl: bool) -> dict:
        """Where each part is, in the view: ``tick``, ``picture``, ``name``, the buttons, and the words."""
        raise NotImplementedError

    def _box_side(self) -> int:
        return self.view.style().pixelMetric(QStyle.PixelMetric.PM_IndicatorWidth)

    def _begin(self, painter, option):
        painter.save()
        painter.setRenderHints(QPainter.RenderHint.Antialiasing | QPainter.RenderHint.SmoothPixmapTransform)
        return theme.shades(theme.is_dark(option.palette)), option.direction == Qt.LayoutDirection.RightToLeft

    def _box(self, painter, option, rect, sys_id, backed=False) -> None:
        box = QStyleOptionViewItem(option)
        box.rect = rect
        box.state = (box.state & ~QStyle.StateFlag.State_Selected & ~QStyle.StateFlag.State_HasFocus) | (
            QStyle.StateFlag.State_On if sys_id in self.view.chosen else QStyle.StateFlag.State_Off)
        if backed:
            painter.fillRect(rect.adjusted(-2, -2, 2, 2), option.palette.base())
        self.view.style().drawPrimitive(QStyle.PrimitiveElement.PE_IndicatorItemViewItemCheck, box, painter, self.view)

    def _picture(self, painter, rect, sys_id, tones) -> None:
        path = QPainterPath()
        path.addRoundedRect(QRectF(rect), theme.RADIUS, theme.RADIUS)
        pixmap = self.view.pictures.pixmap(sys_id, rect.size(), self.view.devicePixelRatioF())
        if pixmap is None:
            painter.fillPath(path, QColor(tones.flat_hover))
            if self.view.pictures.has_none(sys_id):          # a dash, not an endless grey
                painter.setPen(QColor(tones.muted_text))
                painter.drawText(rect, int(Qt.AlignmentFlag.AlignCenter), "\u2014")
            return
        painter.save()
        painter.setClipPath(path)
        painter.drawPixmap(rect.topLeft(), pixmap)
        painter.restore()

    def _button_height(self) -> int:
        return max(BUTTON.height(), QFontMetrics(self.view.font()).height() + 4)

    def _said(self, row: dict, name: str, short: bool) -> tuple:
        """What a button of ``COUNTED`` says, and its width."""
        text = f"{tr(COUNTED[name][short])} {row[name]:,}"
        return text, QFontMetrics(self.view.font()).horizontalAdvance(text) + 14

    def _counted(self, row: dict, room: int) -> dict:
        """The widths of the buttons of ``COUNTED`` that the manuscript has: in their words, in short
        ones or as their icons, the first way that would leave all of them in *room* (one alone too: the
        manuscripts of a view say it alike)."""
        every = {name: row[name] or 1 for name in COUNTED}
        for short in (False, True):
            widths = {name: self._said(every, name, short)[1] for name in every}
            if sum(widths.values()) + 4 * len(widths) <= room:
                break
        else:
            widths = dict.fromkeys(every, BUTTON.width())
        return {name: width for name, width in widths.items() if row[name]}

    def _buttons(self, painter, zones, row, tones, hovered) -> None:
        for name, (drawing, _tip) in BUTTONS.items():
            if name not in zones:
                continue
            rect, path = zones[name], QPainterPath()
            path.addRoundedRect(QRectF(rect).adjusted(0.5, 0.5, -0.5, -0.5), theme.RADIUS, theme.RADIUS)
            if hovered == name:
                painter.fillPath(path, QColor(tones.flat_hover))
            if name in COUNTED:
                said = next((text for text, width in (self._said(row, name, short) for short in (False, True))
                             if width <= rect.width()), "")
                if said:
                    painter.strokePath(path, QPen(QColor(tones.disabled_border), 1))
                    painter.setFont(self.view.font())
                    painter.setPen(QColor(tones.quiet_text))
                    painter.drawText(rect, int(Qt.AlignmentFlag.AlignCenter | Qt.TextFlag.TextSingleLine), said)
                    continue
            if name == "star" and self.view.starred(row["sys_id"]):
                drawing = "star"
            at = QRect(0, 0, DRAWING, DRAWING)
            at.moveCenter(rect.center())
            icon(drawing, colour=tones.quiet_text).paint(painter, at)

    def _ring(self, painter, index, rect, tones) -> None:
        """Around the current one: what was pressed or the arrows came to, and the keys act on."""
        if index == self.view.currentIndex():
            painter.setBrush(Qt.BrushStyle.NoBrush)
            painter.setPen(QPen(QColor(tones.quiet_focus), 3))
            painter.drawRoundedRect(QRectF(rect).adjusted(1.5, 1.5, -1.5, -1.5), theme.RADIUS, theme.RADIUS)


class Lines(Drawn):
    """Image and text: a line a manuscript, a hair between two."""

    def _heights(self) -> tuple:
        letters = QFontMetrics(self.view.font()).height()
        return self._button_height(), letters + 4, letters + 6

    def sizeHint(self, _option, _index):  # noqa: N802 - Qt API
        return QSize(10, max(LINE_PICTURE.height(), sum(self._heights()) + 6) + 13)

    def zones(self, rect, row, rtl):
        first, second, third = self._heights()
        side, inside = self._box_side(), rect.adjusted(8, 6, -8, -7)
        out = {"tick": QRect(inside.left(), inside.center().y() - side // 2, side, side),
               "picture": QRect(inside.left() + side + 10, inside.top(), LINE_PICTURE.width(), LINE_PICTURE.height())}
        left, right = out["picture"].right() + 11, inside.right()
        for name in ("star", "browse", "view"):
            right -= BUTTON.width()
            out[name] = QRect(right + 1, inside.top(), BUTTON.width(), first)
            right -= 2
        name = QFontMetrics(bold(self.view.font())).horizontalAdvance(row["shelfmark"]) + 2
        for counted, width in reversed(self._counted(row, (right - left - name) // 2).items()):
            right -= width + 4
            out[counted] = QRect(right + 1, inside.top(), width, first)
        out["name"] = QRect(left, inside.top(), min(name, right - left - 8), first)
        out["facts"] = QRect(out["name"].right() + 13, inside.top(), max(0, right - out["name"].right() - 21), first)
        out["about"] = QRect(left, inside.top() + first + 3, inside.right() - left + 1, second)
        out["text"] = QRect(left, out["about"].bottom() + 4, inside.right() - left + 1, third)
        return mirrored(out, rect) if rtl else out

    def paint(self, painter, option, index):
        row = index.data(ROW)
        tones, rtl = self._begin(painter, option)
        zones, hovered = self.zones(option.rect, row, rtl), self.view.hovered(index)
        if row["sys_id"] in self.view.chosen:
            painter.fillRect(option.rect, tint(option.palette, tones))
        painter.fillRect(QRect(option.rect.left(), option.rect.bottom(), option.rect.width(), 1), QColor(tones.disabled_border))
        self._box(painter, option, zones["tick"], row["sys_id"])
        self._picture(painter, zones["picture"], row["sys_id"], tones)
        font, name = self.view.font(), bold(self.view.font())
        name.setUnderline(hovered in OPENS)
        written(painter, zones["name"], row["shelfmark"], name, tones.primary_text, rtl, reads_rtl=False)
        written(painter, zones["facts"], facts(row), font, tones.muted_text, rtl)
        self._buttons(painter, zones, row, tones, hovered)
        said = what_it_is(row)
        written(painter, zones["about"], said, font, tones.quiet_text, rtl, reads_rtl=_reads_rtl(said, rtl))
        if row["text"]:
            path = QPainterPath()
            path.addRoundedRect(QRectF(zones["text"]), theme.RADIUS, theme.RADIUS)
            painter.fillPath(path, QColor(tones.card_bg))
            room = zones["text"].adjusted(8, 0, -8, 0)
            if row["credit"]:                      # whose text it is, at the line's end
                name = QRect(room.topLeft(), QSize(QFontMetrics(font).horizontalAdvance(row["credit"].name) + 1, room.height()))
                written(painter, name, row["credit"].name, font, tones.muted_text, True, reads_rtl=False)
                room.setLeft(name.right() + 12)
            written(painter, room, row["text"], font, tones.quiet_text, True)
        self._ring(painter, index, option.rect, tones)
        painter.restore()


class Cards(Drawn):
    """Images: as many beside one another as the size leaves room for, the room shared among them."""

    GAP = 4

    def _cell(self) -> int:
        room = self.view.viewport().width() - 1
        return room // max(1, room // (CARD_WIDTHS[self.view.size_key] + 8 + 2 * self.GAP))

    def _picture_size(self) -> QSize:
        width = self._cell() - 8 - 2 * self.GAP
        return QSize(max(40, width), max(30, round(width * CARD_SHAPE)))

    def sizeHint(self, _option, _index):  # noqa: N802 - Qt API
        return QSize(self._cell(), self._picture_size().height() + 3 * QFontMetrics(self.view.font()).height()
                     + self._button_height() + 24 + 2 * self.GAP)

    def zones(self, rect, row, rtl):
        inside, side = rect.adjusted(self.GAP + 4, self.GAP + 4, -self.GAP - 4, -self.GAP - 4), self._box_side()
        letters = QFontMetrics(self.view.font()).height()
        out = {"picture": QRect(inside.topLeft(), QSize(inside.width(), self._picture_size().height()))}
        out["tick"] = QRect(inside.left() + 5, inside.top() + 5, side, side)
        top = out["picture"].bottom() + 5
        name = QFontMetrics(bold(self.view.font())).horizontalAdvance(row["shelfmark"]) + 2
        out["name"] = QRect(inside.left(), top, min(name, inside.width()), letters + 4)
        out["facts"] = QRect(out["name"].right() + 7, top, max(0, inside.right() - out["name"].right() - 6), letters + 4)
        out["about"] = QRect(inside.left(), top + letters + 5, inside.width(), 2 * letters)
        left, top = inside.left() - 3, out["about"].bottom() + 4          # an icon stands in from its button's edge
        for button in ("view", "browse", "star"):
            out[button] = QRect(left, top, BUTTON.width(), self._button_height())
            left += BUTTON.width() + 1
        for button, width in self._counted(row, inside.right() + 1 - left).items():
            out[button] = QRect(left + 3, top, width, self._button_height())
            left += width + 4
        return mirrored(out, rect) if rtl else out

    def paint(self, painter, option, index):
        row = index.data(ROW)
        tones, rtl = self._begin(painter, option)
        zones, hovered = self.zones(option.rect, row, rtl), self.view.hovered(index)
        on, card = row["sys_id"] in self.view.chosen, QRectF(option.rect).adjusted(*(self.GAP + 0.5,) * 2, *(-self.GAP - 0.5,) * 2)
        painter.setPen(QPen(QColor(tones.toggle_on_border if on else tones.disabled_border), 1))
        painter.setBrush(tint(option.palette, tones) if on else option.palette.base())
        painter.drawRoundedRect(card, theme.RADIUS + 2, theme.RADIUS + 2)
        self._picture(painter, zones["picture"], row["sys_id"], tones)
        self._box(painter, option, zones["tick"], row["sys_id"], backed=True)
        name = bold(self.view.font())
        name.setUnderline(hovered in OPENS)
        written(painter, zones["name"], row["shelfmark"], name, tones.primary_text, rtl, reads_rtl=False)
        written(painter, zones["facts"], row["library"], self.view.font(), tones.muted_text, rtl, reads_rtl=False)
        self._buttons(painter, zones, row, tones, hovered)
        said, font, where = what_it_is(row), self.view.font(), zones["about"]
        step = QFontMetrics(font).height()
        for n, text in enumerate(shelf.tile_title_lines(said, font, where.width())):
            written(painter, QRect(where.left(), where.top() + n * step, where.width(), step), text, font,
                        tones.muted_text, rtl, reads_rtl=_reads_rtl(said, rtl))
        self._ring(painter, index, card.toRect(), tones)
        painter.restore()


class Boxes(QStyledItemDelegate):
    """The boxes of a table or a tree: an unticked one shows on a dark theme too."""

    def initStyleOption(self, option, index):  # noqa: N802 - Qt API
        super().initStyleOption(option, index)


class Titled(Boxes):
    """``Boxes`` with quiet words (``TITLE``) after a line's own, shortened to the room there is."""

    TITLE = Qt.ItemDataRole.UserRole + 1

    def paint(self, painter, option, index):
        super().paint(painter, option, index)
        title = index.data(self.TITLE)
        if not title:
            return
        line = QStyleOptionViewItem(option)
        self.initStyleOption(line, index)
        room = option.widget.style().subElementRect(QStyle.SubElement.SE_ItemViewItemText, line, option.widget)
        taken, rtl = QFontMetrics(line.font).horizontalAdvance(line.text) + 16, option.direction == Qt.LayoutDirection.RightToLeft
        room = room.adjusted(0, 0, -taken, 0) if rtl else room.adjusted(taken, 0, 0, 0)
        painter.save()
        written(painter, room, title, line.font, theme.shades(theme.is_dark(option.palette)).muted_text, rtl, _reads_rtl(title, rtl))
        painter.restore()


def mirrored(zones: dict, rect: QRect) -> dict:
    """The parts of *rect* the other way round, for a window that reads from the right."""
    return {name: QRect(rect.left() + rect.right() - z.right(), z.top(), z.width(), z.height()) for name, z in zones.items()}


def _reads_rtl(text: str, rtl: bool) -> bool:
    return shelf._direction_of(text) == Qt.LayoutDirection.RightToLeft if text else rtl


# -- the view -----------------------------------------------------------------------------------

class View(QListView):
    """The rows, drawn by *delegate*. ``acted(what, row)``: ``open``, ``tick`` or a button's name;
    ``menu_asked(row, where on the screen)``; ``came_to(row, pressed)``: a press, or a
    key, made it the current one."""

    acted = pyqtSignal(str, object)
    came_to = pyqtSignal(object, bool)
    menu_asked = pyqtSignal(object, QPoint)
    #: Whether one press of a picture or a shelfmark opens it: else it takes two.
    ONE_PRESS = False

    def __init__(self, rows: Rows, chosen: Chosen, pictures: Pictures, starred: Callable, delegate, parent=None):
        super().__init__(parent)
        self.chosen, self.pictures, self.starred = chosen, pictures, starred
        self.size_key = "m"
        self._on, self._twice = (QModelIndex(), ""), False
        self.setModel(rows)
        self.setItemDelegate(delegate(self))
        self.setUniformItemSizes(True)
        self.setResizeMode(QListView.ResizeMode.Adjust)
        self.setVerticalScrollMode(QAbstractItemView.ScrollMode.ScrollPerPixel)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setSelectionMode(QAbstractItemView.SelectionMode.NoSelection)
        self.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.setMouseTracking(True)
        self._sight = QTimer(self)
        self._sight.setSingleShot(True)
        self._sight.setInterval(shelf.THUMBS_DELAY_MS)
        self._sight.timeout.connect(self.fetch_in_sight)
        self._again = QTimer(self)                 # a picture that did not come is asked for once more
        self._again.setSingleShot(True)
        self._again.timeout.connect(self.fetch_in_sight)
        pictures.came.connect(self._came)
        chosen.changed.connect(self.viewport().update)
        for bar in (self.verticalScrollBar(), self.horizontalScrollBar()):
            bar.valueChanged.connect(lambda _v: self._sight.start())
        rows.modelReset.connect(self._reset)

    # -- the pictures in sight

    def fetch_in_sight(self) -> None:
        """Ask for the pictures of the manuscripts in sight, and of a few past them."""
        if self.isVisible():
            sight = self.viewport().rect().adjusted(-100, -100, 100, 100)
            rows = (self.model().index(i, 0) for i in range(self.model().rowCount()))
            self.pictures.want([i.data(ROW)["sys_id"] for i in rows if self.visualRect(i).intersects(sight)])

    def _came(self, sys_id: str) -> None:
        self.model().changed(sys_id)
        if shelf.cached_thumbnail(sys_id) is None and not self.pictures.has_none(sys_id):
            self._again.start(int(shelf.THUMB_RETRY_S * 1000) + 50)

    def _reset(self) -> None:
        self._on = (QModelIndex(), "")
        self.scrollToTop()
        self._sight.start()

    def showEvent(self, event):  # noqa: N802 - Qt API
        super().showEvent(event)
        self._sight.start()

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        if event.oldSize().width() != event.size().width():
            self.scheduleDelayedItemsLayout()             # a card's width follows the room
        self._sight.start()

    # -- the pointer

    def zone_at(self, point) -> tuple:
        """``(index, part)`` under *point*: a button or a box before what it is on."""
        index = self.indexAt(point)
        if index.isValid():
            zones = self.itemDelegate().zones(self.visualRect(index), index.data(ROW), self.isRightToLeft())
            for name in ("tick", *BUTTONS, *OPENS):
                margin = 5 if name == "tick" else 0          # a box is small: a little room round it
                if name in zones and zones[name].adjusted(-margin, -margin, margin, margin).contains(point):
                    return index, name
        return index, ""

    def _acts(self, part: str) -> bool:
        """Whether one press of *part* does something."""
        return bool(part) and (self.ONE_PRESS or part not in OPENS)

    def hovered(self, index) -> str:
        return self._on[1] if self._on[0] == index else ""

    def _point(self, on: tuple) -> None:
        on = (on[0], on[1] if self._acts(on[1]) else "")
        if on != self._on:
            before, self._on = self._on[0], on
            self.viewport().setCursor(Qt.CursorShape.PointingHandCursor if on[1] else Qt.CursorShape.ArrowCursor)
            for index in (before, on[0]):
                if index.isValid():
                    self.update(index)

    def mouseMoveEvent(self, event):  # noqa: N802 - Qt API
        super().mouseMoveEvent(event)
        self._point(self.zone_at(event.position().toPoint()))

    def leaveEvent(self, event):  # noqa: N802 - Qt API
        super().leaveEvent(event)
        self._point((QModelIndex(), ""))

    def mousePressEvent(self, event):  # noqa: N802 - Qt API
        self._pressed = self.zone_at(event.position().toPoint()) if event.button() == Qt.MouseButton.LeftButton else None
        self._twice = False
        super().mousePressEvent(event)
        index = self.indexAt(event.position().toPoint())
        if index.isValid():
            self.came_to.emit(index.data(ROW), True)

    def mouseReleaseEvent(self, event):  # noqa: N802 - Qt API
        super().mouseReleaseEvent(event)
        at, pressed = self.zone_at(event.position().toPoint()), getattr(self, "_pressed", None)
        self._pressed = None
        if event.button() == Qt.MouseButton.LeftButton and at == pressed and self._acts(at[1]) and not self._twice:
            self.act(*at)

    def mouseDoubleClickEvent(self, event):  # noqa: N802 - Qt API
        """Opens the manuscript. On the box it is two presses; on a part whose first press did
        something already, no more."""
        index, part = self.zone_at(event.position().toPoint())
        self._twice, self._pressed = part != "tick", (index, part)
        if index.isValid() and not self._acts(part) and event.button() == Qt.MouseButton.LeftButton:
            self.act(index, "name")

    def contextMenuEvent(self, event):  # noqa: N802 - Qt API
        by_key = event.reason() == QContextMenuEvent.Reason.Keyboard
        index = self.currentIndex() if by_key else self.indexAt(event.pos())
        if index.isValid():
            self.setCurrentIndex(index)
            self.menu_asked.emit(index.data(ROW), self.viewport().mapToGlobal(
                self.visualRect(index).center() if by_key else event.pos()))

    def viewportEvent(self, event):  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.ToolTip:
            index, part = self.zone_at(event.pos())
            QToolTip.showText(event.globalPos(), self.tip(index, part), self.viewport())
            return True
        return super().viewportEvent(event)

    def tip(self, index, part: str) -> str:
        """A button by its name; the words of a manuscript whole, where they may have been shortened."""
        if part == "tick" or not index.isValid():
            return ""
        if part in COUNTED:
            return count_tip(part, index.data(ROW))
        if part in BUTTONS:
            return tr(BUTTONS[part][1])
        said, credit = [html.escape(what_it_is(index.data(ROW)))], index.data(ROW)["credit"]
        if part == "text" and credit:
            said = [html.escape(credit.in_words(tr, on_screen=True))]
        if part in OPENS and not self.ONE_PRESS:
            said.append(f"<i>{html.escape(tr('Double-click or Enter to open, Space to select'))}</i>")
        return "".join(f"<div>{one}</div>" for one in said if one)      # rich text wraps

    def act(self, index, part: str) -> None:
        self.setCurrentIndex(index)
        self.acted.emit("open" if part in ("view", *OPENS) else part, index.data(ROW))

    # -- the keyboard

    def keyPressEvent(self, event):  # noqa: N802 - Qt API
        index = self.currentIndex()
        if index.isValid() and event.key() == Qt.Key.Key_Space:
            self.act(index, "tick")
        elif index.isValid() and event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
            self.act(index, "name")
        else:
            super().keyPressEvent(event)
            if self.currentIndex() != index and self.currentIndex().isValid():
                self.came_to.emit(self.currentIndex().data(ROW), False)

    def focusInEvent(self, event):  # noqa: N802 - Qt API
        super().focusInEvent(event)
        by_key = event.reason() not in (Qt.FocusReason.MouseFocusReason, Qt.FocusReason.PopupFocusReason,
                                        Qt.FocusReason.ActiveWindowFocusReason)
        if by_key and not self.currentIndex().isValid() and self.model().rowCount():        # a press chooses its own
            self.selectionModel().setCurrentIndex(self.model().index(0, 0), QItemSelectionModel.SelectionFlag.NoUpdate)


# -- the three views ----------------------------------------------------------------------------

def _laid_out(widget: QWidget) -> None:
    """*widget* has the height that what is in it needs now: a button's new words reach the layouts
    around its own only with a later event."""
    for child in widget.findChildren(QWidget, options=Qt.FindChildOption.FindDirectChildrenOnly):
        if not child.isWindow():
            _laid_out(child)
    if widget.layout() is not None:
        widget.layout().activate()


class ManuscriptList(QWidget):
    """The page's manuscripts. *table*: the table view, its shelfmarks' column *shelf_column* with the
    boxes. ``turned``: the view or the pictures' size changed; ``filled``: a page came; ``reading``: the
    whole list is read to be ticked, or has been; ``moved``: ``current``, the manuscript the user came to
    (its sys_id, "" for none), is another."""

    turned = pyqtSignal()
    filled = pyqtSignal()
    reading = pyqtSignal()
    moved = pyqtSignal()

    def __init__(self, window, table, shelf_column: int):
        super().__init__(window)
        self.main, self.table, self._shelf_column = window, table, shelf_column
        self.lang = "he" if genizah_core.CURRENT_LANG == "he" else "en"
        self.rows, self.chosen = Rows(self), Chosen(self)
        self.pictures = Pictures(lambda: getattr(window, "meta_mgr", None), self)
        self._details, self._gen = shelf._Loads(self._described, self), 0
        self._whole, self._askers, self._read, self._reads = shelf._Loads(self._whole_came, self), {}, "", 0
        self._ids: dict = {}                           # the sys_ids of each list read whole, by its filters
        self.current, self.bar = "", None
        self._later = QTimer(self)                     # the bar comes once it is no double click
        self._later.setSingleShot(True)
        self._later.timeout.connect(self._moved_whole)
        self.lines, self.cards = (View(self.rows, self.chosen, self.pictures, self.starred, how, self)
                                  for how in (Lines, Cards))
        self.cards.setViewMode(QListView.ViewMode.IconMode)
        self.cards.setMovement(QListView.Movement.Static)
        self.cards.setResizeMode(QListView.ResizeMode.Adjust)
        self.stack = QStackedWidget()
        self._views = {"list": self.lines, "gallery": self.cards, "table": table}
        for key, _icon, name in VIEWS:
            self.stack.addWidget(self._views[key])
            self._views[key].setAccessibleName(f"{tr('Browse by Identification')}: {tr(name)}")
        for view in (self.lines, self.cards):
            view.acted.connect(self.act)
            view.menu_asked.connect(self.show_menu)
            view.came_to.connect(lambda row, pressed: self.come_to(row["sys_id"], pressed))
        table.cellPressed.connect(lambda at, _column: self._table_came(at, True))
        self.table_buttons: dict = {}                  # sys_id -> its buttons of COUNTED in the table
        table.setVerticalScrollMode(QAbstractItemView.ScrollMode.ScrollPerPixel)      # hold_still
        table.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        table.customContextMenuRequested.connect(self._table_menu)
        self._ticking = False
        table.itemChanged.connect(self._table_ticked)
        self.chosen.changed.connect(self._tick_table)
        table.installEventFilter(self)                 # the lists' text size (A+ and A-) is the table's
        column = QVBoxLayout(self)
        column.setContentsMargins(0, 0, 0, 0)
        column.addWidget(self.stack)
        self.view, self.size_key = read_choice((genizah_core.load_app_config() or {}).get(STORAGE_KEY))
        self._show_choice()

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if watched is self.table and event.type() == QEvent.Type.FontChange:
            for view in (self.lines, self.cards):
                view.setFont(self.table.font())
                view.scheduleDelayedItemsLayout()
        elif watched is self.table and event.type() == QEvent.Type.KeyPress and event.key() in _MOVES:
            QTimer.singleShot(0, self._table_moved)    # when it has
        return super().eventFilter(watched, event)

    # -- the view

    def shown(self) -> QWidget:
        """The view in sight."""
        return self._views[self.view]

    def choose_view(self, view: str) -> None:
        self._keep(view, self.size_key)

    def step_size(self, by: int) -> None:
        at = SIZES.index(self.size_key) + by
        if 0 <= at < len(SIZES):
            self._keep(self.view, SIZES[at])

    def _keep(self, view: str, size: str) -> None:
        if (view, size) != (self.view, self.size_key):
            self.view, self.size_key = view, size
            genizah_core.save_app_config({STORAGE_KEY: choice_value(view, size)})
            self._show_choice()

    def _show_choice(self) -> None:
        self.cards.size_key = self.size_key
        self.pictures.width = shelf.FETCH_WIDTHS[self.size_key] if self.view == "gallery" else shelf.THUMB_WIDTH
        self.cards.scheduleDelayedItemsLayout()
        self.stack.setCurrentWidget(self.shown())
        if self.view != "table":
            self.shown()._sight.start()
        if self.current:
            self.bring_into_view(self.current)
        self.turned.emit()

    # -- the page

    def show_page(self, listed: list, came: bool = True, read: bool = True) -> None:
        """The manuscripts of ``get_browse_results``. One that is ticked keeps the row it was ticked as, and
        has here this list's: the works and dates are those of the records its filters found.
        *came*: they are the answer (or its failure), not the emptied page that waits for one. *read*:
        find out what each is; not for a list that is not in sight."""
        meta = getattr(self.main, "meta_mgr", None)
        rows = [read_row(r, meta, self.lang) for r in listed]
        for row in rows:
            ticked = self.chosen.rows.get(row["sys_id"])
            if ticked is not None:
                row.update({name: ticked[name] for name in DESCRIBED})
        self.rows.put(rows)
        self.leave()
        self._gen += 1
        unread = [row["sys_id"] for row in self.rows.rows if not row["read"]]
        if read and unread and meta is not None:
            details = reader(self.main, self.lang)
            self._details.request(self._gen, lambda: details(unread))
        if came:
            self.filled.emit()

    def _described(self, gen: int, found) -> None:
        if gen == self._gen and isinstance(found, dict):
            describe([*self.rows.rows, *(self.chosen.rows[sid] for sid in found if sid in self.chosen)], found, self.lang)
            self.rows.changed()
            self.say_counts()

    def say_counts(self) -> None:
        """The table's buttons of ``COUNTED``: on where there is something to open."""
        for row in self.rows.rows:
            for name, button in self.table_buttons.get(row["sys_id"], {}).items():
                button.setEnabled(row[name] > 0)
                button.setToolTip(count_tip(name, row) if row[name] else tr(BUTTONS[name][1]))

    def hold_still(self, change: Callable) -> None:
        """Make *change* over the list, and scroll by as much as it moved: what is under the pointer
        stays there."""
        view = self.shown()
        port, bar = view.viewport(), view.verticalScrollBar()
        before = port.mapToGlobal(QPoint()).y()
        change()
        if self.isVisible():
            self.parentWidget().layout().activate()
            if self.bar is not None:                   # shown for the first time, it has its own height only now
                _laid_out(self.bar)
                self.parentWidget().layout().activate()
            bar.setValue(bar.value() + port.mapToGlobal(QPoint()).y() - before)

    # -- the one the user came to

    def come_to(self, sys_id: str, pressed: bool = False) -> None:
        """The manuscript is the current one. Over the list is then what can be done with it: at once, or
        where that would cover the one *pressed* or move it under the pointer, when a second press can no
        longer be a double click's."""
        if sys_id != self.current:
            self.current = sys_id
            if not pressed:
                self._moved_whole()
            elif self._would_move():
                self._later.start(QApplication.doubleClickInterval())
            else:
                self._later.stop()
                self.moved.emit()

    def _moved_whole(self) -> None:
        """``moved``, and the whole of the current one in sight."""
        self._later.stop()
        self.moved.emit()
        view = self.shown()
        if view.currentIndex().isValid():
            view.scrollTo(view.currentIndex())

    def leave(self) -> None:
        """No manuscript is the current one."""
        self._later.stop()
        for view in (self.lines, self.cards):
            view.setCurrentIndex(QModelIndex())
        self.table.setCurrentCell(-1, -1)
        self.table.clearSelection()
        if self.current:
            self.current = ""
            self.moved.emit()

    def at_hand(self) -> Chosen:
        """What is done over the list is done with these: the ones ticked, or else the current one."""
        index = self.rows.index_of(self.current)
        if len(self.chosen) or not index.isValid():
            return self.chosen
        one = Chosen()
        one.tick([index.data(ROW)], True, self.named())
        return one

    def clear(self) -> None:
        """Nothing is ticked, and no manuscript is the current one; a list being read to be ticked is not."""
        self._read = ""
        self.reading.emit()
        self.leave()
        self.chosen.clear()

    def _table_moved(self) -> None:
        self._table_came(self.table.currentRow())

    def _table_came(self, at: int, pressed: bool = False) -> None:
        item = self.table.item(at, self._shelf_column)
        if item is not None:
            self.come_to(item.data(ROW), pressed)

    def _would_move(self) -> bool:
        """Whether the bar, not there yet, would come over the current one, or push it down: a list too
        short to be scrolled cannot be held still (``hold_still``)."""
        if self.bar is None or not self.bar.isHidden():
            return False
        view, tall = self.shown(), max(self.bar.sizeHint().height(), self.bar.heightForWidth(self.width()))
        return (view.verticalScrollBar().maximum() == 0
                or view.visualRect(view.currentIndex()).top() < tall + self.parentWidget().layout().spacing())

    def bring_into_view(self, sys_id: str) -> None:
        """The manuscript the window showed last, in sight and current when the window closes."""
        index = self.rows.index_of(sys_id)
        if not index.isValid():
            return
        if self.view == "table":
            for i in range(self.table.rowCount()):
                if self.table.item(i, self._shelf_column).data(ROW) == sys_id:
                    self.table.setCurrentCell(i, self._shelf_column)
        else:
            self.shown().setCurrentIndex(index)
            self.shown().scrollTo(index)
        self.come_to(sys_id)

    # -- what is pressed, and the ticks

    def starred(self, sys_id: str) -> bool:
        return self.main._is_item_in_non_recent_list(sys_id)

    def act(self, what: str, row: dict) -> None:
        """*what* is done with a manuscript: ``open``, ``tick`` or a button's name."""
        from desktop import catalog_chosen as does
        if what == "tick":
            self.tick([row], row["sys_id"] not in self.chosen)
        elif what == "star":
            does.to_list(self, [row])
        else:
            {"browse": does.browse, "catalog": does.show_catalog, "bib": does.show_bibliography}.get(
                what, lambda one, of: does.open_page(one, of["sys_id"]))(self, row)

    def show_menu(self, row: dict, where: QPoint) -> None:
        from desktop.catalog_chosen import menu_of
        menu = menu_of(self, row)
        menu.exec(where)
        menu.deleteLater()

    def _table_menu(self, where: QPoint) -> None:
        item = self.table.item(self.table.rowAt(where.y()), self._shelf_column)
        index = self.rows.index_of(item.data(ROW)) if item is not None else QModelIndex()
        if index.isValid():
            self.show_menu(index.data(ROW), self.table.viewport().mapToGlobal(where))

    def ticked_here(self) -> int:
        """How many of the page's manuscripts are ticked."""
        return sum(row["sys_id"] in self.chosen for row in self.rows.rows)

    def named(self) -> tuple:
        """What the list is of, whole and in a few words."""
        from desktop.catalog_browse import label_of, title_of
        return title_of(self.main), label_of(self.main)

    def tick(self, rows: Iterable[dict], on: bool) -> None:
        self.chosen.tick(rows, on, self.named())

    def tick_page(self) -> None:
        """Every manuscript of the page, or none of them where all are ticked."""
        self.tick(self.rows.rows, self.ticked_here() < len(self.rows.rows))

    # -- the whole list

    def _key(self) -> str:
        from desktop.catalog_browse import filters_of
        return repr(filters_of(self.main))

    def _of_the_list(self) -> list:
        """The sys_ids of the list, on all its pages; empty where they have not been read."""
        if self.main._catalog_total <= len(self.rows.rows):
            return [row["sys_id"] for row in self.rows.rows]
        return self._ids.get(self._key(), [])

    def all_ticked(self) -> bool:
        ids = self._of_the_list() if len(self.chosen) >= self.main._catalog_total else ()
        return bool(ids) and all(sid in self.chosen for sid in ids)

    def reads_whole(self) -> bool:
        """The list is being read, to be ticked."""
        return bool(self._read) and self._read == self._key()

    def tick_all(self) -> None:
        """Every manuscript of the list, on all its pages, or none of them where all are ticked."""
        if self.all_ticked():
            ids = set(self._of_the_list())
            self._tick_from_over_it([row for sid, row in self.chosen.rows.items() if sid in ids], False)
        elif self.main._catalog_total <= len(self.rows.rows):
            self._tick_from_over_it(self.rows.rows, True)
        elif not self.reads_whole():
            key, meta, lang = self._key(), getattr(self.main, "meta_mgr", None), self.lang
            asker = self.main._catalog_asker(offset=0, limit=TICK_MOST, refresh_authors=False, refresh_works=False)
            self._read, self._reads = key, self._reads + 1
            self._askers[self._reads] = asker                    # made in this thread, and let go in it
            self._whole.request(self._reads, lambda: (key, [read_row(r, meta, lang) for r in asker.read()["data"]["results"]]))
            self.reading.emit()

    def _whole_came(self, gen: int, found) -> None:
        for asked in [one for one in self._askers if one <= gen]:
            self._askers.pop(asked).deleteLater()
        if self._askers:                                         # another list is waited for since
            return
        wanted, self._read = self._read, ""
        if not wanted:                                           # cleared since
            return
        if isinstance(found, Exception):
            tell(self.main, tr("The catalog could not be listed. Try again in a moment."))
        elif found[0] == self._key():                            # else another list is shown by now
            self._ids[found[0]] = [row["sys_id"] for row in found[1]]
            here = {row["sys_id"]: row for row in self.rows.rows}
            self._tick_from_over_it([here.get(row["sys_id"], row) for row in found[1]], True)
        self.reading.emit()

    def _tick_from_over_it(self, rows: list, on: bool) -> None:
        """From the box over the list: the pointer is not on a manuscript that has to stay under it."""
        bar = self.shown().verticalScrollBar()
        at = bar.value()
        self.tick(rows, on)
        bar.setValue(at)

    def table_box(self, item, sys_id: str) -> None:
        """The box beside a shelfmark in the table."""
        item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
        item.setCheckState(Qt.CheckState.Checked if sys_id in self.chosen else Qt.CheckState.Unchecked)

    def _table_ticked(self, item) -> None:
        if self._ticking or item.column() != self._shelf_column:
            return
        index, on = self.rows.index_of(item.data(ROW)), item.checkState() == Qt.CheckState.Checked
        if index.isValid() and on != (item.data(ROW) in self.chosen):
            self.tick([index.data(ROW)], on)

    def _tick_table(self) -> None:
        self._ticking = True
        try:
            for i in range(self.table.rowCount()):
                item = self.table.item(i, self._shelf_column)
                if item is not None:
                    self.table_box(item, item.data(ROW))
        finally:
            self._ticking = False
