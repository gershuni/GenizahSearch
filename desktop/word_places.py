# -*- coding: utf-8 -*-
"""A word of the text shows its place on the image, and a place its word.

The desktop's side of ``shared/word_positions_service.py``; the website's is
``web/components/word_positions.py`` with ``web/static/js/word_positions.js``, and both follow the
same rules (``shared/word_positions.py``). ``WordPlaces`` watches a text pane and the image views
beside it, which it did not make, and changes none: the word is an extra selection, the place an item
laid on the image's own, which turns and zooms with it (``desktop/word_place_mark.py``). In Browse the
pane has one text and one image (``show``); on the Reading Desk and in All pages it has several of each
(``show_texts``, desktop/word_places_views.py).

Fail closed: the pane must have the lines of the text the places are for, and the image on screen
must be the page's, from a provider with places, in the proportions they were made for.
"""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from difflib import SequenceMatcher
from typing import Any, Callable, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, QPointF, QRectF, Qt, pyqtSignal
from PyQt6.QtGui import QColor, QImage, QPainter, QPixmap, QTextCharFormat, QTextCursor
from PyQt6.QtWidgets import QApplication, QScrollArea, QTextEdit

import genizah_core  # its load/save, looked up when called (tests patch them there)
from desktop.browse_bars import beside_line_numbers
from desktop.word_place_mark import ENLARGE_CORNER, ENLARGE_NO, Options, Shown, look
from genizah_core import tr
from shared.library_images import page_index
from shared.word_positions import WORD, Row, aspect_agrees, line_columns, marks_at, next_mark, standing, turned_round
from shared.word_positions_service import (FGP, Overlay, file_is_here, get_word_positions_service, kraken_credit,
                                           on_when_unset, word_positions_enabled)

logger = logging.getLogger("genizah." + __name__)

SETTING = "word_places"
_OURS = QTextCharFormat.Property.UserProperty + 77      # tells our selection from the find box's
_WORD_GROUND, _WORD_INK = "#ffd84d", "#111827"        # as on the website
_MOVES = {Qt.Key.Key_Left: "next", Qt.Key.Key_Right: "previous", Qt.Key.Key_Up: "up",
          Qt.Key.Key_Down: "down", Qt.Key.Key_Home: "first", Qt.Key.Key_End: "last"}
_EVENTS = {QEvent.Type.MouseMove, QEvent.Type.MouseButtonPress, QEvent.Type.MouseButtonRelease, QEvent.Type.Leave,
           QEvent.Type.FocusIn, QEvent.Type.FocusOut, QEvent.Type.KeyPress}
_BY_KEYBOARD = (Qt.FocusReason.TabFocusReason, Qt.FocusReason.BacktabFocusReason,
                Qt.FocusReason.ShortcutFocusReason)


def _units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def document_lines(document: Any) -> list[tuple[int, str]]:
    """(position in Qt's units, text) of every line of a text pane: a ``<br>`` ends a line inside
    a block."""
    lines, block = [], document.begin()
    while block.isValid():
        at = block.position()
        for part in block.text().split("\u2028"):
            lines.append((at, part))
            at += _units(part) + 1
        block = block.next()
    return lines


def shown_columns(raw: str, shown: str) -> Optional[list[int]]:
    """Where each character of a line of the text stands in the pane's line, in Qt's units (one more
    than its characters: the end); None when the pane shows another line. Rich text drops the spaces
    at a line's ends and all but one in a row."""
    at, unit, columns = 0, 0, []
    for c in raw:
        columns.append(unit)
        if at < len(shown) and (shown[at] == c or (c.isspace() and shown[at] == " ")):
            unit += _units(c)
            at += 1
        elif not c.isspace():
            return None
    columns.append(unit)
    return columns if at == len(shown) else None


def shown_provider(viewer: Any, sys_id: str, p_num: int) -> Optional[str]:
    """Whose image of this page is on screen; None when it is another page's, or cannot be told."""
    try:
        entry = viewer.active_list[viewer.current_idx]
    except (AttributeError, IndexError, TypeError):
        return None
    meta = getattr(viewer, "_current_meta", None) or {}
    if str(meta.get("sys_id") or "") != str(sys_id) or entry.get("is_nli_fallback"):
        return None
    provider, katz = viewer.external_provider or None, viewer.katz_place
    if provider == "katz" or (katz and str(katz[0]) == str(sys_id)):
        # Its image is chosen by id, and NLI's list goes with the scans.
        if not katz or (str(katz[0]), *katz[1:]) != (str(sys_id), p_num, viewer.current_idx):
            return None
        return "nli" if viewer._showing_nli_image() else provider
    whose = "nli" if viewer._showing_nli_image() else provider
    return whose if page_index(sys_id, p_num, viewer.active_list, whose) == viewer.current_idx else None


def credit(overlay: Overlay) -> str:
    return tr("Word places: Friedberg Genizah Project") if overlay.origin == FGP \
        else kraken_credit(tr, "Word places: {who}")


# ---- the texts of a pane ----

#: A part of an edition is on a page when this share of its words has a place there, or on the page
#: its own edition puts it on at any share that ``marks_for`` accepts. Measured on PGP editions: of 1,251
#: parts accepted on a page, 67 were on another page than their number says; under this share they were
#: mostly formulas both sides have, over it mostly wrong numbers. Over the second share no other page is asked.
_SHARE, _PLAIN = 0.4, 0.6
#: The most pages a part is asked on, the nearest to its own place in the edition first.
_MOST_PAGES = 60


@dataclass(eq=False)
class Placed:
    """A text, or a part of one, on its page."""
    page: tuple                                 # (sys_id, volume, page)
    text: str
    overlays: dict[str, Overlay]
    lines: Sequence[Optional[int]]              # which line of the whole text each of its lines is
    rows: list[Row] = field(default_factory=list)
    drawn: Any = None                           # the drawing of the pane and the image ``rows`` are for
    had: bool = False                           # it has shown its places


@dataclass(eq=False)
class PaneText:
    """One of the texts a pane shows, and the pages it may be of. With one page and no *parts* it is
    that page's. Else its parts, each with the page its edition puts it on (or None), are looked for on
    all of them: the words themselves say which page they are on."""
    text: str
    pages: Sequence[tuple]
    parts: Sequence[tuple[str, Optional[tuple]]] = ()
    placed: Sequence[Placed] = ()
    asked: bool = False


def _plain(text: str) -> list[str]:
    """The lines of a text, as rich text shows them."""
    return [" ".join(line.split()) for line in text.split("\n")]


def run_of(lines: Sequence[str], shown: Sequence[str], start: int = 0) -> Optional[int]:
    """Where *lines* stand in *shown* one after another, from *start* on."""
    return next((k for k in range(start, len(shown) - len(lines) + 1)
                 if shown[k] == lines[0] and shown[k:k + len(lines)] == lines), None)


def lines_in(part: str, whole: str) -> list[Optional[int]]:
    """Which line of *whole* each line of *part* is; None for one that is not there."""
    lines, found = _plain(part), {}
    for a, b, size in SequenceMatcher(None, lines, _plain(whole), autojunk=False).get_matching_blocks():
        found.update((a + k, b + k) for k in range(size))
    return [found.get(k) for k in range(len(lines))]


def _share(part: str, overlays: Sequence[Overlay]) -> float:
    if any(o.origin == FGP for o in overlays):      # an edition's own places: the page is its page
        return 1.0
    words = sum(len(w) > 1 for w in part.split())
    placed = max((len({m.start for m in o.marks if m.level == WORD}) for o in overlays), default=0)
    return placed / words if words else 0.0


def find_places(service: Any, text: PaneText, wanted: Callable[[], bool] = lambda: True) -> list[Placed]:
    """The places of *text*'s words, page by page. *wanted* says whether anyone still waits for them."""
    if not text.parts:
        page = text.pages[0]
        overlays = service.overlays(page[0], page[1], int(page[2]), text.text) if page[0] and page[2] else []
        lines = range(text.text.count("\n") + 1)
        return [Placed(page, text.text, {o.provider: o for o in overlays}, lines)] if overlays else []
    found = []
    for number, (part, own) in enumerate(text.parts):
        near = text.pages.index(own) if own in text.pages else number
        best, most = None, 0.0
        order = sorted(enumerate(text.pages), key=lambda one: abs(one[0] - near))
        for _k, page in order[:_MOST_PAGES]:
            if not wanted():
                return []
            overlays = service.overlays(page[0], page[1], int(page[2]), part)
            share = _share(part, overlays)
            if share > most and (share >= _SHARE or page == own):
                best, most = (page, overlays), share
            if share >= _PLAIN:
                break
        if best is not None:
            found.append(Placed(best[0], part, {o.provider: o for o in best[1]}, lines_in(part, text.text)))
    return found


class WordPlaces(QObject):
    """The places of one text pane and of the image views beside it: *viewer*'s, whose page *page*
    gives as (sys_id, volume, page), or those ``show_texts`` is told of."""

    _found = pyqtSignal(object, object)

    def __init__(self, edit: QTextEdit, viewer: Any, page: Callable[[], tuple], parent: Optional[QObject] = None):
        super().__init__(parent or edit)
        self._edit, self._viewer, self._page = edit, viewer, page
        self._view = viewer.scroll_area
        self._views: list[Any] = []        # the image views whose pointer is followed
        self._asked = 0                    # counts what the pane has shown
        self._texts: Sequence[PaneText] = ()
        self._alone = True                 # the pane has the one text and nothing else
        self._image: Callable[[tuple], Optional[tuple]] = self._viewers_image
        self._still: Callable[[Callable[[], None]], None] = lambda move: move()
        self._followed: Any = None
        self._drawn = 0                    # counts the drawings of the pane
        self._read: Optional[tuple] = None
        self._rows: list[Row] = []         # the places of all the texts, in the pane's order
        self._on: list[Any] = []           # the view each is on
        self._lines: list[int] = []        # where each line of the pane starts
        self._active: list[int] = []
        self._held: Optional[tuple[int, int]] = None      # ``hold``'s word
        self._turned: dict[int, bool] = {}                # the views whose image is upside down in its file
        self._cursor, self._keys = -1, False
        self._pressed: Any = None
        self._shown = Shown()
        self.options = Options(self, bool((genizah_core.load_app_config() or {}).get(SETTING, True)), self._switched,
                               self._look_changed)
        self.button = self.options.button
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="word-places")
        self._found.connect(self._take)
        for widget in (edit, edit.viewport()):
            widget.installEventFilter(self)
        edit.viewport().setMouseTracking(True)
        self._watch(self._view)
        self._view.image_changed.connect(self._look)
        edit.textChanged.connect(self._redrawn)      # the pane drawn by something else: no places

    # ---- the texts and the images on screen ----

    def show(self, text: str) -> None:
        """The pane shows *text* now, and nothing else: it is the page's that *page* gives."""
        self._begin([PaneText(text, [self._page()])] if text else [], self._viewers_image, alone=True)
        for one in self._texts:
            self._ask(one)

    def show_texts(self, texts: Sequence[PaneText], image: Callable[[tuple], Optional[tuple]],
                   still: Callable[[Callable[[], None]], None], pane: Any) -> None:
        """The pane shows *texts* now, in this order, with other lines between them. *image*: a page's
        image view and whose image it has, (view, provider); (None, None) while its image is let go;
        None when it has none here. *still* moves something without the other side following it.
        ``pane.images_changed`` says when *image* answers something else.

        A text is looked up once a page it may be of has its image: a long manuscript has many."""
        if pane is not self._followed:
            self._followed = pane
            pane.images_changed.connect(self._look)
        self._begin(texts, image, still)

    def _begin(self, texts: Sequence[PaneText], image: Callable, still: Optional[Callable] = None,
               alone: bool = False) -> None:
        self._asked += 1
        # The pane is often drawn again with a text it had: what was found of it, or is being looked
        # for, holds.
        had = {(one.text, tuple(one.pages), tuple(one.parts)): one for one in self._texts}
        self._texts = [had.pop((one.text, tuple(one.pages), tuple(one.parts)), one) for one in texts]
        self._alone, self._image = alone, image
        self._still = still or (lambda move: move())
        self._read = None
        self._look()

    def _viewers_image(self, page: tuple) -> Optional[tuple]:
        sys_id, _volume, p_num = page
        if not p_num or self._page() != page:
            return None
        return self._view, shown_provider(self._viewer, sys_id, int(p_num))

    def _ask(self, text: PaneText) -> None:
        if text.asked or not word_positions_enabled() or not file_is_here():
            return
        text.asked = True

        def find() -> None:
            found: list[Placed] = []
            try:
                if text in self._texts:
                    found = find_places(get_word_positions_service(), text, lambda: text in self._texts)
            except Exception:
                logger.warning("word places failed for %s", text.pages[:1], exc_info=True)
            try:
                self._found.emit(text, found)
            except RuntimeError:        # the window closed meanwhile
                pass
        self._pool.submit(find)

    def stop(self) -> None:
        self._texts = []
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _take(self, text: PaneText, found: list[Placed]) -> None:
        if text in self._texts:
            text.placed = found
            self._look()

    def _gone(self) -> bool:
        return sip.isdeleted(self._edit) or sip.isdeleted(self._view)

    def _watch(self, view: Any) -> None:
        self._views = [v for v in self._views if not sip.isdeleted(v)]
        if view not in self._views:
            self._views.append(view)
            view.viewport().installEventFilter(self)
            view.viewport().setMouseTracking(True)
            view.tool_changed.connect(self._look_changed)

    def _redrawn(self) -> None:
        self._drawn, self._read = self._drawn + 1, None
        self._look()

    def _look(self) -> None:
        """Which places hold for the texts and the images now on screen."""
        if self._gone():
            return
        active, cursor = [self._rows[i] for i in self._active], self._rows[self._cursor] if self._cursor >= 0 else None
        held, self._held = self._held, None
        self._mark([])
        self._rows, self._on, self._lines, let_go, credits = [], [], [], False, []
        for text, at in zip(self._texts, self._places_of_texts()):
            for page in () if text.asked else text.pages:
                there = self._image(page)
                if there is not None and there[0] is not None and there[0]._pixmap:
                    self._ask(text)
                    break
            claimed: set[int] = set()
            for placed in text.placed if at is not None else ():
                there = self._image(placed.page)
                view, provider = there or (None, None)
                if view is None:
                    placed.had = placed.had and there is not None
                    let_go = let_go or placed.had
                    continue
                self._watch(view)
                overlay = placed.overlays.get(provider or "")
                self._place_rows(placed, overlay, view, at)
                rows = [row for row in placed.rows if row[0] not in claimed]
                if rows:
                    placed.had = True
                    self._rows += rows
                    self._on += [view] * len(rows)
                    credits += [credit(overlay)] if credit(overlay) not in credits else []
                claimed.update(row[0] for row in rows)
        if credits:
            self.button.setToolTip("\n".join([tr("Words on image"), *credits]))
        self.button.setVisible(bool(self._rows) or let_go)
        # An image that arrived beside another page changed nothing here: the same word stays marked.
        now = {id(row): i for i, row in enumerate(self._rows)}
        self._cursor = now.get(id(cursor), -1)
        self._held = held
        self._mark([now[id(row)] for row in active if id(row) in now])

    def _places_of_texts(self) -> list[Optional[int]]:
        """The pane's line each text begins at; None for one that is not in it, and while no text has
        places to lay."""
        if not any(text.placed for text in self._texts):
            return [None] * len(self._texts)
        if self._read is None:
            shown = document_lines(self._edit.document())
            if self._alone:
                same = len(shown) == self._texts[0].text.count("\n") + 1
                self._read = shown, [0 if same else None]
            else:
                plain, places, at = _plain("\n".join(line for _at, line in shown)), [], 0
                for text in self._texts:
                    lines = _plain(text.text.rstrip())
                    places.append(run_of(lines, plain, at) if any(lines) else None)
                    at = at if places[-1] is None else places[-1] + len(lines)
                self._read = shown, places
        self._lines = [at for at, _ in self._read[0]]
        return self._read[1]

    def _place_rows(self, placed: Placed, overlay: Optional[Overlay], view: Any, at: int) -> None:
        """``placed.rows``: its words' places in the pane, which has its text from line *at* on."""
        pixmap = view._pixmap
        if overlay is None or not pixmap or pixmap.isNull() \
                or not aspect_agrees(overlay.aspect, pixmap.width(), pixmap.height()):
            placed.rows, placed.drawn = [], None
            return
        drawn = self._drawn, self._asked, id(view), pixmap.cacheKey(), overlay.provider
        if drawn == placed.drawn:
            return
        placed.rows, placed.drawn = [], drawn
        raw, shown = placed.text.split("\n"), self._read[0]
        columns = [None if line is None or at + line >= len(shown) else shown_columns(r, shown[at + line][1])
                   for r, line in zip(raw, placed.lines)]
        if self._alone and any(c is None for c in columns):
            return
        upright = self._upright(overlay, pixmap)
        self._turned[id(view)] = bool(upright.marks) and upright.marks != overlay.marks
        for row, start, end, mark in line_columns(placed.text, upright.marks):
            if columns[row] is not None and columns[row][end] > columns[row][start]:
                placed.rows.append((at + placed.lines[row], columns[row][start], columns[row][end], mark))

    def _upright(self, overlay: Overlay, pixmap: Any) -> Overlay:
        """The places as this image has them: a library's image may be upside down."""
        small = pixmap.scaledToWidth(400, Qt.TransformationMode.SmoothTransformation).toImage()
        small = small.convertToFormat(QImage.Format.Format_Grayscale8)
        width, height, step = small.width(), small.height(), small.bytesPerLine()
        raw = small.constBits().asstring(step * height)
        way = standing(overlay.marks, b"".join(raw[k * step:k * step + width] for k in range(height)), width, height)
        if way == 1:
            return overlay
        return replace(overlay, marks=turned_round(overlay.marks) if way else ())

    def _ready(self) -> bool:
        return bool(self._rows) and self.button.isChecked() and self._edit.isReadOnly()

    def _switched(self, on: bool) -> None:
        genizah_core.save_app_config({SETTING: on})
        self._mark([])

    def _look_changed(self) -> None:
        """Another way to show a word was chosen, or a tool took an image's pointer: the word marked now takes it."""
        self._mark(self._active, anew=True)

    # ---- marking ----

    def _mark(self, chosen: list[int], anew: bool = False) -> None:
        """With none to mark, the word held (``hold``). *anew*: it is to be drawn another way."""
        held = self._standing(*self._held) if self._held is not None and self._ready() else []
        chosen = [i for i in chosen or held if not sip.isdeleted(self._on[i])]
        if chosen == self._active and not (anew and chosen):
            return
        self._active = chosen
        self._shown.clear()
        ours, drawn, how = [], set(), look() if chosen else None
        if chosen and chosen == held:
            how = replace(how, enlarge=ENLARGE_CORNER)
        for i in chosen:
            row, start, end, mark = self._rows[i]
            choice = QTextEdit.ExtraSelection()
            choice.cursor = self._text_cursor(row, start, end)
            choice.format.setBackground(QColor(_WORD_GROUND))
            choice.format.setForeground(QColor(_WORD_INK))
            choice.format.setProperty(_OURS, True)
            ours.append(choice)
            if mark.polygon not in drawn:
                drawn.add(mark.polygon)
                # An enlarged word would cover what a tool measures there.
                here = how if self._on[i].tool is None else replace(how, enlarge=ENLARGE_NO)
                self._shown.add(self._on[i], mark, [r[3] for r in self._rows if r[0] == row], here,
                                self._across(i, *self._held) if chosen == held else None)
        others = [s for s in self._edit.extraSelections() if not s.format.hasProperty(_OURS)]
        self._edit.setExtraSelections(others + ours)

    def _text_cursor(self, row: int, start: int, end: int) -> QTextCursor:
        cursor = QTextCursor(self._edit.document())
        cursor.setPosition(self._lines[row] + start)
        cursor.setPosition(self._lines[row] + end, QTextCursor.MoveMode.KeepAnchor)
        return cursor

    def current(self) -> Optional[int]:
        """Where the word marked now begins in the pane, in Qt's units."""
        return self._lines[self._rows[self._active[0]][0]] + self._rows[self._active[0]][1] if self._active else None

    def point(self, start: int, end: int) -> None:
        """Mark the word at *start* to *end* of the pane, and show it on the image; the word before the space there."""
        if self._ready():
            self._mark(self._standing(start, end)[:1])
            self._bring_image()

    def hold(self, start: Optional[int], end: int = 0) -> None:
        """The word at *start* to *end* of the pane stays marked, enlarged in a corner of its image, whatever the
        pointer leaves; None: no more."""
        was, self._held = self._held, None if start is None else (start, end)
        if was != self._held:
            self._mark([] if self._held else self._active, anew=True)

    def _standing(self, start: int, end: int) -> list[int]:
        """The marks of the words at *start* to *end* of the pane; for a space, or a word that has no place, those of
        the words beside it."""
        at = sorted((self._lines[row] + a, self._lines[row] + b, i, row) for i, (row, a, b, _mark) in enumerate(self._rows))
        its = [i for a, b, i, _row in at if a < end and b > start]
        if its:
            return its
        line = sum(first <= start for first in self._lines) - 1
        return ([i for _a, b, i, row in at if row == line and b <= start][-1:]
                + [i for a, _b, i, row in at if row == line and a >= end][:1])

    def _across(self, i: int, start: int, end: int) -> Optional[float]:
        """How far across its line's place, from the left, the text at *start* to *end* stands by its letters' count:
        near enough to look there. None for a word that has a place of its own."""
        row, _a, _b, mark = self._rows[i]
        box, first = self._box([i]), self._lines[row]
        if mark.level == WORD or box.width() < 3 * box.height():
            return None
        before = min(1.0, ((start + end) / 2 - first) / self._length(row))
        return before if self._turned.get(id(self._on[i])) else 1 - before

    def _length(self, row: int) -> int:
        after = self._lines[row + 1] if row + 1 < len(self._lines) else self._edit.document().characterCount()
        return max(1, after - 1 - self._lines[row])

    def _box(self, chosen: list[int]) -> QRectF:
        """What is round the places of *chosen*, in the pixels of the image they are on."""
        size = self._on[chosen[0]]._pixmap.size()
        xs, ys = zip(*(point for i in chosen for point in self._rows[i][3].polygon))
        return QRectF(QPointF(min(xs) * size.width(), min(ys) * size.height()),
                      QPointF(max(xs) * size.width(), max(ys) * size.height()))

    def cut(self, start: int, end: int, high: float, most: float) -> Optional[QPixmap]:
        """The text at *start* to *end* of the pane cut from its image, turned as the image is, at most *most* by
        *high* pixels (``cut`` in word_positions.js); None while it has no place."""
        found = [i for i in self._standing(start, end) if not sip.isdeleted(self._on[i])]
        found = [i for i in found if self._on[i] is self._on[found[0]]]
        if not found:
            return None
        view, box, across = self._on[found[0]], self._box(found), self._across(found[0], start, end)
        middle, wide, tall = box.center(), box.width(), box.height()
        row, a, b, _mark = self._rows[found[0]]
        if self._lines[row] + a >= end or self._lines[row] + b <= start:
            wide += 4 * tall                        # beside the words with a place: the room round them too
        if across is not None:                      # of a whole line, the part where the word should be, large enough to read
            middle.setX(box.left() + across * wide)
            wide = min(wide, wide * (end - start) / self._length(row) + 2 * tall, (1.7 * most / high - 0.7) * tall)
        margin, turn = 0.35 * min(wide, tall), round(view._rotation / 90) % 4 * 90
        wide, tall = max(1.0, wide + 2 * margin), max(1.0, tall + 2 * margin)
        across_page, down_page = (tall, wide) if turn % 180 else (wide, tall)
        times, dots = min(high / down_page, most / across_page), self._edit.devicePixelRatioF()
        out = QPixmap(max(1, round(across_page * times * dots)), max(1, round(down_page * times * dots)))
        out.fill(QColor("white"))                   # an image's clear parts
        painter = QPainter(out)
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        painter.translate(out.width() / 2, out.height() / 2)
        painter.rotate(turn)
        painter.scale(times * dots, times * dots)
        painter.translate(-middle)
        piece = QRectF(middle.x() - wide / 2, middle.y() - tall / 2, wide, tall) & QRectF(view._pixmap.rect())
        painter.drawPixmap(piece, view._pixmap, piece)
        painter.end()
        out.setDevicePixelRatio(dots)
        return out

    def _bring_text(self, i: int) -> None:
        rect = self._edit.cursorRect(self._text_cursor(*self._rows[i][:3]))
        height = self._edit.viewport().height()
        if rect.top() < 8 or rect.bottom() > height - 8:
            bar = self._edit.verticalScrollBar()
            self._still(lambda: bar.setValue(bar.value() + rect.top() - height // 3))

    def _bring_image(self) -> None:
        if not self._shown.places:
            return
        view, middle = self._on[self._active[0]], self._shown.places[0].middle()
        if not view.viewport().rect().adjusted(20, 20, -20, -20).contains(view.mapFromScene(middle)):
            view.centerOn(middle)
        among = view.parentWidget()         # where it is one of several images, one under another
        while among is not None and not isinstance(among, QScrollArea):
            among = among.parentWidget()
        if among is not None and among.widget() is not None:
            at = view.viewport().mapTo(among.widget(), view.mapFromScene(middle))
            self._still(lambda: among.ensureVisible(at.x(), at.y(), 0, 60))

    # ---- the pointer and the keys ----

    def _at_text(self, pos: Any) -> Optional[list[int]]:
        """The mark under the pointer; [] on a word without a place; None between words, where the
        last one stays marked."""
        cursor = self._edit.cursorForPosition(pos)
        at = cursor.position()
        for i, (row, start, end, _mark) in enumerate(self._rows):
            first = self._lines[row]
            if not first + start <= at <= first + end:
                continue
            a = self._edit.cursorRect(self._text_cursor(row, start, start))
            b = self._edit.cursorRect(self._text_cursor(row, end, end))
            if a.top() == b.top():
                across = min(a.left(), b.left()) <= pos.x() <= max(a.left(), b.left())
                if across and a.top() <= pos.y() <= a.bottom():
                    return [i]
            elif a.top() <= pos.y() <= b.bottom():      # a word broken over two rows of the pane
                return [i]
        near = self._edit.document()
        letters = (near.characterAt(at), near.characterAt(at - 1) if at else " ")
        return [] if all(c.strip("\u2028\u2029\x00 ") for c in letters) else None

    def _at_image(self, view: Any, pos: Any) -> list[int]:
        item, size = view._pixmap_item, view._pixmap
        if not item.isVisible():
            return []
        p = item.mapFromScene(view.mapToScene(pos))
        own = [i for i, on in enumerate(self._on) if on is view]
        return [own[k] for k in marks_at([self._rows[i] for i in own], p.x() / size.width(), p.y() / size.height())]

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        kind = event.type()
        if kind not in _EVENTS or self._gone():      # a pane being destroyed still sends events here
            return False
        if watched is self._edit:
            return self._key_event(kind, event)
        view = next((v for v in self._views if not sip.isdeleted(v) and v.viewport() is watched), None)
        on_text = watched is self._edit.viewport()
        if (view is None and not on_text) or (view is not None and view.tool is not None):
            return False                # nothing of ours, or an image whose pointer a tool has
        if kind == QEvent.Type.MouseButtonPress:
            self._pressed, self._keys, self._cursor = event.position().toPoint(), False, -1
        if not self._ready():
            return False
        if kind == QEvent.Type.MouseMove and event.buttons() == Qt.MouseButton.NoButton:
            pos = event.position().toPoint()
            chosen = self._at_text(pos) if on_text else self._at_image(view, pos)
            if chosen is not None:
                self._mark(chosen)
        elif kind == QEvent.Type.Leave and self._cursor < 0:
            self._mark([])
        elif kind == QEvent.Type.MouseButtonRelease and event.button() == Qt.MouseButton.LeftButton:
            pos = event.position().toPoint()
            still = self._pressed is not None and (pos - self._pressed).manhattanLength() \
                <= QApplication.startDragDistance()
            chosen = (self._at_text(pos) if on_text else self._at_image(view, pos)) if still else None
            if chosen:
                self._mark(chosen)
                if on_text:
                    self._bring_image()
                else:
                    self._bring_text(chosen[0])
        return False

    def _key_event(self, kind: QEvent.Type, event: Any) -> bool:
        """The arrow keys walk the words when the keyboard brought the focus here (Tab)."""
        if kind == QEvent.Type.FocusIn:
            self._keys = event.reason() in _BY_KEYBOARD
        elif kind == QEvent.Type.FocusOut:
            self._keys = False
            if self._cursor >= 0:
                self._cursor = -1
                self._mark([])
        elif kind == QEvent.Type.KeyPress and self._keys and self._ready():
            if event.key() == Qt.Key.Key_Escape and self._cursor >= 0:
                self._cursor = -1
                self._mark([])
                return True
            plain = event.modifiers() in (Qt.KeyboardModifier.NoModifier, Qt.KeyboardModifier.KeypadModifier)
            if plain and event.key() in _MOVES:
                self._cursor = next_mark(self._rows, self._cursor, _MOVES[event.key()])
                self._mark([self._cursor])
                self._bring_text(self._cursor)
                self._bring_image()
                return True
        return False


# ---- Browse (genizah_app.py) ----

def browse_places(owner: Any) -> WordPlaces:
    """Browse's places, and their button beside "#", the line numbers' switch."""
    on_when_unset()
    places = WordPlaces(owner.browse_text, owner.browse_viewer, owner._browse_page_key, owner)
    owner.btn_b_word_places = places.button             # What's New points at it (shared/whats_new_stops.py)
    beside_line_numbers(owner, places.button)
    return places


def show_browse_text(owner: Any, text: str) -> None:
    """Browse has drawn *text*. V0.8 comes with its search hits between stars, which the pane shows
    as bold: the places, and the marks of ``desktop/reading_differences.py``, are for the page's own text."""
    marked = getattr(owner, "browse_original_marked_text", None)
    for shows in (getattr(owner, "browse_word_places", None), getattr(owner, "browse_reading_differences", None)):
        if shows is not None:
            shows.show(owner.browse_original_page_text if text and text == marked else text)


# ---- the Manuscript Viewer (desktop/result_dialog.py) ----

def viewer_places(dialog: Any) -> WordPlaces:
    """The Manuscript Viewer's places, and their button beside "#"."""
    on_when_unset()
    places = WordPlaces(dialog.text_ms, dialog.ms_viewer, dialog._rd_page_key, dialog)
    dialog.rd_text_head.add_toggle(places.button)
    return places


def show_viewer_text(dialog: Any, text: str) -> None:
    """The Manuscript Viewer has drawn *text*. The page's own comes with its hits between stars."""
    places = getattr(dialog, "rd_word_places", None)
    if places is not None:
        marked = getattr(dialog, "_rd_original_marked_text", None)
        places.show(dialog.current_page_text if text and text == marked else text)
