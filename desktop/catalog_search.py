# -*- coding: utf-8 -*-
"""The catalogue text search on the desktop.

The search mode combo's rows, in one place: before this module the index -> engine mode lists were
written out in five places of genizah_app.py, and a new mode had to be added to each. The rows are
fixed (an index is persisted nowhere, but the telemetry enum and PGP Tags' index 7 are pinned), so
the catalogue is appended at index 8, shown only where its file is installed.

The installer carries ``catalog_data/catalog_text.db``: the desktop app offers the mode
when the file is where the service looks for it, unless CATALOG_TEXT_SEARCH_ENABLED turns it off
(unset, the search is on here; on the website it is off until set). A file the service then
refuses (a bad copy) answers no rows.
"""
from __future__ import annotations

import os
from collections import OrderedDict
from typing import Optional

from PyQt6.QtCore import QRect, QSize, Qt, QThread, pyqtSignal
from PyQt6.QtGui import (QBrush, QFont, QFontMetrics, QPalette, QStandardItem,
                         QStandardItemModel)
from PyQt6.QtWidgets import QComboBox, QStyle, QStyledItemDelegate, QStyleOptionViewItem

from shared.catalog_text_rows import CATALOG_NEAR_TOOLTIP, CATALOG_TRANSLATIONS_TOOLTIP  # noqa: F401 (re-exported)

#: The combo's rows: (the engine mode a search runs in, the telemetry key). Responsa runs in the
#: engine's 'exact' with its options; PGP Tags runs no engine search.
COMBO_ROWS = (
    ("literal", "keyword"),       # 0 Exact (=)
    ("variants", "variants"),     # 1 Variants (?)
    ("exact", "responsa"),        # 2 Advanced (&), formerly Responsa (R)
    ("fuzzy", "fuzzy"),           # 3 Fuzzy (~), Variants with Fuzzy chosen since 12.0
    ("Regex", "regex"),           # 4 Regex (/), Advanced with Regex chosen
    ("Title", "title"),           # 5 Title ($)
    ("Shelfmark", "shelfmark"),   # 6 Shelfmark (#)
    (None, "pgp_tags"),           # 7 PGP Tags
    ("Catalog", "catalog"),       # 8 Catalog (%) -- only where its file is installed
)
#: Each row's value, by index: the website's mode value, which shared/option_help.py's
#: search_tab_mode entry names a choice by (the combo's item data, so its "?" ticks the mode).
MODE_VALUES = ('exact', 'variants', 'responsa', 'fuzzy', 'Regex', 'Title', 'Shelfmark',
               'pgp_tags', 'Catalog')
MODE_INDEX_VARIANTS = 1
MODE_INDEX_RESPONSA = 2
MODE_INDEX_FUZZY = 3
MODE_INDEX_REGEX = 4
MODE_INDEX_PGP_TAGS = 7
MODE_INDEX_CATALOG = 8
MODE_INDEX_TITLE = 5


class ModeCombo(QComboBox):
    """The search-mode combo, Catalog shown right under Title, as on the
    website. The window and the saved search history name a mode by its index in COMBO_ROWS,
    fixed since before the catalogue came (Catalog 8, after PGP Tags 7; a history entry keeps
    it): this combo shows its rows in another order (show_after) and still answers in those
    indices -- currentIndex, setCurrentIndex, itemText, setItemText, itemData, setItemData.

    currentIndexChanged carries the row shown, a Qt signal this class does not translate: its
    slot reads currentIndex() (genizah_app.py connects it so)."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self._shown: list[int] = []          # _shown[row] = the mode index shown in that row

    def addItem(self, *args):
        super().addItem(*args)
        self._shown.append(len(self._shown))

    def addItems(self, texts):
        for text in texts:
            self.addItem(text)

    def show_after(self, index: int, after: int) -> None:
        """Show mode *index* in the row right under mode *after*; every index stays as it was,
        the current mode too. No change signal."""
        if index not in self._shown or after not in self._shown or index == after:
            return
        current = self.currentIndex()
        blocked = self.blockSignals(True)
        try:
            row = self._shown.index(index)
            items = self.model().takeRow(row)
            del self._shown[row]
            target = self._shown.index(after) + 1
            self.model().insertRow(target, items)
            self._shown.insert(target, index)
            QComboBox.setCurrentIndex(self, self._row(current))
        finally:
            self.blockSignals(blocked)

    def hide_index(self, index: int) -> None:
        """Keep mode *index* out of the list: its row hidden in the popup and disabled, so the
        arrow keys and the wheel pass it by; setCurrentIndex still chooses it (the Regex row,
        desktop/regex_switch.py). Called after show_after, which moves rows."""
        row = self._row(index)
        self.view().setRowHidden(row, True)
        item = self.model().item(row)
        if item is not None:
            item.setEnabled(False)

    def set_caption(self, index: int, text: str) -> None:
        """Show *text* in the popup on smaller lines under mode *index*'s name, one a line (split at
        \\n; Advanced's: the modes it took the place of); the closed combo shows the name alone."""
        self.setItemData(index, text, CAPTION_ROLE)
        self._own_delegate()

    def set_divider_before(self, index: int) -> None:
        """A line in the popup above mode *index*'s row (Title's: the modes that search the text
        above it, the catalogue's below)."""
        self.setItemData(index, True, DIVIDER_ROLE)
        self._own_delegate()

    def _own_delegate(self) -> None:
        if not isinstance(self.itemDelegate(), _CaptionDelegate):
            self.setItemDelegate(_CaptionDelegate(self.itemDelegate(), self))

    def showPopup(self) -> None:
        super().showPopup()
        # Qt sizes the popup to the names (Fusion's list, the app's, measures nothing else): wider
        # by as much as a caption line is wider than the widest name, on the side away from the
        # combo's edge (the left one in Hebrew).
        view = self.view()
        delegate = self.itemDelegate()
        if not isinstance(delegate, _CaptionDelegate):
            return
        names = QFontMetrics(view.font())
        small = QFontMetrics(delegate.caption_font(view.font()))
        rows = [row for row in range(self.model().rowCount()) if not view.isRowHidden(row)]
        name = max((names.horizontalAdvance(self.model().index(row, 0).data() or '')
                    for row in rows), default=0)
        caption = max((small.horizontalAdvance(line) for row in rows
                       for line in (self.model().index(row, 0).data(CAPTION_ROLE) or '').split('\n')),
                      default=0)
        if caption > name:
            popup = view.window()
            geometry = popup.geometry()
            if self.isRightToLeft():
                geometry.setLeft(geometry.left() - (caption - name))
            else:
                geometry.setRight(geometry.right() + (caption - name))
            screen = popup.screen().availableGeometry()   # and on the screen
            geometry.setWidth(min(geometry.width(), screen.width()))
            geometry.moveLeft(max(screen.left(), min(geometry.left(),
                                                     screen.right() - geometry.width() + 1)))
            popup.setGeometry(geometry)

    def _row(self, index: int) -> int:
        return self._shown.index(index) if 0 <= index < len(self._shown) else index

    def currentIndex(self) -> int:
        row = super().currentIndex()
        return self._shown[row] if 0 <= row < len(self._shown) else row

    def setCurrentIndex(self, index: int) -> None:
        super().setCurrentIndex(self._row(index))

    def itemText(self, index: int) -> str:
        return super().itemText(self._row(index))

    def setItemText(self, index: int, text: str) -> None:
        super().setItemText(self._row(index), text)

    def itemData(self, index: int, role=Qt.ItemDataRole.UserRole):
        return super().itemData(self._row(index), role)

    def setItemData(self, index: int, value, role=Qt.ItemDataRole.UserRole) -> None:
        super().setItemData(self._row(index), value, role)


#: The data role of a row's caption (ModeCombo.set_caption).
CAPTION_ROLE = Qt.ItemDataRole.UserRole + 1
#: The data role of a row with a line above it (ModeCombo.set_divider_before).
DIVIDER_ROLE = Qt.ItemDataRole.UserRole + 2


class _CaptionDelegate(QStyledItemDelegate):
    """The popup's rows as the combo's own delegate (*base*) draws them; a row with a caption is
    taller, its name in the upper part and the caption's lines under it, smaller and dimmer. The
    base draws the row's background once, over the whole row, then the name and each caption line
    as rows of their own without one (the lines as a model of their own), so each starts where the
    names start, on their side (the right one in Hebrew), and a highlighted row is one piece. A row
    with a divider has a line above it, in a strip of its own outside the row's background."""

    _SCALE = 0.85
    DIVIDER = 7   # the divider's strip, its line in the middle
    _PLAIN = ~(QStyle.StateFlag.State_Selected | QStyle.StateFlag.State_HasFocus
               | QStyle.StateFlag.State_MouseOver)

    def __init__(self, base, parent):
        super().__init__(parent)
        self._base = base
        self._caption = QStandardItemModel(self)

    def caption_font(self, font: QFont) -> QFont:
        small = QFont(font)
        if small.pointSizeF() > 0:
            small.setPointSizeF(small.pointSizeF() * self._SCALE)
        else:
            small.setPixelSize(max(1, round(small.pixelSize() * self._SCALE)))
        return small

    def _lines(self, option, caption: str, colour: QPalette.ColorRole):
        """A blank row (the background), then the caption's lines, as indexes of a model of their
        own; and the height of a line."""
        font = self.caption_font(option.font)
        self._caption.clear()
        for line in ['', *caption.split('\n')]:
            item = QStandardItem(line)
            item.setFont(font)
            item.setForeground(option.palette.brush(colour))
            self._caption.appendRow(item)
        rows = [self._caption.index(i, 0) for i in range(self._caption.rowCount())]
        return rows[0], rows[1:], QFontMetrics(font).height()

    def sizeHint(self, option, index):
        size = self._base.sizeHint(option, index)
        caption = index.data(CAPTION_ROLE)
        if caption:
            _blank, lines, height = self._lines(option, caption, QPalette.ColorRole.PlaceholderText)
            size = QSize(size.width(), size.height() + len(lines) * height + 2)
        if index.data(DIVIDER_ROLE):
            size = QSize(size.width(), size.height() + self.DIVIDER)
        return size

    def paint(self, painter, option, index):
        if index.data(DIVIDER_ROLE):
            whole = option.rect
            middle = whole.top() + self.DIVIDER // 2
            painter.save()
            painter.setPen(option.palette.color(QPalette.ColorRole.Mid))
            painter.drawLine(whole.left() + 4, middle, whole.right() - 4, middle)
            painter.restore()
            option = QStyleOptionViewItem(option)
            option.rect = QRect(whole.left(), whole.top() + self.DIVIDER, whole.width(),
                                whole.height() - self.DIVIDER)
        caption = index.data(CAPTION_ROLE)
        if not caption:
            self._base.paint(painter, option, index)
            return
        lit = bool(option.state & QStyle.StateFlag.State_Selected)
        blank, lines, height = self._lines(option, caption, QPalette.ColorRole.HighlightedText if lit
                                           else QPalette.ColorRole.PlaceholderText)
        self._base.paint(painter, option, blank)
        whole, block = option.rect, len(lines) * height + 2
        text = QStyleOptionViewItem(option)
        text.state = option.state & self._PLAIN
        palette = QPalette(option.palette)
        for role in (QPalette.ColorRole.Window, QPalette.ColorRole.Base):   # the blank row's shows
            palette.setBrush(role, QBrush(Qt.GlobalColor.transparent))
        if lit:   # the name and the lines in the highlighted row's colour
            for role in (QPalette.ColorRole.Text, QPalette.ColorRole.ButtonText,
                         QPalette.ColorRole.WindowText):
                palette.setBrush(role, option.palette.brush(QPalette.ColorRole.HighlightedText))
        text.palette = palette
        text.rect = QRect(whole.left(), whole.top(), whole.width(), whole.height() - block)
        self._base.paint(painter, text, index)
        for n, line in enumerate(lines):
            text.rect = QRect(whole.left(), whole.bottom() - block + 2 + n * height,
                              whole.width(), height)
            self._base.paint(painter, text, line)


#: The combo index a mode a prefix names selects (parse_query_syntax / the live shortcut).
_INDEX_OF_PREFIX_MODE = {"literal": 0, "exact": 0, "variants": 1, "responsa": 2, "fuzzy": 3,
                         "Regex": 4, "Title": 5, "Shelfmark": 6, "Catalog": MODE_INDEX_CATALOG}


def engine_mode(index: int) -> str:
    """The engine mode the combo row *index* searches in ('literal' for anything unknown)."""
    if 0 <= index < len(COMBO_ROWS) and COMBO_ROWS[index][0]:
        return COMBO_ROWS[index][0]
    return "literal"


def step_mode(index: int) -> str:
    """The mode a refinement step records for the combo row *index* (Responsa as 'responsa')."""
    return "responsa" if index == MODE_INDEX_RESPONSA else engine_mode(index)


def telemetry_mode(index: int) -> str:
    """The search_executed mode key of the combo row *index* (never the translated label)."""
    if 0 <= index < len(COMBO_ROWS):
        return COMBO_ROWS[index][1]
    return "keyword"


def combo_index(mode: str, catalog_offered: bool) -> Optional[int]:
    """The combo row a prefix's *mode* selects; None for a mode the combo has no row for
    (a variant level is the Variants row's, chosen by the caller first), or the catalogue
    where it is not offered."""
    index = _INDEX_OF_PREFIX_MODE.get(mode)
    if index == MODE_INDEX_CATALOG and not catalog_offered:
        return None
    return index


def catalog_offered() -> bool:
    """Whether the combo offers the catalogue: its file is where the service looks for it and
    CATALOG_TEXT_SEARCH_ENABLED does not turn it off (unset is on in this app)."""
    from shared.catalog_text_service import catalog_text_enabled, default_sidecar_path
    path = default_sidecar_path()
    return bool(path) and os.path.isfile(path) and catalog_text_enabled(default=True)


def show_mode_examples(combo, query_box, translate) -> None:
    """The query box follows the mode combo (shared/search_mode_examples.py, as the website's
    /search box does): its placeholder is one of the row's examples, drawn afresh on every change
    of row, and its tooltip opens with what to type in the mode, above the shortcuts it held
    when this was called. PGP Tags hides the box, so its row keeps the text
    modes'."""
    from shared.search_mode_examples import mode_lead, mode_placeholder

    shortcuts = query_box.toolTip()

    def show(_row=None):
        # The mode is currentIndex(), not the signal's argument: a combo that shows its rows in
        # another order than its indices carries the row shown.
        mode = step_mode(combo.currentIndex())
        query_box.setPlaceholderText(mode_placeholder(mode, translate))
        lead = mode_lead(mode, translate)
        query_box.setToolTip(lead + "\n\n" + shortcuts if shortcuts else lead)

    combo.currentIndexChanged.connect(show)
    show()


#: The mode each sign of shared/search_mode_signs.py::MODE_SIGNS chooses, named as the mode lists
#: name it (their Hebrew is in shared/genizah_translations.py), in the order the tooltip lists
#: them (Catalog right under Title, as the mode combo shows it). A sign added
#: to MODE_SIGNS without a name here is still listed, under its mode's key;
#: tests/test_desktop_mode_signs_tooltip.py fails until it has one.
SIGN_NAMES = {
    'exact': 'Exact',
    'variants': 'Variants Basic',
    'variants_extended': 'Variants Extended',
    'variants_maximum': 'Variants Maximum',
    'fuzzy': 'Variants Fuzzy',      # Variants' fourth choice since 12.0
    'Regex': 'Regex',
    'Title': 'Title',
    'Catalog': 'Catalog',
    'Shelfmark': 'Shelfmark',
    'responsa': 'Advanced',
}
SIGNS_HEADER = 'Search Shortcuts (type the sign before the term):'
#: A letter sign counts only with a space after it (``R שלום``; search_engine.parse_query_syntax).
#: R is now a legacy sign (search_mode_signs.LEGACY_SIGNS), still read but not listed.
LETTER_SIGN = '{sign} and a space'


def signs_tooltip(translate, catalog_offered: bool) -> str:
    """The query box's shortcuts, read off MODE_SIGNS so the list cannot fall behind it: one line
    a sign, its mode's name first ('Title: $'), a letter sign with the space it needs
    ('Mode: X and a space'), the catalogue's only where it is offered, a legacy sign (R) not at
    all; then an example: Variants' sign before a word (else the first listed sign's), and
    Advanced's with a space while the table has it; none listed, no example.
    show_mode_examples puts the mode's lead above it."""
    from shared.search_mode_examples import EXAMPLE_TEMPLATE
    from shared.search_mode_signs import CATALOG_MODE, LEGACY_SIGNS, MODE_SIGNS

    signs_of: dict[str, list[str]] = {}       # a mode may have more than one sign: each is listed
    for sign, mode in MODE_SIGNS:
        if sign not in LEGACY_SIGNS:
            signs_of.setdefault(mode, []).append(sign)
    lines = [translate(SIGNS_HEADER)]
    listed = []                               # (mode, sign), in the order shown
    for mode in list(SIGN_NAMES) + [mode for mode in signs_of if mode not in SIGN_NAMES]:
        if mode == CATALOG_MODE and not catalog_offered:
            continue
        for sign in signs_of.get(mode, ()):
            listed.append((mode, sign))
            shown = translate(LETTER_SIGN).format(sign=sign) if sign.isalpha() else sign
            lines.append(f"{translate(SIGN_NAMES.get(mode, mode))}: {shown}")

    def sign_of(mode):
        return next((sign for listed_mode, sign in listed if listed_mode == mode), None)

    first = sign_of('variants') or (listed[0][1] if listed else None)
    advanced = sign_of('responsa')
    examples = ([f"{first}שלום"] if first else []) + ([f"{advanced} שלום"] if advanced else [])
    text = "\n".join(lines)
    if examples:
        text += "\n\n" + translate(EXAMPLE_TEMPLATE).format(query=", ".join(examples))
    return text


def catalog_options(near_spellings: bool, include_translations: bool) -> dict:
    """The switches a catalogue search runs with, as the engine takes them."""
    return {"near_spellings": bool(near_spellings), "include_translations": bool(include_translations)}


def source_text(row) -> str:
    """The Source column of a catalogue row ('' for any other row), in the app's language."""
    from genizah_core import tr
    from shared.catalog_text_rows import source_label
    return source_label(row, tr)


def found_html(found: Optional[dict], translate=lambda s: s) -> str:
    """The viewer's "Found in the catalogue records" pane for ``found_in_catalogue``'s answer:
    each matching record under its source line, whole, its matched words marked as the viewer
    marks a search's words; '' when nothing was found. Every text is escaped."""
    import html

    from shared.catalog_text_rows import FOUND_MORE

    if not found or not found.get("records"):
        return ""

    def piece(text):
        # Escaped first, then its line breaks (tests/test_desktop_angle_marks.py's guard).
        return html.escape(text).replace("\n", "<br>")

    blocks = []
    for record in found["records"]:
        body = "".join(f"<b style='color:red;'>{piece(text)}</b>" if matched else piece(text)
                       for text, matched in record["segments"])
        direction = "rtl" if record.get("rtl") else "ltr"
        blocks.append(f"<p><span style='color:gray;'>{html.escape(record['label'])}</span><br>"
                      f"<span dir='{direction}'>{body}</span></p>")
    shown, count = len(found["records"]), int(found.get("count") or 0)
    if count > shown:
        more = translate(FOUND_MORE).format(shown=shown, count=count)
        blocks.append(f"<p style='color:gray;'>{html.escape(more)}</p>")
    return "".join(blocks)


#: Lookups whose answers the viewer and Browse keep (written on the GUI thread only, in the
#: worker's signal handler): a manuscript reopened draws its pane at once.
FOUND_CACHE_SIZE = 128
_FOUND_CACHE: "OrderedDict[tuple, tuple]" = OrderedDict()


def found_lookup(row) -> Optional[tuple]:
    """The pane's lookup for a catalogue search's row -- (sys_id, query, near_spellings,
    include_translations), from the search the row carries -- or None for any other row."""
    info = row.get("catalogue") if isinstance(row, dict) else None
    searched = info.get("searched") if isinstance(info, dict) else None
    sys_id = (row.get("display") or {}).get("id") if isinstance(row, dict) else None
    if not isinstance(searched, dict) or not sys_id or not (searched.get("query") or "").strip():
        return None
    return (str(sys_id), searched["query"], bool(searched.get("near_spellings")),
            bool(searched.get("include_translations", True)))


def cached_found(lookup) -> Optional[tuple]:
    """A lookup's kept answer, (matches, count), or None."""
    answer = _FOUND_CACHE.get(lookup)
    if answer is not None:
        _FOUND_CACHE.move_to_end(lookup)
    return answer


def keep_found(lookup, answer) -> None:
    _FOUND_CACHE[lookup] = answer
    _FOUND_CACHE.move_to_end(lookup)
    while len(_FOUND_CACHE) > FOUND_CACHE_SIZE:
        _FOUND_CACHE.popitem(last=False)


def found_html_for(answer, translate=lambda s: s) -> str:
    """``found_html`` of a lookup's answer, its labels in the reader's language."""
    from shared.catalog_text_rows import found_records
    return found_html(found_records(*answer, translate=translate), translate)


class CatalogFoundWorker(QThread):
    """A pane's lookup off the GUI thread: with near spellings it builds and looks up each word's
    candidates, up to a few tenths of a second a word. Emits
    ``answered(lookup, (matches, count))``; ``([], 0)`` when the catalogue cannot answer."""

    answered = pyqtSignal(object, object)

    def __init__(self, lookup: tuple, parent=None):
        super().__init__(parent)
        self.lookup = lookup

    def run(self):
        answer = ([], 0)
        try:
            from shared.catalog_text_rows import catalogue_matches
            sys_id, query, near, translations = self.lookup
            answer = catalogue_matches(sys_id, query, {"near_spellings": near, "include_translations": translations})
        except Exception:  # noqa: BLE001 -- a pane that cannot be filled is not shown
            answer = ([], 0)
        if not self.isInterruptionRequested():
            self.answered.emit(self.lookup, answer)


class FoundLookupQueue:
    """One owner's pane lookups (the viewer's, Browse's): at most one ``CatalogFoundWorker``
    running at a time. A request while one runs waits, and only the latest waiting one runs next
    (unless its answer is kept by then): paging through results opens no thread per result, and
    the first run fills the near spellings' cache for the next. Every
    answer is kept and handed to *on_answer(lookup, answer)* on the GUI thread."""

    def __init__(self, on_answer, parent=None):
        self._on_answer = on_answer
        self._parent = parent
        self._running = None
        self._waiting = None
        self._stopped = False

    def request(self, lookup) -> None:
        if self._stopped:
            return
        if self._running is not None:
            self._waiting = None if self._running.lookup == lookup else lookup
            return
        self._start(lookup)

    def _start(self, lookup) -> None:
        worker = CatalogFoundWorker(lookup, self._parent)
        worker.answered.connect(self._answered)
        worker.finished.connect(lambda w=worker: self._finished(w))
        self._running = worker
        worker.start()

    def _answered(self, lookup, answer) -> None:
        keep_found(lookup, answer)
        if not self._stopped:
            self._on_answer(lookup, answer)

    def _finished(self, worker) -> None:
        worker.deleteLater()
        if self._running is worker:
            self._running = None
        lookup, self._waiting = self._waiting, None
        if lookup is None or self._stopped:
            return
        kept = cached_found(lookup)
        if kept is not None:
            self._on_answer(lookup, kept)
        else:
            self._start(lookup)

    def stop(self, timeout_ms: int = 2000) -> None:
        """No more answers; the running lookup is interrupted and waited for (the viewer or Browse closes)."""
        self._stopped = True
        self._waiting = None
        worker = self._running
        if worker is not None and worker.isRunning():
            worker.requestInterruption()
            if not worker.wait(timeout_ms):
                worker.terminate()
                worker.wait()


class CatalogCountWorker(QThread):
    """How many manuscripts' catalogue records hold *query* (with the switches *options*), off
    the UI thread, for the offer under a text search that found nothing. Emits
    ``counted(run_id, query, total)``; 0 when the catalogue cannot answer."""

    counted = pyqtSignal(int, str, int)

    def __init__(self, query: str, options: dict, run_id: int, parent=None):
        super().__init__(parent)
        self.query = query
        self.options = dict(options)
        self.run_id = run_id

    def run(self):
        total = 0
        try:
            from shared.catalog_text_service import get_catalog_text_service
            service = get_catalog_text_service()
            if service.is_ready():
                total = service.search(self.query, limit=0, **self.options).total
        except Exception:  # noqa: BLE001 -- an offer that cannot be counted is not shown
            total = 0
        self.counted.emit(self.run_id, self.query, int(total))
