# -*- coding: utf-8 -*-
"""Browse by Identification with nothing chosen: where to begin (``shared/catalog_start.py``).

In the list's place, beside the column, which stays:

* while manuscripts are ticked, how many, which they are and what is done with them;
* the way back to the last list;
* the subjects, each with a piece of a manuscript of its kind and how many there are;
* the manuscripts that are out of the ordinary, and the whole list.

A press is a filter like any other: its chip shows on the card and the list opens. Works and authors
are in the column.

A subject's number is its domain's in the column, and the whole list's is the list's own, which is read
under this page. The special manuscripts are counted once a run, off the UI thread; until then a name
stands alone. The pictures are the program's own files: they are there at once, and with no network.

The last list is kept between runs in the program's settings, unless the user has asked for no recent
searches (``desktop/search_idle.py``): it says what they looked for as those do.
"""
from __future__ import annotations

from typing import Optional

from PyQt6.QtCore import QEvent, QRect, QRectF, QSize, Qt, QTimer
from PyQt6.QtGui import QColor, QFontMetrics, QImage, QPainter, QPainterPath, QPen
from PyQt6.QtWidgets import QFrame, QGridLayout, QLabel, QPushButton, QScrollArea, QSizePolicy, QVBoxLayout, QWidget

import genizah_core
from desktop import theme
from desktop.browse_bars import FlowWidget, QuietLabel, flat, line
from desktop.catalog_chosen import ChosenBar
from desktop.catalog_list import bold, filling
from desktop.search_chips import plain
from desktop.search_idle import SHOW_RECENT
from desktop.widgets import ElidingButton
from desktop.widgets import shelfmark_tree_picker as shelf
from genizah_core import tr
from shared import catalog_start

#: Where the last list is kept.
LAST_KEY = "catalog_last_list"
#: The columns of subjects with the height of their pictures, by the room there is.
WIDE, NARROW = (4, 118), (3, 84)
WIDE_ROOM = 760
#: The height of a subject's line of words.
WORDS = 30


def counts(service, universe) -> dict:
    """How many manuscripts each of the special choices lists, by its key; one that could not be counted
    is left out. BLOCKING: off the UI thread."""
    found = {}
    for choice in catalog_start.FEATURES:
        listed = service.get_browse_results(**choice.filters(), limit=1, universe=universe)
        if not listed.get("error"):
            found[choice.key] = listed["total"]
    return found


class Subject(QPushButton):
    """A piece of a manuscript, the subject's name and how many there are."""

    def __init__(self, choice):
        super().__init__()
        self.choice, self.number = choice, ""
        self._piece = None                         # its picture's pixmap, and what it was made for
        self.high = WIDE[1]
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Fixed)
        self.setCursor(Qt.CursorShape.PointingHandCursor)
        self.setAccessibleName(tr(choice.label))

    def say(self, number: str) -> None:
        if number == self.number:
            return
        self.number = number
        self.setAccessibleName(f"{tr(self.choice.label)}, {number}" if number else tr(self.choice.label))
        self.update()

    def set_high(self, high: int) -> None:
        """How tall its picture is."""
        self.high = high
        self._fit()

    def _fit(self) -> None:
        self.setFixedHeight(self.high + max(WORDS, self.fontMetrics().height() + 12))
        self.update()

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.FontChange:
            self._fit()

    def sizeHint(self):  # noqa: N802 - Qt API
        words = QFontMetrics(bold(self.font())).horizontalAdvance(tr(self.choice.label))
        return QSize(words + self.fontMetrics().horizontalAdvance("00,000") + 32, self.height())     # its line, whole

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        return QSize(110, self.height())

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        tones, rtl = theme.shades(theme.is_dark(self.palette())), self.isRightToLeft()
        painter = QPainter(self)
        painter.setRenderHints(QPainter.RenderHint.Antialiasing | QPainter.RenderHint.SmoothPixmapTransform)
        path, edge = QPainterPath(), QRectF(self.rect()).adjusted(0.5, 0.5, -0.5, -0.5)
        path.addRoundedRect(edge, theme.RADIUS + 2, theme.RADIUS + 2)
        painter.fillPath(path, QColor(tones.quiet_hover if self.underMouse() else tones.quiet_bg))
        self._draw_picture(painter, path)
        words = QRect(10, self.high, self.width() - 20, self.height() - self.high)
        near, far = (Qt.AlignmentFlag.AlignRight, Qt.AlignmentFlag.AlignLeft) if rtl else (
            Qt.AlignmentFlag.AlignLeft, Qt.AlignmentFlag.AlignRight)
        middle = Qt.AlignmentFlag.AlignVCenter | Qt.AlignmentFlag.AlignAbsolute
        painter.setPen(QColor(tones.muted_text))
        painter.drawText(words, int(far | middle), self.number)
        taken = self.fontMetrics().horizontalAdvance(self.number) + 8 if self.number else 0
        room = words.adjusted(taken, 0, 0, 0) if rtl else words.adjusted(0, 0, -taken, 0)
        painter.setFont(bold(self.font()))
        painter.setPen(QColor(tones.quiet_text))
        painter.drawText(room, int(near | middle), painter.fontMetrics().elidedText(
            tr(self.choice.label), Qt.TextElideMode.ElideRight, room.width()))
        focused = self.hasFocus()
        painter.setPen(QPen(QColor(tones.quiet_focus if focused else tones.quiet_border), 2 if focused else 1))
        painter.drawPath(path)
        painter.end()

    def _draw_picture(self, painter, path) -> None:
        room = QRect(0, 0, self.width(), self.high)
        asked = (room.size(), self.devicePixelRatioF())
        if self._piece is None or self._piece[1] != asked:
            image = QImage(str(catalog_start.picture_file(self.choice)))
            self._piece = filling(image, *asked, middle=True) if not image.isNull() else None, asked
        if self._piece[0] is not None:
            painter.save()
            painter.setClipPath(path)
            painter.drawPixmap(room.topLeft(), self._piece[0])
            painter.restore()


class StartPage(QScrollArea):
    """See the module docstring. *window*: the main window, whose filters a press sets."""

    def __init__(self, window):
        super().__init__()
        self._window, self._asked, self.counted = window, False, {}
        self.setWidgetResizable(True)
        self.setFrameShape(QFrame.Shape.NoFrame)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.viewport().setAutoFillBackground(False)
        inside = QWidget()
        column = QVBoxLayout(inside)
        column.setContentsMargins(4, 2, 4, 4)
        column.setSpacing(8)
        self.bar = ChosenBar(window._catalog_list)
        column.addWidget(self.bar)
        asks = QLabel(tr("What are you looking for?"))
        big = bold(asks.font())
        big.setPointSizeF(big.pointSizeF() + 2 if big.pointSizeF() > 0 else 11)
        asks.setFont(big)
        self.back = flat(ElidingButton(tr("Back to your last list")), "history")
        self.back.clicked.connect(lambda _checked=False: self._go_back())
        column.addWidget(line(asks, after=(self.back,)))
        self._grid = QGridLayout()
        self._grid.setSpacing(10)
        column.addLayout(self._grid)
        self.subjects = {}
        for choice in catalog_start.SUBJECTS:
            tile = self.subjects[choice.sample] = Subject(choice)
            tile.clicked.connect(lambda _checked=False, c=choice: self.press(c))
        column.addSpacing(4)
        special = QLabel(tr("Out of the ordinary"))
        special.setFont(bold(special.font()))
        column.addWidget(line(special, after=(QuietLabel(tr("Images: University of Pennsylvania Libraries"), whole=True),)))
        row = FlowWidget(margin=0, h_spacing=8, v_spacing=8)
        self.features = {}
        for choice in catalog_start.FEATURES:
            button = self.features[choice.key] = QPushButton(tr(choice.label))
            theme.set_role(button, theme.PILL_ROLE)
            button.setCursor(Qt.CursorShape.PointingHandCursor)
            button.clicked.connect(lambda _checked=False, c=choice: self.press(c))
            row.add_widget(button)
        column.addWidget(row)
        column.addSpacing(2)
        self.whole = flat(QPushButton(tr("All the shelfmarks")), "tool:shelf")
        self.whole.clicked.connect(lambda _checked=False: window._catalog_list_again(authors=False, works=False, whole=True))
        column.addWidget(line(self.whole))
        column.addStretch(1)
        self.setWidget(inside)
        inside.setAutoFillBackground(False)        # setWidget turned it on: grey, on the tab's white
        self._loads = shelf._Loads(self._counted, self)
        self._columns = None
        self._lay_out()

    # -- its room

    def _lay_out(self) -> None:
        room = self.viewport().width()
        columns, high = WIDE if room >= WIDE_ROOM else NARROW
        widest = max(tile.sizeHint().width() for tile in self.subjects.values()) + self._grid.spacing()
        columns = max(1, min(columns, room // widest))                    # large letters: no name is cut
        if (columns, high) == self._columns:
            return
        self._columns = columns, high
        for i, tile in enumerate(self.subjects.values()):
            self._grid.addWidget(tile, i // columns, i % columns)
            tile.set_high(high)
        for i in range(WIDE[0]):
            self._grid.setColumnStretch(i, 1 if i < columns else 0)

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._lay_out()

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.FontChange:
            QTimer.singleShot(0, self._lay_out)    # once the subjects have the new letters too

    # -- what it is told

    def showEvent(self, event):  # noqa: N802 - Qt API
        super().showEvent(event)
        self._say_last()
        meta = getattr(self._window, "meta_mgr", None)
        if self._asked or meta is None:
            return
        self._asked = True
        universe = getattr(meta, "corpus_sys_ids", None)

        def read():
            from shared.fjms_service import get_fjms_service
            return counts(get_fjms_service(thread_safe=True), universe)
        self._loads.request(0, read)

    def _counted(self, _gen: int, found) -> None:
        if not isinstance(found, dict):
            self._asked = False                    # asked for again when the page is next opened
            return
        self.counted = found
        for choice in catalog_start.FEATURES:
            if choice.key in found:
                self.features[choice.key].setText(f"{tr(choice.label)}   {found[choice.key]:,}")

    def say_domains(self, numbers: dict) -> None:
        """The subjects say what the column's tree says of their domains."""
        for tile in self.subjects.values():
            tile.say(numbers.get(tile.choice.value, ""))

    def say_whole(self, total: int) -> None:
        self.whole.setText(tr("All {} shelfmarks").format(f"{total:,}"))

    # -- what is pressed

    def press(self, choice) -> None:
        """The list of *choice*, its one filter."""
        apply_filters(self._window, {"domain": choice.value} if choice.kind == "domain" else {"criteria": choice.criteria})

    def _say_last(self) -> None:
        last = last_list()
        self.back.setVisible(last is not None)
        if last is not None:
            same = last.get("lang") == ("he" if genizah_core.CURRENT_LANG == "he" else "en")
            self.back.setText(plain(tr("Back to your last list: {}").format(last["label"]) if same and last.get("label")
                                    else tr("Back to your last list")))

    def _go_back(self) -> None:
        last = last_list()
        if last is not None:
            apply_filters(self._window, last["filters"])


# -- the last list ------------------------------------------------------------------------------

def _wanted() -> bool:
    return (genizah_core.load_app_config() or {}).get(SHOW_RECENT, True) is not False


def last_list() -> Optional[dict]:
    """``{filters, label, lang}`` of the last list, or None: there is none, or none is to be shown."""
    kept = (genizah_core.load_app_config() or {}).get(LAST_KEY)
    ok = isinstance(kept, dict) and isinstance(kept.get("filters"), dict) and any(kept["filters"].values())
    return kept if ok and _wanted() else None


def remember(window) -> None:
    """Keep what is listed now as the last list, unless the What's New tour listed it."""
    from desktop.catalog_browse import filters_of, label_of
    from desktop.tour_examples import listed
    if listed(window):
        return
    said = {"filters": filters_of(window), "label": label_of(window),
            "lang": "he" if genizah_core.CURRENT_LANG == "he" else "en"}
    if not _wanted():
        if (genizah_core.load_app_config() or {}).get(LAST_KEY):
            genizah_core.save_app_config({LAST_KEY: None})
    elif any(said["filters"].values()) and said != last_list():
        genizah_core.save_app_config({LAST_KEY: said})


def apply_filters(window, filters: dict) -> None:
    from desktop.catalog_browse import set_filters
    set_filters(window, filters)
