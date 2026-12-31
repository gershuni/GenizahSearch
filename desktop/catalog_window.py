# -*- coding: utf-8 -*-
"""Browse by Identification: going through the manuscripts listed in the Manuscript Viewer.

``Through`` is what the list adds to the viewer (``desktop/result_dialog.py``) opened from it, all of it
on one ground at the top (``band``), apart from what is of the manuscript itself:

* what the list is of ("Domain: Polemics, Library: Bodleian Library"), and the button that folds the
  strip away, which is kept for the next time;
* the viewer's own bar, which says where in the list the reader is ("4 of 8,753 shelfmarks"), and in it
  a box that ticks the manuscript, and how many are ticked: that opens the ones ticked and what is done
  with them (``catalog_chosen.Selected``);
* a strip of the manuscripts around this one, each with its picture and its box, the ticked ones on a
  ground of their own; a press on a picture shows that one.

A manuscript opens on the image that its picture shows (``header_of``; a microfilm's picture is its
middle image, past the START target, and a catalogue's may be the verso). Where that is not known yet it
opens on its first and moves there once NLI's image list has come, unless the reader has turned a page. After the last manuscript of the
list's page comes the next page's first: the list behind turns to it. A list changed meanwhile (another
filter) is another list: this one then ends at its page.

Opened from the ones ticked, it goes through those alone.
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QObject, QRect, QRectF, QSize, Qt
from PyQt6.QtGui import QColor, QFontMetrics, QPen
from PyQt6.QtWidgets import QAbstractItemView, QCheckBox, QHBoxLayout, QListView, QPushButton, QWidget

import genizah_core
from desktop import theme
from desktop.browse_bars import Panel, flat
from desktop.catalog_chosen import Selected
from desktop.catalog_list import ROW, Drawn, Rows, View, bold, mirrored, tint
from desktop.ui_widgets import ElidingLabel
from desktop.widgets import shelfmark_tree_picker as shelf
from desktop.widgets.icons import set_icon
from desktop.widgets.overflow_row import PINNED
from genizah_core import tr

#: A picture of the strip, and the room round it.
PICTURE, MARGIN = QSize(88, 60), 5
#: A screen shorter than this keeps its height for the text, until the strip is asked for.
SHORT_SCREEN = 720
#: Where it is kept whether the strip is shown (the program's settings).
STRIP_KEY = "catalog_viewer_strip"


class Small(Drawn):
    """A manuscript of the strip: its picture with the box on it, and its shelfmark under it."""

    def sizeHint(self, _option, _index):  # noqa: N802 - Qt API
        return QSize(PICTURE.width() + 2 * MARGIN + 4,
                     PICTURE.height() + QFontMetrics(self.view.font()).height() + 2 * MARGIN + 3)

    def zones(self, rect, row, rtl):
        side, inside = self._box_side(), rect.adjusted(MARGIN + 2, MARGIN, -MARGIN - 2, -MARGIN)
        out = {"picture": QRect(inside.topLeft(), PICTURE),
               "tick": QRect(inside.left() + 4, inside.top() + 4, side, side)}
        under = out["picture"].bottom() + 3
        out["name"] = QRect(inside.left(), under, inside.width(), inside.bottom() - under + 1)
        return mirrored(out, rect) if rtl else out

    def paint(self, painter, option, index):
        row = index.data(ROW)
        tones, rtl = self._begin(painter, option)
        zones, now = self.zones(option.rect, row, rtl), row["sys_id"] == self.view.now
        ticked = row["sys_id"] in self.view.chosen
        if now or ticked or self.view.hovered(index):
            painter.setPen(QPen(QColor(tones.toggle_on_border if now or ticked else tones.disabled_border), 3 if now else 1))
            painter.setBrush(tint(option.palette, tones) if ticked else Qt.GlobalColor.transparent)
            painter.drawRoundedRect(QRectF(option.rect).adjusted(2, 1, -2, -1), theme.RADIUS, theme.RADIUS)
        self._picture(painter, zones["picture"], row["sys_id"], tones)
        self._box(painter, option, zones["tick"], row["sys_id"], backed=True)
        painter.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        painter.setPen(QColor(tones.quiet_text if now else tones.muted_text))
        letters = QFontMetrics(self.view.font())
        painter.setFont(self.view.font())
        painter.drawText(zones["name"], int(Qt.AlignmentFlag.AlignCenter | Qt.TextFlag.TextSingleLine),
                         letters.elidedText(row["shelfmark"], Qt.TextElideMode.ElideMiddle, zones["name"].width()))
        if not now and self.view.hasFocus():
            self._ring(painter, index, option.rect, tones)
        painter.restore()


class Strip(View):
    """The manuscripts gone through, side by side; ``now`` is the one on show."""

    ONE_PRESS = True

    def __init__(self, listed, rows: Rows, parent):
        self.now = ""
        super().__init__(rows, listed.chosen, listed.pictures, lambda _sid: False, Small, parent)
        self.setFlow(QListView.Flow.LeftToRight)
        self.setWrapping(False)
        self.setHorizontalScrollMode(QAbstractItemView.ScrollMode.ScrollPerPixel)
        self.setVerticalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setFrameShape(QListView.Shape.NoFrame)
        self.viewport().setAutoFillBackground(False)
        self.setAccessibleName(tr("The manuscripts around this one"))
        self._fit()

    def _fit(self) -> None:
        self.setFixedHeight(self.itemDelegate().sizeHint(None, None).height() + 2)

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.FontChange and self.itemDelegate() is not None:
            self._fit()

    def show_now(self, sys_id: str) -> None:
        self.now = sys_id
        index = self.model().index_of(sys_id)
        if index.isValid():
            self.setCurrentIndex(index)
            self.scrollTo(index, QAbstractItemView.ScrollHint.PositionAtCenter)
        self.viewport().update()

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        index = self.model().index_of(self.now)
        if index.isValid():
            self.scrollTo(index, QAbstractItemView.ScrollHint.PositionAtCenter)

    def wheelEvent(self, event):  # noqa: N802 - Qt API
        """The wheel goes along the strip; there is nothing under it."""
        turn = event.angleDelta().y() or event.angleDelta().x()
        bar = self.horizontalScrollBar()
        bar.setValue(bar.value() - (-turn if self.isRightToLeft() else turn))
        event.accept()


def header_of(main, sys_id: str) -> str:
    """The header of the page whose image the manuscript's picture shows, as a search's result has its
    page's; '' for the first page, and while it is not known. The number is the image's in the first volume,
    which the text's pages are numbered by: their ids are from before NLI renumbered its images. A page
    of a manuscript without text has no header, and gets one that says which it is."""
    number = shelf.tile_number(sys_id)
    page = main.searcher.get_browse_page(sys_id, p_num=number) if number > 1 and main.searcher else None
    if page is None:
        return ""
    return page["full_header"] or f"{sys_id}_P{page['p_num']}"


class Through(QObject):
    """See the module docstring. ``rows``: the manuscripts of the viewer's results, in their order; *name*:
    what they are."""

    def __init__(self, listed, rows: list, first: int, total: int, of: str, name: str, page=None, named=None):
        super().__init__()
        self._listed, self.rows, self._first, self._total, self._of = listed, list(rows), first, total, of
        self._name, self._named = name, named      # and as what is ticked here says where it was
        self._page = page                          # the list's page these are, and what it listed (None: the ones ticked)
        self._coming = 0                           # the way the list is turning for the viewer
        self._asks = 0                             # one for each result shown: an answer to an earlier one is late
        self._dialog = None

    @classmethod
    def of_list(cls, listed):
        from desktop.catalog_browse import filters_of
        main = listed.main
        page, named = main._catalog_current_page, listed.named()
        return cls(listed, listed.rows.rows, page * main._CATALOG_PAGE_SIZE, main._catalog_total,
                   tr("{n} of {total} shelfmarks"), named[0], page=(page, filters_of(main)), named=named)

    @classmethod
    def of_ticked(cls, listed):
        rows = list(listed.chosen.rows.values())
        return cls(listed, rows, 0, len(rows), tr("{n} of {total} selected"), tr("The shelfmarks you selected"))

    @classmethod
    def of_one(cls, listed, row: dict, of: tuple):
        """One no longer ticked, of the list *of* that it was ticked in."""
        return cls(listed, [row], 0, 1, tr("{n} of {total} shelfmarks"), of[0], named=of)

    def again(self):
        """The same, for a viewer opened anew: this one goes with the viewer it is on."""
        return type(self)(self._listed, self.rows, self._first, self._total, self._of, self._name, page=self._page,
                          named=self._named)

    def open(self, sys_id: str) -> None:
        at = next((i for i, row in enumerate(self.rows) if row["sys_id"] == sys_id), None)
        if at is not None:
            results = self._results()
            results[at]["raw_header"] = header_of(self._listed.main, sys_id)
            self._listed.main._show_result_dialog(results, at, through=self)

    def _results(self) -> list:
        return [{"display": {"id": row["sys_id"], "shelf": row["shelfmark"], "img": "1"}, "full_text": "", "raw_header": ""}
                for row in self.rows]

    # -- the viewer's

    def attach(self, dialog) -> None:
        """Put the band on *dialog*, which shows one of the manuscripts already."""
        self.setParent(dialog)
        self._dialog = dialog
        self.title = ElidingLabel(self._name)
        self.title.setFont(bold(self.title.font()))
        for label in (self.title, dialog.lbl_res_count):             # made small, the band has no title
            label.setToolTip(self._name)
        self.box = QCheckBox(tr("Select this one"))
        self.box.clicked.connect(self._box_pressed)
        dialog.nav_bar.add(self.box, PINNED, after=dialog.lbl_res_count)
        self.ticked = Selected(self._listed, acts=True)
        dialog.nav_bar.add(self.ticked, PINNED, short_text=None, after=self.box)
        self._strip_rows = Rows(self)
        self._strip_rows.put(self.rows)
        self.strip = Strip(self._listed, self._strip_rows, dialog)
        self.strip.acted.connect(self._strip_pressed)
        self.fold = flat(QPushButton(tr("Hide the images of the list")), "expand_less")
        self.fold.clicked.connect(lambda _checked=False: self._fold())
        self.head = QWidget()
        head = QHBoxLayout(self.head)
        head.setContentsMargins(0, 0, 0, 0)
        head.addWidget(self.title, 1)
        head.addWidget(self.fold)
        dialog.layout().removeWidget(dialog.nav_bar)
        self.band = Panel(self.head, dialog.nav_bar, self.strip, card=True)
        dialog.layout().insertWidget(0, self.band)
        screen = dialog.screen() or self._listed.main.screen()
        kept = (genizah_core.load_app_config() or {}).get(STRIP_KEY)
        self._shown = kept if isinstance(kept, bool) else (screen is None or screen.availableGeometry().height() >= SHORT_SCREEN)
        dialog.btn_compact_toggle.toggled.connect(self._make_small)
        self._make_small(dialog.btn_compact_toggle.isChecked())
        self._listed.chosen.changed.connect(self._say_ticked)
        self._listed.filled.connect(self._page_came)
        self._numbers = shelf._Loads(self._pictured, self)
        dialog.finished.connect(self._closed)
        self._say(dialog.current_result_idx)

    def _make_small(self, compact: bool) -> None:
        self.head.setVisible(not compact)
        self.strip.setVisible(self._shown and not compact)
        self.fold.setText(tr("Hide the images of the list") if self._shown else tr("Show the images of the list"))
        set_icon(self.fold, "expand_less" if self._shown else "expand_more")

    def _fold(self) -> None:
        self._shown = not self._shown
        genizah_core.save_app_config({STRIP_KEY: self._shown})
        self._make_small(self._dialog.btn_compact_toggle.isChecked())

    def shown(self, at: int) -> None:
        """The viewer is about to show its result *at*."""
        if at < len(self.rows):
            self._dialog.all_results[at]["raw_header"] = header_of(self._listed.main, self.rows[at]["sys_id"])
        self._say(at)

    def _pictured(self, ask: int, number) -> None:
        """The number of the image in a result's picture has come; *ask*: when it was asked for."""
        dialog = self._dialog
        if (dialog is not None and ask == self._asks and isinstance(number, int) and number > 1
                and dialog.current_sys_id == self.rows[dialog.current_result_idx]["sys_id"]
                and not dialog.current_internal_idx and not getattr(dialog, "_rd_edit_mode", False)):
            dialog.load_page(target=number)

    def _say(self, at: int) -> None:
        """The place, the strip and the box of result *at*. One past the list's (a shelfmark opened from a
        page of the viewer) keeps the viewer's own words and has no box."""
        self._asks += 1
        if at < len(self.rows):
            self._dialog.lbl_res_count.setText(self._of.format(n=f"{self._first + at + 1:,}", total=f"{self._total:,}"))
            sid, meta = self.rows[at]["sys_id"], self._listed.main.meta_mgr
            self.strip.show_now(sid)
            if not shelf.tile_number(sid):
                self._numbers.request(self._asks, lambda: shelf.read_tile_number(sid, meta))
        self._enable(at)
        self._say_ticked()

    def _enable(self, at: int) -> None:
        dialog, waits = self._dialog, bool(self._coming)
        for by, button in ((-1, dialog.btn_res_prev), (1, dialog.btn_res_next)):
            button.setEnabled(not waits and (0 <= at + by < len(dialog.all_results) or self.goes_on(at + by)))

    def goes_on(self, at: int) -> bool:
        """Whether result *at*, before the first of the page or after its last, is on the list's page
        beside it."""
        if self._page is None or 0 <= at < len(self.rows):
            return False
        there = self._first > 0 if at < 0 else self._first + len(self.rows) < self._total
        return there and self._same_list()

    def _same_list(self) -> bool:
        from desktop.catalog_browse import filters_of
        return filters_of(self._listed.main) == self._page[1]

    def turn(self, by: int) -> None:
        """Turn the list to the page beside this one, and go on there when it comes."""
        if not self._coming:
            self._coming = by
            self._enable(self._dialog.current_result_idx)
            self._listed.main._catalog_turn_page(self._page[0] + by)

    def _page_came(self) -> None:
        by, self._coming = self._coming, 0
        if not by:
            return                                 # the user's own turning: the viewer keeps its page
        main, rows = self._listed.main, self._listed.rows.rows
        if (not rows or not self._same_list() or main._catalog_current_page != self._page[0] + by
                or getattr(self._dialog, "_rd_edit_mode", False)):      # a correction was begun meanwhile
            self._enable(self._dialog.current_result_idx)
            return
        self._page = (main._catalog_current_page, self._page[1])
        self.rows, self._first = list(rows), main._catalog_current_page * main._CATALOG_PAGE_SIZE
        self._strip_rows.put(self.rows)
        self._dialog.all_results = self._results()
        self._dialog.current_result_idx = 0 if by > 0 else len(self.rows) - 1
        self._dialog.load_result_by_index(self._dialog.current_result_idx)

    # -- the ticks

    def _row(self):
        """The manuscript shown: past a result's last image is the next on the shelf, and not the next result."""
        return next((row for row in self.rows if row["sys_id"] == self._dialog.current_sys_id), None)

    def another_shown(self) -> None:
        """The viewer shows another manuscript."""
        self._say_ticked()

    def _say_ticked(self) -> None:
        row = self._row()
        self.ticked.say()
        self.ticked.setVisible(len(self._listed.chosen) > 0)
        self.box.setVisible(row is not None)
        self.box.setChecked(row is not None and row["sys_id"] in self._listed.chosen)

    def _box_pressed(self, on: bool) -> None:
        if self._row() is not None:
            self._listed.chosen.tick([self._row()], on, self._named)

    def _strip_pressed(self, what: str, row: dict) -> None:
        if what == "tick":
            self._listed.chosen.tick([row], row["sys_id"] not in self._listed.chosen, self._named)
            return
        at = next(i for i, one in enumerate(self.rows) if one["sys_id"] == row["sys_id"])
        self._dialog.navigate_results(at - self._dialog.current_result_idx)

    def _closed(self, _code: int) -> None:
        at = self._dialog.current_result_idx
        row = self._row() or (self.rows[at] if 0 <= at < len(self.rows) else None)
        if row is not None:
            self._listed.bring_into_view(row["sys_id"])
