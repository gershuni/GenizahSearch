# -*- coding: utf-8 -*-
"""What is known about the manuscript open in Browse: the pane of ``desktop/info_pane.py`` beside its text.

It was in five buttons of two bars, four of which opened windows. One button of the page bar, Info, opens and
closes the pane, which stays as the reader left it (``INFO_KEY``), also the next time the program runs. It is
between Text and Image, which show and hide those two, as in the Manuscript Viewer: one at least is in sight, the
text if no other.

The text and the pane share one part of ``browse_splitter``: the lists, the text, the image and what comes in the
image's place (the Reading Desk's images, All pages') keep their places in it. The pane is away, and comes back,
while there is no one manuscript to speak of: nothing is open, a file of My Library is, or the Reading Desk.
Where the window has no room for all three it takes the image's place, until it is closed, the window is wider,
or the reader asks for the image.

Tests: tests/test_desktop_browse_info_qt.py.
"""
from __future__ import annotations

from typing import Any, Optional

from PyQt6.QtCore import QEvent, QObject, Qt
from PyQt6.QtWidgets import QPushButton, QSplitter, QWidget

from desktop.catalog_in_info import CatalogInInfo
from desktop.info_pane import PANE_LETTERS, InfoPane
from desktop.widgets.icons import set_icon
from genizah_core import load_app_config, save_app_config, tr
from shared import codex_contents

#: Where it is kept whether the info was left open in Browse.
INFO_KEY = "browse_info_pane"
#: The part of the room of the text and the image that it takes when it first opens.
SHARE = 0.32
#: The image's part of the room it shares with the text.
IMAGE = 0.42


class BrowseInfo(QObject):
    """The pane, its place and its button in *win*'s Browse, and the text's own (*text* is its pane)."""

    #: Why the pane is away whatever its button says (``away``).
    IDLE, FILE, DESK = "nothing is open", "a file of My Library", "the Reading Desk"

    def __init__(self, win: Any, text: QWidget) -> None:
        super().__init__(win.browse_splitter)
        self._win, self._text = win, text
        self.pane = InfoPane(follow=self._follow, compare=self._compare,
                             contents=lambda sys_id, record: codex_contents.ask(win.meta_mgr, sys_id, record))
        self.pane.setVisible(False)
        self.side = QSplitter(Qt.Orientation.Horizontal)
        for part in (text, self.pane):
            self.side.addWidget(part)
            self.side.setCollapsible(self.side.indexOf(part), False)
            self.side.setStretchFactor(self.side.indexOf(part), 1)
        self._away = {self.IDLE}
        self._share, self._image = SHARE, IMAGE
        self._gave_way = False                   # it has the image's place
        win.btn_b_toggle_text = button = QPushButton(tr("Text"))
        set_icon(button, "description")
        button.setCheckable(True)
        button.setChecked(True)
        button.toggled.connect(self._text_toggled)
        win.btn_b_ext_info.setChecked(bool(load_app_config().get(INFO_KEY, False)))
        win.btn_b_ext_info.toggled.connect(self._toggled)
        win.btn_b_toggle_img.clicked.connect(self._image_asked)
        win.btn_b_toggle_img.toggled.connect(self._one_at_least)
        self.catalog = CatalogInInfo(self.pane, win.btn_b_ext_info, win._fill_browse_found, win)
        for splitter in (win.browse_splitter, self.side):
            splitter.splitterMoved.connect(self._moved)
        win.browse_splitter.installEventFilter(self)

    # -- what is known ------------------------------------------------------------------------------

    def manuscript(self, sys_id: Optional[str]) -> None:
        """A manuscript is being opened: what was known of the last one goes at once."""
        self.pane.show_manuscript(sys_id)
        self.away(self.FILE, False)

    def page(self, sys_id: Optional[str], page: int, pages: int) -> None:
        """The page on screen. The arrows show the first page of the next manuscript before anything else is
        known of it."""
        self.pane.show_manuscript(sys_id)
        self.pane.show_page(page, pages, self._win.current_browse_volume_ie)

    def record(self, sys_id: str, title: str, meta: dict, part_id: Optional[str], part: Optional[dict]) -> None:
        """Its catalogue record has arrived, and the Oxford part it is in."""
        self.pane.show_manuscript(sys_id)
        name = self._win.meta_mgr.codico_mgr.get_part_display_name(part_id) if part else ""
        self.pane.add(sys_id, title=title or "", meta=meta, part=part, part_name=name)
        self.fit()

    # -- shown or not ---------------------------------------------------------------------------------

    def away(self, why: str, gone: bool) -> None:
        """There is no one manuscript to speak of (*gone*), for the reason *why*; or that reason is over."""
        (self._away.add if gone else self._away.discard)(why)
        if self._away:
            self.pane.setVisible(False)
            if why == self.FILE:
                self._gave_way = False               # a file says itself whether it has an image
        elif self._win.btn_b_ext_info.isChecked():
            self._open()
        self._one_at_least()
        self._place_text()

    def show_text(self) -> None:
        """Something is to be read or found in the text: it is back, if it was hidden."""
        self._win.btn_b_toggle_text.setChecked(True)

    def _text_toggled(self, shown: bool) -> None:
        if shown:
            self.fit()                               # the image goes first: three panes would widen the window
        else:
            self._one_at_least()
        self._place_text()
        self.fit()

    def _one_at_least(self, *_shown) -> None:
        """The text is back when neither the image nor the info is in sight."""
        win = self._win
        if not win.btn_b_toggle_img.isChecked() and (self._away or not win.btn_b_ext_info.isChecked()):
            self.show_text()

    def _place_text(self) -> None:
        """The text in sight or not, as its button says; Browse's empty page and the Reading Desk need its pane."""
        shown = self._win.btn_b_toggle_text.isChecked() or bool(self._away & {self.IDLE, self.DESK})
        changed = self._text.isHidden() == shown
        self._text.setVisible(shown)
        self.side.setVisible(shown or not self.pane.isHidden())
        if changed:
            self._arrange()

    def _toggled(self, shown: bool) -> None:
        if not self.catalog.pressing:                # a Catalog result opens it without the reader
            save_app_config({INFO_KEY: bool(shown)})
        if self._away:
            return
        if shown:
            self._open()
        elif not self.pane.isHidden():
            self.pane.setVisible(False)
            if self._gave_way:
                self._show_image(True)
            self._one_at_least()
            self._place_text()
            self._arrange()

    def _open(self) -> None:
        if self.pane.isHidden():
            if self.narrow():
                self.fit()                           # the image goes first: three panes would widen the window
            self.pane.setVisible(True)
            self.side.setVisible(True)
            self._arrange()
        self.fit()

    # -- room -------------------------------------------------------------------------------------------

    def narrow(self) -> bool:
        splitter = self._win.browse_splitter
        room = splitter.width() - splitter.sizes()[0]        # without the lists
        panes = 3 if self._win.btn_b_toggle_text.isChecked() else 2
        return room < panes * PANE_LETTERS * splitter.fontMetrics().averageCharWidth()

    def fit(self) -> None:
        """The image gives its place to the info where there is no room for both, and has it back where there is."""
        if self._away or not self._win.btn_b_ext_info.isChecked():
            return
        if self.narrow():
            if self._win.btn_b_toggle_img.isChecked():
                self._show_image(False)
                self._gave_way = True
        elif self._gave_way:
            self._show_image(True)
            self._arrange()

    def _show_image(self, shown: bool) -> None:
        self._gave_way = False
        self._win.btn_b_toggle_img.setChecked(shown)
        self._win._browse_show_image_side()

    def _arrange(self) -> None:
        """The room, to the text, the info and the image as the reader last divided it. An image out of sight has
        its part too, which the others use meanwhile: with none, it would come back with no width."""
        lists, *others = self._win.browse_splitter.sizes()
        room = sum(others)
        info = 0 if self.pane.isHidden() else round(room * self._share)
        image = room - info if self._text.isHidden() else round((room - info) * self._image)
        self._win.browse_splitter.setSizes([lists, room - image] + [image] * (len(others) - 1))
        if info:
            self.side.setSizes([sum(self.side.sizes()) - info, info])

    def _moved(self, *_at) -> None:
        """The reader moved an edge."""
        (text, info), image = self.side.sizes(), sum(self._win.browse_splitter.sizes()[2:])
        if text and info:
            self._share = info / (text + info + image)
        if text and image:
            self._image = image / (text + image)

    def _image_asked(self, shown: bool) -> None:
        """The reader asked for the image: in a narrow window it takes its place back from the info."""
        self._gave_way = False
        if self.pane.isHidden():
            return
        if shown and self.narrow():
            self._win.btn_b_ext_info.setChecked(False)
        else:
            self._arrange()

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.Resize and watched.isVisible():
            self.fit()
        return super().eventFilter(watched, event)

    # -- links ------------------------------------------------------------------------------------------

    def _follow(self, kind: str, value: str) -> None:
        follow(self._win, kind, value)

    def _compare(self, detail: dict) -> None:
        compare(self._win, self._win.current_browse_sid or '', detail)


def follow(win: Any, kind: str, value: str) -> None:
    """A tag, a domain or an author pressed in Info."""
    if kind == "tag":
        win._search_by_pgp_tag(value)
    else:
        win._navigate_to_catalog_browse(**{kind: value})


def compare(win: Any, sys_id: str, detail: dict) -> None:
    """The catalogues side by side."""
    win._emit_feature_opened(dialog_name='fjms_catalog')
    from desktop.dialogs_scholarly import FjmsCatalogDialog
    FjmsCatalogDialog(detail, sys_id=sys_id, shelfmark=win.meta_mgr.get_meta_for_id(sys_id)[0] if sys_id else '',
                      parent=win).exec()
