# -*- coding: utf-8 -*-
"""One page of a fragment in the Joins Lab: its image over its text, each word's place shown between the two.
The lab's own fragment stands in one such pane, and Compare has two.

``PagePane.open`` reads the page and the fragment's images off the window's thread, the text first (it is on
this computer; the images may ask a library). Under the image stand its page's arrows and the image's own
tools; over the text "#" (line numbers), "Words on image" and the size of the letters.

Everything read carries the number of the page it was asked for: a late answer is dropped, and a replaced
worker is kept until it has finished (``desktop.gui_threads._retire_worker``).

Tests: tests/test_desktop_joins_page_pane.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6.QtCore import QObject, Qt, QThread, pyqtSignal
from PyQt6.QtGui import QPixmap
from PyQt6.QtWidgets import QSplitter, QTextBrowser, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import Group, line
from desktop.gui_threads import _retire_worker
from desktop.image_loader import ImageLoaderThread
from desktop.image_scale import pane_scale
from desktop.joins_marks import page_html
from desktop.joins_parts import column, flat_button, light_or_dark_turned, ltr, quiet, toggle, tones
from desktop.joins_workers import later_volume, library_picture, own_page, show_picture
from desktop.page_versions import PageVersions
from desktop.reading_desk_images import full_image_url, image_tools
from desktop.viewers import FullscreenImageWindow, ZoomableScrollArea, detect_external_provider
from desktop.widgets.line_number_text_edit import (
    apply_line_numbered_text, is_line_numbers_enabled, refresh_visibility, set_line_numbers_enabled,
)
from desktop.word_places import PaneText, WordPlaces, on_when_unset, page_index
from genizah_core import (
    CURRENT_LANG, get_logger, get_volumes_for_sys_id, load_app_config, resolve_volume_suffix, save_app_config, tr,
)
from shared import nli_circuit_breaker
from shared.library_images import image_place, oxford_page_image, page_count

logger = get_logger(__name__)

#: The size of the lab's texts, in points, kept in config.pkl: narrow panes, so smaller than Browse's.
TEXT_PT_KEY = "joins_lab_text_pt"
TEXT_PT, LEAST_PT, MOST_PT = 12, 8, 32


class _TextSize(QObject):
    """One size for every pane of the lab; ``changed`` when a button of any of them sets it."""

    changed = pyqtSignal(int)

    def value(self) -> int:
        try:
            return max(LEAST_PT, min(MOST_PT, int((load_app_config() or {}).get(TEXT_PT_KEY, TEXT_PT))))
        except Exception:  # noqa: BLE001 - an unreadable setting: the default
            return TEXT_PT

    def step(self, by: int) -> None:
        size = max(LEAST_PT, min(MOST_PT, self.value() + by))
        try:
            save_app_config({TEXT_PT_KEY: size})
        except Exception:  # noqa: BLE001 - not kept, but shown
            logger.warning("Could not save the Joins Lab text size", exc_info=True)
        self.changed.emit(size)


_text_size: Optional[_TextSize] = None


def text_size() -> _TextSize:
    global _text_size
    if _text_size is None:
        _text_size = _TextSize()
    return _text_size


def align_text(browser: Any, rtl: bool = True) -> None:
    """Every line of a transcription at the right edge (*rtl* False, an English translation's: the left),
    whatever the window's own direction."""
    from PyQt6.QtGui import QTextBlockFormat, QTextCursor
    cursor = QTextCursor(browser.document())
    cursor.select(QTextCursor.SelectionType.Document)
    form = QTextBlockFormat()
    form.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
    form.setAlignment((Qt.AlignmentFlag.AlignRight if rtl else Qt.AlignmentFlag.AlignLeft) | Qt.AlignmentFlag.AlignAbsolute)
    cursor.mergeBlockFormat(form)


class PageReader(QThread):
    """A page's text, then (*images_too*) what is known of the fragment and its images."""

    text_ready = pyqtSignal(object)      # joins_workers.own_page's dict, {} when it failed
    images_ready = pyqtSignal(object)    # meta_mgr.enrich_metadata's dict, {} when it failed

    def __init__(self, searcher: Any, meta_mgr: Any, sys_id: str, page: int, images_too: bool, volume: str = "") -> None:
        super().__init__()
        self._searcher, self._meta_mgr, self._sys_id, self._page = searcher, meta_mgr, sys_id, page
        self._images_too, self._volume = images_too, volume
        self._cancel = False

    def cancel(self) -> None:
        self._cancel = True

    def run(self) -> None:
        try:
            there = own_page(self._searcher, self._sys_id, self._page, self._volume)
        except Exception:  # noqa: BLE001 - a page with no text, never a crash
            there = {}
        if self._cancel:
            return
        self.text_ready.emit(there)
        if not self._images_too:
            return
        try:
            later = {"suffix": resolve_volume_suffix(self._sys_id, self._volume)} if self._volume else {}
            meta = self._meta_mgr.enrich_metadata(self._sys_id, **later) or {}
        except Exception:  # noqa: BLE001
            meta = {}
        if not self._cancel:
            self.images_ready.emit(meta)


class PagePane(QWidget):
    """The pane. *wb*: the lab's window (``searcher``, ``meta_mgr``, ``_app``). *find(text, page)*: the spans of the
    words found on the page, marked in the text. ``text`` is the version on show; ``lines`` is the same, unless that is
    a translation, whose lines are not the page's: then the version before it. ``version``: whose they are
    (``PageVersions.on_show``)."""

    #: The page on show has been read, or another version of it is on show: (page, how many pages, ``lines``, the
    #: name of their version).
    text_shown = pyqtSignal(int, int, str, str)
    #: What is known of the fragment has come (``meta_mgr``'s entry).
    known = pyqtSignal(object)
    #: The reader turned to another page.
    turned = pyqtSignal(int)
    #: For ``WordPlaces``: another image, or none.
    images_changed = pyqtSignal()

    def __init__(self, wb: Any, find: Optional[Callable[[str, int], list]] = None) -> None:
        super().__init__()
        self._wb, self._find = wb, find
        self.sys_id, self.page, self.pages = "", 1, 0
        self.volume = ""                            # ``joins_workers.volume_of``
        self.text = self.lines = ""
        self.version: dict = {}
        self.meta: dict = {}
        self.images: list = []
        self._whose: Optional[str] = None
        self._shown_whose: Optional[str] = None     # of the image on show: another's may stand in for it
        self._turn = 0
        self._rtl = True
        self._reader: Optional[PageReader] = None
        self._loader: Optional[ImageLoaderThread] = None
        self._full: Optional[QPixmap] = None
        self.waiting = False                        # for the page's image
        self._fullscreen: Any = None

        self.scroll_area = ZoomableScrollArea()       # the name WordPlaces and the fullscreen window read
        self.scroll_area.setMinimumHeight(120)
        he = CURRENT_LANG == "he"
        self.back = flat_button("", "chevron_right" if he else "chevron_left", lambda: self.step(-1), tip=tr("Previous page"))
        self.next = flat_button("", "chevron_left" if he else "chevron_right", lambda: self.step(1), tip=tr("Next page"))
        self.where = quiet()
        self.tools = image_tools(self.scroll_area)
        self.tools.add_widget(flat_button("", "fullscreen", self.open_fullscreen, tip=tr("Fullscreen")))
        self.foot = line(Group(self.back, self.where, self.next, gap=1), after=(self.tools,))

        self.browser = QTextBrowser()
        self.browser.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.numbers = toggle("#", on=is_line_numbers_enabled(), tip=tr("Toggle line numbers"))
        self.numbers.setAccessibleName(tr("Toggle line numbers"))
        self.numbers.clicked.connect(self._numbers_switched)
        on_when_unset()
        self.places = WordPlaces(self.browser, self, self._key, self)
        theme.set_role(self.places.button, theme.TOGGLE_ROLE, narrow=True)
        self.smaller = flat_button("\u200eA\u2212\u200e", clicked=lambda: text_size().step(-1), tip=tr("Smaller text"), name=tr("Smaller text"))
        self.larger = flat_button("\u200eA+\u200e", clicked=lambda: text_size().step(1), tip=tr("Larger text"), name=tr("Larger text"))
        self.versions = PageVersions(getattr(wb, "_app", None), (lambda text: find(text, self.page)) if find else None, self)
        self.versions.chosen.connect(self._version_chosen)
        # What a narrow pane sends to a second line is the image's: the two letters never stand there alone.
        self._text_tools = (Group(self.numbers, self.smaller, self.larger, gap=2),
                            Group(self.places.button))
        self.head = line(Group(self.versions.combo, self.versions.legend, gap=4), self._text_tools[0],
                         after=(self._text_tools[1],))
        text_size().changed.connect(self._size_changed)
        self._size_changed(text_size().value())

        self.split = QSplitter(Qt.Orientation.Vertical)
        self.split.setChildrenCollapsible(False)
        self.split.addWidget(column((self.scroll_area, 1), self.foot, gap=2))
        self.lower = column(self.head, (self.browser, 1), gap=3)
        self.split.addWidget(self.lower)
        self.split.setSizes([330, 240])
        self.split.setStretchFactor(0, 3)
        self.split.setStretchFactor(1, 2)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(self.split)
        self.image_scale = pane_scale(self)         # the scale bar and Measure; None while they are off
        self._show_where()

    # -- which page -----------------------------------------------------------------------------

    @property
    def current_idx(self) -> int:           # read by the fullscreen window, with active_list
        return self.page - 1

    @property
    def active_list(self) -> list:
        return [None] * max(self.pages, 1)

    def open(self, sys_id: str, page: int = 1, volume: str = "") -> None:
        """Show a page of a fragment, its first or another's."""
        other = (sys_id, volume) != (self.sys_id, self.volume)
        self.sys_id, self.volume, self.page = sys_id, volume, max(1, int(page or 1))
        if other:
            self.meta, self.images, self._whose, self.pages = {}, [], None, 0
        self._read(images_too=other or not self.images)

    def close_page(self) -> None:
        """No page on show."""
        self._drop_workers()
        self.sys_id, self.volume, self.page, self.pages, self.text, self.lines, self.version = "", "", 1, 0, "", "", {}
        self.meta, self.images, self._whose, self._full, self.waiting = {}, [], None, None, False
        self.scroll_area.set_image(None)
        self.browser.clear()
        self._show_where()

    def step(self, by: int) -> None:
        page = self.page + by
        if not self.sys_id or page < 1 or (self.pages and page > self.pages):
            return
        self.page = page
        self._read(images_too=not self.images)
        self.turned.emit(page)

    def _read(self, images_too: bool) -> None:
        self._drop_workers()
        self._turn += 1
        turn = self._turn
        self._full, self.waiting = None, True
        self.scroll_area.set_image(None)
        self.scroll_area.set_status_message(tr("Loading..."))
        self.show_text("")                          # the last page's never stands under this one's number
        self._show_where()
        reader = self._reader = PageReader(self._wb.searcher, self._wb.meta_mgr, self.sys_id, self.page, images_too, self.volume)
        reader.text_ready.connect(lambda there, t=turn: self._text_came(t, there))
        reader.images_ready.connect(lambda meta, t=turn: self._images_came(t, meta))
        reader.start()
        if not images_too:
            self._load_image()

    def _drop_workers(self) -> None:
        self._turn += 1
        self.versions.close()
        _retire_worker(self._reader, "text_ready", "images_ready")
        _retire_worker(self._loader, "image_loaded", "load_failed")
        self._reader = self._loader = None

    def stop(self) -> None:
        """The window is closing."""
        self._drop_workers()
        self.places.stop()
        if self.image_scale is not None:
            self.image_scale.stop()

    # -- what was read ----------------------------------------------------------------------------

    def _text_came(self, turn: int, there: dict) -> None:
        if turn != self._turn:
            return
        self.pages = max(self.pages, int(there.get("total_pages") or 0))
        self.show_text(*self.versions.open(self.sys_id, self.page, there))
        self._show_where()
        self._tell_lines()

    def _version_chosen(self, text: str, rtl: bool) -> None:
        self.show_text(text, rtl)
        self._tell_lines()

    def _tell_lines(self) -> None:
        if not self.versions.is_translation():
            self.lines, self.version = self.text, self.versions.on_show()
        self.text_shown.emit(self.page, self.pages, self.lines, self.version.get("name") or "")

    def _images_came(self, turn: int, meta: dict) -> None:
        if turn != self._turn:
            return
        if later_volume(self.sys_id, self.volume):      # the library's list is counted from the first volume
            meta = {**meta, "images": meta.get("images_nli") or [], "images_ext": []}
        self.meta = meta
        self.images = meta.get("images") or []
        # "images" is the library's own list where there is one, else NLI's; NLI's also where the library's does
        # not match the pages, and "images_ext" still holds it.
        nli = not meta.get("images_ext") or self.images == meta.get("images_nli")
        self._whose = ("nli" if nli else detect_external_provider(meta)) if self.images else None
        known = self.pages
        self.pages = max(self.pages, page_count(self.sys_id, self.images, self._whose))
        self._show_where()
        if self.pages != known:             # a page may have an image and no text
            self._tell_lines()
        self.known.emit(meta)
        self._load_image()

    def show_text(self, text: str, rtl: bool = True) -> None:
        self.text, self._rtl = text, rtl
        spans = self._find(text, self.page) if self._find is not None and text else []
        self.browser.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
        apply_line_numbered_text(self.browser, page_html(text, spans, tones(self), rtl), source_text=text, is_html=True)
        align_text(self.browser, rtl)
        placed = text and not self.versions.is_translation() and not get_volumes_for_sys_id(self.sys_id)
        self.places.show_texts([PaneText(text, [self._key()])] if placed else [],
                               self._image_of, lambda move: move(), self)

    def redraw_text(self) -> None:
        """The same text, its found words marked anew."""
        self.show_text(self.text, self._rtl)

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().changeEvent(event)
        if light_or_dark_turned(self, event) and self.text:
            self.redraw_text()              # its found words are marked in the window's colours

    def _image_urls(self) -> tuple[str, str]:
        """The page's image (in the library's list where there is one: it may count its images otherwise), and
        the National Library's; '' for one there is not."""
        def url(images: list, at: Optional[int]) -> str:
            there = at is not None and 0 <= at < len(images)
            return full_image_url((images[at] or {}).get("url") or "") if there else ""
        nli = url(self.meta.get("images_nli") or [], self.page - 1)
        try:
            if self._whose == "oxford":         # its list is of the whole part, not of this leaf
                return oxford_page_image(self._wb.meta_mgr, self.sys_id, self.page), nli
            return url(self.images, image_place(self.sys_id, self.page, self.images, self._whose)), nli
        except Exception:  # noqa: BLE001 - the National Library's, if any
            logger.warning("Could not tell the image of page %s of %s", self.page, self.sys_id, exc_info=True)
            return "", nli

    def _load_image(self) -> None:
        turn = self._turn
        own, nli = self._image_urls()
        first = own or nli
        # Each stands in for the other when it does not load.
        other = (library_picture(self._wb.meta_mgr, self.sys_id, self.page, 2000, self.volume)
                 if first == nli or self._whose == "nli" else lambda: nli)
        self._shown_whose = self._whose if own else "nli"
        loader = self._loader = ImageLoaderThread(first, other)
        show_picture(loader, lambda image, down, t=turn: self._image_came(t, image, down),
                     not nli and nli_circuit_breaker.is_failing())
        loader.start()

    def _image_came(self, turn: int, image: Any, down: bool = False) -> None:
        """The page's image, or None: there is none, or (*down*) a library's server did not give it."""
        if turn != self._turn:
            return
        if image is None:
            self._image_missing(tr("The library's image server is not answering." if down else "No image"))
            return
        if getattr(self._loader, "used_instead", False):
            self._shown_whose = None if self._shown_whose == "nli" else "nli"
        self._full = QPixmap.fromImage(image)
        self.scroll_area.set_image(self._full)
        self.waiting = False
        self.images_changed.emit()
        self._show_in_fullscreen()

    def _image_missing(self, why: str) -> None:
        self._full, self.waiting = None, False
        self.scroll_area.set_image(None)
        self.scroll_area.set_status_message(why)
        self.images_changed.emit()
        self._show_in_fullscreen(why)

    def _show_in_fullscreen(self, why: str = "") -> None:
        """This page's image there too, or *why* there is none."""
        window = self._fullscreen
        if window is not None:
            try:
                window.set_image(self._full) if self._full is not None else window.set_no_image(why)
            except RuntimeError:            # it was closed
                self._fullscreen = None

    # -- the words' places ---------------------------------------------------------------------------

    def _key(self) -> tuple:
        return self.sys_id, self.volume or None, self.page

    def _image_of(self, page: tuple) -> Optional[tuple]:
        if page != self._key():
            return None
        if self._full is None:
            return None, None
        whose = self._shown_whose
        images = self.images if whose == self._whose else self.meta.get("images_nli") or []
        return self.scroll_area, whose if page_index(self.sys_id, self.page, images, whose) is not None else None

    # -- the buttons ---------------------------------------------------------------------------------

    def _show_where(self) -> None:
        self.where.setText(ltr(f"{self.page}/{self.pages}") if self.pages else "")
        self.back.setEnabled(bool(self.sys_id) and self.page > 1)
        self.next.setEnabled(bool(self.sys_id) and self.page < self.pages)

    def _numbers_switched(self) -> None:
        set_line_numbers_enabled(self.numbers.isChecked())
        refresh_visibility(self.browser)

    def _size_changed(self, size: int) -> None:
        font = self.browser.font()
        font.setPointSize(size)
        self.browser.setFont(font)
        self.smaller.setEnabled(size > LEAST_PT)
        self.larger.setEnabled(size < MOST_PT)
        refresh_visibility(self.browser)

    def give_image(self, pixels: int) -> None:
        """So many pixels more for the image and what is under it, from the text's side."""
        above, below = self.split.sizes()
        self.split.setSizes([above + pixels, below - pixels])

    def set_text_visible(self, on: bool) -> None:
        """Without the text the image has its room, and the list of versions stands under it."""
        for tools in self._text_tools:
            tools.setVisible(on)
        self.lower.layout().insertWidget(0, self.head) if on else self.layout().addWidget(self.head)
        self.head.show()                    # Qt hides what is moved to another parent
        self.lower.setVisible(on)

    def open_fullscreen(self) -> None:
        if self._full is None:
            return
        self._fullscreen = FullscreenImageWindow(self._full, parent_viewer=self)
        self._fullscreen.page_changed.connect(self.step)
        self._fullscreen.showFullScreen()


__all__ = ["PagePane", "PageReader", "align_text", "text_size"]
