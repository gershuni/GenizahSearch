# -*- coding: utf-8 -*-
"""The pictures of the Community tab: a manuscript's image for a row of the list and for the reading pane.

Finding an image asks the library for the manuscript's list of images, and then for the image; both are done
on threads, at most ``AT_ONCE`` together. The reading pane's come first, then the rows', the last asked for
first (the ones in sight now). What was fetched is kept, up to ``KEPT`` pictures of each size.

A manuscript in several volumes has an image 1 in each, so a picture is known by its volume too
(``Place.volume``). Tests: tests/test_community_tab_qt.py.
"""
from __future__ import annotations

import re
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Optional

from PyQt6.QtCore import QObject, pyqtSignal
from PyQt6.QtGui import QImage, QPixmap
from PyQt6.QtWidgets import QApplication

import desktop.widgets.shelfmark_tree_picker as shelf_picker
from shared.community import Place, volume_of
from shared.shelfmark_tree_details import page_image_urls
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

AT_ONCE = 3
KEPT = 400
#: The widths asked for: a row's square, and the reading pane's picture.
ROW, PANE = 160, 1000


@dataclass(frozen=True)
class Picture:
    """An image of a manuscript, or that there is none now (``pixmap`` None)."""
    pixmap: Optional[QPixmap] = None
    number: int = 0             # which image of the manuscript (of its volume) it is
    total: int = 0              # how many it has; 0 when not known
    settled: bool = True        # False: it could not be fetched now, and may be another time


def find(place: Place, meta: Any, searcher: Any, width: int) -> tuple:
    """``(QImage or None, number, total, settled)`` for *place*. Blocking (network): on a thread."""
    urls = page_image_urls(place.sys_id, meta, width, place.volume_number or 1)
    if not urls:
        return None, place.page or 0, 0, False
    at = place.page - 1 if place.page else shelf_picker._opening_of(place.sys_id, len(urls))
    if place.page and searcher is not None:
        # The index numbers a manuscript's pages by its own images, and names each one's file
        page = searcher.get_browse_page(place.sys_id, p_num=place.page, volume_ie=place.volume or None) or {}
        if page.get('p_num') == place.page:
            file = re.search(r'FL(\d+)', str(page.get('full_header') or ''))
            at = next((i for i, url in enumerate(urls) if file and f'/FL{file[1]}/' in url), at)
    if place.page and at >= len(urls):
        return None, place.page, len(urls), True        # no such image; another under its number would mislead
    at = min(max(0, at), len(urls) - 1)
    image, settled = shelf_picker._load_image(urls[at])
    return image, place.page or at + 1, len(urls), settled


def images_of(place: Place, meta: Any, searcher: Any) -> int:
    """How many images the manuscript of *place* has, or its volume, as Browse numbers them; 0 when not known.
    Where there are several volumes and none is named, the first: each has its own image 1.
    Blocking (the index; network where there is no transcription): on a thread."""
    volume = place.volume or volume_of(place.sys_id, None)

    def page(**which: Any) -> dict:
        return searcher.get_browse_page(place.sys_id, volume_ie=volume or None, **which) or {} if searcher else {}
    pages = page(p_num=1).get('total_pages') or 0
    if not pages:                       # no transcription: the library's list
        return len(page_image_urls(place.sys_id, meta, ROW, place.volume_number or 1))
    return max(pages, page(absolute_index=pages - 1).get('p_num') or 0)     # an image without text has no page


class Pictures(QObject):
    """The tab's pictures. ``ready(key)`` says that one that was asked for has come, that there is none, or that it
    is worth asking for again: ``get`` tells which."""
    ready = pyqtSignal(object)

    def __init__(self, window: Any, parent: Optional[QObject] = None):
        super().__init__(parent)
        self._window = window
        self._kept: dict = {ROW: OrderedDict(), PANE: OrderedDict()}
        self._waiting: OrderedDict = OrderedDict()      # key -> (in the reading pane, its work)
        self._running: dict = {}
        self._gen = 0

    @staticmethod
    def key(what: Any, width: int) -> tuple:
        """A picture's name: *what* is a ``Place``, or a published puzzle's address."""
        return (width, *((what.sys_id, what.volume, what.page) if isinstance(what, Place) else (what,)))

    def get(self, what: Any, width: int = ROW) -> Optional[Picture]:
        """The picture when it is here; else None, and it is fetched (``ready`` says when)."""
        if isinstance(what, Place) and not CORPUS_SYS_ID_RE.fullmatch(what.sys_id or '') or not what:
            return Picture()
        key = self.key(what, width)
        kept = self._kept[width]
        if key in kept:
            kept.move_to_end(key)
            return kept[key]
        if key not in self._running:
            window = self._window
            meta, searcher = getattr(window, 'meta_mgr', None), getattr(window, 'searcher', None)
            if isinstance(what, Place):
                work: Callable[[], tuple] = lambda: find(what, meta, searcher, width)
            else:
                def work() -> tuple:
                    image, settled = shelf_picker._load_image(what)
                    return image, 0, 0, settled
            self._waiting[key] = (width == PANE, work)
            self._waiting.move_to_end(key)
            self._next()
        return None

    def again(self) -> None:
        """Forget what could not be fetched, so that what shows it asks for it again."""
        lost = [key for kept in self._kept.values() for key, picture in kept.items() if not picture.settled]
        for key in lost:
            del self._kept[key[0]][key]
        for key in lost:
            self.ready.emit(key)

    def leave_rows(self) -> None:
        """Drop what waits for rows no longer in sight."""
        for key in [key for key, (pane, _work) in self._waiting.items() if not pane]:
            del self._waiting[key]

    def _next(self) -> None:
        while self._waiting and len(self._running) < AT_ONCE:
            key = next((key for key in reversed(self._waiting) if self._waiting[key][0]), next(reversed(self._waiting)))
            _pane, work = self._waiting.pop(key)
            self._gen += 1
            job = shelf_picker._Job(self._gen, work, parent=QApplication.instance())
            job.key = key
            job.done.connect(self._came)
            job.finished.connect(job.deleteLater)
            self._running[key] = job
            job.start()

    def _came(self, _gen: int, answer: object) -> None:
        key = getattr(self.sender(), 'key', None)
        if key is None or self._running.pop(key, None) is None:
            return
        image, number, total, settled = answer if isinstance(answer, tuple) else (None, 0, 0, False)
        kept = self._kept[key[0]]
        kept[key] = Picture(QPixmap.fromImage(image) if isinstance(image, QImage) else None, number, total, settled)
        while len(kept) > (KEPT if key[0] == ROW else KEPT // 10):
            kept.popitem(last=False)
        self._next()
        self.ready.emit(key)


__all__ = ['AT_ONCE', 'PANE', 'Picture', 'Pictures', 'ROW', 'find', 'images_of']
