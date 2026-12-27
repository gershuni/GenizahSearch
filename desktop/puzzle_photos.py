# -*- coding: utf-8 -*-
"""What is known of the photographs on the Fragment Puzzle's canvas: how large each is and where its lines of
writing are. Asked in a thread of its own, once for each photograph.

An answer belongs to the photograph it was asked of, not to a fragment: one that comes after the fragment shows
another page, or after another puzzle was opened, is that photograph's still and nobody else's.
"""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, NamedTuple, Optional, Sequence

from PyQt6.QtCore import QObject, pyqtSignal

logger = logging.getLogger("genizah." + __name__)


class Photo(NamedTuple):
    """A photograph, as the puzzle names it: NLI's by its id, another library's by its place in its list."""
    sys_id: str
    fl_id: str
    provider: str
    page: int


def photo_of(frag: Any) -> Optional[Photo]:
    """The photograph a fragment shows; None when what it holds does not say."""
    if frag.image_url:
        known = frag.external_provider and frag.page_index >= 0
        return Photo(frag.sys_id, "", frag.external_provider, frag.page_index) if known else None
    digits = "".join(c for c in str(frag.fl_id) if c.isdigit())
    return Photo(frag.sys_id, digits, "", -1) if digits else None


class Photographs(QObject):
    """*asks*: for each thing that can be asked, what answers it, ``answer(photo, images)``, called in the thread.
    *images_of*: the manuscript's list of images, from what the window has; [] while it has none."""

    answered = pyqtSignal(str, object)              # what was asked, of which photograph
    _came = pyqtSignal(str, object, object, bool)

    def __init__(self, asks: dict[str, Callable[[Photo, Sequence[Any]], Any]],
                 images_of: Callable[[Photo], Sequence[Any]], parent: Any = None) -> None:
        super().__init__(parent)
        self._asks, self._images_of = asks, images_of
        self._known: dict[tuple[str, Photo], Any] = {}
        self._asked: set[tuple[str, Photo]] = set()
        self._failed: set[tuple[str, Photo]] = set()
        self.no_lists: set[str] = set()             # the manuscripts whose list of images was asked for and did not come
        self._pool: Optional[ThreadPoolExecutor] = None
        self._came.connect(self._take)

    def ask(self, what: str, photo: Optional[Photo], again: bool = False) -> None:
        """*again*: also what could not be answered before."""
        key = (what, photo)
        if photo is None or key in self._known or key in self._asked or (key in self._failed and not again):
            return
        images = list(self._images_of(photo))
        if not images:                              # asked when the list comes
            if photo.sys_id in self.no_lists:
                self._failed.add(key)
            return
        self._failed.discard(key)
        self._asked.add(key)
        if self._pool is None:
            self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="puzzle-photos")
        self._pool.submit(self._work, what, photo, images)

    def _work(self, what: str, photo: Photo, images: Sequence[Any]) -> None:
        answer, came = None, True
        try:
            answer = self._asks[what](photo, images)
        except Exception:
            logger.warning("puzzle: the %s of a photograph of %s was not read", what, photo.sys_id, exc_info=True)
            came = False
        try:
            self._came.emit(what, photo, answer, came)
        except RuntimeError:                        # the window is gone
            pass

    def _take(self, what: str, photo: Photo, answer: Any, came: bool) -> None:
        key = (what, photo)
        self._asked.discard(key)
        if came:
            self._known[key] = answer
        else:
            self._failed.add(key)
        self.answered.emit(what, photo)

    def no_list(self, sys_id: str, photos: Sequence[Optional[Photo]]) -> None:
        """The manuscript's list of images did not come: these are not to be waited for, nor one that is still to come."""
        self.no_lists.add(sys_id)
        for photo in photos:
            if photo is None or photo.sys_id != sys_id or self._images_of(photo):
                continue
            for what in self._asks:
                if (what, photo) not in self._known:
                    self._failed.add((what, photo))
                    self.answered.emit(what, photo)

    def is_awaited(self, what: str, photo: Optional[Photo]) -> bool:
        return photo is not None and (what, photo) not in self._known and (what, photo) not in self._failed

    def get(self, what: str, photo: Optional[Photo]) -> Any:
        return self._known.get((what, photo))

    def stop(self) -> None:
        """The window closes. It may open again: what was still to be asked is asked then."""
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)
        self._asked.clear()
