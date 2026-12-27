# -*- coding: utf-8 -*-
"""The desktop Joins Lab with images in it, for the tests of what is measured on them: the real window and the real
Compare, drawn hidden, over photographs of drawn "writing" whose sizes and lines the test gives.

``World.sizes`` and ``World.written``: by a manuscript's number (``joins_lab_desktop.sid``), the photograph's size and
its page of lines; a number that is not there is not known.
"""
from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import numpy as np

from joins_lab_desktop import candidate, english, make_lab, opened, show, sid
from shared.image_scale import PhotoSize
from shared.line_measure import Block, Line, Page
from shared.word_positions_service import PageLines

OWN, SCRAP, OTHER, BARE = 1, 2, 3, 4        # the lab's fragment, a scrap of the same leaf, another leaf, one with nothing known
LEAF_PX, SCRAP_PX = (1200, 1500), (900, 600)
LEAF_MM, SCRAP_MM = PhotoSize(240.0, 300.0), PhotoSize(90.0, 60.0)      # 5 and 10 pixels to the millimetre


def page_of_lines(tops, left: float, right: float, slope: float = 0.0) -> Page:
    """Straight lines of writing from *left* to *right* at these heights, in shares of the image's width."""
    long, places = right - left, [0, 0.25, 0.5, 0.75, 1]
    lines = tuple(Line(tuple((left + long * at, y + slope * long * at) for at in places), 0.024, long, 0, n + 1, None)
                  for n, y in enumerate(tops))
    return Page(lines, (Block(len(tops), 0.08, long, tops[-1] - tops[0]),))


def picture(size, page: Page, turned: bool = False) -> Any:
    """An image of *size* with rows of "letters" where *page* has its lines."""
    from PyQt6.QtGui import QImage
    wide, high = size
    grey = np.full((high, wide), 205, np.uint8)
    grey[:, :4] = grey[:, -4:] = grey[:4] = grey[-4:] = 120
    tall = max(8, round(0.016 * wide))
    for line in page.lines:
        (x0, y0), (x1, y1) = line.middle[0], line.middle[-1]
        for x in range(round(x0 * wide), round(x1 * wide)):
            at, middle = x % tall, (y0 + (y1 - y0) * (x / wide - x0) / (x1 - x0)) * wide
            top = round(middle - tall / 2)
            if at < tall * 0.3:
                grey[top:top + tall, x] = 40
            elif at < tall * 0.75:
                grey[top:top + tall // 5, x] = grey[top + tall - tall // 5:top + tall, x] = 40
    if turned:
        grey = grey[::-1, ::-1].copy()
    return QImage(grey.tobytes(), wide, high, wide, QImage.Format.Format_Grayscale8).copy().convertToFormat(QImage.Format.Format_RGB32)


LEAF_LINES = page_of_lines([0.2 + 0.05 * n for n in range(12)], 0.12, 0.8)
SCRAP_LINES = page_of_lines([0.1 + 0.1333 * n for n in range(4)], 0.2, 0.9)


class World:
    def __init__(self) -> None:
        self.settings: dict = {}
        self.sizes = {OWN: LEAF_MM, SCRAP: SCRAP_MM, OTHER: LEAF_MM}
        self.written = {OWN: LEAF_LINES, SCRAP: SCRAP_LINES, OTHER: LEAF_LINES}
        self.pixels = {SCRAP: SCRAP_PX}
        self.provider = "nli"               # whose image the lines were found on
        self.asked: list = []               # the pages whose lines were asked for
        self.sized: list = []               # and those whose size was

    def image(self, n: int, turned: bool = False) -> Any:
        return picture(self.pixels.get(n, LEAF_PX), self.written.get(n, LEAF_LINES), turned)

    # what desktop/image_scale.py asks
    def size(self, sys_id: str, p_num: int, _total: int, *, volume_suffix: int) -> Any:
        self.sized.append((int(sys_id[2:]), p_num))
        return self.sizes.get(int(sys_id[2:]))

    # as the file of the lines' places
    def is_available(self) -> bool:
        return True

    def lines(self, sys_id: str, _volume: Any, p_num: int) -> list:
        n = int(sys_id[2:])
        self.asked.append((n, p_num))
        wide, high = self.pixels.get(n, LEAF_PX)
        return [PageLines(self.provider, wide / high, self.written[n])] if n in self.written else []

    def overlays(self, *_asked: Any) -> list:
        return []


def make_world(monkeypatch, scale: str = "1", places: str = "1", lang: str = "en") -> World:
    """The switches on, a file of places and settings of the test's own."""
    import genizah_core
    from desktop import image_measure, image_scale, puzzle_line_guides, word_places
    from shared import word_positions_service
    english(monkeypatch, lang)
    out = World()
    monkeypatch.setattr(genizah_core, "load_app_config", lambda: dict(out.settings))
    monkeypatch.setattr(genizah_core, "save_app_config", out.settings.update)
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", scale)
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", places)
    monkeypatch.setattr(word_positions_service, "_on_when_unset", False)
    monkeypatch.setattr(image_scale, "page_photo_size", out.size)
    monkeypatch.setattr(image_scale, "get_volumes_for_sys_id", lambda _sid: [])
    monkeypatch.setattr(image_scale, "_by_hand", None)
    monkeypatch.setattr(image_measure, "page_writing", lambda *_a, **_k: [])
    for module in (image_measure, word_places, puzzle_line_guides):
        monkeypatch.setattr(module, "file_is_here", lambda: True)
        if hasattr(module, "get_word_positions_service"):
            monkeypatch.setattr(module, "get_word_positions_service", lambda: out)
    return out


def arrive(world: World, pages: Any, made: dict, image: Any = None, text: str = "", count: int = 3) -> None:
    """The page that *pages* (a ``PagePane``) waits for comes, with its image (*image*: another one)."""
    n, first = int(pages.sys_id[2:]), 500 + 10 * int(pages.sys_id[2:])
    pages._reader.text_ready.emit({"text": text, "total_pages": count})
    pages._reader.images_ready.emit({"images": [{"url": f"https://iiif.nli.org.il/IIIFv21/FL{first + at}"} for at in range(count)]})
    send(pages, image if image is not None else world.image(n))


def send(pages: Any, image: Any) -> None:
    """The image alone (None: there is none)."""
    first = 500 + 10 * int(pages.sys_id[2:])
    pages._loader.url = f"https://iiif.nli.org.il/IIIFv21/FL{first + pages.page - 1}/full/2000,/0/default.jpg"
    pages._loader.image_loaded.emit(image) if image is not None else pages._loader.load_failed.emit()


def lab_with(monkeypatch, *results: int) -> Any:
    """The lab on ``OWN``, with these results of a search."""
    from PyQt6.QtCore import Qt
    lab = make_lab(monkeypatch)
    lab.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    lab.set_anchor(opened(OWN))
    show(lab.pane, [candidate(n) for n in results])
    return lab


def settle(milliseconds: int = 40) -> None:
    from PyQt6.QtTest import QTest
    QTest.qWait(milliseconds)


def host(pages: Any) -> SimpleNamespace:
    """One image, for the helpers that press and drag on it."""
    return SimpleNamespace(pages=pages, view=pages.scroll_area, scale=pages.image_scale, measure=pages.image_scale.tools[0])


__all__ = ["BARE", "LEAF_LINES", "LEAF_MM", "OTHER", "OWN", "SCRAP", "SCRAP_LINES", "SCRAP_MM", "World", "arrive", "host",
           "lab_with", "make_world", "page_of_lines", "picture", "replace", "send", "settle", "sid"]
