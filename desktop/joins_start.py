# -*- coding: utf-8 -*-
"""The Joins Lab with no fragment open: what it is for, four torn fragments to try it on, and the manuscripts
seen last. The fragments and the words are the website's (web/pages/joins_ways.py).

Tests: tests/test_desktop_joins_fragment.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QFrame, QGridLayout, QScrollArea, QSizePolicy, QVBoxLayout, QWidget

from desktop.joins_parts import Card, Muted, Picture, column, drop_all, ltr, strong, tones, wrapping
from genizah_core import tr

#: Fragments whose other piece is missing: (shelfmark, sys_id, what it is).
EXAMPLES = (
    ("T-S NS 157.175", "990051536030205171", "A leaf of the Passover Haggadah, the ends of its lines missing"),
    ("T-S 10J8.5", "990051236690205171", "A testimony in court, its left half missing"),
    ("T-S NS J419", "990051753600205171", "A letter from Alexandria, its right side torn away"),
    ("T-S 8J23.6", "990051229800205171", "A Gaon's letter: one piece found, the rest still missing"),
)
#: The least a tile is wide, and how high its picture stands.
EXAMPLE, RECENT = (250, 300), (210, 176)
#: How many seen last are shown: one line of them.
MOST_RECENT = 5


class Tile(Card):
    """A fragment to open: its picture over its shelfmark and a line of what it is."""

    def __init__(self, sys_id: str, shelfmark: str, note: str, height: int, opened: Callable[[str, str], None]) -> None:
        super().__init__()
        self.sys_id, self.shelfmark = sys_id, shelfmark
        self._opened = opened
        self.picture = Picture(height=height, cover=True)
        name = strong(ltr(shelfmark))
        self.note = Muted(note)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(1, 1, 1, 8)
        layout.setSpacing(4)
        layout.addWidget(self.picture)
        layout.addWidget(column(name, self.note, gap=4, margins=(8, 0, 8, 0)))
        layout.addStretch()
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        self.setCursor(Qt.CursorShape.PointingHandCursor)
        self.setAccessibleName(f"{shelfmark}. {note}" if note else shelfmark)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)

    def _open(self) -> None:
        self._opened(self.sys_id, self.shelfmark)

    def mouseReleaseEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.button() == Qt.MouseButton.LeftButton and self.rect().contains(event.position().toPoint()):
            self._open()

    def keyPressEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter, Qt.Key.Key_Space):
            self._open()
            return
        super().keyPressEvent(event)

    def focusInEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().focusInEvent(event)
        self.set_mark(tones(self).toggle_on_border)

    def focusOutEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().focusOutEvent(event)
        self.set_mark("")


class _Tiles(QWidget):
    """Tiles side by side, all of one width, as many in a line as there is room for. *one_line*: those that do
    not fit in the first are left out."""

    def __init__(self, least: int, one_line: bool = False) -> None:
        super().__init__()
        self._least, self._one_line = least, one_line
        self.tiles: list[Tile] = []
        self._across = 0
        self._grid = QGridLayout(self)
        self._grid.setContentsMargins(0, 0, 0, 0)
        self._grid.setSpacing(12)

    def show_tiles(self, tiles: list) -> None:
        drop_all(self._grid)
        self.tiles, self._across = tiles, 0
        self._place()

    def _place(self) -> None:
        across = max(1, min(len(self.tiles) or 1, (self.width() + 12) // (self._least + 12)))
        if across == self._across:
            return
        for column_ in range(self._across):
            self._grid.setColumnStretch(column_, 0)
        self._across = across
        for i, tile in enumerate(self.tiles):
            self._grid.removeWidget(tile)
            shown = not self._one_line or i < across
            if shown:
                self._grid.addWidget(tile, i // across, i % across)
            tile.setVisible(shown)
        for column_ in range(across):
            self._grid.setColumnStretch(column_, 1)

    def resizeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._place()


class StartPage(QScrollArea):
    """*opened(sys_id, shelfmark)*: a tile was pressed."""

    def __init__(self, opened: Callable[[str, str], None]) -> None:
        super().__init__()
        self._opened = opened
        self.setWidgetResizable(True)
        self.setFrameShape(QFrame.Shape.NoFrame)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.examples = _Tiles(EXAMPLE[0])
        self.examples.show_tiles([Tile(sid, shelf, tr(note), EXAMPLE[1], opened) for shelf, sid, note in EXAMPLES])
        self.recent = _Tiles(RECENT[0], one_line=True)
        self.recent_name = column(strong(tr("Recently Viewed"), 1), gap=0, margins=(6, 4, 6, 0))
        lead = wrapping(tr("Open a torn fragment, and look for its other piece: by what it looks like, by the words "
                           "that stood at the tear, or by a search of the texts."))
        inner = QWidget()
        layout = QVBoxLayout(inner)
        layout.setContentsMargins(0, 0, 4, 0)
        layout.setSpacing(10)
        layout.addWidget(column(strong(tr("Find the other piece"), 4), lead, gap=2, margins=(6, 4, 6, 0)))
        layout.addWidget(column(strong(tr("Torn fragments to try"), 1), gap=0, margins=(6, 4, 6, 0)))
        layout.addWidget(self.examples)
        layout.addWidget(self.recent_name)
        layout.addWidget(self.recent)
        layout.addStretch()
        self.setWidget(inner)
        self.show_recent([])

    def show_recent(self, entries: list) -> None:
        """*entries*: ``(sys_id, shelfmark, what it is)`` of those seen last."""
        self.recent.show_tiles([Tile(sid, shelf, note, RECENT[1], self._opened)
                                for sid, shelf, note in entries[:MOST_RECENT]])
        for widget in (self.recent_name, self.recent):
            widget.setVisible(bool(entries))

    def tiles(self) -> list[Tile]:
        return self.examples.tiles + self.recent.tiles

    def set_picture(self, index: int, pixmap: Optional[Any], down: bool = False) -> None:
        tiles = self.tiles()
        if 0 <= index < len(tiles):
            tiles[index].picture.set_pixmap(pixmap, down)


__all__ = ["EXAMPLES", "StartPage", "Tile"]
