# -*- coding: utf-8 -*-
"""The fragment the Joins Lab works from, at the window's side: what it is and what can be done with it, its image
and text (``joins_page_pane.PagePane``), and in a second tab the joins it is known to have.

``FragmentCard`` is also the head of each side of Compare. Tests: tests/test_desktop_joins_fragment.py.
"""
from __future__ import annotations

from typing import Any, Callable, Iterable, Optional

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtGui import QPixmap
from PyQt6.QtWidgets import QApplication, QScrollArea, QStackedWidget, QVBoxLayout, QWidget

from desktop.browse_bars import Group, Panel, line
from desktop.image_scale import pane_gap
from desktop.joins_page_pane import PagePane
from desktop.joins_parts import (
    Card, Picture, column, drop_all, first_on_the_right, flat_button, in_one_line, ltr, quiet, row, said_size, strong, tick, toggle,
)
from genizah_core import CURRENT_LANG, tr
from shared.browse_map_utils import get_library_display
from shared.fragment_details import domain_labels

IMAGE, KNOWN = 0, 1


def what_it_is(library: str, details: Optional[dict] = None, title: str = "") -> str:
    """"library \u00b7 domain \u00b7 date \u00b7 size \u00b7 material \u00b7 title" of a fragment, of what is known."""
    from desktop.join_workbench import material_display
    details = details or {}
    domains = domain_labels(details.get("domains") or [], hebrew=CURRENT_LANG == "he")
    library = library or details.get("library_code") or ""
    return in_one_line(get_library_display(library, short=False) if library else "", ", ".join(domains), details.get("dating") or "",
                       said_size(details.get("width_cm"), details.get("height_cm")), material_display(details.get("material") or ""),
                       title or details.get("title") or "")


class FragmentCard(Panel):
    """A fragment's shelfmark, large, with a button that copies it; one line of what it is; and *actions* under
    that, or (*beside*) in the first line."""

    def __init__(self, actions: Iterable[QWidget] = (), *, beside: bool = False) -> None:
        self.shelf = strong(offset=3)
        self.shelf.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.copy = flat_button("", "content_copy", self._copy, tip=tr("Copy shelfmark"))
        self.said = quiet()
        self.what = quiet(whole=False)
        self.actions = Group(*actions, gap=0)
        first = Group(self.shelf, self.copy, self.said, gap=4)
        super().__init__(line(first, after=(self.actions,)) if beside else line(first), self.what,
                         *(() if beside else (line(self.actions),)))
        self._shelfmark = ""

    def show_shelfmark(self, shelfmark: str) -> None:
        self._shelfmark = shelfmark
        self.shelf.setText(ltr(shelfmark) if shelfmark else "")

    def shelfmark(self) -> str:
        return self._shelfmark

    def show_what(self, text: str) -> None:
        self.what.setText(text)
        self.what.setToolTip(text)

    def _copy(self) -> None:
        QApplication.clipboard().setText(self._shelfmark)


class KnownJoinRow(Card):
    """One fragment that is known to join, its picture beside what can be done with it."""

    def __init__(self, member: dict, badge: str, act: Callable[[str, dict, QWidget], None],
                 ticked: Callable[[], None], menu: Callable[[dict, Any], None]) -> None:
        super().__init__()
        self.member = member
        self._menu = menu
        shelf = member.get("other_shelf") or "?"
        self.tick = tick("", ticked)
        self.tick.setAccessibleName(shelf)
        self.picture = Picture(56)
        self.picture.pressed.connect(lambda: act("work", member, self))
        name = strong(ltr(shelf))
        name.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        # Browse, List and Puzzle by their icons: the same words stand in full over the image.
        self.buttons = {}
        for key, icon, word in (("browse", "auto_stories", "Browse"), ("list", "star_border", "Add to List"),
                                ("puzzle", "tool:puzzle", "Add to Puzzle")):
            button = self.buttons[key] = flat_button("", icon, tip=tr(word))
            button.clicked.connect(lambda _checked=False, k=key, b=button: act(k, member, b))
        work = self.buttons["work"] = flat_button(tr("Work from it"), "swap_horiz")
        work.clicked.connect(lambda _checked=False: act("work", member, work))
        layout = QVBoxLayout(self)
        layout.setContentsMargins(8, 6, 8, 6)
        text = column(line(Group(name, quiet(badge), gap=6)), line(Group(*self.buttons.values(), gap=0)), gap=2)
        layout.addWidget(row(self.tick, self.picture, (text, 1)))

    def contextMenuEvent(self, event) -> None:  # noqa: N802 - Qt API
        self._menu(self.member, event.globalPos())


class KnownJoins(QWidget):
    """The fragments that are known to join this one, those ticked put in the Puzzle together."""

    def __init__(self, act: Callable[[str, dict, QWidget], None], to_puzzle: Callable[[], None],
                 menu: Callable[[dict, Any], None]) -> None:
        super().__init__()
        self._act, self._menu = act, menu
        self.rows: list[KnownJoinRow] = []
        self.all = tick(tr("Select all"))
        self.all.clicked.connect(self._all_ticked)
        self.puzzle = flat_button(tr("Add selected to puzzle"), "tool:puzzle", to_puzzle)
        self.head = line(Group(self.all), after=(Group(self.puzzle),))
        self.none = quiet(tr("No known joins"))
        inner = QWidget()
        self._list = QVBoxLayout(inner)
        self._list.setContentsMargins(0, 0, 4, 0)
        self._list.setSpacing(6)
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QScrollArea.Shape.NoFrame)
        scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        scroll.setWidget(inner)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(6)
        layout.addWidget(self.head)
        layout.addWidget(self.none)
        layout.addWidget(scroll, 1)
        self.show_members([], lambda _source: "")

    def show_members(self, members: Iterable[dict], badge: Callable[[str], str]) -> None:
        drop_all(self._list)
        self.rows = [KnownJoinRow(member, badge(member.get("source") or ""), self._act, self._ticks_changed, self._menu)
                     for member in members]
        for one in self.rows:
            self._list.addWidget(one)
        self._list.addStretch()
        self.head.setVisible(bool(self.rows))
        self.none.setVisible(not self.rows)
        self._ticks_changed()

    def ticked(self) -> list[str]:
        """The sys_ids of the members ticked."""
        return [one.member.get("other_sid") or "" for one in self.rows if one.tick.isChecked()]

    def set_picture(self, index: int, image: Any, down: bool = False) -> None:
        if 0 <= index < len(self.rows):
            self.rows[index].picture.set_pixmap(QPixmap.fromImage(image) if image is not None else None, down)

    def _all_ticked(self, on: bool) -> None:
        for one in self.rows:
            one.tick.blockSignals(True)
            one.tick.setChecked(on)
            one.tick.blockSignals(False)
        self._ticks_changed()

    def _ticks_changed(self) -> None:
        chosen = len(self.ticked())
        self.all.setChecked(bool(self.rows) and chosen == len(self.rows))
        self.puzzle.setEnabled(chosen > 0)


class FragmentPanel(QWidget):
    """The panel. *act(key, button)*: "browse", "list", "puzzle" or "join" of the fragment itself; *member_act*,
    *members_to_puzzle* and *member_menu*: of those known to join it."""

    #: ``PagePane.text_shown``.
    text_shown = pyqtSignal(int, int, str, str)

    def __init__(self, wb: Any, act: Callable[[str, QWidget], None], member_act: Callable[[str, dict, QWidget], None],
                 members_to_puzzle: Callable[[], None], member_menu: Callable[[dict, Any], None]) -> None:
        super().__init__()
        self.buttons = {}
        for key, icon, word in (("browse", "auto_stories", "Browse"), ("list", "star_border", "List"),
                                ("puzzle", "tool:puzzle", "Puzzle"), ("join", "add_link", "Add a join")):
            button = self.buttons[key] = flat_button(tr(word), icon)
            button.clicked.connect(lambda _checked=False, k=key, b=button: act(k, b))
        self.card = FragmentCard(self.buttons.values())
        self.image_tab = toggle(tr("Image and text"), on=True)
        self.known_tab = toggle(tr("Known joins"), "link")
        self.image_tab.clicked.connect(lambda _checked=False: self.show_tab(IMAGE))
        self.known_tab.clicked.connect(lambda _checked=False: self.show_tab(KNOWN))
        self.pages = PagePane(wb)
        pane_gap(self.pages)
        self.pages.text_shown.connect(self.text_shown)
        self.known = KnownJoins(member_act, members_to_puzzle, member_menu)
        self.stack = QStackedWidget()
        self.stack.addWidget(self.pages)
        self.stack.addWidget(self.known)
        layout = QVBoxLayout(self)
        first_on_the_right(layout)
        layout.setSpacing(5)
        layout.addWidget(self.card)
        layout.addWidget(line(Group(self.image_tab, self.known_tab, gap=4)))
        layout.addWidget(self.stack, 1)
        self.show_known([], lambda _source: "")

    def show_tab(self, which: int) -> None:
        self.stack.setCurrentIndex(which)
        self.image_tab.setChecked(which == IMAGE)
        self.known_tab.setChecked(which == KNOWN)

    def show_known(self, members: list, badge: Callable[[str], str]) -> None:
        """The joins known, how many on the tab. With none, there is no such tab."""
        self.known.show_members(members, badge)
        self.known_tab.setText(f"{tr('Known joins')} ({len(members)})")
        self.known_tab.setVisible(bool(members))
        self.image_tab.setVisible(bool(members))
        if not members:
            self.show_tab(IMAGE)


__all__ = ["FragmentCard", "FragmentPanel", "IMAGE", "KNOWN", "KnownJoinRow", "KnownJoins", "what_it_is"]
