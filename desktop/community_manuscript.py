# -*- coding: utf-8 -*-
"""The manuscript that a post, a corrected reading or a note is about, beside it on the Community tab: its text,
what is known about it, or its image.

They have one place, the image first: what the reader wrote stands beside them. Text, Info and Image are Browse's,
with its names and in its order; the one chosen stays (``CommunityTab.side``) from one item to the next. The text is
the page's own in the version that Browse opens it on, with the list of its others (``desktop/page_versions.py``);
what is known is ``desktop/info_pane.py``'s. Neither is made, nor read, before it is asked for.

Tests: tests/test_community_manuscript_qt.py.
"""
from __future__ import annotations

from typing import Any, Optional

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import QApplication, QButtonGroup, QFrame, QTextBrowser, QWidget

from desktop import community_actions as actions
from desktop import theme
from desktop.bar_lines import Group, line, words
from desktop.browse_info import compare, follow
from desktop.community_parts import ManuscriptPicture, button, column
from desktop.info_pane import InfoPane
from desktop.joins_marks import page_html
from desktop.joins_page_pane import align_text
from desktop.joins_parts import tones
from desktop.joins_workers import own_page
from desktop.page_versions import PageVersions
from desktop.title_helpers import _resolve_display_title
from desktop.widgets.line_number_text_edit import apply_line_numbered_text
from desktop.widgets.list_switch import Switch
from genizah_core import tr
from shared import codex_contents
from shared.community import Place
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

TEXT, INFO, IMAGE = SIDES = ('text', 'info', 'image')


class PageText(QWidget):
    """A page's text under the list of its versions."""

    #: The page has been read: how many the manuscript, or its volume, has in the text index.
    counted = pyqtSignal(int)

    def __init__(self, window: Any):
        super().__init__()
        self._window = window
        self._key: Optional[tuple] = None
        self._settled = False                       # the page's editions have been read, or there are none
        self.shown = ''                             # the text on show
        self.versions = PageVersions(window, parent=self)
        self.versions.chosen.connect(self._show)
        self.versions.settled.connect(self._all_read)
        self.text = QTextBrowser()
        self.text.setFrameShape(QFrame.Shape.NoFrame)
        self.text.setAccessibleName(tr('Text'))
        theme.follow_text_size(self.text, 2.5)
        self.head = line(Group(self.versions.combo, self.versions.legend, gap=4))
        column(self.head, (self.text, 1), gap=4, box=self)
        QApplication.instance().aboutToQuit.connect(self.stop)

    def open(self, place: Place, page: int) -> None:
        key = (place.sys_id, place.volume, page)
        if key == self._key:
            return
        self.wait()
        self._key = key
        searcher = getattr(self._window, 'searcher', None)
        actions.run(self, lambda: own_page(searcher, place.sys_id, page, place.volume or '') if searcher else {},
                    lambda there: self._came(key, there))

    def wait(self) -> None:
        """Which page it is to be is not known yet: the last one's text is never under this one's name."""
        self.stop()
        self._say(tr('Loading...'))

    def stop(self) -> None:
        """What is still being read is let go."""
        self._key, self._settled = None, False
        self.versions.close()

    def _came(self, key: tuple, there: Any) -> None:
        if key != self._key:
            return
        there = there if isinstance(there, dict) else {}
        self.counted.emit(int(there.get('total_pages') or 0))
        self._show(*self.versions.open(key[0], key[2], there))

    def _all_read(self) -> None:
        self._settled = True
        if not self.shown:
            self._say(tr('This page has no transcription here.'))

    def _show(self, text: str, rtl: bool) -> None:
        if not text:                                # an edition of the page may still come
            return self._say(tr('This page has no transcription here.' if self._settled else 'Loading...'))
        self.shown = text
        self.head.show()
        self.text.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
        apply_line_numbered_text(self.text, page_html(text, [], tones(self), rtl), source_text=text, is_html=True)
        align_text(self.text, rtl)

    def _say(self, what: str) -> None:
        self.shown = ''
        self.head.hide()                            # there is no text, so nobody's
        self.text.setLayoutDirection(QApplication.layoutDirection())
        self.text.setPlainText(what)


class Manuscript(ManuscriptPicture):
    """See the module docstring. *tab*: the Community tab."""

    def __init__(self, tab: Any, places: tuple):
        self._tab = tab
        self._pages = 0                             # how many the text index has
        self._told = ''                             # the manuscript that Info was last told of
        self.words: Optional[PageText] = None
        self.info: Optional[InfoPane] = None
        super().__init__(tab.window_, tab.pictures, places, tab.open_place)

    def _bar(self, tools: list) -> QWidget:
        self.sides = {name: button(tr(said), lambda n=name: self.show_side(n), icon, checked=False)
                      for name, said, icon in ((TEXT, 'Text', 'description'), (INFO, 'Info', 'info'), (IMAGE, 'Image', 'image'))}
        self._one = QButtonGroup(self)
        for made in self.sides.values():
            self._one.addButton(made)
        self.sides[INFO].setToolTip(tr('What is known about the manuscript: catalogues, bibliography, measurements'))
        self._switch = Switch(*self.sides.values())
        return line(Group(self._name, self._count, gap=6), self._arrows, after=(self._switch, Group(*tools)),
                    steps=(words(*tools), words(*self.sides.values())))

    def show_side(self, name: str) -> None:
        self._tab.side = name
        self._draw()

    def show_place(self, place: Place) -> None:
        if (place.sys_id, place.volume) != (self.place.sys_id, self.place.volume):
            self._pages = 0
        super().show_place(place)

    def _where(self) -> tuple:
        """The images are counted by the library that has them; where it does not answer, the text index's pages are."""
        number, total = super()._where()
        return number, max(total, self._pages)

    def _draw(self) -> None:
        super()._draw()
        place = self.place
        there = bool(CORPUS_SYS_ID_RE.fullmatch(place.sys_id or ''))
        side = self._tab.side if there else IMAGE
        self._switch.setVisible(there)
        self.sides[side].setChecked(True)
        if side == TEXT and self.words is None:
            self.words = PageText(self._window)
            self.words.counted.connect(self._counted)
            self.layout().insertWidget(1, self.words, 1)
        if side == INFO and self.info is None:
            self.info = InfoPane(follow=lambda kind, value: follow(self._window, kind, value),
                                 compare=lambda detail: compare(self._window, self.place.sys_id, detail),
                                 contents=lambda sys_id, record: codex_contents.ask(self._window.meta_mgr, sys_id, record))
            self.layout().insertWidget(1, self.info, 1)
        for name, pane in ((TEXT, self.words), (INFO, self.info), (IMAGE, self.view)):
            if pane is not None:
                pane.setVisible(name == side)
        number, total = self._where()
        known = place.page or number or (1 if self._settled() else 0)   # which image opens it may still be asked
        if side == TEXT:
            self.words.open(place, known) if known else self.words.wait()
        elif side == INFO:
            self._tell(place.sys_id)
            self.info.show_page(known, total, place.volume or None)

    def _counted(self, pages: int) -> None:
        if pages != self._pages:
            self._pages = pages
            self._draw()

    def _tell(self, sys_id: str) -> None:
        """What Info is told of a manuscript in Browse: its record comes from another thread."""
        if sys_id == self._told:
            return
        self._told, meta_mgr = sys_id, self._window.meta_mgr
        self.info.show_manuscript(sys_id, meta_mgr.get_meta_for_id(sys_id)[1] or '')
        actions.run(self, lambda: meta_mgr.enrich_metadata(sys_id), lambda meta: self._learned(sys_id, meta))

    def _learned(self, sys_id: str, meta: Any) -> None:
        if not isinstance(meta, dict):
            return
        meta_mgr = self._window.meta_mgr
        part_id = meta_mgr.get_part_for_folio(sys_id)
        part = meta_mgr.get_part_metadata(part_id) if part_id else None
        self.info.add(sys_id, meta=meta, part=part,
                      title=_resolve_display_title(sys_id, meta.get('title', ''), (meta.get('marc') or {}).get('english_title', '')) or '',
                      part_name=meta_mgr.codico_mgr.get_part_display_name(part_id) if part else '')

    def stop(self) -> None:
        """Another item takes its place."""
        if self.words is not None:
            self.words.stop()


__all__ = ['IMAGE', 'INFO', 'Manuscript', 'PageText', 'SIDES', 'TEXT']
