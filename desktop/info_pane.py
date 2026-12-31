# -*- coding: utf-8 -*-
"""The one place for what is known about a manuscript: a pane between its text and its image.

It was in six buttons and four windows, with two bibliographies that repeat one another. Here it is one pane
with four pages -- in brief, the catalogues, the bibliography and the measurements -- for the Manuscript Viewer
and for Browse alike. What it shows is ``shared/manuscript_info.py``'s; how, ``desktop/info_html.py``'s.

A hidden pane reads nothing, but for a Catalog search's result (``look_for``). One that is shown reads on a
thread of its own, so the text and the image never wait for it, and again when something more is known (Ktiv's
record or Princeton's comes from another thread, and the works of a codex once the pane is drawn).
"""
from __future__ import annotations

import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional

from PyQt6.QtCore import QEvent, QObject, Qt, QTimer, QUrl, pyqtSignal
from PyQt6.QtGui import QColor, QDesktopServices, QFontMetricsF, QGuiApplication, QPalette, QTextCursor
from PyQt6.QtWidgets import QFrame, QHBoxLayout, QLineEdit, QPushButton, QTextBrowser, QToolButton, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import flat
from desktop.image_scale import suffix_of
from desktop.info_html import DARK, LIGHT, Pages, State, asked_for, is_date, is_hebrew, key_of
from desktop.title_helpers import _translate_hebrew_date
from desktop.widgets.list_switch import Switch
from genizah_core import CURRENT_LANG, load_app_config, tr
from shared.catalog_in_info import Placed, place
from shared.manuscript_info import Info, Text, gather

logger = logging.getLogger("genizah." + __name__)

BRIEF, CATALOGUES, BIBLIOGRAPHY, MEASUREMENTS = TABS = ("brief", "catalogues", "bibliography", "measurements")
#: Points over the program's text, and how long a drag of the pane's edge is waited for before it is drawn again.
OFFSET, DRAWN_AGAIN_MS = 0.75, 90
#: The least room for the text, the info and the image side by side, in letters each.
PANE_LETTERS = 45
#: A filter box is offered over a list longer than this.
FILTERED = 5


class _Translator(QObject):
    """Translations asked for one after the other, off the window's thread."""

    done = pyqtSignal(str, str)

    def ask(self, wanted: list) -> None:
        def work() -> None:
            for one in wanted:
                text = _translate(one.text) or ""       # before the signal is looked up: the window may go meanwhile
                try:
                    self.done.emit(one.ask, text)
                except RuntimeError:            # the window closed meanwhile
                    return
        if wanted:
            threading.Thread(target=work, name="info-translations", daemon=True).start()


def _translate(text: str) -> str:
    """The text in the other language, by Dicta's translator; '' where it did not answer."""
    try:
        from desktop.gui_threads import few_shot_data_dir
        from shared.dicta_client import build_few_shot_prompt, load_few_shot_template, translate_text
        way = "he2en" if is_hebrew(text) else "en2he"
        template = load_few_shot_template(os.path.join(few_shot_data_dir(), f"few_shot_{way}_scholarly.json"))
        return translate_text(text, build_few_shot_prompt(template, way), way) or ""
    except Exception as e:  # noqa: BLE001 - the text stays as it is
        logger.warning("A text could not be translated: %s", e)
        return ""


class InfoPane(QWidget):
    """*follow*: what a tag, a domain or an author does when pressed (``follow(kind, value)``); without it they
    are plain text. *compare*: opens the catalogues side by side (``compare(detail)``). *contents*: asks the library
    for the works of a codex (``contents(sys_id, record)``: ``shared/codex_contents.py::ask``)."""

    #: It is known where the words of the Catalog search stand (``found``), or known better.
    placed = pyqtSignal()
    _gathered = pyqtSignal(int, object, object)
    _contents_came = pyqtSignal(str, object)

    def __init__(self, parent: Optional[QWidget] = None, *, follow: Optional[Callable[[str, str], None]] = None,
                 compare: Optional[Callable[[dict], None]] = None, read: Callable[..., Info] = gather,
                 contents: Optional[Callable[[str, Optional[list]], Any]] = None) -> None:
        super().__init__(parent)
        self._follow, self._compare, self._read, self._contents = follow, compare, read, contents
        self._contents_of: Optional[str] = None  # the manuscript whose works were asked for
        self._known: dict[str, Any] = {}
        self._asked = 0                  # the number of the last reading, by which an older one is told
        self._stale = False
        self._page = (0, 0)
        self._tab, self._scrolled = BRIEF, dict.fromkeys(TABS, 0)
        self._drawing = False
        self.sought: Optional[list] = None      # the matches of the Catalog search it was opened from
        self._settled: set = set()              # the texts that were shown as they, or their translation, were found
        self._to_mark: Optional[str] = None     # the page that is to open at the first word found
        self.info: Optional[Info] = None
        self.state = State(translate=bool(load_app_config().get("show_translations", False)))
        self._links: list = []
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="info-pane")
        self._gathered.connect(self._take)
        self._contents_came.connect(self._take_contents)
        self._translator = _Translator(self)
        self._translator.done.connect(self._translated)

        column = QVBoxLayout(self)
        column.setContentsMargins(0, 0, 0, 0)
        column.setSpacing(4)
        self.tabs = {name: QPushButton(self) for name in TABS}
        for name, button in self.tabs.items():
            flat(button)
            button.setCheckable(True)
            button.clicked.connect(lambda _on, at=name: self.show_tab(at))
        row = QHBoxLayout()
        row.addWidget(Switch(*self.tabs.values()))
        row.addStretch(1)
        column.addLayout(row)
        self._line = QWidget(self)
        line = QHBoxLayout(self._line)
        line.setContentsMargins(0, 0, 0, 0)
        self.filter = QLineEdit(self._line)
        self.filter.setClearButtonEnabled(True)
        for clear in self.filter.findChildren(QToolButton):
            clear.setAccessibleName(tr("Clear"))
        self.filter.textChanged.connect(self._filtered)
        self.copy = flat(QPushButton(tr("Copy"), self._line), "content_copy", tip=tr("Copy the list"))
        self.copy.clicked.connect(self.copy_list)
        line.addWidget(self.filter, 1)
        line.addWidget(self.copy)
        column.addWidget(self._line)
        self.text = QTextBrowser(self)
        self.text.setFrameShape(QFrame.Shape.NoFrame)
        self.text.setOpenLinks(False)
        self.text.setAccessibleName(tr("Info"))
        self.text.setMinimumWidth(180)
        self.text.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.text.anchorClicked.connect(self._pressed)
        self.text.verticalScrollBar().valueChanged.connect(self._read_to)
        self.text.verticalScrollBar().actionTriggered.connect(self._reader_moved)
        self.text.installEventFilter(self)
        column.addWidget(self.text, 1)
        self._again = QTimer(self)
        self._again.setSingleShot(True)
        self._again.setInterval(DRAWN_AGAIN_MS)
        self._again.timeout.connect(self.draw)
        self.destroyed.connect(lambda _gone=None, pool=self._pool: pool.shutdown(wait=False, cancel_futures=True))
        self._name_tabs()

    # -- what is known ---------------------------------------------------------------------------

    def show_manuscript(self, sys_id: Optional[str], title: str = "") -> None:
        """Another manuscript (or none), of which only the number and the title are known yet."""
        if sys_id and sys_id == self._known.get("sys_id"):
            self.add(sys_id, title=title or self._known.get("title", ""))
            return
        self._known = {"sys_id": sys_id, "title": title} if sys_id else {}
        self.info, self._page = None, (0, 0)
        self.sought, self._to_mark = None, None
        self._settled, self._contents_of = set(), None
        self.state = State(translate=self.state.translate)
        self._scrolled = dict.fromkeys(TABS, 0)
        if self.filter.text():
            self.filter.blockSignals(True)
            self.filter.clear()
            self.filter.blockSignals(False)
        self._changed()
        self.draw()

    def add(self, sys_id: Optional[str], **known: Any) -> None:
        """More about it: ``title``, ``meta``, ``part``, ``part_name``, ``princeton`` (``gather``'s names).
        Nothing when another manuscript is shown by now."""
        if not sys_id or sys_id != self._known.get("sys_id"):
            return
        if any(known[name] is not self._known.get(name) and known[name] != self._known.get(name) for name in known):
            self._known.update(known)
            self._changed()

    def look_for(self, sys_id: str, matches: Optional[list], title: str = "") -> None:
        """The matches of the Catalog search that *sys_id* was opened from: their words are marked where they
        stand, and ``placed`` tells that it is known where. A hidden pane reads them too. None: of no search."""
        if matches is not None:
            self.show_manuscript(sys_id, title)
        elif self.sought is None or sys_id != self._known.get("sys_id"):
            return
        self.sought, self._to_mark = matches, None
        self._settled = set()
        self.state.found = None
        self.state.turned = set()
        self.state.original.clear()
        if matches is not None:
            self.state.closed.clear()           # what the reader folded before may have the words now
        self._changed()

    @property
    def found(self) -> Optional[Placed]:
        """Where the words of the Catalog search stand; None while it is not known."""
        return self.state.found

    def show_page(self, page: int, pages: int = 0, volume: Optional[str] = None) -> None:
        """The page whose photograph is on screen: its measurements are the ones named. The photographs measured
        are not told apart by *volume*, so a page of a later one has none of its own."""
        sys_id = self._known.get("sys_id")
        at = (page, pages) if sys_id and suffix_of((sys_id, volume, page)) == 1 else (0, 0)
        if at != self._page:
            self._page = at
            if self.info is not None and self.info.measured:
                self.draw()

    def _changed(self) -> None:
        self._asked += 1
        self._stale = True
        if self.isVisible() or self.sought is not None:
            self._ask()

    def _ask(self) -> None:
        if not self._stale:
            return
        self._stale = False
        if not self._known:
            return
        number, known, sought = self._asked, dict(self._known), self.sought

        def work() -> None:
            if number != self._asked:
                return                         # another manuscript, or more of this one, was asked for since
            sys_id, got, found = known.pop("sys_id"), None, None
            try:
                got = self._read(sys_id, hebrew=CURRENT_LANG == "he", **known)
                found = place(got, sought) if sought is not None else None
            except Exception:  # noqa: BLE001 - the text and the image do not depend on it
                logger.warning("What is known of the manuscript could not be read", exc_info=True)
            try:
                self._gathered.emit(number, got, found)
            except RuntimeError:               # the window closed meanwhile
                pass
        try:
            self._pool.submit(work)
        except RuntimeError:                   # shut down with its window
            pass

    def _take(self, number: int, got: Optional[Info], found: Optional[Placed]) -> None:
        if number != self._asked or not self._known:
            return
        self.info = got if got is not None else Info(self._known["sys_id"])
        if self.sought is not None:
            self.state.found = found if found is not None else Placed(rest=list(self.sought))
            self._show_as_found()
        self._translate_all()
        self.draw()
        if self.sought is not None:
            self.placed.emit()
        self._ask_contents()

    def _ask_contents(self) -> None:
        """The library may know more of a codex's works than is kept here: asked once for a manuscript, on a thread
        of its own, and only for a pane that is seen. Where it does not answer the pane stays as it is."""
        info, ask = self.info, self._contents
        if info is None or ask is None or not info.ask_contents or self._contents_of == info.sys_id or not self.isVisible():
            return
        sys_id = self._contents_of = info.sys_id
        record = (self._known.get("meta") or {}).get("marc") or {}

        def work() -> None:
            try:
                came = ask(sys_id, record)           # before the signal is looked up: the window may go meanwhile
            except Exception:  # noqa: BLE001 - the list is there without its links
                logger.warning("The works of the manuscript could not be asked for", exc_info=True)
                return
            try:
                self._contents_came.emit(sys_id, came)
            except (AttributeError, RuntimeError):  # the window closed meanwhile
                pass
        threading.Thread(target=work, name="info-contents", daemon=True).start()

    def _take_contents(self, sys_id: str, came: Any) -> None:
        if came.works or came.lines and self.info is not None and not self.info.contents:
            self.add(sys_id, contents=came)

    def _show_as_found(self) -> None:
        """A text is shown in the language that the words were found in; the reader may turn it back."""
        found = self.state.found
        if found is None:
            return
        self.state.turned = {key_of(one) for one in found.turned}
        if self.state.translate:
            kept = {key_of(one) for one in found.kept} - self._settled
            self.state.original |= kept
            self._settled |= kept

    # -- translations ------------------------------------------------------------------------------

    def set_translations(self, on: bool) -> None:
        if on != self.state.translate:
            self.state.translate = on
            self.state.original.clear()
            self._settled = set()
            self._show_as_found()
            self._translate_all()
            self.draw()

    def _translate_all(self) -> None:
        if self.info is not None and self.state.translate and self.isVisible():
            self._translate([one for one in asked_for(self.info, CURRENT_LANG == "he")
                             if one.ask not in self.state.translated and one.ask not in self.state.waiting])

    def _translate(self, texts: list) -> None:
        wanted = []
        for one in texts:
            date = _translate_hebrew_date(one.text) if is_date(one) else None
            if date:
                self.state.translated[one.ask] = date
            else:
                wanted.append(one)
        self.state.waiting.update(one.ask for one in wanted)
        sys_id = self._known.get("sys_id", "")
        self._translator.ask([Text(one.text, ask=f"{sys_id}:{one.ask}") for one in wanted])

    def _translated(self, key: str, text: str) -> None:
        sys_id, _colon, ask = key.partition(":")
        if sys_id != self._known.get("sys_id"):
            return
        self.state.waiting.discard(ask)
        if text:
            self.state.translated[ask] = text
        self._again.start()

    # -- drawing -------------------------------------------------------------------------------------

    def _name_tabs(self) -> None:
        info = self.info
        counts = {CATALOGUES: info.records, BIBLIOGRAPHY: len(info.publications)} if info else {}
        there = {BRIEF: True, CATALOGUES: bool(info and info.sources), BIBLIOGRAPHY: bool(info and info.publications),
                 MEASUREMENTS: bool(info and (info.measured or info.sizes or info.size_category))}
        names = {BRIEF: tr("In brief"), CATALOGUES: tr("Catalogues"), BIBLIOGRAPHY: tr("Bibliography"),
                 MEASUREMENTS: tr("Measurements")}
        if info is not None and not there[self._tab]:
            self._tab = BRIEF
        for name, button in self.tabs.items():
            said = names[name] + (f" ({counts[name]})" if counts.get(name) else "")
            if button.text() != said:
                button.setText(said)
                button.setAccessibleName(said)
            button.setVisible(there[name] or info is None)
            button.setEnabled(info is not None)
            button.setChecked(name == self._tab)

    def _pages(self) -> Pages:
        dark = theme.is_dark(self.palette())
        size = theme.text_pt(OFFSET)
        font = self.text.font()
        font.setPointSizeF(size)
        metrics = QFontMetricsF(font)
        return Pages(
            self.info, self.state, DARK if dark else LIGHT, hebrew=CURRENT_LANG == "he",
            width=max(200, self.text.viewport().width() - 8), size=size,
            cut=lambda text, room: metrics.elidedText(text, Qt.TextElideMode.ElideRight, room),
            measure=metrics.horizontalAdvance, page=self._page, ink=self.palette().color(QPalette.ColorRole.Text).name())

    def draw(self) -> None:
        """The page that is open, as it is now; where it was scrolled to is kept."""
        self._again.stop()
        self._name_tabs()
        lists = self.info is not None and self._tab in (CATALOGUES, BIBLIOGRAPHY)
        self._line.setVisible(lists)
        if self.info is None:
            self._links = []
            self.text.setHtml(f"<p>{tr('Loading...')}</p>" if self._known else "")
            return
        if lists:
            many = self.info.records if self._tab == CATALOGUES else len(self.info.publications)
            self.filter.setVisible(many > FILTERED or bool(self.filter.text()))
            self.filter.setPlaceholderText(tr("Search the records...") if self._tab == CATALOGUES else tr("Author, title or year..."))
            self.filter.setAccessibleName(self.filter.placeholderText())
        pages = self._pages()
        body = {BRIEF: pages.brief, CATALOGUES: pages.catalogues, BIBLIOGRAPHY: pages.bibliography,
                MEASUREMENTS: pages.measurements}[self._tab]()
        if not body:
            body = pages.nothing()
        self._links = pages.links
        self._drawing = True
        self.text.setHtml(f'<div style="font-size:{pages.size:.1f}pt">{body}</div>')
        self.text.verticalScrollBar().setValue(self._scrolled[self._tab])
        if self._to_mark == self._tab:
            self._show_mark(pages.tones.mark)
        self._drawing = False

    def _show_mark(self, colour: str) -> None:
        """The first word found, a third of the way down: what it is said of is in sight above it."""
        block, mark = self.text.document().begin(), QColor(colour)
        while block.isValid():
            piece = block.begin()
            while not piece.atEnd():
                if piece.fragment().charFormat().foreground().color() == mark:
                    cursor = QTextCursor(block)
                    cursor.setPosition(piece.fragment().position())
                    bar = self.text.verticalScrollBar()
                    bar.setValue(bar.value() + self.text.cursorRect(cursor).top() - self.text.viewport().height() // 3)
                    self._scrolled[self._tab] = bar.value()
                    return
                piece += 1
            block = block.next()

    def _reader_moved(self, _how: int = 0) -> None:
        self._to_mark = None

    def _read_to(self, place: int) -> None:
        """The reader scrolled: more of the page may still arrive, and it is drawn again where they are."""
        if not self._drawing:
            self._scrolled[self._tab] = place

    def show_tab(self, name: str, *, at_mark: bool = False) -> None:
        """The page *name*, where it was left; or (*at_mark*) at the first word that was searched for."""
        self._scrolled[self._tab] = self.text.verticalScrollBar().value()
        self._to_mark = name if at_mark else None
        if (at_mark or name != self._tab) and self.filter.text():
            self.filter.blockSignals(True)
            self.filter.clear()
            self.filter.blockSignals(False)
            self.state.needle = ""
        self._tab = name
        self.draw()

    def tab(self) -> str:
        return self._tab

    def _filtered(self, text: str) -> None:
        self.state.needle = text
        self._scrolled[self._tab] = 0
        self._reader_moved()
        self._again.start()

    def copy_list(self) -> None:
        if self.info is not None:
            QGuiApplication.clipboard().setText(self._pages().copied(self._tab))

    # -- links -----------------------------------------------------------------------------------------

    def _pressed(self, url: QUrl) -> None:
        kind, _colon, number = url.toString().partition(":")
        if kind != "l" or not number.isdigit() or int(number) >= len(self._links):
            return
        does, *what = self._links[int(number)]
        if does == "tab":
            self.show_tab(what[0])
            return
        if does == "http":
            QDesktopServices.openUrl(QUrl(what[0]))
            return
        if does == "compare":
            if self._compare and self.info is not None:
                self._compare(self.info.detail)
            return
        if does in ("tag", "domain", "author"):
            if self._follow:
                self._follow(does, what[0])
            return
        if does == "open":
            key, is_open = what
            (self.state.opened.discard if is_open else self.state.opened.add)(key)
            (self.state.closed.add if is_open else self.state.closed.discard)(key)
        elif does == "swap":
            self.state.original ^= {what[0]}
        elif does == "translate":
            self.state.original.discard(key_of(what[0]))
            self._translate([what[0]])
        self._reader_moved()
        self._scrolled[self._tab] = self.text.verticalScrollBar().value()
        self.draw()

    # -- Qt ----------------------------------------------------------------------------------------------

    def showEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        super().showEvent(event)
        self._ask()
        if self.info is not None:
            self._translate_all()
            self._again.start()
            self._ask_contents()

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if watched is self.text and event.type() == QEvent.Type.Resize and self.info is not None:
            if event.oldSize().width() != event.size().width():
                self._scrolled[self._tab] = self.text.verticalScrollBar().value()
                self._again.start()
        return super().eventFilter(watched, event)

    def changeEvent(self, event: QEvent) -> None:  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() in (QEvent.Type.PaletteChange, QEvent.Type.FontChange) and hasattr(self, "_again"):
            self._again.start()
