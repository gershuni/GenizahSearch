# -*- coding: utf-8 -*-
"""The "Version" list of a page's text outside Browse and the Manuscript Viewer: the Joins Lab's, beside its
fragment and in Compare. The same versions, names, order and default as theirs, whose own functions fill it (the
main window's ``_populate_pgp_combo`` and ``_auto_select_pgp_edition``, ``desktop/readings_view.py``,
``desktop/edit_mode.py``): scholarly editions, translations, MiDRASH-Dicta, MiDRASH-v0.8, readers' corrections.

``open()`` gives at once the text the page opens on; ``chosen`` tells of another, when the page's editions come or
the reader takes one; ``settled``, that the page's editions have been read. Where words are looked for (*find*), the
page opens on a version that has them. ``same_version`` finds another page's text in the version on show.

Tests: tests/test_desktop_page_versions.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6.QtCore import QObject, QSize, Qt, QThread, pyqtSignal

from desktop import edit_mode, readings_view
from desktop.browse_toolbar import VersionList
from desktop.edition_view import display_is_rtl
from desktop.gui_threads import PGPSourceWorker, _retire_worker
from desktop.marks_legend import make_marks_legend_button, sync_marks_legend_button
from desktop.widgets.icons import status_icon
from genizah_core import get_logger, tr
from shared.browse_map_utils import _extract_ie_from_header
from shared.fgp_service import source_provider
from shared.transcription_credits import MIDRASH_V08_NAME

logger = get_logger(__name__)

#: The page's own machine transcription, which every page's list has.
V08 = {"source": "original"}
#: A correction in one of these is its author's and the reviewers' alone.
NOT_EVERYONES = ("rejected", "draft", "pending")


class PageSources(PGPSourceWorker):
    """The page's editions and translations. Which image the page is, by the library's count, is looked up on
    this thread: ``PGPSourceWorker`` is otherwise told it."""

    def __init__(self, sys_id: str, page: int, pages: int, text: str) -> None:
        super().__init__(sys_id, page, page_text=text)
        self._pages = pages

    def run(self) -> None:
        try:
            from shared.fgp_service import fgp_image_number_for_displayed_page, folio_label_for_displayed_page
            from shared.nli_crossref_service import get_nli_crossref_service
            service = get_nli_crossref_service(thread_safe=True)
            images = service.get_folio_images(self.sys_id) if service is not None else []
            self.folio_label = folio_label_for_displayed_page(images, self.page_num, self._pages) or ""
            self.image_number = fgp_image_number_for_displayed_page(images, self.page_num, self._pages) or ""
        except Exception:  # noqa: BLE001 - every edition of the fragment, then
            logger.debug("no image of page %s of %s", self.page_num, self.sys_id, exc_info=True)
        super().run()


def page_corrections(client: Any, sys_id: str, page: int, ie_id: Optional[str]) -> list:
    """The corrections of a page this account may read, the latest of each author: an approved one is everyone's,
    another its author's and the reviewers'."""
    from desktop.corrections_client import correction_author_key, is_own_correction
    if client is None or not client.is_server_available():
        return []
    latest: dict = {}
    for one in client.get_corrections_for_document(sys_id, include_drafts=True, ie_id=ie_id) or []:
        if one.page_number in (page, None):
            key = correction_author_key(one)
            if key not in latest or (one.created_at or "") > (latest[key].created_at or ""):
                latest[key] = one
    user = client.current_user
    reviewer = bool(user) and user.role in ("reviewer", "editor", "admin")
    return [one for one in latest.values()
            if one.status not in NOT_EVERYONES or reviewer or is_own_correction(one, user)]


def correction_label(one: Any) -> str:
    """A correction's row, as Browse names it."""
    name = one.author_username or "User"
    if one.status == "draft":
        return tr("Draft")
    if one.status in ("pending", "rejected"):
        return f"{tr('Pending' if one.status == 'pending' else 'Rejected')} - {name}"
    said = f"{tr('Approved')} - {name}" if one.status == "approved" else f"{tr('by')} {name}"
    return f"{said} ({one.created_at[:10]})" if one.created_at else said


class CorrectionsReader(QThread):
    """``page_corrections``, off the window's thread: the server may be slow or away."""

    done = pyqtSignal(object)

    def __init__(self, client: Any, sys_id: str, page: int, ie_id: Optional[str]) -> None:
        super().__init__()
        self._ask = (client, sys_id, page, ie_id)

    def run(self) -> None:
        try:
            self.done.emit(page_corrections(*self._ask))
        except Exception:  # noqa: BLE001 - a list without them
            logger.debug("no corrections read", exc_info=True)


def same_version(version: dict, sys_id: str, page: int, there: dict) -> tuple[str, str]:
    """Another page (*there*: ``joins_workers.own_page``'s answer) in the version of ``PageVersions.on_show``: its
    text and the version's name; MiDRASH-v0.8's where the page does not have it. Reads the editions: never on the
    window's thread."""
    source, text = str(version.get("source") or ""), there.get("text") or ""
    if source == readings_view.SOURCE:
        reading = readings_view.reading_for(there.get("uid")) if there.get("uid") else None
        if reading:
            return reading["text"], version["name"]
    elif source.endswith("_edition"):
        rows: list = []
        reader = PageSources(sys_id, page, int(there.get("total_pages") or 0), text)
        reader.finished_signal.connect(lambda _sid, found, _doc: rows.extend(found), Qt.ConnectionType.DirectConnection)
        reader.run()                        # on this thread
        # The very text of the page on show is not this page's: an edition not divided by pages.
        rows = [row for row in rows if row.get("content") not in ("", None, version.get("content"))
                and "Edition" in (row.get("doc_relation") or "") and (source_provider(row) == "fgp") == (source == "fgp_edition")]
        same = [row for row in rows if row.get("id") == version.get("source_id")]
        if not same:                        # FGP has a row for each image; PGP may have a document for each side
            same = [row for row in rows if row.get("source_scholar") == version.get("scholar")]
        if len(same) == 1:                  # of several, which is this page's is not known
            return same[0]["content"], version["name"]
    return text, MIDRASH_V08_NAME


class NarrowVersionList(VersionList):
    """Browse's chooser in a pane a third as wide: an edition's row is shortened sooner, so that the buttons after
    it stay on its line."""

    ROOM = 28

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return self._within(self.ROOM)


class PageVersions(QObject):
    """See the module docstring. *app*: the main window. *find(text)*: the spans of the words looked for."""

    #: Another version is to be shown: (its text, whether it runs from the right).
    chosen = pyqtSignal(str, bool)
    #: The page's editions have been read, or there are none: no other version takes its place by itself any more.
    settled = pyqtSignal()

    def __init__(self, app: Any, find: Optional[Callable[[str], list]] = None, parent: Optional[QObject] = None) -> None:
        super().__init__(parent)
        self._app, self._find = app, find
        self._sys_id, self._text, self._turn = "", "", 0
        self._by_hand = False               # the reader chose: what arrives later changes nothing on show
        self._editions = False
        self._corrections: list = []
        self._workers: list = []
        self.combo = NarrowVersionList()
        self.combo.setAccessibleName(tr("Version"))
        self.combo.activated.connect(self._taken)
        self.legend = make_marks_legend_button(self.combo)
        self.legend.setAccessibleName("?")
        self.close()

    # -- the page ---------------------------------------------------------------------------------------

    def open(self, sys_id: str, page: int, there: dict) -> tuple[str, bool]:
        """The page on show (*there*: ``joins_workers.own_page``'s answer): what it opens on, and which way it runs."""
        self.close()
        self._sys_id, self._text = sys_id, there.get("text") or ""
        readings_view.set_page(self.combo, there.get("uid"))
        edit_mode.only_v08(self.combo)
        data = self._leading(readings_view.leads(self.combo, self._text))
        turn, pages = self._turn, int(there.get("total_pages") or 0)
        sources = PageSources(sys_id, page, pages, self._text)
        sources.finished_signal.connect(lambda _sid, found, doc, t=turn: self._editions_read(t, found, doc))
        sources.error_signal.connect(lambda _sid, _why, t=turn: self._editions_read(t, [], {}))
        readers = CorrectionsReader(getattr(self._app, "corrections_client", None), sys_id, page,
                                    _extract_ie_from_header(there.get("full_header") or "") or None)
        readers.done.connect(lambda found, t=turn: self._corrections_came(t, found))
        self._workers = [(sources, "finished_signal", "error_signal"), (readers, "done")]
        for worker, *_signals in self._workers:
            worker.start()
        return self._shown(data)

    def close(self) -> None:
        """No page: what was asked for it is let go."""
        for worker, *signals in self._workers:
            _retire_worker(worker, *signals)
        self._workers, self._turn = [], self._turn + 1
        self._by_hand = self._editions = False
        self._sys_id, self._text, self._corrections = "", "", []
        readings_view.set_page(self.combo, None)
        edit_mode.only_v08(self.combo)
        sync_marks_legend_button(self.legend, None)

    def _editions_read(self, turn: int, sources: list, doc: dict) -> None:
        if turn != self._turn:
            return
        if sources and self._app is not None:
            self._editions_came(sources, doc)
        self.settled.emit()

    def _editions_came(self, sources: list, doc: dict) -> None:
        named = self.combo.currentData()
        if not self._app._populate_pgp_combo(self.combo, sources, doc, htr_text=self._text, sys_id=self._sys_id):
            return
        self._editions = True
        edit_mode.add_own(self.combo, self._corrections)
        self.combo.setEnabled(True)
        if self._by_hand:
            edit_mode.choose(self.combo, named)
            return
        data = self._leading(self._app._auto_select_pgp_edition(
            self.combo, sources=sources, htr_text=self._text, sys_id=self._sys_id))
        if (data or V08) != named:
            self.chosen.emit(*self._shown(data))

    def _corrections_came(self, turn: int, found: list) -> None:
        if turn != self._turn or not found:
            return
        self._corrections = [(status_icon(one.status, fallback=False), correction_label(one),
                              {"source": "correction", "correction_id": one.id, "status": one.status,
                               "user_name": one.author_username or "User", "corrected_text": one.corrected_text})
                             for one in found]
        edit_mode.add_own(self.combo, self._corrections, rule=self._editions)
        self.combo.setEnabled(True)

    def signed_out(self) -> None:
        """The corrections that only the account signed in until now may read go, with the text of one on show."""
        for worker, *signals in self._workers:
            if signals == ["done"]:             # it was asked for that account
                _retire_worker(worker, *signals)
        shown = self.combo.currentData()
        kept = [row for row in self._corrections if row[2]["status"] not in NOT_EVERYONES]
        if len(kept) == len(self._corrections):
            return
        self._corrections = kept
        was = self.combo.blockSignals(True)
        for at in reversed(range(self.combo.count())):
            if (self.combo.itemData(at) or {}).get("status") in NOT_EVERYONES:
                self.combo.removeItem(at)
        if self._editions and not kept:
            self.combo.removeItem(self.combo.count() - 1)       # the rule that stood over them
        self.combo.blockSignals(was)
        edit_mode.choose(self.combo, shown)
        if self.combo.currentData() != shown:
            self.chosen.emit(*self._shown(self.combo.currentData()))

    # -- which version ------------------------------------------------------------------------------------

    def _leading(self, data: Optional[dict]) -> Optional[dict]:
        """The version the page opens on: *data* (None: MiDRASH-v0.8), or, where the words looked for are not in it,
        the first that has them, the machine's own before the editions: those are what was searched."""
        edit_mode.choose(self.combo, data)
        if self._find is None or self._find(self._content(data or V08)):
            return data
        rows = [self.combo.itemData(i) or {} for i in range(self.combo.count())]
        rows.sort(key=lambda row: row.get("source") not in ("original", readings_view.SOURCE))
        for row in rows:
            text = self._content(row)
            if row != (data or V08) and row.get("source") != "correction" and text and self._find(text):
                edit_mode.choose(self.combo, row)
                return row
        return data

    def _content(self, data: dict) -> str:
        if data.get("source") == "original":
            return self._text
        return data.get("corrected_text" if data.get("source") == "correction" else "content") or ""

    def _shown(self, data: Optional[dict]) -> tuple[str, bool]:
        data = data or V08
        sync_marks_legend_button(self.legend, self.combo)
        return self._content(data), display_is_rtl(data.get("source"), data.get("language"))

    def _taken(self, _index: int) -> None:
        """The reader chose a version."""
        data = self.combo.currentData()
        if data and data.get("source") != "header":
            self._by_hand = True
            self.chosen.emit(*self._shown(data))

    def on_show(self) -> dict:
        """The version on show, as ``same_version`` takes it: its row's data, and its "name"."""
        return {**(self.combo.currentData() or V08), "name": self.combo.currentText().strip() or MIDRASH_V08_NAME}

    def is_translation(self) -> bool:
        return str((self.combo.currentData() or {}).get("source") or "").endswith("translation")


__all__ = ["CorrectionsReader", "PageSources", "PageVersions", "correction_label", "page_corrections", "same_version"]
