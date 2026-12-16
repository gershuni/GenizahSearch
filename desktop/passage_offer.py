# -*- coding: utf-8 -*-
"""When letter-level search has no index: one question, Download / Build here instead / Later.

It replaces the old "Build letter-level index?" box and the silent switch back to chunk search
(the approved board "When it is missing", 2026-12-07). ``GenizahGUI._maybe_offer_passage_build``
calls :func:`maybe_ask`, which asks (:func:`ask`) at startup, once the letter-level index has been
looked for and is not there (unless "Do not ask again" was ticked: app config
``passage_build_prompt`` = ``never``), and every time someone picks letter-level search without it
(``explicit``: no "Do not ask again" then; the user just asked for it).

* The update list is read first, in a thread (``data_manager.ListThread``; a read of the last ten
  minutes serves), for the letter-level index's entry (one of this build's layout,
  ``data_catalog.passage_offer_fits``) and the transcriptions'.
* **Download (N GB)** starts ``desktop/passage_download.py`` with a window of its own that follows
  it (:class:`DownloadProgress`: the figures, Cancel); letter-level search uses the index once it
  is in place.
* **Build here instead** builds it from ``Transcriptions.txt`` (``run_passage_index_build``,
  ``confirm=False``: this question stated the figures). When the file is not on this computer and
  the list offers it, it is downloaded first, in the update window, and the build follows.
* With no download offered (no list, another layout), the build is the one way, under **Build
  here**; with neither, nothing is shown at startup, and a short note when it was asked for.
"""
from __future__ import annotations

import logging
from typing import Callable, Optional

from PyQt6.QtCore import QObject, Qt, pyqtSlot
from PyQt6.QtWidgets import (QCheckBox, QDialog, QHBoxLayout, QLabel, QMessageBox, QProgressDialog, QPushButton,
                             QVBoxLayout, QWidget)

from desktop import data_manager, data_update, passage_download, passage_lifecycle
from desktop.data_wording import amount_text, size_text
from genizah_core import load_app_config, save_app_config, tr
from shared import data_catalog as dc
from shared import data_manifest

logger = logging.getLogger("genizah." + __name__)

NEVER_KEY = 'passage_build_prompt'      # = 'never': not asked at startup again (as before)
DOWNLOAD = 'download'
BUILD = 'build'
LATER = 'later'

HEADING = "Letter-level search needs its index"
BODY = ("It finds parallels in Parallels Search much faster than chunk search, with far fewer "
        "unrelated results. Its index is not on this computer yet.")
DOWNLOAD_LINE = "Download: {download}, about {disk} on disk."
# {need}: what the build needs free while it runs, in GB, from the transcriptions it will read
# (``passage_lifecycle.corpus_build_need_gb``): the figure its own preflight refuses on, rounded up.
BUILD_INSTEAD_LINE = "Build here instead: about 10 minutes, with about {need} GB free while it runs."
BUILD_LINE = "Build here: about 10 minutes, with about {need} GB free while it runs."
CORPUS_FIRST = "The transcriptions ({size}) are downloaded first, as they are not on this computer."
NOTHING = ("Letter-level search needs its index, which is not on this computer. The update list does not "
           "offer it now, and the transcriptions it is built from are not here either; Settings › Data › "
           "Manage data shows both when they are offered.")


class LetterLevelQuestion(QDialog):
    """The question itself (the board's words). ``offer``: the letter-level index's verified entry,
    or None; ``corpus_here``: Transcriptions.txt is on this computer; ``corpus_offer``: the list's
    entry for it, or None; ``explicit``: asked for (no "Do not ask again")."""

    def __init__(self, parent=None, *, offer=None, corpus_here: bool = False, corpus_offer=None,
                 explicit: bool = False):
        super().__init__(parent if isinstance(parent, QWidget) else None)
        self.offer, self.corpus_here, self.corpus_offer = offer, corpus_here, corpus_offer
        self.choice = LATER
        self.setWindowTitle(tr("Letter-level search"))
        lay = QVBoxLayout(self)
        heading = QLabel(tr(HEADING))
        font = heading.font()
        font.setBold(True)
        font.setPointSizeF(font.pointSizeF() * 1.2)
        heading.setFont(font)
        heading.setObjectName('heading')
        lay.addWidget(heading)
        body = QLabel(tr(BODY))
        body.setWordWrap(True)
        body.setObjectName('body')
        lay.addWidget(body)
        lines = []
        if offer is not None:
            lines.append(tr(DOWNLOAD_LINE).format(download=size_text(offer.download_bytes),
                                                  disk=size_text(int(offer.extra.get('unpacked_bytes') or 0))))
        if self.can_build():
            # The file here, or the one the list offers (downloaded first): what the build reads.
            corpus_bytes = None if corpus_here else int(getattr(corpus_offer, 'bytes', 0) or 0)
            lines.append(tr(BUILD_INSTEAD_LINE if offer is not None else BUILD_LINE).format(
                need=passage_lifecycle.corpus_build_need_gb(corpus_bytes)))
            if not corpus_here:
                lines[-1] += " " + tr(CORPUS_FIRST).format(size=size_text(corpus_offer.download_bytes))
        self.details = QLabel("\n".join(lines))
        self.details.setObjectName('details')
        self.details.setWordWrap(True)
        self.details.setStyleSheet("color: palette(placeholder-text);")
        lay.addWidget(self.details)
        lay.addStretch(1)
        foot = QHBoxLayout()
        self.dont_ask = QCheckBox(tr("Do not ask again"))
        self.dont_ask.setObjectName('dont ask')
        self.dont_ask.setVisible(not explicit)     # someone who just picked it asked for it
        foot.addWidget(self.dont_ask)
        foot.addStretch(1)
        self.btn_later = self._button(LATER, tr("Later"), foot)
        self.btn_build = self._button(BUILD, tr("Build here instead") if offer is not None else tr("Build here"),
                                      foot)
        self.btn_build.setVisible(self.can_build())
        self.btn_download = self._button(DOWNLOAD, tr("Download ({size})").format(
            size=size_text(offer.download_bytes)) if offer is not None else tr("Download"), foot)
        self.btn_download.setVisible(offer is not None)
        default = self.btn_download if offer is not None else self.btn_build
        default.setDefault(True)
        default.setFocus()
        lay.addLayout(foot)
        self.setMinimumWidth(560)

    def can_build(self) -> bool:
        return self.corpus_here or self.corpus_offer is not None

    def _button(self, choice: str, text: str, row) -> QPushButton:
        b = QPushButton(text)
        b.setObjectName(choice)
        b.setAutoDefault(False)
        b.clicked.connect(lambda _=False, c=choice: self._answer(c))
        row.addWidget(b)
        return b

    def _answer(self, choice: str):
        self.choice = choice
        self.accept()


class DownloadProgress(QObject):
    """The download's own window when the question started it: its figures and Cancel, closed when
    it ends (the Data Manager's row shows the same). Not modal."""

    def __init__(self, win, dl, dialog: Optional[QProgressDialog] = None):
        super().__init__(win if isinstance(win, QObject) else None)
        self.dl = dl
        self.dialog = dialog or QProgressDialog(tr("Downloading the letter-level index..."), tr("Cancel"), 0, 1000,
                                                win if isinstance(win, QWidget) else None)
        self.dialog.setWindowTitle(tr("Letter-level index"))
        self.dialog.setWindowModality(Qt.WindowModality.NonModal)
        self.dialog.setAutoClose(False)
        self.dialog.setAutoReset(False)
        self.dialog.setMinimumDuration(0)
        self.dialog.canceled.connect(dl.cancel)
        dl.progressed.connect(self._on_progress)
        dl.finished.connect(self._on_finished)
        self.dialog.show()

    def text(self) -> str:
        dl = self.dl
        if dl.stage == passage_download.DOWNLOAD and dl.total:
            return tr("Downloading {pct}%: {amount}").format(
                pct=int(dl.done * 100 / dl.total), amount=amount_text(dl.done, dl.total))
        return {passage_download.UNPACK: tr("Unpacking"), passage_download.CHECK: tr("Checking"),
                passage_download.INSTALL: tr("Putting it in place")}.get(dl.stage,
                                                                          tr("Downloading the letter-level index..."))

    def _on_progress(self, *_):
        dl = self.dl
        self.dialog.setLabelText(self.text())
        if dl.stage == passage_download.DOWNLOAD and dl.total:
            self.dialog.setRange(0, 1000)
            self.dialog.setValue(int(dl.done * 1000 / dl.total))
        else:
            self.dialog.setRange(0, 0)               # busy: unpacking, checking, the swap

    def _on_finished(self, *_):
        self.dialog.close()


# ── The flow ────────────────────────────────────────────────────────


def _corpus_here() -> bool:
    return data_manager.corpus_available()


def offers_of(result) -> tuple:
    """``(the letter-level entry, the transcriptions' entry)`` a verified list offers this build."""
    if result is None or result.status != data_manifest.VERIFIED:
        return None, None
    offer = result.offers.get(dc.LETTER_LEVEL_NAME)
    if offer is not None and not dc.passage_offer_fits(offer):
        offer = None
    return offer, result.offers.get(dc.CORPUS_NAME)


class _Asking(QObject):
    """One question on its way: the list's read, answered on the UI thread (a slot of an object
    that lives there), the thread kept until it has finished."""

    def __init__(self, win, explicit: bool, run_box: Optional[Callable], data_dir: str):
        super().__init__(win if isinstance(win, QObject) else None)
        self.win, self.explicit, self.run_box = win, explicit, run_box
        self.thread = data_manager.ListThread(data_dir)
        self.thread.listed.connect(self.on_listed)

    def running(self) -> bool:
        return self.thread.isRunning()

    @pyqtSlot(object)
    def on_listed(self, result):
        _ask_with(self.win, self.explicit, result, self.run_box)


def maybe_ask(win, explicit: bool = False) -> None:
    """Ask (:func:`ask`) when letter-level search has no index and the question is worth asking.

    Asked once per launch at startup, unless "Do not ask again" was ticked; every time letter-level
    search is picked without the index (``explicit``, which overrides both: those exist to stop US
    nagging, and the user just asked for this on purpose). Silent while an index is there or on its
    way, while the window closes, and while the MAIN index is missing too: the first-run window
    offers both then.

    While the index is still being opened at startup (``_passage_load_in_flight``), "no index"
    means "no answer yet": nothing is asked, and an explicit request is kept for the load, whose
    own call (``GenizahGUI._on_passage_loaded``) then asks as explicitly as it was asked for, or
    not at all if the index is there."""
    if getattr(win, '_close_pending', False):
        return
    if getattr(win, '_passage_load_in_flight', False):
        win._passage_offer_owed = bool(getattr(win, '_passage_offer_owed', False) or explicit)
        return
    explicit = bool(explicit or win.__dict__.pop('_passage_offer_owed', False))
    if not explicit and getattr(win, '_passage_offer_shown', False):
        return
    if passage_lifecycle.passage_available():
        return                      # there is one; nothing to offer
    if getattr(win, '_passage_build_in_flight', False):
        return
    if passage_download.active(win) is not None:
        return                      # one is on its way
    engine = getattr(win, 'searcher', None)
    if engine is None or getattr(engine, 'index', None) is None:
        # The MAIN index is missing too, and the first-run window offers the letter-level index
        # with it. Stacking a second modal on a user who has no index at all is noise.
        return
    if not explicit:
        try:
            if load_app_config().get(NEVER_KEY) == 'never':
                return
        except Exception:                                    # noqa: BLE001
            logger.exception('could not read the passage build preference')
    win._passage_offer_shown = True
    ask(win, explicit=explicit)


def ask(win, explicit: bool = False, *, list_result=None, run_box: Optional[Callable] = None,
        data_dir: Optional[str] = None) -> None:
    """Read the list (unless ``list_result`` is given), then ask and act (see the module
    docstring). ``run_box`` shows the question and returns when it is answered (tests). One
    question at a time: while a read for one is running, another is not started."""
    if list_result is not None:
        _ask_with(win, explicit, list_result, run_box)
        return
    pending = getattr(win, '_passage_offer_asking', None)
    if pending is not None and pending.running():
        return
    asking = _Asking(win, explicit, run_box, data_dir or dc.user_data_dir())
    win._passage_offer_asking = asking            # kept, with its thread, until it has answered
    asking.thread.start()


def _ask_with(win, explicit: bool, result, run_box: Optional[Callable]) -> None:
    from desktop import passage_lifecycle
    if getattr(win, '_close_pending', False) or passage_lifecycle.passage_available() or \
            getattr(win, '_passage_build_in_flight', False) or passage_download.active(win) is not None:
        return                                     # it changed while the list was read
    offer, corpus_offer = offers_of(result)
    corpus_here = _corpus_here()
    if offer is None and not corpus_here and corpus_offer is None:
        logger.info("Letter-level index missing; nothing to offer (list: %s)", getattr(result, 'status', None))
        if explicit:
            QMessageBox.information(win if isinstance(win, QWidget) else None, tr("Letter-level search"),
                                    tr(NOTHING))
        return
    box = LetterLevelQuestion(win, offer=offer, corpus_here=corpus_here, corpus_offer=corpus_offer,
                              explicit=explicit)
    (run_box or (lambda b: b.exec()))(box)
    act(win, box, result)


def act(win, box: LetterLevelQuestion, result=None) -> str:
    """Do what the question's answer asks."""
    choice = box.choice
    logger.info("Letter-level index missing: %s", choice)
    if choice == LATER:
        if not box.dont_ask.isHidden() and box.dont_ask.isChecked():      # offered at startup only
            save_app_config({NEVER_KEY: 'never'})
        return choice
    if choice == DOWNLOAD and box.offer is not None:
        dl = passage_download.start_passage_download(win, box.offer)
        if dl is not None:
            win._passage_download_window = DownloadProgress(win, dl)
        return choice
    if choice == BUILD:
        if box.corpus_here:
            win.run_passage_index_build(confirm=False)
        elif box.corpus_offer is not None:
            _corpus_then_build(win, box.corpus_offer, getattr(result, 'sequence', 0))
    return choice


def _corpus_then_build(win, corpus_offer, sequence: int = 0) -> None:
    """Transcriptions.txt downloaded first (the update window shows it), then the build from it.
    One data update at a time (Codex on #264: two runs would write the same .tmp file): one already
    downloading the transcriptions is waited for; any other refuses, with the reason."""
    def ended(items):
        if any(i.name == dc.CORPUS_NAME and i.state == data_update.REPLACED for i in items) and _corpus_here():
            logger.info("Letter-level index: the transcriptions are in; building it here")
            win.run_passage_index_build(confirm=False)

    active = getattr(win, '_data_update', None)
    if active is not None and active.is_active():
        if any(i.name == dc.CORPUS_NAME for i in getattr(active, 'items', [])):
            active.finished.connect(ended)        # already on its way: the build follows it
            return
        QMessageBox.information(win if isinstance(win, QWidget) else None, tr("Letter-level search"),
                                tr("An update is already running."))
        return
    s = dc.spec(dc.CORPUS_NAME)
    run = data_update.DataUpdateRun(win, [corpus_offer.as_update(s.subdir, '', installed=False)],
                                    dc.user_data_dir(), on_reset=data_manager.window_on_reset(win))
    run.finished.connect(ended)
    win._data_update = run                        # the window's close stops it
    run.start()

