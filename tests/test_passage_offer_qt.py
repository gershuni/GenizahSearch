# -*- coding: utf-8 -*-
"""desktop/passage_offer.py: the question when letter-level search has no index.

Download (the default when the list offers it), Build here instead (from the transcriptions,
downloaded first when they are not here), or Later, with "Do not ask again" at startup only. The
list, the downloads and the window are stand-ins; the words are the approved board's.
"""
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QObject, pyqtSignal  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QProgressDialog, QWidget  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_manager as dmg  # noqa: E402
from desktop import data_update as du  # noqa: E402
from desktop import passage_offer as po  # noqa: E402
from shared import data_catalog as dc  # noqa: E402
from shared import data_manifest  # noqa: E402
from shared.data_manifest import Offer, Part  # noqa: E402
from shared.passage_index import layout_fingerprint  # noqa: E402

MB = 1024 * 1024
URL = "https://github.com/gershuni/GenizahSearch/releases/download/index-1.0/"


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


@pytest.fixture(autouse=True)
def _slot_errors_fail(monkeypatch):
    errors = []
    monkeypatch.setattr(sys, 'excepthook', lambda *a: errors.append(a))
    yield
    assert not errors, errors


@pytest.fixture(autouse=True)
def _no_transcriptions_file(monkeypatch, tmp_path):
    """The build's figure is sized from the transcriptions file, which a test machine may or may
    not have: none here, so a box built with ``corpus_here`` quotes the nominal file's 7.8 GB
    (``passage_lifecycle.NOMINAL_CORPUS_BYTES``)."""
    from shared.config import Config
    monkeypatch.setattr(Config, 'FILE_V8', str(tmp_path / 'no-Transcriptions.txt'))


def letter_offer(layout=None):
    return Offer(dc.LETTER_LEVEL_NAME, dc.PASSAGE, '1.0', [Part(URL + 'l.part001', 3000 * MB, 'a' * 64)], 'zstd',
                 sequence=7, extra={'unpacked_bytes': 3500 * MB, 'layout': layout or layout_fingerprint()})


def corpus_offer():
    return Offer(dc.CORPUS_NAME, dc.FILE, '2026.12.1', [Part(URL + 'Transcriptions.txt.zst', 302 * MB, 'b' * 64)],
                 'zstd', bytes=1400 * MB, sha256='c' * 64, sequence=7)


def listed(offers=None, status=data_manifest.VERIFIED):
    return dmg.ListResult(status, offers or {}, '', sequence=7)


class Window(QWidget):
    def __init__(self):
        super().__init__()
        self.builds = []

    def run_passage_index_build(self, confirm=True):
        self.builds.append(confirm)


def words(box, name):
    return box.findChild(QLabel, name).text()


# ── The question ────────────────────────────────────────────────────


def test_with_a_download_it_is_the_default_and_the_build_is_the_alternative():
    box = po.LetterLevelQuestion(None, offer=letter_offer(), corpus_here=True)
    assert box.windowTitle() == "Letter-level search"
    assert words(box, 'heading') == "Letter-level search needs its index"
    assert words(box, 'body').startswith("It finds parallels in Composition Search much faster than chunk search")
    assert words(box, 'details') == ("Download: 2.9 GB, about 3.4 GB on disk.\n"
                                     "Build here instead: about 10 minutes, with about 7.8 GB free while it runs.")
    assert box.btn_download.text() == "Download (2.9 GB)" and box.btn_download.isDefault()
    assert box.btn_build.text() == "Build here instead" and not box.btn_build.isHidden()
    assert not box.dont_ask.isHidden()                     # at startup


def test_asked_for_it_offers_no_do_not_ask_again():
    box = po.LetterLevelQuestion(None, offer=letter_offer(), corpus_here=True, explicit=True)
    assert box.dont_ask.isHidden()


def test_without_the_transcriptions_here_they_are_downloaded_first():
    box = po.LetterLevelQuestion(None, offer=letter_offer(), corpus_offer=corpus_offer())
    # Sized from the file the list offers (1400 MB on disk), the one the build will read, not the
    # nominal file's 7.8 GB.
    assert words(box, 'details').endswith(
        "Build here instead: about 10 minutes, with about 7.2 GB free while it runs. The transcriptions "
        "(302.0 MB) are downloaded first, as they are not on this computer.")


def test_with_no_download_the_build_is_the_one_way():
    box = po.LetterLevelQuestion(None, corpus_here=True)
    assert box.btn_download.isHidden() and box.btn_build.text() == "Build here" and box.btn_build.isDefault()
    assert words(box, 'details') == "Build here: about 10 minutes, with about 7.8 GB free while it runs."


def test_with_nothing_to_build_from_only_the_download_is_offered():
    box = po.LetterLevelQuestion(None, offer=letter_offer())
    assert box.btn_build.isHidden() and not box.btn_download.isHidden()


@pytest.mark.parametrize('result, expect', [
    (listed({dc.LETTER_LEVEL_NAME: letter_offer(), dc.CORPUS_NAME: corpus_offer()}), (True, True)),
    (listed({dc.LETTER_LEVEL_NAME: letter_offer(layout={'layout_version': 99})}), (False, False)),
    (listed({dc.LETTER_LEVEL_NAME: letter_offer()}, status=data_manifest.UNAVAILABLE), (False, False)),
    (None, (False, False)),
], ids=['offered', 'another layout', 'no list', 'nothing read'])
def test_the_entries_it_offers_come_from_a_verified_list_of_this_layout(result, expect):
    offer, corpus = po.offers_of(result)
    assert (offer is not None, corpus is not None) == expect


# ── What it does ────────────────────────────────────────────────────


def ask(monkeypatch, win, result, answer, *, corpus_here=False, explicit=False, dont_ask=False):
    monkeypatch.setattr(po, '_corpus_here', lambda: corpus_here)
    shown = []

    def run_box(box):
        shown.append(box)
        box.dont_ask.setChecked(dont_ask)
        box.choice = answer
    po.ask(win, explicit, list_result=result, run_box=run_box)
    return shown


class FakeDownload(QObject):
    progressed = pyqtSignal(str, object, object)
    finished = pyqtSignal(bool, str)

    def __init__(self, offer):
        super().__init__()
        self.offer = offer
        self.stage, self.done, self.total = '', 0, 0
        self.cancelled = 0

    def is_active(self):
        return True

    def cancel(self):
        self.cancelled += 1


def test_download_starts_it_with_a_window_that_follows_it(monkeypatch):
    started = []

    def start(win, offer, **kw):
        started.append(FakeDownload(offer))
        return started[-1]
    monkeypatch.setattr(po.passage_download, 'start_passage_download', start)
    monkeypatch.setattr(po.passage_download, 'active', lambda win: None)
    win = Window()
    shown = ask(monkeypatch, win, listed({dc.LETTER_LEVEL_NAME: letter_offer()}), po.DOWNLOAD, corpus_here=True)
    assert len(shown) == 1 and [d.offer.name for d in started] == [dc.LETTER_LEVEL_NAME] and win.builds == []
    progress = win._passage_download_window
    dl = started[0]
    dl.stage, dl.done, dl.total = 'download', 1500 * MB, 3000 * MB
    dl.progressed.emit(dl.stage, dl.done, dl.total)
    assert progress.dialog.labelText() == "Downloading 50%: 1.5 GB of 2.9 GB" and progress.dialog.value() == 500
    dl.stage = 'install'
    dl.progressed.emit(dl.stage, 0, 0)
    assert progress.dialog.labelText() == "Putting it in place" and progress.dialog.maximum() == 0
    progress.dialog.canceled.emit()
    assert dl.cancelled == 1
    dl.finished.emit(True, '')
    assert not progress.dialog.isVisible()


def test_build_here_with_the_transcriptions_here_builds_without_asking_again(monkeypatch):
    win = Window()
    ask(monkeypatch, win, listed({dc.LETTER_LEVEL_NAME: letter_offer()}), po.BUILD, corpus_here=True)
    assert win.builds == [False]


def test_build_here_without_them_downloads_the_transcriptions_then_builds(monkeypatch):
    runs = []

    class Run(QObject):
        finished = pyqtSignal(list)

        def __init__(self, parent, updates, data_dir=None, **kw):
            super().__init__()
            self.updates, self.started = updates, False
            runs.append(self)

        def start(self):
            self.started = True
    monkeypatch.setattr(po.data_update, 'DataUpdateRun', Run)
    win = Window()
    ask(monkeypatch, win, listed({dc.CORPUS_NAME: corpus_offer()}), po.BUILD)
    assert len(runs) == 1 and runs[0].started and [u['name'] for u in runs[0].updates] == [dc.CORPUS_NAME]
    assert win._data_update is runs[0] and win.builds == []
    monkeypatch.setattr(po, '_corpus_here', lambda: True)   # installed, Config.FILE_V8 pointing at it
    item = du.UpdateItem.from_dict(runs[0].updates[0])
    item.state = du.REPLACED
    runs[0].finished.emit([item])
    assert win.builds == [False]


class ActiveRun(QObject):
    finished = pyqtSignal(list)

    def __init__(self, names):
        super().__init__()
        self.items = [du.UpdateItem(name=n, subdir='', url='') for n in names]

    def is_active(self):
        return True


def test_build_here_waits_for_a_transcriptions_download_already_running(monkeypatch):
    """Codex on #264: a second run for the same file would write the same .tmp file."""
    made = []
    monkeypatch.setattr(po.data_update, 'DataUpdateRun', lambda *a, **k: made.append(1))
    win = Window()
    running = ActiveRun([dc.CORPUS_NAME, 'pgp.db'])
    win._data_update = running
    ask(monkeypatch, win, listed({dc.CORPUS_NAME: corpus_offer()}), po.BUILD)
    assert made == [] and win._data_update is running and win.builds == []
    monkeypatch.setattr(po, '_corpus_here', lambda: True)
    item = running.items[0]
    item.state = du.REPLACED
    running.finished.emit([item])
    assert win.builds == [False]


def test_build_here_refuses_beside_another_data_update(monkeypatch):
    made, notes = [], []
    monkeypatch.setattr(po.data_update, 'DataUpdateRun', lambda *a, **k: made.append(1))
    monkeypatch.setattr(po.QMessageBox, 'information', lambda parent, title, text: notes.append(text))
    win = Window()
    win._data_update = ActiveRun(['pgp.db'])
    ask(monkeypatch, win, listed({dc.CORPUS_NAME: corpus_offer()}), po.BUILD)
    assert made == [] and notes == ["An update is already running."] and win.builds == []


def test_a_failed_transcriptions_download_builds_nothing(monkeypatch):
    runs = []

    class Run(QObject):
        finished = pyqtSignal(list)

        def __init__(self, parent, updates, data_dir=None, **kw):
            super().__init__()
            self.updates = updates
            runs.append(self)

        def start(self):
            pass
    monkeypatch.setattr(po.data_update, 'DataUpdateRun', Run)
    win = Window()
    ask(monkeypatch, win, listed({dc.CORPUS_NAME: corpus_offer()}), po.BUILD)
    item = du.UpdateItem.from_dict(runs[0].updates[0])
    item.state = du.FAILED
    runs[0].finished.emit([item])
    assert win.builds == []


@pytest.mark.parametrize('explicit, dont_ask, saved', [
    (False, True, [{'passage_build_prompt': 'never'}]),
    (False, False, []),
    (True, True, []),                                       # hidden when asked for: never saved
])
def test_later_remembers_do_not_ask_again_only_at_startup(monkeypatch, explicit, dont_ask, saved):
    got = []
    monkeypatch.setattr(po, 'save_app_config', lambda d: got.append(d))
    win = Window()
    ask(monkeypatch, win, listed({dc.LETTER_LEVEL_NAME: letter_offer()}), po.LATER, explicit=explicit,
        dont_ask=dont_ask)
    assert got == saved and win.builds == []


def test_with_nothing_to_offer_startup_is_silent_and_a_click_gets_a_note(monkeypatch):
    notes = []
    monkeypatch.setattr(po.QMessageBox, 'information', lambda parent, title, text: notes.append(text))
    win = Window()
    assert ask(monkeypatch, win, listed({}), po.DOWNLOAD) == [] and notes == []
    assert ask(monkeypatch, win, listed({}), po.DOWNLOAD, explicit=True) == []
    assert len(notes) == 1 and notes[0].startswith("Letter-level search needs its index, which is not on this computer.")


@pytest.mark.parametrize('state', ['available', 'building', 'downloading', 'closing'])
def test_nothing_is_asked_when_things_changed_while_the_list_was_read(monkeypatch, state):
    from desktop import passage_lifecycle
    monkeypatch.setattr(passage_lifecycle, 'passage_available', lambda: state == 'available')
    monkeypatch.setattr(po.passage_download, 'active', lambda win: object() if state == 'downloading' else None)
    win = Window()
    win._passage_build_in_flight = state == 'building'
    win._close_pending = state == 'closing'
    assert ask(monkeypatch, win, listed({dc.LETTER_LEVEL_NAME: letter_offer()}), po.DOWNLOAD) == []


def test_the_list_is_read_in_a_thread_before_asking(monkeypatch):
    started = []

    class Thread(QObject):
        listed = pyqtSignal(object)

        def __init__(self, data_dir, fresh=False):
            super().__init__()
            started.append(data_dir)
            self.alive = False

        def start(self):
            self.alive = True

        def isRunning(self):
            return self.alive
    monkeypatch.setattr(po.data_manager, 'ListThread', Thread)
    shown = []
    monkeypatch.setattr(po, '_corpus_here', lambda: True)
    win = Window()
    po.ask(win, run_box=shown.append, data_dir='/data')
    assert started == ['/data'] and shown == []             # nothing before the list has answered
    po.ask(win, explicit=True, run_box=shown.append, data_dir='/data')
    assert started == ['/data']                              # one question at a time
    asking = win._passage_offer_asking
    asking.thread.alive = False
    asking.thread.listed.emit(listed({dc.LETTER_LEVEL_NAME: letter_offer()}))
    assert len(shown) == 1


def test_the_progress_window_is_not_modal():
    dl = FakeDownload(letter_offer())
    progress = po.DownloadProgress(None, dl, dialog=QProgressDialog())
    assert not progress.dialog.isModal()
    progress.dialog.close()
