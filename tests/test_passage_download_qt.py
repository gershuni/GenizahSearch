# -*- coding: utf-8 -*-
"""desktop/passage_download.py: the letter-level index downloaded in parts, checked and swapped in.

A tiny index built by the real builder is packed into parts a fake server serves. The thread runs
on the caller's thread here; the window is a stand-in with the release seam's real shape (a
signal to the UI thread, the slot closing the open index), so the swap goes through
desktop/passage_lifecycle.py on real folders.
"""
import os
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QObject, pyqtSignal  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import desktop.passage_lifecycle as pl  # noqa: E402
import genizah_core  # noqa: E402
from desktop import passage_download as pd  # noqa: E402
from shared import data_manifest  # noqa: E402
from shared import passage_package as pp  # noqa: E402
from shared.passage_corpus import iter_records  # noqa: E402
from shared.passage_index import open_index  # noqa: E402
from tests import passage_package_fixture as fx  # noqa: E402
from tests.passing_messages import SaysInPassing  # noqa: E402
from tests.test_index_download_qt import Server  # noqa: E402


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
def _clean_slot():
    pl.close_passage_state()
    yield
    pl.close_passage_state()


@pytest.fixture(scope='module')
def package(tmp_path_factory):
    pkg = fx.package(str(tmp_path_factory.mktemp('passage-qt')))
    pkg['served'] = {p['url']: pkg['files'][p['url'].rsplit('/', 1)[1]] for p in pkg['entry']['parts']}
    return pkg


class Window(SaysInPassing, QObject):
    """The attributes the download uses, with the window's release seam in its real shape."""

    _passage_release_requested = pyqtSignal(int)

    def __init__(self):
        super().__init__()
        self._passage_build_in_flight = False
        self.steps, self.released = [], []

    def _passage_release_seam(self, generation):
        # The real seam emits to the UI thread and waits; this test runs the thread on the UI
        # thread, so the stand-in closes in place (as the lifecycle's own tests do), after
        # checking the download connected the signal to the window's slot.
        self.connected_at_release = self.receivers(self._passage_release_requested)
        return self._on_passage_release_requested(generation)

    def _on_passage_release_requested(self, generation):
        result = pl.close_passage_state(int(generation))
        self.released.append(result)
        return result

    def _honour_deferred_comp_method(self):
        self.steps.append('honour')

    def _apply_default_comp_method(self):
        self.steps.append('default')

    def _revalidate_comp_method(self):
        self.steps.append('revalidate')


def sync_thread(server, before_install=None):
    class Sync(pd.PassageDownloadThread):
        def __init__(self, offer, root, sequence=0, release_live_state=None):
            super().__init__(offer, root, sequence, get=server.get, release_live_state=release_live_state)

        def start(self):
            self.run()

        def work(self):
            if before_install is not None:
                self.progress.connect(lambda stage, *_: before_install(self) if stage == pd.INSTALL else None)
            return super().work()
    return Sync


def offer_of(entry):
    return data_manifest.parse_offer(pp.NAME, entry, sequence=6)


@pytest.fixture
def built_here(tmp_path):
    """A live letter-level index built on this computer (7 records), installed in the slot."""
    root = str(tmp_path / 'passage_index')
    corpus = fx.write_corpus(tmp_path / 'small.txt', n_records=7)
    res = pl.run_build_and_swap(root, iter_records(corpus), [corpus], corpus, partitions=2,
                                release_live_state=pl.close_passage_state)
    pl.install_passage_state(pl.PassageState(index=res.index, live_dir=res.live_dir))
    return root


def live_records(root):
    idx = open_index(os.path.join(root, pl.LIVE_DIRNAME))
    try:
        return idx.n_records
    finally:
        idx.close()


def test_it_downloads_checks_and_replaces_the_index_built_here(package, built_here):
    win, said, ended = Window(), [], []
    dl = pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                                   thread_factory=sync_thread(Server(package['served'])),
                                   ask=lambda kind, text: said.append((kind, text)))
    dl.finished.connect(lambda ok, detail: ended.append((ok, detail)))
    # The thread ran on this thread: it has already ended (the signal came before the connect).
    assert not dl.is_active() and said == [('info', "The letter-level index is installed.")]
    assert win.released == [True] and win.steps == ['honour', 'default', 'revalidate']
    assert win.connected_at_release == 1 and win.receivers(win._passage_release_requested) == 0
    assert pl.passage_available() and live_records(built_here) == 20
    source = pp.source_record(os.path.join(built_here, pl.LIVE_DIRNAME))
    assert source['source'] == 'downloaded' and source['version'] == '2026.12.7' and source['sequence'] == 6
    assert not os.path.exists(pd.parts_dir(built_here, '2026.12.7'))            # the parts go once installed
    assert not os.path.exists(pp.staging_path(built_here))
    assert win.passing == "The letter-level index is ready."
    assert pd.active(win) is None


def test_while_a_search_holds_the_index_the_download_waits_and_then_replaces_it(package, built_here, monkeypatch):
    monkeypatch.setattr(pd, 'RETRY_SECONDS', 0.1)
    win, said = Window(), []
    refusals = [False, False]                          # two attempts while a search runs, then it has ended

    def seam(generation):
        if refusals:
            return refusals.pop()
        return win._on_passage_release_requested(generation)
    monkeypatch.setattr(win, '_passage_release_seam', seam)
    pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                              thread_factory=sync_thread(Server(package['served'])),
                              ask=lambda kind, text: said.append(kind))
    assert said == ['info'] and refusals == [] and win.released == [True]
    assert live_records(built_here) == 20


def test_another_window_downloading_into_the_same_folder_is_refused_and_its_files_kept(package, built_here):
    """Two windows of the app: the second's download would share the first's parts and staging."""
    staging = pp.staging_path(built_here)
    os.makedirs(staging)
    open(os.path.join(staging, 'manifest.json'), 'w').write('{}')        # the first window's, mid-unpack
    lock = pl.acquire_lock(built_here, pd.DOWNLOAD_LOCK_NAME)
    win, said = Window(), []
    try:
        pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                                  thread_factory=sync_thread(Server(package['served'])),
                                  ask=lambda kind, text: said.append((kind, text)))
    finally:
        pl.release_lock(lock)
    assert said[0][0] == 'error' and 'another window of the app' in said[0][1]
    assert os.path.isfile(os.path.join(staging, 'manifest.json'))          # nothing of the other's touched
    assert not os.path.exists(pd.parts_dir(built_here, '2026.12.7')) and live_records(built_here) == 7


def test_a_running_search_is_waited_for_without_asking_the_window(package, built_here, monkeypatch):
    """The release drains readers on the UI thread for up to 5 seconds: while a search is known to
    run, the download waits on its own thread and asks only when the search has ended."""
    monkeypatch.setattr(pd, 'READER_POLL_SECONDS', 0.1)
    searching = [True, True, True]                     # the search ends after three looks
    monkeypatch.setattr(pl, 'readers_active', lambda slot=pl.SLOT_GENIZAH: bool(searching and searching.pop()))
    win, said, asked = Window(), [], []
    real = win._passage_release_seam

    def seam(generation):
        asked.append(list(searching))
        return real(generation)
    monkeypatch.setattr(win, '_passage_release_seam', seam)
    pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                              thread_factory=sync_thread(Server(package['served'])),
                              ask=lambda kind, text: said.append(kind))
    assert asked == [[]] and said == ['info']          # asked once, after the search had ended
    assert live_records(built_here) == 20


def test_readers_active_looks_at_the_lease_count_without_waiting(built_here):
    import time as _time
    s = pl._SLOTS[pl.SLOT_GENIZAH]
    assert not pl.readers_active()
    with s.lease_lock:
        s.outstanding_leases += 1
    try:
        started = _time.monotonic()
        assert pl.readers_active()
        assert _time.monotonic() - started < 0.1
    finally:
        with s.lease_lock:
            s.outstanding_leases -= 1


def test_a_lock_that_cannot_be_taken_ends_the_download_with_its_reason(package, built_here, monkeypatch):
    """A read-only folder: the thread reports the failure, so nothing stays at Downloading."""
    def refused(root, name=pl.LOCK_NAME):
        raise PermissionError(13, 'Access is denied', os.path.join(root, name))
    monkeypatch.setattr(pl, 'acquire_lock', refused)
    win, said, ended = Window(), [], []
    dl = pd.PassageDownload(win, offer_of(package['entry']), root=built_here,
                            thread_factory=sync_thread(Server(package['served'])),
                            ask=lambda kind, text: said.append((kind, text)))
    dl.finished.connect(lambda ok, detail: ended.append((ok, detail)))
    assert dl.start()
    assert not dl.is_active() and ended and ended[0][0] is False
    assert "folder cannot be written to" in ended[0][1] and said[0][0] == 'error'
    assert win.receivers(win._passage_release_requested) == 0 and live_records(built_here) == 7


def test_a_folder_that_cannot_be_made_starts_nothing(package, tmp_path, monkeypatch):
    blocker = tmp_path / 'file'
    blocker.write_text('x')                                   # the root's parent is a file
    win, said = Window(), []
    dl = pd.PassageDownload(win, offer_of(package['entry']), root=str(blocker / 'passage_index'),
                            thread_factory=sync_thread(Server(package['served'])),
                            ask=lambda kind, text: said.append((kind, text)))
    assert not dl.start() and not dl.is_active()
    assert said[0][0] == 'error' and "folder cannot be written to" in said[0][1]
    assert win.receivers(win._passage_release_requested) == 0


def test_it_does_not_start_beside_a_local_build(package, built_here):
    win, said = Window(), []
    win._passage_build_in_flight = True
    assert pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                                     thread_factory=sync_thread(Server(package['served'])),
                                     ask=lambda kind, text: said.append(kind)) is None
    assert said == ['error'] and live_records(built_here) == 7


def test_a_part_that_never_matches_is_refused_and_the_index_stays(package, built_here):
    served = dict(package['served'])
    first = sorted(served)[0]
    served[first] = bytes(len(served[first]))                                      # the same size, other bytes
    win, said = Window(), []
    pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                              thread_factory=sync_thread(Server(served)),
                              ask=lambda kind, text: said.append((kind, text)))
    assert said[0][0] == 'error' and "A part of the letter-level index does not match" in said[0][1]
    assert win.released == [] and live_records(built_here) == 7 and pl.passage_available()
    assert not os.path.exists(pp.staging_path(built_here))


def test_a_cancel_keeps_the_parts_and_the_index(package, built_here):
    win, said = Window(), []
    holder = {}

    class CancelAfterOne(sync_thread(Server(package['served']))):
        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            holder['t'] = self
            self.progress.connect(lambda stage, done, total: self.request_cancel() if done >= 4000 else None)
    pd.start_passage_download(win, offer_of(package['entry']), root=built_here, thread_factory=CancelAfterOne,
                              ask=lambda kind, text: said.append(kind))
    assert said == [] and live_records(built_here) == 7
    kept = os.listdir(pd.parts_dir(built_here, '2026.12.7'))
    assert 'part001' in kept and 'part001.ok' in kept                              # kept for a later download
    assert not os.path.exists(pp.staging_path(built_here))


def test_while_another_window_builds_the_download_is_not_put_in_place(package, built_here):
    win, said = Window(), []
    held = {}

    def lock(thread):
        held['lock'] = pl.acquire_lock(built_here)
    try:
        pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                                  thread_factory=sync_thread(Server(package['served']), before_install=lock),
                                  ask=lambda kind, text: said.append((kind, text)))
    finally:
        pl.release_lock(held.get('lock'))
    assert said[0][0] == 'error' and 'another window' in said[0][1]
    assert live_records(built_here) == 7 and not os.path.exists(pp.staging_path(built_here))
    assert os.path.isfile(os.path.join(pd.parts_dir(built_here, '2026.12.7'), 'part001'))   # parts kept


def test_during_a_close_nothing_is_installed_in_the_window_and_the_disk_has_the_new_index(package, built_here):
    win, said = Window(), []
    win._close_pending = True
    pd.start_passage_download(win, offer_of(package['entry']), root=built_here,
                              thread_factory=sync_thread(Server(package['served'])),
                              ask=lambda kind, text: said.append(kind))
    assert not pl.passage_available() and win.steps == []                         # released, not reinstalled
    assert live_records(built_here) == 20


def test_the_window_waits_for_a_running_download_when_it_closes():
    win = Window()
    assert not pd.running(win)

    class Running:
        def isRunning(self):
            return True

        def request_cancel(self):
            self.cancelled = True
    dl = pd.PassageDownload(win, None, root='unused')
    dl.started, dl.thread = True, Running()
    win._passage_download = dl
    assert pd.running(win) and pd.active(win) is dl
    pd.cancel_for_close(win)
    assert dl.thread.cancelled


# ── Not enough disk space: the message can move the data (data location, board 9) ──

from unittest.mock import patch  # noqa: E402

from desktop import data_move_ask  # noqa: E402


def _offer_seams(monkeypatch, offer=True):
    seen = {'offered': [], 'warned': [], 'restarts': []}
    monkeypatch.setattr(pd.shutil, 'disk_usage', lambda p: type('U', (), {'free': 10})())
    monkeypatch.setattr(data_move_ask, 'can_offer', lambda folder: seen['offered'].append(folder) or offer)
    monkeypatch.setattr(data_move_ask, 'space_warning',
                        lambda parent, title, text, **kw: seen['warned'].append((parent, title, text, kw))
                        or 'cancelled')
    monkeypatch.setattr(data_move_ask, 'restart_program',
                        lambda dialog, window: seen['restarts'].append((dialog, window)) or True)
    return seen


def _download(package, root):
    return pd.PassageDownload(Window(), offer_of(package['entry']), root=root,
                              thread_factory=sync_thread(Server(package['served'])))


def test_a_download_without_room_offers_to_move_the_data(package, built_here, monkeypatch):
    seen = _offer_seams(monkeypatch)
    dl = _download(package, built_here)
    dl.finished.connect(lambda ok, detail: seen['warned'].append(('ended', ok)))
    with patch.object(pd.QMessageBox, 'warning') as warning:
        assert dl.start()
    assert warning.call_count == 0 and not dl.is_active()
    assert seen['offered'] == [built_here]
    assert seen['warned'][0] == ('ended', False), "the message comes once the download has ended"
    parent, title, text, kw = seen['warned'][1]
    assert parent is None and title == "Letter-level index"
    assert "could not be downloaded" in text and "Not enough disk space" in text
    assert kw['folder'] == built_here
    assert kw['restart']() is True and seen['restarts'] == [(None, dl.win)]
    assert live_records(built_here) == 7


def test_without_a_move_to_offer_the_message_is_as_it_was(package, built_here, monkeypatch):
    seen = _offer_seams(monkeypatch, offer=False)
    with patch.object(pd.QMessageBox, 'warning') as warning:
        _download(package, built_here).start()
    assert seen['warned'] == [] and warning.call_count == 1
    assert "Not enough disk space" in warning.call_args[0][2]


def test_during_a_close_no_move_is_offered(package, built_here, monkeypatch):
    seen = _offer_seams(monkeypatch)
    dl = _download(package, built_here)
    dl.win._close_pending = True
    with patch.object(pd.QMessageBox, 'warning') as warning:
        dl.start()
    assert seen['warned'] == [] and warning.call_count == 0
