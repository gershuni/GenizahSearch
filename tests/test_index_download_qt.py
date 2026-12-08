# -*- coding: utf-8 -*-
"""desktop/index_download.py: the index downloaded in parts, resumed, checked and swapped in.

A tiny index built by the real Indexer is packed into parts a fake server serves (with or
without Range support). The thread runs on the caller's thread here; the window is a stand-in
with the attributes the lifecycle uses. The swap goes through desktop/index_install.py and
shared/index_swap.py on real folders.
"""
import os
import shutil
import sys
from unittest.mock import patch

import pytest
import requests

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QObject  # noqa: E402
from PyQt6.QtWidgets import QApplication, QPushButton  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import index_download as idl  # noqa: E402
from desktop.index_rebuild_bar import IndexRebuildBar  # noqa: E402
from shared import data_manifest  # noqa: E402
from shared import index_package as ip  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.data_manifest import Part  # noqa: E402
from tests.data_release_fakes import sha  # noqa: E402
from tests.index_build_fixture import build_index  # noqa: E402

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


class Resp:
    def __init__(self, data, status=200, fail_after=None):
        self.data, self.status_code, self.fail_after = data, status, fail_after
        self.headers = {'content-length': str(len(data))}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def iter_content(self, chunk_size=None):
        sent = 0
        for i in range(0, len(self.data), 500):
            if self.fail_after is not None and sent >= self.fail_after:
                raise requests.ConnectionError("reset")
            chunk = self.data[i:i + 500]
            sent += len(chunk)
            yield chunk

    def close(self):
        pass


class Server:
    """Serves ``files`` (url -> bytes); honours Range unless ``ranges`` is False."""

    def __init__(self, files, ranges=True):
        self.files, self.ranges, self.requests, self.fail_after = files, ranges, [], {}

    def get(self, url, headers=None, **kw):
        self.requests.append((url, dict(headers or {})))
        data = self.files[url]
        rng = (headers or {}).get('Range')
        fail = self.fail_after.pop(url, None)
        if rng and self.ranges:
            start = int(rng.split('=')[1].rstrip('-'))
            return Resp(data[start:], status=206, fail_after=fail)
        return Resp(data, fail_after=fail)


# ── One part ────────────────────────────────────────────────────────


def part_of(data, name='part'):
    return Part(URL + name, len(data), sha(data))


def test_a_part_resumes_with_a_range_request(tmp_path):
    data = os.urandom(3000)
    p = part_of(data)
    (tmp_path / 'part001.partial').write_bytes(data[:1200])
    server = Server({p.url: data})
    out = idl.fetch_part(server.get, p, str(tmp_path), 1, lambda: False, lambda n: None)
    assert open(out, 'rb').read() == data
    assert server.requests[0][1] == {'Range': 'bytes=1200-'}
    assert (tmp_path / 'part001.ok').read_text() == p.sha256


def test_a_server_that_ignores_the_range_sends_the_whole_part_again(tmp_path):
    data = os.urandom(3000)
    p = part_of(data)
    (tmp_path / 'part001.partial').write_bytes(data[:1200])
    out = idl.fetch_part(Server({p.url: data}, ranges=False).get, p, str(tmp_path), 1, lambda: False, lambda n: None)
    assert open(out, 'rb').read() == data


def test_a_part_already_checked_is_not_downloaded_again(tmp_path):
    data = os.urandom(1000)
    p = part_of(data)
    (tmp_path / 'part001').write_bytes(data)
    (tmp_path / 'part001.ok').write_text(p.sha256)
    server = Server({})
    idl.fetch_part(server.get, p, str(tmp_path), 1, lambda: False, lambda n: None)
    assert server.requests == []


def test_a_part_that_does_not_match_is_downloaded_once_more_then_refused(tmp_path):
    data = os.urandom(1000)
    p = Part(URL + 'part', 1000, '0' * 64)
    server = Server({p.url: data})
    with pytest.raises(idl.DownloadError, match='does not match'):
        idl.fetch_part(server.get, p, str(tmp_path), 1, lambda: False, lambda n: None)
    assert len(server.requests) == 2 and os.listdir(tmp_path) == []


def test_a_cut_connection_keeps_what_arrived_for_the_next_try(tmp_path):
    data = os.urandom(3000)
    p = part_of(data)
    server = Server({p.url: data})
    server.fail_after[p.url] = 1500
    with pytest.raises(idl.DownloadError, match='Network error'):
        idl.fetch_part(server.get, p, str(tmp_path), 1, lambda: False, lambda n: None)
    assert (tmp_path / 'part001.partial').stat().st_size == 1500
    out = idl.fetch_part(server.get, p, str(tmp_path), 1, lambda: False, lambda n: None)
    assert open(out, 'rb').read() == data and server.requests[-1][1] == {'Range': 'bytes=1500-'}


def test_a_link_off_the_project_is_refused(tmp_path):
    with pytest.raises(idl.DownloadError, match='not a GenizahSearch release'):
        idl.fetch_part(Server({}).get, Part('https://evil.example/x', 1, 'a' * 64), str(tmp_path), 1,
                       lambda: False, lambda n: None)


# ── The whole download ──────────────────────────────────────────────


@pytest.fixture(scope='module')
def package(tmp_path_factory):
    base = tmp_path_factory.mktemp('dl')
    index_dir, corpus, libs = build_index(base / 'built')
    out = base / 'out'
    entry = ip.pack(index_dir, str(out), corpus=corpus, libraries_csv=libs, version='1.0', tag='index-1.0',
                    level=3, limit=3000, log=lambda *a: None)
    files = {p['url']: open(out / p['url'].rsplit('/', 1)[1], 'rb').read() for p in entry['parts']}
    return {'index_dir': index_dir, 'entry': entry, 'files': files, 'libs': libs}


class Searcher:
    def __init__(self):
        self.calls = []

    def close_index(self):
        self.calls.append('close')

    def reload_index(self):
        self.calls.append('reload')

    def browse_map_replaced(self):
        self.calls.append('browse_map')


class Editions:
    def __init__(self):
        self.calls = []

    def suspend(self, why):
        self.calls.append(('suspend', why))

    def resume(self, why):
        self.calls.append(('resume', why))


class Window(QObject):
    def __init__(self, busy=()):
        super().__init__()
        self.searcher = Searcher()
        self._busy = list(busy)
        self.building = False
        self.index_rebuild_bar = IndexRebuildBar()
        self._editions_index = Editions()
        self.available = []
        self.btn_search = QPushButton()
        self.btn_comp_run = QPushButton()

    def _index_readers_busy(self):
        return self._busy.pop(0) if self._busy else []

    def _index_build_running(self):
        return self.building

    def _set_search_available(self, on):
        self.available.append(on)

    def _show_index_format(self):
        pass


def sync_thread(server):
    class Sync(idl.IndexDownloadThread):
        def __init__(self, offer, index_dir, sequence=0, get=None, libraries_csv=None):
            super().__init__(offer, index_dir, sequence, get=server.get, libraries_csv=libraries_csv)

        def start(self):
            self.run()
    return Sync


@pytest.fixture
def target(tmp_path, package, monkeypatch):
    t = tmp_path / 'Index'
    shutil.copytree(os.path.join(package['index_dir'], 'tantivy_db'), t / 'tantivy_db')
    (t / 'tantivy_db' / 'live-marker').write_text('the index you had')
    (t / 'browse_map.pkl').write_bytes(b'old map')
    monkeypatch.setattr(Config, 'INDEX_DIR', str(t))
    monkeypatch.setattr(Config, 'BROWSE_MAP', str(t / 'browse_map.pkl'))
    monkeypatch.setattr(Config, 'LIBRARIES_CSV', package['libs'])
    return t


def offer_of(entry, sequence=4):
    return data_manifest.parse_offer('main-index', entry, sequence=sequence)


def test_downloaded_checked_and_swapped_in_once_no_search_reads_the_index(package, target):
    win = Window(busy=[['search']])
    retries, said = [], []
    with patch.object(idl.QTimer, 'singleShot', side_effect=lambda ms, fn: retries.append(fn)):
        dl = idl.start_index_download(win, offer_of(package['entry']), thread_factory=sync_thread(Server(package['files'])),
                                      ask=lambda kind, text: said.append((kind, text)))
        assert dl is not None and len(retries) == 1       # a search was running: it waits
        assert win.searcher.calls == []
        retries.pop()()
    assert win.searcher.calls == ['close', 'reload', 'browse_map']
    assert not (target / 'tantivy_db' / 'live-marker').exists()
    assert (target / 'tantivy_db' / ip.SOURCE_FILE).exists()
    assert not (target / 'downloads' / 'main-index-1.0').exists()       # parts gone once installed
    assert win._editions_index.calls == [('suspend', 'index download'), ('resume', 'index download')]
    assert said == [('info', 'The search index is installed.')] and win.available == [True]
    assert not dl.is_active()


def test_a_download_that_fails_its_check_leaves_the_index_the_user_had(package, target):
    win = Window()
    entry = dict(package['entry'], provenance_sha256='0' * 64)
    said = []
    idl.start_index_download(win, offer_of(entry), thread_factory=sync_thread(Server(package['files'])),
                             ask=lambda kind, text: said.append((kind, text)))
    assert (target / 'tantivy_db' / 'live-marker').exists()
    assert not (target / 'tantivy_db.download').exists() and not (target / 'tantivy_db.new').exists()
    assert said and said[0][0] == 'error' and 'build record' in said[0][1]
    assert win._editions_index.calls[-1] == ('resume', 'index download')


def test_it_does_not_start_beside_a_local_build(package, target):
    win = Window()
    win.building = True
    said = []
    assert idl.start_index_download(win, offer_of(package['entry']), thread_factory=sync_thread(Server({})),
                                    ask=lambda kind, text: said.append(text)) is None
    assert 'being built' in said[0] and win._editions_index.calls == []


def test_cancel_keeps_the_parts_and_drops_the_unpacked_index(package, target):
    win = Window()
    server = Server(package['files'])

    class CancelAfterParts(sync_thread(server)):
        def work(self):
            self.request_cancel()
            return super().work()
    said = []
    dl = idl.start_index_download(win, offer_of(package['entry']), thread_factory=CancelAfterParts,
                                  ask=lambda kind, text: said.append(text))
    assert not dl.is_active() and said == []                       # nothing to say after a cancel
    assert (target / 'tantivy_db' / 'live-marker').exists() and not (target / 'tantivy_db.download').exists()


@pytest.fixture
def first_run(tmp_path, monkeypatch):
    """Every recommended database on disk (in a temporary program folder); the first-run box
    shows without a modal loop and reads no list."""
    from desktop import data_manager as dmg
    from desktop import first_run_data as fr
    from shared import data_catalog as dc
    bundle = tmp_path / 'program'
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(tmp_path / 'data'))
    for s in dc.recommended_specs(kind=dc.SQLITE):
        (bundle / s.subdir).mkdir(parents=True, exist_ok=True)
        (bundle / s.subdir / s.name).write_bytes(b'SQLite format 3\x00')
    shown = []
    monkeypatch.setattr(fr.FirstRunDialog, 'exec', lambda self: shown.append(self) or 0)
    monkeypatch.setattr(dmg.ListThread, 'start', lambda self: None)
    return shown


def test_with_no_index_search_is_off_and_the_first_run_box_asks(tmp_path, monkeypatch, first_run):
    """The startup's index question is now the first-run box (desktop/first_run_data.py): the
    index with any missing research database, or the local build."""
    monkeypatch.setattr(Config, 'INDEX_DIR', str(tmp_path / 'none'))
    win = Window()
    assert idl.offer_index_setup(win) == 'later'
    assert len(first_run) == 1 and first_run[0].index_absent and not win.btn_search.isEnabled()
    assert 'no search index' in win.btn_search.toolTip()
    assert 'no search index' in win.index_rebuild_bar.lbl_msg.text()


def test_with_an_index_nothing_is_offered(package, target, first_run):
    win = Window()
    assert idl.offer_index_setup(win) is None and first_run == []
    assert win.btn_search.toolTip() == ''


def test_the_data_manager_starts_the_index_download_from_its_row(package, target, monkeypatch):
    import desktop.data_manager as dmg
    from shared import data_catalog as dc
    started = []
    monkeypatch.setattr(idl, 'start_index_download', lambda win, offer, **kw: started.append(offer.version))
    win = Window()
    dlg = dmg.DataManagerDialog(win, data_dir=str(target / 'data'))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg._on_listed(dmg.ListResult(data_manifest.VERIFIED, {'main-index': offer_of(package['entry'])}, sequence=4))
    assert dc.DOWNLOAD in dlg.rows['main-index'].actions
    dlg.act('main-index', dc.DOWNLOAD)
    assert started == ['1.0']


def test_an_index_entry_without_its_checks_is_refused(package):
    for missing in ('files_sha256', 'provenance', 'provenance_sha256', 'unpacked_bytes'):
        entry = {k: v for k, v in package['entry'].items() if k != missing}
        with pytest.raises(ValueError):
            data_manifest.parse_offer('main-index', entry)


def test_a_local_build_does_not_take_a_download_waiting_to_swap(package, target, monkeypatch):
    """A downloaded index promoted to tantivy_db.new waits for a search to end: a local build
    started meanwhile would discard it and put its own unfinished one there for the waiting swap
    to install. The build is refused, with the reason, until the swap has ended."""
    from unittest.mock import MagicMock

    import genizah_app
    win = Window(busy=[['search'], ['search']])
    win.meta_mgr = None
    retries, boxes, started = [], [], []
    monkeypatch.setattr(genizah_app, 'IndexerThread', lambda *a, **k: started.append(1) or MagicMock())
    monkeypatch.setattr(idl.QMessageBox, 'information', lambda *a: boxes.append(a[2]))
    with patch.object(idl.QTimer, 'singleShot', side_effect=lambda ms, fn: retries.append(fn)):
        dl = idl.start_index_download(win, offer_of(package['entry']),
                                      thread_factory=sync_thread(Server(package['files'])),
                                      ask=lambda kind, text: None)
        staged = target / 'tantivy_db.new'
        before = sorted(os.listdir(staged))
        genizah_app.GenizahGUI._start_index_build(win, 'beside')
        assert started == [] and getattr(win, '_index_build', None) is None
        assert sorted(os.listdir(staged)) == before
        assert boxes and 'being downloaded' in boxes[0]
        win._busy = []
        retries.pop()()
    assert not dl.is_active() and idl.build_may_start(win)


def test_closing_with_a_rebuild_due_abandons_the_waiting_download_first(package, target):
    win = Window(busy=[['search']] * 5)
    with patch.object(idl.QTimer, 'singleShot', side_effect=lambda ms, fn: None):
        dl = idl.start_index_download(win, offer_of(package['entry']),
                                      thread_factory=sync_thread(Server(package['files'])),
                                      ask=lambda kind, text: None)
    assert dl.is_active()
    assert idl.build_may_start(win, at_exit=True)          # the exit build goes ahead
    assert not dl.is_active() and (target / 'tantivy_db' / 'live-marker').exists()


def test_the_index_row_offers_to_cancel_a_running_download(package, target, monkeypatch):
    import desktop.data_manager as dmg
    from shared import data_catalog as dc

    class Running:
        cancelled = False

        def is_active(self):
            return True

        def cancel(self):
            Running.cancelled = True
    win = Window()
    win._index_download = Running()
    dlg = dmg.DataManagerDialog(win, data_dir=str(target / 'data'))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.refresh()
    row = dlg.rows['main-index']
    assert row.status == dc.DOWNLOADING and row.actions == (dmg.CANCEL_DOWNLOAD,)
    button = next(b for b in dlg.findChildren(QPushButton) if b.objectName() == 'main-index:cancel')
    assert button.isEnabled() and button.text() == 'Cancel download'
    button.click()
    assert Running.cancelled


def test_update_all_sends_the_databases_to_the_run_and_the_index_to_its_download(package, target, monkeypatch):
    import desktop.data_manager as dmg
    from shared import data_catalog as dc
    from tests.data_release_fakes import sqlite_entry
    runs, downloads = [], []
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_run', lambda self, updates: runs.append(updates))
    monkeypatch.setattr(idl, 'start_index_download', lambda win, offer, **kw: downloads.append(offer.name))
    win = Window()
    dlg = dmg.DataManagerDialog(win, data_dir=str(target / 'data'))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['pgp.db'] = dc.DiskState(status=dc.INSTALLED, source=dc.BUNDLED, version='1.0.0')
    dlg.disk['main-index'] = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version='0.9')
    offers = {'main-index': offer_of(package['entry']),
              'pgp.db': data_manifest.parse_offer('pgp.db', sqlite_entry(b'p' * 9, 'pgp.db', '2.0.0'))}
    dlg._on_listed(dmg.ListResult(data_manifest.VERIFIED, offers, sequence=4))
    assert dc.UPDATE in dlg.rows['main-index'].actions and dc.UPDATE in dlg.rows['pgp.db'].actions
    dlg.update_all()
    assert [[u['name'] for u in r] for r in runs] == [['pgp.db']]
    assert downloads == ['main-index']


def _parked(package, target, win, retries):
    finished = []
    with patch.object(idl.QTimer, 'singleShot', side_effect=lambda ms, fn: retries.append(fn)):
        dl = idl.start_index_download(win, offer_of(package['entry']),
                                      thread_factory=sync_thread(Server(package['files'])),
                                      ask=lambda kind, text: None)
    dl.finished.connect(lambda installed, detail: finished.append(installed))
    return dl, finished


def _assert_cancelled_cleanly(dl, finished, win, target, retries):
    for fn in list(retries):                     # the waits that were pending run now: they do nothing
        fn()
    assert win.searcher.calls == []               # nothing swapped
    assert (target / 'tantivy_db' / 'live-marker').exists()
    assert not (target / 'tantivy_db.new').exists() and not (target / 'tantivy_db.download').exists()
    assert not dl.is_active() and idl.build_may_start(win)
    assert finished == [False]
    assert win._editions_index.calls[-1] == ('resume', 'index download')
    assert list((target / 'downloads' / 'main-index-1.0').glob('part*.ok'))      # parts kept for later


def test_cancel_while_waiting_for_a_search_installs_nothing(package, target):
    win = Window(busy=[['search']])
    retries = []
    dl, finished = _parked(package, target, win, retries)
    assert dl.is_active() and (target / 'tantivy_db.new').exists() and len(retries) == 1
    dl.cancel()
    win._busy = []
    _assert_cancelled_cleanly(dl, finished, win, target, retries)


def test_cancel_while_waiting_for_a_local_build_installs_nothing(package, target):
    win = Window()
    win.building = True
    retries = []
    # the build started after the download did: the download waits in _install
    with patch.object(win, '_index_build_running', side_effect=[False, True, True, True, True]):
        dl, finished = _parked(package, target, win, retries)
        assert dl.is_active() and (target / 'tantivy_db.download').exists() and len(retries) == 1
        dl.cancel()
    win.building = False
    _assert_cancelled_cleanly(dl, finished, win, target, retries)


def test_the_cancel_button_reaches_a_download_waiting_to_install(package, target):
    import desktop.data_manager as dmg
    from shared import data_catalog as dc
    win = Window(busy=[['search']])
    retries = []
    dl, finished = _parked(package, target, win, retries)
    dlg = dmg.DataManagerDialog(win, data_dir=str(target / 'data'))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.refresh()
    next(b for b in dlg.findChildren(QPushButton) if b.objectName() == 'main-index:cancel').click()
    win._busy = []
    _assert_cancelled_cleanly(dl, finished, win, target, retries)


# ── Not enough disk space: the message can move the data (data location, board 9) ──
# A download refused for room in the index folder ends as before; then, when the data (and that
# folder with it) can be moved, the message is data_move_ask.space_warning's, with "Move the data
# to another drive...". Otherwise, and for any other failure, the message is as it was.

from desktop import data_move_ask  # noqa: E402


def _no_room(monkeypatch):
    monkeypatch.setattr(idl.shutil, 'disk_usage', lambda p: type('U', (), {'free': 10})())


def _offer_seams(monkeypatch, offer=True):
    seen = {'offered': [], 'warned': [], 'restarts': []}
    monkeypatch.setattr(data_move_ask, 'can_offer', lambda folder: seen['offered'].append(folder) or offer)
    monkeypatch.setattr(data_move_ask, 'space_warning',
                        lambda parent, title, text, **kw: seen['warned'].append((parent, title, text, kw))
                        or 'cancelled')
    monkeypatch.setattr(data_move_ask, 'restart_program',
                        lambda dialog, window: seen['restarts'].append((dialog, window)) or True)
    return seen


def test_a_download_without_room_offers_to_move_the_data(package, target, monkeypatch):
    _no_room(monkeypatch)
    seen = _offer_seams(monkeypatch)
    win = Window()
    dl = idl.IndexDownload(win, offer_of(package['entry']), thread_factory=sync_thread(Server(package['files'])))
    dl.finished.connect(lambda ok, detail: seen['warned'].append(('ended', ok)))
    with patch.object(idl.QMessageBox, 'critical') as critical:
        assert dl.start()
    assert critical.call_count == 0 and not dl.is_active()
    assert seen['offered'] == [str(target)]
    assert seen['warned'][0] == ('ended', False), "the message comes once the download has ended"
    parent, title, text, kw = seen['warned'][1]
    assert parent is None and title == "Search index"
    assert "could not be downloaded" in text and "Not enough disk space" in text
    assert kw['folder'] == str(target)
    assert kw['restart']() is True and seen['restarts'] == [(None, win)]
    assert (target / 'tantivy_db' / 'live-marker').exists()


def test_without_a_move_to_offer_the_message_is_as_it_was(package, target, monkeypatch):
    _no_room(monkeypatch)
    seen = _offer_seams(monkeypatch, offer=False)
    dl = idl.IndexDownload(Window(), offer_of(package['entry']), thread_factory=sync_thread(Server(package['files'])))
    with patch.object(idl.QMessageBox, 'critical') as critical:
        dl.start()
    assert seen['warned'] == [] and critical.call_count == 1
    assert "Not enough disk space" in critical.call_args[0][2]


def test_another_failure_offers_no_move(package, target, monkeypatch):
    seen = _offer_seams(monkeypatch)
    entry = dict(package['entry'], provenance_sha256='0' * 64)
    dl = idl.IndexDownload(Window(), offer_of(entry), thread_factory=sync_thread(Server(package['files'])))
    with patch.object(idl.QMessageBox, 'critical') as critical:
        dl.start()
    assert seen['offered'] == [] and seen['warned'] == [] and critical.call_count == 1
