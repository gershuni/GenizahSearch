# -*- coding: utf-8 -*-
"""The desktop image loader's side of the cache cap and of the per-host breakers.

- GS-111 on the desktop: a library host's failures open that host's breaker, never NLI's, and
  while it is open its images fail without a request;
- GS-179: a file served from disk is touched (eviction is by modification time); a written
  file is counted towards the next pass; the session's pass is scheduled once; a claimed
  download is busy for the pruner; Clear removes what is not busy and the decoded images in
  memory; the Settings row clears on a worker thread and reports what it removed.

The loader's run() is called on the test's thread with the network replaced; the cache folder
is a temporary one; the pruner's timers and threads are fakes.
"""
from __future__ import annotations

import os
import time

import pytest
import requests
from PyQt6.QtCore import QBuffer, QByteArray, QIODevice
from PyQt6.QtGui import QColor, QImage

import shared.nli_circuit_breaker as br
from desktop import image_cache_prune as icp
from desktop import image_loader
from desktop.image_loader import ImageLoaderThread, cache_path_for
from shared import host_circuit_breaker as hcb

pytestmark = pytest.mark.gui

CUDL = "https://images.lib.cam.ac.uk/iiif/MS-TS-00013-J-00019-00011-000-00002.jp2/full/2000,/0/default.jpg"


def _jpeg(width=1200):
    img = QImage(width, width, QImage.Format.Format_RGB32)
    img.fill(QColor(120, 90, 60))
    data = QByteArray()
    buf = QBuffer(data)
    buf.open(QIODevice.OpenModeFlag.WriteOnly)
    img.save(buf, "JPEG", 85)
    return bytes(data)


class _Resp:
    def __init__(self, content=b'', status=200):
        self.status_code = status
        self.content = content
        self.headers = {'Content-Type': 'image/jpeg'}

    def close(self):
        pass


@pytest.fixture(scope="module")
def qapp():
    """One QApplication (a process singleton) for the Settings row's signal."""
    from PyQt6.QtWidgets import QApplication
    return QApplication.instance() or QApplication([])


class _Fakes:
    def __init__(self):
        self.threads = []
        self.timers = []

    def thread(self, fn):
        self.threads.append(fn)

    def timer(self, delay, fn):
        self.timers.append((delay, fn))


@pytest.fixture(autouse=True)
def cache_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(image_loader.Config, "IMAGE_CACHE_DIR", str(tmp_path))
    image_loader.clear_memory()
    yield tmp_path
    image_loader.clear_memory()


@pytest.fixture
def pruner(monkeypatch, tmp_path):
    fakes = _Fakes()
    fresh = icp.CachePruner(lambda: str(tmp_path), lambda: 1000 * 1024 * 1024,
                            image_loader._is_busy, start_thread=fakes.thread,
                            start_timer=fakes.timer)
    monkeypatch.setattr(image_loader, 'PRUNER', fresh)
    fresh.fakes = fakes
    return fresh


def _loader(url):
    loader = ImageLoaderThread.__new__(ImageLoaderThread)
    loader.url = url
    loader._cancelled = False
    return loader


# --- GS-111: the library host's own breaker -----------------------------------------------

def test_library_failures_open_the_library_breaker_and_not_nli(monkeypatch):
    calls = []

    def fake_get(url, **kwargs):
        calls.append(url)
        raise requests.exceptions.ConnectTimeout('down')
    monkeypatch.setattr(image_loader, 'nli_image_get', fake_get)
    loader = _loader(CUDL)
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        assert loader._download_bytes(CUDL, {}) is None
    assert hcb.breaker_for(CUDL).is_open()
    assert not br.is_open()
    assert loader._download_bytes(CUDL, {}) is None
    assert len(calls) == hcb.HOST_CIRCUIT_THRESHOLD           # the last one made no request


def test_an_open_nli_breaker_does_not_stop_a_library_image(monkeypatch):
    for _ in range(br.NLI_CIRCUIT_THRESHOLD):
        br.record_failure('timeout', 't')
    monkeypatch.setattr(image_loader, 'nli_image_get', lambda url, **kw: _Resp(b'IMG'))
    assert _loader(CUDL)._download_bytes(CUDL, {}) == b'IMG'


# --- GS-179: the loader's side of the cap -------------------------------------------------

def test_a_file_served_from_disk_is_touched(cache_dir, pruner):
    path = cache_path_for(CUDL)
    with open(path, 'wb') as fh:
        fh.write(_jpeg())
    old = time.time() - 10_000
    os.utime(path, (old, old))
    got = []
    loader = ImageLoaderThread(CUDL)
    loader.image_loaded.connect(got.append)
    loader.run()
    assert got and not got[0].isNull()
    assert os.path.getmtime(path) > old + 9_000


def test_a_written_file_is_counted_towards_the_next_pass(monkeypatch, cache_dir, pruner):
    seen = []
    monkeypatch.setattr(pruner, 'note_written', seen.append)
    monkeypatch.setattr(image_loader, 'nli_image_get', lambda url, **kw: _Resp(_jpeg()))
    loader = ImageLoaderThread(CUDL)
    loader.run()
    path = cache_path_for(CUDL)
    assert os.path.exists(path)
    assert seen == [os.path.getsize(path)]


def test_the_session_pass_is_scheduled_once_by_the_first_loader(pruner):
    ImageLoaderThread(CUDL)
    ImageLoaderThread(CUDL)
    assert [d for d, _fn in pruner.fakes.timers] == [icp.SESSION_DELAY_SECONDS]


def test_a_claimed_download_is_busy():
    path = cache_path_for(CUDL)
    owner, event = image_loader._claim_download(path)
    try:
        assert owner and image_loader._is_busy(path)
    finally:
        image_loader._release_download(path, event)
    assert not image_loader._is_busy(path)


def test_a_pass_never_removes_a_claimed_file(cache_dir):
    path = cache_path_for(CUDL)
    with open(path, 'wb') as fh:
        fh.write(b'x' * 1000)
    old = time.time() - 10_000
    os.utime(path, (old, old))
    owner, event = image_loader._claim_download(path)
    try:
        icp.prune(str(cache_dir), 10, is_busy=image_loader._is_busy)
        assert os.path.exists(path)
    finally:
        image_loader._release_download(path, event)
    icp.prune(str(cache_dir), 10, is_busy=image_loader._is_busy)
    assert not os.path.exists(path)


def test_clear_removes_files_not_busy_and_the_images_in_memory(cache_dir):
    kept = cache_path_for(CUDL)
    gone = os.path.join(str(cache_dir), 'FL77_v2.jpg')
    for path in (kept, gone):
        with open(path, 'wb') as fh:
            fh.write(_jpeg())
    image_loader._remember(gone, QImage(gone))
    owner, event = image_loader._claim_download(kept)
    try:
        result = image_loader.clear_image_cache()
    finally:
        image_loader._release_download(kept, event)
    assert os.path.exists(kept) and not os.path.exists(gone)
    assert result.removed_files == 1 and result.held_back == 1
    assert image_loader._memory == {}


# --- the Settings row -----------------------------------------------------------------------

def test_the_settings_row_clears_on_a_worker_and_reports(qapp):
    from PyQt6.QtWidgets import QWidget

    from desktop.image_cache_settings import image_cache_row
    import threading
    host = QWidget()
    ran_on = []

    def fake_clear():
        ran_on.append(threading.current_thread())
        return icp.PassResult(removed_files=3, removed_bytes=5 * 1024 * 1024, held_back=1)

    row = image_cache_row(host, clear=fake_clear)
    row.button.click()
    assert not row.button.isEnabled()
    deadline = time.monotonic() + 5
    while row.button.isEnabled() is False and time.monotonic() < deadline:
        qapp.processEvents()
        time.sleep(0.01)
    assert row.button.isEnabled()
    assert ran_on and ran_on[0] is not threading.main_thread()
    assert '5.0 MB' in row.status.text()


# --- a streamed body is part of the fetch: its failures count, its success only once read ---

class _StreamResp:
    """A 200 whose body is read only when ``content`` is asked for (stream=True)."""

    def __init__(self, body=None, error=None, on_read=None):
        self.status_code = 200
        self.headers = {'Content-Type': 'image/jpeg'}
        self._body = body
        self._error = error
        self._on_read = on_read

    @property
    def content(self):
        if self._on_read:
            self._on_read()
        if self._error is not None:
            raise self._error
        return self._body

    def close(self):
        pass


@pytest.mark.parametrize('error', [
    requests.exceptions.ChunkedEncodingError('cut off'),
    requests.exceptions.ConnectionError('read timed out'),
    requests.exceptions.ReadTimeout('stalled'),
])
def test_a_library_body_that_fails_while_read_opens_its_breaker(monkeypatch, error):
    monkeypatch.setattr(image_loader, 'nli_image_get', lambda url, **kw: _StreamResp(error=error))
    loader = _loader(CUDL)
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        assert loader._download_bytes(CUDL, {}) is None
    assert hcb.breaker_for(CUDL).is_open()
    assert not br.is_open()


def test_a_library_success_is_counted_only_after_the_body_is_read(monkeypatch):
    breaker = hcb.breaker_for(CUDL)
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD - 1):
        breaker.record_failure('timeout', 't')
    at_read = []
    resp = _StreamResp(body=b'IMG', on_read=lambda: at_read.append(
        breaker.snapshot()['consecutive_failures']))
    monkeypatch.setattr(image_loader, 'nli_image_get', lambda url, **kw: resp)
    assert _loader(CUDL)._download_bytes(CUDL, {}) == b'IMG'
    assert at_read and at_read[0] == hcb.HOST_CIRCUIT_THRESHOLD - 1   # not yet reset when read
    assert breaker.snapshot()['consecutive_failures'] == 0


# --- a file removed under a reader is a miss, never a crash ----------------------------------

def _vanishing(monkeypatch, path):
    """os.path.getsize raises FileNotFoundError once for ``path`` (removed after exists())."""
    real = os.path.getsize
    fired = []

    def getsize(p):
        if p == path and not fired:
            fired.append(p)
            raise FileNotFoundError(2, 'removed', p)
        return real(p)
    monkeypatch.setattr(image_loader.os.path, 'getsize', getsize)
    return fired


def _signals(url):
    loaded, failed = [], []
    loader = ImageLoaderThread(url)
    loader.image_loaded.connect(loaded.append)
    loader.load_failed.connect(lambda: failed.append(1))
    loader.run()
    return loaded, failed


def test_a_file_removed_between_check_and_read_is_downloaded_again(monkeypatch, cache_dir, pruner):
    path = cache_path_for(CUDL)
    with open(path, 'wb') as fh:
        fh.write(_jpeg())
    fired = _vanishing(monkeypatch, path)
    monkeypatch.setattr(image_loader, 'nli_image_get', lambda url, **kw: _Resp(_jpeg()))
    loaded, failed = _signals(CUDL)
    assert fired
    assert len(loaded) == 1 and failed == []


def test_a_file_removed_and_a_failing_host_emit_load_failed_once(monkeypatch, cache_dir, pruner):
    path = cache_path_for(CUDL)
    with open(path, 'wb') as fh:
        fh.write(_jpeg())
    _vanishing(monkeypatch, path)
    monkeypatch.setattr(image_loader, 'nli_image_get', lambda url, **kw: _Resp(b'', status=404))
    loaded, failed = _signals(CUDL)
    assert loaded == [] and failed == [1]


def test_an_unexpected_error_still_ends_with_one_signal(monkeypatch, cache_dir, pruner):
    def boom(self, local_path, own=True, copies=True):
        raise RuntimeError('unexpected')
    monkeypatch.setattr(ImageLoaderThread, '_download', boom)
    loaded, failed = _signals(CUDL)
    assert loaded == [] and failed == [1]


def test_is_on_disk_answers_false_for_a_file_removed_under_it(monkeypatch, cache_dir):
    path = cache_path_for(CUDL)
    with open(path, 'wb') as fh:
        fh.write(_jpeg())
    _vanishing(monkeypatch, path)
    assert image_loader.is_on_disk(CUDL) is False
