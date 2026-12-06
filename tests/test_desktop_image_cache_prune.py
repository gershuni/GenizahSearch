# -*- coding: utf-8 -*-
"""The desktop image cache's size cap (desktop/image_cache_prune.py, GS-179).

Plain Python on temporary folders, with modification times set by hand and fake timers and
threads. Pins:

- over the cap, the oldest files by modification time go first, down to 90% of it;
- a busy file (a claimed download), a recent one and one the system refuses to delete stay,
  and a refusal does not stop the pass;
- the pre-``_v2`` orphans go whatever the cap; a writer's temporary file goes only when stale
  and not being downloaded; names of any other form are never touched;
- Clear removes every cache file that is not busy;
- the pruner runs one pass at a time, starts one after a tenth of the cap is written, and
  retries once, RETRY_SECONDS later, a pass held back by busy files;
- the cap comes from the app setting ``image_cache_max_mb`` (default 1024 MB).
"""
from __future__ import annotations

import os

import pytest

from desktop import image_cache_prune as icp

NOW = 1_800_000_000.0
MB = 1024 * 1024


def _file(folder, name, size, age):
    path = os.path.join(folder, name)
    with open(path, 'wb') as fh:
        fh.write(b'\0' * size)
    os.utime(path, (NOW - age, NOW - age))
    return path


def _names(folder):
    return sorted(os.listdir(folder))


def test_defaults():
    assert icp.DEFAULT_MAX_MB == 1024
    assert icp.TARGET_FRACTION == 0.9
    assert icp.RETRY_SECONDS == 130


def test_oldest_go_first_down_to_ninety_percent(tmp_path):
    folder = str(tmp_path)
    for n in range(10):                       # FL0 oldest ... FL9 newest, 100 bytes each
        _file(folder, f'FL{n}_v2.jpg', 100, age=10_000 - n * 100)
    result = icp.prune(folder, 500, now=NOW)  # target 450: keep the 4 newest
    assert _names(folder) == [f'FL{n}_v2.jpg' for n in (6, 7, 8, 9)]
    assert result.removed_files == 6 and result.removed_bytes == 600
    assert result.kept_bytes == 400 and not result.short


def test_under_the_cap_nothing_goes(tmp_path):
    folder = str(tmp_path)
    for n in range(3):
        _file(folder, f'ext_{n:016x}.jpg', 100, age=10_000)
    assert icp.prune(folder, 1000, now=NOW).removed_files == 0
    assert icp.prune(folder, 0, now=NOW).removed_files == 0          # 0: no cap
    assert len(_names(folder)) == 3


def test_busy_and_recent_files_stay(tmp_path):
    folder = str(tmp_path)
    busy = _file(folder, 'FL1_v2.jpg', 100, age=10_000)
    _file(folder, 'FL2_w400.jpg', 100, age=9_000)
    _file(folder, 'FL3_v2.jpg', 100, age=icp.RECENT_SECONDS - 10)
    result = icp.prune(folder, 150, now=NOW, is_busy=lambda p: p == busy)
    assert _names(folder) == ['FL1_v2.jpg', 'FL3_v2.jpg']
    assert result.held_back == 2 and result.short


def test_a_file_the_system_refuses_is_skipped_and_the_pass_goes_on(tmp_path, monkeypatch):
    folder = str(tmp_path)
    locked = _file(folder, 'FL1_v2.jpg', 100, age=10_000)
    _file(folder, 'FL2_v2.jpg', 100, age=9_000)
    _file(folder, 'FL3_v2.jpg', 100, age=8_000)
    real_remove = os.remove

    def remove(path):
        if path == locked:
            raise PermissionError(32, 'in use by another process')
        real_remove(path)
    monkeypatch.setattr(icp.os, 'remove', remove)
    result = icp.prune(folder, 150, now=NOW)       # target 135: past the locked one, two go
    assert _names(folder) == ['FL1_v2.jpg']
    assert result.held_back == 1 and result.removed_files == 2


def test_orphans_go_whatever_the_cap(tmp_path):
    folder = str(tmp_path)
    _file(folder, 'FL123.jpg', 100, age=5)
    _file(folder, 'FL123_v2.jpg', 100, age=5)
    result = icp.prune(folder, 0, now=NOW)
    assert _names(folder) == ['FL123_v2.jpg']
    assert result.removed_files == 1


def test_temporary_files_go_only_when_stale_and_not_being_downloaded(tmp_path):
    folder = str(tmp_path)
    _file(folder, 'FL1_v2.jpg.4242.140001.tmp', 50, age=icp.STALE_TMP_SECONDS + 10)
    _file(folder, 'FL2_v2.jpg.4242.140002.tmp', 50, age=10)              # a live writer
    _file(folder, 'FL3_v2.jpg.4242.140003.tmp', 50, age=icp.STALE_TMP_SECONDS + 10)
    busy = os.path.join(folder, 'FL3_v2.jpg')                             # its download is claimed
    icp.prune(folder, 0, now=NOW, is_busy=lambda p: p == busy)
    assert _names(folder) == ['FL2_v2.jpg.4242.140002.tmp', 'FL3_v2.jpg.4242.140003.tmp']


def test_other_names_are_never_touched(tmp_path):
    folder = str(tmp_path)
    keep = ['notes.txt', 'FL12.png', 'FL1_v3.jpg', 'ext_short.jpg', 'photo.jpg',
            'FL1_v2.jpg.tmp', 'FL1_v2.jpg.x.y.tmp']
    for name in keep:
        _file(folder, name, 1000, age=1_000_000)
    os.mkdir(os.path.join(folder, 'FL9_v2.jpg'))                         # a folder by that name
    icp.prune(folder, 1, now=NOW)
    icp.clear(folder, now=NOW)
    assert _names(folder) == sorted(keep + ['FL9_v2.jpg'])


def test_a_missing_folder_is_an_empty_pass(tmp_path):
    result = icp.prune(str(tmp_path / 'absent'), 100, now=NOW)
    assert result.removed_files == 0 and result.kept_bytes == 0


def test_clear_removes_every_cache_file_that_is_not_busy(tmp_path):
    folder = str(tmp_path)
    busy = _file(folder, 'FL1_v2.jpg', 100, age=1)
    _file(folder, 'FL2_v2.jpg', 100, age=1)
    _file(folder, 'ext_00000000000000ff.jpg', 100, age=1)
    _file(folder, 'FL7.jpg', 100, age=1)
    result = icp.clear(folder, now=NOW, is_busy=lambda p: p == busy)
    assert _names(folder) == ['FL1_v2.jpg']
    assert result.removed_files == 3 and result.removed_bytes == 300
    assert result.kept_bytes == 100 and result.held_back == 1


# --- the background pruner -------------------------------------------------------------

class _Fakes:
    def __init__(self):
        self.threads = []
        self.timers = []

    def thread(self, fn):
        self.threads.append(fn)

    def timer(self, delay, fn):
        self.timers.append((delay, fn))

    def run_threads(self):
        while self.threads:
            self.threads.pop(0)()


def _pruner(tmp_path, fakes, cap, busy=lambda p: False):
    return icp.CachePruner(lambda: str(tmp_path), lambda: cap, busy,
                           start_thread=fakes.thread, start_timer=fakes.timer)


def test_one_pass_at_a_time(tmp_path):
    fakes = _Fakes()
    pruner = _pruner(tmp_path, fakes, cap=1000)
    assert pruner.start_pass() is True
    assert pruner.start_pass() is False           # the first has not run yet
    fakes.run_threads()
    assert pruner.start_pass() is True


def test_a_tenth_of_the_cap_written_starts_a_pass(tmp_path):
    fakes = _Fakes()
    pruner = _pruner(tmp_path, fakes, cap=1000)
    pruner.note_written(60)
    assert fakes.threads == []
    pruner.note_written(50)
    assert len(fakes.threads) == 1


def test_no_cap_no_write_trigger(tmp_path):
    fakes = _Fakes()
    pruner = _pruner(tmp_path, fakes, cap=0)
    pruner.note_written(10 * MB)
    assert fakes.threads == []


def test_the_session_pass_is_scheduled_once(tmp_path):
    fakes = _Fakes()
    pruner = _pruner(tmp_path, fakes, cap=1000)
    pruner.schedule_session_pass()
    pruner.schedule_session_pass()
    assert [d for d, _fn in fakes.timers] == [icp.SESSION_DELAY_SECONDS]


def test_a_pass_held_back_by_busy_files_is_retried_once(tmp_path):
    folder = str(tmp_path)
    busy = _file(folder, 'FL1_v2.jpg', 100, age=10_000)
    os.utime(busy)                                            # now: also recent
    _file(folder, 'FL2_v2.jpg', 100, age=10)
    fakes = _Fakes()
    pruner = _pruner(tmp_path, fakes, cap=100, busy=lambda p: p == busy)
    pruner.start_pass(retry=True)
    fakes.run_threads()
    assert pruner.last_result.short
    assert [d for d, _fn in fakes.timers] == [icp.RETRY_SECONDS]
    _delay, retry = fakes.timers.pop()
    retry()
    fakes.run_threads()
    assert fakes.timers == []                                 # retried once, not again


@pytest.mark.parametrize('stored,expected', [
    (None, 1024 * MB), (2048, 2048 * MB), (0, 0), ('junk', 1024 * MB), (-5, 0),
])
def test_the_cap_comes_from_the_app_setting(monkeypatch, stored, expected):
    import genizah_core
    config = {} if stored is None else {icp.MAX_MB_KEY: stored}
    monkeypatch.setattr(genizah_core, 'load_app_config', lambda: config)
    assert icp.configured_max_bytes() == expected
