"""The desktop image cache's size cap (GS-179): eviction, orphans, and the Clear action.

``desktop/image_loader.py`` keeps one JPEG per page image under ``Config.IMAGE_CACHE_DIR``
(``FL<id>_v2.jpg``, ``FL<id>_w<width>.jpg``, ``ext_<hash16>.jpg``), and Browse's neighbour
prefetch fills it ahead of the reader. Nothing removed them: the folder grew without bound,
and the ``_v2`` rename left the older 600-px ``FL<id>.jpg`` files behind for good.

``prune(cache_dir, max_bytes, is_busy=...)`` is one pass over the folder:

- the orphans (``FL<id>.jpg``) are removed, whatever the cap;
- a temporary file of the atomic writer (``<cache file>.<pid>.<thread>.tmp``) is removed only
  when it is older than ``STALE_TMP_SECONDS`` and its cache file is not being downloaded;
- when the cache files pass ``max_bytes``, the oldest by modification time are removed until
  they are under ``TARGET_FRACTION`` of it. The loader touches a file when it serves it from
  disk, so the modification time is when the file was last written or used (NTFS keeps no
  access times by default on many Windows installs);
- never removed: a file whose download is claimed (``is_busy``: the loader's
  ``_claim_download``), a file used or written in the last ``RECENT_SECONDS`` (a page about to
  be shown was touched moments before), a file the system refuses to delete (open elsewhere on
  Windows) -- it is skipped and tried again on a later pass;
- only names of the forms above are ever touched, so a misconfigured folder loses nothing else.

A reader that still loses a race (a file removed between its check and its read) sees a null
image, which the loader treats as a miss and downloads again: a slower load, never an error.

``CachePruner`` runs passes off the UI thread, one at a time: once a session, a while after the
first image is loaded (``schedule_session_pass``), and whenever the bytes written since the
last pass reach a tenth of the cap (``note_written``), so neighbour prefetch cannot push the
cache far past it. A pass that could not get under its target because files were busy is tried
once more ``RETRY_SECONDS`` later, past the recent-file guard.

The cap is the app setting ``image_cache_max_mb`` (``DEFAULT_MAX_MB``, 1024; 0 means no cap).
``clear(cache_dir, is_busy=...)`` removes every cache file that is not busy, for the Clear
image cache button (desktop/image_cache_settings.py).

No Qt here: the module is plain Python, tested without PyQt6.
"""
from __future__ import annotations

import logging
import os
import re
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional

LOGGER = logging.getLogger("genizah." + __name__)

#: The app setting holding the cap in MB.
MAX_MB_KEY = 'image_cache_max_mb'
DEFAULT_MAX_MB = 1024
#: A pass over the cap removes down to this share of it.
TARGET_FRACTION = 0.9
#: A file written or used this recently is never evicted.
RECENT_SECONDS = 120
#: A writer's temporary file older than this is left over from a crash.
STALE_TMP_SECONDS = 3600
#: A pass held back by busy files is tried once more after this long.
RETRY_SECONDS = 130
#: The session's pass begins this long after the first image load.
SESSION_DELAY_SECONDS = 90
#: Bytes written since the last pass that start a new one: this share of the cap.
WRITE_TRIGGER_FRACTION = 0.1

_CACHE_STEM = r'(?:FL\d+_v2|FL\d+_w\d+|ext_[0-9a-f]{16})'
CACHE_FILE_RE = re.compile(rf'^{_CACHE_STEM}\.jpg$')
ORPHAN_RE = re.compile(r'^FL\d+\.jpg$')
TMP_RE = re.compile(rf'^(?P<base>(?:{_CACHE_STEM}|FL\d+)\.jpg)\.\d+\.\d+\.tmp$')


@dataclass
class PassResult:
    removed_files: int = 0
    removed_bytes: int = 0
    kept_bytes: int = 0          # cache files left
    held_back: int = 0           # busy, recent or refused by the system
    short: bool = False          # still over the target after the pass


def _never_busy(_path):
    return False


def _scan(cache_dir):
    try:
        with os.scandir(cache_dir) as it:
            for entry in it:
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                yield entry.name, entry.path, st.st_size, st.st_mtime
    except FileNotFoundError:
        return
    except OSError as e:
        LOGGER.warning("Image cache %s could not be read: %s", cache_dir, e)


def _remove(path, result, size) -> bool:
    try:
        os.remove(path)
    except FileNotFoundError:
        return True
    except OSError as e:          # open elsewhere (a Windows sharing violation), read-only, ...
        LOGGER.debug("Image cache: %s not removed (%s); tried again later", path, e)
        result.held_back += 1
        return False
    result.removed_files += 1
    result.removed_bytes += size
    return True


def _sweep_leftovers(files, result, is_busy, now, cache_dir):
    """Orphans, and stale temporary files whose cache file is not being downloaded."""
    for name, path, size, mtime in files:
        if ORPHAN_RE.match(name):
            if is_busy(path):
                result.held_back += 1
            else:
                _remove(path, result, size)
            continue
        tmp = TMP_RE.match(name)
        if tmp and now - mtime > STALE_TMP_SECONDS:
            if is_busy(os.path.join(cache_dir, tmp.group('base'))):
                result.held_back += 1
            else:
                _remove(path, result, size)


def prune(cache_dir, max_bytes, *, is_busy: Callable[[str], bool] = _never_busy,
          now: Optional[float] = None) -> PassResult:
    """One pass over ``cache_dir`` (see the module). ``max_bytes`` 0: no cap."""
    now = time.time() if now is None else now
    result = PassResult()
    files = list(_scan(cache_dir))
    _sweep_leftovers(files, result, is_busy, now, cache_dir)
    cache = sorted(((mtime, path, size) for name, path, size, mtime in files
                    if CACHE_FILE_RE.match(name)), key=lambda f: f[0])
    total = sum(size for _m, _p, size in cache)
    if max_bytes and total > max_bytes:
        target = int(max_bytes * TARGET_FRACTION)
        for mtime, path, size in cache:
            if total <= target:
                break
            if now - mtime < RECENT_SECONDS or is_busy(path):
                result.held_back += 1
                continue
            if _remove(path, result, size):
                total -= size
        result.short = total > target
    result.kept_bytes = total
    return result


def clear(cache_dir, *, is_busy: Callable[[str], bool] = _never_busy,
          now: Optional[float] = None) -> PassResult:
    """Remove every cache file (and orphan, and stale temporary file) that is not busy."""
    now = time.time() if now is None else now
    result = PassResult()
    files = list(_scan(cache_dir))
    _sweep_leftovers(files, result, is_busy, now, cache_dir)
    for name, path, size, _mtime in files:
        if not CACHE_FILE_RE.match(name):
            continue
        if is_busy(path):
            result.held_back += 1
            result.kept_bytes += size
        elif not _remove(path, result, size):
            result.kept_bytes += size
    return result


def configured_max_bytes() -> int:
    """The cap from the app settings, in bytes (0: no cap)."""
    try:
        from genizah_core import load_app_config
        value = load_app_config().get(MAX_MB_KEY, DEFAULT_MAX_MB)
        mb = max(0, int(value))
    except Exception:
        mb = DEFAULT_MAX_MB
    return mb * 1024 * 1024


class CachePruner:
    """Runs passes in the background, one at a time (see the module)."""

    def __init__(self, cache_dir: Callable[[], str], max_bytes: Callable[[], int],
                 is_busy: Callable[[str], bool], *, start_thread=None, start_timer=None):
        self._cache_dir = cache_dir
        self._max_bytes = max_bytes
        self._is_busy = is_busy
        self._start_thread = start_thread or _daemon_thread
        self._start_timer = start_timer or _daemon_timer
        self._lock = threading.Lock()
        self._running = False
        self._written = 0
        self._session_scheduled = False
        self.last_result: Optional[PassResult] = None

    def schedule_session_pass(self, delay: float = SESSION_DELAY_SECONDS) -> None:
        """Once a process: a pass ``delay`` seconds from now."""
        with self._lock:
            if self._session_scheduled:
                return
            self._session_scheduled = True
        self._start_timer(delay, lambda: self.start_pass(retry=True))

    def note_written(self, nbytes: int) -> None:
        """Count a file written; start a pass when a tenth of the cap has been written."""
        cap = self._max_bytes()
        if not cap:
            return
        with self._lock:
            self._written += max(0, int(nbytes))
            if self._written < cap * WRITE_TRIGGER_FRACTION:
                return
            self._written = 0
        self.start_pass(retry=True)

    def start_pass(self, retry: bool = False) -> bool:
        """Start a pass on a background thread unless one is running."""
        with self._lock:
            if self._running:
                return False
            self._running = True
        self._start_thread(lambda: self._run(retry))
        return True

    def _run(self, retry: bool) -> None:
        try:
            result = prune(self._cache_dir(), self._max_bytes(), is_busy=self._is_busy)
            self.last_result = result
            if result.removed_files:
                LOGGER.info("Image cache: removed %d files (%.1f MB); %.1f MB kept",
                            result.removed_files, result.removed_bytes / 1048576,
                            result.kept_bytes / 1048576)
        except Exception:
            LOGGER.warning("Image cache pass failed", exc_info=True)
            result = None
        finally:
            with self._lock:
                self._running = False
        if retry and result is not None and result.short and result.held_back:
            self._start_timer(RETRY_SECONDS, lambda: self.start_pass(retry=False))


def _daemon_thread(fn):
    threading.Thread(target=fn, name='image-cache-prune', daemon=True).start()


def _daemon_timer(delay, fn):
    timer = threading.Timer(delay, fn)
    timer.daemon = True
    timer.start()
