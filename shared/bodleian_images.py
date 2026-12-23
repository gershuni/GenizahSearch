# -*- coding: utf-8 -*-
"""The one way GenizahSearch asks the Bodleian for an image (GS-255).

The Bodleian's Genizah Fragments site (``hebrew.bodleian.ox.ac.uk``) has been behind an Anubis
bot check since 2026-09, and no script passes it. Until then GenizahSearch fetched its images in
three ways: readers' browsers loaded them from the site, the website's server fetched them with
a browser's User-Agent and the site's own address as Referer, and each desktop fetched them from
its own computer. The Bodleian saw many clients and could not tell which ones were ours, so it
had nothing to allow.

Now there is one client, and it says who it is:

* **One client.** Only the website's server fetches from the Bodleian
  (``BodleianImageFetcher``, behind ``/api/bodleian_image/<kind>/<file>`` and
  ``/api/oxford_image/<sys_id>``). Readers' browsers load ``proxy_path(url)``, and the desktop
  asks the website for the same path (``via_website(url)``). A link that a person clicks still
  goes to the Bodleian: a person passes the check.
* **Named.** Its User-Agent (``user_agent()``) names GenizahSearch and its site, plus a contact
  when ``BODLEIAN_CONTACT`` is set. It sends no Referer.
* **Slow.** At most one request every ``BODLEIAN_MIN_INTERVAL`` seconds (default 1.0), and at
  most ``BODLEIAN_MAX_CONCURRENT`` (default 2) at a time, in each server process. A request
  that would wait longer than ``BODLEIAN_MAX_WAIT`` seconds (default 3) in all, for a place,
  its turn and the gap, is not made, and the reader gets "busy". The deadline is checked before
  each wait: a request that needs no wait goes (0 = never wait), and one whose waits all ended in
  time is sent though its thread woke a moment late. The wait counts from the fetcher: on the
  website a request first queues for its place among requests to the host, for up to
  ``UPSTREAM_HOST_QUEUE_WAIT`` seconds (``web/upstream_admission.py``), and that queue is not
  part of ``BODLEIAN_MAX_WAIT``. It changes how long a reader may wait, never how often the
  Bodleian is asked.
* **Stops when told.** Some answers stop every request for ``BODLEIAN_PAUSE`` seconds (default
  900), or for longer when a 429 or 503 says so in Retry-After. Those answers are a page
  instead of the image (the bot check), a 401, 403, 429 or any 5xx. A timeout or a lost
  connection stops requests for a minute. A pause is written to ``paused_until.json`` beside the
  counts, so a restart (a deploy) keeps it, and it is checked again as each request goes out.
* **Asks once.** The Bodleian's images do not change, so every image fetched is kept on disk.
  The folder is ``BODLEIAN_IMAGE_CACHE_DIR``, by default ``<root>/cache/bodleian``. It holds at
  most ``BODLEIAN_IMAGE_CACHE_MAX_BYTES`` (default 20 GB) and drops the least recently read
  first. Two readers asking for the same image at once cause one request.
* **Counted.** Each day's requests and answers are counted in ``requests_by_day.json`` beside
  the images, written a minute after the first count not yet on disk (on a timer, never on a
  request's path, with no need of another request) and again when the process exits.
  ``scripts/bodleian_requests.py`` prints them by month, for the report promised to the
  Bodleian.

Only the website's server builds a ``BodleianImageFetcher``. The desktop never contacts the
Bodleian's image host; ``via_website`` is how it gets those images.
"""
from __future__ import annotations

import atexit
import json
import logging
import math
import os
import re
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable, Dict, Optional, Tuple
from urllib.parse import urlparse

import requests

from shared.export_utils import GENIZAHSEARCH_URL

logger = logging.getLogger(__name__)

BODLEIAN_IMAGE_HOST = 'hebrew.bodleian.ox.ac.uk'
_IMAGE_ROOT = f'https://{BODLEIAN_IMAGE_HOST}/fragments/'

#: The two folders of the Genizah Fragments site that hold images: every leaf side has a
#: full image and a thumbnail of the same name (oxford_full_db.json: 20,554 of each).
KINDS = ('full', 'thumbs')

#: An image's file name as the site writes them: letters, digits, ``_``, ``(``, ``)``, ``-``
#: and ``.jpg``. Anything else is refused before any request, so the route cannot be
#: turned into a fetch of another path on the host.
_NAME_RE = re.compile(r'[A-Za-z0-9_()\-]{1,120}\.jpg')

#: The website's route for one Bodleian image: ``/api/bodleian_image/<kind>/<file>``.
PROXY_PREFIX = '/api/bodleian_image/'

#: The contact a User-Agent may carry: an e-mail address or an https URL, in ASCII (a header is
#: sent as Latin-1: a URL with Hebrew in it would stop every request), nothing that could break
#: the header.
_CONTACT_RE = re.compile(r"(?:[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"
                         r"|https://[A-Za-z0-9\-._~:/?#\[\]@!$&'*+,=%]+)")

#: Every count kept per day. ``asked``: requests sent to the Bodleian. ``fetched``: of those,
#: answered with the image. ``refused``: answered with something that is not the image (the
#: bot check's page, 401, 403, 429, 5xx). ``missing``: 404 or 410. ``failed``: a timeout or a
#: lost connection. ``other``: any other answer. ``from_disk``: images served from this
#: server's copy, no request. ``not_asked``: requests not made, because the cap, a pause or the
#: host's breaker stopped them.
COUNT_NAMES = ('asked', 'fetched', 'refused', 'missing', 'failed', 'other', 'from_disk', 'not_asked')

_COUNTS_FILE = 'requests_by_day.json'
_COUNTS_FLUSH_SECONDS = 60.0
_PAUSE_FILE = 'paused_until.json'
_FAILURE_PAUSE_SECONDS = 60.0
#: The longest pause a Retry-After can ask for (7 days): a larger or unreadable value would
#: otherwise overflow the seconds a reader is told to wait.
_RETRY_AFTER_MAX = 7 * 24 * 3600.0
_JPEG_MAGIC = b'\xff\xd8\xff'


def _env_float(name: str, default: float, minimum: float) -> float:
    try:
        return max(minimum, float(os.environ.get(name, default)))
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int, minimum: int) -> int:
    try:
        return max(minimum, int(os.environ.get(name, default)))
    except (TypeError, ValueError):
        return default


BODLEIAN_MIN_INTERVAL = _env_float('BODLEIAN_MIN_INTERVAL', 1.0, 0.1)
BODLEIAN_MAX_CONCURRENT = _env_int('BODLEIAN_MAX_CONCURRENT', 2, 1)
BODLEIAN_MAX_WAIT = _env_float('BODLEIAN_MAX_WAIT', 3.0, 0.0)
BODLEIAN_PAUSE = _env_float('BODLEIAN_PAUSE', 900.0, 0.0)
BODLEIAN_IMAGE_CACHE_MAX_BYTES = _env_int('BODLEIAN_IMAGE_CACHE_MAX_BYTES', 20 * 1024 ** 3, 0)
#: (connect, read) seconds. The read limit is the longest gap between bytes, not the whole
#: transfer, so a large image is not cut off; a reader whose image is not coming waits at
#: most this long before the viewer shows its Bodleian link.
BODLEIAN_TIMEOUT = (3, 5)


# ---------------------------------------------------------------------------
# Addresses
# ---------------------------------------------------------------------------

def is_valid(kind: str, name: str) -> bool:
    """Whether ``kind``/``name`` can be one of the site's images."""
    return kind in KINDS and bool(_NAME_RE.fullmatch(name or ''))


def parse_image_url(url) -> Optional[Tuple[str, str]]:
    """``(kind, name)`` of a Genizah Fragments image URL, or None for any other URL.

    A query or fragment (a cache-busting ``?v=``) is ignored: it names the same file.
    """
    try:
        parsed = urlparse(str(url or '').strip())
        port = parsed.port
    except ValueError:
        return None
    if (parsed.scheme != 'https' or (parsed.hostname or '').lower() != BODLEIAN_IMAGE_HOST
            or port not in (None, 443) or parsed.username or parsed.password):
        return None
    parts = parsed.path.split('/')
    if len(parts) != 4 or parts[0] or parts[1] != 'fragments':
        return None
    kind, name = parts[2], parts[3]
    return (kind, name) if is_valid(kind, name) else None


def is_bodleian_host(url) -> bool:
    """True when ``url`` is on the Bodleian's image host, whatever its scheme, port or path.

    Only ``BodleianImageFetcher`` asks that host. Every other fetch refuses such a URL, and so
    does every redirect hop of the shared GET helpers, so an address ``parse_image_url`` does not
    recognise (``http``, another path) never reaches the Bodleian some other way.
    """
    try:
        host = (urlparse(str(url or '').strip()).hostname or '').lower().rstrip('.')
    except ValueError:
        return False
    return host == BODLEIAN_IMAGE_HOST


def image_url(kind: str, name: str) -> str:
    """The Bodleian's own URL of an image: what a person's link opens."""
    return f'{_IMAGE_ROOT}{kind}/{name}'


def proxy_path(url, *, thumbnail: bool = False) -> str:
    """The website's path for a Bodleian image URL (``/api/bodleian_image/full/X.jpg``), or ''
    when ``url`` is not one.

    ``thumbnail``: the Bodleian's thumbnail of the same leaf side instead of its full image,
    for a list or a grid. A thumbnail is a much smaller file.
    """
    parsed = parse_image_url(url)
    if not parsed:
        return ''
    kind, name = parsed
    if thumbnail:
        kind = 'thumbs'
    return f'{PROXY_PREFIX}{kind}/{name}'


def via_website(url: str) -> str:
    """For the desktop: a Bodleian image URL becomes the website's address for it; any other
    URL is returned as it is. The desktop never asks the Bodleian's image host itself: an
    address on that host that is not one of its images stays as it is, and the shared GET
    helpers refuse it (``is_bodleian_host``)."""
    path = proxy_path(url)
    return f'{GENIZAHSEARCH_URL}{path}' if path else url


def user_agent() -> str:
    """``GenizahSearch/<version> (+https://genizahsearch.com; <contact>)``.

    The Bodleian can allow this client by it (with the server's address). The contact is
    ``BODLEIAN_CONTACT``, an e-mail address or an https URL, read from the environment so
    that no address is written into the code. Anything else in it is left out.
    """
    try:
        from version import APP_VERSION
    except Exception:  # noqa: BLE001 -- a name without a version is still a name
        APP_VERSION = 'unknown'
    contact = (os.environ.get('BODLEIAN_CONTACT') or '').strip()
    tail = f'; {contact}' if contact and _CONTACT_RE.fullmatch(contact) else ''
    return f'GenizahSearch/{APP_VERSION} (+{GENIZAHSEARCH_URL}{tail})'


# ---------------------------------------------------------------------------
# The fetcher (the website's server only)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Answer:
    """What the fetcher has for one image.

    ``status``: ``ok`` (fetched now), ``cached`` (from disk), ``missing`` (the Bodleian has no
    such file), ``invalid`` (not an image address), ``busy`` (the cap: not asked),
    ``paused`` (stopped after a refusal: not asked), ``refused`` (asked; the answer was not
    the image) or ``error`` (asked; no usable answer).
    """
    status: str
    content: bytes = b''
    content_type: str = ''
    retry_after: int = 0

    @property
    def has_image(self) -> bool:
        return self.status in ('ok', 'cached')


def _retry_after_seconds(resp) -> float:
    """Retry-After in seconds: a number of seconds or an HTTP date (RFC 9110), 0 when absent
    or unreadable, never more than ``_RETRY_AFTER_MAX``."""
    try:
        value = str((getattr(resp, 'headers', None) or {}).get('Retry-After', '') or '').strip()
    except Exception:
        return 0.0
    if not value:
        return 0.0
    try:
        seconds = float(value)
    except ValueError:
        try:
            when = parsedate_to_datetime(value)
        except (TypeError, ValueError, IndexError, OverflowError):
            return 0.0
        if when is None:
            return 0.0
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        seconds = (when - datetime.now(timezone.utc)).total_seconds()
    if not math.isfinite(seconds):
        return _RETRY_AFTER_MAX if seconds > 0 else 0.0
    return min(_RETRY_AFTER_MAX, max(0.0, seconds))


class _InFlight:
    """One image's request under way: a reader who asks for the same image meanwhile waits for
    it and is given its answer, with no second request."""
    __slots__ = ('done', 'answer')

    def __init__(self):
        self.done = threading.Event()
        self.answer: Optional[Answer] = None


def _later_in_thread(seconds: float, fn: Callable[[], None]) -> None:
    """``fn`` in ``seconds``, on a daemon thread: the process's exit does not wait for it (the
    counts are written at exit anyway)."""
    timer = threading.Timer(seconds, fn)
    timer.daemon = True
    timer.start()


class BodleianImageFetcher:
    """Fetches the Bodleian's images under the rules in the module docstring. Thread-safe."""

    def __init__(self, cache_dir: Optional[str], *,
                 max_bytes: int = BODLEIAN_IMAGE_CACHE_MAX_BYTES,
                 min_interval: float = BODLEIAN_MIN_INTERVAL,
                 max_concurrent: int = BODLEIAN_MAX_CONCURRENT,
                 max_wait: float = BODLEIAN_MAX_WAIT,
                 pause: float = BODLEIAN_PAUSE,
                 timeout: Tuple[float, float] = BODLEIAN_TIMEOUT,
                 getter: Optional[Callable] = None,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 today: Callable[[], str] = lambda: date.today().isoformat(),
                 wall: Callable[[], float] = time.time,
                 later: Optional[Callable[[float, Callable[[], None]], None]] = None):
        self.cache_dir = cache_dir if (cache_dir and max_bytes > 0) else None
        # The counts are kept in the folder even when no image is (max_bytes 0).
        self._counts_dir = cache_dir or None
        self.max_bytes = max_bytes
        self.min_interval = min_interval
        self.max_wait = max_wait
        self.pause = pause
        self.timeout = timeout
        self._getter = getter                  # None: requests.get, at the call
        self._clock = clock
        self._sleep = sleep
        self._today = today
        self._wall = wall                      # the pause on disk is kept in wall-clock time
        self._later = later or _later_in_thread  # runs the counts' write a minute on

        self._slots = threading.BoundedSemaphore(max(1, max_concurrent))
        self._lock = threading.Lock()          # turns, the gap, the pause: never held over a disk write
        self._counts_lock = threading.Lock()   # the counts and their writes
        self._next_turn = 0.0
        self._last_sent = float('-inf')        # when the last request went out
        self._paused_until = self._load_pause()
        self._inflight: Dict[Tuple[str, str], _InFlight] = {}
        self._inflight_lock = threading.Lock()

        self._cache_lock = threading.Lock()
        self._cache_size: Optional[int] = None  # bytes on disk, counted on first write

        self._counts: Dict[str, Dict[str, int]] = self._load_counts()
        self._counts_dirty = False
        self._counts_write_due = False         # a write of the counts is scheduled

    # -- the one public call ------------------------------------------------

    def get(self, kind: str, name: str) -> Answer:
        """The image ``kind``/``name``: from disk, or asked of the Bodleian once."""
        if not is_valid(kind, name):
            return Answer('invalid')
        data = self._read_cache(kind, name)
        if data is not None:
            self._count('from_disk')
            return Answer('cached', data, 'image/jpeg')

        key = (kind, name)
        with self._inflight_lock:
            flight = self._inflight.get(key)
            leader = flight is None
            if leader:
                flight = self._inflight[key] = _InFlight()
        if not leader:
            # Another reader's request for this image is under way: its answer is this reader's
            # too (the image, or the refusal with its Retry-After, or "missing"), with no second
            # request; nothing in time, "busy".
            longest = 2 * self.max_wait + self.min_interval + sum(self.timeout)
            shared = flight.answer if flight.done.wait(timeout=longest) else None
            if shared is not None and shared.has_image:
                self._count('from_disk')
                return Answer('cached', shared.content, shared.content_type or 'image/jpeg')
            self._count('not_asked')
            return shared if shared is not None else Answer('busy', retry_after=2)
        answer: Optional[Answer] = None
        try:
            # A request for this image may have ended between the read above and taking the
            # lead: its copy is on disk now, and the Bodleian is not asked again.
            data = self._read_cache(kind, name)
            if data is not None:
                self._count('from_disk')
                answer = Answer('cached', data, 'image/jpeg')
            else:
                answer = self._fetch(kind, name)
            return answer
        finally:
            flight.answer = answer
            with self._inflight_lock:
                self._inflight.pop(key, None)
            flight.done.set()

    def counts(self) -> Dict[str, Dict[str, int]]:
        """A copy of the counts, by day (``YYYY-MM-DD``) and count name."""
        with self._counts_lock:
            return {day: dict(c) for day, c in self._counts.items()}

    def flush_counts(self) -> None:
        """Write the counts to disk now."""
        with self._counts_lock:
            self._write_counts_locked()

    # -- the request --------------------------------------------------------

    def _fetch(self, kind: str, name: str) -> Answer:
        waited = self._paused_for()
        if waited > 0:
            self._count('not_asked')
            return Answer('paused', retry_after=int(waited) + 1)
        # One deadline for every wait (a place, the turn, the gap): a request that would go out
        # later than max_wait from now is not made.
        deadline = self._clock() + self.max_wait
        if not self._slots.acquire(timeout=self.max_wait):
            self._count('not_asked')
            return Answer('busy', retry_after=2)
        try:
            delay = self._take_turn(deadline)
            if delay is None:
                self._count('not_asked')
                return Answer('busy', retry_after=2)
            if delay > 0:
                self._sleep(delay)
            waited = self._paused_for()          # another request may have been refused meanwhile
            if waited > 0:
                self._count('not_asked')
                return Answer('paused', retry_after=int(waited) + 1)
            return self._ask(kind, name, deadline)
        finally:
            self._slots.release()

    def _take_turn(self, deadline: float) -> Optional[float]:
        """Seconds until this request's turn, or None when it is not now and comes after
        ``deadline`` (a turn free now is taken, whatever the time)."""
        with self._lock:
            now = self._clock()
            turn = max(now, self._next_turn)
            if turn > now and turn > deadline:
                return None
            self._next_turn = turn + self.min_interval
            return turn - now

    def _space_out(self, deadline: float) -> Optional[Answer]:
        """Wait until ``min_interval`` has passed since the last request went out, and mark this
        one as gone. The gap is kept between the requests themselves, whatever delayed one after
        its turn was given (a slow write of the counts, a busy thread).

        Returns None when this request may go out. Else it is not sent, and the reader's answer:
        "paused" when a pause began meanwhile (another request refused while this one waited),
        "busy" when the gap ends after ``deadline``."""
        while True:
            with self._lock:
                now = self._clock()
                if self._paused_until > now:
                    return Answer('paused', retry_after=int(self._paused_until - now) + 1)
                wait = self._last_sent + self.min_interval - now
                if wait <= 0:
                    self._last_sent = now
                    return None
                if now + wait > deadline:
                    return Answer('busy', retry_after=2)
            self._sleep(wait)

    def _paused_for(self) -> float:
        with self._lock:
            return max(0.0, self._paused_until - self._clock())

    def _pause_for(self, seconds: float, why: str) -> None:
        with self._lock:
            until = self._clock() + seconds
            if until > self._paused_until:
                self._paused_until = until
                self._write_pause_locked(self._wall() + seconds)
        logger.warning('Bodleian images: %s; no requests for %d s', why, int(seconds))

    def _ask(self, kind: str, name: str, deadline: float) -> Answer:
        from shared.upstream_fetch import HostUnavailable, guarded_get

        url = image_url(kind, name)
        headers = {'User-Agent': user_agent(), 'Accept': 'image/jpeg,image/*;q=0.9'}
        stopped = self._space_out(deadline)
        if stopped is not None:
            self._count('not_asked')
            return stopped
        try:
            # One hop on the one host: a redirect is answered as an error, never followed.
            resp = guarded_get(url, path='bodleian_image', getter=self._getter or requests.get,
                               read_body=True,
                               headers=headers, timeout=self.timeout, stream=True,
                               allow_redirects=False)
        except HostUnavailable as exc:
            self._count('not_asked')             # the host's breaker is open: nothing was sent
            return Answer('paused', retry_after=max(1, int(exc.retry_after)))
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError) as exc:
            self._pause_for(_FAILURE_PAUSE_SECONDS, f'{type(exc).__name__} for {name}')
            self._count('asked', 'failed')
            return Answer('error', retry_after=int(_FAILURE_PAUSE_SECONDS))
        except requests.exceptions.RequestException as exc:
            self._count('asked', 'failed')
            logger.warning('Bodleian images: %s for %s', type(exc).__name__, name)
            return Answer('error')

        # Each answer is counted with its request ("asked" and the answer in one count), after the
        # pause it brings: a write of the counts never holds back a pause the Bodleian asked for.
        status = resp.status_code
        content_type = (resp.headers.get('Content-Type') or '').split(';', 1)[0].strip().lower()
        content = resp.content if status == 200 else b''
        is_image = content and (content_type.startswith('image/')
                                or (not content_type and content[:3] == _JPEG_MAGIC))
        if status == 200 and not content:
            # An empty answer: neither the image nor a page (the bot check sends one); no pause.
            self._count('asked', 'other')
            logger.info('Bodleian images: %s answered an empty body', name)
            return Answer('error')
        if status == 200 and is_image and content[:3] != _JPEG_MAGIC:
            # Labelled an image but not a JPEG, which every file on the site is: not kept, no pause.
            self._count('asked', 'other')
            logger.info('Bodleian images: %s answered %s that is not a JPEG; not kept',
                        name, content_type or 'a body')
            return Answer('error')
        if status == 200 and is_image:
            self._count('asked', 'fetched')
            self._write_cache(kind, name, content)
            return Answer('ok', content, content_type or 'image/jpeg')
        if status == 200 or status in (401, 403, 429) or status >= 500:
            seconds = max(self.pause, _retry_after_seconds(resp))
            what = 'a page instead of the image' if status == 200 else f'HTTP {status}'
            self._pause_for(seconds, f'{what} for {name}')
            self._count('asked', 'refused')
            return Answer('refused', retry_after=int(seconds))
        if status in (404, 410):
            self._count('asked', 'missing')
            return Answer('missing')
        self._count('asked', 'other')
        logger.info('Bodleian images: HTTP %s for %s', status, name)
        return Answer('error')

    # -- the copy on disk ---------------------------------------------------

    def _path(self, kind: str, name: str) -> Optional[str]:
        """``cache_dir``/``kind``/``name``, or None when that is not strictly *under*
        ``cache_dir`` (``cache_dir`` itself does not qualify). ``get`` already refuses any
        ``kind``/``name`` that ``is_valid`` rejects (no ``/``, no ``..``) before either reaches
        here; this is the same guard applied to the resolved path itself, right at the
        read/write calls (py/path-injection). ``realpath``, not ``abspath``: a symlink or
        junction inside ``cache_dir`` must not be used to step back out of it."""
        if not self.cache_dir:
            return None
        try:
            root = os.path.realpath(self.cache_dir)
            candidate = os.path.realpath(os.path.join(root, kind, name))
        except OSError:
            return None
        prefix = root if root.endswith(os.sep) else root + os.sep
        if candidate == root or not candidate.startswith(prefix):
            return None
        return candidate

    def _read_cache(self, kind: str, name: str) -> Optional[bytes]:
        path = self._path(kind, name)
        if not path:
            return None
        try:
            with open(path, 'rb') as fh:
                data = fh.read()
        except OSError:
            return None
        try:
            os.utime(path)                       # read now: the last to be dropped
        except OSError:
            pass
        return data or None

    def _write_cache(self, kind: str, name: str, data: bytes) -> None:
        path = self._path(kind, name)
        if not path:
            return
        folder = os.path.dirname(path)
        try:
            os.makedirs(folder, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=folder, prefix='.part-')
            try:
                with os.fdopen(fd, 'wb') as fh:
                    fh.write(data)
                os.replace(tmp, path)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except OSError as exc:
            logger.warning('Bodleian images: could not keep %s: %s', name, exc)
            return
        with self._cache_lock:
            if self._cache_size is None:
                self._cache_size = self._measure()
            else:
                self._cache_size += len(data)
            if self._cache_size > self.max_bytes:
                self._cache_size = self._evict(int(self.max_bytes * 0.9))

    def _files(self):
        out = []
        for kind in KINDS:
            folder = os.path.join(self.cache_dir, kind)
            try:
                entries = list(os.scandir(folder))
            except OSError:
                continue
            for entry in entries:
                if entry.name.startswith('.'):
                    continue
                try:
                    st = entry.stat()
                except OSError:
                    continue
                out.append((st.st_mtime, st.st_size, entry.path))
        return out

    def _measure(self) -> int:
        return sum(size for _mtime, size, _path in self._files())

    def _evict(self, target: int) -> int:
        """Drop the least recently read images until at most ``target`` bytes remain."""
        files = sorted(self._files())
        total = sum(size for _mtime, size, _path in files)
        for _mtime, size, path in files:
            if total <= target:
                break
            try:
                os.unlink(path)
                total -= size
            except OSError:
                pass
        return total

    # -- the pause on disk ---------------------------------------------------

    def _pause_path(self) -> Optional[str]:
        return os.path.join(self._counts_dir, _PAUSE_FILE) if self._counts_dir else None

    def _load_pause(self) -> float:
        """A pause still running from before a restart (a deploy), on this process's clock."""
        path = self._pause_path()
        if not path:
            return 0.0
        try:
            with open(path, encoding='utf-8') as fh:
                until = float(json.load(fh)['until'])
        except (OSError, ValueError, TypeError, KeyError):
            return 0.0
        left = until - self._wall()
        if not math.isfinite(left) or left <= 0:
            return 0.0
        left = min(left, _RETRY_AFTER_MAX)
        logger.warning('Bodleian images: a pause from before the restart; no requests for %d s', int(left))
        return self._clock() + left

    def _write_pause_locked(self, until: float) -> None:
        path = self._pause_path()
        if not path:
            return
        try:
            os.makedirs(self._counts_dir, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self._counts_dir, prefix='.pause-')
            try:
                with os.fdopen(fd, 'w', encoding='utf-8') as fh:
                    json.dump({'until': until}, fh)
                os.replace(tmp, path)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except OSError as exc:
            logger.warning('Bodleian images: could not keep the pause: %s', exc)

    # -- counts -------------------------------------------------------------

    def _counts_path(self) -> Optional[str]:
        return os.path.join(self._counts_dir, _COUNTS_FILE) if self._counts_dir else None

    def _load_counts(self) -> Dict[str, Dict[str, int]]:
        path = self._counts_path()
        if not path:
            return {}
        try:
            with open(path, encoding='utf-8') as fh:
                raw = json.load(fh)
        except (OSError, ValueError):
            return {}
        out: Dict[str, Dict[str, int]] = {}
        if isinstance(raw, dict):
            for day, counts in raw.items():
                if isinstance(counts, dict):
                    out[str(day)] = {k: int(v) for k, v in counts.items()
                                     if k in COUNT_NAMES and isinstance(v, int)}
        return out

    def _count(self, *whats: str) -> None:
        with self._counts_lock:
            day = self._counts.setdefault(self._today(), {})
            for what in whats:
                day[what] = day.get(what, 0) + 1
            self._counts_dirty = True
            if self._counts_dir and not self._counts_write_due:
                self._counts_write_due = True
                self._later(_COUNTS_FLUSH_SECONDS, self._scheduled_write)

    def _scheduled_write(self) -> None:
        # Its own lock: a slow write never holds back a pause or a request's turn.
        with self._counts_lock:
            self._counts_write_due = False
            self._write_counts_locked()

    def _write_counts_locked(self) -> None:
        path = self._counts_path()
        if not path or not self._counts_dirty:
            return
        try:
            os.makedirs(self._counts_dir, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self._counts_dir, prefix='.counts-')
            with os.fdopen(fd, 'w', encoding='utf-8') as fh:
                json.dump(self._counts, fh, indent=1, sort_keys=True)
            os.replace(tmp, path)
            self._counts_dirty = False
        except OSError as exc:
            logger.warning('Bodleian images: could not write the counts: %s', exc)


def monthly_counts(by_day: Dict[str, Dict[str, int]]) -> Dict[str, Dict[str, int]]:
    """The day counts summed by month (``YYYY-MM``)."""
    out: Dict[str, Dict[str, int]] = {}
    for day, counts in by_day.items():
        month = out.setdefault(day[:7], {})
        for name, value in counts.items():
            month[name] = month.get(name, 0) + value
    return out


def default_cache_dir() -> str:
    """``BODLEIAN_IMAGE_CACHE_DIR``, else ``<root>/cache/bodleian``, else ``cache/bodleian``
    beside the code (as the puzzle image cache does)."""
    configured = (os.environ.get('BODLEIAN_IMAGE_CACHE_DIR') or '').strip()
    if configured:
        return configured
    from shared import data_location
    user_cache = data_location.cache_dir('bodleian')
    if user_cache:
        return user_cache
    return os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'cache', 'bodleian')


_default: Optional[BodleianImageFetcher] = None
_default_lock = threading.Lock()
_flush_at_exit_registered = False


def default_fetcher() -> BodleianImageFetcher:
    """The server's one fetcher, built on first use from the environment."""
    global _default, _flush_at_exit_registered
    with _default_lock:
        if _default is None:
            _default = BodleianImageFetcher(default_cache_dir())
            if not _flush_at_exit_registered:
                # Counts are written a minute after a request; without this a restart would
                # lose those since the last write. NiceGUI's own exit runs atexit too.
                atexit.register(flush_default_counts)
                _flush_at_exit_registered = True
        return _default


def flush_default_counts() -> None:
    """Write the server fetcher's counts now, if it was built and has new ones. Run at exit."""
    fetcher = _default
    if fetcher is not None:
        fetcher.flush_counts()
