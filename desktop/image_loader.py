"""Image loader thread for desktop manuscript viewers.

The loader also:

- keeps one disk file per size (``cache_path_for``): an NLI page at 2000 px stays
  ``FL<id>_v2.jpg``, any other width is ``FL<id>_w<width>.jpg`` (GS-66: a 400-px
  preview and the 2000-px page shared one file, so the page could show blurred);
- lets a request wait for a download of the same image already running (a preload, a
  neighbour prefetch) instead of downloading it again (``_claim_download``);
- keeps a completed download even when its view moved on, written atomically
  (GS-76 d: a reader could see half a file);
- keeps a few decoded images in memory (``memory_image``), so a return to a page just
  seen is drawn at once;
- reuses library connections from a small pool of sessions, each leased by one
  download at a time;
- counts a library host's failures on that host's own breaker (shared/upstream_fetch.py,
  GS-111): while it is open, its images fail at once instead of each waiting out a timeout;
- keeps the disk cache under its cap (desktop/image_cache_prune.py, GS-179): a file served
  from disk is touched, so the oldest by modification time are the least recently used; a
  pass runs in the background a while after the first load and after every tenth of the cap
  written, and never removes a file whose download is claimed here;
- given ``instead``, asks it for another address when ``url`` does not load, and loads that: the holding
  library's own image where the National Library's failed (shared/library_images.py). A failed load tells
  whether a server did not answer (``not_answering``) or there is no such image.
"""

import os
import queue
import re
import threading
import time
from collections import OrderedDict

import requests
from PyQt6.QtCore import QThread, pyqtSignal
from PyQt6.QtGui import QImage, QImageReader

from genizah_core import Config, MetadataManager, get_logger
# Wire desktop image fetches into the shared NLI circuit breaker and
# the shared NLI host TLS policy.
from shared.nli_circuit_breaker import (
    NLI_CONNECT_TIMEOUT,
    NLI_IMAGE_READ_TIMEOUT,
    is_open as _nli_circuit_is_open,
    record_failure as _nli_record_failure,
    record_success as _nli_record_success,
)
from shared.bodleian_images import via_website
from shared.nli_fetch import is_nli_host, nli_image_get, nli_refused
from shared.metadata_manager import ROSETTA_PLACEHOLDER_MAX_BYTES
from shared.upstream_fetch import HostUnavailable, guarded_get
from desktop import image_cache_prune

logger = get_logger(__name__)

#: The width the viewer shows a page at; its NLI cache file keeps the old name.
FULL_WIDTH = 2000
#: Decoded images kept in memory (bytes): about ten 2000-px pages.
MEMORY_BUDGET_BYTES = 120 * 1024 * 1024
#: How long a request waits for another one downloading the same image.
INFLIGHT_WAIT_SECONDS = 20.0
#: Library connections kept open for reuse.
SESSION_POOL_SIZE = 4
#: How many images are asked of the libraries at a time where the National Library's failed.
_instead_slots = threading.BoundedSemaphore(SESSION_POOL_SIZE)

_WIDTH_RE = re.compile(r'/full/(\d+),')


def cache_path_for(url):
    """The disk cache file of ``url``: by FL id and width for NLI, by URL otherwise."""
    if not url:
        return None
    fl_match = re.search(r'FL(\d+)', url)
    if fl_match:
        width = _WIDTH_RE.search(url)
        w = int(width.group(1)) if width else FULL_WIDTH
        name = f"FL{fl_match.group(1)}_v2.jpg" if w == FULL_WIDTH else f"FL{fl_match.group(1)}_w{w}.jpg"
        return os.path.join(Config.IMAGE_CACHE_DIR, name)
    import hashlib
    url_hash = hashlib.md5(url.encode('utf-8')).hexdigest()[:16]
    return os.path.join(Config.IMAGE_CACHE_DIR, f"ext_{url_hash}.jpg")


def is_on_disk(url):
    """True when the cache file of ``url`` is one the loader will show as it is: an image
    whose header reads, and not preview-sized under an NLI page's name (``_fits``). The
    viewer then skips the page's preview; a file the loader would refuse, and fetch again,
    must not (the pane stayed at "Loading..." with no preview). Reads the
    header only, on any thread."""
    path = cache_path_for(url)
    try:
        if not (path and os.path.exists(path) and os.path.getsize(path) > 0):
            return False
    except OSError:          # removed under us (the cache pruner): not on disk
        return False
    reader = QImageReader(path)
    reader.setDecideFormatFromContent(True)
    size = reader.size()
    return size.isValid() and _fits_width(path, size.width())


# --- decoded images in memory ---------------------------------------------------------

_memory = OrderedDict()   # cache path -> QImage
_memory_bytes = [0]
_memory_lock = threading.Lock()


def _fits(path, img):
    """False for a preview-sized image under an NLI page's name (``FL<id>_v2.jpg``): a Rosetta
    thumbnail answered for a page whose 2000-px image failed, or a file from before the cache
    kept one file per size (GS-66). Shown for that load, never kept as the page."""
    return _fits_width(path, img.width())


def _fits_width(path, width):
    return not (os.path.basename(path).endswith('_v2.jpg') and width < 1000)


def memory_image(url):
    """The decoded image of ``url`` when it is in memory, else None (any thread)."""
    path = cache_path_for(url)
    if not path:
        return None
    with _memory_lock:
        img = _memory.get(path)
        if img is not None and not _fits(path, img):
            return None
        if img is not None:
            _memory.move_to_end(path)
        return img


def _remember(path, img):
    if not path or img is None or img.isNull() or not _fits(path, img):
        return
    size = img.sizeInBytes()
    if size > MEMORY_BUDGET_BYTES:
        return
    with _memory_lock:
        old = _memory.pop(path, None)
        if old is not None:
            _memory_bytes[0] -= old.sizeInBytes()
        _memory[path] = img
        _memory_bytes[0] += size
        while _memory_bytes[0] > MEMORY_BUDGET_BYTES and _memory:
            _p, dropped = _memory.popitem(last=False)
            _memory_bytes[0] -= dropped.sizeInBytes()


def clear_memory():
    with _memory_lock:
        _memory.clear()
        _memory_bytes[0] = 0


# --- one download per image at a time --------------------------------------------------

_inflight = {}            # cache path -> (threading.Event set when that download ends, claimed at)
_inflight_lock = threading.Lock()


def _claim_download(path, take_over=False):
    """(True, event) when this request downloads ``path``; (False, event) when another
    one already is, and this one should wait for ``event``.

    A claim older than ``INFLIGHT_WAIT_SECONDS`` is taken over, and ``take_over`` takes it
    at once (a request that waited that long): a loader terminated at shutdown never
    releases its claim, which must not make every later request for that
    image wait."""
    now = time.monotonic()
    with _inflight_lock:
        held = _inflight.get(path)
        if held is not None and not take_over and not held[0].is_set() \
                and now - held[1] < INFLIGHT_WAIT_SECONDS:
            return False, held[0]
        event = threading.Event()
        _inflight[path] = (event, now)
        return True, event


def _release_download(path, event):
    with _inflight_lock:
        held = _inflight.get(path)
        if held is not None and held[0] is event:
            del _inflight[path]
    event.set()


def _is_busy(path):
    """True while a download of ``path`` is claimed: the cache pruner leaves it alone."""
    with _inflight_lock:
        return path in _inflight


# --- the disk cache's cap -----------------------------------------------------------------

PRUNER = image_cache_prune.CachePruner(
    lambda: Config.IMAGE_CACHE_DIR, image_cache_prune.configured_max_bytes, _is_busy)


def _touch(path):
    """Mark ``path`` as used now (the pruner evicts by modification time)."""
    try:
        os.utime(path, None)
    except OSError:
        pass


def clear_image_cache():
    """Remove every cached image file not being downloaded, and the decoded images in
    memory (the Clear image cache button). Returns the pass's ``PassResult``."""
    clear_memory()
    return image_cache_prune.clear(Config.IMAGE_CACHE_DIR, is_busy=_is_busy)


# --- library connections ------------------------------------------------------------------

_sessions = queue.LifoQueue(maxsize=SESSION_POOL_SIZE)


def _lease_session():
    try:
        return _sessions.get_nowait()
    except queue.Empty:
        return requests.Session()


def _return_session(session):
    try:
        _sessions.put_nowait(session)
    except queue.Full:
        session.close()


def _write_cache_atomically(img, path):
    """Save ``img`` as ``path`` through a temporary file, so nothing ever reads half
    of it (GS-76 d)."""
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        if img.save(tmp, "JPEG", 85):
            os.replace(tmp, path)
            logger.debug("Saved image cache to %s", path)
            PRUNER.note_written(os.path.getsize(path))
        else:
            logger.warning("Failed to write image cache for %s", path)
    except Exception as e:
        logger.warning("Failed to write image cache for %s: %s; future loads will re-download.", path, e)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


class ImageLoaderThread(QThread):
    """
    Smart Image Loader:
    1. Memory, then the local disk cache.
    2. If missing, downloads from IIIF (with Rosetta fallback) -- or waits for another
       request already downloading the same image.
    3. Saves successful downloads to the disk cache.
    """

    image_loaded = pyqtSignal(QImage)
    load_failed = pyqtSignal()

    def __init__(self, url, instead=None):
        """``instead()``: another address, asked for on this thread when ``url`` ('' too) does not load."""
        super().__init__()
        self.url = url
        self._instead = instead
        self.used_instead = False       # ``url`` is now the address ``instead`` gave
        self.not_answering = False      # a server asked for the image was down
        self._cancelled = False
        PRUNER.schedule_session_pass()

        # Ensure cache directory exists
        if not os.path.exists(Config.IMAGE_CACHE_DIR):
            try:
                os.makedirs(Config.IMAGE_CACHE_DIR)
            except Exception as e:
                logger.warning(
                    "Could not create image cache directory at %s: %s; image caching disabled for this session.",
                    Config.IMAGE_CACHE_DIR,
                    e,
                )

    def cancel(self):
        self._cancelled = True

    def _from_cache(self, local_path):
        """The image from memory or disk, or None (a corrupt file is removed)."""
        img = memory_image(self.url)
        if img is not None:
            return img
        try:
            on_disk = bool(local_path) and os.path.exists(local_path) \
                and os.path.getsize(local_path) > 0
        except OSError:      # removed between the checks (the cache pruner): a miss
            on_disk = False
        if on_disk:
            _touch(local_path)
            img = QImage(local_path)   # a file removed now reads as a null image: a miss
            if not img.isNull() and self._too_small_for_full_page(local_path, img):
                # GS-66: a 400-px image saved under a page's name before 2026-11-22. Not
                # removed: the download below writes the page over it.
                return None
            if not img.isNull():
                _remember(local_path, img)
                return img
            # Corrupt file? Delete it so we re-download
            try:
                os.remove(local_path)
            except Exception as e:
                logger.warning("Failed to remove corrupt cache file %s: %s", local_path, e)
        return None

    def _emit_loaded(self, img):
        self._signalled = True
        self.image_loaded.emit(img)

    def _emit_failed(self):
        self._signalled = True
        self.load_failed.emit()

    def run(self):
        """Load the image; ends with exactly one of ``image_loaded`` / ``load_failed`` unless
        cancelled, an unexpected error included (a view must never wait forever)."""
        self._signalled = False
        try:
            self._run()
        except Exception:
            logger.exception("Image load failed for %s", self.url)
            if not self._signalled and not self._cancelled:
                self._emit_failed()

    def _run(self):
        img = self.load_now()
        if self._cancelled:
            return
        if img is not None:
            self._emit_loaded(img)
        else:
            self._emit_failed()

    def load_now(self):
        """The image, loaded on the calling thread: ``url``'s, else the one at ``instead()``. None when
        neither came. The National Library's other copies are its last resort then: they are large, and
        slow to fail."""
        first = self.url
        img = self._load(copies=self._instead is None)
        if img is None and self._instead is not None and self._wait_for_a_slot():
            try:
                address = self._instead()
                if address and address != self.url and not self._cancelled:
                    self.url, self.used_instead = address, True
                    img = self._load()
            finally:
                _instead_slots.release()
        if img is None and self._instead is not None and not self._cancelled:
            self.url, self.used_instead = first, False
            img = self._load(own=False)
        return img

    def _wait_for_a_slot(self):
        """True with a slot held; False when cancelled first."""
        while not self._cancelled:
            if _instead_slots.acquire(timeout=0.2):
                return True
        return False

    def _load(self, own=True, copies=True):
        """The image at ``url``: from memory, the disk or its server. None when it did not come. *own*: ask its
        own address; *copies*: ask the National Library's other copies of it."""
        if not self.url or not (own or 'FL' in self.url):
            return None

        local_path = cache_path_for(self.url)

        # --- CHECK MEMORY AND LOCAL CACHE ---
        img = self._from_cache(local_path)
        if img is not None:
            return img

        # --- ANOTHER REQUEST DOWNLOADING THE SAME IMAGE? WAIT FOR IT ---
        owner, event = _claim_download(local_path)
        if not owner:
            waited = 0.0
            while not event.wait(0.1):
                waited += 0.1
                if self._cancelled or waited >= INFLIGHT_WAIT_SECONDS:
                    break
            if self._cancelled:
                return None
            img = self._from_cache(local_path)
            if img is not None:
                return img
            # It failed, or never ended (its thread was terminated): download ourselves,
            # holding the claim so a later request waits for us and finds it released.
            owner, event = _claim_download(local_path, take_over=True)
        try:
            return self._download(local_path, own, copies)
        finally:
            if owner:
                _release_download(local_path, event)

    def _download(self, local_path, own=True, copies=True):
        fl_match = re.search(r'FL(\d+)', self.url)

        # 2. Download from Network (if not in cache)
        headers = dict(Config.HTTP_HEADERS)
        headers["Referer"] = "https://www.nli.org.il/"

        data = None

        # Attempt A: Original URL
        if own:
            data = self._download_bytes(self.url, headers)
        fl_match = fl_match if copies else None

        # Attempt B: Fallback to Rosetta stream if IIIF failed (full-res TIFF)
        if data is None and fl_match and not self._cancelled:
            fl_digits = fl_match.group(1)
            logger.info("IIIF failed for FL%s. Trying Rosetta stream fallback...", fl_digits)
            fallback_url = MetadataManager.get_rosetta_fallback_url(fl_digits)
            if fallback_url:
                data = self._download_bytes(fallback_url, headers)

        # Attempt C: Rosetta thumbnail if stream also failed (e.g. 401 for some libraries)
        if data is None and fl_match and not self._cancelled:
            fl_digits = fl_match.group(1)
            logger.info("Rosetta stream failed for FL%s. Trying thumbnail fallback...", fl_digits)
            thumb_url = f"https://rosetta.nli.org.il/delivery/DeliveryManagerServlet?dps_func=thumbnail&dps_pid=FL{fl_digits}"
            data = self._download_bytes(thumb_url, headers)
            # 260907: Rosetta answers a generic "no image" PNG (HTTP 200,
            # image/png, ~1.6 KB) for FL ids it will not deliver -- the
            # Bodleian-held Ktiv copies since 2026-09. It decodes fine, so
            # without this guard the viewer would show the placeholder icon
            # as if it were the manuscript. The web proxy applies the same
            # ceiling (web/api.py::_ROSETTA_PLACEHOLDER_MAX_BYTES).
            if self._is_rosetta_placeholder(data):
                logger.info(
                    "Rosetta thumbnail for FL%s is the 'no image' placeholder (%d bytes); treating as failure",
                    fl_digits, len(data),
                )
                data = None

        # 3. Process Result
        if data:
            img = QImage.fromData(data)
            if not img.isNull():
                _remember(local_path, img)
                # --- SAVE TO LOCAL CACHE (always as JPEG for compact storage) ---
                # Kept even when the view moved on: the bytes are whole, and the
                # reader may come back (or a neighbour prefetch fetched it for them).
                if local_path:
                    _write_cache_atomically(img, local_path)
                return img
        return None

    @staticmethod
    def _too_small_for_full_page(local_path, img):
        """An NLI page file (``FL<id>_v2.jpg``) holding a preview-sized image."""
        return not _fits(local_path, img)

    @staticmethod
    def _is_rosetta_placeholder(data):
        """True when ``data`` is small enough to be Rosetta's generic
        "no image" thumbnail rather than a real one (see
        ``ROSETTA_PLACEHOLDER_MAX_BYTES``). ``None`` is not a placeholder --
        it is a plain failure the caller already handles."""
        return data is not None and len(data) <= ROSETTA_PLACEHOLDER_MAX_BYTES

    def _download_bytes(self, target_url, headers):
        """Helper to download bytes safely.

        NLI hosts are gated by the shared circuit breaker (fail fast
        during an outage instead of waiting the full read timeout on every
        image) and feed it on failure. Non-NLI libraries (Cambridge/Oxford/JTS)
        are never counted toward the NLI breaker and keep full TLS verification.

        A Bodleian image is asked of genizahsearch.com (``via_website``): only the website's
        server asks the Bodleian, as one named client (shared/bodleian_images.py, GS-255).
        """
        target_url = via_website(target_url)
        nli = is_nli_host(target_url)
        # If NLI has been failing consistently, short-circuit without a network
        # call. A non-NLI failure must never trip the NLI breaker, so only NLI
        # hosts consult it.
        if nli and _nli_circuit_is_open():
            self.not_answering = True
            return None

        # Short CONNECT timeout so a dead host fails in ~NLI_CONNECT_TIMEOUT s
        # (not the old blanket 10-30s). Rosetta streams full-res TIFFs (7-15MB),
        # which legitimately need a generous READ timeout.
        if 'rosetta.nli.org.il' in target_url:
            timeout = (NLI_CONNECT_TIMEOUT, 30)
        elif nli:
            timeout = (NLI_CONNECT_TIMEOUT, NLI_IMAGE_READ_TIMEOUT)
        else:
            timeout = (NLI_CONNECT_TIMEOUT, 10)

        session = _lease_session()
        try:
            # nli_image_get applies the host TLS policy (verification disabled,
            # warning suppressed host-scoped, only for NLI's legacy cert chain;
            # full TLS verification for every other library host).
            # A library host's outcome is counted on its own breaker (guarded_get); an
            # NLI URL passes through it uncounted and is counted below, as before.
            # read_body: a library body that breaks after the headers is that host's failure,
            # and its success is counted only once the body is in.
            resp = guarded_get(target_url, path='desktop_image_loader', getter=nli_image_get,
                               read_body=True, headers=headers, timeout=timeout, stream=True,
                               session=session)
            # A library body is already read whole (read_body) and is kept even when the
            # view moved on; an NLI body is not read yet, and a cancelled one never is.
            if self._cancelled and nli:
                resp.close()
                return None
            if resp.status_code == 200:
                # #A (oxford-fgp-image-mismatch): the Bodleian image host now
                # fronts an "Anubis" bot-challenge page that answers with
                # HTTP 200 and Content-Type text/html instead of JPEG bytes.
                # Treat a non-image Content-Type as an immediate failure
                # rather than downloading the challenge HTML and letting
                # QImage.fromData() fail silently later. A missing/unknown
                # Content-Type is NOT rejected -- some hosts legitimately
                # omit the header on genuine image responses.
                content_type = ''
                try:
                    content_type = (resp.headers or {}).get('Content-Type', '') or ''
                except Exception:
                    content_type = ''
                content_type = content_type.split(';', 1)[0].strip().lower()
                if content_type and not content_type.startswith('image/'):
                    logger.warning(
                        "Image download returned non-image Content-Type (%s) for %s",
                        content_type, target_url,
                    )
                    if nli:
                        self.not_answering = True
                        _nli_record_failure(failure_type='non_image_content_type', path='desktop_image_loader')
                    return None
                if nli:
                    _nli_record_success(path='desktop_image_loader')
                return resp.content
            # Non-200 (#36 observability): log, and feed the breaker for NLI 429/5xx.
            logger.warning("Image download non-200 (%s) for %s", resp.status_code, target_url)
            down = resp.status_code == 429 or 500 <= resp.status_code < 600 and not (nli and nli_refused(resp))
            if down:
                self.not_answering = True
            if nli and down:
                _nli_record_failure(failure_type='429' if resp.status_code == 429 else '5xx',
                                    path='desktop_image_loader')
            return None
        except HostUnavailable as e:
            logger.debug("Image download skipped for %s: %s", target_url, e)
            self.not_answering = True
            return None
        except requests.exceptions.Timeout as e:
            logger.warning("Image download timeout for %s: %s", target_url, e)
            self.not_answering = True
            if nli:
                _nli_record_failure(failure_type='timeout', path='desktop_image_loader')
            return None
        except requests.exceptions.ConnectionError as e:
            logger.warning("Image download connection error for %s: %s", target_url, e)
            self.not_answering = True
            if nli:
                _nli_record_failure(failure_type='connection_error', path='desktop_image_loader')
            return None
        except Exception as e:
            logger.warning("Image download failed for %s: %s", target_url, e)
            return None
        finally:
            _return_session(session)
