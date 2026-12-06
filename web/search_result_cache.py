# -*- coding: utf-8 -*-
"""A small per-process cache of complete /api/search results, and the index generation token.

A repeated search, or the next page of one (web/search_paging.py), is answered from here instead
of running the whole search again. An entry holds a search's serialized items (each one's JSON
bytes, so the byte bound is what is stored), its total, its warnings and its Responsa cascade
outcome. It is keyed by the normalized request and the generation token, so an entry is never
read against another index or sidecar than the one it was built from.

Only a result whose ordering is complete and stable is stored (web/search_paging.py decides):
never an error, a timeout, a search stopped by time or left partial by its own rule, one whose
editions leg failed, or one built while the catalogue enrichment was unavailable. Nothing in an
API search depends on who asks (web/search_api.py's stateless contract), so nothing here does.

Bounds, each read per call so a deployment can change them without a restart:
``SEARCH_API_CACHE_TTL`` (seconds, default 300; 0 turns the cache off),
``SEARCH_API_CACHE_MAX_BYTES`` (default 64 MB), ``SEARCH_API_CACHE_MAX_ENTRIES`` (default 512).
An entry larger than an eighth of the byte bound is not stored. The least recently used entry
goes first.
"""
import hashlib
import logging
import os
import secrets
import sys
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import List, Optional

LOGGER = logging.getLogger(__name__)

DEFAULT_TTL_SECONDS = 300
DEFAULT_MAX_BYTES = 64 * 1024 * 1024
DEFAULT_MAX_ENTRIES = 512
# An item's bookkeeping beyond its bytes: the bytes object and its slot in the list.
_ITEM_OVERHEAD = sys.getsizeof(b'') + 8
_ENTRY_OVERHEAD = 512

# Fixed when the process starts: every token, and so every cursor, of an earlier process is
# another generation. Data loaded once into the process (the catalogue, the variant tables)
# is then never read against a cursor issued before a restart reloaded it.
_EPOCH = secrets.token_hex(8)


def _env_int(name: str, default: int, minimum: int = 0) -> int:
    raw = os.environ.get(name, '').strip()
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        LOGGER.warning("%s=%r is not an integer; using %d", name, raw, default)
        return default


def ttl_seconds() -> int:
    return _env_int('SEARCH_API_CACHE_TTL', DEFAULT_TTL_SECONDS)


def max_bytes() -> int:
    return _env_int('SEARCH_API_CACHE_MAX_BYTES', DEFAULT_MAX_BYTES)


def max_entries() -> int:
    return _env_int('SEARCH_API_CACHE_MAX_ENTRIES', DEFAULT_MAX_ENTRIES)


# --- The generation token ----------------------------------------------------------------------

def _main_index_dir() -> str:
    from web.state import state
    path = getattr(state.searcher, '_index_path', None)
    if isinstance(path, str) and path:
        return path
    from shared.config import Config
    return os.path.join(Config.INDEX_DIR, 'tantivy_db')


def _sidecar_paths() -> List[Optional[str]]:
    """The sidecars an API search reads per request: the FJMS catalogue (filters, the items'
    domains and dating), the NLI crossref (a shelfmark search's retry) and, where it is served,
    the catalogue text index. Each is the path its service reads; None where it has none."""
    paths: List[Optional[str]] = []
    try:
        from shared.fjms_service import get_fjms_service
        paths.append(getattr(get_fjms_service(thread_safe=True), '_db_path', None))
    except Exception:  # noqa: BLE001 -- a service that cannot start reads no file
        paths.append(None)
    try:
        from shared.nli_crossref_service import get_nli_crossref_service
        paths.append(getattr(get_nli_crossref_service(thread_safe=True), '_db_path', None))
    except Exception:  # noqa: BLE001
        paths.append(None)
    try:
        from shared.catalog_text_service import peek_catalog_text_service
        service = peek_catalog_text_service()
        paths.append(service.db_path if service is not None else None)
    except Exception:  # noqa: BLE001
        paths.append(None)
    return paths


def watched_paths() -> List[Optional[str]]:
    """Every file whose replacement changes what an API search answers: the main index (its
    commit file and its format marker), the editions generation (its index's commit file and its
    meta) and the sidecars. Research workers open these afresh for each search, so they can
    change under a running web process; what is loaded once into the process is covered by the
    epoch instead."""
    from shared.editions_indexer import DB_DIRNAME, META_FILENAME, default_generation_dir
    from shared.index_format import INDEX_FORMAT_FILE
    from web.state import state
    main = _main_index_dir()
    # The generation the web process's own engine opened, else the one research workers open.
    editions = getattr(state.searcher, '_editions_dir', None) or default_generation_dir()
    return [os.path.join(main, 'meta.json'), os.path.join(main, INDEX_FORMAT_FILE),
            os.path.join(editions, DB_DIRNAME, 'meta.json'), os.path.join(editions, META_FILENAME),
            *_sidecar_paths()]


def generation_token() -> str:
    """A short hash of the process epoch and each watched file's (mtime, size): equal tokens mean
    the same index, editions and sidecars in the same process. A handful of stat calls."""
    h = hashlib.sha256(_EPOCH.encode('ascii'))
    for path in watched_paths():
        try:
            st = os.stat(path) if path else None
            part = f'{path}|{st.st_mtime_ns}|{st.st_size}' if st else f'{path}|absent'
        except OSError:
            part = f'{path}|absent'
        h.update(part.encode('utf-8', 'surrogateescape'))
        h.update(b'\0')
    return h.hexdigest()[:16]


# --- The cache ---------------------------------------------------------------------------------

@dataclass
class CachedSearch:
    """One complete search: its first ``len(items)`` items serialized, the rest counted.

    *warnings* are the run's own (a cut-off, the editions skipped, a downgrade): never a
    request's, which two requests for the same search can differ in. A response puts its own
    request's warnings at *request_at* among them (web/search_paging.py::respond)."""
    items: List[bytes]
    total: int
    warnings: list
    cascade_meta: Optional[dict] = None
    request_at: int = 0
    stored_at: float = 0.0
    size: int = field(default=0, compare=False)

    def covers(self, end: int) -> bool:
        """Does it hold every item before position *end* (or every item there is)?"""
        return len(self.items) >= min(end, self.total)


def entry_size(items: List[bytes]) -> int:
    return _ENTRY_OVERHEAD + sum(len(b) + _ITEM_OVERHEAD for b in items)


class ResultCache:
    """Bounded by entries, by bytes and by age; least recently used out first. Thread-safe."""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: 'OrderedDict[tuple, CachedSearch]' = OrderedDict()
        self._bytes = 0

    def get(self, key: str, generation: str) -> Optional[CachedSearch]:
        ttl = ttl_seconds()
        with self._lock:
            entry = self._entries.get((key, generation))
            if entry is None:
                return None
            if ttl <= 0 or self._clock() - entry.stored_at > ttl:
                self._drop((key, generation))
                return None
            self._entries.move_to_end((key, generation))
            return entry

    def put(self, key: str, generation: str, entry: CachedSearch) -> bool:
        """Store *entry*; False when the cache is off or the entry is too large to keep."""
        if ttl_seconds() <= 0:
            return False
        limit, count = max_bytes(), max_entries()
        entry.size = entry_size(entry.items)
        if count <= 0 or entry.size > limit // 8:
            return False
        entry.stored_at = self._clock()
        with self._lock:
            # Another generation's entries can never be read again.
            for stale in [k for k in self._entries if k[1] != generation]:
                self._drop(stale)
            self._drop((key, generation))
            self._entries[(key, generation)] = entry
            self._bytes += entry.size
            while self._entries and (self._bytes > limit or len(self._entries) > count):
                self._drop(next(iter(self._entries)))
        return True

    def _drop(self, k) -> None:
        entry = self._entries.pop(k, None)
        if entry is not None:
            self._bytes -= entry.size

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._bytes = 0

    @property
    def bytes_used(self) -> int:
        return self._bytes

    def __len__(self) -> int:
        return len(self._entries)


#: The process's cache of /api/search results.
search_cache = ResultCache()
