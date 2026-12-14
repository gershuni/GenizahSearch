# -*- coding: utf-8 -*-
"""The manuscript sitemaps, built once per catalogue, and the cache headers of the crawler files.

``/sitemap.xml`` lists ``/sitemap-manuscripts-<n>.xml``, 20,000 manuscripts each (web/api.py):
each manuscript's ``/browse?sys_id=`` address and its Hebrew one (``&lang=he``), every entry with
the ``xhtml:link`` alternates of both (``web/language_address.py::sitemap_url``), so 40,000
entries a file, under the sitemap protocol's 50,000. The index leaves out the files whose
manuscripts the released records files list instead (``chunks_listed``,
web/manuscript_indexing.py::records_cover); those files are still served. Until 2026-12 each chunk was rebuilt as one string on every request, and the
sorted id list was kept as soon as the catalogue held any row: the catalogue is read in the
background (``MetadataManager.start_background_loading``), so a sitemap asked for during that
read kept a partial list until the next restart.

- ``SitemapIds.ids`` is the sorted system numbers once the catalogue has been read to the end
  (``catalogue_loaded``), kept from then on; before, an empty list, kept for nothing, so the
  index lists no manuscript chunk rather than part of them.
- ``SitemapIds.chunk`` builds a chunk once and keeps it gzip-compressed (about a tenth of its
  size: the corpus's chunks are some 30 MB as text); ``chunk_response`` sends the compressed
  bytes to a client that accepts gzip (every crawler does) and the text to one that does not.
- The crawler files say how long they may be kept: ``SITEMAP_CACHE_CONTROL`` (a day; the
  catalogue is read once, at start), ``ROBOTS_CACHE_CONTROL`` (an hour; the robots rules and
  llms.txt follow the code and its switches), and ``no-store`` while the catalogue is still
  being read.

No ``<lastmod>``: neither ``libraries.csv`` nor any sidecar records when a manuscript's page last
changed, and a date that is not true is worse than none.
"""
from __future__ import annotations

import gzip
import threading
from typing import Optional

from fastapi.responses import Response

from web.language_address import sitemap_url, urlset_open

SITE_URL = 'https://genizahsearch.com'
# Manuscripts per chunk: two entries each (English and Hebrew), so 40,000 <url> a file.
CHUNK_SIZE = 20000
SITEMAP_CACHE_CONTROL = 'public, max-age=86400'
ROBOTS_CACHE_CONTROL = 'public, max-age=3600'
LOADING_CACHE_CONTROL = 'no-store'
XML = 'application/xml'
_EMPTY = ('<?xml version="1.0" encoding="UTF-8"?>\n'
          '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n</urlset>\n')


def _loaded(meta_mgr) -> bool:
    check = getattr(meta_mgr, 'catalogue_loaded', None)
    try:
        return bool(callable(check) and check())
    except Exception:
        return False


def chunk_xml(page_ids) -> str:
    """One manuscript sitemap: each manuscript's English and Hebrew address, with the alternates
    of both (monthly, priority 0.5)."""
    extra = '    <changefreq>monthly</changefreq>\n    <priority>0.5</priority>\n'
    urls = [sitemap_url(f'/browse?sys_id={sys_id}', extra) for sys_id in page_ids]
    return urlset_open() + '\n'.join(urls) + '\n</urlset>\n'



class SitemapIds:
    """The sorted system numbers and the built chunks of one catalogue."""

    def __init__(self):
        self._ids: Optional[list] = None
        self._chunks: dict[int, bytes] = {}
        self._lock = threading.Lock()

    def ids(self, meta_mgr) -> list:
        """Every system number of the catalogue, sorted; [] until it has been read to the end."""
        if self._ids is not None:
            return self._ids
        if not _loaded(meta_mgr):
            return []
        try:
            ids = sorted(meta_mgr.csv_bank.keys())
        except Exception:
            return []   # the catalogue cannot be asked: nothing kept, asked again next time
        if ids:
            with self._lock:
                if self._ids is None:
                    self._ids = ids
            return self._ids
        return ids

    def ready(self) -> bool:
        return self._ids is not None

    def chunk(self, meta_mgr, number: int) -> Optional[bytes]:
        """Chunk ``number`` gzip-compressed, built once; None when there is no such chunk."""
        ids = self.ids(meta_mgr)
        page_ids = ids[number * CHUNK_SIZE:(number + 1) * CHUNK_SIZE] if number >= 0 else []
        if not page_ids:
            return None
        kept = self._chunks.get(number)
        if kept is None:
            kept = gzip.compress(chunk_xml(page_ids).encode('utf-8'), compresslevel=6, mtime=0)
            with self._lock:
                kept = self._chunks.setdefault(number, kept)
        return kept


def chunks_listed(total: int, covered: int = 0) -> range:
    """The chunks the sitemap index lists, of a catalogue of *total* manuscripts: every chunk but
    those whose manuscripts are all among the first *covered* (web/manuscript_indexing.py::
    records_cover: listed by the records files instead). The files left out are still served.
    *total* is the length of the one id list the request read (``SitemapIds.ids``): read the
    catalogue once, since it may finish loading between two reads."""
    count = (total + CHUNK_SIZE - 1) // CHUNK_SIZE
    first = count if covered >= total else max(0, covered) // CHUNK_SIZE
    return range(first, count)


def accepts_gzip(accept_encoding: Optional[str]) -> bool:
    """Whether ``Accept-Encoding`` allows gzip. The whole header is read: an explicit ``gzip``
    entry decides, in whatever order it comes (``*;q=1, gzip;q=0`` refuses it); only without one
    does ``*`` decide. A q of 0 refuses; no header, none."""
    explicit = wildcard = None
    for part in (accept_encoding or '').split(','):
        name, _, params = part.strip().partition(';')
        name = name.strip().lower()
        if name not in ('gzip', '*'):
            continue
        q = 1.0
        for param in params.split(';'):
            key, _, value = param.strip().partition('=')
            if key.strip().lower() == 'q':
                try:
                    q = float(value)
                except ValueError:
                    q = 0.0
        if name == 'gzip':
            explicit = q if explicit is None else max(explicit, q)
        else:
            wildcard = q if wildcard is None else max(wildcard, q)
    chosen = explicit if explicit is not None else wildcard
    return chosen is not None and chosen > 0


def chunk_response(compressed: Optional[bytes], accept_encoding: Optional[str], ready: bool) -> Response:
    """A chunk's response: the kept gzip bytes as they are, or their text; an empty one without them."""
    cache = SITEMAP_CACHE_CONTROL if ready else LOADING_CACHE_CONTROL
    if compressed is None:
        return Response(content=_EMPTY, media_type=XML, headers={'Cache-Control': cache})
    headers = {'Cache-Control': cache, 'Vary': 'Accept-Encoding'}
    if accepts_gzip(accept_encoding):
        # Content-Encoding set: the server's gzip middleware passes it on unchanged.
        return Response(content=compressed, media_type=XML, headers={**headers, 'Content-Encoding': 'gzip'})
    return Response(content=gzip.decompress(compressed), media_type=XML, headers=headers)
