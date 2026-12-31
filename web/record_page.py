# -*- coding: utf-8 -*-
"""The plain record page: ``/manuscript/<sys_id>`` and ``/manuscript?shelfmark=<text>``.

AI traffic PR 3a. One agent made about 3,000 requests to find one manuscript and its
description: Browse needs JavaScript, and nothing on the site said that the catalogue has no
date for that fragment. These pages are ordinary HTML with no JavaScript: every fact is visible
text, so a browser, a plain fetcher and a text extractor all get it.

- **Nothing blocking on the event loop, nothing unbounded.** Both routes are ``async``; every
  blocking call (the shelfmark resolver, each sidecar read) goes through ``RecordPool``, whose
  place is given back only when the call really ends (the rule of shared/browse_service.py).
  One deadline covers the whole record, the wait for a place included; a part that is late or
  finds no place says "Could not be read just now".
- **The catalogue must be read to the end** (``MetadataManager.catalogue_loaded``): until then
  both routes answer 503 with Retry-After, never a false 404.
- **A shelfmark lookup says how it matched** (``web/services.py::resolve_shelfmark``). One
  manuscript redirects to its record; several are listed; a similar shelfmark is listed under
  "No manuscript has exactly this shelfmark", never opened.
- **Limits:** the manuscript-details counters, shared with the details route
  (web/manuscript_limits.py), per caller address (``_resolve_rate_limit_key``), charged once.
  ``SEARCH_API_MODE`` does not apply: it switches the API off, and these are pages.
- **Not cached, not indexed, no session:** ``Cache-Control: no-store``, ``noindex``
  (also web/crawler_visibility.py), and session-free in web/framework_patches.py. robots.txt
  allows the paths only to the fetchers that act on a person's request. The record and the
  whole text's page are indexed only where web/manuscript_indexing.py finds every source
  shown credited (its name, its link, its licence where recorded), behind
  MANUSCRIPT_INDEXING_ENABLED (default off).
- **Every value is escaped** with ``html.escape``, catalogue text included.

The record itself is assembled by shared/manuscript_record.py (pure data). Each transcribed
page in its list links to that page's own page with its text, ``/manuscript/<sys_id>/page/<uid>``
(web/transcription_page.py, PR 3e), whose route ``register_record_routes`` also registers.
"""
from __future__ import annotations

import asyncio
import collections
import html
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Optional
from urllib.parse import quote, urlencode

from fastapi import Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from shared import manuscript_record
from shared.api_errors import APIError
from shared.manuscript_details import SECTIONS
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.api_near_misses import register_record_guesses, shelfmark_in_path
from web.state import state
from web.verbatim import ATTR as VERBATIM_ATTR

logger = logging.getLogger(__name__)

RECORD_PATH = '/manuscript'
SITE_URL = 'https://genizahsearch.com'
MCP_URL = SITE_URL + '/mcp'
NLI_IIIF = 'https://iiif.nli.org.il/IIIFv21'

# Where each part comes from, and that each is a copy (approved 2026-11-28).
NLI_CATALOGUE_LINE = ("From the National Library of Israel's catalogue: the system number, "
                      "shelfmark, call numbers and title.")
FGP_CATALOGUE_LINE = "From the Friedberg Genizah Project's catalogue database."
COPIES_NOTE = ('These are copies, each made at its own time, and a source may have changed since. '
               'For the current record, check the source itself: the National Library of Israel, '
               'the Friedberg Genizah Project or the Princeton Geniza Project.')
# NLI's MARC address answered "Identifier does not exist in repository" for 3 of 5 Oxford
# manuscripts checked, and for none of 18 others (2026-11-28): no MARC link for Oxford.
NO_NLI_MARC_LIBRARIES = frozenset({'Oxford'})

# One deadline for the whole record, the wait for a place in the pool included.
RECORD_DEADLINE_SECONDS = 1.0
# The shelfmark lookup is one call that passes over the whole index (115-190 ms warm).
LOOKUP_DEADLINE_SECONDS = 2.0
# Places in the pool: calls running at once across every request. A record has ten parts,
# an Oxford one eleven.
POOL_PLACES = 11
LOADING_RETRY_AFTER = '10'
BUSY_RETRY_AFTER = '5'
MAX_SHELFMARK_LENGTH = 300

NOINDEX = 'noindex, noarchive'
UNREAD = 'Could not be read just now.'


def esc(value) -> str:
    return html.escape('' if value is None else str(value), quote=True)


def mcp_enabled() -> bool:
    from web import feature_flags
    return bool(feature_flags.MCP_ENABLED)


# ---------------------------------------------------------------- the bounded pool

class PartUnread(Exception):
    """A call that gave no answer in time: ``reason`` is 'no_place' (no place came free
    before the deadline; the call never ran) or 'late' (it ran, and still runs)."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _hand_over(future) -> None:
    if not future.done():
        future.set_result(True)


class RecordPool:
    """A small pool of threads with bounded admission, for the record page's blocking calls.

    A call takes a place before it is submitted and gives it back only when the call really
    ends (from the executor future's done-callback), never when its caller stops waiting:
    a timed-out call still occupies its thread, so its place stays taken (the rule of
    shared/browse_service.py::_wrap_with_timeout). The wait for a place counts against the
    caller's deadline. Places are counted under a thread lock and handed to waiters on their
    own event loop, so the pool serves any loop.
    """

    def __init__(self, places: int = POOL_PLACES):
        self.places = max(1, int(places))
        self._executor = ThreadPoolExecutor(max_workers=self.places, thread_name_prefix='record-page')
        self._lock = threading.Lock()
        self._in_use = 0
        self._waiters = collections.deque()

    @property
    def running(self) -> int:
        """Places taken: calls submitted and not yet ended."""
        with self._lock:
            return self._in_use

    def _release(self) -> None:
        with self._lock:
            while self._waiters:
                loop, future = self._waiters.popleft()
                try:
                    loop.call_soon_threadsafe(_hand_over, future)
                    return  # the place passes to that waiter
                except RuntimeError:
                    continue  # its loop has closed: try the next one
            self._in_use -= 1

    async def _acquire(self, deadline: float) -> None:
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._in_use < self.places and not self._waiters:
                self._in_use += 1
                return
            future = loop.create_future()
            entry = (loop, future)
            self._waiters.append(entry)
        try:
            await asyncio.wait_for(future, max(0.0, deadline - time.monotonic()))
        except BaseException:
            with self._lock:
                try:
                    self._waiters.remove(entry)
                    handed = False
                except ValueError:
                    handed = True   # a place was handed over as the wait ended
            if handed:
                self._release()
            raise

    async def call(self, func, *args, deadline: float):
        """``func(*args)`` on the pool, answered by ``deadline`` (time.monotonic) or not at all:
        raises PartUnread('no_place') or PartUnread('late'); the call's own errors pass through."""
        try:
            await self._acquire(deadline)
        except asyncio.TimeoutError:
            raise PartUnread('no_place') from None
        try:
            future = self._executor.submit(func, *args)
        except BaseException:
            self._release()
            raise
        future.add_done_callback(lambda _done: self._release())
        try:
            return await asyncio.wait_for(asyncio.wrap_future(future), max(0.0, deadline - time.monotonic()))
        except asyncio.TimeoutError:
            raise PartUnread('late') from None

    def shutdown(self) -> None:
        self._executor.shutdown(wait=False, cancel_futures=True)


_default_pool: Optional[RecordPool] = None
_default_pool_lock = threading.Lock()


def default_pool() -> RecordPool:
    global _default_pool
    with _default_pool_lock:
        if _default_pool is None:
            _default_pool = RecordPool()
        return _default_pool


async def read_parts(calls: dict, pool: RecordPool, deadline: float) -> dict:
    """{name: Part} for {name: call}, every call on *pool* under one *deadline*."""
    async def one(name, call):
        try:
            return manuscript_record.Part(name, True, await pool.call(call, deadline=deadline))
        except PartUnread as exc:
            logger.info('record part %s not read: %s', name, exc.reason)
        except manuscript_record.SourceUnavailable as exc:
            logger.debug('record part %s: source not open (%s)', name, exc)
        except Exception as exc:
            logger.warning('record part %s could not be read: %s: %s', name, type(exc).__name__, exc)
        return manuscript_record.Part(name, False)

    found = await asyncio.gather(*(one(name, call) for name, call in calls.items()))
    return {part.name: part for part in found}


# ---------------------------------------------------------------- the HTML

_STYLE = ('body{font-family:system-ui,sans-serif;max-width:52rem;margin:0 auto;padding:1rem;'
          'line-height:1.5;color:#1a1a1a;background:#fff}'
          'dt{font-weight:600;margin-top:.4rem}dd{margin-left:1.5rem}'
          'blockquote{white-space:pre-line;margin:.5rem 0 .5rem 1rem;padding-left:.8rem;'
          'border-left:3px solid #ccc}'
          '.text{white-space:pre-wrap;font-size:1.15rem;margin:.5rem 0}'
          # The text's own block: it takes its direction from the text (Hebrew right-aligned)
          # and is as wide as its longest line, so it stays under its heading.
          '.text bdi{display:block;width:fit-content;max-width:100%}'
          # Addresses and locators are long unbroken strings: they break rather than widen
          # the page on a phone.
          'a,code{overflow-wrap:anywhere}'
          '@media (prefers-color-scheme:dark){body{color:#e8e8e8;background:#161616}a{color:#8ab4f8}}')


def _page(title: str, body: str, *, status: int = 200, canonical: Optional[str] = None,
          headers: Optional[dict] = None, indexable: bool = False) -> HTMLResponse:
    """*indexable*: web/manuscript_indexing.py decided the page may be indexed; it then says
    ``noarchive`` alone, in its meta tag and its header. Every other page says ``noindex``."""
    from web.manuscript_indexing import INDEXABLE_ROBOTS
    head = ['<!doctype html>', '<html lang="en">', '<head>', '<meta charset="utf-8">',
            '<meta name="viewport" content="width=device-width, initial-scale=1">',
            f'<meta name="robots" content="{INDEXABLE_ROBOTS if indexable else "noindex"}">',
            f'<title>{esc(title)} | Dicta Genizah Search</title>']
    if canonical:
        head.append(f'<link rel="canonical" href="{esc(canonical)}">')
    head.append(f'<style>{_STYLE}</style>')
    document = '\n'.join(head + ['</head>', '<body>', body, '</body>', '</html>', ''])
    robots = INDEXABLE_ROBOTS if indexable else NOINDEX
    return HTMLResponse(document, status_code=status,
                        headers={'Cache-Control': 'no-store', 'X-Robots-Tag': robots, **(headers or {})})


def _link(href: str, text: str) -> str:
    return f'<a href="{esc(href)}">{esc(text)}</a>'


def _external(url) -> str:
    """A link for an http(s) address from the data; any other address as plain text."""
    text = str(url or '').strip()
    if text.lower().startswith(('https://', 'http://')):
        return _link(text, text)
    return esc(text)


def _dl(items) -> str:
    rows = [f'<dt>{esc(label)}</dt><dd><bdi>{value}</bdi></dd>' for label, value in items if value]
    return '<dl>' + ''.join(rows) + '</dl>' if rows else ''


def _text(value) -> str:
    """Catalogue text, escaped, its line breaks kept (the blocks show them)."""
    return esc(str(value or '').replace('\r\n', '\n').replace('\r', '\n').strip())


def _library(code: str) -> str:
    if not code:
        return ''
    from shared.browse_map_utils import get_library_display
    name = get_library_display(code, short=False, lang='en') or ''
    return f'{name} ({code})' if name and name != code else code


def _browse_href(sys_id: str) -> str:
    return '/browse?' + urlencode({'sys_id': sys_id})


def _record_href(sys_id: str) -> str:
    return f'{RECORD_PATH}/{quote(sys_id, safe="")}'


def page_label(p_num, volume) -> str:
    """'Page 1, volume IE168653005': one transcribed page, as the record lists it."""
    return f'Page {p_num}' + (f', volume {volume}' if volume else '')


def page_browse_href(sys_id: str, page: dict) -> str:
    """Browse's address for one page of the page list (``manuscript_record.read_pages``)."""
    params = {'sys_id': sys_id}
    if page['image_id']:
        params['fl_id'] = page['image_id']
    if page['volume']:
        params['volume_ie'] = page['volume']
    if page['p_num'] is not None:
        params['page'] = page['p_num']
    return '/browse?' + urlencode(params)


def _site(key: str) -> str:
    """A source's own site as its credit links it (web/manuscript_indexing.py::CREDITS)."""
    from web.manuscript_indexing import CREDITS
    return CREDITS[key].link


def _fgp_line() -> str:
    # class="credit": the attribution web/manuscript_indexing.py reads, never the data around it.
    site = _site('fjms_catalogue')
    return f'<p class="credit">{esc(FGP_CATALOGUE_LINE)} {_link(site, site)}</p>'


def identifiers_line(sys_id: str) -> str:
    """Where a page that shows only the shelfmark and system number has them from (the whole
    text's page): NLI's catalogue, with the manuscript's record there. Nothing for a synthetic
    number: NLI has no record of it."""
    from shared.fragment_details import ktiv_url
    url = ktiv_url(sys_id)
    if not url:
        return ''
    return ('<p class="credit">The shelfmark and system number are from the National Library of '
            f'Israel&#39;s catalogue. Its current record there: {_external(url)}</p>')


def source_note(key: str, credit) -> str:
    """A scholarly text's project and its site, for a credit that names neither or does not
    link it (a translation's heading names its language, an FGP credit its editor): ''
    when the credit already gives both. In the credit's own marked element."""
    from web.manuscript_indexing import CREDITS
    entry = CREDITS[key]
    said = ' '.join([credit.heading, *credit.citation_lines])
    if entry.name in said and entry.link in said:
        return ''
    return f'{esc(entry.name)}: {_link(entry.link, entry.link)}'


def _nli_catalogue_line(sys_id: str) -> str:
    """The identification's source, with the manuscript's current record in NLI's catalogue.
    Nothing for a synthetic number (metadata only): NLI has no record of it."""
    from shared.fragment_details import ktiv_url
    from shared.synthetic_sys_id import is_synthetic_sys_id
    if is_synthetic_sys_id(sys_id):
        return ''
    url = ktiv_url(sys_id)
    return (f'<p class="credit">{esc(NLI_CATALOGUE_LINE)}'
            + (f' Its current record there: {_external(url)}' if url else '') + '</p>')


def _unread_block(label: str = '') -> str:
    return f'<p>{esc(label + ": ") if label else ""}{UNREAD}</p>'


def _domains_html(part) -> str:
    out = ['<section id="domains"><h2>Domains</h2>', _fgp_line()]
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>No domain is recorded.</p>')
    else:
        items = []
        for row in part.value:
            name = row.get('domain') or row.get('domain_heb') or ''
            parent = row.get('parent_domain') or row.get('parent_domain_heb')
            items.append(f'<li><bdi>{esc(name)}</bdi>'
                         + (f' (under <bdi>{esc(parent)}</bdi>)' if parent else '') + '</li>')
        out.append('<ul>' + ''.join(items) + '</ul>')
    out.append('</section>')
    return ''.join(out)


_RECORD_FIELDS = (
    ('Title', 'title'), ('Hebrew title', 'title_heb'), ('Genizah title', 'genizah_title_eng'),
    ('Genizah title (Hebrew)', 'genizah_title_org'), ('Author', 'author_text'),
    ('Date of copying', 'copy_date'), ('Place of copying', 'copy_place'),
    ('Contents', 'textual_frame_eng'), ('Contents (Hebrew)', 'textual_frame_heb'),
    ('Leaves', 'num_folio'), ('Bifolia', 'num_bifolio'), ('Columns', 'num_column'), ('Lines', 'num_row'),
)


def _catalogue_html(part) -> str:
    out = ['<section id="catalogue"><h2>Catalogue records</h2>', _fgp_line()]
    if not part.read:
        out.append(_unread_block())
        out.append('</section>')
        return ''.join(out)
    detail = part.value or {}
    if not detail.get('records'):
        # The date sentences speak of the catalogue records' own fields, so none is said here.
        if not any(detail.get(name) for name in ('fields', 'sizes', 'free_descriptions', 'full_texts',
                                                  'textual_frames', 'running_titles')):
            out.append('<p>The local catalogue holds no record of this manuscript.</p>')
    else:
        no_date, no_place = manuscript_record.copying_gaps(detail)
        if no_date:
            out.append('<p>The catalogue records give no date of copying.</p>')
        if no_place:
            out.append('<p>The catalogue records give no place of copying.</p>')
    for unit in manuscript_record.catalogue_units(detail):
        record = unit['record'] or {}
        source = record.get('source_name') or record.get('source_name_heb')
        heading = f'Record from: {source}' if source else 'Record (its source is not named)'
        items = [(label, esc(manuscript_record.number_text(record.get(key))))
                 for label, key in _RECORD_FIELDS]
        for label, values in unit['fields'].items():
            items.append((label, esc('; '.join(str(v) for v in values))))
        sizes = [manuscript_record.size_text(size) for size in unit['sizes']]
        items.append(('Dimensions', esc('; '.join(s for s in sizes if s))))
        frames = [frame.get('eng') or frame.get('heb') for frame in unit['frames']]
        items.append(('Passages', esc('; '.join(f for f in frames if f))))
        titles = [t.get('running_title') for t in unit['running_titles']]
        items.append(('Running titles', esc('; '.join(t for t in titles if t))))
        items.append(('Mentions', esc('; '.join(m['mention'] for m in unit['mentions'] if m.get('mention')))))
        out.append(f'<h3>{esc(heading)}</h3>' + (_dl(items) or '<p>No details in this record.</p>'))
    out.append('</section>')
    descriptions = detail.get('free_descriptions') or []
    if descriptions:
        out.append('<section id="descriptions"><h2>Descriptions</h2>' + _fgp_line())
        for item in descriptions:
            source = item.get('source_name') or item.get('source_name_heb')
            out.append(f'<blockquote><bdi>{_text(item.get("text"))}</bdi></blockquote>'
                       + (f'<p>Source: <bdi>{esc(source)}</bdi></p>' if source else ''))
        out.append('</section>')
    full_texts = detail.get('full_texts') or []
    if full_texts:
        out.append('<section id="full-texts"><h2>Full catalogue texts</h2>' + _fgp_line())
        for item in full_texts:
            out.append(f'<blockquote><bdi>{_text(item.get("text"))}</bdi></blockquote>')
        out.append('</section>')
    return ''.join(out)


def _catalogue_refs_html(part) -> str:
    """The manuscript's numbers in the printed catalogues, each with its catalogue."""
    out = ['<section id="catalogue-references"><h2>Catalogue references</h2>', _fgp_line()]
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>No number in a printed catalogue is recorded.</p>')
    else:
        items = []
        for ref in part.value:
            name = ref.get('cat_acronym') or ref.get('catalog_title') or ''
            line = f'<bdi>{esc(name)}</bdi>' + (f' {esc(ref["catalog_entry"])}' if ref.get('catalog_entry') else '')
            work = ', '.join(str(v).strip() for v in (ref.get('catalog_author'), ref.get('catalog_title'))
                             if v and str(v).strip() and v != name)
            item = f'<li>{line}' + (f': <bdi>{esc(work)}</bdi>' if work else '') + '</li>'
            if item not in items:
                items.append(item)
        out.append('<ul>' + ''.join(items) + '</ul>')
    out.append('</section>')
    return ''.join(out)


NEUBAUER_COWLEY = 'Neubauer - Cowley'


def _oxford_part_html(sys_id: str, shelfmark: str, part, refs_part) -> str:
    """An Oxford leaf's part in the Bodleian's catalogue (``manuscript_record.read_oxford_part``):
    which leaf of which volume the record is, the part that leaf belongs to with the
    catalogue's description of it, its Neubauer - Cowley number, and the part's leaves."""
    out = ['<section id="oxford-part"><h2>Its part in the Bodleian catalogue</h2>',
           '<p class="credit">From the Bodleian Libraries&#39; catalogue of its Genizah fragments. There each '
           'leaf of a volume has its own shelfmark, and a text that runs over several leaves is '
           f'described once, as a part of the volume. {_link(_site("bodleian_catalogue"), _site("bodleian_catalogue"))}</p>']
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>The catalogue data here assigns this leaf to no part.</p>')
    else:
        found = part.value
        name = (f'{found["volume"]}, part {found["number"]}' if found['number'] else found['part_id'])
        if found['leaf']:
            out.append(f'<p><bdi>{esc(shelfmark)}</bdi> is leaf {esc(found["leaf"])} of the volume '
                       f'<bdi>{esc(found["volume"])}</bdi>. It belongs to this part:</p>')
        numbers = []
        if refs_part.read:
            numbers = [str(ref['catalog_entry']).strip() for ref in refs_part.value or []
                       if ref.get('cat_acronym') == NEUBAUER_COWLEY and ref.get('catalog_entry')]
        out.append(_dl([
            ('Part', esc(name)),
            ('Title of the part', esc(found['title'])),
            ('Contents of the part', _text(found['contents'])),
            ('Languages', esc(found['languages'])),
            ('Provenance', _text(found['provenance'])),
            ('Number in the Neubauer - Cowley catalogue', esc('; '.join(dict.fromkeys(numbers)))),
            ('The part in the Bodleian catalogue', _external(found['link'])),
        ]))
        leaves = found['leaves']
        if len(leaves) > 1:
            links = [f'<bdi>{esc(leaf["shelfmark"] or leaf["sys_id"])}</bdi> (this manuscript)'
                     if leaf['sys_id'] == sys_id
                     else _link(_record_href(leaf['sys_id']), leaf['shelfmark'] or leaf['sys_id'])
                     for leaf in leaves]
            out.append(f'<p>The part has {len(leaves)} leaves with a record here, in leaf order: '
                       + ', '.join(links) + '.</p>')
        elif leaves:
            out.append('<p>This is the only leaf of the part with a record here.</p>')
    out.append('</section>')
    return ''.join(out)


def fragment_html(fragment: dict, sys_id: str) -> str:
    """One fragment of a PGP document: its shelfmark, linked to its record when the catalogue
    here has one; the manuscript the page is about is marked, not linked."""
    name = f'<bdi>{esc(fragment.get("shelfmark") or fragment.get("sys_id"))}</bdi>'
    other = fragment.get('sys_id')
    if other == sys_id:
        return name + ' (this manuscript)'
    if other and catalogue_row(other) is not None:
        return f'<a href="{esc(_record_href(other))}">{name}</a>'
    return name


def _bibliography_html(part) -> str:
    out = ['<section id="bibliography"><h2>Bibliography</h2>', _fgp_line()]
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>The local catalogue lists no bibliography for this manuscript.</p>')
    else:
        rows = [manuscript_record.citation_text(row) for row in part.value]
        out.append('<ol>' + ''.join(f'<li><bdi>{esc(r)}</bdi></li>' for r in rows if r) + '</ol>')
    out.append('</section>')
    return ''.join(out)


def _document_html(sys_id: str, part) -> str:
    out = ['<section id="document"><h2>Document (Princeton Geniza Project)</h2>']
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>No Princeton Geniza Project document is linked to this manuscript.</p>')
    else:
        doc = part.value
        fragments = doc.get('fragments') or []
        if len(fragments) > 1:
            # A join: the document, and the edition of its text, is of all of them together.
            out.append(f'<p>The document is made of {len(fragments)} fragments: '
                       + ' + '.join(fragment_html(fragment, sys_id) for fragment in fragments)
                       + '. Its description and the edition of its text are of the whole '
                         'document, not of this fragment alone.</p>')
        site = _site('pgp_document')
        out.append(f'<p class="credit">From the Princeton Geniza Project: {_link(site, site)}</p>')
        out.append(_dl([
            ('Document type', esc(doc.get('document_type'))),
            ('Document date', esc(doc.get('doc_date_original'))),
            ('Document date (standard form)', esc(doc.get('doc_date_standard'))),
            ('Inferred date', esc(doc.get('inferred_date_display'))),
            ('Description', _text(doc.get('description'))),
            ('On the Princeton Geniza Project', _external(doc.get('pgp_url'))),
        ]))
    out.append('</section>')
    return ''.join(out)


_URL_RE = re.compile(r'https?://[^\s<>"]+')


def _linked_text(text: str) -> str:
    """Text escaped, with each http(s) address in it made a link."""
    out, last = [], 0
    for match in _URL_RE.finditer(text):
        out.append(esc(text[last:match.start()]))
        out.append(_link(match.group(0), match.group(0)))
        last = match.end()
    out.append(esc(text[last:]))
    return ''.join(out)


def licence_html(credit) -> str:
    """The licence line under a credit of the automatic transcriptions (``credits_midrash``):
    the licence they are released under, named and linked (shared/export_utils.py). Nothing
    for any other credit: the repository records no licence for an edition or translation."""
    if not getattr(credit, 'credits_midrash', False):
        return ''
    from shared.export_utils import MIDRASH_LICENCE_NAME, MIDRASH_LICENCE_URL
    return f'<p>Licence: {esc(MIDRASH_LICENCE_NAME)}, {_link(MIDRASH_LICENCE_URL, MIDRASH_LICENCE_URL)}</p>'


def _credit_html(credit) -> str:
    """A credit as shared/transcription_credits.py gives it: its heading, then its citation
    rows unchanged (they are cited as published, never reflowed or translated), then its
    licence where one is recorded (``licence_html``); all inside the attribution marker."""
    return (f'<div class="credit"><p><strong>{esc(credit.heading)}</strong></p>'
            + ''.join(f'<p>{_linked_text(line)}</p>' for line in credit.citation_lines)
            + licence_html(credit) + '</div>')


def _edition_line(row: dict, provider: str) -> str:
    credit = manuscript_record.edition_credit(row, provider)
    where = row.get('page_info') or row.get('folio_label')
    # The credit (heading, citation, source) marked as attribution; its place is the source's data.
    line = f'<span class="credit"><strong>{esc(credit.heading)}</strong></span>' + (f' [{esc(where)}]' if where else '')
    cited = ''
    if credit.citation_lines:
        cited += ': <bdi>' + '; '.join(_linked_text(c) for c in credit.citation_lines) + '</bdi>'
    if row.get('source_url'):
        cited += '; source: ' + _external(row['source_url'])
    note = source_note('pgp_editions' if provider == 'pgp' else 'fgp_editions', credit)
    if note:
        cited += ('; ' if cited else ': ') + note
    if cited:
        line += f'<span class="credit">{cited}</span>'
    return f'<li>{line}</li>'


def _whole_text_href(sys_id: str) -> str:
    from web.transcription_page import manuscript_text_href
    return manuscript_text_href(sys_id)


def _editions_html(sys_id: str, pgp, fgp) -> str:
    out = ['<section id="editions"><h2>Editions and translations</h2>']
    items = []
    for part, provider, label in ((pgp, 'pgp', 'Princeton Geniza Project editions'),
                                  (fgp, 'fgp', 'Other editions on this site')):
        if not part.read:
            out.append(_unread_block(label))
        else:
            items.extend(_edition_line(row, provider) for row in part.value or [])
    if items:
        whole = _whole_text_href(sys_id)
        out.append('<p>Scholarly editions and translations of this manuscript&#39;s text, each with '
                   f'its credit. Their texts: {_link(whole, whole)}</p><ul>' + ''.join(items) + '</ul>')
    elif pgp.read and fgp.read:
        out.append('<p>No edition or translation is recorded.</p>')
    out.append('</section>')
    return ''.join(out)


def _pages_html(sys_id: str, part, library_code: str = '') -> str:
    out = ['<section id="pages"><h2>Transcribed pages</h2>']
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>No transcribed pages in the search index.</p>')
    else:
        pages = part.value
        count = len(pages)
        whole = _whole_text_href(sys_id)
        out.append(f'<p>{count} transcribed {"page" if count == 1 else "pages"} in the search index. '
                   'Each locator names its page; Browse shows its text and image. '
                   f'The whole text on one page: {_link(whole, whole)}</p><ol>')
        from web.transcription_page import addressable, page_href, page_image_href
        volumes = {page['volume'] for page in pages}
        for page in pages:
            line = (esc(page_label(page['p_num'], page['volume']))
                    + f'; locator <code>{esc(page["uid"])}</code>; ')
            # Its own page with its text (PR 3e), for a locator that page takes.
            if addressable(page['uid']):
                line += _link(page_href(sys_id, page['uid']), 'its text') + '; '
            line += _link(page_browse_href(sys_id, page), 'on Browse')
            # The image at the place the locator names, never by its FL id (page_image_href).
            image = page_image_href(sys_id, page['uid'], library=library_code, volumes=volumes)
            if image:
                line += '; ' + _link(image, 'its image')
            out.append(f'<li>{line}</li>')
        out.append('</ol>')
        # The index's texts are the automatic transcriptions: their credit is owed wherever
        # they are offered (shared/transcription_credits.py).
        out.append(_credit_html(manuscript_record.automatic_transcription_credit()))
    out.append('</section>')
    return ''.join(out)


def _images_html(part, sys_id: str = '') -> str:
    out = ['<section id="images"><h2>Images recorded</h2>']
    if not part.read:
        out.append(_unread_block())
    elif not part.value:
        out.append('<p>No images are recorded for this manuscript in the National Library of '
                   'Israel&#39;s cross-reference.</p>')
    else:
        from shared.fragment_details import ktiv_url
        record = ktiv_url(sys_id) or _site('nli_crossref')
        out.append('<p class="credit">From the National Library of Israel&#39;s cross-reference of '
                   f'manuscript images. Its record there: {_external(record)}</p>')
        labels = [label for label in part.value if label]
        count = len(part.value)
        verb = 'image is' if count == 1 else 'images are'
        out.append(f'<p>{count} {verb} recorded for this manuscript in the National Library of '
                   'Israel&#39;s cross-reference'
                   + (f': {esc(", ".join(labels))}' if labels else '')
                   + '. A recorded image may still fail to load.</p>')
    out.append('</section>')
    return ''.join(out)


def _nli_links(sys_id: str, library_code: str) -> list:
    """NLI's MARC record (not for NO_NLI_MARC_LIBRARIES) and its IIIF manifest of the images:
    one per volume when ie_volume_map.json lists several (the manifest suffix, as
    /api/nli_image_by_sysid reads them). None for a synthetic number: NLI has no record of it."""
    from genizah_core import get_volumes_for_sys_id
    from shared.synthetic_sys_id import is_synthetic_sys_id
    if is_synthetic_sys_id(sys_id):
        return []
    sid = quote(sys_id, safe='')
    items = []
    if library_code not in NO_NLI_MARC_LIBRARIES:
        marc = f'{NLI_IIIF}/marc/bib/{sid}'
        items.append(f'<li>The National Library of Israel&#39;s catalogue record, as MARC XML: '
                     f'{_link(marc, marc)}</li>')
    volumes = sorted(get_volumes_for_sys_id(sys_id) or (), key=lambda v: v.get('suffix') or 0)
    label = "The National Library of Israel's IIIF manifest of its images"
    if len(volumes) > 1:
        for volume in volumes:
            manifest = f'{NLI_IIIF}/DOCID/PNX_MANUSCRIPTS{sid}-{int(volume["suffix"])}/manifest'
            items.append(f'<li>{esc(label)}, volume {esc(volume.get("ie_id"))}: '
                         f'{_link(manifest, manifest)}</li>')
    else:
        manifest = f'{NLI_IIIF}/DOCID/PNX_MANUSCRIPTS{sid}-1/manifest'
        items.append(f'<li>{esc(label)}: {_link(manifest, manifest)}</li>')
    return items


_LIBRARY_LINK_KINDS = {'manifest': 'IIIF manifest', 'record': 'Catalogue record', 'image': 'Image',
                       'volume': 'Catalogue page of the volume'}


def _library_link_items(part) -> list:
    """The holding library's own links (shared/library_manifests.py), as list items: one
    unread line, or one per link, or none."""
    from shared.library_manifests import BROWSER_CHECK
    if not part.read:
        return [f'<li>The holding library&#39;s manifests, records and images: {UNREAD}</li>']
    items, checked = [], []
    for found in part.value or []:
        what = (_LIBRARY_LINK_KINDS[found['kind']] + (f' of {found["part"]}' if found['part'] else '')
                + (f', {found["format"]}' if found['format'] else '') + f' ({found["library"]})')
        items.append(f'<li>{esc(what)}: {_external(found["url"])}</li>')
        if found['library'] in BROWSER_CHECK and found['library'] not in checked:
            checked.append(found['library'])
    for library in checked:
        items.append(f'<li>The site of the {esc(library)} first checks that a browser is asking: a script '
                     'that fetches these addresses gets the check page.</li>')
    return items


def _links_html(sys_id: str, pages_part, library_part, library_code: str = '') -> str:
    first_uid = ''
    if pages_part.read and pages_part.value:
        first_uid = next((p['uid'] for p in pages_part.value if p['image_id']), '')
    browse_api = '/api/browse?' + urlencode({'sys_id': sys_id, 'uid': first_uid} if first_uid
                                            else {'sys_id': sys_id, 'p_num': 1})
    whole = _whole_text_href(sys_id)
    items = [
        f'<li>The whole text, plain HTML: {_link(whole, whole)}</li>',
        f'<li>Browse, with the images and transcriptions: {_link(_browse_href(sys_id), _browse_href(sys_id))}</li>',
        f'<li>JSON, one page with its text: GET {_link(browse_api, browse_api)}</li>',
        *_nli_links(sys_id, library_code),
    ]
    for section in SECTIONS:
        address = '/api/chatgpt/manuscript-details?' + urlencode({'sys_id': sys_id, 'section': section})
        items.append(f'<li>JSON, {esc(section)}: GET {_link(address, address)}</li>')
    items.append('<li>The API&#39;s documentation: ' + _link('/api/docs', '/api/docs') + '</li>')
    if mcp_enabled():
        items.append(f'<li>MCP server (POST, Streamable HTTP): {_link(MCP_URL, MCP_URL)}</li>')
    items.extend(_library_link_items(library_part))
    return '<section id="links"><h2>Other ways to read this manuscript</h2><ul>' + ''.join(items) + '</ul></section>'


def render_record(record) -> str:
    parts = record.parts
    sys_id = record.sys_id
    library = _library(record.library_code)
    body = [
        f'<h1><bdi {VERBATIM_ATTR}>{esc(record.shelfmark or sys_id)}</bdi></h1>',
        '<p>What Dicta Genizah Search holds about this manuscript, from its local copies of the '
        'catalogues and other sources. Each part names its source where the source gives one.</p>',
        f'<p>{esc(COPIES_NOTE)}</p>',
        '<section id="identification"><h2>Identification</h2>',
        _nli_catalogue_line(sys_id),
        _dl([
            ('System number', esc(sys_id)),
            ('Shelfmark', f'<span {VERBATIM_ATTR}>{esc(record.shelfmark)}</span>' if record.shelfmark else ''),
            ('Other call numbers', esc('; '.join(record.other_call_numbers))),
            ('Title', esc(record.title)),
            ('Library', esc(library)),
            ('On Browse', _link(_browse_href(sys_id), _browse_href(sys_id))),
        ]),
        '</section>',
        # An Oxford leaf's part: what the leaf belongs to, before the leaf's own records.
        (_oxford_part_html(sys_id, record.shelfmark, parts[manuscript_record.OXFORD_PART],
                           parts['catalogue_refs'])
         if manuscript_record.OXFORD_PART in parts else ''),
        _domains_html(parts['domains']),
        _catalogue_html(parts['catalogue']),
        _catalogue_refs_html(parts['catalogue_refs']),
        _bibliography_html(parts['bibliography']),
        _document_html(sys_id, parts['document']),
        _editions_html(sys_id, parts['pgp_editions'], parts['fgp_editions']),
        _pages_html(sys_id, parts['pages'], record.library_code),
        _images_html(parts['images'], sys_id),
        _links_html(sys_id, parts['pages'], parts['library_links'], record.library_code),
    ]
    return '\n'.join(body)


def _manuscript_list(manuscripts) -> str:
    items = []
    for m in manuscripts:
        details = [esc(v) for v in (m.title, _library(m.library_code)) if v]
        items.append(f'<li>{_link(_record_href(m.sys_id), m.shelfmark or m.sys_id)}'
                     + (' &#8212; <bdi>' + '</bdi> &#8212; <bdi>'.join(details) + '</bdi>' if details else '')
                     + f' (system number {esc(m.sys_id)})</li>')
    return '<ul>' + ''.join(items) + '</ul>'


_HOW_TO_SEARCH = (
    '<p>How to search: check the shelfmark against the holding library&#39;s own form of it '
    '(for example T-S 12.123, ENA 2554.1, Ms. Heb. c 57). To search the catalogue, use the '
    '<a href="/search">search page</a>, or send POST /api/search with "search_mode": "shelfmark" '
    '(<a href="/api/docs">the API&#39;s documentation</a>).</p>')


# ---------------------------------------------------------------- the routes

def _loading() -> HTMLResponse:
    return _page('The catalogue is loading',
                 '<h1>The catalogue is loading</h1><p>The catalogue is still loading.</p>'
                 '<p>Try again in a few seconds.</p>',
                 status=503, headers={'Retry-After': LOADING_RETRY_AFTER})


def _refused(exc: APIError) -> HTMLResponse:
    message = str(getattr(exc, 'message', '') or exc)
    if exc.code == 'rate_limited':
        message = 'Too many requests. Wait a minute before the next one.'
    return _page('Too many requests', f'<h1>Too many requests</h1><p>{esc(message)}</p>',
                 status=exc.http_status, headers=dict(exc.headers or {}))


def _catalogue_ready() -> bool:
    meta_mgr = state.meta_mgr
    probe = getattr(meta_mgr, 'catalogue_loaded', None)
    return bool(meta_mgr is not None and probe is not None and probe())


def catalogue_row(sys_id: str):
    """The manuscript's libraries.csv row, or None (also for anything not a corpus number)."""
    return state.meta_mgr.csv_bank.get(sys_id) if CORPUS_SYS_ID_RE.fullmatch(sys_id or '') else None


def unknown_manuscript(sys_id: str) -> HTMLResponse:
    body = (f'<h1>No such manuscript</h1><p>The catalogue has no manuscript with the system '
            f'number {esc(sys_id)}.</p><p>To look a manuscript up by its shelfmark: '
            f'{RECORD_PATH}?shelfmark=&lt;shelfmark&gt;</p>')
    return _page('No such manuscript', body, status=404)


def _charge(caller: str, daily: bool = True):
    """None, or the page that refuses the request (and its outcome). *daily*: as for
    ``manuscript_limits.charge``."""
    from web import manuscript_limits
    try:
        manuscript_limits.charge(caller, daily=daily)
    except APIError as exc:
        return _refused(exc), exc.code
    return None


def _capture(request, caller, started, mode, status, outcome, match, complete) -> None:
    from web.api_hardening import capture_api_event, request_ua_family
    capture_api_event(endpoint='manuscript', mode=mode, latency_seconds=time.monotonic() - started,
                      result_count=None, status_code=status,
                      error_code=outcome if status >= 400 else None, client_ip=caller,
                      channel='page', outcome=outcome, shelfmark_match=match, record_complete=complete,
                      ua_family=request_ua_family(request))


async def _record_answer(sys_id: str, caller: str, pool: RecordPool, user_agent: str = '',
                         daily: bool = True):
    """(response, outcome, record complete). *user_agent*: a search engine is asked to come back
    for a record that would be indexed but for a part not read (web/manuscript_indexing.py).
    *daily* False: verified Googlebot, which spends no daily budget (web/verified_googlebot.py)."""
    if not _catalogue_ready():
        return _loading(), 'loading', None
    refused = _charge(caller, daily)
    if refused:
        return refused[0], refused[1], None
    row = catalogue_row(sys_id)
    if row is None:
        return unknown_manuscript(sys_id), 'unknown_sys_id', None
    searcher = state.searcher
    # The index's own pages: these pages are written from its texts alone, not the readings' (shared/new_pages.py).
    load_browse_map = getattr(searcher, 'base_browse_map', None) or getattr(searcher, '_load_browse_map', None)
    deadline = time.monotonic() + RECORD_DEADLINE_SECONDS
    parts = await read_parts(manuscript_record.readers(sys_id, load_browse_map, state.meta_mgr), pool, deadline)
    record = manuscript_record.record_from_row(sys_id, row, parts)
    title = f'{record.shelfmark or sys_id}: manuscript record'
    body = render_record(record)
    # Indexed only where every source shown is credited on the page and none is excluded.
    from web import manuscript_indexing as indexing
    decision = indexing.for_record(record, body)
    if decision.retryable and indexing.is_search_engine(user_agent):
        return _try_again_later(503), 'retry', record.complete
    response = _page(title, body, indexable=decision.indexable,
                     canonical=indexing.canonical(decision, _record_href(sys_id), _browse_href(sys_id)))
    return response, 'record', record.complete


def _try_again_later(status: int, retry_after: str = BUSY_RETRY_AFTER) -> HTMLResponse:
    """For a search engine, a page that could not be given whole just now: come back later.
    Never the cut page, which says noindex and would have the page dropped."""
    return _page('Try again', '<h1>Try again</h1><p>This page could not be given whole just now.</p>'
                 '<p>Try again later.</p>', status=status, headers={'Retry-After': retry_after})


async def _lookup_answer(query: str, caller: str, pool: RecordPool):
    """(response, outcome, how the shelfmark matched)."""
    if not _catalogue_ready():
        return _loading(), 'loading', None
    refused = _charge(caller)
    if refused:
        return refused[0], refused[1], None
    text = (query or '').strip()
    if not text or len(text) > MAX_SHELFMARK_LENGTH:
        body = ('<h1>Which manuscript?</h1><p>Give a shelfmark, as '
                f'{RECORD_PATH}?shelfmark=T-S 12.123, or a system number, as '
                f'{RECORD_PATH}/&lt;system number&gt;.</p>'
                + (f'<p>A shelfmark is at most {MAX_SHELFMARK_LENGTH} characters.</p>' if text else ''))
        return _page('Which manuscript?', body, status=400), 'bad_request', None
    from web.services import resolve_shelfmark
    try:
        match = await pool.call(resolve_shelfmark, text, deadline=time.monotonic() + LOOKUP_DEADLINE_SECONDS)
    except PartUnread as exc:
        logger.info('shelfmark lookup not finished: %s', exc.reason)
        body = ('<h1>Try again</h1><p>The lookup could not be finished just now.</p>'
                '<p>Try again in a few seconds.</p>')
        return _page('Try again', body, status=503, headers={'Retry-After': BUSY_RETRY_AFTER}), 'lookup_unread', None
    shown = f'<p>You asked for: <bdi>{esc(text)}</bdi></p>'
    if match.kind in ('exact', 'catalogue_form', 'alias'):
        if match.total == 1 and len(match.manuscripts) == 1:
            response = RedirectResponse(_record_href(match.manuscripts[0].sys_id), status_code=302,
                                        headers={'Cache-Control': 'no-store', 'X-Robots-Tag': NOINDEX})
            return response, 'redirect', match.kind
        verb = 'have' if match.kind == 'exact' else 'match'
        body = (f'<h1>Manuscripts with the shelfmark <bdi>{esc(text)}</bdi></h1>'
                f'<p>{match.total} manuscripts {verb} this shelfmark.</p>'
                + (f'<p>The first {len(match.manuscripts)} are listed.</p>'
                   if len(match.manuscripts) < match.total else '')
                + _manuscript_list(match.manuscripts))
        return _page(f'Shelfmark {text}', body), 'candidates', match.kind
    body = f'<h1>Shelfmark not found</h1>{shown}<p>No manuscript has exactly this shelfmark.</p>'
    if match.kind == 'suggestions':
        body += '<p>Similar shelfmarks:</p>' + _manuscript_list(match.manuscripts) + _HOW_TO_SEARCH
        return _page('Shelfmark not found', body, status=404), 'suggestions', 'none'
    return _page('Shelfmark not found', body + _HOW_TO_SEARCH, status=404), 'not_found', 'none'


def register_record_routes(app, *, pool: Optional[RecordPool] = None) -> None:
    """Register both routes on *app* (``web/api.py::init_api_routes``). *pool*: tests only."""
    from web.api_hardening import _resolve_rate_limit_key
    from web.verified_googlebot import spends_daily_budget

    def chosen_pool() -> RecordPool:
        return pool or default_pool()

    async def manuscript_record_page(request: Request, sys_id: str) -> Response:
        started, caller = time.monotonic(), _resolve_rate_limit_key(request)
        status, outcome, complete = 500, 'error', None
        try:
            guessed = shelfmark_in_path(sys_id)  # a shelfmark in place of the system number
            if guessed is not None:
                response, outcome = guessed, 'shelfmark_in_path'
            else:
                response, outcome, complete = await _record_answer(
                    sys_id, caller, chosen_pool(), request.headers.get('user-agent', ''),
                    spends_daily_budget(request, caller))
            status = response.status_code
            return response
        finally:
            _capture(request, caller, started, 'record', status, outcome, None, complete)

    async def manuscript_lookup_page(request: Request) -> Response:
        started, caller = time.monotonic(), _resolve_rate_limit_key(request)
        status, outcome, match = 500, 'error', None
        try:
            response, outcome, match = await _lookup_answer(
                request.query_params.get('shelfmark', ''), caller, chosen_pool())
            status = response.status_code
            return response
        finally:
            _capture(request, caller, started, 'shelfmark', status, outcome, match, None)

    app.add_api_route(RECORD_PATH, manuscript_lookup_page, methods=['GET'], include_in_schema=False)
    app.add_api_route(RECORD_PATH + '/{sys_id}', manuscript_record_page, methods=['GET'],
                      include_in_schema=False)
    # Each transcribed page's own page, with its texts (PR 3e), and the whole manuscript's text.
    from web.manuscript_text_page import register_text_route
    from web.transcription_page import register_page_route
    register_page_route(app, chosen_pool)
    register_text_route(app, chosen_pool)
    # Last: the guessed addresses (a shelfmark with a slash in the path, /manuscripts).
    register_record_guesses(app)
