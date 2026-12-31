# -*- coding: utf-8 -*-
"""The plain page of one manuscript page, with its texts: ``/manuscript/<sys_id>/page/<uid>``.

AI traffic PR 3e; every version of the text since 2026-11-29. A page's text was served only
under /api/ (which robots.txt refuses to every crawler) and on Browse, where it arrives over
the websocket. This page is ordinary HTML with no JavaScript, beside the record page
(web/record_page.py), whose pool, outcomes and HTML helpers it uses; that module registers
its route.

- **The address names the page by its own locator** (``IE…_P…_FL…``, the one /api/browse
  prefers), never by a number: numbering can start again in each volume, and for a number the
  manuscript does not have the engine answers the nearest page.
- **The page is the one /api/browse answers for that locator, by the same code**
  (``shared/browse_service.py::fetch_browse_page``: the API's page selection under its core
  budget), awaited on the server's loop as the API handler awaits it.
- **It shows every text of the page, each with its credit:** the scholarly editions and
  translations the version chooser offers on Browse for that page, the Princeton Geniza
  Project's and the Friedberg Genizah Project's (``shared/page_texts.py``, the chooser's own
  rule), then the automatic transcription. Each is cut at the most the API gives for one
  request (``page_text_cap``: 10,000 characters), not at the API's default.
- **A text that is not this page's alone says so** (``scope_html``): a PGP document made of
  several fragments names them; the text of a whole document or manuscript, and a part of a
  longer text, are called that.
- **Never another page.** The page that comes back must carry the locator asked for, in the
  manuscript asked for; any other answer is 404, with the number of transcribed pages.
- **The previous and next pages** are the neighbours in the record's own page list
  (``manuscript_record.read_pages``), read on the record page's bounded pool under its
  deadline, as the scholarly texts are.
- **Limits:** /api/browse's own counters, one request for each text shown, as the API gives
  one text a request: the first before anything is read (``web.search_api.charge_browse``,
  which refuses), the others once the page knows its texts (``charge_browse_texts``). A text
  the caller has no request left for is not shown, and the page says how many are not. So a
  page is never a cheaper way to the same texts than the API; not the manuscript-details
  budget. ``SEARCH_API_MODE`` does not apply: it switches the API off, and this is a page.
- **Every outcome is said:** no such manuscript or page (404), no text ("No transcription for
  this page."), a provider's texts that could not be read, a core read past its deadline
  (504, as the API), the catalogue still loading (503), a spent counter (429).
- English only, every value escaped, each text inside ``<bdi>`` exactly as its source gives
  it (never normalized); not cached, not indexed, no session, as everything under /manuscript.
"""
from __future__ import annotations

import functools
import re
import time
from urllib.parse import quote, urlencode

from fastapi import Request
from fastapi.responses import HTMLResponse, Response

from shared import manuscript_record, page_texts
from shared.api_errors import APIError
from web import record_page as rp
from web.verbatim import ATTR as VERBATIM_ATTR
from web.state import state

PAGE_SEGMENT = 'page'
TEXT_SEGMENT = 'text'
NO_TEXT = 'No transcription for this page.'
AUTOMATIC_ID = 'text-automatic'
#: Each provider's texts, as the page names them when they could not be read.
UNREAD_LABELS = {page_texts.PGP: 'The Princeton Geniza Project editions and translations',
                 page_texts.FGP: 'The Friedberg Genizah Project editions and translations'}


def page_href(sys_id: str, uid: str) -> str:
    return f'{rp.RECORD_PATH}/{quote(sys_id, safe="")}/{PAGE_SEGMENT}/{quote(uid, safe="")}'


def manuscript_text_href(sys_id: str, start: int = 1) -> str:
    """The whole manuscript's text (web/manuscript_text_page.py), from its text number *start*."""
    href = f'{rp.RECORD_PATH}/{quote(sys_id, safe="")}/{TEXT_SEGMENT}'
    return href + (f'?from={int(start)}' if start and int(start) > 1 else '')


def addressable(uid: str) -> bool:
    """Whether this page takes *uid*: a locator as /api/browse reads one (IE{n}_P{m}_FL{k})."""
    from web.search_api import _parse_uid
    return _parse_uid(uid) is not None


#: The libraries whose pages' images Browse's NLI route answered on the live site
#: (2026-11-28). Not Oxford, Manchester or Mosseri: there it answered "Image not found"
#: (Oxford's own route leads to an HTML page; Mosseri's NLI manifest lists no image). A
#: library not measured gets no image link, and Browse, linked beside it, picks the source.
NLI_IMAGE_LIBRARIES = frozenset({'CUL', 'JTS', 'RNL', 'BL', 'AIU', 'NLI'})


def page_image_href(sys_id: str, uid: str, *, library: str, volumes):
    """The page's image as Browse asks for it (``image_resolution.resolve_image_url``), at the
    place the locator names -- its P number, in its own volume (``genizah_core.
    resolve_volume_suffix``): ``/api/nli_image_by_sysid`` for a library in NLI_IMAGE_LIBRARIES
    (it reads the image ids from NLI's current manifest), ``/api/manchester_image`` for a
    Manchester manuscript of one volume. Never by the locator's FL id: NLI renumbers its images,
    an FL id it no longer knows answers 500, and /api/nli_image/<FL> then says "Image not found"
    (none of 93 sampled locators' ids was in NLI's manifests on 2026-11-28).

    None where the link cannot be trusted: a locator the route does not take, a library not in
    the list, a volume whose manifest the map does not tell from another of *volumes* (the
    manuscript's volume IEs, from its page list; None when the list was not read), a synthetic
    number (NLI has no record of it; its NLI image route answers 204)."""
    from shared.synthetic_sys_id import is_synthetic_sys_id
    from web.search_api import _parse_uid
    parsed = _parse_uid(uid)
    if parsed is None or volumes is None or is_synthetic_sys_id(sys_id):
        return None
    from genizah_core import resolve_volume_suffix
    volume = parsed['volume_ie']
    others = {v for v in volumes if v and v != volume}
    suffix = resolve_volume_suffix(sys_id, volume)
    if any(resolve_volume_suffix(sys_id, other) == suffix for other in others):
        return None
    query = {'page': parsed['p_num'] - 1}
    if library in NLI_IMAGE_LIBRARIES:
        if suffix > 1:
            query['suffix'] = suffix
        return f'/api/nli_image_by_sysid/{quote(sys_id, safe="")}?' + urlencode(query)
    if library == 'Manchester' and not others:
        # Manchester's canvases run through all the volumes; Browse offsets a later volume.
        return f'/api/manchester_image/{quote(sys_id, safe="")}?' + urlencode(query)
    return None


def _rel_link(href: str, text: str, rel: str) -> str:
    return f'<a rel="{rel}" href="{rp.esc(href)}">{rp.esc(text)}</a>'


# ---------------------------------------------------------------- one text

def text_id(version) -> str:
    """The id of a version's text block: 'text-pgp-1738'."""
    return 'text-' + re.sub(r'[^A-Za-z0-9]+', '-', version.key).strip('-')


def _heading(credit, where: str = '', source: str = '') -> str:
    """A text's heading (its credit's own heading, with the source's word for its place), its
    citation rows unchanged (they are cited as published, never reflowed or translated), and
    the automatic transcriptions' licence under their credit (``record_page.licence_html``).
    The credit is marked as attribution (``class="credit"``); the place is the source's data.
    *source*: a scholarly text's source (web/manuscript_indexing.py::SOURCES), whose name and
    site are added where the credit gives neither (``record_page.source_note``)."""
    note = rp.source_note(source, credit) if source else ''
    rows = (''.join(f'<p>{rp._linked_text(line)}</p>' for line in credit.citation_lines)
            + (f'<p>{note}</p>' if note else '') + rp.licence_html(credit))
    return (f'<h3><span class="credit">{rp.esc(credit.heading)}</span>'
            + (f' [{rp.esc(where)}]' if where else '') + '</h3>'
            + (f'<div class="credit">{rows}</div>' if rows else ''))


def scope_html(sys_id: str, version, *, on_page: bool, several_pages: bool = False) -> str:
    """What the text is the text of, when it is not this page's alone (see the module's
    words). *on_page*: shown on one page's page; *several_pages*: the manuscript has more
    than one transcribed page."""
    lines = []
    if version.fragments:
        lines.append(page_texts.pgp_join_scope(
            [rp.fragment_html(fragment, sys_id) for fragment in version.fragments]))
    if on_page and version.part:
        lines.append('This is the part of a longer text that is given for this page. '
                     + rp._link(manuscript_text_href(sys_id), "The whole manuscript's text")
                     + ' has all of it.')
    elif on_page and version.whole and several_pages:
        what = 'manuscript' if version.provider == page_texts.FGP else 'document'
        lines.append(f'This is the text of the whole {what}, not of this page alone.')
    return ''.join(f'<p class="scope">{line}</p>' for line in lines)


def page_text_cap() -> int:
    """The most characters of one text a plain page shows: the most /api/browse gives for one
    request (the ceiling of its ``text_cap`` parameter), so a page still gives no more of a text
    than one API request can. Not the API's default of 4,000: on 2026-11-29 that cut 612 of
    PGP's 10,632 texts and 3,905 of FGP's 59,062 rows, and 10,000 cuts 29 and 854."""
    from web.search_api import MAX_BROWSE_TEXT_CAP
    return MAX_BROWSE_TEXT_CAP


def _text_block(element_id: str, text: str, text_cap: int, *, translation: bool = False) -> str:
    """The text, marked ``translate="no"`` unless it is a translation: a browser translating
    the page leaves the manuscript's words alone (web/verbatim.py)."""
    shown, cut = page_texts.cut_text(text, text_cap)
    no_translate = '' if translation else f' {VERBATIM_ATTR}'
    block = (f'<div id="{rp.esc(element_id)}" class="text" dir="auto"{no_translate}>'
             f'<bdi>{rp.esc(shown)}</bdi></div>')
    if cut:
        block += (f'<p>The text is cut at {text_cap:,} characters, the most the API gives in one '
                  'request. Browse shows all of it.</p>')
    return block


def version_html(sys_id: str, version, *, text_cap: int, on_page: bool, several_pages: bool = False) -> str:
    """One scholarly text: its heading and credit, what it is the text of, and the text."""
    source = {page_texts.PGP: 'pgp_editions', page_texts.FGP: 'fgp_editions'}.get(version.provider, '')
    return ('<article>' + _heading(version.credit, version.where, source)
            + scope_html(sys_id, version, on_page=on_page, several_pages=several_pages)
            + _text_block(text_id(version), version.text, text_cap, translation=version.translation)
            + '</article>')


def automatic_html(text: str, *, text_cap: int, element_id: str = AUTOMATIC_ID, uid=None) -> str:
    """The automatic transcription of the page *uid*, with MiDRASH's credit."""
    return ('<article>' + _heading(manuscript_record.automatic_transcription_credit(uid))
            + _text_block(element_id, text, text_cap) + '</article>')


def no_requests_left(refusal) -> str:
    """Why the caller has no request left for another text, in words, from the counter that
    refused it (the browse limiter's ``rate_limited``, else the daily budget)."""
    if getattr(refusal, 'code', '') == 'rate_limited':
        return 'this address has used its requests for this minute; ask again in a minute'
    return 'this address has reached its daily request budget'


def versions_from(parts: dict) -> tuple:
    """(the versions in reading order, the providers that could not be read) from the parts
    ``read_parts`` gave for the two providers."""
    found = {name: (parts[name].value or []) if parts[name].read else [] for name in page_texts.PROVIDERS}
    unread = [name for name in page_texts.PROVIDERS if not parts[name].read]
    return page_texts.in_reading_order(found[page_texts.PGP], found[page_texts.FGP]), unread


def unread_html(unread) -> str:
    return ''.join(rp._unread_block(UNREAD_LABELS[name]) for name in unread)


# ---------------------------------------------------------------- the HTML

def _count_sentence(sys_id: str, pages_part) -> str:
    if not pages_part.read:
        return rp._unread_block('The list of transcribed pages')
    count = len(pages_part.value or [])
    if not count:
        return '<p>The manuscript has no transcribed pages.</p>'
    return (f'<p>The manuscript has {count} transcribed {"page" if count == 1 else "pages"}; '
            f'{rp._link(rp._record_href(sys_id), "its record")} lists them.</p>')


def _neighbour_href(sys_id: str, page: dict) -> str:
    return page_href(sys_id, page['uid']) if addressable(page['uid']) else rp.page_browse_href(sys_id, page)


def _neighbours_html(sys_id: str, uid: str, pages_part) -> str:
    out = ['<section id="neighbours"><h2>Other pages</h2>']
    pages = (pages_part.value or []) if pages_part.read else []
    where = next((i for i, page in enumerate(pages) if page['uid'] == uid), None)
    if where is not None:
        items = []
        for step, rel, word, edge in ((-1, 'prev', 'Previous', 'first'), (1, 'next', 'Next', 'last')):
            if 0 <= where + step < len(pages):
                other = pages[where + step]
                items.append(f'<li>{word} page: '
                             + _rel_link(_neighbour_href(sys_id, other),
                                         rp.page_label(other['p_num'], other['volume']), rel) + '</li>')
            else:
                items.append(f'<li>This is the {edge} transcribed page.</li>')
        out.append('<ul>' + ''.join(items) + '</ul>')
    out.append(_count_sentence(sys_id, pages_part))
    out.append('</section>')
    return ''.join(out)


def _manuscript_line(sys_id: str, shelfmark: str) -> str:
    return f'{rp._link(rp._record_href(sys_id), shelfmark)} (system number {rp.esc(sys_id)})'


def render_page(sys_id: str, shelfmark: str, page, pages_part, versions, unread, *,
                text_cap: int, library: str = '', paid=None, refusal=None) -> tuple:
    """(the page's body, the number of texts it shows). *page*: the page as the index gives it
    (its ``uid``, ``p_num``, ``volume_ie`` and its automatic ``text``); *versions*: its
    scholarly texts in reading order; *unread*: the providers whose texts could not be read.
    *paid*: how many texts the caller has a request for (``charge_browse_texts``; None: all);
    the page shows that many, in order, and says how many it does not, with *refusal*'s reason."""
    uid = page.uid
    volume = getattr(page, 'volume_ie', None) or ''
    label = rp.page_label(page.p_num, volume)
    this_page = {'uid': uid, 'p_num': page.p_num, 'volume': volume,
                 'image_id': manuscript_record.page_image_id(uid)}
    several_pages = pages_part.read and len(pages_part.value or []) > 1
    automatic = getattr(page, 'text', None) or ''
    body = [
        f'<h1><bdi>{rp.esc(shelfmark)}</bdi>: {rp.esc(label)}</h1>',
        rp._dl([('Manuscript', _manuscript_line(sys_id, shelfmark)), ('Page', rp.esc(label)),
                ('Locator', f'<code>{rp.esc(uid)}</code>')]),
        '<section id="text"><h2>Text</h2>',
        unread_html(unread),
    ]
    texts = [(text_id(v), v.credit.heading + (f' [{v.where}]' if v.where else ''),
              version_html(sys_id, v, text_cap=text_cap, on_page=True, several_pages=several_pages))
             for v in versions]
    if automatic:
        texts.append((AUTOMATIC_ID, manuscript_record.automatic_transcription_credit().heading,
                      automatic_html(automatic, text_cap=text_cap, uid=uid)))
    total = len(texts)
    if paid is not None:
        texts = texts[:max(0, paid)]
    withheld = total - len(texts)
    if total > 1:
        shown_here = f'; {len(texts)} {"is" if len(texts) == 1 else "are"} shown here' if withheld else ''
        body.append(f'<p>This page has {total} texts, each with its credit{shown_here}:</p><ol>'
                    + ''.join(f'<li>{rp._link("#" + element, heading)}</li>' for element, heading, _ in texts)
                    + '</ol>')
    body.extend(block for _, _, block in texts)
    if withheld:
        body.append(f'<p id="withheld">{withheld} more {"text is" if withheld == 1 else "texts are"} not '
                    f'shown: each text shown counts as one request, and {rp.esc(no_requests_left(refusal))}.</p>')
    if not total:
        body.append(f'<p>{NO_TEXT}</p>')
    body.append('</section>')
    body.append(_neighbours_html(sys_id, uid, pages_part))
    browse = rp.page_browse_href(sys_id, this_page)
    api = '/api/browse?' + urlencode({'sys_id': sys_id, 'uid': uid})
    whole = manuscript_text_href(sys_id)
    links = [f"<li>The whole manuscript's text on one page: {rp._link(whole, whole)}</li>",
             f'<li>Browse, with its image: {rp._link(browse, browse)}</li>',
             f'<li>JSON, one text of this page: GET {rp._link(api, api)}</li>']
    volumes = {p['volume'] for p in pages_part.value or ()} if pages_part.read else None
    image = page_image_href(sys_id, uid, library=library, volumes=volumes)
    if image:
        links.append(f'<li>Its image: {rp._link(image, image)}</li>')
    body.append('<section id="links"><h2>Other ways to read this page</h2><ul>' + ''.join(links)
                + '</ul></section>')
    return '\n'.join(body), len(texts)


def _no_such_page(sys_id: str, shelfmark: str, uid: str, pages_part) -> HTMLResponse:
    body = (f'<h1>No such page</h1><p>The manuscript {_manuscript_line(sys_id, shelfmark)} has no '
            f'transcribed page with the locator <code>{rp.esc(uid)}</code>.</p>'
            + _count_sentence(sys_id, pages_part)
            + '<p>A page is named by its locator, as its record lists it '
              '(IE&#8230;_P&#8230;_FL&#8230;), not by its number.</p>')
    return rp._page('No such page', body, status=404)


def _unread(sys_id: str, shelfmark: str) -> HTMLResponse:
    body = ("<h1>Try again</h1><p>This page's text could not be read just now.</p>"
            '<p>Try again in a few seconds.</p>'
            f'<p>The manuscript: {_manuscript_line(sys_id, shelfmark)}</p>')
    return rp._page('Try again', body, status=504)


# ---------------------------------------------------------------- the route

def pages_reader(sys_id: str):
    """The call that reads the manuscript's page list (``manuscript_record.read_pages``)."""
    searcher = state.searcher
    load = getattr(searcher, 'base_browse_map', None) or getattr(searcher, '_load_browse_map', None)
    return functools.partial(manuscript_record.read_pages, sys_id, load)


async def _read_pages(sys_id: str, pool: rp.RecordPool):
    parts = await rp.read_parts({'pages': pages_reader(sys_id)}, pool,
                                time.monotonic() + rp.RECORD_DEADLINE_SECONDS)
    return parts['pages']


def fgp_served() -> bool:
    """The website's own FGP switch (web/feature_flags.py), as Browse's chooser reads it."""
    from web.feature_flags import web_fgp_enabled
    return bool(web_fgp_enabled())


async def _page_answer(sys_id: str, uid: str, caller: str, pool: rp.RecordPool):
    """(response, outcome, every part read)."""
    if not rp._catalogue_ready():
        return rp._loading(), 'loading', None
    from web.search_api import _parse_uid, charge_browse, charge_browse_texts
    try:
        charge_browse(caller)
    except APIError as exc:
        return rp._refused(exc), exc.code, None
    row = rp.catalogue_row(sys_id)
    if row is None:
        return rp.unknown_manuscript(sys_id), 'unknown_sys_id', None
    shelfmark = (row.get('shelfmark') or '').strip() or sys_id
    found = None
    if addressable(uid):
        from shared.browse_service import fetch_browse_page
        from web.services import get_service
        parsed = _parse_uid(uid)
        try:
            found = await fetch_browse_page(
                service=get_service(), sys_id=sys_id, p_num=parsed['p_num'],
                volume_ie=parsed['volume_ie'], fl_id=parsed['fl_id'])
        except APIError as exc:
            if exc.code != 'core_timeout':
                raise
            return _unread(sys_id, shelfmark), 'timeout', None
    # The page that came back must be the one asked for: the engine answers by image id, and
    # for a page it does not have, the nearest one. Nor is a page here that the readings alone
    # have (shared/new_pages.py): these pages give MiDRASH's texts and its credit.
    if (found is None or getattr(found, 'uid', None) != uid or getattr(found, 'sys_id', None) != sys_id
            or (getattr(found, 'reading', None) or {}).get('only')):
        return _no_such_page(sys_id, shelfmark, uid, await _read_pages(sys_id, pool)), 'no_such_page', None
    calls = {'pages': pages_reader(sys_id)}
    for provider in page_texts.PROVIDERS:
        calls[provider] = functools.partial(
            page_texts.read_page_versions, sys_id, provider, p_num=found.p_num,
            total_pages=getattr(found, 'total_pages', 0) or 0, page_text=getattr(found, 'text', '') or '',
            fgp_enabled=fgp_served())
    parts = await rp.read_parts(calls, pool, time.monotonic() + rp.RECORD_DEADLINE_SECONDS)
    versions, unread = versions_from(parts)
    text_cap = page_text_cap()
    label = rp.page_label(found.p_num, getattr(found, 'volume_ie', None))
    # One request for each text, before any is shown: the caller gets the texts it has paid for.
    paid, refusal = charge_browse_texts(caller, len(versions) + bool(getattr(found, 'text', '') or ''))
    body, shown = render_page(sys_id, shelfmark, found, parts['pages'], versions, unread,
                              text_cap=text_cap, library=(row.get('library_code') or '').strip(),
                              paid=paid, refusal=refusal)
    response = rp._page(f'{shelfmark}, {label}', body, canonical=rp.SITE_URL + rp._browse_href(sys_id))
    return response, 'page' if shown else 'no_text', parts['pages'].read and not unread


def register_page_route(app, chosen_pool) -> None:
    """The route on *app*; *chosen_pool* gives the record page's pool (web/record_page.py)."""
    from web.api_hardening import _resolve_rate_limit_key

    async def manuscript_page_text(request: Request, sys_id: str, uid: str) -> Response:
        started, caller = time.monotonic(), _resolve_rate_limit_key(request)
        status, outcome, complete = 500, 'error', None
        try:
            response, outcome, complete = await _page_answer(sys_id, uid, caller, chosen_pool())
            status = response.status_code
            return response
        finally:
            rp._capture(request, caller, started, 'page', status, outcome, None, complete)

    app.add_api_route(f'{rp.RECORD_PATH}/{{sys_id}}/{PAGE_SEGMENT}/{{uid}}', manuscript_page_text,
                      methods=['GET'], include_in_schema=False)
