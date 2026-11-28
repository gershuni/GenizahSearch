# -*- coding: utf-8 -*-
"""The plain page of one manuscript page, with its text: ``/manuscript/<sys_id>/page/<uid>``.

AI traffic PR 3e. A page's transcription was served only under /api/ (which robots.txt refuses
to every crawler) and on Browse, where it arrives over the websocket. This page is ordinary
HTML with no JavaScript, beside the record page (web/record_page.py), whose pool, outcomes and
HTML helpers it uses; that module registers its route.

- **The address names the page by its own locator** (``IE…_P…_FL…``, the one /api/browse
  prefers), never by a number: numbering can start again in each volume, and for a number the
  manuscript does not have the engine answers the nearest page.
- **It shows what GET /api/browse answers for that page, by the same code:** the bundle from
  ``shared/browse_service.py::fetch_browse_bundle``, awaited on the server's loop as the API
  handler awaits it (the bundle code bounds its own work there), and the envelope from
  ``shared/search_serializer.py::serialize_browse_payload`` at the API's text cap. That code
  picks the text: PGP's transcription of the page, else the automatic one, else none.
- **Never another page.** The page that comes back must carry the locator asked for, in the
  manuscript asked for; any other answer is 404, with the number of transcribed pages.
- **The previous and next pages** are the neighbours in the record's own page list
  (``manuscript_record.read_pages``), read on the record page's bounded pool under its deadline.
- **Limits:** /api/browse's own counters (``web.search_api.charge_browse``), once per request,
  so a page is never a cheaper way to the same text than the API; not the manuscript-details
  budget. ``SEARCH_API_MODE`` does not apply: it switches the API off, and this is a page.
- **Every outcome is said:** no such manuscript or page (404), no text ("No transcription for
  this page."), a core read past its deadline (504, as the API), the catalogue still loading
  (503), a spent counter (429).
- English only, every value escaped, the text inside ``<bdi>`` exactly as the API gives it
  (never normalized); not cached, not indexed, no session, as everything under /manuscript.
"""
from __future__ import annotations

import functools
import time
from urllib.parse import quote, urlencode

from fastapi import Request
from fastapi.responses import HTMLResponse, Response

from shared import manuscript_record
from shared.api_errors import APIError
from web import record_page as rp
from web.state import state

PAGE_SEGMENT = 'page'
NO_TEXT = 'No transcription for this page.'


def page_href(sys_id: str, uid: str) -> str:
    return f'{rp.RECORD_PATH}/{quote(sys_id, safe="")}/{PAGE_SEGMENT}/{quote(uid, safe="")}'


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


# ---------------------------------------------------------------- the credit

def text_credit(envelope: dict):
    """The credit of the text the envelope carries, by shared/transcription_credits.py's rule:
    the automatic transcription (``snippet``) credits MiDRASH; PGP's text credits its scholar
    and its PGP address, as Browse does (web/pages/browse_enrichment.py), and is called a
    translation when PGP's document is one. None when there is no text."""
    source = envelope.get('text_source')
    if source == 'snippet':
        return manuscript_record.automatic_transcription_credit()
    if source == 'pgp_transcription':
        from shared.transcription_credits import resolve_transcription_credit
        pgp = (envelope.get('metadata') or {}).get('pgp') or {}
        kind = 'translation' if 'Translation' in (pgp.get('doc_relation') or '') else 'pgp'
        return resolve_transcription_credit(
            {'source': kind, 'attribution': pgp.get('transcription_source') or '',
             'pgp_url': pgp.get('pgp_url')}, lang='en')
    return None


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


def render_page(sys_id: str, shelfmark: str, uid: str, envelope: dict, pages_part, *,
                text_cap: int, pgp_unread: bool, library: str = '') -> str:
    locator = envelope.get('locator') or {}
    label = rp.page_label(locator.get('p_num'), locator.get('volume_ie'))
    this_page = {'uid': uid, 'p_num': locator.get('p_num'), 'volume': locator.get('volume_ie') or '',
                 'image_id': manuscript_record.page_image_id(uid)}
    text = envelope.get('text') or ''
    body = [
        f'<h1><bdi>{rp.esc(shelfmark)}</bdi>: {rp.esc(label)}</h1>',
        rp._dl([('Manuscript', _manuscript_line(sys_id, shelfmark)), ('Page', rp.esc(label)),
                ('Locator', f'<code>{rp.esc(uid)}</code>')]),
        '<section id="text"><h2>Text</h2>',
    ]
    if pgp_unread:
        body.append(rp._unread_block('The Princeton Geniza Project transcription'))
    credit = text_credit(envelope)
    if text and credit is not None:
        body.append(rp._credit_html(credit))
        body.append(f'<div id="transcription" class="text" dir="auto"><bdi>{rp.esc(text)}</bdi></div>')
        if envelope.get('text_truncated'):
            body.append(f'<p>The text is cut at {text_cap:,} characters, as the API cuts it. '
                        'Browse shows all of it.</p>')
    else:
        body.append(f'<p>{NO_TEXT}</p>')
    body.append('</section>')
    body.append(_neighbours_html(sys_id, uid, pages_part))
    browse = rp.page_browse_href(sys_id, this_page)
    api = '/api/browse?' + urlencode({'sys_id': sys_id, 'uid': uid})
    links = [f'<li>Browse, with its image and any other scholarly editions of its text: '
             f'{rp._link(browse, browse)}</li>',
             f'<li>JSON, the same text: GET {rp._link(api, api)}</li>']
    volumes = {p['volume'] for p in pages_part.value or ()} if pages_part.read else None
    image = page_image_href(sys_id, uid, library=library, volumes=volumes)
    if image:
        links.append(f'<li>Its image: {rp._link(image, image)}</li>')
    body.append('<section id="links"><h2>Other ways to read this page</h2><ul>' + ''.join(links)
                + '</ul></section>')
    return '\n'.join(body)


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

async def _read_pages(sys_id: str, pool: rp.RecordPool):
    searcher = state.searcher
    load = getattr(searcher, '_load_browse_map', None) if searcher is not None else None
    parts = await rp.read_parts({'pages': functools.partial(manuscript_record.read_pages, sys_id, load)},
                                pool, time.monotonic() + rp.RECORD_DEADLINE_SECONDS)
    return parts['pages']


async def _page_answer(sys_id: str, uid: str, caller: str, pool: rp.RecordPool):
    """(response, outcome, every part read)."""
    if not rp._catalogue_ready():
        return rp._loading(), 'loading', None
    from web.search_api import _parse_uid, _resolve_text_cap, charge_browse
    try:
        charge_browse(caller)
    except APIError as exc:
        return rp._refused(exc), exc.code, None
    row = rp.catalogue_row(sys_id)
    if row is None:
        return rp.unknown_manuscript(sys_id), 'unknown_sys_id', None
    shelfmark = (row.get('shelfmark') or '').strip() or sys_id
    found = bundle = None
    warnings: list = []
    if addressable(uid):
        from shared.browse_service import fetch_browse_bundle
        from web.services import get_service
        parsed = _parse_uid(uid)
        try:
            bundle, warnings = await fetch_browse_bundle(
                service=get_service(), sys_id=sys_id, p_num=parsed['p_num'],
                volume_ie=parsed['volume_ie'], fl_id=parsed['fl_id'])
        except APIError as exc:
            if exc.code != 'core_timeout':
                raise
            return _unread(sys_id, shelfmark), 'timeout', None
        found = bundle.page
    pages_part = await _read_pages(sys_id, pool)
    # The page that came back must be the one asked for: the engine answers by image id, and
    # for a page it does not have, the nearest one.
    if found is None or getattr(found, 'uid', None) != uid or getattr(found, 'sys_id', None) != sys_id:
        return _no_such_page(sys_id, shelfmark, uid, pages_part), 'no_such_page', None
    from shared.search_serializer import serialize_browse_payload
    text_cap = _resolve_text_cap(None)
    envelope = serialize_browse_payload(page=found, pgp=bundle.pgp, fjms=bundle.fjms, nli=bundle.nli,
                                        text_cap=text_cap, warnings=warnings)
    pgp_unread = any(w.get('source') == 'pgp' for w in warnings)
    label = rp.page_label(found.p_num, getattr(found, 'volume_ie', None))
    response = rp._page(f'{shelfmark}, {label}',
                        render_page(sys_id, shelfmark, uid, envelope, pages_part,
                                    text_cap=text_cap, pgp_unread=pgp_unread,
                                    library=(row.get('library_code') or '').strip()),
                        canonical=rp.SITE_URL + rp._browse_href(sys_id))
    outcome = 'page' if envelope.get('text') else 'no_text'
    return response, outcome, pages_part.read and not pgp_unread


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
            rp._capture(caller, started, 'page', status, outcome, None, complete)

    app.add_api_route(f'{rp.RECORD_PATH}/{{sys_id}}/{PAGE_SEGMENT}/{{uid}}', manuscript_page_text,
                      methods=['GET'], include_in_schema=False)
