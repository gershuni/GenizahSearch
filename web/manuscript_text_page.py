# -*- coding: utf-8 -*-
"""The plain page of a whole manuscript's text: ``/manuscript/<sys_id>/text``.

Added 2026-11-29 beside the page of one manuscript page (web/transcription_page.py), whose
text blocks, credits and limits it uses. A scholarly edition is usually the text of a
document, not of one page, and a reader who wants the manuscript's text had to open its
pages one by one.

- **Its texts, in one order:** the scholarly editions and translations, each once and whole
  (``shared/page_texts.py::read_manuscript_versions``: the Princeton Geniza Project's, then
  the Friedberg Genizah Project's; editions before translations), then the automatic
  transcription of each transcribed page, in the record's page order. Each has its credit;
  a PGP document made of several fragments names them.
- **TEXTS_PER_REQUEST at a time.** ``?from=<n>`` names the first text shown, counting from
  1; the page links the texts before and after. A number past the end is 404, anything
  that is not a number from 1 is 400.
- **All or nothing.** The texts are numbered over every source, so the page is shown only
  when the page list and both providers were read; otherwise 503, try again. It never
  shows a numbering that a later request would not repeat.
- **Limits:** /api/browse's own counters, one request for each text shown
  (``web.search_api.charge_browse`` first, ``charge_browse_texts`` for the rest), so the
  page is never a cheaper way to the same texts than the API. Where the caller's requests
  run out, the page stops after the last text paid for (``paid_window``), says so, and its
  "next" address begins at the first text not shown. Each text is cut as its page's page
  cuts it (``transcription_page.page_text_cap``). Verified Googlebot spends neither counter
  here (web/verified_googlebot.py): on 2026-12-19..21 the per-minute limiter alone refused it
  381-620 whole texts a day, and a search engine refused a page reads it as a server error.
- English only, every value escaped, each text inside ``<bdi>`` as its source gives it;
  not cached, not indexed, no session, as everything under /manuscript. Indexed only where
  web/manuscript_indexing.py finds every source shown credited (off by default).
"""
from __future__ import annotations

import functools
import time

from fastapi import Request
from fastapi.responses import HTMLResponse, Response

from shared import manuscript_record, page_texts
from shared.api_errors import APIError
from shared.transcription_credits import corrected_note
from web import record_page as rp
from web import transcription_page as tp
from web.state import state
from web.verbatim import ATTR as VERBATIM_ATTR

TEXTS_PER_REQUEST = 50
# The page list and both providers, then the window's page texts: each read has this long.
TEXT_DEADLINE_SECONDS = 2.0


def _read_page_texts(uids) -> dict:
    """{uid: the index's text of that page, '' when it has none}."""
    read = getattr(state.searcher, 'get_full_text_by_id', None) if state.searcher is not None else None
    if read is None:
        raise manuscript_record.SourceUnavailable('index')
    return {uid: read(uid) or '' for uid in uids}


def _try_again(sys_id: str, shelfmark: str) -> HTMLResponse:
    body = ("<h1>Try again</h1><p>The manuscript's text could not be read just now.</p>"
            '<p>Try again in a few seconds.</p>'
            f'<p>The manuscript: {tp._manuscript_line(sys_id, shelfmark)}</p>')
    return rp._page('Try again', body, status=503, headers={'Retry-After': rp.BUSY_RETRY_AFTER})


def _bad_start(sys_id: str, shelfmark: str, total: int, *, status: int) -> HTMLResponse:
    if status == 404:
        body = (f'<h1>No such text</h1><p>The manuscript {tp._manuscript_line(sys_id, shelfmark)} '
                f'has {total} {"text" if total == 1 else "texts"} here.</p>')
    else:
        body = ('<h1>Which text?</h1><p><code>from</code> is the number of the first text to show, '
                'counting from 1.</p>')
    body += f'<p>From the first: {rp._link(tp.manuscript_text_href(sys_id), tp.manuscript_text_href(sys_id))}</p>'
    return rp._page('No such text' if status == 404 else 'Which text?', body, status=status)


def _page_block(sys_id: str, page: dict, text: str, *, text_cap: int, library: str, volumes) -> str:
    links = []
    if tp.addressable(page['uid']):
        links.append(rp._link(tp.page_href(sys_id, page['uid']), 'this page alone, with every text of it'))
    links.append(rp._link(rp.page_browse_href(sys_id, page), 'on Browse'))
    image = tp.page_image_href(sys_id, page['uid'], library=library, volumes=volumes)
    if image:
        links.append(rp._link(image, 'its image'))
    block = (f'<article><h3>{rp.esc(rp.page_label(page["p_num"], page["volume"]))}</h3>'
             f'<p>{"; ".join(links)}</p>')
    if text:
        note = corrected_note(page['uid'])
        block += (f'<p class="credit">{rp.esc(note)}</p>' if note else '') + tp._text_block(
            'text-' + page['uid'], text, text_cap)
    else:
        block += f'<p>{tp.NO_TEXT}</p>'
    return block + '</article>'


def _window_links(sys_id: str, start: int, end: int, total: int) -> str:
    """The texts before and after the ones shown."""
    items = []
    if start > 1:
        first = max(1, start - TEXTS_PER_REQUEST)
        items.append(f'<li>Texts {first} to {start - 1}: '
                     + tp._rel_link(tp.manuscript_text_href(sys_id, first), 'the texts before these', 'prev')
                     + '</li>')
    if end < total:
        last = min(total, end + TEXTS_PER_REQUEST)
        items.append(f'<li>Texts {end + 1} to {last}: '
                     + tp._rel_link(tp.manuscript_text_href(sys_id, end + 1), 'the texts after these', 'next')
                     + '</li>')
    return '<ul>' + ''.join(items) + '</ul>' if items else ''


def window(versions, pages, start: int) -> tuple:
    """(the last text shown, the versions shown, the pages shown) for a page that starts at
    text *start*: the texts are counted from 1 over the versions and then the pages, and a
    page shows TEXTS_PER_REQUEST of them."""
    end = min(len(versions) + len(pages), start - 1 + TEXTS_PER_REQUEST)
    return (end, versions[start - 1:end],
            pages[max(0, start - 1 - len(versions)):max(0, end - len(versions))])


def window_cost(versions, pages, texts: dict, start: int) -> int:
    """The requests the window at *start* costs: one for each text in it. A page the index
    has no text for costs none."""
    _, shown_versions, shown_pages = window(versions, pages, start)
    return sum(_costs(shown_versions, shown_pages, texts))


def _costs(shown_versions, shown_pages, texts: dict) -> list:
    """Whether each item of a window costs a request, in the window's order: a text does, a
    page the index has no text for does not."""
    return [True] * len(shown_versions) + [bool(texts.get(page['uid'])) for page in shown_pages]


def paid_window(versions, pages, texts: dict, start: int, paid=None) -> tuple:
    """``window``, ended after the last text the caller has a request for: *paid* texts are
    shown (None: all), with the pages that have no text between them, and the first text not
    paid for begins the next page."""
    end, shown_versions, shown_pages = window(versions, pages, start)
    costs = _costs(shown_versions, shown_pages, texts)
    if paid is None or paid >= sum(costs):
        return end, shown_versions, shown_pages
    keep = spent = 0
    for cost in costs:
        if cost and spent == paid:
            break
        spent += cost
        keep += 1
    return (start - 1 + keep, shown_versions[:keep],
            shown_pages[:max(0, keep - len(shown_versions))])


def render_text(sys_id: str, shelfmark: str, versions, pages, texts: dict, *, start: int,
                text_cap: int, library: str = '', paid=None, refusal=None) -> tuple:
    """(the page's body, the number of texts it shows). *versions*: every scholarly text in
    reading order; *pages*: the page list; *texts*: the window's pages' automatic texts;
    *start*: the first text shown (``window``); *paid*: how many texts the caller has a
    request for (``paid_window``), with *refusal*'s reason when the page stops early."""
    total = len(versions) + len(pages)
    full_end, _, _ = window(versions, pages, start)
    end, shown_versions, shown_pages = paid_window(versions, pages, texts, start, paid)
    volumes = {page['volume'] for page in pages}
    body = [
        f'<h1><bdi {VERBATIM_ATTR}>{rp.esc(shelfmark)}</bdi>: the whole text</h1>',
        '<p>Every text Dicta Genizah Search holds of this manuscript: the scholarly editions and '
        'translations, each once, then the automatic transcription of each page. Each text has '
        'its credit.</p>',
        rp._dl([('Manuscript', tp._manuscript_line(sys_id, shelfmark)),
                ('Texts shown', rp.esc(f'{start} to {end} of {total}' if total else 'none')),
                # At the top, for a reader who arrives here from outside the site.
                ('On Browse', rp._link(rp._browse_href(sys_id), rp._browse_href(sys_id)))]),
        rp.identifiers_line(sys_id),
        _window_links(sys_id, start, end, total),
        '<section id="editions"><h2>Scholarly editions and translations</h2>',
    ]
    if not versions:
        body.append('<p>No edition or translation is recorded.</p>')
    elif not shown_versions:
        body.append(f'<p>The {len(versions)} scholarly {"text is" if len(versions) == 1 else "texts are"} '
                    f'at the start: {rp._link(tp.manuscript_text_href(sys_id), tp.manuscript_text_href(sys_id))}</p>')
    body.extend(tp.version_html(sys_id, version, text_cap=text_cap, on_page=False) for version in shown_versions)
    body.append('</section>')
    body.append('<section id="pages"><h2>Automatic transcription, page by page</h2>')
    if not pages:
        body.append('<p>The manuscript has no transcribed pages.</p>')
    elif shown_pages:
        body.append(rp._credit_html(manuscript_record.automatic_transcription_credit()))
        body.extend(_page_block(sys_id, page, texts.get(page['uid']) or '', text_cap=text_cap,
                                library=library, volumes=volumes) for page in shown_pages)
    else:
        body.append('<p>The pages follow the scholarly texts.</p>')
    body.append('</section>')
    more = _window_links(sys_id, start, end, total)
    if more:
        stopped = ('<p id="withheld">The page stops here: each text shown counts as one request, and '
                   f'{rp.esc(tp.no_requests_left(refusal))}.</p>' if end < full_end else '')
        body.append('<section id="more"><h2>More of this manuscript</h2>' + stopped + more + '</section>')
    browse = rp._browse_href(sys_id)
    body.append('<section id="links"><h2>Other ways to read this manuscript</h2><ul>'
                f'<li>Its record: {rp._link(rp._record_href(sys_id), rp._record_href(sys_id))}</li>'
                f'<li>Browse, with the images: {rp._link(browse, browse)}</li></ul></section>')
    shown = len(shown_versions) + sum(1 for page in shown_pages if texts.get(page['uid']))
    return '\n'.join(body), shown


def _start(raw) -> int:
    """The ``from`` number: 1 when it is not given, 0 when it is not a number from 1."""
    if raw is None or raw == '':
        return 1
    return int(raw) if raw.isascii() and raw.isdigit() and len(raw) <= 9 and int(raw) >= 1 else 0


async def _text_answer(sys_id: str, raw_start, caller: str, pool: rp.RecordPool, user_agent: str = '',
                       daily: bool = True):
    """(response, outcome, every part read). *user_agent*: a search engine is asked to come
    back (429) for a page that would be indexed but for the texts its limits held back.
    *daily* False: verified Googlebot, which spends neither the daily budget nor the browse
    limiter on this page (web/verified_googlebot.py)."""
    if not rp._catalogue_ready():
        return rp._loading(), 'loading', None
    from web.search_api import charge_browse, charge_browse_texts
    try:
        charge_browse(caller, daily=daily, minute=daily)
    except APIError as exc:
        return rp._refused(exc), exc.code, None
    row = rp.catalogue_row(sys_id)
    if row is None:
        return rp.unknown_manuscript(sys_id), 'unknown_sys_id', None
    shelfmark = (row.get('shelfmark') or '').strip() or sys_id
    start = _start(raw_start)
    if not start:
        return _bad_start(sys_id, shelfmark, 0, status=400), 'bad_request', None
    calls = {'pages': tp.pages_reader(sys_id)}
    for provider in page_texts.PROVIDERS:
        calls[provider] = functools.partial(page_texts.read_manuscript_versions, sys_id, provider,
                                            fgp_enabled=tp.fgp_served())
    parts = await rp.read_parts(calls, pool, time.monotonic() + TEXT_DEADLINE_SECONDS)
    versions, unread = tp.versions_from(parts)
    if unread or not parts['pages'].read:
        return _try_again(sys_id, shelfmark), 'text_unread', False
    pages = parts['pages'].value or []
    total = len(versions) + len(pages)
    if start > max(1, total):
        return _bad_start(sys_id, shelfmark, total, status=404), 'no_such_text', None
    _, _, shown_pages = window(versions, pages, start)
    texts = {}
    if shown_pages:
        read = await rp.read_parts(
            {'texts': functools.partial(_read_page_texts, [page['uid'] for page in shown_pages])},
            pool, time.monotonic() + TEXT_DEADLINE_SECONDS)
        if not read['texts'].read:
            return _try_again(sys_id, shelfmark), 'text_unread', False
        texts = read['texts'].value or {}
    # One request for each text, before any is shown: the page ends where the requests do.
    paid, refusal = charge_browse_texts(caller, window_cost(versions, pages, texts, start), daily=daily,
                                        minute=daily)
    body, shown = render_text(sys_id, shelfmark, versions, pages, texts, start=start,
                              text_cap=tp.page_text_cap(),
                              library=(row.get('library_code') or '').strip(),
                              paid=paid, refusal=refusal)
    # Indexed only where every source shown is credited on the page and none is excluded.
    from web import manuscript_indexing as indexing
    decision = indexing.for_whole_text(body, versions, pages, texts, start=start, paid=paid)
    if decision.retryable and indexing.is_search_engine(user_agent):
        retry_after = str((getattr(refusal, 'headers', None) or {}).get('Retry-After') or 60)
        return rp._try_again_later(429, retry_after), 'retry', True
    response = rp._page(f'{shelfmark}: the whole text', body, indexable=decision.indexable,
                        canonical=indexing.canonical(decision, tp.manuscript_text_href(sys_id, start),
                                                     rp._browse_href(sys_id)))
    return response, 'text' if shown else 'no_text', True


def register_text_route(app, chosen_pool) -> None:
    """The route on *app*; *chosen_pool* gives the record page's pool (web/record_page.py)."""
    from web.api_hardening import _resolve_rate_limit_key
    from web.verified_googlebot import spends_daily_budget

    async def manuscript_whole_text(request: Request, sys_id: str) -> Response:
        started, caller = time.monotonic(), _resolve_rate_limit_key(request)
        status, outcome, complete = 500, 'error', None
        try:
            response, outcome, complete = await _text_answer(
                sys_id, request.query_params.get('from'), caller, chosen_pool(),
                request.headers.get('user-agent', ''), spends_daily_budget(request, caller))
            status = response.status_code
            return response
        finally:
            rp._capture(request, caller, started, 'text', status, outcome, None, complete)

    app.add_api_route(f'{rp.RECORD_PATH}/{{sys_id}}/{tp.TEXT_SEGMENT}', manuscript_whole_text,
                      methods=['GET'], include_in_schema=False)
