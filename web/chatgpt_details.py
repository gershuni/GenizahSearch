"""Bounded, cached, local-only manuscript details for GPT Actions."""
import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
import json
import re
import secrets
import time

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from shared.manuscript_details import SECTIONS, load_section
from web.api_hardening import API_CHANNEL_SCOPE_KEY
from web.chatgpt_pagination import MCP_PAGE_BYTES, mcp_escaped_size
# The counters have one owner, shared with the plain record page; the names are kept here
# for the callers that import them from this module.
from web.manuscript_limits import (  # noqa: F401
    DETAILS_DAILY_LIMIT_DEFAULT,
    DETAILS_DAILY_LIMIT_ENV,
    DETAILS_DAILY_LIMIT_MESSAGE,
    make_details_daily_budget,
)

MAX_SECTION_BYTES = 1024 * 1024
MAX_CACHE_BYTES = 8 * 1024 * 1024
MAX_ENTRIES = 32
MAX_ACTIVE = 2
TTL = 600
WAIT_SECONDS = 10
PAGE_BYTES = 70000
PAGE_ROWS = 10
# MCP: records' escaped size, leaving room for this response's own envelope and
# warnings once escaped (web/chatgpt_pagination.py, MCP_SERVER_PLAN.md D9).
MCP_DETAILS_RECORD_BYTES = MCP_PAGE_BYTES - 8_000


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')


def prepare_section(sys_id, section, loader):
    rows, availability = loader(sys_id, section)
    encoded = []
    size = 0
    for row in rows:
        raw = encode(row)
        size += len(raw)
        if size > MAX_SECTION_BYTES or len(raw) > PAGE_BYTES:
            raise ValueError('Section exceeds the transfer allowance; consult the website.')
        encoded.append(raw)
    return {'rows': encoded, 'bytes': size, 'availability': availability,
            'snapshot': secrets.token_urlsafe(18), 'created': time.monotonic(),
            'generated_at': datetime.now(timezone.utc).isoformat()}


def load_web_section(sys_id, section):
    """Supply the web application's local cache to the shared record reader."""
    if section.startswith('nli_'):
        from web.state import state
        return load_section(sys_id, section, nli_cache=getattr(state.meta_mgr, 'nli_cache', None))
    return load_section(sys_id, section)


def capture_details_event(request, response, started) -> None:
    """One ``search_api_request`` per call (endpoint ``manuscript_details``), refusals included:
    the daily budget's 429, the minute limit's, an invalid request, busy. Never raises."""
    from web.api_hardening import (_resolve_rate_limit_key, api_channel, capture_api_event,
                                   request_ua_family)
    try:
        if response is None:  # the handler raised
            status, error_code = 500, 'internal_error'
        else:
            status, error_code = response.status_code, None
            if status >= 400:
                try:
                    error_code = json.loads(response.body)['error']['code']
                except Exception:
                    pass
        capture_api_event(endpoint='manuscript_details', mode=None,
                          latency_seconds=time.monotonic() - started, result_count=None,
                          status_code=status, error_code=error_code,
                          client_ip=_resolve_rate_limit_key(request), channel=api_channel(request),
                          ua_family=request_ua_family(request))
    except Exception:
        pass


def register_manuscript_details(app, owner, loader=load_web_section, limiter=None, daily_budget=None):
    """*limiter* / *daily_budget*: tests only. By default the route spends the counters it
    shares with the plain record page (web/manuscript_limits.py)."""
    from web import manuscript_limits
    cache = OrderedDict()
    active = {}
    if limiter is None:
        limiter = manuscript_limits.MINUTE_LIMITER
    if daily_budget is None:
        daily_budget = manuscript_limits.DAILY_BUDGET

    def error(code, message, status, headers=None):
        return JSONResponse({'error': {'code': code, 'message': message}}, status_code=status,
                            headers={'Cache-Control': 'no-store', **(headers or {})})

    async def load(key):
        try:
            record = await asyncio.to_thread(prepare_section, *key, loader)
            while cache and (len(cache) >= MAX_ENTRIES or
                             sum(item['bytes'] for item in cache.values()) + record['bytes'] > MAX_CACHE_BYTES):
                cache.popitem(last=False)
            cache[key] = record
            return record
        finally:
            active.pop(key, None)

    async def details(request: Request):
        # A route of the GPT facade, so its channel is 'chatgpt' unless the MCP adapter
        # already marked the call 'mcp' (web/chatgpt_api.py::_mark_chatgpt).
        request.scope.setdefault(API_CHANNEL_SCOPE_KEY, 'chatgpt')
        started, response = time.monotonic(), None
        try:
            response = await answer(request)
            return response
        finally:
            capture_details_event(request, response, started)

    async def answer(request: Request):
        caller = owner(request)
        if isinstance(caller, Response):
            return caller
        from shared.api_errors import APIError
        try:
            # The minute limiter first: a request refused for its rate spends no daily budget.
            manuscript_limits.charge(caller, limiter=limiter, daily_budget=daily_budget)
        except APIError as exc:
            return error(exc.code, str(exc), exc.http_status, getattr(exc, 'headers', {}))
        query = request.query_params
        sys_id = query.get('sys_id', '')
        section = query.get('section', '')
        try:
            offset = int(query.get('offset', '0'))
            if (set(query) - {'sys_id', 'section', 'offset', 'snapshot'} or
                    not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', sys_id) or
                    section not in SECTIONS or offset < 0):
                raise ValueError()
        except ValueError:
            return error('invalid_request', 'Use a returned sys_id, a supported section and nonnegative offset.', 400)
        key = (sys_id, section)
        for old_key, item in list(cache.items()):
            if time.monotonic() - item['created'] >= TTL:
                del cache[old_key]
        record = cache.get(key)
        snapshot = query.get('snapshot')
        if (offset and not snapshot) or (snapshot and (record is None or record['snapshot'] != snapshot)):
            return error('details_expired', 'This snapshot expired or was evicted. Restart at offset 0; do not combine snapshots.', 409)
        if record is None:
            if key not in active:
                if len(active) >= MAX_ACTIVE:
                    return error('details_busy', 'Details retrieval is busy; retry later.', 503, {'Retry-After': '5'})
                active[key] = asyncio.create_task(load(key))
                # Retrieve failures even if the caller disconnects or times out.
                active[key].add_done_callback(lambda task: None if task.cancelled() else task.exception())
            try:
                record = await asyncio.wait_for(asyncio.shield(active[key]), timeout=WAIT_SECONDS)
            except TimeoutError:
                return error('details_pending', 'Local details retrieval is still running; retry the same request later.', 503, {'Retry-After': '5'})
            except ValueError:
                return error('details_too_large',
                             'Section could not be prepared within the transfer allowance; consult the website.', 503)
            except Exception:
                return error('details_unavailable', 'The local source lookup failed; no conclusion about records can be drawn.', 503)
        rows = record['rows']
        if offset > len(rows) or (offset == len(rows) and offset != 0):
            return error('invalid_offset', 'Follow next_offset from the preceding page.', 400)
        # The page budget is the caller's, chosen here at page selection so that a
        # cached snapshot serves GPT and MCP callers alike (MCP_SERVER_PLAN.md D9).
        if request.scope.get(API_CHANNEL_SCOPE_KEY) == 'mcp':
            record_bytes, measure = MCP_DETAILS_RECORD_BYTES, mcp_escaped_size
        else:
            record_bytes, measure = PAGE_BYTES, len
        selected = []
        size = 0
        for raw in rows[offset:offset + PAGE_ROWS]:
            if size + measure(raw) > record_bytes:
                break
            selected.append(json.loads(raw))
            size += measure(raw)
        if rows[offset:] and not selected:
            # Only reachable under the MCP budget: prepare_section caps every row at
            # PAGE_BYTES. An empty page would repeat this offset forever.
            return error('details_too_large', 'A single record exceeds this client\'s transfer allowance; consult the website.', 503)
        next_offset = offset + len(selected)
        warnings = [{'code': 'local_source_coverage', 'message':
                     'Local records only, not an exhaustive bibliography. Empty results do not establish absence; legacy source lookups may also return no rows on failure.'}]
        if record['availability'] in ('unavailable', 'not_cached'):
            warnings.append({'code': record['availability'], 'message': 'This source is unavailable locally; no external request was made.'})
        return JSONResponse({
            'sys_id': sys_id, 'section': section, 'provider': section.split('_')[0].upper(),
            'availability': record['availability'], 'generated_at': record['generated_at'],
            'snapshot': record['snapshot'], 'offset': offset, 'returned': len(selected),
            'available': len(rows), 'next_offset': next_offset if next_offset < len(rows) else None,
            'records': selected, 'warnings': warnings,
        }, headers={'Cache-Control': 'no-store'})

    app.add_api_route('/chatgpt/manuscript-details', details, methods=['GET'], include_in_schema=False)
