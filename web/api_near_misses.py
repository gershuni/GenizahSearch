# -*- coding: utf-8 -*-
"""Answers for the requests an agent sent that should have worked (AI traffic plan, PR 3d).

A server log showed one agent making about 3,000 requests to find one manuscript. Some of
its misses now work: ``/api/browse`` reads ``page`` as ``p_num``. The rest are still refused,
with the same status, but each refusal says what to send instead:

- ``GET /api/search`` and ``GET /mcp``: 405 with ``Allow: POST``, and where the
  documentation is;
- a shelfmark sent to ``/api/browse``, as ``shelfmark=`` or as the ``sys_id``: 400, with the
  address that looks a shelfmark up. It is answered before the request model's general
  refusal of unknown names, which would only say "Extra inputs are not permitted".

The routes stay where they were: ``web/search_api.py`` (``/api/search``, ``/api/browse``)
and ``web/mcp_server.py`` (``/mcp``). The redirects of the guessed documentation addresses
are in ``web/main.py``, beside the ``/api`` mount.
"""
from __future__ import annotations

import re
from urllib.parse import quote

from starlette.responses import JSONResponse

from shared.api_errors import APIError

API_DOCS = '/api/docs'
API_SPEC = '/api/openapi.json'
MCP_DOCS = 'https://github.com/gershuni/GenizahSearch/blob/master-main/docs/SEARCH_API.md#mcp-server'

SEARCH_IS_POST = (
    '/api/search takes POST, not GET: send a JSON body, for example '
    '{"query": "T-S 12.123", "search_mode": "shelfmark"}. '
    f'The API is described at {API_DOCS} (OpenAPI: {API_SPEC}).'
)
MCP_IS_POST = (
    'This is an MCP server: an MCP client sends its requests here by POST (Streamable HTTP, '
    'JSON responses); there is no GET stream. How to connect, and the tools: '
    f'{MCP_DOCS}. The REST API is described at {API_DOCS}.'
)

# The OpenAPI description of the browse route's `page` (the model has no such field: the
# handler renames it before the model is built).
BROWSE_PAGE_PARAMETER = {
    'name': 'page',
    'in': 'query',
    'required': False,
    'description': 'Another name for p_num, read as p_num. Given with p_num, the two must agree.',
    'schema': {'type': 'integer', 'minimum': 1},
}

_SYSTEM_NUMBER = re.compile(r'[0-9]+')


def post_only(message: str) -> JSONResponse:
    """The 405 a route that takes only POST gives a GET: ``Allow: POST``, and ``message`` in
    ``detail``, where the framework's own 405 says "Method Not Allowed"."""
    return JSONResponse({'detail': message}, status_code=405, headers={'Allow': 'POST'})


def _look_it_up(shelfmark: str) -> str:
    return (f'open /manuscript?shelfmark={quote(shelfmark, safe="")}, or search for it with '
            'POST /api/search and "search_mode": "shelfmark"; each result gives its sys_id.')


def check_sys_id(params: dict) -> None:
    """Check a browse request's ``sys_id`` before the request model, in place.

    A shelfmark is a 400 ``invalid_request`` that says how to look it up: as ``shelfmark=``, or
    as a ``sys_id`` that is not all digits (every system number is). An empty ``sys_id`` is a 400
    too: with page 1 as the default it would otherwise be looked up and answer 404. Spaces around
    a system number are dropped. A missing ``sys_id`` is left to the model ("Field required").
    """
    if 'shelfmark' in params:
        shelfmark = (params['shelfmark'] or '').strip()
        raise APIError(
            'invalid_request',
            '/api/browse takes a manuscript\'s system number as sys_id, not a shelfmark. '
            f'To look up the shelfmark \'{shelfmark}\', '
            + _look_it_up(shelfmark),
            http_status=400,
        )
    if 'sys_id' not in params:
        return
    sys_id = (params['sys_id'] or '').strip()
    if not sys_id:
        raise APIError(
            'invalid_request',
            'sys_id is empty: it takes a manuscript\'s system number, digits only, as in a search '
            'result\'s locator.sys_id.',
            http_status=400,
        )
    if not _SYSTEM_NUMBER.fullmatch(sys_id):
        raise APIError(
            'invalid_request',
            f'\'{sys_id}\' is not a system number: sys_id takes a manuscript\'s system number, '
            'digits only, as in a search result\'s locator.sys_id. '
            f'If \'{sys_id}\' is a shelfmark, ' + _look_it_up(sys_id),
            http_status=400,
        )
    params['sys_id'] = sys_id


def read_page_as_p_num(params: dict) -> None:
    """Rename ``page`` to ``p_num`` in place (both count from 1). Both given with different
    values is a 400 ``locator_conflict``. Call after both are cast to integers."""
    if 'page' not in params:
        return
    page = params.pop('page')
    if 'p_num' in params and params['p_num'] != page:
        raise APIError(
            'locator_conflict',
            f'page and p_num name different pages (page={page}, p_num={params["p_num"]}); '
            'send one of them. page is another name for p_num.',
            http_status=400,
        )
    params['p_num'] = page
