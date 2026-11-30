# -*- coding: utf-8 -*-
"""Answers for the requests agents send that should have worked.

The server logs show agents guessing their way to a manuscript: the API's documentation
without ``/api``, a GET where POST is meant, a shelfmark where a system number goes. Some of
these misses now work:

- ``/api/browse`` reads ``page`` as ``p_num``;
- the documentation's guessed addresses redirect to the real ones (``DOC_GUESSES``,
  ``API_DOC_GUESSES``);
- a shelfmark in the record page's path, ``/manuscript/<shelfmark>``, redirects to the lookup
  ``/manuscript?shelfmark=<shelfmark>``; ``/manuscripts`` and ``/manuscripts/<x>`` redirect to
  the record page's own address (``record_target``);
- ``/api/manuscript/<sys_id>``, ``/api/manuscripts/<sys_id>`` and
  ``/api/chatgpt/manuscript/<sys_id>`` redirect to ``/api/browse?sys_id=<sys_id>``, and
  ``/api/chatgpt/manuscript-details/<sys_id>?section=...`` to the details' query form.

Every redirect goes to an address that ``/llms.txt`` lists or that the API itself serves. The
rest are still refused, with the same status, but each refusal says what to send instead:

- ``GET /api/search`` and ``GET /mcp``: 405 with ``Allow: POST``, and where the
  documentation is;
- a shelfmark sent to ``/api/browse``, as ``shelfmark=`` or as the ``sys_id``: 400, with the
  address that looks a shelfmark up. It is answered before the request model's general
  refusal of unknown names, which would only say "Extra inputs are not permitted";
- a guessed record address under ``/api`` that names no system number: 404, with the
  addresses that read a manuscript and look a shelfmark up.

The routes stay where they were: ``web/search_api.py`` (``/api/search``, ``/api/browse``),
``web/mcp_server.py`` (``/mcp``) and ``web/record_page.py`` (``/manuscript``, which also
registers ``register_record_guesses``). ``web/main.py`` registers the rest: the documentation
redirects beside the ``/api`` mount, and ``register_api_guesses`` on the mounted application.
"""
from __future__ import annotations

import re
from typing import Optional
from urllib.parse import quote, urlencode

from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse, Response

from shared.api_errors import APIError
from shared.manuscript_details import SECTIONS
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

API_DOCS = '/api/docs'
API_SPEC = '/api/openapi.json'
API_REDOC = '/api/redoc'
SEARCH_API_DOC = 'https://github.com/gershuni/GenizahSearch/blob/master-main/docs/SEARCH_API.md'
MCP_DOCS = SEARCH_API_DOC + '#mcp-server'
RECORD = '/manuscript'                      # web/record_page.py::RECORD_PATH
API_BROWSE = '/api/browse'
DETAILS = '/api/chatgpt/manuscript-details'

# The documentation's guessed addresses at the site's root, each seen in a server log, and where
# each goes. /openapi.json, /docs and /api/ are redirected in web/main.py.
DOC_GUESSES = {
    '/redoc': API_REDOC,
    '/swagger': API_DOCS,
    '/api-docs': API_DOCS,
    '/swagger.json': API_SPEC,
    '/SEARCH_API.md': SEARCH_API_DOC,
    '/docs/SEARCH_API.md': SEARCH_API_DOC,
}
# The same under /api, as the mounted application sees them: without the /api prefix.
API_DOC_GUESSES = {
    '/swagger.json': API_SPEC,
    '/v1/openapi.json': API_SPEC,
    '/SEARCH_API.md': SEARCH_API_DOC,
}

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


# --- addresses guessed for one manuscript ----------------------------------------------------

# The names a guessed record address carries its manuscript in, in the order they are read. The
# value is a system number if it is all digits, and a shelfmark otherwise, whatever its name.
_MANUSCRIPT_NAMES = ('sys_id', 'shelfmark', 'q', 'query', 'search', 'id')
# A system number of the corpus (99...), as the record page serves them. Only it is read as a
# system number in a guessed address: a shelfmark may begin with digits (`3381/49`, `151/2`).
_corpus_number = CORPUS_SYS_ID_RE.fullmatch
# What may follow a system number in the record page's address: its whole text, or one page.
_RECORD_TAIL = re.compile(r'text|page/[^/]+')
# The locators carried over to /api/browse (both count pages from 1).
_BROWSE_PAGE_NAMES = ('page', 'p_num')

_READ_ONE = (f'One manuscript as JSON: GET {API_BROWSE}?sys_id=<sys_id>, where <sys_id> is its '
             f'system number (digits only). Its record as plain HTML: GET {RECORD}/<sys_id>.')
_LOOK_UP = (f'To look a shelfmark up, open {RECORD}?shelfmark=<shelfmark>, or search for it with '
            'POST /api/search and "search_mode": "shelfmark"; each result gives its sys_id.')


def _redirect(target: str) -> RedirectResponse:
    """A 307 that no cache keeps, so each guess is answered by what the site serves now."""
    return RedirectResponse(target, status_code=307, headers={'Cache-Control': 'no-store'})


def _not_found(message: str) -> JSONResponse:
    """A 404 in the framework's own shape, ``{"detail": ...}``, that says what to send."""
    return JSONResponse({'detail': message}, status_code=404, headers={'Cache-Control': 'no-store'})


def shelfmark_lookup(shelfmark: str) -> str:
    """The record page's lookup of *shelfmark*."""
    return f'{RECORD}?shelfmark={quote(shelfmark, safe="")}'


def record_target(rest: str) -> Optional[str]:
    """Where ``/manuscript/<rest>`` or ``/manuscripts/<rest>`` goes, or None for nowhere.

    A corpus system number first keeps what follows it only when that names the record's whole
    text or one of its pages. Anything else is a shelfmark, slashes and all (``L-G Bib. 2/34``,
    ``3381/49``). Nothing at all is the record page's own address, which says what to give it.
    """
    rest = rest.strip().strip('/').strip()
    if not rest:
        return RECORD
    first, _, tail = rest.partition('/')
    if _corpus_number(first):
        if not tail:
            return f'{RECORD}/{first}'
        return f'{RECORD}/{first}/{quote(tail)}' if _RECORD_TAIL.fullmatch(tail) else None
    return shelfmark_lookup(rest)


def shelfmark_in_path(sys_id: str) -> Optional[RedirectResponse]:
    """The answer to ``/manuscript/<sys_id>`` when *sys_id* is not a corpus system number: a
    redirect to the lookup of it as a shelfmark. None for one, which the record answers."""
    if _corpus_number(sys_id):
        return None
    return _redirect(record_target(sys_id) or RECORD)


def _named_manuscript(params) -> str:
    """The first manuscript a guessed address names in its query, or ''."""
    for name in _MANUSCRIPT_NAMES:
        value = (params.get(name) or '').strip()
        if value:
            return value
    return ''


def register_record_guesses(app) -> None:
    """The record page's guessed addresses. Call after the record's own routes: a route added
    later never takes an address that an earlier one answers."""

    async def longer_record_path(first: str, rest: str) -> Response:
        # /manuscript/<first>/<rest> that no page of the record answered.
        target = record_target(f'{first}/{rest}')
        if target is None:
            raise HTTPException(404)
        return _redirect(target)

    async def plural(request: Request) -> Response:
        rest = request.path_params.get('rest')
        target = record_target(rest if rest is not None else _named_manuscript(request.query_params))
        if target is None:
            raise HTTPException(404)
        return _redirect(target)

    app.add_api_route(RECORD + '/{first}/{rest:path}', longer_record_path, methods=['GET'],
                      include_in_schema=False)
    app.add_api_route(RECORD + 's', plural, methods=['GET'], include_in_schema=False)
    app.add_api_route(RECORD + 's/{rest:path}', plural, methods=['GET'], include_in_schema=False)


def _api_record(request: Request) -> Response:
    """``/api/manuscript[s][/<x>]`` and ``/api/chatgpt/manuscript/<x>``: a system number goes to
    ``/api/browse``; anything else is told how to read a manuscript and look a shelfmark up."""
    params = request.query_params
    rest = request.path_params.get('rest')
    named = rest.strip().strip('/').strip() if rest is not None else _named_manuscript(params)
    if _corpus_number(named):
        query = [('sys_id', named)] + [(name, params[name]) for name in _BROWSE_PAGE_NAMES if name in params]
        return _redirect(f'{API_BROWSE}?{urlencode(query)}')
    if named:
        return _not_found(f'There is no such address. {_READ_ONE} \'{named}\' is not a system '
                          'number; if it is a shelfmark, ' + _look_it_up(named))
    return _not_found(f'There is no such address. {_READ_ONE} {_LOOK_UP}')


def _details_in_path(request: Request) -> Response:
    """``/api/chatgpt/manuscript-details/<sys_id>``: with a section, the details' query form;
    without one, what that form takes."""
    params = request.query_params
    sys_id = request.path_params['rest'].strip().strip('/').strip()
    number = bool(_corpus_number(sys_id))
    if number and params.get('section') in SECTIONS and 'sys_id' not in params:
        return _redirect(f'{DETAILS}?{urlencode([("sys_id", sys_id), *params.multi_items()])}')
    shown = sys_id if number else '<sys_id>'
    return _not_found(f'sys_id and section go in the query string: GET {DETAILS}?sys_id={shown}'
                      f'&section=<section>, where <section> is one of {", ".join(SECTIONS)}. '
                      'A long section continues: send the reply\'s next_offset as offset, with the '
                      'same snapshot.')


def _redirect_to(target: str):
    async def answer() -> Response:
        return _redirect(target)
    return answer


def register_doc_guesses(app, guesses: dict) -> None:
    """A GET route at each guessed documentation address, redirecting to its target."""
    for path, target in guesses.items():
        app.add_api_route(path, _redirect_to(target), methods=['GET'], include_in_schema=False)


def register_api_guesses(api_app) -> None:
    """The guessed addresses under ``/api``, on the mounted application (paths without ``/api``).
    Call after ``register_chatgpt_api``."""
    register_doc_guesses(api_app, API_DOC_GUESSES)

    async def record(request: Request) -> Response:
        return _api_record(request)

    async def details(request: Request) -> Response:
        return _details_in_path(request)

    for path in ('/manuscript', '/manuscripts', '/manuscript/{rest:path}', '/manuscripts/{rest:path}',
                 '/chatgpt/manuscript/{rest:path}'):
        api_app.add_api_route(path, record, methods=['GET'], include_in_schema=False)
    api_app.add_api_route('/chatgpt/manuscript-details/{rest:path}', details, methods=['GET'],
                          include_in_schema=False)
