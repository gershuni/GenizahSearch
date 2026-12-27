# -*- coding: utf-8 -*-
"""The library image proxies' counters: a minute limit and a daily budget per address.

The routes in web/api.py that fetch a library's image, or its list of images, on a visitor's
behalf (``IMAGE_PROXY_ROUTES``) had no limit per address. From 2026-11-24 one client took about
25,000 a day through two of them (``/api/cambridge_image`` and ``/api/puzzle_folios``) from two
or three addresses, every one fetched from Cambridge.

``ImageProxyBudgetMiddleware`` charges each GET or HEAD request to one of those paths to the
caller's address (``_resolve_rate_limit_key``: the visitor, behind Cloudflare and nginx): first a
minute limit (``IMAGE_PROXY_MINUTE_LIMIT``, 1,000), so a request refused for its rate spends no
daily budget, then a trailing-24-hour budget (``IMAGE_PROXY_DAILY_LIMIT``, 6,000). A refusal is
429 with Retry-After, ``Cache-Control: no-store`` and the API's error envelope. Both variables are
read again on every request; 0 switches either off.

The defaults come from the nginx logs of 2026-11-16 to 2026-11-30: 1,187 days on which one
address with a browser's user agent asked for an image. The heaviest of those days made 2,866
image requests (the 99th percentile, 346) and the heaviest minute 408 (99th percentile, 93). The
bulk client made 10,000 to 17,800 a day per address, never more than 62 in a minute. So the daily
budget is twice the heaviest reader's day, and the minute limit, which cannot tell the two apart
(a reader's thumbnails arrive faster than the client's pulls), only stops a burst.

Not counted: an answer Cloudflare or the browser keeps never reaches the server; one route
calling another in process (``puzzle_ext_image`` -> ``_cambridge_image``) is not a request.
"""
from __future__ import annotations

import os
import re

from starlette.requests import Request
from starlette.responses import JSONResponse

from shared.api_errors import APIError
from web.api_hardening import DailyBudget, RateLimiter, _resolve_rate_limit_key

IMAGE_PROXY_DAILY_LIMIT_ENV = 'IMAGE_PROXY_DAILY_LIMIT'
IMAGE_PROXY_DAILY_LIMIT_DEFAULT = 6000
IMAGE_PROXY_MINUTE_LIMIT_ENV = 'IMAGE_PROXY_MINUTE_LIMIT'
IMAGE_PROXY_MINUTE_LIMIT_DEFAULT = 1000
IMAGE_PROXY_DAILY_LIMIT_MESSAGE = (
    'Daily image budget for this address reached. Bulk downloading is not permitted '
    '(https://genizahsearch.com/terms); for full-corpus research access, use '
    'https://genizahsearch.com/support.')

# The routes, by the name after /api/. These take the manuscript (or NLI image) in one path
# segment after the name ...
_ID_ROUTES = (
    'nli_image', 'nli_image_by_sysid', 'cambridge_image', 'manchester_image', 'jts_image',
    'katz_image', 'oxford_image', 'oxford_image_url', 'oxford_images', 'puzzle_folios',
    'puzzle_photo_size', 'puzzle_lines',
)
# ... this one a folder and a file name (the Bodleian's images, shared/bodleian_images.py) ...
_PAIR_ROUTES = ('bodleian_image',)
# ... and these take everything in the query.
_QUERY_ROUTES = ('proxy_image', 'puzzle_image', 'puzzle_ext_image')
IMAGE_PROXY_ROUTES = _ID_ROUTES + _PAIR_ROUTES + _QUERY_ROUTES

_IMAGE_PROXY_PATH_RE = re.compile(
    r'/api/(?:(?:' + '|'.join(_ID_ROUTES) + r')/[^/]+'
    r'|(?:' + '|'.join(_PAIR_ROUTES) + r')/[^/]+/[^/]+'
    r'|(?:' + '|'.join(_QUERY_ROUTES) + r'))'
)
_CHARGED_METHODS = frozenset({'GET', 'HEAD'})


def is_image_proxy_path(path: str) -> bool:
    """Whether a request to ``path`` is charged to the image counters."""
    return bool(_IMAGE_PROXY_PATH_RE.fullmatch(path or ''))


# The process's one pair.
MINUTE_LIMITER = RateLimiter(default_limit=IMAGE_PROXY_MINUTE_LIMIT_DEFAULT,
                             env_var=IMAGE_PROXY_MINUTE_LIMIT_ENV)
DAILY_BUDGET = DailyBudget(default_limit=IMAGE_PROXY_DAILY_LIMIT_DEFAULT,
                           env_var=IMAGE_PROXY_DAILY_LIMIT_ENV,
                           message=IMAGE_PROXY_DAILY_LIMIT_MESSAGE)


def _minute_limit() -> int:
    """The minute limit now; 0 or less is off. RateLimiter itself never goes below 1, so the
    switch is read here."""
    try:
        return int(os.environ.get(IMAGE_PROXY_MINUTE_LIMIT_ENV, str(IMAGE_PROXY_MINUTE_LIMIT_DEFAULT)))
    except ValueError:
        return IMAGE_PROXY_MINUTE_LIMIT_DEFAULT


def charge(caller: str, *, limiter=None, daily_budget=None) -> None:
    """Spend one request of *caller*'s counters; raises APIError (429, with Retry-After) when
    either refuses. *limiter* / *daily_budget* replace the shared pair (tests only)."""
    if _minute_limit() > 0:
        (limiter or MINUTE_LIMITER).check(caller)
    (daily_budget or DAILY_BUDGET).check(caller)


def _refusal(exc: APIError) -> JSONResponse:
    # no-store: a refusal belongs to one address and must never be kept for everyone.
    return JSONResponse({'error': {'code': exc.code, 'message': exc.message}},
                        status_code=exc.http_status,
                        headers={**(exc.headers or {}), 'Cache-Control': 'no-store'})


class ImageProxyBudgetMiddleware:
    """ASGI middleware: charges a request to an image proxy, and answers 429 itself when a
    counter is spent. Every other request passes through untouched.

    Registered in web/main.py inside the crawler check, so a refused crawler spends nothing.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if (scope.get('type') == 'http' and scope.get('method') in _CHARGED_METHODS
                and is_image_proxy_path(scope.get('path', ''))):
            try:
                charge(_resolve_rate_limit_key(Request(scope)))
            except APIError as exc:
                await _refusal(exc)(scope, receive, send)
                return
        await self.app(scope, receive, send)


def reset_for_tests() -> None:
    """Clear both counters. Called from an autouse fixture in tests/conftest.py.
    NEVER call this from production code paths."""
    MINUTE_LIMITER.reset_for_tests()
    DAILY_BUDGET.reset_for_tests()
