# -*- coding: utf-8 -*-
"""The manuscript-details counters: one owner for the two doors to the same records.

The details route (``/api/chatgpt/manuscript-details``, web/chatgpt_details.py, which MCP
also reaches) and the plain record page (``/manuscript``, web/record_page.py) give out the
same catalogue records. So they spend the same counters, per caller address
(``_resolve_rate_limit_key``): a 30-a-minute limiter and a daily budget (2,000 a day,
``MANUSCRIPT_DETAILS_DAILY_LIMIT``). Without that the page would be a
second way to copy the catalogue.

``charge`` spends them once per request: the minute limiter first, so a request refused for
its rate spends no daily budget. ``SEARCH_API_MODE`` is not consulted here: it switches the
API off, and the record page is a page.
"""
from __future__ import annotations

from web.api_hardening import DailyBudget, RateLimiter

DETAILS_DAILY_LIMIT_ENV = 'MANUSCRIPT_DETAILS_DAILY_LIMIT'
DETAILS_DAILY_LIMIT_DEFAULT = 2000
DETAILS_DAILY_LIMIT_MESSAGE = (
    'Daily manuscript-details budget for this address reached. Bulk downloading is not '
    'permitted (https://genizahsearch.com/terms); for full-corpus research access, use '
    'https://genizahsearch.com/support.')
DETAILS_MINUTE_LIMIT_DEFAULT = 30


def make_details_daily_budget():
    """Per-address trailing-24 h budget for the manuscript details, apart from the search budget.

    One client fetched 54,044 details in 14 days under the
    30-a-minute limiter. MCP calls reach the details handler with the visitor's address
    (web/mcp_server.py), so they count here too; MCP initialize and tools/list never reach it.
    """
    return DailyBudget(default_limit=DETAILS_DAILY_LIMIT_DEFAULT, env_var=DETAILS_DAILY_LIMIT_ENV,
                       message=DETAILS_DAILY_LIMIT_MESSAGE)


# The process's one pair. RateLimiter reads SEARCH_API_RATE_LIMIT over its default, as the
# details route's own limiter did before it moved here.
MINUTE_LIMITER = RateLimiter(default_limit=DETAILS_MINUTE_LIMIT_DEFAULT)
DAILY_BUDGET = make_details_daily_budget()


def charge(caller: str, *, limiter=None, daily_budget=None, daily: bool = True) -> None:
    """Spend one request of *caller*'s counters; raises APIError (429, with Retry-After) when
    either refuses. *limiter* / *daily_budget* replace the shared pair (tests only).
    *daily* False spends the minute limiter only: the record page passes it for verified
    Googlebot (web/verified_googlebot.py); the details route never does."""
    (limiter or MINUTE_LIMITER).check(caller)
    if daily:
        (daily_budget or DAILY_BUDGET).check(caller)


def reset_for_tests() -> None:
    """Clear both counters. Called from an autouse fixture in tests/conftest.py.
    NEVER call this from production code paths."""
    MINUTE_LIMITER.reset_for_tests()
    DAILY_BUDGET.reset_for_tests()
