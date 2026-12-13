# -*- coding: utf-8 -*-
"""Log levels for the libraries that log every request the web process makes.

httpx writes an INFO line for every request it sends ("HTTP Request: GET ... 200 OK"), and the
web process sends many: every Supabase call, and each MCP tool's call into the search API
(web/mcp_server.py). The web app gives the root logger no level of its own, but the MCP SDK does
when the public MCP server is on (``MCPServer()`` calls ``logging.basicConfig(level='INFO')`` with
a rich console handler), so those lines were written, formatted on the event loop's thread. On the
live server on 2026-12-13 they were 86K of 883K lines in 4.6 hours.

``quiet_request_loggers()`` sets httpx and httpcore to WARNING: their warnings and errors are still
written, their per-request lines are not. A level set on these loggers holds whatever handler or
root level anything else configures later. web/main.py calls it at import, before any request.
"""

import logging

# httpcore's own loggers are its children (httpcore.connection, httpcore.http11, ...): they take
# this level from it.
REQUEST_LOGGERS = ('httpx', 'httpcore')


def quiet_request_loggers() -> None:
    """httpx and httpcore at WARNING: no line per request, every warning and error kept."""
    for name in REQUEST_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
