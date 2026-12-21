# -*- coding: utf-8 -*-
"""Verified Googlebot: the one crawler the plain pages' daily budgets let through.

The sitemap sends search engines to the plain record and whole-text pages
(web/manuscript_indexing.py), and those pages spend per-address daily budgets meant against
bulk copying (web/manuscript_limits.py, web/search_api.py). Google crawls from few addresses:
on 2026-12-13 three of its addresses each fetched up to 15,900 Browse pages a day, so a crawl
moved to the plain pages would be refused at 2,000 a day. With ``GOOGLEBOT_DAILY_EXEMPT_ENABLED``
on, a request from verified Googlebot spends no daily budget on those two pages, and on the
whole-text page none of the per-minute browse limiter either: that page costs one request a
text, and once Cloudflare stopped refusing Google (2026-12-17) the limiter alone refused it
381-620 whole texts a day (2026-12-19..21), which Google reads as server errors. The record
page keeps its 30-a-minute limiter (it never refused Google), and no other page, API or MCP
door is changed.

- **Verified** means both: the user agent says Googlebot, and the caller's address
  (``web.api_hardening._resolve_rate_limit_key``, the visitor as nginx gives it) is in the
  ranges Google publishes for Googlebot (``RANGES_URL``). A user agent alone proves nothing.
- **Refreshed off the request path.** A daemon thread started at startup fetches the list
  once a day (an hour after a failure) and keeps the last good one; a request only reads it.
  A list older than ``MAX_AGE_SECONDS`` is not used.
- **Fails closed.** Switch off (the default), no list yet, a list that failed its checks, an
  address that does not parse: the request spends its daily budget as before. A response
  naming a network broader than ``MIN_PREFIX`` is refused whole.
"""
from __future__ import annotations

import ipaddress
import json
import logging
import os
import threading
import time
import urllib.request

logger = logging.getLogger(__name__)

EXEMPT_ENV = 'GOOGLEBOT_DAILY_EXEMPT_ENABLED'
RANGES_URL = 'https://developers.google.com/static/search/apis/ipranges/googlebot.json'
USER_AGENT_MARK = 'googlebot'
REFRESH_SECONDS = 24 * 3600
RETRY_SECONDS = 3600
MAX_AGE_SECONDS = 14 * 24 * 3600
FETCH_TIMEOUT_SECONDS = 20
MAX_BYTES = 1_000_000
# The broadest network taken from the list, per address family.
MIN_PREFIX = {4: 16, 6: 32}

_lock = threading.Lock()
_networks: tuple = ()
_created = ''
_fetched_at = 0.0   # time.monotonic() of the last good list
_thread = None
_stop = threading.Event()


def enabled() -> bool:
    """The switch, read per request: on for 1, true, yes or on."""
    return (os.environ.get(EXEMPT_ENV) or '').strip().lower() in ('1', 'true', 'yes', 'on')


def parse_ranges(payload) -> tuple:
    """The networks of Google's googlebot.json, or ValueError for anything that is not one."""
    prefixes = payload.get('prefixes') if isinstance(payload, dict) else None
    if not isinstance(prefixes, list) or not prefixes:
        raise ValueError('no prefixes')
    networks = []
    for entry in prefixes:
        text = (entry.get('ipv4Prefix') or entry.get('ipv6Prefix')) if isinstance(entry, dict) else None
        if not isinstance(text, str):
            raise ValueError('a prefix with no network')
        network = ipaddress.ip_network(text.strip(), strict=False)
        if network.prefixlen < MIN_PREFIX[network.version]:
            raise ValueError(f'a network broader than /{MIN_PREFIX[network.version]}: {network}')
        networks.append(network)
    return tuple(networks)


def fetch_ranges(url: str = RANGES_URL, timeout: float = FETCH_TIMEOUT_SECONDS) -> tuple:
    """(networks, Google's creationTime) read from *url*; raises on any failure."""
    with urllib.request.urlopen(url, timeout=timeout) as response:
        if getattr(response, 'status', 200) != 200:
            raise ValueError(f'HTTP {response.status}')
        body = response.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError('response too large')
    payload = json.loads(body.decode('utf-8'))
    return parse_ranges(payload), str(payload.get('creationTime') or '')


def refresh_once(fetch=fetch_ranges) -> bool:
    """Fetch the list and keep it; on failure keep the previous one. True when a list was kept."""
    global _networks, _created, _fetched_at
    try:
        networks, created = fetch()
    except Exception as exc:  # noqa: BLE001 -- any failure keeps the previous list
        logger.warning('Googlebot ranges not refreshed (%s: %s); keeping %d networks',
                       type(exc).__name__, exc, len(_networks))
        return False
    with _lock:
        _networks, _created, _fetched_at = networks, created, time.monotonic()
    logger.info('Googlebot ranges: %d networks (Google created %s)', len(networks), created or '?')
    return True


def current_networks() -> tuple:
    """The kept list, or () when there is none or it is older than MAX_AGE_SECONDS."""
    with _lock:
        networks, fetched_at = _networks, _fetched_at
    if not networks or time.monotonic() - fetched_at > MAX_AGE_SECONDS:
        return ()
    return networks


def is_verified(user_agent, address) -> bool:
    """True only with the switch on, a Googlebot user agent and an address in the kept list."""
    if not enabled() or USER_AGENT_MARK not in (user_agent or '')[:512].lower():
        return False
    networks = current_networks()
    if not networks:
        return False
    try:
        ip = ipaddress.ip_address((address or '').strip())
    except ValueError:
        return False
    if ip.version == 6 and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return any(ip in network for network in networks if network.version == ip.version)


def spends_daily_budget(request, caller: str) -> bool:
    """For the plain record and whole-text pages: False for verified Googlebot, else True.
    The whole-text page also lets it skip the browse limiter (web/manuscript_text_page.py)."""
    return not is_verified(request.headers.get('user-agent', ''), caller)


def _loop() -> None:
    while not _stop.is_set():
        _stop.wait(REFRESH_SECONDS if refresh_once() else RETRY_SECONDS)


def start() -> bool:
    """Start the refresh thread once, when the switch is on (web/main.py, at startup)."""
    global _thread
    if not enabled():
        return False
    with _lock:
        if _thread is not None and _thread.is_alive():
            return True
        _stop.clear()
        _thread = threading.Thread(target=_loop, name='googlebot-ranges', daemon=True)
        _thread.start()
    return True


def reset_for_tests() -> None:
    """Stop the thread and forget the list. NEVER call this from production code paths."""
    global _networks, _created, _fetched_at, _thread
    _stop.set()
    with _lock:
        _networks, _created, _fetched_at, _thread = (), '', 0.0, None
