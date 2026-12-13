"""Crawler visibility policy for non-document web app URLs."""

import re

ARCHIVE_USER_AGENT_TOKENS = (
    'archive.org_bot',
    'special_archiver',
    'ia_archiver',
    'ia_archiver-web.archive.org',
)

# SEO-tool crawlers: no search-engine visibility value, but they walk the
# ~255K-manuscript sitemap 24/7 (SemrushBot at ~7K /browse
# requests/day drove the web process to its cgroup MemoryHigh cap within
# ~12h of every restart). Deliberately does NOT include Googlebot/bingbot
# (real SEO) or ClaudeBot (negligible volume). nginx carries the same list
# as the PRIMARY enforcement layer; this app-side list is defense-in-depth
# and the source of truth for robots.txt generation.
SEO_TOOL_USER_AGENT_TOKENS = (
    'semrushbot',
    'siteauditbot',
    'ahrefsbot',
    'ahrefssiteaudit',
    'mj12bot',
    'dotbot',
    'blexbot',
    'dataforseobot',
    'serpstatbot',
    # Not an SEO tool, but blocked for the same reason:
    # 278,784 requests in 14 days to 2026-11-27, ~28,855 /browse page builds in one day,
    # unknown operator, no visitors referred.
    'shapbot',
    # A bulk image downloader: 145,645 requests from 2026-11-24 to 2026-11-30, about 25,000 a
    # day through /api/cambridge_image and /api/puzzle_folios from two or three addresses, every
    # one fetched from Cambridge; no Browse page ever loaded.
    'genizaharchivedownloader',
)

# Canonical product tokens for robots.txt (case matters for readability;
# matching above is lowercase-substring so these need no parity guarantee).
SEO_TOOL_ROBOTS_AGENTS = (
    'SemrushBot',
    'SiteAuditBot',
    'SemrushBot-BA',
    'AhrefsBot',
    'AhrefsSiteAudit',
    'MJ12bot',
    'DotBot',
    'BLEXBot',
    'DataForSeoBot',
    'serpstatbot',
    'ShapBot',
    'GenizahArchiveDownloader',
)

# The plain record page (web/record_page.py, AI traffic PR 3a) and everything under it.
# robots.txt lets only the fetchers that act on a person's request at it, and its pages are
# noindex, until web/manuscript_indexing.py finds a page whose every source is credited on it
# (behind MANUSCRIPT_INDEXING_ENABLED, default off). The
# noindex below stays the fallback for any response under it that sets no header of its own,
# and the archive crawlers are refused it at run time whatever that module decides.
RECORD_PAGE_PATH = '/manuscript'

# The paths every group of robots.txt refuses (web/api.py::robots_txt).
GENERAL_DISALLOWED_PATHS = (
    '/admin',
    '/auth/',
    '/profile',
    '/settings',
    '/corrections',
    '/lists',
    '/reset-hints',
    '/api/',
)

# The fetchers that act on a person's request, not crawlers that collect text. A crawler
# obeys only the group that names it, so their group repeats every rule of the general
# group except RECORD_PAGE_PATH.
PERSON_FETCHER_ROBOTS_AGENTS = (
    'ChatGPT-User',
    'Claude-User',
    'Perplexity-User',
)

# The manuscript viewer. Every visit builds the whole interactive page, as for a reader.
BROWSE_PATH = '/browse'

# Crawlers refused BROWSE_PATH, and only that: each builds one full page per manuscript and
# brings no readers to it. From 00:00 to 05:18 UTC on 2026-12-13 crawlers built about 4,600
# pages an hour against fewer than 120 from people, and these three about 1,900 of them
# (GoogleOther about 1,070, Meta's web indexer about 710, ElevenLabs' crawler about 120); Meta's
# began at about 1,500 an hour on 2026-12-09. Garbage collection over the pages crawlers left
# stopped the web process for 3-4 s about every 24 s, for every reader. GoogleOther is Google's
# research crawler: its rules affect no Google product, so Google Search (Googlebot) is
# unchanged. Their group repeats every rule of the general group, since a crawler obeys only
# the group that names it.
BROWSE_LIMITED_ROBOTS_AGENTS = (
    'GoogleOther',
    'GoogleOther-Image',
    'GoogleOther-Video',
    'Meta-WebIndexer',
    'ElevenlabsCrawler',
)

# A user agent that announces an automated client: the test the analytics tags make in the
# browser (web/analytics_bot_filter.py::AUTOMATED_JS), plus Meta's crawlers, which do not
# say "bot". tests/test_page_keep.py checks that it flags everything AUTOMATED_JS flags.
_AUTOMATED_USER_AGENT_RE = re.compile(
    r'bot/|\bbot\b|crawl|spider|slurp|headless|lighthouse|googleother|google-inspectiontool'
    r'|google-agent|mediapartners-google|adsbot|apis-google|feedfetcher'
    r'|meta-webindexer|meta-externalagent|meta-externalfetcher|facebookexternalhit',
    re.IGNORECASE,
)

# Internet Archive should preserve public pages, not implementation assets or
# transient app states that are not useful as standalone archived documents.
ARCHIVE_DISALLOWED_PATHS = (
    '/_nicegui/',
    '/static/',
    '/favicon.ico',
    '/search',
    '/parallels',
    '/admin',
    '/auth/',
    '/profile',
    '/settings',
    '/corrections',
    '/lists',
    '/reset-hints',
    '/api/',
    RECORD_PAGE_PATH,
)

ARCHIVE_RUNTIME_BLOCKED_PATHS = (
    '/_nicegui/',
    '/static/',
    '/favicon.ico',
    '/search',
    '/parallels',
    RECORD_PAGE_PATH,
)

NON_INDEXABLE_PATH_PREFIXES = (
    '/_nicegui/',
    '/static/',
    RECORD_PAGE_PATH,
)

NON_INDEXABLE_EXACT_PATHS = (
    '/favicon.ico',
)


def is_archive_crawler(user_agent: str | None) -> bool:
    """Return True for known Internet Archive crawler user agents."""
    ua = (user_agent or '').lower()
    return any(token in ua for token in ARCHIVE_USER_AGENT_TOKENS)


def is_automated_user_agent(user_agent: str | None) -> bool:
    """Return True for a user agent that says it is a crawler or an automated browser."""
    return bool(user_agent) and _AUTOMATED_USER_AGENT_RE.search(user_agent) is not None


# Crawlers taken never to run a page, so never to open its socket: Meta's and ElevenLabs' (nginx,
# 07:00-07:20 UTC on 2026-12-13: their 547 pages opened no socket, where Googlebot and GoogleOther
# opened one for nearly every page), Facebook's link-preview fetcher, Common Crawl (its FAQ says
# it runs no JavaScript), and the AI-training fetchers measured not to run scripts. Their page is
# dropped soon after it is sent (web/framework_patches.py). A crawler missing here only keeps
# NiceGUI's own 60 s; one wrongly here would be refused if it ran the page late, and reload it, so
# a crawler that can run pages never belongs: Google's, Bing's, Apple's, and Yandex's (its
# documentation says it renders some pages, though none of its 108 here opened a socket).
_NEVER_CONNECTS_RE = re.compile(
    r'meta-webindexer|meta-externalagent|facebookexternalhit|elevenlabscrawler'
    r'|gptbot|claudebot|ccbot|bytespider',
    re.IGNORECASE,
)


def never_connects_user_agent(user_agent: str | None) -> bool:
    """Return True for a crawler known never to open the page's socket (it runs no scripts)."""
    return bool(user_agent) and _NEVER_CONNECTS_RE.search(user_agent) is not None


def is_seo_tool_crawler(user_agent: str | None) -> bool:
    """Return True for known SEO-tool crawler user agents (Semrush etc.)."""
    ua = (user_agent or '').lower()
    return any(token in ua for token in SEO_TOOL_USER_AGENT_TOKENS)


def should_block_seo_tool_request(path: str, user_agent: str | None) -> bool:
    """Return True when an SEO-tool crawler requests anything but robots.txt.

    robots.txt stays reachable so these crawlers can read their Disallow
    group and deregister the site (RFC 9309 treats a 4xx robots.txt as
    "allow all", which would keep them probing forever).
    """
    return (path or '/') != '/robots.txt' and is_seo_tool_crawler(user_agent)


def _path_matches_rule(path: str, rule: str) -> bool:
    """Match request paths using conservative robots-style path prefixes."""
    normalized = path or '/'
    if rule.endswith('/'):
        return normalized == rule[:-1] or normalized.startswith(rule)
    return normalized == rule or normalized.startswith(f'{rule}/')


def should_block_archive_request(path: str, user_agent: str | None) -> bool:
    """Return True when an archive crawler requests a non-user-facing path."""
    return (
        is_archive_crawler(user_agent)
        and any(_path_matches_rule(path, rule) for rule in ARCHIVE_RUNTIME_BLOCKED_PATHS)
    )


def should_mark_noindex(path: str) -> bool:
    """Return True for assets and API endpoints that should not appear in search."""
    normalized = path or '/'
    return (
        normalized in NON_INDEXABLE_EXACT_PATHS
        or any(_path_matches_rule(normalized, rule) for rule in NON_INDEXABLE_PATH_PREFIXES)
    )


def is_slash_redirect(method: str, path: str, status: int, location: str | None) -> bool:
    """True for Starlette's redirect of ``/page/`` to ``/page`` (redirect_slashes), which it sends
    as a 307, a temporary move: the caller makes it a 308 so search engines keep one address.

    Only a GET or HEAD, only the trailing slash taken off, the query kept as it was; every other
    redirect (``/chatgpt``, sign-in, the record page's lookups) is left alone.
    """
    from urllib.parse import urlsplit
    if status != 307 or method not in ('GET', 'HEAD') or len(path) < 2 or not path.endswith('/'):
        return False
    try:
        target = urlsplit(location or '')
    except ValueError:
        return False
    return target.path == path.rstrip('/') and target.path != ''
