"""Feature flags for the web application."""

from __future__ import annotations

import os


def _env_enabled(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


WEB_PUZZLE_ENABLED = _env_enabled("WEB_PUZZLE_ENABLED", True)

# Visual Atlas Preview. Default OFF: the flag is the
# safety mechanism that keeps the not-yet-released beta surface (the /atlas
# page, its data routes, and the nav link) hidden in production until the
# public launch. Enable in the beta environment with ATLAS_PREVIEW_ENABLED=1.
# NOTE: this flag is necessary but NOT sufficient — the single authoritative
# predicate web/atlas_assets.py::atlas_preview_available() ANDs it with the
# baked-asset readiness state, so a flag-ON/asset-missing window still hides.
ATLAS_PREVIEW_ENABLED = _env_enabled("ATLAS_PREVIEW_ENABLED", False)

# Discovery Data Spine. Default OFF: the flag gates the
# not-yet-released discovery surfaces. Enable with DISCOVERY_ENABLED=1.
# NOTE: this flag is necessary but NOT sufficient — the single authoritative
# predicate web/discovery_assets.py::discovery_available() ANDs it with the
# discovery.db sidecar's startup-loaded readiness state, so a flag-ON/sidecar-
# missing (or incompatible/corrupt) window still hides cleanly.
DISCOVERY_ENABLED = _env_enabled("DISCOVERY_ENABLED", False)

# The public-release gate. Default OFF
# until release: while OFF, the (flag-gated) discovery surfaces that DO ship
# pre-release — currently only the /help "Confidence Bands & Methods" methods
# section — are noindexed (via web/discovery.py::discovery_methods_noindex(),
# which ANDs discovery_available() with NOT this flag) so search engines never
# index the pre-release methods copy. Flip to 1/true at the public launch
# to make those surfaces indexable — a dedicated flag so the
# noindex is a bounded pre-release window, never a forever de-index.
DISCOVERY_PUBLIC_RELEASED = _env_enabled("DISCOVERY_PUBLIC_RELEASED", False)

# Passage-matching parallels search, web surface. Default OFF:
# the flag gates the not-yet-released `method='passage'` option on
# POST /api/parallels and the method selector on web/pages/parallels.py.
# Enable with PASSAGE_PARALLELS_ENABLED=1. NOTE: this flag is necessary but
# NOT sufficient -- the single authoritative predicate
# web/passage_assets.py::passage_available() ANDs it with the passage
# index's startup-loaded readiness state (shared/passage_index.py::open_index
# is itself fail-closed: manifest, layout version, normalizer version, bit
# budgets, byte order, CSR sanity, declared-vs-actual file sizes), so a
# flag-ON/index-missing-or-corrupt window still hides cleanly.
PASSAGE_PARALLELS_ENABLED = _env_enabled("PASSAGE_PARALLELS_ENABLED", False)

# Multi-witness passage search: one work searched with SEVERAL of its
# witnesses at once, fused by rank. Default OFF and gated separately from
# PASSAGE_PARALLELS_ENABLED on purpose -- single-witness passage can stay
# broadly on while the costlier fan-out (N searches per request, N up to
# SEARCH_API_PASSAGE_MAX_WITNESSES) is validated in the wild. Necessary but
# not sufficient: passage_available() still has to be True, since there is
# nothing to fan out over without a loaded index.
PASSAGE_MULTI_WITNESS_ENABLED = _env_enabled("PASSAGE_MULTI_WITNESS_ENABLED",
                                             False)


# The public MCP server at /mcp that replaces
# the GenizahSearch GPT (OpenAI retires custom GPTs on 2026-12-11). Default OFF.
# NOTE: necessary but NOT sufficient -- web/mcp_server.py::register_mcp_server()
# also requires the /api/chatgpt facade to be registered, and registers no route
# at all otherwise, so a flag-ON/facade-missing window answers 404.
MCP_ENABLED = _env_enabled("MCP_ENABLED", False)


def manuscript_indexing_mode() -> str:
    """MANUSCRIPT_INDEXING_ENABLED's state: 'off' (unset, false, or anything not understood),
    'on' (1/true/yes/on) or 'withdraw' (any value starting with "withdraw")."""
    raw = (os.environ.get("MANUSCRIPT_INDEXING_ENABLED") or "").strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return "on"
    if raw.startswith("withdraw"):
        return "withdraw"
    return "off"


# Search engines may index the plain manuscript pages (/manuscript/<sys_id> and its /text).
# Default OFF: off, those pages, robots.txt, llms.txt and the sitemap say what they said
# before. NOTE: necessary but NOT sufficient -- web/manuscript_indexing.py indexes a page only
# when every source it shows is credited on the page (name, link, licence where recorded),
# and opens robots.txt and the sitemap only once some page could pass. "withdraw" is the only
# way back from on: robots.txt stays open so crawlers can read every page's noindex.
MANUSCRIPT_INDEXING_MODE = manuscript_indexing_mode()

# COMPOSITION_PHRASE_CANDIDATES_ENABLED (default OFF) is not read here: the search engine
# reads it on every call, in the web process and in its research workers alike, from
# shared/composition_phrase_switch.py -- the one place, shared with the desktop.


def web_fgp_enabled() -> bool:
    """Whether FGP transcriptions surface in the WEB version chooser.

    Layers an optional web-only override on top of the shared
    ``FGP_TRANSCRIPTIONS_ENABLED`` gate (the live one, re-read per call in
    ``shared/fgp_service.py``). When ``WEB_FGP_ENABLED`` is unset it defaults to
    the shared flag; when set it wins for the web app (e.g. disable on web while
    the shared/desktop default is on). Read per call so an env flip + restart
    takes effect without code changes. ``shared/`` must not import this.

    Default: ON — mirrors the shared
    ``FGP_TRANSCRIPTIONS_ENABLED`` default. Graceful no-op when the sidecar DB is
    absent. Disable on web only with ``WEB_FGP_ENABLED=0``.
    """
    shared_default = _env_enabled("FGP_TRANSCRIPTIONS_ENABLED", True)
    return _env_enabled("WEB_FGP_ENABLED", shared_default)
