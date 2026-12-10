"""Neutral exception module shared by web and shared layers.

APIError lives here rather than in
web/api_hardening.py, which would force shared/fjms_service.validate_filter_values
to do a `shared -> web` lazy import. Keeping APIError in shared/ avoids
that dependency inversion: shared/ depends only on stdlib, web/ depends on
shared/, never the reverse.

Both `web/api_hardening.py` AND `shared/fjms_service.validate_filter_values`
import APIError from here. This module deliberately imports NOTHING from
the web layer or any web framework (nicegui, fastapi, starlette).
"""

import logging
from typing import Optional


logger = logging.getLogger(__name__)


# Error code taxonomy (lowercase snake_case, stable, contractual).
# These codes are part of the public API surface — the skill consumer
# branches on `code` strings, so renaming any of them is a breaking change.
ERROR_CODES = frozenset({
    'invalid_request',
    'invalid_combination',  # cross-field validation rejection (responsa_options/mode coupling, gap/metadata-mode coupling).
    'invalid_mode',
    'query_required',
    'query_too_long',
    'limit_too_high',
    'unknown_filter_key',
    'unresolvable_filter_value',
    'filter_vocabulary_unavailable',  # R2-#3: fail-closed when vocabulary loader fails
    'filter_unavailable',  # 503 (#17): the filters were valid but could not be applied; the request is never run without them
    'rate_limited',
    'disabled',
    'localhost_only',
    'internal_error',
    # /api/browse additions:
    'locator_conflict',
    'manuscript_page_not_found',
    'core_timeout',
    'research_worker_stopped',
    # /api/parallels additions:
    'composition_required',     # text.strip() empty
    'composition_too_long',     # len(text.strip()) > COMPOSITION_LENGTH_CAP (20000)
    # Heavy-mode concurrency additions:
    'heavy_search_busy',        # 503 — heavy-mode concurrency budget (SEARCH_API_HEAVY_CONCURRENCY) exhausted; fail-fast, Retry-After set
    # Scrape limits: one caller could pull thousands of requests in hours and reader
    # searches queued behind its searches.
    'search_busy',              # 503 — synchronous interactive-mode concurrency budget (SEARCH_API_INTERACTIVE_CONCURRENCY) exhausted; fail-fast, Retry-After set
    'daily_limit_reached',      # 429 — per-address trailing-24 h budget (SEARCH_API_DAILY_LIMIT) across search, browse and parallels; Retry-After set
    # /api/parallels method='passage' additions:
    'passage_unavailable',        # 503 — PASSAGE_PARALLELS_ENABLED off, or the passage index did not load
    'passage_scope_unsupported',  # 400 — method='passage' + filters.library includes 'LOCAL' (include mode); the passage index has no Local-corpus records
    'passage_search_busy',        # 503 — passage-matching concurrency budget (SEARCH_API_PASSAGE_CONCURRENCY) exhausted; fail-fast, Retry-After set
    'passage_option_unsupported', # 400 — method='passage' + boundary_mode != 'full'; passage has no cross-paragraph/token-boundary concept
    # Multi-witness passage search additions:
    'passage_multi_witness_unavailable',  # 503 — PASSAGE_MULTI_WITNESS_ENABLED off
    'witnesses_require_passage_method',   # 400 — witnesses[] sent with method='chunk'; the chunk engine unions concatenated chunks and needs no fusion
    'witnesses_and_text_conflict',        # 400 — both `text` and `witnesses` supplied; never silently pick one
    'witnesses_required',                 # 400 — witnesses[] supplied but not one entry resolved to searchable text
    'too_many_witnesses',                 # 400 — more than SEARCH_API_PASSAGE_MAX_WITNESSES entries
    'witness_too_long',                   # 400 — a PASTED witness exceeds COMPOSITION_LENGTH_CAP (a resolved reference is skipped-and-reported instead)
    'sort_requires_multi_witness',        # 400 — sort='fused'/'witness_count' without witnesses[]
    # The website's Extended variant level runs only as a background job:
    'background_job_required',            # 400 — search_mode=variants_extended sent to synchronous /api/search; use /api/search/jobs
    'editions_unavailable',               # 400 -- sources='editions' where the scholarly editions are not searched (EDITIONS_SEARCH_ENABLED, readiness)
    'edition_not_found',                  # 404 -- GET /api/browse version= names no edition of that manuscript
    'translations_unavailable',           # 400 -- sources='translations' where the editions index holds no translations
    'catalog_unavailable',                # 400 -- search_mode='catalog' where the catalogue text search is not served (CATALOG_TEXT_SEARCH_ENABLED, readiness)
    # Responsa (shared/responsa_match.py::refuse_unsupported_stars): a word of stars
    # only (it matches every word) and a star word whose letters hold punctuation are
    # refused with a message, never answered with an empty list.
    'responsa_unsupported_star',          # 400
    # A Responsa query still over Config.MAX_EXPANDED_TERMS after every step
    # down (variants, Judeo-Arabic, %, #) -- it was a 500.
    'responsa_query_too_large',           # 400
    # Paging /api/search (web/search_paging.py):
    'invalid_cursor',                     # 400 -- a cursor this server did not issue, or past the deepest position
    'cursor_mismatch',                    # 400 -- a cursor sent with another search than the one it came from
    'cursor_expired',                     # 409 -- the index changed, or the server restarted, since the cursor was issued
    'paging_interrupted',                 # 503 -- a later page's search came back without a complete, fixed order; Retry-After set
})

# Surfaced in top-level `warnings: []` arrays, NOT as errors.
WARNING_CODES = frozenset({
    'query_downgraded',
    # The result may be incomplete; more may exist. /api/search: the engine read its
    # candidate limit (Config.SEARCH_LIMIT), so `total` counts the matches it reached.
    # /api/search and /api/parallels: a background job reached the
    # website's time limit and returned what it had found.
    'results_cut_off',
    # Editions search (2026-11): sources='all' asked where the scholarly editions are not
    # searched (answered from the automatic transcriptions); the editions leg failed or
    # could not start (the results are the automatic transcriptions' alone).
    'editions_unavailable',
    'editions_skipped',
    # sources='editions_translations' where the editions index holds no translations: the
    # results are the editions' alone (translations plan).
    'translations_unavailable',
    # /api/browse version= on an edition whose page was not identified: the locator and
    # image are the manuscript's first page.
    'page_not_identified',
    # /api/parallels additions:
    'truncated_to_200',         # parallels group count exceeds 200; top 200 returned
    # method='passage' additions:
    'passage_text_lookup_failed',  # a row was DROPPED (never rendered) because its display-text lookup failed; carries a `count` field
    # Multi-witness: a witness that could not be resolved to searchable text
    # was SKIPPED, not fatal -- rejecting a 17-witness request over one stale
    # reference wastes the sixteen the caller can still have. Carries `count`
    # and a per-witness `witnesses` list saying which failed and why.
    'witness_ref_unresolved',
    # Multi-witness: an entry resolving to text ALREADY supplied by an earlier
    # witness was skipped. Not an unresolved reference -- it resolved fine --
    # and reported separately so a caller is not sent hunting for a stale
    # shelfmark. Searching it would spend a witness slot to re-derive rows
    # already in hand and then count them twice, inflating `witness_count`
    # and `fusion_score`. Carries `count` and a `witnesses` list naming each
    # skipped entry and the one it duplicates.
    'witness_duplicate_skipped',
    # Chunk method (shared/composition_windows.py). Each carries the numbers
    # it names: the text has fewer words than chunk_size and was searched as
    # one chunk (`words`, `chunk_size`, `effective_chunk_size`); fewer than
    # two words, nothing searched (`words`, `minimum`).
    'text_shorter_than_chunk_size',
    'text_too_short',
    # /api/search: this page reaches the deepest position a cursor may (SEARCH_API_MAX_DEPTH)
    # and more results matched; no next_cursor is given.
    'paging_depth_reached',
})


class APIError(Exception):
    """Semantic API error. Raised inside handlers and validators.

    Caught by the per-endpoint `wrap_endpoint` / `_build_envelope_response`
    helper from web.api_hardening (per-endpoint, NOT global).

    Args:
        code: One of ERROR_CODES (lowercase snake_case). Unknown codes log
            a warning but are not rejected — the taxonomy can evolve, the
            wrapper renders whatever code is supplied.
        message: Human-readable message. Logs use this; the skill consumer
            branches on `code`, not message text.
        http_status: HTTP status to return in the envelope. Defaults to 400.
        headers: Optional HTTP headers to propagate (notably Retry-After
            for rate_limited responses).
    """

    def __init__(
        self,
        code: str,
        message: str,
        http_status: int = 400,
        headers: Optional[dict] = None,
    ):
        if code not in ERROR_CODES:
            logger.warning(
                "APIError raised with unknown code %r; allowed: %s",
                code, sorted(ERROR_CODES),
            )
        self.code = code
        self.message = message
        self.http_status = http_status
        self.headers = headers or {}
        super().__init__(f"{code}: {message}")
