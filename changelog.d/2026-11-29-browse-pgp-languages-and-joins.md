## [Unreleased] -- The API gives PGP's languages as names, says when a PGP text is a join's, and says what a Shelfmark search matches (web, branch `claude/vigorous-hopper-993370`)

Three findings of an AI agent's trial of the public API (2026-11-29), with the Bodleian
citations fixed beside them:

- **PGP's languages were single letters.** `/api/browse` (and the MCP tool
  `browse_manuscript_page`) gave `metadata.pgp.languages_primary` as
  `["H","e","b","r","e","w",",", ...]`: pgp.db stores each list as one string
  (`"Hebrew, Judaeo-Arabic"`), and `shared/browse_service.py::_pgp_sync` and
  `shared/search_serializer.py::_build_pgp_subset` called `list()` on it. Both now split it
  on its commas with `shared/document_service.py::split_pgp_languages`, the splitter the
  dossier export already had (`shared/export_dossier.py` now uses the shared one).
- **Nothing said that a PGP text is a join's.** For a manuscript whose PGP document is made
  of several fragments, the `pgp_transcription` is the document's text and can hold what is
  written on the others (PGP 8779: T-S AS 151.33 and T-S NS J384). `metadata.pgp.fragments`
  (additive) lists the document's fragments in PGP's order, from
  `shared/manuscript_record.py::document_fragments`, read strictly: a failed lookup makes the
  PGP group `null` with `enrichment_failed`, never a list of one. A PGP edition read by
  `version` has `edition.fragments`, its own document's, which need not be the page's
  (`web/search_api.py::_edition_fragments`). The MCP tool's `how_to_cite.scope` says it in the
  plain pages' words (`shared/page_texts.py::pgp_join_scope`, which
  `web/transcription_page.py` now uses too), for the document whose text was served.
- **What a Shelfmark search matches was not documented.** `search_mode="shelfmark"` returns
  every shelfmark that matches the query loosely, begins with it, or holds its parts in order,
  each possibly the start of a longer part (`T-S NS J22` returns 11 manuscripts, T-S NS J220 to
  J229 with it; `T-S A 12.12` finds T-S AS 12.123), in shelfmark order.
  `docs/SEARCH_API.md` ("Shelfmark search: what it matches"), the OpenAPI text of
  `search_mode` and the MCP tool's modes now say so, and that `GET /manuscript?shelfmark=` is
  the exact lookup.

Tests: `tests/test_browse_pgp_group.py` runs the real `_pgp_sync` over pgp.db's own shapes
through the endpoint and the MCP citation; `tests/test_shelfmark_mode_documented.py` checks
the documentation and its examples on the real `libraries.csv`. The four findings are closed,
so their fragment in `docs/open_issues.d/` is removed (they never received IDs).
