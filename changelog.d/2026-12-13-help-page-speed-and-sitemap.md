## [Unreleased] -- The Help Center opens about a second faster; the sitemap leaves out a noindex /help (web, branch `claude/website-nav-performance-22c8f9`)

### Fixed
- **The Help Center waited for a corpus-wide count on every view.** `/help` read the per-band
  claim counts of its methods section with a query that joins every claim to its display evidence:
  about 1.1 s warm and up to 4 s cold on a 233K-claim sidecar, measured locally, matching the
  1.1-1.7 s (and up to 6.5 s) time to first byte measured on the live page. The counts are now read
  once per loaded sidecar (`shared/discovery_service.py::get_band_claim_counts`, keyed on the path
  and version, like the launch statistics). A failed read is not kept, so the next view retries it.
- **`/sitemap-static.xml` listed `/help` while `/help` carries noindex** (the pre-release methods
  section; `web/discovery.py::discovery_methods_noindex`). Search engines report a listed noindex
  page as an error. `/help` is listed again once it may be indexed.
