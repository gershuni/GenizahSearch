## [Unreleased] -- Verified Googlebot is not held to the plain pages' daily budgets (web, branch `web/googlebot-daily-exemption`)

The sitemap now sends search engines to the plain record and whole-text pages, and both spend per-address daily budgets meant against bulk copying: 2,000 records a day, and 2,000 browse requests a day with one request for each text shown. Google crawls from few addresses. On 2026-12-13 three of them each fetched up to 15,900 Browse pages, so a crawl moved to the plain pages would be refused at 2,000 a day.

- With `GOOGLEBOT_DAILY_EXEMPT_ENABLED` on (default off), a request from verified Googlebot spends no daily budget on `/manuscript/<id>` and `/manuscript/<id>/text`. The per-minute limiters still apply, so Google is still slowed when it asks too fast.
- Verified means a Googlebot user agent and an address in the ranges Google publishes for Googlebot. A thread started at startup fetches that list once a day, an hour after a failure, and keeps the last good one; a request only reads it (`web/verified_googlebot.py`).
- Fails closed: with the switch off, no list yet, a list older than 14 days, or one naming a network broader than /16 (IPv4) or /32 (IPv6), every caller spends its daily budget as before.
- Unchanged: the manuscript-details API and MCP, the shelfmark lookup, each transcribed page's own page, Browse, and every other crawler.
