## [Unreleased] -- Search engines are no longer refused whole texts for their rate (web, branch `claude/google-search-indexing-issues-3c976b`)

- **Verified Googlebot spends no per-minute browse limiter on the whole-text page**
  (`/manuscript/<id>/text`). That page costs one /api/browse request for each text it shows, so
  once Cloudflare stopped refusing Google's Browse fetches (2026-12-17) and its crawl grew
  tenfold, the limiter alone refused Google 381-620 whole texts a day (2026-12-19..21), as a
  429 that Search Console counts as a server error. Verified is unchanged: a Googlebot user agent
  and an address in Google's published ranges, with `GOOGLEBOT_DAILY_EXEMPT_ENABLED` on
  (`web/verified_googlebot.py`); `web/search_api.py::charge_browse` and `charge_browse_texts` take
  `minute=False` from that page only.
- Unchanged: the record page's 30-a-minute limiter (it never refused Google), /api/browse, each
  transcribed page's own page, the details API and MCP, and every other caller of the
  whole-text page.
- Deploy: code only; the switch is already on in production, so the change applies at the
  restart.
