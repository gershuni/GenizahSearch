## [Unreleased] -- A daily budget on the library image proxies; the bulk downloader answered 403 (web, branch `claude/image-proxy-budget-db243a`)

### Changed
- **The library image routes now have a limit per address.** From 2026-11-24 one client took about
  25,000 images a day from Cambridge through `/api/cambridge_image` and `/api/puzzle_folios`, from
  two or three addresses; nothing limited it, and it risked Cambridge throttling the site. Every
  image proxy (`/api/nli_image`, `nli_image_by_sysid`, `cambridge_image`, `manchester_image`,
  `jts_image`, `katz_image`, `oxford_image`, `oxford_image_url`, `oxford_images`, `proxy_image`,
  `puzzle_image`, `puzzle_ext_image`, `puzzle_folios`) now spends a minute limit
  (`IMAGE_PROXY_MINUTE_LIMIT`, 1,000) and then a trailing-24-hour budget
  (`IMAGE_PROXY_DAILY_LIMIT`, 6,000), keyed on the visitor's address behind Cloudflare and nginx.
  Over either, the answer is 429 with Retry-After and `Cache-Control: no-store`
  (`web/image_proxy_limits.py`, registered in `web/main.py` inside the crawler check).
- **Readers are not refused.** The defaults come from 14 days of the server's logs: the heaviest
  day of an address with a browser's user agent made 2,866 image requests and its heaviest minute
  408; the bulk client made 10,000 to 17,800 a day per address. A Browse visit reading two
  30-page manuscripts page by page spends 120. Images kept by Cloudflare or the browser are not
  counted.
- **The bulk downloader is answered 403.** The budget holds it to 6,000 a day per address, which
  only halves what it takes, so its user agent (`GenizahArchiveDownloader`) joins the SEO tools
  and ShapBot that `web/main.py` refuses before any route runs (`web/crawler_visibility.py`);
  robots.txt stays reachable and disallows it.
