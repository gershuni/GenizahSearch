## [Unreleased] -- What a page says before its scripts run: one language, plain links, record titles, crawler files (web, branch `claude/seo-quick-wins`)

Most of a page arrives over the websocket, so a client that runs no scripts (link previews,
most AI fetchers, some crawlers) read little more than a "connection lost" notice. Nothing here changes the
crawler policy: the plain record pages (`/manuscript/...`) stay `noindex`, closed to
crawlers in robots.txt and canonical to `/browse`.

- **One language per page.** The `<html>` tag said `lang="he"` on every page and
  `og:locale` was `he_IL` whatever the page was written in. Both now follow the language the
  page is written in (the visitor's), with `dir`; the default description is in that
  language, and the keywords and `content-language` tags are gone. The home page, Start
  Here, About and Help have a title and description in that language (`web/site_head.py`;
  the template patch in `web/framework_patches.py`).
- **A plain block on the information pages, for clients that run no scripts.** `/`, `/start`,
  `/about` and `/help` carry a `<noscript>` block, as `/browse` does: the page's own heading and
  the sentence under it, word for word, and plain links to the main pages. A crawler that renders
  the page gets nothing from it (a `<noscript>` block is inert there); it reads what the page
  itself draws, which already has one `<h1>` and real links in the side menu and footer
  (`tests/test_info_pages_in_a_browser.py` checks both in Chromium).
- **A manuscript's title and description.** The title names the holding library; the
  description gives the shelfmark, catalogue title and library in the page's language, and
  leaves out a title that only repeats a call number. Catalogue facts only.
- **A system number the catalogue does not have** is `noindex` on `/browse`. A
  `/browse?shelfmark=` that names one manuscript for certain
  (`MetadataManager.unique_shelfmark_sys_id`) is canonical to its system number.
- **Structured data.** The About block uses the canonical (lower-case) address and the
  page's language; the Organization's logo is the square icon; a Dataset block states the
  MiDRASH transcriptions' DOI and CC BY 4.0 licence as the home page cites them.
- **llms.txt** no longer lists the API contract beside the sitemap as if it could be crawled
  (robots.txt closes `/api/`), and tells the address to cite from the one to read.
- **The crawler files.** Each manuscript sitemap is built once, kept compressed, and only
  once the catalogue has been read to the end; the sitemaps, robots.txt and llms.txt send a
  `Cache-Control` and no session cookie. `/static/...?v=<content hash>` is immutable for a
  year. `/page/` moves to `/page` with a 308 instead of a 307.
