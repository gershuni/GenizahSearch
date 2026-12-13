## [Unreleased] -- Crawlers' pages are no longer kept five minutes, and three crawlers are kept off /browse (web, branch `claude/website-nav-performance-22c8f9`)

### Fixed
- **The web process stopped for 3-4 s about every 24 s, for every reader.** Measured 2026-12-13
  on the live server: 779 stops in 4.6 hours, each on the CPU, none waiting on input or output.
  A py-spy sample showed both stops in its window as one trivial line of Python held for 4 s
  while every other thread was idle: garbage collection. It walked the pages that crawlers left
  behind: from 00:00 to 05:18 UTC they built about 4,600 pages an hour against fewer than 120 from
  people, and opened about 4,000 sockets an hour. Since v12.2.0 every page whose socket drops is
  kept five minutes, up to 200 at once, so crawler pages kept all 200 places full. A page asked
  for by a crawler or an automated browser (its user agent,
  `web/crawler_visibility.py::is_automated_user_agent`) now gets NiceGUI's own 30 s again
  (`web/framework_patches.py::_patch_page_keep`), which also leaves the 200 places to readers.
  `/_internal/memstat` counts them in `page_keep.crawler_pages_not_kept`.
- **robots.txt keeps GoogleOther, Meta's web indexer and ElevenLabs' crawler off `/browse`**
  (`BROWSE_LIMITED_ROBOTS_AGENTS`), and only there: their group repeats every rule of the general
  group. They built about 1,900 of the 4,600 crawler pages an hour (GoogleOther about 1,070,
  Meta's about 710, ElevenLabs' about 120) and bring no readers. GoogleOther is Google's research
  crawler and its rules affect no Google product: Google Search's own crawler keeps `/browse`.
  Meta's and ElevenLabs' pages do not say outright that they honour robots.txt; if they keep
  coming, the next step is to refuse them at the server.
