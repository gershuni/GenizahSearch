## [Unreleased] -- A crawler's page is freed 5 s after it leaves, not 30-60 s (web, branch `claude/crawler-pages-freed-sooner`)

After v12.3.2 the website still stopped for 1.8-2.3 s about every 14 s (py-spy on production,
2026-12-13: three stops in 45 s, each with one line of Python held while nothing else ran), and
page changes still took 2-6 s when one landed. Each stop is a full garbage collection walking
every page still in memory, and most of those were crawlers' pages: Google's renderer stays
connected about 33 s and its page was then kept NiceGUI's 30 s more, and Meta's, Yandex's and
ElevenLabs' crawlers opened no socket here, so NiceGUI deleted their pages only 60 s after building
them.

- A page a crawler or an automated browser asked for goes `CRAWLER_PAGE_SECONDS` (5 s) after its
  socket drops (`web/framework_patches.py::_patch_page_keep`).
- A page for a crawler taken never to open a socket (`web/crawler_visibility.py::never_connects_user_agent`:
  Meta's, ElevenLabs', Common Crawl and the AI-training fetchers) is deleted 5 s after it is sent,
  unless it connected. Every other page keeps NiceGUI's 60 s: a browser whose socket names a page
  that is gone reloads it, and Google's renderer can connect late. Yandex is left off: its
  documentation says it renders some pages.
- A person's page dropped from inside a crawler's disconnect no longer inherits the crawler's time
  (nothing in the app does that today).
- `/_internal/memstat` `page_keep` adds `crawler_seconds` and `crawler_pages_dropped_unconnected`.
