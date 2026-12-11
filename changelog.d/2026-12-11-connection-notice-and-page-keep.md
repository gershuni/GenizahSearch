## [Unreleased] -- Coming back to a page: no reload after a short absence, and a quiet "Connection lost" notice (web, branch `claude/zen-meitner-old3w8`)

### Fixed
- **The "Connection lost" notice was unreadable in the dark theme.** It is
  NiceGUI's own card, painted white unless Quasar's dark mode is on; this site's
  themes do not use Quasar's, so the dark theme's light text sat on white
  (measured 1.10:1). It now takes the theme's own colours in every theme
  (9.85:1 in dark, 13.35:1 for the bold line). The "Message too long" card is
  the same element and is fixed with it.
- **The notice was English on a Hebrew page.** NiceGUI translates it only for
  the one language given to `ui.run`. Both notices are now written in Hebrew
  when the page is Hebrew (`web/connection_notice.py`).

### Changed
- **The notice is one small line, and waits 5 seconds.** It was a 256 x 103 px
  card over the sidebar's last buttons, 2 seconds after any drop. It is now a
  single line at the bottom centre of the page, with a small spinner where the
  warning sign was, shown only when the page has been disconnected for 5
  seconds, and gone the moment the page reconnects. A visitor who comes back
  to a tab no longer meets a notice that came up while the tab was hidden: its
  delay starts over at the return.
- **A page reconnects the moment you come back to it.** When the tab is viewed
  again, or the browser reports the network back, the page retries at once
  where socket.io waited out its schedule of 1 to 5 seconds. Measured in
  Chromium against the app: up to 3.4 s before, under 0.1 s after; behind an
  attempt left hanging on a websocket that never answers, 20.3 s before.
  Setting: `RECONNECT_WAKE_ENABLED` (default on).
- **A page is kept for 5 minutes after its connection drops, not 30 seconds.**
  A laptop that slept, a phone, or a background tab the browser froze came back
  after the server had deleted the page, and the page reloaded. It now resumes
  where it was (measured: a 45 s outage reloaded before; 45 s and 150 s outages
  resume now). The socket's ping is unchanged (24 s, 12 s): the time is set for
  the page (`web/framework_patches.py::_patch_page_keep`), not through
  `NICEGUI_RECONNECT_TIMEOUT`, which NiceGUI also derives the ping from.
  Setting: `RECONNECT_PAGE_KEEP_SECONDS` (default 300; 0 restores the old
  rule).
- **The cost is memory, and it is limited.** A kept page held about 2.1 MB in
  a local measurement (160 pages, +336 MB), and a page the visitor navigated
  away from is kept as long. At most `RECONNECT_PAGE_KEEP_MAX` pages (default
  200, about 420 MB at the worst) wait at once; past that a page whose
  connection drops gets the 30-second rule again. `/_internal/memstat` shows
  `page_keep` (`seconds`, `max`, `waiting`).

A restart of the website still reloads every open page, and so does the
browser's Back button: neither is changed here.
