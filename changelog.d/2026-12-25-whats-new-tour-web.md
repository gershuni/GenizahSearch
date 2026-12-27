## [Unreleased] -- What's New since your version, with a tour: the website (web, branch `claude/whats-new-web`)

### Added

- **A quiet sign that there is news**, for a returning reader only: one line on the home page under the search
  block, on three different days at most, a dot, and a link in the header (on a phone, a row of the side
  menu and a dot on the bar's Menu). Nothing opens or moves by itself. Closing the line, opening the page or
  taking the tour ends it everywhere (`web/whats_new.py`, `web/components/whats_new_sign.py`).
- **`/whats-new` since any version** (`?since=12.4.0`; Earlier and Later move it): a card for each change that can be
  pointed at, with "Show me", then every version's changes, each in a block that opens. Links to a version
  (`/whats-new#v12.4.0`) open its block. The page starts from the version the reader last saw.
- **The tour**: the site goes to each place, rings the control, and a strip at the foot of the screen says what is
  new. It points and never acts, and what the pages it opens do by themselves is not taken for the reader's
  place, last search or history; what the reader does on them is. Only a tour's page loads its script (`web/static/js/whats_new_tour.js`).
  "Show me" on a card opens the tour of all the cards at that one, with Previous and Next to the others. Its card is
  small, at the foot's right, and can be minimized: a small tab stays on the pages the reader goes on to, and leads
  back to the same stop (`web/static/js/whats_new_tab.js`).
- **A reader away for more than the session's 14 days** still gets their news: a copy of what they have seen is kept in the
  browser's own storage. No new cookie.

### Changed

- The stops' sentences say what the page says, on a phone too (`shared/whats_new_stops.py`). A stop for the list of
  Browse by Identification: its three views, and selecting manuscripts in it. In Hebrew "Show me" addresses the
  reader in the plural, as the rest of the site does.
- `/reset-hints` forgets what the reader has seen of the news as well.

### Removed

- The dated lines of the header's New Features! menu and its card on a phone (`web/release_announcement.py`, the
  version keys and gates in `web/main.py`), with their translations. What a reader had opened there is
  read once, so it is not news again. The launch of an AI listing is a stop, shown while it is live;
  `AI_LAUNCH_ANNOUNCE_UNTIL` now decides the home page's AI tools card alone.

### Tests

- `tests/test_whats_new_web.py`, `tests/render_smoke/test_whats_new_render.py` (in place of `test_whats_new_banner.py`),
  `tests/test_whats_new_tour_browser.py` (a real browser).
- The desktop makes its own tab bar (`genizah_app.py::init_ui`): on Linux PyQt would not measure the names of
  the one Qt makes, and two tests of the names' width failed there.
