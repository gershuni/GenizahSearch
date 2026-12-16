## [Unreleased] -- Links to MiDRASH's search of full manuscripts from Paris, the Vatican and Oxford (web, branch `claude/kind-clarke-e3k40m`)

MiDRASH, whose automatic transcriptions this site searches, runs its own Hebrew Manuscripts
Search (mssearch.midrash.eu) over its next batch: full manuscripts, not Genizah fragments, from
Paris, the Vatican and Oxford. They are not in this site's index. The website now sends a reader
there, always to a new tab and always saying it is MiDRASH's site. Each link is a small note
(small type, a small icon), never a card or a tip: the search is MiDRASH's, on MiDRASH's site.

- **Home page:** a note under the search box.
- **Search page:** one note right under the search line (above Gap and Tabular), which each
  search rewrites. Before a search it names the site; after a search in Exact, Variants (any
  level) or Fuzzy, whether it found results, found none or the filters hide them all, it reads
  "Search these words in full manuscripts from Paris, the Vatican and Oxford" and opens the same
  search there:
  - the words, in the site's nearest mode: Exact as its Basic (`exact`), Variants as Tolerant
    (`tolerant`), Extended and Maximum as Flexible (`broad`), Fuzzy as Fuzzy (`fuzzy`); with the
    level slider, the level it was set to;
  - the Gap, as the site's "Words between" (its count is for the whole phrase, up to 3), and the
    excluded words, as its "Without the words" on the page;
  - a query of 8 words or more goes to the site's Find parallels instead ("Find parallels in
    full manuscripts..."), as this site offers Parallels Search for one.

  After Advanced, Regex and the catalogue modes (their syntax is this site's), a query without
  a Hebrew letter (the site searches Hebrew letters only), or once Search within has narrowed
  the results (also when the filters then hide them all), the note goes back to naming the site. The empty results area now says "Ready to
  search." when the page opens too, not only after a search was cleared. On a phone the note is
  inside the search form, which folds away after a search like the rest of it.
- **Parallels Search:** "Find parallels in full manuscripts from Paris, the Vatican and Oxford"
  under the text box, which opens the site's Find parallels with the text in the box at the
  click (built in the browser, so a long text is never sent back to the server first).

How (`shared/midrash_mss.py`, the addresses and rules; `web/components/midrash_link.py`, the
links):

- **Links only.** The site's API asks not to be read by script or AI agent, so nothing calls it:
  no result count, no preview, no check that it is up.
- **The words stay out of server logs.** They travel in the address's fragment (`#q=...`), which
  a browser does not send to a server, and every link has `rel="noopener noreferrer"`, so this
  site's address, which holds the query, is not sent as the referrer.
- **The reader's language:** from a Hebrew page, `?lang=he` opens the site in Hebrew. An
  English page asks for nothing: English is the site's default, and it keeps a `?lang=` as the
  reader's choice there, so asking for English would undo a reader's Hebrew.
- **One switch:** `MIDRASH_MSS_LINKS_ENABLED` (default on) removes every link at once, for when
  the site moves or this site indexes the same manuscripts.
- **A reader can hide them:** each note ends with a small X ("Hide the links to MiDRASH's
  site"). It removes that note at once, and no page draws one again for that reader (kept with
  their other settings, `midrash_links_hidden`); a message says that Settings shows them again:
  Display, "Show the links to MiDRASH's search of full manuscripts", and Restore default
  settings too. The X is counted as PostHog `external_search_link_hidden` (`site`, `where`).
- **Counted, never the words:** a left or middle click sends PostHog `external_search_link`
  with `site`, `where` (home, search_idle, search_results, search_empty, parallels) and, for a
  search, this site's mode and the site's (`parallels` for Find parallels). PostHog's own page
  address on it and on `external_search_link_hidden`, which on /search holds the query, loses
  its query and fragment (`web/static/js/posthog_scrub.js`, as for the Hebrew keyboard's events).

Tests: `tests/test_midrash_mss.py` (the addresses as the site's page reads them, the browser's
text rule against the server's and the click counting under node, the switch, the Hebrew, the
real /, /search and /parallels pages, and the X: hidden on every page until Settings shows them
again); `tests/test_web_settings_page.py` (Restore default settings shows them again).
