## [Unreleased] -- Plain manuscript pages: every source credited on the page, and indexing behind a switch (web, branch `claude/manuscript-pages-indexing`)

- **Every source credited on the page.** Each plain page names and links every source it shows,
  in a marked credit (`class="credit"`): the record's identification and the whole text's
  shelfmark (the National Library of Israel, with the manuscript's record in Ktiv), the FJMS
  catalogue's lines (the Friedberg Genizah Project, now linked), the Princeton Geniza Project's
  document (a new line), each edition and translation (its project and site added where its own
  credit gives neither: a translation, an FGP text), the Bodleian part's line (now linked), the
  NLI image cross-reference (a new line), and the MiDRASH automatic transcriptions, whose licence
  is now named under their citation, "Licence: CC BY 4.0", linked to the licence's address, as the
  /help page, the home page's footer and the desktop's About dialog already state it. No other
  credit gets a licence line: the repository records none for the other sources. The whole
  text's page also links Browse at its top.
- **Indexing, behind `MANUSCRIPT_INDEXING_ENABLED` (default off).** `web/manuscript_indexing.py`
  lets search engines index the record and the whole text where every source the page shows is
  credited on it in a reasonable way: its name and a link to it, and its licence where the
  repository records one, shown where it belongs in the page's served HTML (before each text, in
  that text's own block; on the record, in the section that shows the source), every part was
  read, and the whole text shows a text and holds none back for the caller's limits. Every source
  the two pages can show has an entry (`SOURCES`) with its credit; an entry's `exclude` flag
  (false for all) keeps every page that shows it noindex. Such a page says `noarchive` instead of
  `noindex` and is canonical to itself; every other page keeps its head.
- **robots.txt, llms.txt and the sitemap** change only with the switch on, while the shelfmark
  and system number and a source of text have entries: the group for every crawler then opens
  `/manuscript` except one page's own page (`Disallow: /manuscript/*/page/`); without an entry
  for NLI's catalogue data, the whole texts alone (`Allow: /manuscript/*/text` inside
  `Disallow: /manuscript`). llms.txt says what robots.txt does, and the sitemap lists what it
  opens, `sitemap-manuscript-texts-<n>.xml` and `-records-`, as many 40,000-address files as
  `MANUSCRIPT_SITEMAP_CHUNKS` releases (default 0), compressed and session-free like the other
  sitemaps. The archive crawlers stay refused `/manuscript`; the pages stay `no-store` and
  counted against the caller's limits.
- **The way back is `withdraw`, never off.** `MANUSCRIPT_INDEXING_ENABLED=withdraw` keeps
  robots.txt open as widely as on ever could (every plain page but one page's own page), serves
  noindex on every plain page and lists none in the sitemap, so crawlers can fetch each page
  that was open and read its noindex. Going from on straight to off would forbid them the pages
  first, and what they had indexed would stay. A source excluded while the switch stays on is
  marked on its entry (`exclude`), never by deleting it, so robots.txt stays open.
- **Credit a reader can see.** A credit counts only before the text it covers, in that text's
  block, and only inside the attribution the page marks as such: never the source material
  around it (a catalogue title, a bibliography entry, a text's place), never inside hidden markup
  (`hidden`, `aria-hidden`, `display:none`, `script`, `noscript`, ...) and never inside a
  transcription that quotes it.
- **A cut page is not offered for removal.** With the switch on, a search engine asking for a page
  that would be indexed but for a part not read or texts held back for its limits gets 503
  (record) or 429 (whole text) with Retry-After, not the cut page with noindex; a person gets the
  cut page as before.
- With the switch off, robots.txt, llms.txt and sitemap.xml are byte for byte as before and every
  plain page keeps its head (`noindex`, canonical to Browse); its body gains only the credit
  lines and the Browse link. No transcription text enters a page's head. Tests:
  `tests/test_manuscript_indexing.py`, `tests/test_plain_page_credits.py`.
