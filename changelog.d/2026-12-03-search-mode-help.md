## [Unreleased] -- A "?" beside the Search tab's mode list (web + desktop, branch `claude/awesome-sinoussi-3b2f0e`)

- The mode list of the Search tab (Exact, Variants, Responsa, Fuzzy, Regex, Title, Catalog,
  Shelfmark, PGP Tags) has the same "?" as the Composition Search options: what the choice
  decides, one line per mode with the current one ticked, a line on the signs that choose a mode
  from the query box, and "Learn more", which opens Help at "Search Modes".
- Each popup describes the modes its own list offers, in the list's order: Catalog only where the
  catalogue search is offered, and the web's three Variants levels as the one Variants line.
- The list's tooltip is the popup's first line, and each desktop mode's tooltip is its own line.
  While the one-time "New! Catalog" shows, the list's tooltip still says what Catalog searches.
  The desktop list's per-mode descriptions had been set as item data, not tooltips, and were
  never shown; they are gone.
- On the web the list is wider, so its longest item ("Variants Maximum (???)") still shows whole
  beside the "?".
- Help (both apps, both languages) gives the same lines at the top of "Search Modes"; the detailed
  description of each mode follows unchanged. The web Help lists Catalog only where it is served.
- The text is one entry of `shared/option_help.py`; `tests/test_option_help.py` checks Help.html
  against it in both languages and the popup's labels against both lists.
