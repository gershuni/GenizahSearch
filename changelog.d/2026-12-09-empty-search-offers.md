## [Unreleased] -- Search: the offers after an empty search follow the query; "when to use it" in the mode "?"; a shorter New Features menu; two counts (web + desktop, branch `claude/v12-empty-search-offers`)

- **After a text search that finds nothing, the offers are ordered by the query** (website). A
  query with a letter in Latin, Greek or Arabic script offers Catalog first, then Fuzzy, then
  Variants; a Hebrew query offers Fuzzy, then Variants, then Advanced, then Catalog. The order follows an
  analysis of searches that found nothing. Everything else is as it was: offers only after
  Exact, Variants or Fuzzy, no offer of the mode just run, the catalogue only where it is served
  and ready, with its count on its button, "Did you mean <Hebrew>?", and a re-run keeping the
  page's other controls. The order is a pure function in `shared/empty_search_offers.py`
  (`offer_order`), so the desktop can use it later; `web/pages/search_empty_state.py::retry_modes`
  calls it.
- **An English query is searched as typed** (website): a Latin-script query is no longer sent
  to the catalogue, nor met with "the catalogue records or the translations?" before it runs
  (`english_query_route`, `InputNotice.show_english_query_prompt` and
  `show_catalog_routed_notice` are gone). It is searched in the transcriptions and the
  translations the Transcriptions choice reads, and when it finds nothing the empty state offers
  the catalogue first, with its count. The desktop still asks; it follows in its own change.
- **Advanced with prefixes** (website): after a search of Hebrew words that found nothing, an
  offer "Advanced: #<first word>" re-runs the query in Advanced with `#` before its first word,
  so that word is found with a grammatical prefix too (`advanced_query`); after Variants. In
  Advanced the page reads no mode sign, so the re-run's box text is the query as it is
  (`rerun_box_text`).
- **A pasted passage is offered to Parallels Search** (website): "Search as a passage in
  Parallels Search" / "חפשו כקטע בחיפוש מקבילות" opens `/parallels` with the text filled in
  (built as `web/start_content.py::demo_url` builds it) and runs nothing until the run button is
  pressed. Shown only where letter-level parallels are served (`passage_available()`) and when
  the query holds at least 40 letters as Parallels Search counts them
  (`shared/passage_normalize.py`): `/parallels` takes no passage-length parameter, so the
  ordinary span applies. First for a query of 8 words or more, otherwise right after Fuzzy.
- **The mode "?" says when to choose each mode** (both apps): Exact, Variants, Advanced and
  Catalog each gain one sentence (`shared/option_help.py`, `search_tab_mode`), and Fuzzy, now a
  choice inside Variants, gains its sentence in the Variant Level "?" (`variant_options`). In
  English and Hebrew, in the popups, on the desktop list's item tooltips, in `Help.html` and on
  the website's Help.
- **The header's New Features! menu is shorter** (website): it keeps the lines from 10.1.0 on
  (the catalogue, Pick from the shelf, Quick look, "Also very short passages") and the AI-listing
  launch line; the older lines, the GPT line among them, are gone from it. `/whats-new` keeps
  every version. The unread dot's key (`whats_new_content_key()`) is unchanged, so the trim
  lights no dot. Every line left is gated, so with none served there is no button.
- **The empty-search offers are counted when shown** (website): PostHog `search_suggestion`
  with `taken: false`, once per search, and when taken, both with `kind` (`retry_mode`,
  `catalogue`, `parallels`), `mode`, `position`, `words` and `script` (`hebrew` or `other`) --
  never the query. The catalogue offer on the notice and its button in the empty state count
  once together. Positions count only the offers shown: a catalogue button hidden at a count
  of 0 is not counted, and the offers after it are numbered as they appear.
- **The "?" popups are counted** (website): `option_help_opened` (`key`, `page`) when one opens,
  `option_help_learn_more` (`key`) on its "Learn more ›" link
  (`web/components/option_help.py::button`).
- Tests: `tests/test_search_empty_state.py`, `tests/test_option_help_analytics.py`,
  `tests/render_smoke/test_whats_new_banner.py`, `tests/test_option_help.py`,
  `tests/test_option_help_gui.py`.
