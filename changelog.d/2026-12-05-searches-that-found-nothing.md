## [Unreleased] -- Searches that said "0 results" for what they should have found (web + desktop, branch `claude/search-query-clean-empty-state`)

### A pasted query with invisible marks finds what the plain word finds

A word copied from a word processor, a web page or a PDF often carries characters that are
not seen: a right-to-left mark, an embedding or isolate around it, a zero-width space, a
byte-order mark or a soft hyphen. The search kept them, built its check from them, and said
"0 results"; a mark before a mode sign (`=`, `?`, `%`, `$`, `#`) also hid the sign. Every
search now handles them first (`shared/query_clean.py`, called by the engine for every app,
the API and MCP): the marks are removed, a zero-width space between two words is a space,
and the joiners ZWNJ / ZWJ are kept only inside an Arabic-script word. A Regex pattern is
never changed. A query of such marks alone is empty, and the public API answers it with
`query_required`. Nothing visible is changed, and there is no NFC normalization (the
index's text has none).
Tests: `tests/test_query_clean.py`, `tests/test_search_api.py`.

### A word ending in a backslash

Every word goes to the index inside quotation marks, where a backslash escapes the next
character: a word ending in one (`שלום\`) made the whole query a syntax error -- "0 results"
in Exact and Fuzzy, an error in Variants. The backslash is now doubled in the index query
(`_escape_phrase_backslashes`), so it is the literal character the word holds.
Tests: `tests/test_query_backslash.py`.

### A search that found nothing says so (website)

The results area said "Ready to search." both before any search and after one that found
nothing, while the count above it said "0 Results". It now says "No results for <query> in
<mode>." and offers the same query in Variants, in Fuzzy and in the catalogue (the catalogue
where it is served; its count, which the page already looked up, is on its button, and the
button goes when the catalogue holds nothing either), with the other Transcriptions choices
when the search read fewer than all (a re-run runs the same query as text in the mode
chosen: a shelfmark-shaped or English query is not sent elsewhere) -- one empty state, where the notice under the count used
to say "No matches" separately (`web/pages/search_empty_state.py`). A list whose every row
the filters hide says that instead. "0 results within current scope" no longer comes back on
a plain search after a search-within chain was cleared (GS-104 (a)).
Tests: `tests/test_search_empty_state.py`, `tests/test_web_translations_search.py`.
