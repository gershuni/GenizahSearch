## [Unreleased] -- Fuzzy: a word of one or two letters takes Variants Maximum's spellings (web + desktop, branch `feat/fuzzy-short-words-maximum`)

Fuzzy (`~` on the website and the desktop, `search_mode='fuzzy'` in the public API and MCP)
searches a word of one or two letters, which has no near spellings, with the spelling variants
of the Maximum level instead. Before, such a word was matched only as typed. A word of three
letters or more keeps its near spellings. The rule is per word, so in a phrase each word gets
its own set: על הדבר finds Maximum's spellings of על followed by a near spelling of הדבר. The
mode keeps its name, sign and values.

- **The rule.** `shared/search_engine.py::_fuzzy_spellings` and `_fuzzy_tiers`. The spellings
  are Variants Maximum's at its own pairs and x1-x3, whatever level the search runs at (the
  website runs Fuzzy at the visitor's level, the desktop at the level last set), with the
  search's own custom letter pairs and Settings preferences. They rank as Fuzzy ranks: the word
  itself, then one edit, then two. A word with more spellings than the regex budget marks the
  search cut off, as Variants does.
- **Every Fuzzy path** takes the search's VariantManager: the page search, phrases, position
  searches, My Library, and the highlights. Composition and Parallels chunk search keep their
  own Fuzzy, unchanged.
- **Texts.** The Search tab's Fuzzy line in the "?" help of both apps and `Help.html` (English
  and Hebrew), the web Help, the API's `search_mode` description, `docs/SEARCH_API.md` and the
  MCP server's description of the modes.
- **Search recall harness.** Fuzzy's configuration id names its rule: `fuzzy-v2-p30x2` (rule 1
  was `fuzzy-p30x2`), so a registration or a run under the old rule is refused rather than
  pooled with the new one. The candidate `fuzzy_maxshort` (`fuzzy-maxshort-v1`), where the rule
  was measured against Fuzzy and Variants Maximum, now runs Fuzzy's own rule.
  `docs/guides/SEARCH_RECALL_HARNESS.md`.
- Tests: `tests/test_fuzzy_short_words.py` (the rule; each engine path, with a custom pair that
  only the search's own VariantManager holds; the website's and the desktop's settings at every
  level; the public API with the real engine under it), `tests/test_mcp_tools.py` (MCP sends
  `fuzzy` on unchanged), `tests/test_fuzzy_candidates.py`, `tests/test_search_recall.py`.
