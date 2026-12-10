## [Unreleased] -- Old names and dead code removed; the tracker checked against the code (web + desktop, branch `claude/pensive-einstein-al2wus`)

- **The website's Parallels Search page says Parallels Search everywhere**: its history menu
  reads "Parallels Search History" / "No Parallels Search history", and the notices read "Search
  restored from history", "Re-running Parallels Search from history" and "Parallels Search reset"
  (they still said "composition"). `tests/test_parallels_search_name.py` now fails any text on
  the page that says "composition" where the tool is meant.
- **Help names the browse buttons as they read**: "All pages" and "One page" (כל העמודים / עמוד
  אחד), not "View All". The public MCP server's tool descriptions call the chunk search "the
  chunk search of the website's Parallels Search page".
- **Desktop: the Parallels Search button keeps its tooltip after an index rebuild.** An in-place
  build disables both Search buttons with the reason as their tooltip; at its end the Parallels
  Search button came back with no tooltip. It now gets its own back
  (`GenizahGUI._set_search_available`, tested in `tests/test_desktop_index_rebuild_progress.py`).
- Dead code removed: the desktop's Visual Similarity download (`VSDownloadThread`,
  `_start_vs_download`; its server route was removed on 2026-09-25) and the web Settings page's
  commented-out button for it; `web/nli_crossref_service.py` (the service is
  `shared/nli_crossref_service.py`); `SearchEngine._build_line_break_regex`, `ResponsaWordPlan`
  and `build_responsa_line_patterns` (the line patterns come from `compile_line_groups`); a
  Visual Similarity partner cache the search page read but nothing ever filled; and 118
  translation keys no code asks for.
- `scripts/fgp_rebuild_text_and_credit.py` and `scripts/fgp_fill_credits_bilingual.py` no longer
  write: the FGP sidecar's text and credits come from the gate scripts since v9.11.0. Without
  `--report` they refuse and exit 2; their helpers stay, imported by the gates and tests.
- The tracker was checked against the code: ten rows and one backlog item closed, seven moved to
  the backlog as owner tasks or deferred defects, sixteen narrowed to what is still open, and two
  new defects filed. Comments and documents that named removed modules, old button labels or old
  paths now name the current ones.
