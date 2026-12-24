## [Unreleased] -- The Joins Lab says where to start (web, branch `claude/web-small-faults`)

- **Torn fragments to try.** With no anchor pinned, the Joins Lab lists four torn fragments under its box, each
  with a line on what is missing; a click pins one. No join is known for three of them; for the fourth one piece
  has been found and the rest is still missing.
- **Recently Viewed** beside them: the manuscripts opened in Browse, for guests too (a guest's are kept in the
  browser alone); a click pins one.
- **A link to the Joins Lab with a shelfmark that names nothing** left the page empty. It shows the start block
  now, with the shelfmark in its box and "Fragment not found".
- The "i" beside the Joins Lab's search types sat on the word Regex; it is in its own place now.

### Internals
- `web/pages/joins_start.py` draws the block with Browse's start page's own pieces (`panel`, `clickable`,
  `fill_recent`, `describe_manuscript`, `my_recent_items` in `web/pages/browse_start.py`).
- Tests: `tests/test_joins_start.py`.
