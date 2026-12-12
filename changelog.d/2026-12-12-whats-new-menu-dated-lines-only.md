## [Unreleased] -- New Features! keeps only dated lines; the Help Center links to every version's news (web, branch `claude/remove-catalog-search-promo-d82e8d`)

### Changed
- **The header's New Features! menu shows only lines with an end date.** The lines that had
  none are dropped: 11.6.0's "Also very short passages", 11.2.0's Quick look in Pick from the
  shelf, and 11.0.0's Pick from the shelf (10.1.0's catalogue line went with the catalogue
  search's promotion). `/whats-new` keeps every version (`shared/whats_new_history.py` is
  unchanged).
- **The ChatGPT / Claude line is shown only while its launch is announced** (`_ai.announcing`:
  a live listing and the production setting `AI_LAUNCH_ANNOUNCE_UNTIL`), not for as long as a
  listing is live.
- The unread dot's key is unchanged: it still comes from `_whats_new_gates()` and
  `whats_new_content_key()`, as when v12.0.0 dropped lines, so dropping these lit no dot.
- When the dated 12.x lines end (9–11 January 2027) the menu is empty and its button hides, as
  `bool(_new_surfaces)` already did.
- The menu's unused prefilled parallels demo link (`_parallels_demo_target`, from `/start`'s
  demo) is gone with the 11.6.0 line that used it.

### Added
- **The Help Center links to "What's New in every version"** (`/whats-new`), beside the video
  tour's link, in both languages (`web/pages/help.py`), so the history stays reachable once the
  menu's button hides.
