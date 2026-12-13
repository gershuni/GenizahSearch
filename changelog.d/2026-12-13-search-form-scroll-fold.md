## [Unreleased] -- The search form no longer vanishes after a scroll and another search (web, branch `claude/search-bar-disappeared-2a8ead`)

### Fixed
- **The /search form and its one-line strip could both disappear.** Scrolling the results down
  folds the form into its strip. The fold was done by the page's script, writing `display` on both
  cards, while the server's styles for them still said "form shown, strip hidden". The next redraw
  of that part of the page, such as the next search, put the strip back to the server's
  `display: none` and left the form under the script's `display: none !important`, with nothing to
  open the form again but Esc twice or a reload (seen in production 2026-12-13; reproduced locally
  with inline styles identical to the reported page's). The script now only asks
  (`search_panel_fold`), and the server folds with `collapse_panel` in `web/pages/search.py`, as the
  phone fold and the strip's own controls do; the strip also names the query, which it did not after
  a scripted fold. `tests/render_smoke/test_search_scroll_fold_render_smoke.py` fails without the fix.
