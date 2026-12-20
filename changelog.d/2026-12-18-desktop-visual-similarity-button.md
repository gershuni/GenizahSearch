## [Unreleased] -- Desktop: "Visual Similarity (N)" in Browse and the Manuscript Viewer (desktop, branch `claude/desktop-visual-similarity-button`)

The website's Browse page shows a "Visual Similarity (N)" chip when a manuscript has visual
look-alikes. In the desktop app the look-alikes were only inside the Joins Lab, behind its Visual
Similarity toggle, and nothing in Browse or in the Manuscript Viewer said that a manuscript had
any.

- **A button in both places.** Browse (the bar with Edit, Comment and the joins button) and the
  Manuscript Viewer (its actions row, after Find joins) show "Visual Similarity (N)", with the
  website's words and the website's count (`VisualSimilarityService.get_suggestion_count`). A
  click opens the Joins Lab on that manuscript with Visual Similarity on
  (`GenizahGUI.open_joins_workbench(res, source="visual")`); from the viewer it also closes the
  viewer, as Find joins does.
- **The lab is opened on the manuscript on screen, under its own name.** Both buttons take the
  shelfmark from the catalogue by the system number shown (`shelfmark_of`), or show that number
  when the catalogue has none. The viewer does not take it from the search result it was
  opened on: paging past a manuscript's last image runs on into the next manuscript, and the
  result stays the first.
  The viewer's Find joins and Add to puzzle had the same fault and now take the name the same
  way (`ResultDialog._shown_shelfmark`: the result's own name while its manuscript is shown).
- **Hidden when there is nothing to offer**: without the optional look-alike database
  (`visual_similarity.db`), for a manuscript with no look-alikes, and for a file of My Library.
  The button follows the manuscript on screen: Browse syncs it where every change of manuscript
  already re-syncs its buttons (`_sync_browse_cite_button`), the viewer wherever it sets
  `current_sys_id`.
- **The count is every look-alike the manuscript has, as on the website; the Joins Lab lists the
  200 nearest.** 3,483 of the 129,456 manuscripts with look-alikes have more than 200.
- **Read on the UI thread, measured first.** One count is one search of a covering index. On the
  real database (1.3 GB, 13.6 million pairs): 0.08 ms with the file's pages in memory; on a copy
  not opened since the machine started, 682 manuscripts each read for the first time took 0.5 ms
  at the median and 5.4 ms at worst; the manuscript with the most look-alikes (5,438) took
  0.9 ms. The Joins Lab reads the same service the same way.
- One new module, `desktop/visual_similarity_button.py`: a plain button with no style of its
  own. The retired Visual Similarity window (`GenizahGUI._show_vs_dialog`) is untouched and still
  has no caller; `_browse_view_visual_similarity` and `ResultDialog._rd_search_visual_similarity`,
  which had none either, are the two buttons' handlers.

Tests: `tests/test_desktop_visual_similarity_button.py` (GUI lane) builds the real Browse tab and
the real viewer over the real service and a small database: the label in English and Hebrew, the
hidden cases, the button following the manuscript, and the click, once through the real
`open_joins_workbench` into the real Joins Lab with its toggle on. Removing any one piece of the
wiring turns it red (18 mutations).
