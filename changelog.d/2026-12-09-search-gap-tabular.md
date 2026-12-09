## [Unreleased] -- Search: Gap only where it is used; Tabular Search from any text mode (web + desktop, branch `claude/search-gap-tabular`)

- **The Gap field shows only where the search uses it.** Regex, Title, Shelfmark, Catalog and PGP
  Tags searches never read the gap, yet the field stayed in view there. It now hides in those
  modes, in both apps, and keeps its value for the next mode that reads it. The list is the
  engine's own (`shared/search_engine.py::MODES_WITHOUT_GAP`, formerly the private set exempt
  from the gap limit).
- **Tabular Search from any text mode.** The Tabular Search button moved from the Responsa options
  row to beside the search mode list, in both apps, and shows in every mode that searches the text:
  not in Title, Shelfmark, Catalog or PGP Tags (`shared/search_engine.py::MODES_WITHOUT_TEXT`). It switches
  to Responsa, whose query the builder writes, and opens the builder. Desktop: Lab Mode disables
  it with the mode list.
- **Desktop: a mode's own options right under the mode list.** The Responsa options row (and the
  Catalog one) now sits under the first row, above the row of options for every mode (Exclude
  Words and the rest).
- **The Tabular Search builder opens on its first word box, and Enter in a word box searches.**
  Both apps. On the desktop Enter pressed + Add Component; on the website it did nothing.
- **The Tabular Search builder has a Help "?".** It opens Help at Tabular Search: on the desktop
  beside the builder (F1 too), on the website in a new tab. Help's Tabular Search heading has an
  anchor in both languages (`#tabular` in Help.html, `#help-tabular` on the website).
- Help says where the button is and which modes hide the Gap field, in English and Hebrew, in
  both apps.
- Desktop: `desktop/search_row1.py` (`show_mode_extras`, `tabular_search_button`); the button keeps
  the name `btn_query_builder`, so its startup tip still points at it. Tests:
  `tests/test_desktop_gap_tabular_qt.py` (`gui` job), `tests/test_desktop_search_bar_keys.py`
  (the button is in the Tab order), `tests/render_smoke/test_search_gap_tabular_render_smoke.py`
  (`render-smoke` job).
