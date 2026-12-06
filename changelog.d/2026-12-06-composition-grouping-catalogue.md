## [Unreleased] -- Desktop: the same Composition search gives the same grouped list (desktop, branch `claude/composition-grouping-catalogue`)

- **The grouped results no longer depend on when the search ran or on what the title cache held.**
  A search that found the same pages could list a different number of results. Grouping names
  each manuscript by its title, and a title fetched from the NLI catalogue before `libraries.csv` was
  loaded (`תורה ` for a record the catalogue titles `תורה : ; עם ניקוד וטעמים`) stayed in
  `nli_cache.pkl` for good, shared by every app version in the index folder; with it, one title
  group passed the "Filter > 5" threshold and its six manuscripts left the list. A search shown
  before the startup queue had loaded the catalogue and the Oxford parts also listed Oxford folios
  one by one instead of as their part.
- **The catalogue's title wins.** A manuscript is grouped by its `libraries.csv` title, empty or
  not, whatever the cache holds (`MetadataManager.catalogue_first_title`); a title from the NLI
  catalogue is used only for a manuscript the catalogue does not list. A title cached earlier for a
  listed manuscript is replaced by the catalogue's, in `nli_cache.pkl` too, and such a manuscript is
  no longer fetched from the network (`batch_fetch_shelfmarks`).
- **Grouping waits for the catalogue.** When a search ends before the startup queue has loaded
  `libraries.csv` and the Oxford parts, the status line reads "Waiting for the catalogue to load..."
  and the grouping starts once they are in (`MetadataManager.wait_for_catalogue`, announced and
  ended by `desktop/startup_work.py`); Stop ends the wait as it ends the grouping. Folios listed
  one by one before the parts were in are grouped by part again (`SearchEngine.group_by_parts_again`).
  A shelfmark and title fetch asked for in that window waits for the catalogue the same way.
- Code: `shared/metadata_manager.py`, `shared/search_engine.py::group_composition_results`,
  `desktop/gui_threads.py::GroupingThread`, `desktop/startup_work.py`. Tests:
  `tests/test_composition_grouping_catalogue.py`, `tests/test_metadata_batch_cancel.py`,
  `tests/test_startup_work.py`, `tests/test_startup_work_qt.py`.
