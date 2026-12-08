## [Unreleased] -- The website's Find Parallels page is Parallels Search, as in the desktop app (web + desktop, branch `claude/web-parallels-search-name`)

- **One name for the tool in both apps.** The desktop renamed Composition Search to Parallels
  Search / חיפוש מקבילות; the website still called the page Find Parallels / מציאת מקבילות in its
  menu, its heading, the home page's card and Help, while its Browse button and Word export
  already said Parallels Search. They now all say Parallels Search. The page's run button keeps
  "Find Parallels", which names the action, and the address stays `/parallels` (and the API
  `/api/parallels`), so links and saved searches keep working.
- **Website Help** says that earlier versions of the desktop app called the tool Composition
  Search (it said the desktop app calls it that), once in each language, so searching Help for the
  old name still lands on the section. Its Browse section names the button as it reads, Parallels
  Search. The home card loses its "Composition Search" subtitle, and the page's New button its
  "New Composition Search" tooltip (it reads "New Search"; the old key, whose Hebrew was
  "חיפוש הרכב חדש", is gone).
- **Four texts the desktop rename did not reach** now say Parallels Search: the first-start
  window's line under the letter-level index, the window that offers that index when it is
  missing, its line in the Data Manager (`shared/data_catalog.py`), and Responsa search's "too
  long" hint, in both apps (`shared/responsa_match.py`).
- **The living docs say it too:** README, the desktop smoke checklist (the first-start caption and
  the letter-level question), the passage-matching spec's Quoted texts section and ENV_VARS's
  phrase-candidates line. CLAUDE.md records the one name and that code, flags, settings keys,
  routes, older docs and changelog entries keep the old ones.
- Tests: `tests/test_parallels_search_name.py` (the website's names; the four texts and their
  Hebrew), the sidebar's order in `tests/render_smoke/test_sidebar_render_smoke.py`, and the three
  tests that quote the letter-level texts.
- `tests/test_criteria_desktop.py` expects the Library Hide notice as #273 reworded it ("...not
  applied to Search or Parallels Search"); the Qt lane failed on the old text.
- `tests/test_first_run_data_qt.py`'s data folders also move the letter-level index's folder
  (`Config.PASSAGE_INDEX_DIR`): on a computer that has one, a test found it and failed.
