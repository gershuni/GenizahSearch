## [Unreleased] -- The Responsa search mode is Advanced / מתקדם, with the sign & (web + desktop, branch `claude/advanced-mode`)

- **A name for what the mode does.** The search mode called Responsa / פרויקט השו"ת is now
  Advanced / מתקדם in both apps: the mode list, the results' mode column, search history, the
  Joins Lab's search types, the startup tips, the "?" popups, messages and Help. Its query syntax is
  still described as in the style of the Bar-Ilan Responsa Project. The mode's tooltip (desktop),
  its "?" popup and Help say it was formerly the Responsa Project mode, once in each language, so
  searching Help for the old name still finds the section. Addresses, settings and the API keep
  the value `responsa`, so links, saved searches and API calls keep working.
- **A new sign: & and a space.** `&` is on the same key on Hebrew and English keyboards; `R`
  is not (a Hebrew layout types ר there). Typed before a query in either app's search box, or the
  website's go-to boxes, `&` chooses Advanced. `R` and a space still works, but the hints, the
  desktop's shortcut tooltip and Help name `&` (`shared/search_mode_signs.py::LEGACY_SIGNS`).
- **Advanced Options is More options / אפשרויות נוספות**, on the website's search page and in Help,
  so the panel for every mode is not taken for the Advanced mode.
