## [Unreleased] -- One Settings page, and defaults for a new search (web, branch `claude/settings-page-rebuild`)

Steps 2 and 3 of the web Settings page redesign, after the wording (step 1).

- **One page in four sections, no tabs (`web/pages/settings.py`).**
  - Display: the language, the theme, the size of the manuscripts' text (A- and A+, with a Genizah letter's opening blessing as the sample), and the catalogue translations.
  - Search: what a new search opens with, and the variant settings, folded.
  - Parallels Search: its defaults and Lab Mode's minimum score.
  - Saved work and search history: the switch and the count, as before, and two new buttons. Clear search history empties both lists, Search's and Parallels Search's. Restore default settings resets everything on the page except the language and the additional pairs; saved work and the history are not touched. Each button asks first.
  - Labels sit above their controls, which take a phone's width.
  - The indexes' status is shown to admins only.
  - The footer gives the version and a link to About.
- **Defaults for a new search (`web/search_defaults.py`, new keys only).**
  - Search mode: Exact, a Variants level (one Variants under the slider, at the slider's last position), Fuzzy or Advanced. It applies to a Search page with nothing to restore, to a `q=` link without `mode=` (what the go-to boxes open), and to New Search. A link with `mode=`, Back, a rejoined run, a tag, a domain link and a search from Browse keep their own (`web/search_bootstrap.py`).
  - Transcriptions: where the scholarly transcriptions are served. It applies to a Search page and a `q=` link without `mode=`; a link with `mode=`, a domain link and a search from Browse keep All, and a search shown again (Back, the Search link) shows its own, even when it found nothing. New Search now goes back to this default.
  - Parallels Search: the method and the three letter-level options, where letter-level search is offered. They apply to a page that shows no search of its own.
  - A default never set changes nothing: "As last used", All, and Parallels Search's own choices.
  - The last-used keys (`search_mode`, `search_preset`, `search_sources`) are never written by Settings.
- **The theme list follows the header.** The theme chosen with the header's button or the sidebar shows in Settings' list (`web/header_theme.py::sync_header_theme_button`).
- **Wording, both apps.** "Show translations" is "הצגת תרגומים" and "Clear search history" is "ניקוי היסטוריית החיפוש" (noun forms; the desktop's Settings has the first).
