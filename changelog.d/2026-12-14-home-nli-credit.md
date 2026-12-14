## [Unreleased] -- The home page credits all its data sources (web, branch `claude/brave-cannon-e98pfq`)

The home page's credits box cited only the MiDRASH transcriptions. It is now headed "Data
Sources" and, after MiDRASH's citation, gives each source a short line, its name linked, saying
what the site has from it, checked against the code that shows it: the National Library of Israel
(Ktiv), through which the Friedberg Genizah Project's data came; the Friedberg Genizah Project;
the Princeton Geniza Project; the Bodleian Libraries; the Cambridge Digital Library; the
University of Manchester Library, the University of Pennsylvania Libraries and the Jewish
Theological Seminary Library; Sefaria (Computed Identifications named only while they are
served); and Dicta Translation. The dictionaries are not listed there: each dictionary panel
shows its own credit.

- `web/pages/home.py::DATA_SOURCES` (each source's evidence in its comment) and `data_sources`;
  the projects' links are `web/manuscript_indexing.py`'s. Hebrew in
  `shared/genizah_translations.py`.
- `README.md` "Credits & Data" gives each source in more detail;
  `docs/architecture/DATA_LIFECYCLE.md` records that the FIST database, and all of the FGP data
  with it, came from the National Library of Israel.
- The Hebrew of "Transcriptions provided by the MiDRASH Project" put MiDRASH first, so the
  right-to-left line began with it; it now ends the line.
- The dataset's structured data (`web/site_head.py::dataset_data`) still describes the MiDRASH
  transcriptions only: it is the one published dataset the site searches.
