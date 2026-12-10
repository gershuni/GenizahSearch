# Dicta Genizah Search Pro 12.0.0

**Collaborative Research Platform for the Cairo Genizah**

A comprehensive research environment for the Cairo Genizah, featuring a **Web Platform** ([Dicta Genizah Search](https://genizahsearch.com)), **Community Features**, and full **WCAG 2.0 Accessibility**.

> **Web Access:** [genizahsearch.com](https://genizahsearch.com) (אתר הגניזה של דיקטה) - Search, browse, and collaborate from any browser

---

## Desktop Installation

**You need** Windows 10 or 11 and 8 GB of memory.

1. **Download** `GenizahSearchPro_V12.0.0_Setup.exe` from the [latest release](https://github.com/gershuni/GenizahSearch/releases/latest) and run it.
2. **First start:** choose where the data is kept (any drive) and which parts to download. Only the
   search index (about 8 GB) is needed to search; the letter-level index and the research databases
   are optional, up to about 15 GB in all. Settings → Data → **Manage data...** adds or removes
   parts later.
3. **Restart** when the program asks.

**Upgrading:** run the new installer over the old one; your data, lists and settings stay.

**Offline computers:** download the installer and the pack files from the newest `offline-<n>`
release (now [offline-3](https://github.com/gershuni/GenizahSearch/releases/tag/offline-3)) into
one folder, copy it to the computer and run Setup from there. The release page has the steps in
English and Hebrew.

---

## What's New in Version 12.0.0?

**A lean, simple installer, a choice of data location, interface and search improvements.** The desktop installer
now holds the program only. At the first start one window brings the search index, the
letter-level index and the research databases, ready to use and from one place, and checks every
file: no separate download of the transcriptions and no building (a slow connection can still
build them on the computer). The new Data Manager (Settings → Data → Manage data...) shows
each database and index with its version and source, installs checked updates, and repairs or
removes any of them. You choose which parts to download, and the indexes and data can be kept
on any drive: choose it in the first-start window, or later with Settings → Data → Move to
another drive.... A computer without internet installs the same data from the data-pack files on
the Releases page.

- Search modes: Responsa is now **Advanced** (sign `&`), with Regex as a choice inside it and a short guide to regular expressions; Fuzzy (~) is a choice inside Variants, and finds more: words of one or two letters are now found in their other spellings too.
- A search that finds nothing offers the same query in Variants, Fuzzy or the catalogue, ordered by the query, plus Advanced with `#` and Parallels Search for a pasted passage; an English query is searched as typed.
- Results say how many shelfmarks they are in, and **Search within the results** searches them; Advanced searches with AND or a line break are much faster.
- Parallels Search reads a maqaf, paseq or sof pasuq as a word gap (My Library: run Re-index All once).
- One name in both apps: Composition Search and Find Parallels are now Parallels Search.
- Desktop: Help opens beside the program, with contents, Find and Back, and every tab has a ?; Settings has six tabs, and the ⚙ beside the search box opens its Search tab, with the defaults the program opens with.
- Fixes: translated titles in the installed program; pasted searches with invisible marks; Browse from a parallel opens the matching page; exports of ticked rows; the Community tab no longer freezes the window.

Earlier releases: [CHANGELOG.md](CHANGELOG.md).

---

## Features

### Search

- **Keyword, phrase and pattern search** over the MiDRASH automatic transcriptions of the whole
  corpus and the FGP and PGP scholarly transcriptions, with fuzzy and spelling-variant matching for Hebrew and Judeo-Arabic, an
  **Advanced mode** and a **tabular query builder**; results span page boundaries
- **Letter-level parallels**: paste a passage, or several witnesses of one work, and find the
  manuscripts that carry it (website and desktop; also via the API); **Parallels Search** by chunks
- **Lab Mode**: parallel detection after Shmidman, Koppel and Porat (2016), with rare-letter
  encoding for spelling tolerance
- **Library filter** (show only / hide), exclusion lists per tab, and export to Excel, CSV and DOCX

### Reading

- **IIIF viewer** with high-resolution images from the NLI, Cambridge, Manchester (LUNA), Penn and JTS
  (through Princeton's digital library); folio navigation with recto/verso notation; zoom and rotation; **print /
  save as PDF**
- **Oxford Bodleian** support with Neubauer catalog integration, and an honest notice with a
  Bodleian link when no image can be fetched
- **Pick from the shelf**: find a fragment by library, collection, volume and shelfmark, as on the
  FGP site, with counts and a filter in every column; Browse shows the manuscript's place on the
  shelf, and previous / next follow the shelf
- **Editions side by side**: MiDRASH transcription, Princeton Geniza Project and Friedberg
  editions, translations and community corrections, each credited to whoever made it, with a
  **Cite this page** button and prominent PGP links
- **Scholarly metadata**: FJMS catalog records, bibliography, joins and measurements; NLI
  catalog data; Hebrew translations of library metadata

### Discovery

- **Computed Identifications** (public beta): manuscripts matched to known works, with the
  evidence shown, on [/computed-identifications](https://genizahsearch.com/computed-identifications)
  and in a connections panel while browsing
- **Visual Genizah Atlas** (preview) and a guided **Start Here** launchpad

### Community and personal work

- Accounts, corrections, comments and discoveries (Supabase-backed)
- **Personal lists**, recently viewed, and cloud sync between web and desktop
- **Joins Lab** and the **Fragment Puzzle** for assembling fragments visually
- **My Library** (desktop): a private side-index of your own PDF, DOCX and TXT files, searched
  alongside or instead of the corpus

### AI and automation

- **MCP server** at `https://genizahsearch.com/mcp` (no sign-in): connect it to Claude or any
  other assistant that supports MCP connectors, and ask in your own words; the assistant searches,
  finds parallels, reads pages and cites them. Setup: [genizahsearch.com/ai](https://genizahsearch.com/ai)
- A **Gemini CLI** extension, a [research skill](skills/cairo-genizah-research/README.md) for AI
  assistants, and a **public HTTP/JSON API**

---

## API

GenizahSearch exposes a public HTTP/JSON API for research automation: keyword/Responsa search (`POST /api/search`), single-manuscript drill-down (`GET /api/browse`), and composition-parallels detection (`POST /api/parallels`). All endpoints are anonymous and rate-limited (120 req/min per endpoint per IP in the default public deployment) and return JSON in a uniform envelope.

Full reference, curl examples, and interactive Swagger UI: [docs/SEARCH_API.md](docs/SEARCH_API.md) · [genizahsearch.com/api/docs](https://genizahsearch.com/api/docs).

---

## Documentation

For detailed documentation, see the [docs/](docs/DOCUMENTATION_INDEX.md) directory:

* **[Documentation Index](docs/DOCUMENTATION_INDEX.md)** - Overview of all documentation
* **[Code Index](docs/CODE_INDEX.md)** - Code structure and architecture

---

## Credits & Data

* **Hosted & Supported by [Dicta — The Israel Center for Text Analysis](https://dicta.org.il/)**
* **Development:** Hillel Gershuni
* **Data Sources:**
  - **MiDRASH automatic transcriptions** (CC BY 4.0): Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). *MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments* [Data set]. Zenodo. [doi.org/10.5281/zenodo.17734473](https://doi.org/10.5281/zenodo.17734473)
  - [National Library of Israel](https://www.nli.org.il/) (Ktiv) — the catalogue: system numbers, shelfmarks, call numbers and titles; its cross-reference of manuscript images; and most of the images, from its IIIF server. The Friedberg Genizah Project's catalogue data came to this site through it.
  - [Friedberg Genizah Project](https://fjms.genizah.org/) (FJMS) — domains, catalogue records and descriptions, catalogue references, bibliography, joins and suggested joins; scholarly transcriptions and translations
  - [Princeton Geniza Project (PGP)](https://geniza.princeton.edu/) — curated transcriptions, translations and document data
  - [Bodleian Libraries](https://hebrew.bodleian.ox.ac.uk/) — the catalogue of its Genizah fragments and the images of the Oxford manuscripts
  - Images also from the Cambridge Digital Library, Manchester, Penn, and JTS through Princeton's digital library, for the manuscripts they hold
  - Dictionaries: Joshua Blau, *A Dictionary of Mediaeval Judaeo-Arabic Texts* (Jerusalem 2006), published with permission of the Academy of the Hebrew Language and the Israel Academy of Sciences and Humanities; Lane's *Arabic-English Lexicon*, text provided by the Perseus Digital Library; M. A. Friedman, *Dictionary of Medieval Judeo-Arabic for the Geniza Documents of the India Book and Other Texts* (Jerusalem 2016)
* **Lab Mode Algorithm:** Based on [Shmidman, Koppel, and Porat (2016)](https://arxiv.org/abs/1602.08715)

**Acknowledgments:**
Assisted by **Claude**, **Gemini**, and **GPT**.
Special thanks to Avi Shmidman, Elisha Rosenzweig, Ephraim Meiri, Elazar Gershuni, Itai Kagan, Elnatan Chen, and Adiel Breuer.
