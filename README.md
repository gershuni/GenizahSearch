# Dicta Genizah Search Pro 11.6.1

**Collaborative Research Platform for the Cairo Genizah**

A comprehensive research environment for the Cairo Genizah, featuring a **Web Platform** ([Dicta Genizah Search](https://genizahsearch.com)), **Community Features**, and full **WCAG 2.0 Accessibility**.

> **Web Access:** [genizahsearch.com](https://genizahsearch.com) (אתר הגניזה של דיקטה) - Search, browse, and collaborate from any browser

---

## What's New in Version 11.6.1?

**Fixes in editions search and puzzle images.** With the scholarly transcriptions, a text that
lies on several fragments is now found only on the fragment that holds the words searched for,
and a match that runs on into the next page no longer hides another match on that page. Saved and
published Fragment Puzzles show the images of their NLI fragments again, including puzzles saved
before the National Library of Israel changed its image numbers. The website also has a privacy
policy, linked from the side menu.

## What's New in Version 11.6.0?

**Very short passages and marked words**

Letter-level parallels search, in Parallels Search on the website and in the desktop app, finds
very short passages and lets you mark the words that matter.

- **Also very short passages:** a new Passage length choice that also finds very short
  shared passages, such as short quotations and damaged parallels. Manuscripts found only this
  way appear in a group of their own; further passages in manuscripts already listed appear
  under them.
- **Marked words:** mark a word or phrase unique to your text with an asterisk on each side
  (\*word\*). The search does not change, but a parallel with a marked word nearby shows it,
  and you can show only those parallels.
- **More comprehensive results:** normal depth checks far more candidates, and "Also short
  passages" returns everything "Normal passages" returns, and more.
- **Known sources:** filtering a known source also sets aside manuscripts that match only a
  short quotation in your text, such as copies of a quoted verse.
- **A "?" beside the search options:** the search mode, the Responsa-style search and the
  variant level in the text search, and the search method and the letter-level and chunk
  options. It opens a short explanation of each choice, in place of the long tooltips.

## What's New in Version 11.5.5?

**Votes on discoveries.** The thumbs up and down under a community discovery work: a vote shows
the new numbers on the card at once, your own vote is highlighted, and pressing the same thumb
again takes it back. The numbers count every reader's votes.

## What's New in Version 11.5.4?

**Delete your own replies.** The author of a reply under a community discovery can delete it,
whether it was posted by name or anonymously; no one else can. A discovery's reply count updates
as soon as a reply is posted or deleted.

## What's New in Version 11.5.3?

**Replies to discoveries.** A signed-in reader can reply under a community discovery, by name or
anonymously, and an anonymous reply does not reveal its author, in the database as well as on the
page. A discovery in the list shows how many replies it has. For AI tools, research jobs and
manuscript requests give the same error messages as the search API.

## What's New in Version 11.5.2?

**Steadier service for AI tools.** Searches by AI assistants are no longer turned away as busy
while the server has room, and a busy answer says when to try again. More of the addresses AI
tools guess lead to the right page, and library images have a daily limit per visitor that guards
them against bulk downloading.

## What's New in Version 11.5.1?

**Scholarly texts on the right page.** A search in the scholarly transcriptions and translations
names a page only when the text is on it, and a result whose page is not known says so. For AI
tools, a result whose page is identified quotes that page in its excerpt, and the research skill
runs on Windows.

## What's New in Version 11.5.0?

**Search the translations**

The text search now reads the translations. The Friedberg Genizah Project's and the Princeton
Geniza Project's English and Hebrew translations are searched beside the scholarly
transcriptions, in both apps, the API and the MCP server.

- **Search the translations:** two more choices in the Transcriptions selector, "Scholarly and
  translations" and "Translations only"; "All" searches the translations too. A result found
  in a translation names its translator and opens on the translation.
- **Matched in:** a new result filter for the kind of text a result was found in, and counts
  beside every choice of the result filters.
- **Plain pages:** a page's plain page shows every text of the page, a new page gives the
  whole manuscript's text, and an Oxford manuscript's page names its part in the Bodleian
  catalogue with its Neubauer-Cowley number.
- **Bodleian shelfmarks** written as the literature cites them find their manuscript.
- **For AI tools:** the API says when a Princeton Geniza Project text belongs to a join, and
  the research skill follows the current API.

Earlier releases: [CHANGELOG.md](CHANGELOG.md).

---

## Features

### Search

- **Keyword, phrase and pattern search** over the MiDRASH automatic transcriptions of the whole
  corpus and the FGP and PGP scholarly transcriptions, with fuzzy and spelling-variant matching for Hebrew and Judeo-Arabic, a
  **Responsa mode** and a **tabular query builder**; results span page boundaries
- **Letter-level parallels**: paste a passage, or several witnesses of one work, and find the
  manuscripts that carry it (website and desktop; also via the API); **Parallels Search** by chunks
- **Lab Mode**: parallel detection after Shmidman, Koppel and Porat (2016), with rare-letter
  encoding for spelling tolerance
- **Library filter** (show only / hide), exclusion lists per tab, and export to Excel, CSV and DOCX

### Reading

- **IIIF viewer** with high-resolution images from the NLI, Cambridge, Manchester (LUNA), JTS and
  Princeton (Figgy); folio navigation with recto/verso notation; zoom and rotation; **print /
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

- **GenizahSearch in ChatGPT** (an app you add from [genizahsearch.com/ai](https://genizahsearch.com/ai);
  the GenizahSearch GPT remains until 2026-12-11), a **research skill** for other AI assistants, and a
  **public HTTP/JSON API**

---

## API

GenizahSearch exposes a public HTTP/JSON API for research automation: keyword/Responsa search (`POST /api/search`), single-manuscript drill-down (`GET /api/browse`), and composition-parallels detection (`POST /api/parallels`). All endpoints are anonymous and rate-limited (120 req/min per endpoint per IP in the default public deployment) and return JSON in a uniform envelope.

Full reference, curl examples, and interactive Swagger UI: [docs/SEARCH_API.md](docs/SEARCH_API.md) · [genizahsearch.com/api/docs](https://genizahsearch.com/api/docs).

---

---

## Getting Started

### Web 

Visit [genizahsearch.com](https://genizahsearch.com) to start using Dicta Genizah Search immediately.

### With an AI assistant

Add **GenizahSearch to ChatGPT** from [genizahsearch.com/ai](https://genizahsearch.com/ai) and ask a question, a name or a passage; no installation (the GenizahSearch GPT remains until 2026-12-11). Other assistants can use the [research skill](skills/cairo-genizah-research/README.md) or the [public API](docs/SEARCH_API.md).

### Desktop Installation

1. **Download:** the installer (`GenizahSearchPro_V11.6.1_Setup.exe`) from the [latest GitHub release](https://github.com/gershuni/GenizahSearch/releases/latest). It carries the program only.
2. **Install:** Run the installer and follow instructions
3. **First start:** the program downloads its search index and research databases (you choose which; more, or updates, later in the Data Manager). Each download is checked against an update list signed by the project. The search index can also be built on your computer from the **MiDRASH** dataset (`Transcriptions.txt`).

**Offline computers.** For a computer that never goes online, download on another computer, from the project's [Releases page](https://github.com/gershuni/GenizahSearch/releases), the installer (latest release) and the offline data pack files of the newest `offline-<n>` release (`GenizahSearch-data-<n>-index….zip` and `GenizahSearch-data-<n>-databases….zip`; `-visual` and `-corpus` are optional), all into one folder. Copy the folder to the computer (a USB drive is fine; do not unzip the pack files) and run Setup from it: Setup copies the pack files beside the program, and its first start installs them without asking and without the network, checked against the same signed list as a download. A computer that already has the program: Settings → Manage data... → **From a folder or zip file...**, and choose the folder (or a zip of it); on a new installation, the first-run window's **No internet on this computer?** does the same.

---

---

## Documentation

For detailed documentation, see the [docs/](docs/DOCUMENTATION_INDEX.md) directory:

* **[Documentation Index](docs/DOCUMENTATION_INDEX.md)** - Overview of all documentation
* **[Code Index](docs/CODE_INDEX.md)** - Code structure and architecture

---

---

## Development

```bash
python -m web.main            # web app on port 8081 (GENIZAH_PORT)
python genizah_app.py         # desktop app
python scripts/run_local_tests.py   # the test suite, in bounded lanes (never one pytest tests/ process)
```

Python 3.11, NiceGUI (web), PyQt6 (desktop). Read [docs/architecture/OVERVIEW.md](docs/architecture/OVERVIEW.md)
for how the repo is organised, [CLAUDE.md](CLAUDE.md) for project context, and
[docs/guides/DEVELOPER_GUIDE.md](docs/guides/DEVELOPER_GUIDE.md) before changing
environment variables or data paths. Release process: `python scripts/bump_version.py X.Y.Z`,
then the steps it prints.

---

## Credits & Data

* **Hosted & Supported by [Dicta — The Israel Center for Text Analysis](https://dicta.org.il/)**
* **Development:** Hillel Gershuni
* **Data Sources:**
  - Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). *MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments* [Data set]. Zenodo. [doi.org/10.5281/zenodo.17734473](https://doi.org/10.5281/zenodo.17734473)
  - [Princeton Geniza Project (PGP)](https://geniza.princeton.edu/) — Curated transcriptions, translations, and metadata for Cairo Genizah documents
  - Fragment of the Jewish Manuscript Studies (FJMS) — Domain classifications, scientific joins, bibliography, catalog records, joins and visual joins suggestions, and much more.
* **Lab Mode Algorithm:** Based on [Shmidman, Koppel, and Porat (2016)](https://arxiv.org/abs/1602.08715)

**Acknowledgments:**
Assisted by **Claude**, **Gemini**, and **GPT**.
Special thanks to Avi Shmidman, Elisha Rosenzweig, Ephraim Meiri, Elazar Gershuni, Itai Kagan, Elnatan Chen, and Adiel Breuer.
