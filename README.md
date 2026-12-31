# Dicta Genizah Search Pro 13.0.0

**Collaborative Research Platform for the Cairo Genizah**

A comprehensive research environment for the Cairo Genizah, featuring a **Web Platform** ([Dicta Genizah Search](https://genizahsearch.com)), **Community Features**, and full **WCAG 2.0 Accessibility**.

> **Web Access:** [genizahsearch.com](https://genizahsearch.com) (אתר הגניזה של דיקטה) - Search, browse, and collaborate from any browser

---

## Desktop Installation

**You need** Windows 10 or 11 and 8 GB of memory.

1. **Download** `GenizahSearchPro_V13.0.0_Setup.exe` from the [latest release](https://github.com/gershuni/GenizahSearch/releases/latest) and run it.
2. **First start:** choose where the data is kept (any drive) and which parts to download. Only the
   search index (about 8 GB) is needed to search; the letter-level index and the research databases
   are optional, up to about 28 GB in all. Settings → Data → **Manage data...** adds or removes
   parts later.
3. **Restart** when the program asks.

**Upgrading:** run the new installer over the old one; your data, lists and settings stay.

**Offline computers:** download the installer and the pack files from the newest `offline-<n>`
release (now [offline-4](https://github.com/gershuni/GenizahSearch/releases/tag/offline-4)) into
one folder, copy it to the computer and run Setup from there. The release page has the steps in
English and Hebrew.

---

## What's New in Version 13.0.0?

**Improved automatic transcriptions.** MiDRASH's transcriptions, improved by AI (Gemini 3.8 Flash),
are being added gradually as another version, MiDRASH-Dicta; this release adds 541,000. A search reads
both versions, MiDRASH-v0.8 stays beside the new version, and "Matched in / What's new" can show
only what the new transcriptions found. On 6,500 pages that also have a scholarly transcription, 64 of 100 words
are read correctly, against 52 before. This is still an automatic transcription: in a familiar
text, such as verses of the Bible, the AI may write the known words and not what is on the page.

- **Pages that had no automatic transcription** are being added gradually. They were read from the photographs by AI (Gemini 3.8 Flash), with the help of Kraken's automatic reading. Their transcription is named Dicta.
- **Corrected pages**: on some pages, a passage that belongs to another manuscript was taken out of the automatic transcription. […] marks its place, and the text as MiDRASH published it is still in the list of versions.
- **A word's place on the image**, and the reverse, on some of the images; more are added gradually.
- **Measure on the image**, see what fits in a gap, and compare or arrange fragments at one scale, with their lines extended to see which meet.
- **Joins Lab** rebuilt, with three ways to find the missing piece: Visual similarity, Fill in the missing words, Search the texts.
- **Browse by Identification** with a page to start from, lists in pictures, and selecting several manuscripts.
- **Community** rebuilt: questions, findings, joins, corrected readings and notes; "Comment or ask" from any manuscript.
- **What's New since your version**, with a short tour.
- Website: My Lists with a preview, a search page that scrolls as one, a bar at the foot of the screen on a phone.
- Desktop: a calmer Search and Browse, a rebuilt Reading Desk, the website's icons, one text size for the menus, buttons and lists, a Go to box beside the tabs, and Print with a preview.
- **Help** rewritten in short pages with pictures, the same in both apps.
- Princeton Geniza Project data updated: 37,310 documents, 281 of them new.
- Fixes: phrases at the start or end of a line are found on every such line, more manuscripts show the right images, and unrelated printed books no longer appear in the results.
- A new desktop installer, 13.0.0.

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
- **Two automatic transcriptions**: MiDRASH-v0.8 and MiDRASH-Dicta, its AI-improved version, searched
  together
- **Tools on the image**: a word's place, measuring in centimetres, and what fits in a gap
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

---

## Credits & Data

* **Hosted & Supported by [Dicta — The Israel Center for Text Analysis](https://dicta.org.il/)**
* **Development:** Hillel Gershuni
* **Data Sources:**
  - **MiDRASH automatic transcriptions** (CC BY 4.0): Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). *MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments* [Data set]. Zenodo. [doi.org/10.5281/zenodo.17734473](https://doi.org/10.5281/zenodo.17734473)
  - [National Library of Israel](https://www.nli.org.il/) (Ktiv) — the catalogue (system numbers, shelfmarks, call numbers and titles), the Ktiv bibliography, and its cross-reference of manuscript images, with folio labels, material and number of folios; images from its IIIF server for every library whose own images the site does not show, and wherever a library's own are missing. The Friedberg Genizah Project's data came to this site through it, in the FIST database.
  - [Friedberg Genizah Project](https://fjms.genizah.org/) (FJMS) — domains, catalogue records, descriptions and references, bibliography, measurements, the order of the shelves, joins and suggested joins from image similarity; scholarly transcriptions, and translations into Hebrew and English
  - [Princeton Geniza Project (PGP)](https://geniza.princeton.edu/) — scholarly editions and translations, each credited to the scholars PGP names; document records (type, languages, dates, descriptions and subject tags); and its grouping of fragments into documents
  - [Bodleian Libraries](https://hebrew.bodleian.ox.ac.uk/) — the catalogue of its Genizah fragments (part titles, contents and provenance) and the images of the Oxford fragments, from its Genizah Fragments site
  - [Cambridge Digital Library](https://cudl.lib.cam.ac.uk/) — some catalogue data (its classmarks, which the shelfmark search accepts, and a link to each item's catalogue record) and images of manuscripts of Cambridge University Library and the Mosseri Collection, where they match the manuscript's pages
  - The twelve pictures of subjects in Browse by Identification (`shared/subject_pictures/`) are details of manuscripts of the Katz Center, from images provided by the University of Pennsylvania Libraries
  - The manuscripts in Help's pictures of the screen (`shared/help/pictures/`) are the Katz Center's, from images provided by the University of Pennsylvania Libraries
  - Images also from the University of Manchester Library (its LUNA server), the University of Pennsylvania Libraries (the Katz Center's manuscripts) and the Jewish Theological Seminary Library (through Princeton's digital library), for manuscripts they hold
  - [Sefaria](https://www.sefaria.org/) — texts of classical Jewish works: those loaded into the Parallels Search and, with other open sources, the known works that Computed Identifications match fragments against
  - [Dicta Translation](https://translate.dicta.org.il/) — the machine translations between Hebrew and English of catalogue titles, records and descriptions
  - Dictionaries: Joshua Blau, *A Dictionary of Mediaeval Judaeo-Arabic Texts* (Jerusalem 2006), published with permission of the Academy of the Hebrew Language and the Israel Academy of Sciences and Humanities; Lane's *Arabic-English Lexicon*, text provided by the Perseus Digital Library; M. A. Friedman, *Dictionary of Medieval Judeo-Arabic for the Geniza Documents of the India Book and Other Texts* (Jerusalem 2016)
* **Lab Mode Algorithm:** Based on [Shmidman, Koppel, and Porat (2016)](https://arxiv.org/abs/1602.08715)

**Acknowledgments:**
Assisted by **Claude**, **Gemini**, and **GPT**.
Special thanks to Avi Shmidman, Elisha Rosenzweig, Ephraim Meiri, Elazar Gershuni, Itai Kagan, Elnatan Chen, and Adiel Breuer.
