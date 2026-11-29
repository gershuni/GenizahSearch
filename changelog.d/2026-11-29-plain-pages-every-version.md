## [Unreleased] -- The plain pages show every version of a text, the whole manuscript's text, and an Oxford leaf's part (web, branch `claude/plain-pages-versions-oxford`)

Follow-up to the plain record pages of v11.4.0 (`/manuscript/...`), which a browser, a plain fetcher and an AI tool read without scripts.

### Added

- **Every version of a page's text.** `/manuscript/<sys_id>/page/<uid>` showed one text: the Princeton Geniza Project's when the page had one, else the automatic transcription. It now shows every text the version chooser offers on Browse for that page, each with its credit: the Princeton Geniza Project's and the Friedberg Genizah Project's editions and translations, then the automatic transcription (`shared/page_texts.py`, the chooser's own rule).
- **A text that is not the page's alone says so.** The Princeton Geniza Project edits documents, and a document can be made of several fragments or cover both sides. A text of a join now names the fragments and links their records; the text of a whole document or manuscript, and a part of a longer text, are called that. The record's Document section names a join's fragments too.
- **The whole manuscript's text on one page:** `/manuscript/<sys_id>/text` (`web/manuscript_text_page.py`). The scholarly editions and translations, each once and whole, then the automatic transcription page by page; fifty texts at a time, with the address of the next ones. The record, each page's page, `/llms.txt` and the AI tools page link it.
- **An Oxford leaf's part in the Bodleian catalogue.** At the Bodleian each leaf has its own shelfmark, and a text that runs over several leaves is described once, as a part of its volume. An Oxford record now says which leaf of which volume it is, names its part with the catalogue's description and address, gives its number in the Neubauer - Cowley catalogue, and links the part's other leaves.
- **Catalogue references** on every record: the manuscript's numbers in the printed catalogues.

### Changed

- **A plain page costs one `/api/browse` request for each text it shows,** on the API's own counters, as the API gives one text a request: the first before anything is read, the others once the page knows its texts (`web/search_api.py::charge_browse_texts`). A caller with fewer requests left than the page has texts gets the texts it has requests for, and the page says how many are not shown; the whole-text page stops there and gives the address of the rest. A page is still never a cheaper way to the same texts than the API.
- **A text on a plain page is cut at 10,000 characters,** the most the API gives for one request, instead of the API's default of 4,000, which cut about one scholarly text in seventeen.
- The page reads its page as `/api/browse` does (`shared/browse_service.py::fetch_browse_page`) and no longer its enrichment; each text's block has its own id (`text-pgp-<id>`, `text-fgp-<id>`, `text-automatic`).

Code only, no sidecar. Tests: `tests/test_record_page_text.py`, `tests/test_record_page_whole_text.py`, `tests/test_record_page_oxford_part.py`, `tests/test_record_page_real.py` (local data: T-S NS J22, T-S AS 151.33 and MS heb. e.25/5).
