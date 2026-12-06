## [Unreleased] -- Fragment Puzzle: a puzzle's fragment data is checked when it is opened and encoded when it is drawn (web + desktop, branch `claude/puzzle-load-hardening`)

Deploy: code only.

### Changed
- **A published puzzle's fragments are checked when it is opened.** Each field is coerced to its
  type and checked: the system number, the NLI image id, the library, finite numbers within
  bounds; an image address off the known library hosts is dropped. A fragment that fails is left
  out with a log line, and a published puzzle with no fragment left opens as "Could not load
  document" (`shared/puzzle_model.py::fragment_from_dict`,
  `shared/puzzle_publish_service.py::openable_published_document`). A puzzle saved in joins.db
  (both apps) have their types and numbers checked the same way.
- **The Katz Center scans' image server is a known library image host**
  (`iiif-images.library.upenn.edu`, matched exactly: `shared/puzzle_image_service.py::DIRECT_IMAGE_HOSTS`),
  so a published Katz fragment keeps its image address, which the desktop draws it from.
- **The web Puzzle builds its canvas calls in one place.** `web/puzzle_js.py` writes every value
  into the JavaScript as a JSON literal or a coerced number, and every image address with its
  parameters quoted; `web/pages/puzzle.py` no longer builds those calls by hand
  (`tests/test_puzzle_load_hardening.py`).
- **A community join's fragment ids are checked and encoded.** Only a corpus system number is
  kept as a joined fragment's id (`web/components/joins_panel.py::_corpus_sys_id`); the Reading
  Desk's image fallback goes in an attribute of its own and Browse's "View whole document"
  images escape their values (`tests/test_browse_join_ids_encoded.py`).

### Removed
- **`/api/oxford_debug` and `/api/browse_debug/{sys_id}`.** Two diagnostic routes that answered
  without any check; nothing in the repository called them (`tests/test_web_debug_routes_removed.py`).

### Fixed
- **The `/_internal/*` diagnostics compare their secret header in constant time**
  (`web/main.py::_memstat_secret_matches`, `secrets.compare_digest`; an absent header is refused
  without an error; `tests/test_memstat_secret_compare.py`).
