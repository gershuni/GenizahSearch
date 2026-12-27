## [Unreleased] -- Desktop: Browse says how to start, and small faults of its bars (desktop, branch `claude/desktop-leftovers`)

### Added

- **Browse by Shelfmark with nothing open shows how to start** (`desktop/browse_idle.py`, new), where some
  thirty greyed controls stood over two empty panes: what to type, three shelfmarks that open on a click,
  the last manuscripts opened, Pick from the shelf, Browse by List and Browse by Identification. A click on
  the tab puts the cursor in the Go to box. A shelfmark that was not found leaves the page, with the text
  selected to be mended; the tab used to stay at "Loading".
- **The last manuscripts can be hidden**, as the recent searches of the Search tab: one x, one setting for
  both (`desktop/start_page.py`, new, the page the two tabs share).

### Changed

- **One outline goes round the buttons of one choice**: Page, All pages and Reading Desk; the image's two
  sources (`desktop/widgets/list_switch.py`).
- **Parallels Search's filter chips wrap** onto a second line, as Search's do. Eight filters were each cut at
  1,280 px, and needed a wider window at the largest text.

### Fixed

- A shelfmark opened in the first seconds after the program starts, while the catalogue is being read, failed
  with "dictionary changed size during iteration" (GS-304). It now waits and opens when the catalogue is read,
  and the page says so. An index built from a partly read catalogue is no longer kept.
