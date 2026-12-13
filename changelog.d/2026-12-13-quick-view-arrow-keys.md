## [Unreleased] -- The arrow keys move through Quick View's results, with Shift its pages (web, branch `claude/competent-ishizaka-4c600f`)

### Added
- **The arrow keys in the search page's Quick View.** An arrow goes to the next or previous
  result, Shift and an arrow to the next or previous page of the manuscript open, by pressing
  those buttons (`web/pages/search_results.py::_QUICK_VIEW_KEYS_JS`). The keys had no effect
  there before; only /browse had them. The rules are Browse's: in Hebrew the next one is to the
  left; nothing happens at the first or last result or page, with the focus in a text field, an
  editable text or a slider, with Alt, Ctrl or Cmd, or while another dialog or a menu is open
  over Quick View. The listener is added when the dialog is shown and removed when it is hidden,
  and it removes itself if the dialog leaves the page without being hidden. The buttons'
  tooltips name their keys, as on /browse.
