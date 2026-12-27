## [Unreleased] -- Words on image: one button with a menu, also by the image (web, branch `claude/word-places-one-menu`)

### Changed

- **Words on image is one button with a menu**: turn it on or off, and choose how a word is shown. Before, a second button with
  sliders stood beside the switch, in another colour and with no sign of what it belonged to
  (`web/components/word_positions.py::Choices`).
- **The same button is among the image's tools** on Browse, and on a phone in their ⋮ menu. A choice made in one place shows
  in the other.

### Fixed

- **While Measure is on, no word is enlarged**, where it stands or in the corner: the enlarged word covered the lines to be
  measured. It comes back when Measure is closed (`web/static/js/word_positions.js`).
