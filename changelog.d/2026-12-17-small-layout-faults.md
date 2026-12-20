## [Unreleased] -- Three small layout faults (web, branch `claude/lucid-ride-gvsmuj`)

### Fixed

- **/download: the button's icon sat on its label in Hebrew**, and 33 px from it in English.
  The icon was named `windows`, which is no Material icon: the font drew `window` and an empty
  `s`, twice the icon's width. It is `window` now (the same four panes), 12 px from the label in
  both directions (`web/pages/download.py`).
- **/atlas: the page title was 96 px and thin** beside every other page's 30 px bold. It had no
  classes and took the framework's own h1 (`web/pages/atlas.py`).
- **On a phone the "How to cite" chip sat on the last line** of a page scrolled to its end
  (/ai, /settings, /start, /whats-new). The page's bottom padding there was 12 px or 8 px and the
  chip takes 46 px; it is 56 px now, as under the side menu's footer. Wider screens are unchanged
  (`web/static/common.css`).

### Tests

- `tests/test_small_layout_faults.py` pins the three causes.
