## [Unreleased] -- The "How to cite" chip no longer covers the English side menu (web, branch `claude/cite-chip-away-from-menu`)

### Fixed

- **The "How to cite" chip is at the bottom right in both languages** (design review 2026-12,
  web item 3; `web/citation_chip.py`). It was fixed at the bottom of the inline start: the right in
  Hebrew, over the page, but the left in English, where the side menu is in both languages. At
  1440x900 in English it covered the Accessibility Statement link (and the theme buttons in
  shorter windows); on a phone it lay on the open menu's foot. It now sits on the side away from
  the menu in both, 14 px from the bottom and from the right (`CHIP_BOTTOM_PX`, `CHIP_SIDE_PX`).
  - The menu's foot no longer keeps 56 px of room for the chip (`.sidebar-footer`).
  - The My Lists preview, on the right in English, keeps that room at its foot instead
    (`.lists-preview`), so its last row scrolls clear of the chip.

### Tests

- `tests/test_cite_chip_away_from_menu.py`: the chip's side is the right and does not follow the
  language; the menu's pairing in `web/main.py` that puts it on the left in both; the menu's foot
  keeps no room; the lists preview's foot is at least the chip's height above the bottom. The first
  and the last fail on the rules before. `tests/test_small_layout_faults.py` reads the chip's height
  from `CHIP_BOTTOM_PX`.
- Browser, 1440, 1100 and 390, Hebrew and English, light, parchment and dark: the chip never
  meets the menu (at 390 with the menu open as well); the lists preview checked at 1100 in English
  with a stand-in built from its real classes, as My Lists needs a sign-in.
