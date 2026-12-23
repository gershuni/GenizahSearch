## [Unreleased] -- A phone's bar at the screen's foot (web, branch `claude/phone-bottom-bar`)

### Added

- **On a phone, Home, Search, Browse, Parallels and Menu are one tap away at the screen's foot**,
  each an icon with its word (the side menu's icons and names), the page shown in the theme's
  green (`web/phone_bar.py`). Menu opens the side menu. The bar hides while the page scrolls down
  and comes back on the way up, as the header does; it is not shown in Browse's full screen or
  reading mode, and it steps aside while a field is typed in. The page's end clears it, and the
  "How to cite" chip and notices rise above it. Nothing changes above 640px.
- **The header on a phone**: the site's name beside its mark where it fits, the go-to box (search,
  the shelf), the language and sign-in. The side menu's button, What's New and the theme button
  leave it: What's New is the side menu's first row after the pages, with its unread dot (on Menu
  too), and opens the news in a card; the theme is chosen at the side menu's foot, as before. The
  header's own 8px at each side give the name its room (NiceGUI's 16px around it are gone there).
