## [Unreleased] -- Browse on a phone: the image higher, its head one line (web, branch `claude/browse-phone-bars`)

### Changed

- **On a phone the manuscript's image starts higher on Browse**: 497px down the page in English and
  457px in Hebrew at 390px (English: 547px before). Nothing was removed; on a wider screen nothing changed. A phone keeps the lookup's
  own card: the site header's box is not the same (it takes "T-S NS" for a text search, where the card
  offers the shelfmarks that begin so).
  - **The image's head is one line**: its sources, zoom, full screen, and rotate left and right,
    reset, the image adjustments and Hide image in sight where they fit that line (full screen, one
    source, a wider phone), in a ⋮ beside full screen where they do not (they were a second line of
    icons). The browser measures it (`browseFitImageHead` in Browse's page script) when the head is
    drawn and when its width changes: shown, they must add no line to the head (whatever else is on
    it, the Bodleian's links too) and run past nothing. Each ⋮ entry presses its own button, so it works as on a wider
    screen; the ⋮ opens over full screen, and neither full screen nor the reading mode offers Hide
    image, in sight or in the ⋮, as on a wider screen (`web/pages/browse_toolbars.py::_phone_image_menu`). Where the sources and the tools do not fit
    one line (three sources, a narrow phone), the tools wrap whole to a line of their own.
- **Reset Image is an icon of its own** in the image adjustments' rows (the panel's and the fullscreen
  editor's), at every width, with its words beside it only where they add no line to the row (on a
  phone they took a third line). Its icon is
  not Reset View's (`web/pages/browse_image_tools.py::RESET_IMAGE_ICON`). On a phone the three
  sliders share their line with Invert and Reset Image, none narrower than 44px.
