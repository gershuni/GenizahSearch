## [Unreleased] -- Browse's reading mode (web, branch `browse-reading-mode`)

### Added
- **A reading mode on the Browse page.** F, or the new button in the shelfmark's green card, puts
  the browser in full screen and hides the site's header, the side menu, the info bars and the
  footer. One compact bar stays. It holds:
  - the shelfmark;
  - the page, with Previous / Next page;
  - Previous / Next result, when Browse was opened from a search;
  - the version chooser, moved there and not redrawn, so the version the reader chose stays;
  - the dictionaries' switch (the letters עع) and, while the lookup is on, "type a word": the same
    controls and the same preference as in the text's head, which the mode hides. They are moved
    there and back, so a reader who starts in the mode can turn on click-to-look-up or type a word
    without leaving it;
  - Copy Link, whose link leaves the mode out;
  - Exit.

  The image and the text share the rest of the screen side by side. On a phone one pane shows at a
  time, and the bar's Image / Text switch changes it. A phone's bar has two lines: the shelfmark, the
  page and the results, then the tools.
- **Leaving the mode.** Esc, Exit, F again, or leaving the browser's full screen leave the mode. An
  Esc that the dictionary panel takes leaves the mode on.
- **The mode stays on** across page turns and Next / Previous result. The address carries
  `reading=1`, so a reload or the next result opens in the mode. Opening the next result loads a
  new page, so the browser leaves its full screen there; a tap on the bar asks for it again. Where
  the browser has no full screen (an iPhone, a page in a frame), the layout still takes the whole
  window.
- **The button is new for a short time.** Until the reader first turns the mode on, and never after
  2027-01-15 (`browse_reading.NEW_UNTIL`; a later release moves it), the green card's button is
  amber and reads "New! Reading mode", as the dictionaries switch did. On a phone it is the icon
  with an amber dot. Nothing to dismiss; `/reset-hints` forgets it.
- The mode is not offered in the editor, in the all-pages and Reading Desk views, or on an
  embedded page. Code: `web/pages/browse_reading.py`; the address parameter is read in
  `web/main.py`'s `/browse` route.

### Changed
- **F opens the reading mode, not the image's full screen.** The image's own button still opens
  the image's full screen, and F leaves the image's full screen while it is open. The keyboard
  card ("?") lists F as Reading mode and Esc as Exit reading mode.
  The Help Center says the same: the keyboard list names F as the reading mode, and Browse's
  features gain a Reading mode line (`web/pages/help.py`, both languages).
