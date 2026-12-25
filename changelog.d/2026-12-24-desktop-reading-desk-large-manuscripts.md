## [Unreleased] -- Desktop: the Reading Desk opens quickly with large manuscripts (desktop, branch `claude/desktop-reading-desk-large`)

### Fixed

- **All images draws and fetches what is in sight** and a window's height around it, then the others as
  they are reached; the list's thumbnails come three at a time (`desktop/reading_desk_images.py`). It did so
  for every image as it opened: three manuscripts with 129 images held the window up for some 40 seconds.
- **The line numbers of a long text no longer slow it down** (`desktop/widgets/line_number_text_edit.py`):
  every line of the text was placed again at each paint. Those near the ones in sight are placed, and the
  rest only counted.
