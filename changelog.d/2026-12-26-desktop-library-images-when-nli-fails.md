## [Unreleased] -- Desktop: the library's own image where the National Library's does not load (desktop, branch `claude/desktop-joins-lab-30cc90`)

### Fixed

- **The Joins Lab's pictures came from the National Library alone.** When its picture does not load, the holding
  library's own image of the same page is shown (Cambridge, Manchester, Princeton, Penn, Oxford): on the results,
  the start page, the known joins, the fragment and both sides of Compare. Where a library's list of images lacks
  some of the pages it cannot be told which is which, and none is shown. While the National Library is down, only
  the first pictures wait for it (`shared/nli_circuit_breaker.py`). Oxford's images are still asked through the
  website alone.
- A picture that did not come says **"The library's image server is not answering."** when that is why, and "No
  image" only when there is none.
- **An Oxford leaf in the lab** showed an image of its volume's first leaves, and could be paged through the
  volume: it shows its own images, and ends with its own pages.
- **"No image" in an image's place** was written a few pixels high. It has the size of the program's text, in the
  lab, Browse and the Manuscript Viewer, and a long message is wrapped.

`shared/library_images.py::library_page_image` finds the address and `ImageLoaderThread(url, instead)`
(`desktop/image_loader.py`) asks for it after a failure. Tests: `tests/test_library_images.py`,
`tests/test_library_image_instead_qt.py`, `tests/test_desktop_page_versions.py`,
`tests/test_desktop_follows_window_theme.py`.
