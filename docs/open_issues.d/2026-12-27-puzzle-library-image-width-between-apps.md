## P3 desktop: An older puzzle published from the website opens with JTS's, Manchester's and Mosseri's fragments too small and out of place
Where: `shared/puzzle_model.py::count_on`, `desktop/puzzle.py::_on_image_loaded`, `web/pages/puzzle.py::addFragment`
Opened: 2026-12-27

A fragment's place, scale and crop count the pixels of its image on the canvas, and the two apps have
another library's image at different widths: the website's proxies ask for 2000, the desktop's canvas for
800. The width is now kept with each such fragment (`PuzzleFragment.image_width`), and either app counts
by it when it opens the puzzle. A puzzle published before that has no width, and which app it came from is
not recorded: "Open in Puzzle" still shows such a fragment at about 40% of its size beside NLI's, and
moved, or 2.5 times too large the other way about. Publishing it again from the app that made it repairs it.

Fix sketch, if it matters: for a published puzzle without a width, offer the reader both, or take the
website's 2000 where the scales of the measured fragments then agree.
