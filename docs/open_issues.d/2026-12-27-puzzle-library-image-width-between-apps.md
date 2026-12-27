## P3 desktop: A puzzle published from the website opens with JTS's, Manchester's and Mosseri's fragments too small and out of place
Where: `shared/puzzle_model.py::PuzzleFragment`, `desktop/puzzle.py::_load_document`, `web/pages/puzzle.py::load_document`
Opened: 2026-12-27

A fragment's place, scale and crop count the pixels of its image on the canvas, and the two apps have
another library's image at different widths: the website's proxies ask for 2000, the desktop's canvas for
800. "Open in Puzzle" on a published puzzle therefore shows such a fragment at about 40% of its size
beside NLI's, and moved; the other way about, 2.5 times too large. Found from the code while making the
server's drawing count the canvas's own width (`shared/puzzle_export.py`); not tried in the desktop.

Fix sketch: keep the image's width with each fragment (a new optional field), and convert the scale, the
place and the crop when a document is opened on a canvas that has the image at another width. A document
without it was saved by the app that holds it, except a published one, whose app is not recorded.
