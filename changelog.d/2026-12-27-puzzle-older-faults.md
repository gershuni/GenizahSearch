## [Unreleased] -- Fragment Puzzle: page turns, thumbnails and handles (web + desktop, branch `claude/puzzle-older-faults`)

### Fixed

- **Turning the page of a Mosseri fragment shows the other side.** It asked for the same image again and changed only
  the label, and so did every fragment from a private collection in Cambridge's library, and those of Oxford's that are
  shown from their part. The page that adds a fragment and the list its pages are turned by now have one answer
  (`web/puzzle_folios.py`), and a page turned to one of NLI's images drops the library's address.
- **Thumbnails, published pictures and the export the server draws show JTS's, Manchester's, Mosseri's and Oxford's
  fragments at the size and place they have on the canvas.** The drawing took every image for 800 pixels wide, while the
  website's canvas has another library's at up to 2000: such fragments came out small and scattered. It now counts the
  width the image has (`shared/puzzle_export.py`), in the desktop too, whose Bodleian images come in one size. A
  picture made before is replaced when its puzzle is next saved or published.
- **The selected fragment's handles stay on its corners** after the scale and rotation sliders and "Fit all".
