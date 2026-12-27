## [Unreleased] -- The Fragment Puzzle: fragments at their true size (web, branch `claude/puzzle-true-size-c4c95c`)

Behind `IMAGE_SCALE_ENABLED`, off by default, with the scale bar of Browse's image.

### Added

- **Fragments whose photographs were measured come in at one scale**, so that their sizes can be compared and a
  fit tried. The first one comes in as before and sets the scale; when a later one does not fit in view, the
  canvas is zoomed out. The size follows the image: the other side, another page, the background, a crop
  (`web/static/js/puzzle_true_size.js`, `web/components/puzzle_true_size.py`).
- **"Same scale", a switch on the toolbar.** On, resizing one fragment resizes them all by the same factor and about
  the same point, so that an arrangement holds together; turning it on brings the measured fragments to one scale, each
  where it stands. Off, each is resized alone. One Undo takes back a whole step. A new puzzle starts with it on, a saved
  one as it was saved.
- **A scale bar** on the canvas and under the exported picture.
- **A mark under a fragment** whose size is not known, or that was sized by hand, with a button that gives it its
  true size back; and one line on the canvas while not all fragments are at one scale, with the switch.
- **Each of these texts can be closed**, and then does not come back for the same fragments until "Same scale" is turned
  on or a puzzle is opened.
- **A saved puzzle opens exactly as it was saved.** `join_documents` has a new column, `same_scale`, and a published
  puzzle the same key while it is on; a desktop app without them reads and saves both as before.
- `/api/puzzle_photo_size/{sys_id}`: how many millimetres the photograph covers that the canvas asks for; an answer only
  where the manuscript has as many images as FGP has photographs of it.
