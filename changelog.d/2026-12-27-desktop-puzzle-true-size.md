## [Unreleased] -- The Fragment Puzzle of the desktop app: true size, and the lines of writing (desktop, branch `claude/desktop-puzzle-true-size`)

What the website's Puzzle has, behind the same switches: `IMAGE_SCALE_ENABLED`, off by default, and for the lines
also the word places file (`WORD_POSITIONS_ENABLED`, on in the desktop app when unset).

### Added

- **Fragments whose photographs were measured come in at one scale.** The first comes in as before and sets the scale;
  when a later one does not fit in view the canvas is zoomed out. The size follows the image: the other side, another
  page, the background, a crop (`desktop/puzzle_true_size.py`).
- **"Same scale", a switch on the toolbar.** On, resizing one fragment (its handles, the wheel, the slider, the buttons)
  resizes them all by the same factor about the same point; turning it on brings the measured fragments to one scale,
  each where it stands. Off, each is resized alone. Undo on the canvas, or Ctrl+Z, takes back a whole common resize. A new puzzle
  starts with it on, a saved one as it was saved, on the website too.
- **A scale bar** on the canvas and under the exported picture; **a mark** under a fragment whose size is not known or was
  changed by hand, with a button that gives it its true size back; one line while not all fragments are at one scale.
  Each can be closed, and then does not come back for the same fragments until "Same scale" is turned on or a puzzle is
  opened.
- **"Extend the lines", a switch.** Each fragment's lines of writing go on as thin lines past its two sides, in its own
  colour, and move and turn with it. It is off when the window opens and nothing of it is saved; an exported picture has
  the lines only while it is on. How many fragments have no known lines is said beside it, and the reader can draw one by
  dragging along a line of writing (`desktop/puzzle_line_guides.py`).

### Fixed

- **A puzzle with another library's image opens the same in both apps.** The two have such an image at different widths,
  and the numbers of a saved fragment count its pixels: the width is now kept with it. Puzzles saved before this open as
  they did (web and desktop).
- **A fragment resized by its handle goes with the mouse** at any zoom and any angle.
- **A crop leaves what remains of the fragment in its place**, also when it is resized, turned or flipped.
- **Another library's image keeps its own address** when its page is turned or its background is processed again: the
  image did not come before.
