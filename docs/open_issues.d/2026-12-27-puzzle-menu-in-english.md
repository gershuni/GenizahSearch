## P3 web: The Puzzle's right-click menu is in English on the Hebrew website
Where: `web/pages/puzzle.py::_showContextMenu`
Opened: 2026-12-27

A right click on a fragment opens a menu whose four lines (Flip Horizontal, Flip Vertical, Delete, Toggle
Background) are written in the script, so they stay in English when the website is in Hebrew. Read in the
code, not seen in a browser. Fix: hand the script its labels through `tr`, as the page's other strings are;
"Flip Horizontal" already has its Hebrew.
