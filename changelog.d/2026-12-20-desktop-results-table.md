## [Unreleased] -- Desktop: the Search results table reads more easily (desktop, branch `claude/d3-results-table`)

Four faults of the Search tab's results table, each seen in the real program on Windows before the
change (a Hebrew search of 8,505 results):

- **The hits** were red and bold. On a selected row, the style's solid highlight, red and black
  text could hardly be read. A hit is now on a yellow ground under dark text (`#fde68a`, the
  website's mark), a dark amber under white in a dark window; the hit carries its own ground and
  text, so it reads the same on any row (`desktop/theme.py`: `hit_bg`, `hit_text`).
- **A selected row** was the style's solid highlight. It is a light tint under the window's own text
  colour, with or without the focus, and a dark tint in a dark window
  (`desktop/result_table.py::RowTintDelegate`; `row_selected`).
- **The snippet** was cut mid-word at both edges of its cell, with nothing to say that the text goes
  on. It shows whole words: a word the cell's edge would cut is hidden, and so is the first or last
  word the search engine cut (it cuts 60 characters from the hit, not at a word); an ellipsis stands
  where text is hidden or where the page goes on. The hit is never hidden by this
  (`desktop/ui_widgets.py::MatchCentredSnippet`, *elide*).
- **The columns** had fixed pixel widths (the snippet 600, the shelfmark 175, the system number
  135...), which the window then squeezed: in a 1280-pixel window the snippet had 160 pixels and
  the empty Domain column 125. Each column is now as wide as its header and its rows ask, at most a
  share of the table's width; the snippet keeps at least a quarter of it while every header is
  whole, and takes what the others leave. When the window is too narrow for all, the columns give
  way in order, none below its header: the shelfmark last, then the title and the system number. A
  column sized by hand keeps its width; a change of text size measures them again
  (`desktop/column_chooser.py::ColumnFitter.fit_contents`, `desktop/result_table.py`). A column's
  header is as wide as its label and its filter and list icons, which overlapped the label before
  (`desktop/ui_widgets.py::CheckBoxHeader.sectionSizeFromContents`).

All of it is display only: the Snippet filter, "Copy Result" and every export read the result's own
snippet, as before. The cells and the tint follow a switch between light and dark while the
program is open. No new `setStyleSheet(` call.
