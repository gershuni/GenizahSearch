## [Unreleased] -- Exit Edit belongs to the page being edited, and can save; the "Version" chooser to the page shown (desktop, branch `claude/exit-edit-page`)

### Changed
- **Exit Edit asks before it drops what was typed, and can save it.** With something unsaved: "Save"
  (a draft, as the Save button) and out, "Exit without saving", or "Keep editing". A save that does
  not go through keeps the edit open. The same question comes before another page or version, before
  the Manuscript Viewer closes (X, Esc, another result opened) and before the program quits.
- **A message that asks for an account has a Login button** ("Please login to make corrections."):
  signed in there, what was pressed goes on. Everywhere such a message is shown; Save and Submit
  after a sign-out show it too.

### Fixed
- **A click after the end of a Hebrew line puts the caret at that line's end**, while editing; it went
  to the start of the next line. Up and Down onto a shorter Hebrew line did the same, and Up could
  not get past it. In both windows, for lines the window wraps too.
- **Browse's "Version" chooser is short, as the Viewer's.** It was as wide as its longest reference and
  pushed Edit and the buttons after it out of sight. The whole row is in its tooltip and in the
  opened list.
- **Saving or sending a correction keeps the page's editions in "Version"**, in both windows, and
  Browse's link to the page's Princeton record; the chooser names the correction whose text is shown.
- **Another page no longer opens in edit mode, nor gets the last page's text.** Edit mode stayed on
  when another page, volume, result or manuscript was shown, and Exit Edit then put the first page's
  text under the new page's number. Now moving on, choosing another version, View All and the Reading
  Desk end edit mode, in Browse and in the Manuscript Viewer. "Keep editing" stays on the page, with
  the page list, volume, View All and "Version" as they were.
- **Exit Edit gives back what was on screen, as it was drawn.** In the Viewer an edition's own
  `*note*` lost its stars and turned red, an English translation was laid out right to left, and on
  a page with no text what was typed stayed; Browse lost the marks of the search and the layout of
  every version. After Save it gives back the saved draft, and "Version" names it.
- **What arrives while editing leaves the edit alone.** The catalogue record, the editions or a
  switch of Translations drew the page again over what was typed. Browse also took the edited text
  for the page's V0.8.
- **"Version" lists the shown page's versions only.** It kept the last page's corrections and
  editions when the corrections server did not answer or the new page had no editions, and Find
  Parallels could send them. In Browse an edition chosen on the second page could show the first
  page's text, and switching volume left the first volume's editions. A page's own corrections are
  there again on returning to it.
- Choosing V0.8 on a page with no text empties the pane in both windows. Find Parallels from a My
  Library file in the Viewer sends that file's text, not the page shown before it.

### Notes
- New module `desktop/edit_mode.py`; `apply_line_numbered_text` ends edit mode before it draws
  over an edit, so a way to another page that does not ask still cannot mix two pages.
- `desktop/corrections_ui.py::signed_in` is the one place that asks for an account;
  `desktop/browse_toolbar.py::VersionList` is the short chooser.
- New module `desktop/widgets/line_ends.py`: Qt takes a point past the end of a right-to-left line for
  the start of the next one; it corrects the click and the arrow keys while a text is edited.
- Tests: `tests/test_edit_mode_page_change_qt.py`, both windows through their own handlers;
  `tests/test_line_ends_qt.py`, which fails if Qt no longer needs the correction.
- Left as an open issue: `docs/open_issues.d/2026-12-23-browse-edit-view-all.md`.
