## [Unreleased] -- Desktop: four surfaces follow the window's light or dark theme (desktop, branch `claude/desktop-light-dark-faults`)

Four places drew a fixed look whatever the Windows app theme. Each now follows the window's
lightness, the test the app already uses.

- **Joins Lab, the query Preview box** was dark (`#2d2d2d`) in a light window. In a light window it
  is pale slate with dark text (9.5:1); the dark theme keeps the box it had
  (`desktop/join_workbench.py::query_preview_style`).
- **The line-number gutter** beside a transcription is narrower: 4 px each side of the numbers
  instead of 8, 22 px for two digits instead of 30; the text area's own margin keeps numbers and
  text 8 px apart. In right-to-left text it no longer stays behind when its pane grows. It followed
  the pane through a `resizeEvent` set on the widget, which sip never calls once the widget has
  had a resize, and the Joins Lab adds its gutter after layout: a wider pane drew its text under
  the gutter. An event filter now moves it (`desktop/widgets/line_number_text_edit.py`). In the
  Hebrew interface the numbers sat against the text: the painter mirrored their right alignment
  to the gutter's text side. They are right-aligned between the paddings in either language. Every
  transcription pane with line numbers (Browse, the Manuscript Viewer, the Joins Lab) gets the
  narrower gutter.
- **Personal Lists**: a list's or project's name was drawn in its own colour, and gold (every
  list's default), yellow and light orange read at 1.2-1.7:1 on white. The colour is now the
  icon's, exactly: a dot for a list, a folder for a project. The name is the same hue at the
  lightness that reads at 4.5:1 or more on the tree's background, darker on a light tree and
  lighter on a dark one, where dark colours (brown, purple) read at about 2:1 before. A colour that
  already reads is drawn as it is (`desktop/lists_look.py`).
- **The image viewers** (Browse by Shelfmark, the Manuscript Viewer) had a near-black ground
  (`#222`) in a light window, and the Lists preview's picture box `#1a1a1a` with its "No image" in
  black. In a light window they are pale slate (`#e2e8f0`, the Joins Lab's own picture boxes);
  the dark theme is unchanged; a viewer that is open when Windows switches theme follows it
  (`desktop/viewers.py::image_ground_colors`). The fullscreen image window and the Reading Desk's
  pictures stay dark: both are dark by design, their own controls drawn for a dark ground.
- **A theme switch while the program is open**: the Preview box, the lists' names and icons and
  the Lists picture box are drawn again when Windows switches between light and dark
  (`desktop/lists_look.py::follow_theme`, `JoinQueryBuilder.changeEvent`); a name's shade worked
  out for white would otherwise stay on the dark tree (gold at 3.2:1).

No new `setStyleSheet(` call: the viewers' one is replaced by a background brush (one fewer).
