## [Unreleased] -- Community, Parallels Search and five dialogs in the theme's colours (web, branch `claude/theme-colours-community-parallels`)

- **Community, Parallels Search, the correction editor, the anchor viewer and the catalogue,
  Visual Similarity and comment dialogs take their colours from the theme**, as Browse does since
  the design review's first web item. In the dark theme they had kept light-theme colours: the
  correction editor's white bars, whose title was white on white; Community's pale red and green
  text boxes; the catalogue dialog's pale section bars; Visual Similarity's pale rank and library
  badges; the anchor viewer's cream text panel. The anchor viewer's text panel is now the theme's
  card in every theme (it was cream in all three), and the Puzzle Join dialog's head the site's
  masthead colour (it was cyan).
- The catalogue and Visual Similarity dialogs keep their own purple and orange heads, now named once
  in `web/static/common.css` (`--dialog-catalog`, `--dialog-vs`) with a lighter text shade for the
  dark theme.
- New classes in `web/static/common.css` (`gs-muted`, `gs-ground`, `gs-on-frame`,
  `gs-soft-negative`...) name the theme's colours for these pages; Quasar's theme colours
  (`color=negative`, `text-positive`) replace its fixed ones (`color=red`, `text-green-500`).
- `tests/test_page_colour_ratchet.py` pins what is left in each file (a list's default colour,
  the anchor viewer's full-screen black and a join's red marks): a fixed colour added fails it.
- **Parallels Search keeps Options, and Find Parallels, beside the text on a laptop screen.**
  Below about 1430 px of window with the side menu open, the Options pane dropped under the text
  and the run button went off the bottom of the screen: the text pane started from the one-line
  width of its paragraph separator row. It now starts from nothing and keeps at least 24rem, so the
  panes stack only on a narrow window or a phone
  (`tests/render_smoke/test_parallels_panes_side_by_side_render_smoke.py`).
- Not changed: the Search page and its results, the Fragment Puzzle, and every other layout.
