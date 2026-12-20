## [Unreleased] -- Browse in the site's look, in all three themes (web, branch `claude/browse-light-pass`)

### Changed

- **The Browse page takes its colours from the theme** (design review 2026-12, web item 1).
  Its cards, bars and buttons had colours of their own, the same in the light, parchment and dark
  themes: 113 hex colours and 56 Tailwind colour shades in `web/pages/browse.py`, now 9 and 0. No
  control moved and none does anything new.
  - The manuscript's card and the heads of the Reading Desk and of its dialogs are the theme's
    masthead: the site's green on the light theme, brown on parchment, a deep green on dark, white
    on it (new variables in `web/static/common.css`: `--bg-masthead`, `--primary-ground`,
    `--text-on-masthead`, `--text-on-masthead-soft`). Their buttons and links take the white
    through Quasar's own primary colour, not a style on each.
  - The image sources' chips (NLI, Cambridge, Manchester, JTS, Katz, Oxford) are all in the main
    colour, the source shown filled. They were each in a colour of their own, white on most of them
    under 4.5:1 (NLI's green 2.8:1, JTS's orange 2.2:1).
  - The frame around the image keeps its dark ground in every theme, now named
    (`--image-frame` and its kin). Go, Pick from the shelf, Submit and the Reading Desk's switch are
    in the theme's main colour; errors, "Saved" and "Unsaved changes" in its own red, green and
    amber; the quiet lines (a page's label, "No text available") in its muted text.
  - Two names the page read that no theme defined (`--bg-surface`, `--border-subtle`) are gone: the
    lookup's results and the Reading Desk's lists now have the theme's card and border.
  - Unused rules removed from the page's style sheet: a masthead, a navigation bar, source badges,
    a transcription panel and a shortcuts hint that no element on the page carries.
- **The site's drawn icons on Browse** (`web/tool_icons.py`): Parallels Search on the card and in
  its phone menu, Add to Puzzle on the toolbar, in its menu and on the Reading Desk, and the shelf
  beside the lookup box, Pick from the shelf wherever it appears (`web/components/shelf_pick.py`),
  Joined Fragments (`web/components/joins_panel.py`), the computed connections
  (`web/components/discovery_panel.py`) and View Comments (`web/components/notes_display.py`).
  Every other icon on Browse and in its menus is the outlined face, as in the side menu; the star
  stays filled when the manuscript is in a list.
- **All pages** (Full Manuscript View) in the same look: its head as the single page's text head,
  not a grey band; each page under a thin rule with its number at the text's size (it was a heading
  three times as large). The Reading Desk's two-way switches (image or text, one image or all) take
  the theme's colours, the chosen side white on its ground in every theme. The last of Quasar's
  own green (`color=green`) on Browse and the Reading Desk is the theme's main colour.
- The "New! Reading mode" button keeps its amber words and icon on the card
  (`web/pages/browse_reading.py`): Quasar's primary colour had overridden them.

### Fixed

- **My Lists:** the "Personal Lists" heading was dark green on the dark theme's card (2.05:1); it
  is the theme's text colour now (`web/pages/lists.py`).

### Tests

- `tests/test_browse_colour_ratchet.py`: Browse's fixed colours may fall, never rise (hex 9,
  Tailwind 0, pinned); every theme variable the page reads exists; the masthead's white and its
  soft line are 4.5:1 on both ends of its gradient in each theme.
- The source-chip render test checks the chip's class and the source shown; the phone tests read
  the drawn icons by their tool's name.
