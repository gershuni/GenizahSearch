## [Unreleased] -- Joins Lab and the Joined Fragments dialogs in the site's look, in all three themes (web, branch `claude/joins-lab-light`)

### Changed

- **Joins Lab and the Joined Fragments dialogs take their colours from the theme** (design review
  2026-12, web item 2), as Browse does. `web/pages/joins_lab.py`, `web/components/joins_builder.py`,
  `joins_panel.py` and `known_joins_group.py` had 28 hex colours, 57 Tailwind colour shades and 22
  of Quasar's colours by name (`color=green`, `text-white`), the same in the light, parchment and
  dark themes; now none. No control moved and none does anything new.
  - The heads of Joined Fragments and Join Fragment are the theme's masthead (green on light, brown
    on parchment, deep green on dark, white on it); they were green in every theme.
  - Joined Fragments, when the fragment has joins: the theme's main colour on its active ground,
    with the theme's ring (it was green on pale green). The fragment on screen and the fragment
    chosen to join: the active ground and the focus border.
  - Their buttons, badges and links are in the main colour (they were Quasar's green, blue, purple
    and orange); Delete and the join form's error in its negative colour; the quiet lines (a title,
    the relationship, who recorded it, "No joins yet") in its muted text. On the dark theme those
    lines were dark grey on the dark card.
  - "Visual Similarity (n)" above the candidates is the theme's warning colour (it was amber, 2.1:1
    on white).
  - The fixed colours that were only fallbacks inside `var(...)` are gone.
- **The site's drawn icons** (`web/tool_icons.py`): Joins Lab's empty page and the dialog's head and
  its two links to the Lab (Joins), and Add to Puzzle in the Lab's selection bar (Puzzle). The Lab's
  and the dialogs' other icons are the outlined face, as on Browse.

### Fixed

- **Who recorded a join shows again.** The badges in Joins Lab's Known Joins were meant to be blue
  for PGP, purple for FJMS and grey for the community, as on the desktop, but Quasar's primary
  colour covered them all; they show now, and the Joined Fragments dialog uses the same badges
  (white on each at 4.5:1 or more, the same in every theme: `--source-*` in `common.css`).
- **Joins Lab's Reset is in the negative colour**, as meant: it read `--negative`, which no theme
  defines, under Quasar's primary colour.

### Tests

- `tests/test_joins_colour_ratchet.py`: no fixed colour in the four files (hex, Tailwind shades,
  Quasar's colours by name, white or black as a class) nor in their rules in `common.css`; every
  theme variable they read exists; white is 4.5:1 on each source badge in each theme.
- The test that a joins count landing after a page turn leaves the dead button alone looks for the
  tooltip the count would add (the neutral colour it checked for is gone).
