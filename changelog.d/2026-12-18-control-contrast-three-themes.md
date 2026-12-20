## [Unreleased] -- Buttons are readable in all three themes (web, branch `claude/lucid-ride-gvsmuj`)

### Fixed

- **Parchment and dark: a filled button was white on a pale blue (3.06:1), and on parchment a
  flat button or an icon was that blue on cream (2.8:1).** Quasar writes its default colours
  into the body's inline style; the dark theme's rule for them had no `!important` and never
  applied, and parchment had no rule. Both themes now set all seven colours
  (`web/static/common.css`):
  - **Parchment:** one dark shade per colour, a ground under white text and a text colour on the
    theme's surfaces. The primary colour is the theme's own brown (`--primary-700`): 7.1:1.
  - **Dark:** no shade can be both, so text takes a light shade (the primary is the theme's
    emerald-400, which its tabs and checkboxes already used) and a ground takes the light theme's
    shade under white (emerald-700, 5.5:1), given to the element as its own value of the variable.
- **Every theme: Quasar's palette names** (`color=green` on the Browse page's buttons, `red`,
  `blue`, `orange` and others) are written into Quasar's classes. NiceGUI loads those in a
  cascade layer whose `!important` beats any unlayered rule, so they are changed from
  `@layer overrides`: a 700 shade as a ground, a dark shade as text on the light theme and on
  parchment, a light one on dark. The Go button on /browse was 2.78:1 and is 5.0:1.
- **The light theme's rules for those names had stopped applying.** They were written outside
  any layer, before NiceGUI had one: a flat `color=blue` button was Quasar's `#2196f3` on white
  (3.12:1), not the `#1d4ed8` its rule named. They are in the layer now, with the grounds the
  theme never had. Its success colour was never set (a success notice was white on `#21ba45`,
  2.57:1) and is green-700.
- **A warning notice** was dark text on amber-700 (3.42:1) and is white on it (4.92:1), in every
  theme.
- **Parts drawn on the colour:** a ticked checkbox's mark and a slider's label are dark in the
  dark theme (the mark was white on a light green, 1.9:1); a filled badge and the upload box's
  header take the dark ground there.
- **A control on a ground that is dark in every theme** (the sliders under a manuscript's image,
  the buttons of the puzzle's dialogs) takes the dark theme's light shades in every theme. The
  sliders under an image on /browse were 3.17:1 in the light theme and are 9.05:1.

Measured in a local run with every colour the pages use drawn as a filled button, a flat button,
a badge and a notice (85 pairs a theme). Under 4.5:1 before: light 41, parchment 64, dark 50.
After: none, the lowest 4.58:1, 4.57:1 and 4.80:1.

### Tests

- `tests/test_theme_control_contrast.py` computes every pair from the stylesheet for the three
  themes, requires each palette name a page gives a control to pass as a ground and as text,
  fails on a rule for a Quasar colour class written outside the layer, and pins the layer order
  NiceGUI declares (the palette rules stop applying, with no error, if `overrides` no longer
  comes before `quasar_importants`). Tried: eighteen changes to the stylesheet, each failed at
  least one test.
