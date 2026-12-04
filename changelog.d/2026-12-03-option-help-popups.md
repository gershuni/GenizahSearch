## [Unreleased] -- A "?" beside each search option of Composition Search and Parallels (web + desktop, branch `claude/option-help-popups`)

- The long tooltips of the letter-level options (Match width, Passage length, Search depth) and the
  chunk options (Search Mode, Chunk size, Max frequency, Min. chunk matches, Paragraph search, Lab
  Mode) are gone. Each option has a "?" that opens a short popup: what the option decides, one
  line per choice with the current one ticked, and "Learn more", which opens Help at that option.
  On the web it is a menu that stays open on a phone and closes on Escape; on the desktop the
  name, the dropdown and the "?" wrap together.
- Each control keeps a one-line tooltip, the popup's first line (on the desktop also its
  accessible description); each desktop dropdown item's tooltip is its own line.
- One text for both apps and both Help pages: `shared/option_help.py`, rendered by
  `desktop/option_help.py` and `web/components/option_help.py`; the web Help renders the same
  entries, and `tests/test_option_help.py` checks `Help.html` against them word for word in both
  languages.
- The texts state no figures and do not describe the engine. Removed from the screen and both
  Help pages: the measured cost of "Also short" (roughly double the results for a third fewer
  correct ones), the web Help's timings (about 1, 6 and 20 seconds a search), the normal depth's
  3,000-candidate reach for short passages, and the chunk-size recommendation (5 to 7 on the
  desktop, 4 to 7 on the web). These remain in the spec and in this changelog.
- Lab Mode is described the same way on both apps: an experimental engine for badly garbled
  transcriptions, matching each word by its rarest letters. The freeze warning is gone. Deep Scan
  helps with texts made of common phrases or quotations; Help used to say rare phrases.
- The web's labels under the chunk sliders now say what the desktop says: "Max frequency" no
  longer reads "Skip phrases matching...", and Min. chunk matches counts results, not manuscripts.
- The search method has a "?" too, naming what each method does with the selected one ticked.
  It replaces the line under the method selector and the "New!" on letter-level search (both
  apps), and the desktop's one-time orange "New" mark on the method. Help's "Two Search Methods"
  (desktop) and "Choosing a Search Method" (web) say the same; the web Help no longer gives the two
  methods' timings.
- On the desktop the "?" is a small, faint circled mark close against its own control; it darkens
  under the mouse or keyboard focus. On the web the letter-level dropdowns are wide enough for
  their longest choice.
- Hebrew: "Chunk size" is "גודל מקטע" (was "גודל קטע").
