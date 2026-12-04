## [Unreleased] -- A "?" for the Responsa options and the Variants level (web + desktop, branch `claude/responsa-variants-help`)

- The Search tab's Responsa row has one "?" after its four switches: what each switch adds to
  every word (Variants, Judeo-Arabic, Flex Spacing, and Bidirectional on the desktop /
  Bidirectional Gap on the web), one line for each sign that acts on a single word (prefixes,
  suffixes, plene and defective spelling, `*`, alternatives, excluding a word, the start or end
  of a line), with a short example where the sign needs one, and the Tabular Search. "Learn
  more" opens Help at "Responsa-Style Search".
- The Variants level has a "?" too, with the level shown ticked: on the desktop at the end of the
  level buttons (or the slider) and the × box; on the web inside the × box (the level itself is
  chosen in the mode list) and beside "Variant Level" where Settings turns on the slider. It
  says what each level adds, what the slider and the × box do, and that each level keeps its own
  number. "Learn more" opens Help at "Search Modes".
- Each switch's tooltip, the level buttons' and the × box's are now their lines of the popup;
  the old ones stated pair counts and ranges. On the web, the help icon before "Syntax:" is
  gone, so the row has one "?", and the × box is wider, so "×2" still shows beside its "?".
- Help (both apps, both languages) gives the Responsa lines at the top of "Responsa-Style
  Search" and the Variant Level lines under the Search mode lines in "Search Modes"; the detailed
  text after them is unchanged.
- The text is two entries of `shared/option_help.py`; `tests/test_option_help.py` checks Help.html
  against them in both languages and the labels against both apps' controls.
