## [Unreleased] -- Desktop: the five bars over the tabs are one notification bar (desktop, branch `claude/d4-info-bar`)

The bars that can show over the tabs (a new version, What's New, the usage-statistics question,
the tip and the search index's line) had five colour schemes and three heights (40, 40, 40, 32 and
36 pixels), bold text in three of them, links in three styles, and stayed light in a dark window
beside the dark buttons. Shown together they looked like five programs.

They are now one widget, `desktop/widgets/info_bar.py::InfoBar`, with one look per kind named in
`desktop/theme.py`:

- **Info** (blue): a new version, the usage-statistics question, the tip, a build's progress.
- **Action needed** (amber): no search index ("Set up the research data...").
- **Success** (green): What's New after an update.

Every bar has one height (36 pixels with the standard text; the tip and the usage-statistics
question grow a line at a time when their text wraps), the kind's round mark before the message (i, !, a tick; drawn, so it looks the
same in every font), the message in the window's own font, its main button with the main-button
role, underlined links in the bar's text colour, and the close button at the end. In a dark window
each kind has a dark look, and a switch between light and dark while the program is open redraws
the bars. The index bar's button "Set up the research data..." is the main-button role in place of
a look of its own.

What each bar says and does is unchanged. Two small differences: a one-line bar's message may now
be cut short rather than hold the main window wide (What's New already worked so; the update bar
and the index line did not), and the tip's light bulb is the info mark. The usage-statistics
question is never cut short: it is answered with Enable, so it wraps onto a second line in a
narrow window, as the tip does. Tests (`tests/test_info_bar_qt.py`): the question is shown whole at
the window's least width, left to right and right to left, and each button of the question and of
What's New sends its own signal and no other.
19 style strings fewer (494 -> 475, `tests/test_desktop_stylesheet_ratchet.py`).
