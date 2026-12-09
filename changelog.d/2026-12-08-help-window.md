## [Unreleased] -- Desktop: Help opens beside the program, with its contents, Find and Back (desktop, branch `claude/help-window`)

- **Desktop: Help stays open beside the program.** F1, the Help menu and every "?" opened Help as
  a window that blocked the program until it was closed. Help now opens beside it: the program
  goes on working, and asking for Help again brings the same window to the front at the place
  asked for. Asked for from inside the Settings window (or another window that blocks the
  program), Help still opens over that window, as before.
- **The table of contents beside the text:** every section, with its headings under it; a click
  brings it to the top. The Contents button hides or shows it, and Home goes to the start of Help.
- **Find in Help:** a box above the text, or Ctrl+F; Enter goes to the next place, Shift+Enter to
  the previous one, F3 / Shift+F3 too; "Not found" when the text is not there. The place found is
  marked in amber, which shows in dark mode too (it was nearly invisible there), and brought to
  the top of the text (it was left at the bottom). Esc empties the box, a second Esc closes Help.
- **Back and Forward** return along the links followed in Help (the contents, the "Learn more"
  links of the "?" popups); Help had no way back.
- **A− / A+** (or Ctrl+− / Ctrl++) make the text smaller or larger; only Ctrl+wheel did. The size
  and whether the contents are shown are kept for the next time.
- **Closing Help gives the keyboard back** to the window it was opened from: after Help opened
  from a dialog such as the Joins Lab, Esc closes that dialog again (the keyboard went to the
  main window).
- Help's keyboard paragraph says so, in English and Hebrew. Hebrew for the new buttons included.
- The Help window moved from `desktop/settings_dialogs.py` to its own module,
  `desktop/help_window.py`: `HelpDialog` loads Help.html through QTextBrowser's own history
  (`setSource`, the file's own address, the text from memory with one language kept),
  `help_contents` reads the sections from the loaded text, and `show_help` keeps the one window.
  Tests: `tests/test_help_window_qt.py` (in the `gui` job).
