## [Unreleased] -- Exit Edit in both windows; Visual Similarity is the program's toggle (desktop, branch `claude/desk-toggles-exit-edit`)

### Changed

- **Editing a transcription, the Manuscript Viewer's button reads "Exit Edit" in red**, with the
  drawn close icon, as Browse's does (it read "Editing..." in orange). Pressing it gives back the
  text as it was, as Browse's does; before, it left the unsaved edit on screen, and a separate
  Cancel gave the text back. **Exit Edit is the one way out in both windows:** the Viewer's Cancel
  and the Cancel in Browse's edit bar (beside Save and Submit, doing what Exit Edit does) are gone.
  Leaving edit mode asks for no account: signed out while editing, Exit Edit still leaves it and
  gives the text back (entering still asks you to sign in).
  - Exit Edit does what Cancel did: it gives back the text that was on screen when Edit was
    pressed. **It stays usable while editing wherever Edit is not offered**: on a My Library
    result or page (Edit off) and on a synthetic record (Edit hidden), Exit Edit stays enabled and
    shown until edit mode ends, and then the page's own offer is back.
- **Browse's edit bar is one row high.** In edit mode it took half the free height (the scroll
  area inside it is Expanding) and pushed the text down; it is now as tall as its buttons and the
  text keeps the height.
- **Visual Similarity in the Joins Lab is the program's toggle** (the toggle role,
  `desktop/theme.py`): on, a pale green ground and a green border, as the Translations buttons.
  It had a grey, bold "on" look of its own.
- Tests (`tests/test_desktop_theme_roles_qt.py`): the Viewer's Exit Edit (label, drawn icon,
  tooltip, red) gives the text back and is a plain Edit button again after it, and after a
  correction sent through `_rd_save_correction`; Exit Edit works signed out, in both windows;
  Exit Edit stays enabled and shown on a My Library result or page and a synthetic record while
  editing (the Viewer's through `load_result_by_index`), and Edit is off or hidden there again
  once out; Browse's edit bar has Save and Submit and no Cancel, and is one row high with the text
  taking the free height. `setStyleSheet(` calls 474 -> 471 (ratchet pin lowered).
- Open issues found in review, all from before this change (Cancel had them):
  `docs/open_issues.d/2026-12-22-desktop-exit-edit-gives-back.md`,
  `docs/open_issues.d/2026-12-22-browse-page-turn-skips-page-corrections.md`,
  `docs/open_issues.d/2026-12-22-desktop-corrections-page-and-draft.md`.
