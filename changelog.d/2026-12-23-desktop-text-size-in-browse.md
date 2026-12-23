## [Unreleased] -- Desktop: A- / A+ beside the tabs size the program on Browse too (desktop, branch `claude/text-size-browse`)

### Changed

- **A- / A+ beside the tabs, Smaller text / Larger text in the side menu, and Ctrl+= / Ctrl+- /
  Ctrl+0 change the program's text size on every tab** (`genizah_app.py::_step_text_size`). On
  Browse by Shelfmark they sized the transcription, a rule from when they sized only the result
  lists: that tab had two pairs of buttons doing the same thing, and none for the program's text.
- **The transcription keeps its own A- / A+ beside Find**, one size with the Manuscript Viewer as
  before. In Browse their tooltips read Smaller transcription and Larger transcription and no
  longer name the keys. In the Manuscript Viewer, a window of its own, the keys still size the
  transcription.
- Help's Text size section and the startup tip on text size say so.
- Tests (`tests/test_text_size.py`): on the Browse tab the keys change the program's size and leave
  the transcription's; Browse's own buttons change the one it shares with the viewer.
