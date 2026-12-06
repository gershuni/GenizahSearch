## [Unreleased] -- Settings, the Data Manager and the update window fit the screen on Windows (desktop, branch `claude/desktop-windows-layout`)

Checked on Windows at 100 %, 150 % and 200 % scaling and on a 1920x1080 screen at 150 %, in
Hebrew and English.

- **Settings.** The General tab scrolls, and the dialog sizes itself to the screen each time
  it opens (it keeps a size you chose). Before, the tab needed about 740 px: the dialog grew
  past its fixed 650 x 500, and on a 1920x1080 screen at 150 % OK and Cancel were under the
  taskbar. While an index build showed its bar, the rows were squeezed.
- **Data Manager.** Each column is as wide as its contents, and the window widens to show them
  (up to the screen). Before, every column but the first was 100 px, so the action buttons
  ("Install … data", "Build from Transcriptions.txt", Remove), the sizes and the statuses were
  cut off.
- **A build with no signing key** says so at once: "This version of the app cannot download
  data updates: it has no key to verify the update list." It no longer asks GitHub first, whose
  answer read as "the update list is unavailable right now; try later".
- **Cancel when the network has gone silent.** A download whose connection stopped sending
  (the network off, a stalled server) ignored Cancel until the read timed out, 60 s later, and
  then reported the file as failed. The run now ends 2 s after Cancel and says it was
  cancelled; the download's thread ends on its own and removes its partial file, and a new
  update of the same file waits for that.
- **Update window.** Each file's line wraps, so the end of a failure's reason (which version
  stays in use) is in view, in Hebrew too; the progress bar is hidden at the summary instead of
  showing 0 % after a run that updated some files.
