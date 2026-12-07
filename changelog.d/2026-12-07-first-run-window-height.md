## [Unreleased] -- The first-run window without empty space above its buttons (desktop, branch `claude/backlog-offline-installer-1796638300`)

From the owner's clean-machine test of the installer without research data.

- **No empty space between the ways and the buttons.** When the update list arrived, the window
  grew to what its layout asked for, which measured the wrapped lines at a narrow width: about
  twice the height they need. It never shrank, so the space above the buttons stayed empty, and
  more so with the databases' list hidden. The window's height is now its content's at its width,
  fitted after each change and when it is shown; opening the list makes it taller and hiding the
  list makes it shorter again (`desktop/first_run_data.py`: `_fit_later`, `_fit_height`).
- **No squeezed buttons with larger fonts.** The window's least width is what its widest row
  needs, never under 640: when the list cannot be read and `Transcriptions.txt` is on the
  computer, the footer holds a link and three buttons, which a fixed 640 squeezed.
- **Backlog:** GS-327 keeps the one-file offline installer (Setup with the databases and the
  transcriptions, the index built on the computer) for later.
