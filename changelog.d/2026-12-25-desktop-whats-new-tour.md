## [Unreleased] -- What's New since your version, with a tour (desktop, branch `claude/whats-new-desktop`)

### Added

- **After an update, one quiet line** says how many new things there are since the version the user had.
  "Take the tour" goes round them in the same row over the tabs: what is new and where it was before,
  Previous and Next, and a ring round the control itself. Nothing covers the window, the tour opens and
  changes nothing, and it ends on the tab it began on. Esc ends it while the keyboard is in the strip;
  elsewhere Esc still stops a running search. The line shows on three days at most and goes once the news
  is opened or closed (`desktop/whats_new_tour.py`, `desktop/whats_new.py`).
- **The tour opens what a control waits for**: a manuscript chosen for it, or a search, once the program has
  loaded (`desktop/tour_examples.py`). The user's own manuscript stays when it has the control, and comes back at the
  end when it did not. An edit, a Reading Desk and a file of My Library are not left, nor words typed in the search
  box replaced. Neither example goes into Recently Viewed, the search history or the usage counts.
- **A stop for the words' places on the image**, for whoever has their file (`desktop/whats_new.py::is_ready`).
- **What's new, in the menu, is a window** that counts from the user's version, which Earlier and Later move: the
  things to see, each with "Show me", then every change in words, then the earlier versions
  (`desktop/whats_new_window.py`).
- **The ring** (`desktop/show_me.py`), for the tour and the startup tips alike: two lines, which show on a
  light and a dark window; only the part of a control that is in sight; the More button for a control that
  did not fit its row; the side menu's entry when the menu is at the side. For a control that waits for a
  search's results or a manuscript, with no example to open, the search box or Browse's Go to box is ringed until there are some,
  and the ring then moves to the control by itself. None for a control that is off or out of sight; the
  strip says so.

### Changed

- **One notice at a time over the tabs** (`desktop/notice_order.py`): a version to install, What's New, the
  usage-statistics question, the tip. The question is not counted as asked while another line is up. A line
  that takes another's place ignores the mouse for a double-click's time, so a second click does not close
  it unseen.
- **The version a user comes from is settled before anything at startup asks** (one new setting,
  `whats_new_state`; the old `whats_new_seen` is read once and no longer written). A user whose index is
  missing keeps their news. While the settings file cannot be read (another program holds it), nothing is
  decided or saved, so one failed read does not make a returning user a new one.
- **A startup tip about search results or a manuscript** says to run a search, or to open a manuscript, when
  there is none, and rings the way there.
- **The notice of a newer version** takes the theme's colours (`desktop/version_history.py`). Its history of
  every version is the new window's.

### Fixed

- **Muted text follows a switch between light and dark** while the window is open (Browse, the Search
  results' note): it kept the colours it was made with.

### Removed

- The per-release What's New bar text and dialog (`WhatsNewDialog`, `WHATS_NEW_CONTENT_VERSION`), and
  their translations.

### Tests

- New: `tests/test_desktop_whats_new.py`, `test_show_me_qt.py`, `test_notice_order_qt.py`,
  `test_whats_new_tour_qt.py`, `test_whats_new_window_qt.py`, and `test_whats_new_stops_qt.py`, which
  finds every stop's control in the real window, in both languages and with the menu in tabs and at the side.
