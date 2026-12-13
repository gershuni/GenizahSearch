## [Unreleased] -- Quick View stays open during a search and moves between results at once; F for full screen (web, branch `claude/competent-ishizaka-4c600f`)

### Fixed
- **Quick View closed by itself while a search was still running.** It is opened from a result
  card, and a running search redraws its result list several times (rows coming in, then their
  enrichment), deleting the cards; NiceGUI deletes a dialog with the place it was made in. The
  dialog is now made in a holder of its own in the page's layout, and both are deleted once it has
  closed (`web/pages/search_results.py::open_advanced_dialog`). While it is open, Next and Previous
  follow the redrawn list from the hit on screen, and Next is enabled once more results come in
  after the only one shown. The version chooser no longer applies its default, nor the dictionary
  panel its error, into a page redrawn or a Quick View closed meanwhile
  (`web/components/version_selector.py`, `web/components/blau_panel.py`).
- **Next / Previous result left the previous result on screen for 1-5 s.** Quick View waited
  for the manuscript's library images (Cambridge, JTS...: 1.2-3.4 s the first time, measured
  2026-12-13 on 12 manuscripts; about 15 ms once in memory) before drawing anything but the
  header. The previous result, its info bar with it, now gives way to a loading sign with the
  coming result's shelfmark within 0.15 s (Esc in full screen meanwhile still leaves it), and the reader
  staying on a result for 0.4 s reads the next one's library images ahead, in the way they move,
  so moving there does not wait for them (at most four such reads at once in the process; none for
  a result opened on its own or a manuscript already in memory). An answer is used only for the
  load it was asked for: a late answer from an earlier result or page (A, B, A again; Next page,
  then Previous page) no longer replaces what the reader moved to, and nothing draws into a Quick
  View closed while it loaded.

### Added
- **F for full screen in Quick View**, as on /browse: by its key on a Hebrew keyboard too, with the
  focus anywhere but a text field. The header button's tooltip names it.
