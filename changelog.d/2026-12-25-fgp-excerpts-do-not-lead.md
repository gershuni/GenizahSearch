## [Unreleased] -- Excerpts of a manuscript do not open as its transcription (web + desktop, branch `claude/desktop-browse-next`)

### Fixed

- **FGP excerpts** (`shared/fgp_service.py::choose_default_source`): what the cataloguers of the Firkovich
  manuscripts copied out of one ("העתקות", "אתחלתא") opened as its text wherever it had a third of the
  letters or more, or belonged to a bigger manuscript that the shelfmark is a part of. It now opens by
  itself only when it is about as long as the manuscript (0.8 to 1.5 of the automatic transcription). Of
  214 manuscripts that opened on one, 171 now open on the automatic transcription; the excerpts stay in
  the list of versions.

### Changed

- The letters of a long manuscript are counted faster, and its images are read once for all its pages.
