## [Unreleased] -- Browse: Save says so again with Lab Mode on (desktop, branch `claude/review-fixes`)

- With Lab Mode on, saving a manuscript from Browse wrote its pages but then stopped with an error, without the Lab Mode
  settings at the end of the file and without saying that it was saved. Two of the settings it asked for no longer exist
  (`genizah_app.py::_get_lab_config_block`).
