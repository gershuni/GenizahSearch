## [Unreleased] -- What's New since a version: the stops and the rules both apps share (web + desktop, branch `claude/dazzling-johnson-6u85rk`)

### Added

- **The visible changes since 9.0.0 as stops** (`shared/whats_new_stops.py`): one control or page each, with a
  title and a sentence that says where it is, in English and Hebrew. 27 on the website (13 of them in the coming release,
  five of which wait for their data or listing) and 24 in the desktop app (twelve in the coming release). A stop
  describes the app as it is now: a changed control's stop is reworded, a removed one's deleted.
- **A release's main item** (`MainItem`) has a card of its own over the others, in both apps: what was gained in
  figures, one line before and after, and how it was measured. This release's is the improved transcriptions.
- **The rules** (`shared/whats_new_tour.py`), with no import of either app: the stops since a version, by area; a
  tour of at most eight, the newest release first; and when the sign that there is news shows. It shows on
  three different days at most, ends as soon as the news is opened or closed, and starts again no sooner than 30
  days later, except for an X.0.0 release. A new reader, a fresh installation and a release with nothing to see
  get none. Data that arrives after its release is news from the next time the sign may show.
- **Earlier and Later** move What's New's version a step, in both apps: to the nearest version since which there is
  more, or less, to see, so every press changes what is shown (`steps`).
- **`GENIZAH_WHATS_NEW_PREVIEW=X.Y.Z`** shows the coming release's stops before the bump
  (`docs/guides/ENV_VARS.md`).

### Changed

- **`scripts/bump_version.py` writes the version into the coming release's stops**; with `--web-only`, into
  the website's alone. Run again at the same version, it does the desktop's half, for a desktop release that
  follows the website's with the same number: its stops, and the installer the README names.
- **Tests:** `tests/test_whats_new_tour.py` (new), `tests/test_bump_version.py`.
