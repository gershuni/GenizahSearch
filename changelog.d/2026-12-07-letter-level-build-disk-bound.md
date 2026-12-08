## [Unreleased] -- Desktop: the letter-level build asks for about 7 GB free, not 11 (desktop, branch `claude/letter-level-disk-peak`)

- **Building the letter-level index here no longer refuses computers that have room for it.** The
  free-space check asked for about 11 GB from the 1.47 GB transcriptions. That counted the
  finished index and the whole sort scratch as if both sat on disk together, which is about twice
  the build's real peak. The build deletes each scratch file once its part of the index is
  written. The figure is now derived from the build's own phases
  (`shared/passage_builder.py::estimate_build_peak_bytes`): pass 1's files, plus the whole
  scratch, plus the largest partition counted at twice its share, or the finished index when
  that is larger. That comes to about 7.2 GB for a 1.47 GB file. A build of the full
  transcriptions peaked at 5.6 GB. Most of the gap is the letter bound (`bytes // 2`). On the
  full transcriptions and on scaled corpora of other real Hebrew and Aramaic text, the build's
  peak matched the arithmetic to the byte and stayed under the figure
  (`docs/specs/passage-index-build-measurements.md` section 8; `tests/test_passage_build_peak.py`).
- **Every figure shown follows from that bound, rounded up.** The build's confirmation, the
  "Not enough disk space" message, the startup question, and Settings' description and tooltip
  each quote `passage_lifecycle.build_need_gb`. That figure is never smaller than what the
  preflight refuses on (Hebrew included). The preflight is sized for the partitions the build
  actually cuts (`run_build_and_swap` passes them to `prepare_staging`;
  `scripts/build_passage_index.py --partitions`).
- **My Library's build uses the same bound at its 48 partitions.** Page text carries no header
  lines, so each page's row and id are counted explicitly
  (`desktop/passage_local.py::estimate_local_build_bytes`). The size it says it needs now rounds
  up (`disk_size_label(..., up=True)`).
- **A build that would fill the drive stops before its scratch is written.** The figure assumes
  no 5-letter sequence holds more than a sixteenth of the text (a 48th in My Library), which
  very repetitive text can break. Once the first pass is on disk the build knows its real
  partition sizes, checks the free space against them
  (`shared/passage_builder.py::pass2_peak_bytes`), and refuses then rather than running out of
  space.
