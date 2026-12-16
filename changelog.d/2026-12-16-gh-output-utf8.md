## [Unreleased] -- The data-release scripts read gh's output as UTF-8 (ci, branch `fix/data-release-gh-utf8`)

- **`scripts/data_release_client.py::GhClient._gh`** decoded `gh`'s output with the locale's code
  page. On a Hebrew Windows (cp1255), `publish_data_release.py --offline` and
  `verify_data_release.py --offline` crashed reading the offline release's Hebrew notes, before
  changing anything; under cp1252 the notes would have come back garbled and been rewritten on
  every publish. It now passes `encoding='utf-8'`, as does `scripts/build_arabic_sidecar.py::_gh`.
- Tests: `tests/test_gh_output_is_utf8.py` reads the notes back through the real client in a child
  Python that decodes as a cp1255 machine does (on any OS), and fails any script that decodes
  `gh`'s output as text without `encoding='utf-8'`.
