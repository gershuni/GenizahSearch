## [Unreleased] -- The website's last web/ service shims removed; two backlog items (web, branch `claude/pensive-einstein-al2wus`)

- `web/document_service.py`, `web/fjms_service.py` and `web/corrections_service.py` are gone: they
  only re-exported `shared.document_service`, `shared.fjms_service` and
  `shared.corrections_service`, which the six website modules that used them (the search page and
  its results, Browse and its enrichment, the joins panel, the version selector) now import
  directly. The tests patch the `shared.*` names. `tests/test_no_web_service_shims.py` fails a file
  back at one of those paths (or at `web/nli_crossref_service.py`), an import of one of the old
  names, or a patch target that names one.
- `shared/discovery_visibility.py` says why it stays with no importer in this repository: the
  discovery build, kept in the private repository, uses it.
- Backlog: GS-333, whether "Hide canonical works by the catalogue" comes back to Parallels Search
  or its code goes (`shared/canonical_works.py` says so too); GS-334, the 1,474 of 5,339
  translation keys never passed to `tr()` as a literal (826 of them appear as no string at all).
