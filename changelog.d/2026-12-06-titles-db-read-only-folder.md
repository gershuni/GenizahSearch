## [Unreleased] -- Translated titles in the installed desktop app (web + desktop, branch `fix/titles-db-immutable`)

The installed desktop app showed every manuscript title as catalogued, never translated. Its
`libraries_translations.db` is stored in WAL mode, and SQLite can open a WAL database read-only
only where it can create a file beside it, which a user cannot do under Program Files. A copy
in a writable folder, as when running from source, opened.

`shared/translation_service.py` now opens `libraries_translations.db`, `pgp.db` and
`fjms_enrichment.db` with `mode=ro&immutable=1`, so they open in a read-only folder and leave
no `-shm` or `-wal` file beside them. Nothing writes to them while they are open: a desktop
data update closes the service before it replaces them. The test makes a folder read-only and
opens all three there (`tests/test_translation_service_read_only_folder.py`).
