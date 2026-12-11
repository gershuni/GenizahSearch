## [Unreleased] -- The catalogue thread test runs the service as the apps open it (ci, branch `claude/intelligent-thompson-f20u68`)

`tests/test_catalog_text_service.py::test_the_near_spelling_cache_is_bounded_and_safe_across_threads`
ran eight threads against the module's `CatalogTextService(db_path=...)`, which keeps one
connection for every caller. On CPython 3.12 and 3.13 threads running the same SQL on one
connection get each other's rows ("bad parameter or other API misuse", `float(None)`, `IndexError`),
so the test failed every time there, and left wrong near spellings in the cache that
`test_near_spellings_respect_the_translations_switch` read next. It passes on 3.11, which CI runs,
and the apps were never affected: `get_catalog_text_service()` opens a connection per thread
(`ThreadLocalConnection`), clean on 3.11, 3.12 and 3.13 alike. The test now opens its own service
that way, and also fails on a query error `search` caught and logged. The constructor's docstring
says the single-connection mode is for one thread at a time.
