## [Unreleased] -- The synthetic sys_id parallels tests run again (ci, branch `fix/synthetic-round-trip-parallels`)

The two `/api/parallels` tests in `tests/test_synthetic_round_trip.py` always skipped: they imported
`web.api.target_app`, a name that exists only inside `init_search_api`, and the second read a
`main_results` key the API does not return. They now build the endpoint as the website does
(`web.search_api.init_search_api`). One stubs the searcher and checks that a synthetic sys_id in a
result row comes back verbatim with `is_synthetic` true. The other runs a real parallels search on
the local index and checks that no result is a synthetic row (the local-data lane,
`tests/needs_local_data.py`).
