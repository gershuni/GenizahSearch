## [Unreleased] -- The synthetic sys_id export-image test runs again (ci, branch `fix/synthetic-export-image-test`)

`tests/test_smoke_round2_export_gaps.py::test_build_image_url_synthetic_sys_id_returns_empty`
always skipped: its sample id, `SYNTH_999999999`, is not a synthetic sys_id, and the test skipped
rather than fail when the check said so. It now builds the id with
`shared.synthetic_sys_id.encode_inventory_sys_id`, checks that the export leaves its Image URL cell
empty, and checks that a real Alma id of the same length still gets a link.
