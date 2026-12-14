## [Unreleased] -- Cambridge's image of a Mosseri fragment is credited to Cambridge on Browse (web, branch `claude/brave-cannon-e98pfq`)

A fix. Browse showed Cambridge Digital Library's own image of a Mosseri Collection fragment over
the credit "Mosseri Collection · image: National Library of Israel". That fixed credit
(`web/services.py::ATTRIBUTION_BY_LIBRARY`) is for NLI's image. It overrode the credit by server
(`shared/metadata_manager.py::own_server_image_credit`), which names Cambridge University Library,
as the desktop viewer and Quick View already did.

- `web/components/image_resolution.py::image_credits`: a library's own image keeps its own credit,
  and the fixed per-library credits apply only to NLI's image. NLI's image of a Mosseri fragment is
  still credited "Mosseri Collection · image: National Library of Israel".
- `own_server_image_credit`: when a record's provider is not written, a Mosseri record's library
  images are counted as Cambridge's, as a CUL record's were (`shared/cudl_identity.py::CAMBRIDGE_LIBRARY_CODES`).
- Tests: `tests/test_image_credit_by_server.py::test_a_mosseri_leafs_cambridge_image_is_cambridges`.
