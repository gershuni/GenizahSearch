# 0012 -- The desktop accepts research data only from a signed update list

- **Status:** binding
- **Date:** 2026-12-06
- **Source:** the desktop data manager work (a thin installer that downloads its databases and its
  search index), and the review of its plan.

## Decision

The desktop downloads a database or an index only when the update list naming it is signed by a
key whose public half is pinned in the app (`shared/data_signing_keys.py`). The list lives on the
`data-latest` GitHub release as one immutable asset per generation,
`data-manifest-<seq>.signed.json`: the exact bytes of the list and the Ed25519 signatures over them
(`shared/data_signing.py`). The client reads the highest fully uploaded generation, verifies it
before parsing it, refuses a sequence below its floor (the saved one, or the build's
`MIN_MANIFEST_SEQUENCE` when none is saved), and never installs an older version than the one
installed (`shared/data_manifest.py`, `shared/data_state.py`). A list that does not verify offers
nothing; what is installed stays in use. There is no fall-back to the unsigned
`sidecar-versions.json`, which is still published for older builds only.

The private keys never enter a repository: the publisher makes them with
`scripts/data_signing_keygen.py` (refused inside any git work tree) and signs with
`scripts/sign_data_manifest.py` on their own machine. Publishing (`scripts/publish_data_release.py`)
uploads the assets first and the signed list after them, and prunes last, so a reader sees the
old generation, the new one, or "unavailable".

## Why

A checksum published beside a file shows a damaged download, not a replaced one: whoever can
replace the release's files can replace their checksums too. A signature made with a key that
never reaches the release cannot be replaced with them. One file per generation keeps the list
and its signature consistent through every upload and interruption; versioned names keep a new
upload from replacing what an older list points at.

## Consequences

- A build with no key pinned refuses every list ("no signing key pinned in this build").
- Two keys are pinned (a primary and an offline backup). Rotation goes through an app release that
  pins both; a revocation reaches only builds that receive an app update.
- `MIN_MANIFEST_SEQUENCE` is raised at every app release to the newest published sequence.
- Anyone who can write to the local data folder is outside this protection: it guards the
  download path, not the local disk.

## Supersedes

The unsigned `sidecar-versions.json` as the desktop's source of updates (still written for older
builds).

## Enforced by

`tests/test_data_signing.py`, `tests/test_data_state.py`, `tests/test_data_generations.py`,
`tests/test_data_update.py`.
