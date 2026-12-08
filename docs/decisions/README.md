# Decisions

One page per binding decision the project has already made, so that a reader or an agent does not
re-open it and knows what it supersedes. Each page names its **source** -- the release, phase,
review or instruction-file fact where the decision was taken -- and **what enforces it**. A
decision with no enforcer is a convention; the pages say which is which.

| # | Decision | Enforced by |
|---|---|---|
| [0001](0001-permanent-genizah-core-facade.md) | `genizah_core.py` is a permanent facade over `shared/` | [tests/test_genizah_core_facade.py](../../tests/test_genizah_core_facade.py) |
| [0002](0002-sidecars-instead-of-a-backend-process.md) | Read-only data comes from local SQLite sidecars; Supabase holds community data; no standalone backend process | `scripts/check_docs.py` outdated-term scan |
| [0003](0003-bounded-test-runner.md) | Broad test selections run through the bounded runner, never one `pytest tests/` process | [tests/test_run_local_tests_gate.py](../../tests/test_run_local_tests_gate.py) |
| [0004](0004-flag-and-readiness.md) | An asset-backed feature flag is necessary but never sufficient: its surface is ANDed with a fail-closed readiness check (plain toggles are read directly) | the `*_available()` predicates and their tests |
| [0005](0005-document-classes.md) | Document classes decide which file is authoritative for what; planning records live in the private repository | `scripts/check_docs.py` scan scope |
| [0006](0006-scripts-namespace-and-skill-collision.md) | `scripts/` is a flat namespace package; the skill's `scripts/` package collides and is pinned in `tests/conftest.py`; the skill directory never moves | [tests/conftest.py](../../tests/conftest.py) |
| [0007](0007-tests-stay-flat.md) | `tests/` stays flat apart from its existing lane subdirectories | convention (many tests compute the repo root from their own depth) |
| [0008](0008-root-assets-stay.md) | Data assets that `shared/config.py` or the PyInstaller spec resolve at the repository root stay there | [shared/config.py](../../shared/config.py), [GenizahSearchPro.spec](../../GenizahSearchPro.spec) |
| 0009 | (moved to the private repository) | -- |
| [0010](0010-no-cdn-cache-for-the-api.md) | The data API is not cached by Cloudflare; only the six library image proxies are | convention |
| [0011](0011-new-features-in-their-own-module.md) | A new feature goes in its own module with its own state; `GenizahGUI` and the big page factories only wire it in | [tests/test_size_ratchet.py](../../tests/test_size_ratchet.py) |
| [0012](0012-signed-data-manifest.md) | The desktop accepts research data only from an update list signed by a pinned key, never below its floor or an installed version | [tests/test_data_signing.py](../../tests/test_data_signing.py), [tests/test_data_generations.py](../../tests/test_data_generations.py) |
| [0013](0013-thin-installer.md) | The desktop installer carries the program and its core files; research data comes only through the signed list, online or in an offline data pack (Setup copies packs found beside it; the first start installs them); a build is refused until its users could get it; old bundled copies stay until uninstall | [tests/test_thin_bundle.py](../../tests/test_thin_bundle.py), [tests/test_data_scripts_run.py](../../tests/test_data_scripts_run.py), [tests/test_offline_pack.py](../../tests/test_offline_pack.py), [tests/test_build_offline_pack.py](../../tests/test_build_offline_pack.py) |
| [0014](0014-data-location.md) | The desktop keeps its data in one folder the user can move to another local drive: a pointer and a marker, a start gate that opens nothing until the data is the right copy, a move that copies, checks, switches and then deletes, and an uninstaller that touches another drive only after it identifies the copy | [tests/test_data_location.py](../../tests/test_data_location.py), [tests/test_data_location_gate.py](../../tests/test_data_location_gate.py), [tests/test_data_move.py](../../tests/test_data_move.py), [tests/test_thin_bundle.py](../../tests/test_thin_bundle.py) |

**Format** of a page: Status, Date, Source, Decision, Why, Consequences, Supersedes, Enforced by

**Adding one:** copy the format, give it the next number, add a row here and a line in
[docs/DOCUMENTATION_INDEX.md](../DOCUMENTATION_INDEX.md). A decision that reverses one of these
gets its own page and marks the old one *Superseded by NNNN* -- pages are never edited into their
opposite.

The architecture these decisions shape is described in
[docs/architecture/OVERVIEW.md](../architecture/OVERVIEW.md).
