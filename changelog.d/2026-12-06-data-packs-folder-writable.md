## [Unreleased] -- Desktop: the offline pack files Setup copies are deleted once installed (desktop, branch `claude/data-packs-writable`)

- **The copied pack files no longer stay in Program Files until uninstall.** Setup makes the one
  folder it copies offline data pack files into, `{app}\data-packs`, writable for users
  (`[Dirs]`, `Permissions: users-modify` in `CompileScriptGenizah.iss`), so the app, run as a
  standard user, deletes them once everything they hold is installed: about 10 GB freed on an
  offline computer. A file anyone puts there is harmless: the app installs only what the signed
  update list names and verifies, and loads no code from that folder. `tests/test_thin_bundle.py`
  pins that this is the only folder made writable.
