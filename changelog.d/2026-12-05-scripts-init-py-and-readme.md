## [Unreleased] -- scripts/init.py and an index of scripts/ (ci, branch `ccr-e2e2a3f3-vqrgns`)

- `scripts/init.py` is a cross-platform twin of `scripts/init.ps1` for sessions without PowerShell
  (cloud, Linux, macOS): the same sections in the same order (repo, worktree links, milestone,
  open-issues tracker, security alerts, working notes, gates), `--no-gates` to skip the slow ones,
  and always exit code 0. The tracker ceiling is read from `scripts/check_docs.py`. A timed-out
  or unreachable alert check reads as NOT CHECKED. `tests/test_init_script.py` covers it.
- `scripts/README.md` groups the scripts by purpose, one line each from the script's own header,
  and marks the ones no other file names.
