## [Unreleased] -- Deploys install before the checkout and wait for a health check; requirements per app (web + desktop, branch `claude/deploy-health-requirements`)

### Deploy (`deploy.sh`)
- The commit's requirements are installed before the working tree changes, read from the commit
  with `git show`: a failed `pip` leaves the tree, the running process and `.deployed_revision` as
  they were (GS-37). A commit from before the per-app files gets `requirements.txt`, as before.
- The checkout and the restart run as one process of their own (a new session, holding the deploy
  lock, each command under a timeout, output in `~/.genizah-deploy.log`, which the deploy follows).
  An interrupted deploy (exit 130) cannot stop between them. A failed, stuck or killed checkout
  restores the old commit, removes the files the target had already written (never ignored server
  data) and does not restart.
- After the restart the deploy waits for `GET /healthz` on `127.0.0.1` (port: `GENIZAH_PORT`, the
  unit's Environment, else 8081) and writes `.deployed_revision` only on `{"status":"ok"}`. On
  timeout, or a unit that stops while waiting, it exits **4**. A rollback to a commit without the
  route is checked with `systemctl is-active`, as before. New settings:
  `GENIZAH_DEPLOY_HEALTH_TIMEOUT` (300), `GENIZAH_DEPLOY_HEALTH_INTERVAL` (2),
  `GENIZAH_DEPLOY_RESET_TIMEOUT` (120), `GENIZAH_DEPLOY_RESTART_TIMEOUT` (180).

### Web
- `GET`/`HEAD /healthz` (`web/health.py`): 200 `{"status":"ok"}` once the engine has started, the
  search index is open and libraries.csv is fully loaded (the web loads it in the background after
  startup); 503 `starting` while any of these may still come, `unavailable` once one cannot (a
  failed engine start, no index, a catalogue load that ended without loading), with only those
  check names. Session-free (no cookie), `no-store`, cheap to poll. Sidecars are neither
  required nor reported.

### Requirements
- `requirements-base.txt` (both apps), `requirements-web.txt` and `requirements-desktop.txt`;
  `requirements.txt` includes both apps and installs what it did before. The server installs the
  web file only, so it no longer gets PyQt6. `requirements-lock.txt` stays the one place versions
  are pinned. `tests/test_web_requirements_complete.py` and
  `tests/test_desktop_requirements_complete.py` fail when an app imports a package its file does
  not install.

### CI
- `cache: pip` on every job that installs the lock (what is installed is unchanged); a new
  `web-requirements` job builds the server's environment, checks PyQt6 is absent, imports
  `web.main` and runs the web requirements and health tests there.
