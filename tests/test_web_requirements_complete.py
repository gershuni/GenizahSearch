"""Everything the web app imports is installed by requirements-web.txt, the file the server installs.

deploy.sh installs requirements-web.txt (with requirements-lock.txt as constraints), not the whole
requirements.txt, so the server no longer gets the desktop GUI stack. The cost of that split is a
new way to break production: a web module importing a package only the desktop file declares
would pass every full-lock CI job and fail on the server. This test closes that gap statically,
from the web app's own code and the scripts the server runs with the web app's Python
(build_index.py, scripts/verify_*_sidecar.py), following first-party imports transitively.

The CI job `web-requirements` runs it in an environment built from requirements-web.txt alone,
where it also proves the computed set against what is really installed; every full-lock shard
runs it too.
"""
from __future__ import annotations

import glob
import os

from tests.requirements_closure import ROOT, install_set, missing_from, reachable_imports, report

WEB_FILE = 'requirements-web.txt'

# Run on the server with venv/bin/python (scripts/deploy_*_sidecar.ps1, scripts/rebuild_index.sh).
SERVER_SCRIPTS = sorted(
    ['build_index.py']
    + [os.path.relpath(p, ROOT).replace(os.sep, '/')
       for p in glob.glob(os.path.join(ROOT, 'scripts', 'verify_*_sidecar.py'))])

WEB_ROOTS = ['web', *SERVER_SCRIPTS]

# Import names that may be missing where every import site is guarded, with the reason.
OPTIONAL_ON_SERVER = frozenset({
    'ephraim_meiri_pdf_converter',  # a local converter, not a distribution; shared/local_indexer.py falls back without it
})

DESKTOP_ONLY = ('pyqt6', 'pyqt6-qt6', 'pyqt6-sip', 'keyring')


def test_every_import_of_the_web_app_is_installed_by_the_web_requirements():
    imports, _scanned = reachable_imports(WEB_ROOTS)
    problems = missing_from(install_set(WEB_FILE), imports, OPTIONAL_ON_SERVER)
    assert not problems, report(WEB_FILE, problems)


def test_the_web_requirements_do_not_install_the_desktop_stack():
    installed = install_set(WEB_FILE)
    assert not [d for d in DESKTOP_ONLY if d in installed]


def test_the_scan_reaches_the_web_app_and_what_it_imports():
    """A walk that matched nothing would pass forever."""
    _imports, scanned = reachable_imports(WEB_ROOTS)
    for module in ('web.main', 'web.health', 'genizah_core', 'shared.passage_search',
                   'shared.local_indexer', 'scripts.verify_blau_sidecar'):
        assert module in scanned, module
    assert not any(m.startswith('desktop') for m in scanned), 'the web app reaches desktop/'


def test_the_server_scripts_are_found():
    assert 'build_index.py' in SERVER_SCRIPTS
    assert len(SERVER_SCRIPTS) >= 6, SERVER_SCRIPTS
