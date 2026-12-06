"""Everything the desktop app imports is installed by requirements-desktop.txt.

The desktop build environment installs requirements-desktop.txt (with requirements-lock.txt as
constraints) and PyInstaller bundles what is there. A desktop module importing a package only the
web file declares would build an installer that fails at that import. Static, from desktop/ and
genizah_app.py, following first-party imports transitively. Needs every desktop distribution
installed, so it runs in the full-lock shards, not in the web-only job.
"""
from __future__ import annotations

from tests.requirements_closure import install_set, missing_from, reachable_imports, report

DESKTOP_FILE = 'requirements-desktop.txt'

DESKTOP_ROOTS = ['desktop', 'genizah_app.py']

OPTIONAL_ON_DESKTOP = frozenset({
    'ephraim_meiri_pdf_converter',  # a local converter, not a distribution; shared/local_indexer.py falls back without it
})

WEB_ONLY = ('nicegui', 'mcp', 'psutil', 'objgraph')


def test_every_import_of_the_desktop_app_is_installed_by_the_desktop_requirements():
    imports, _scanned = reachable_imports(DESKTOP_ROOTS)
    problems = missing_from(install_set(DESKTOP_FILE), imports, OPTIONAL_ON_DESKTOP)
    assert not problems, report(DESKTOP_FILE, problems)


def test_the_desktop_requirements_do_not_install_the_web_server():
    installed = install_set(DESKTOP_FILE)
    assert not [d for d in WEB_ONLY if d in installed]


def test_the_scan_reaches_the_desktop_app_and_what_it_imports():
    _imports, scanned = reachable_imports(DESKTOP_ROOTS)
    for module in ('genizah_app', 'genizah_core', 'desktop.gui_threads', 'shared.local_indexer'):
        assert module in scanned, module
