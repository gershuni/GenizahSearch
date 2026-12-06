# -*- mode: python ; coding: utf-8 -*-
import os
import subprocess
import sys
import tempfile

from PyInstaller.utils.hooks import collect_all

# The installer carries the program and its core files; the research databases and the search
# index come only through the signed update list (docs/decisions/0013-thin-installer.md). Their
# gates (the WAL checkpoint, the pgp check, the catalogue and shelf tree verifiers) run where they
# are published: scripts/build_data_manifest.py.
#
# Checked HERE, not only in build_app.bat, because a direct PyInstaller run never goes through the
# .bat: scripts/check_thin_bundle.py --source refuses a build whose users could never get that data
# (fewer than two pinned keys, a floor below the newest published list) and one whose `datas`
# names a research database. GENIZAH_DEV_THIN_BUILD=1 builds anyway, to test the screens of an
# install without data: such a build carries NOT_FOR_RELEASE.txt, which check_thin_bundle.py
# --dist (build_app.bat and CompileScriptGenizah.iss) refuses, so it can never become an installer.
_DEV_THIN_BUILD = os.environ.get("GENIZAH_DEV_THIN_BUILD") == "1"
_check = subprocess.run(
    [sys.executable, os.path.join("scripts", "check_thin_bundle.py"), "--source"],
    cwd=os.path.abspath(os.getcwd()),
)
if _check.returncode != 0 and not _DEV_THIN_BUILD:
    raise SystemExit(
        "GenizahSearchPro.spec: refusing to build -- see the check above. "
        "GENIZAH_DEV_THIN_BUILD=1 builds a test copy that is never released."
    )

# WR-05: hebrew_sample.pdf (6.3 MB) was shipped in every production installer
# even though it is only used by tests/test_local_pyinstaller_smoke.py
# (@pytest.mark.packaging — release CI only).  Removed from production datas;
# the packaging smoke test is responsible for adding the fixture to its own
# on-the-fly build when needed.
datas = [('icon.ico', '.'), ('Help.html', '.'), ('oxford_full_db.json', '.'), ('libraries.csv', '.'), ('ie_volume_map.json', '.'), ('shared_export_utils.py', '.'), ('shared\\export_utils.py', 'shared'), ('shared', 'shared')]
if _DEV_THIN_BUILD:
    _marker = os.path.join(tempfile.mkdtemp(prefix="genizah-dev-thin-build-"), "NOT_FOR_RELEASE.txt")
    with open(_marker, "w", encoding="utf-8") as _f:
        _f.write("Built with GENIZAH_DEV_THIN_BUILD=1 to test an install without research data.\n"
                 "Not for release: scripts/check_thin_bundle.py --dist refuses this build.\n")
    datas.append((_marker, '.'))
binaries = []
hiddenimports = ['tantivy', 'numpy', 'PIL', 'fitz', 'pymupdf', 'openpyxl', 'defusedxml',
                 'cryptography.hazmat.primitives.asymmetric.ed25519',  # the signed data update list
                 'truststore']  # the data downloads trust the Windows certificate store
tmp_ret = collect_all('tantivy')
datas += tmp_ret[0]; binaries += tmp_ret[1]; hiddenimports += tmp_ret[2]
# Phase 95 D-43 — PyMuPDF C-extension binaries must be explicitly collected.
# Without this, dist/GenizahSearch.exe raises ModuleNotFoundError: fitz._fitz
# at runtime (95-RESEARCH.md Pitfall #5).
tmp_ret = collect_all('pymupdf')
datas += tmp_ret[0]; binaries += tmp_ret[1]; hiddenimports += tmp_ret[2]
# Phase 97 R-03 — zstandard C-extension for cached_text compression.
tmp_ret = collect_all('zstandard')
datas += tmp_ret[0]; binaries += tmp_ret[1]; hiddenimports += tmp_ret[2]
# Phase 97 F-01 / R97.3-N — lxml C-extensions (lxml.etree, lxml._elementpath)
# for .html extraction in the LOCAL indexer. lxml is imported lazily inside
# extract_html_pages(), so collect_all ensures the compiled binaries ship.
tmp_ret = collect_all('lxml')
datas += tmp_ret[0]; binaries += tmp_ret[1]; hiddenimports += tmp_ret[2]


a = Analysis(
    ['genizah_app.py'],
    pathex=[],
    binaries=binaries,
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=['tkinter', 'matplotlib', 'scipy', 'pandas', 'notebook', 'ipython', 'jedi', 'curses', 'nicegui'],
    noarchive=False,
    optimize=0,
)


def _without_bytecode_caches(toc):
    # The datas entry 'shared' is copied whole, and with it the __pycache__ of whatever this
    # checkout happened to import, tests included, so two builds of one commit could differ.
    # The app does not need them: its modules come from the PYZ archive, and a shared module
    # the archive does not hold is imported from its .py, which still ships.
    # Entries are (destination, source, type).
    return [entry for entry in toc
            if '__pycache__' not in entry[0].replace('\\', '/').split('/')]


a.datas = _without_bytecode_caches(a.datas)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='GenizahSearchPro',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version='version_info.txt',
    icon=['icon.ico'],
)
coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name='GenizahSearchPro',
)
