# -*- mode: python ; coding: utf-8 -*-
import os
import subprocess
import sys

from PyInstaller.utils.hooks import collect_all

# Refuse to bundle a pgp.db that must not ship, HERE rather than only in build_app.bat.
# Two routes bypass the .bat: invoking PyInstaller directly with this spec, and compiling
# CompileScriptGenizah.iss against a stale dist\ (its [Files] section recursively packages
# whatever that directory holds). Checking inside the spec closes both, since the ISS can
# only package what PyInstaller produced. See scripts/check_shipping_sidecar.py.
if os.environ.get("GENIZAH_SKIP_SIDECAR_CHECK") != "1":
    _check = subprocess.run(
        [sys.executable, os.path.join("scripts", "check_shipping_sidecar.py")],
        cwd=os.path.abspath(os.getcwd()),
    )
    if _check.returncode != 0:
        raise SystemExit(
            "GenizahSearchPro.spec: refusing to build -- see the sidecar check above. "
            "Set GENIZAH_SKIP_SIDECAR_CHECK=1 only if you know what will ship."
        )
    # The catalogue text search's file, checked here for the same reason: a copy the reader
    # refuses would ship a Catalog mode whose every search finds nothing. The gate reads the
    # whole file (a quick_check and a sample re-keyed): a few minutes.
    _catalog = subprocess.run(
        [sys.executable, os.path.join("scripts", "verify_catalog_text_sidecar.py"),
         "--db", os.path.join("catalog_data", "catalog_text.db"), "--rows-from-meta"],
        cwd=os.path.abspath(os.getcwd()),
    )
    if _catalog.returncode != 0:
        raise SystemExit(
            "GenizahSearchPro.spec: refusing to build -- see the catalogue file check above "
            "(build it with python scripts/build_catalog_text_sidecar.py). "
            "Set GENIZAH_SKIP_SIDECAR_CHECK=1 only if you know what will ship."
        )
    # The shelf tree ("Pick from the shelf", the place on the shelf, previous / next in shelf
    # order; shelf tree picker plan section 10.6), checked here for the same reason: a copy the
    # reader refuses would ship a Browse without them. Its gate reads the whole file (seconds).
    _shelf = subprocess.run(
        [sys.executable, os.path.join("scripts", "verify_shelfmark_tree_sidecar.py"),
         "--db", os.path.join("shelfmark_tree_data", "shelfmark_tree.db"), "--leaves-from-meta"],
        cwd=os.path.abspath(os.getcwd()),
    )
    if _shelf.returncode != 0:
        raise SystemExit(
            "GenizahSearchPro.spec: refusing to build -- see the shelf tree check above "
            "(build it with python scripts/build_shelfmark_tree.py). "
            "Set GENIZAH_SKIP_SIDECAR_CHECK=1 only if you know what will ship."
        )

# WR-05: hebrew_sample.pdf (6.3 MB) was shipped in every production installer
# even though it is only used by tests/test_local_pyinstaller_smoke.py
# (@pytest.mark.packaging — release CI only).  Removed from production datas;
# the packaging smoke test is responsible for adding the fixture to its own
# on-the-fly build when needed.
datas = [('icon.ico', '.'), ('Help.html', '.'), ('oxford_full_db.json', '.'), ('libraries.csv', '.'), ('ie_volume_map.json', '.'), ('bodleian_master_index.csv', '.'), ('shared_export_utils.py', '.'), ('shared\\export_utils.py', 'shared'), ('shared', 'shared'), ('libraries_translations.db', '.'), ('fist_data\\fjms_enrichment.db', 'fist_data'), ('fist_data\\visual_similarity.db', 'fist_data'), ('fist_data\\vs_manifest.txt', 'fist_data'), ('nli_data\\nli_crossref.db', 'nli_data'), ('pgp_data\\pgp.db', 'pgp_data'), ('fgp_data\\fgp_transcriptions.db', 'fgp_data'), ('catalog_data\\catalog_text.db', 'catalog_data'), ('shelfmark_tree_data\\shelfmark_tree.db', 'shelfmark_tree_data')]
binaries = []
hiddenimports = ['tantivy', 'numpy', 'PIL', 'fitz', 'pymupdf', 'openpyxl', 'defusedxml',
                 'cryptography.hazmat.primitives.asymmetric.ed25519']  # the signed data update list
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
