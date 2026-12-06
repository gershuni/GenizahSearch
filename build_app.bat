@echo off
REM Build GenizahSearchPro desktop application
REM Run from the project root directory with venv activated

REM The installer carries the program and its core files; the research databases and the search
REM index come only through the signed update list (docs\decisions\0013-thin-installer.md). Their
REM gates (the WAL checkpoint, the pgp check, the catalogue and shelf tree verifiers) run where
REM they are published: scripts\build_data_manifest.py. GenizahSearchPro.spec runs
REM scripts\check_thin_bundle.py --source before it builds (two pinned keys, the list's floor, no
REM research database in datas), so a direct PyInstaller run is checked too.

REM Build from the CHECKED-IN spec, never from command-line flags.
REM Command-line PyInstaller regenerates GenizahSearchPro.spec on every run and
REM strips the maintained collect_all() calls for pymupdf / zstandard / lxml plus
REM the fitz, openpyxl and defusedxml hidden imports -- the very things that keep
REM the C-extensions in the bundle. The spec carries every --add-data and
REM --exclude-module the old invocation passed, so nothing is lost by using it.
REM Only --noconfirm and --clean are legal alongside a spec file; every other
REM flag the old command used is rejected or ignored when building from one.
python -m PyInstaller --noconfirm --clean GenizahSearchPro.spec
if errorlevel 1 exit /b 1

REM Check what was actually BUILT. The installer script is often compiled by hand and packages
REM dist\GenizahSearchPro recursively, so the built tree is what reaches users: the program and
REM its core files, no research database, and no GENIZAH_DEV_THIN_BUILD=1 test copy.
echo Checking the built bundle...
python scripts\check_thin_bundle.py --dist
if errorlevel 1 exit /b 1

echo.
echo Build complete! Output in dist\GenizahSearchPro
echo.