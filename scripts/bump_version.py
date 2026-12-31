#!/usr/bin/env python3
"""
Bump version across all GenizahSearch files that contain version info.

Usage:
    python scripts/bump_version.py 6.3.0
    python scripts/bump_version.py 6.3.0 --dry-run
    python scripts/bump_version.py 6.3.0 --web-only

Updates:
    - version.py              (APP_VERSION)
    - version_info.txt        (filevers, prodvers, FileVersion, ProductVersion)
    - CompileScriptGenizah.iss (#define MyAppVersion + OutputBaseFilename)
    - README.md               (header line; the installer file name unless --web-only)
    - tests/test_release_artifacts.py (_TARGET_VERSION)
    - shared/whats_new_stops.py (the coming release's stops; with --web-only, the website's only)
    - CLAUDE.md               (no auto-update -- just reminds you)
    - CHANGELOG.md            (no auto-update -- just reminds you)
"""

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The README's download line names the installer of the newest desktop release. A web-only
# release builds no installer, so --web-only leaves it alone (tests/test_release_artifacts.py
# checks it against the newest desktop entry in shared/whats_new_data.py).
README_INSTALLER = r"GenizahSearchPro_V[\d.]+_Setup\.exe"

# What's New's stops for the coming release carry one of these names in place of a version
# (shared/whats_new_tour.py), by app. A release may have none.
STOPS_FILE = "shared/whats_new_stops.py"
NEXT_WEB, NEXT_DESKTOP = "NEXT_WEB", "NEXT_DESKTOP"

# Files and their replacement patterns
# Each entry: (relative_path, [(pattern, replacement_template), ...])
TARGETS = [
    (
        "version.py",
        [
            (r'APP_VERSION\s*=\s*"[\d.]+"', 'APP_VERSION = "{version}"'),
        ],
    ),
    (
        "version_info.txt",
        [
            (r"filevers=\(\d+,\s*\d+,\s*\d+,\s*\d+\)", "filevers=({major}, {minor}, {patch}, 0)"),
            (r"prodvers=\(\d+,\s*\d+,\s*\d+,\s*\d+\)", "prodvers=({major}, {minor}, {patch}, 0)"),
            (r"u'FileVersion',\s*u'[\d.]+'", "u'FileVersion', u'{version}.0'"),
            (r"u'ProductVersion',\s*u'[\d.]+'", "u'ProductVersion', u'{version}.0'"),
        ],
    ),
    (
        "CompileScriptGenizah.iss",
        [
            (r'#define MyAppVersion "[\d.]+"', '#define MyAppVersion "{version}"'),
            (r"OutputBaseFilename=GenizahSearchPro_V[\d.]+_Setup", "OutputBaseFilename=GenizahSearchPro_V{version}_Setup"),
        ],
    ),
    (
        "README.md",
        [
            (r"^# Dicta Genizah Search Pro [\d.]+", "# Dicta Genizah Search Pro {version}"),
            (README_INSTALLER, "GenizahSearchPro_V{version}_Setup.exe"),
        ],
    ),
    (
        "tests/test_release_artifacts.py",
        [
            (r'^_TARGET_VERSION = "[\d.]+"', '_TARGET_VERSION = "{version}"'),
        ],
    ),
]


def parse_version(v: str) -> tuple[int, int, int]:
    parts = v.split(".")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        raise ValueError(f"Invalid version format: {v!r} (expected X.Y.Z)")
    return int(parts[0]), int(parts[1]), int(parts[2])


def get_current_version() -> str:
    text = (ROOT / "version.py").read_text(encoding="utf-8")
    m = re.search(r'APP_VERSION\s*=\s*"([\d.]+)"', text)
    if not m:
        raise RuntimeError("Could not read current version from version.py")
    return m.group(1)


def stamp_stops(new_version: str, names: tuple[str, ...], dry_run: bool = False) -> bool:
    """Write the version into the coming release's stops that carry one of *names*. True when there
    were any."""
    fpath = ROOT / STOPS_FILE
    if not fpath.exists():
        print(f"  SKIP {STOPS_FILE} (not found)")
        return False
    text = fpath.read_text(encoding="utf-8")
    stamped, count = re.subn(
        rf"^(    Stop\('[a-z0-9-]+', )(?:{'|'.join(names)}),", rf"\g<1>'{new_version}',", text, flags=re.MULTILINE)
    if not count:
        print(f"  NO CHANGE {STOPS_FILE} (no stops for the coming release)")
        return False
    if not dry_run:
        fpath.write_text(stamped, encoding="utf-8")
    print(f"  {'WOULD UPDATE' if dry_run else 'UPDATED'} {STOPS_FILE} ({count} stops)")
    return True


def unfilled_stops(names: tuple) -> list[str]:
    """The coming release's stops whose text still has ``{n}``, a number only the release knows."""
    fpath = ROOT / STOPS_FILE
    blocks = fpath.read_text(encoding="utf-8").split("\n    Stop(")[1:] if fpath.exists() else []
    coming = ((re.match(rf"'([a-z0-9-]+)', (?:{'|'.join(names)}),", block), block) for block in blocks)
    return [match[1] for match, block in coming if match and "{n}" in block]


def unfilled_texts() -> list[str]:
    """The release texts that still say ``adds {n}``, the same number."""
    return [name for name in ("README.md", "CHANGELOG.md")
            if (ROOT / name).exists() and "adds {n}" in (ROOT / name).read_text(encoding="utf-8")]


def bump(new_version: str, dry_run: bool = False, web_only: bool = False) -> list[str]:
    """Write *new_version* everywhere. At the version already set, this is the desktop's half of a
    release the website had first: the README's installer and the desktop's stops. A website stop
    waiting then came after that release, and waits for the next one."""
    major, minor, patch = parse_version(new_version)
    stops = ((NEXT_WEB,) if web_only else (NEXT_DESKTOP,) if new_version == get_current_version()
             else (NEXT_WEB, NEXT_DESKTOP))
    waiting = [f"{STOPS_FILE}: {key}" for key in unfilled_stops(stops)] + unfilled_texts()
    if waiting:
        message = f"Write the number in place of {{n}} ({', '.join(waiting)})"
        if not dry_run:
            raise SystemExit(f"Nothing written. {message}")
        print(f"  WARN {message}")
    fmt = {
        "version": new_version,
        "major": major,
        "minor": minor,
        "patch": patch,
    }

    changes: list[str] = []

    for rel_path, patterns in TARGETS:
        fpath = ROOT / rel_path
        if not fpath.exists():
            print(f"  SKIP {rel_path} (not found)")
            continue

        text = fpath.read_text(encoding="utf-8")
        original = text

        for pattern, template in patterns:
            if web_only and pattern == README_INSTALLER:
                print(f"  KEEP {rel_path}: installer file name (web only: no installer is built)")
                continue
            replacement = template.format(**fmt)
            text, count = re.subn(pattern, replacement, text, count=0, flags=re.MULTILINE)
            if count == 0:
                print(f"  WARN {rel_path}: pattern not matched: {pattern}")

        if text != original:
            changes.append(rel_path)
            if dry_run:
                print(f"  WOULD UPDATE {rel_path}")
            else:
                fpath.write_text(text, encoding="utf-8")
                print(f"  UPDATED {rel_path}")
        else:
            print(f"  NO CHANGE {rel_path}")

    if stamp_stops(new_version, stops, dry_run=dry_run):
        changes.append(STOPS_FILE)
    return changes


def main():
    parser = argparse.ArgumentParser(description="Bump GenizahSearch version across all files")
    parser.add_argument("version", help="New version in X.Y.Z format")
    parser.add_argument("--dry-run", action="store_true", help="Show what would change without writing")
    parser.add_argument(
        "--web-only", action="store_true",
        help="A web-only release: keep the README's installer file name (no installer is built)")
    args = parser.parse_args()

    current = get_current_version()
    parse_version(args.version)  # validate

    if args.version == current and args.web_only:
        print(f"Version is already {current}, nothing to do.")
        sys.exit(0)

    print(f"Bumping version: {current} -> {args.version}")
    if args.dry_run:
        print("(dry run -- no files will be modified)\n")
    print()

    changes = bump(args.version, dry_run=args.dry_run, web_only=args.web_only)

    print()
    if changes:
        print(f"Updated {len(changes)} file(s): {', '.join(changes)}")
    else:
        print("No files changed.")

    print()
    print("Manual steps remaining:")
    print(f"  1. CHANGELOG.md -- add ## [{args.version}] section with release notes")
    print(f"  2. CLAUDE.md 'Recently Changed' -- add entry for v{args.version}")
    print(f"  3. README.md 'What's New' section -- update feature description")
    print(f"  4. git commit -m 'chore: bump version to {args.version}'")


if __name__ == "__main__":
    main()
