#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Refuse to ship a ``pgp.db`` that must not ship: in the desktop's data list, or to the website.

WHY THIS EXISTS
---------------
The regenerated Hebrew PGP translations are not shipped
on either surface: a 180-row audit graded 27.8% of them materially wrong (95% CI
21.2-34.3%). The website never received them. The desktop was handled by lifting the
``pgp_translations`` table out of ``pgp_data/pgp.db``, because that file reached every desktop
user: once bundled in the installer, now through the signed data list (decision 0013).

But ``pgp_data/*.db`` is gitignored, so **that removal is local file state, not a property
of the repository**. Nothing in the committed path stopped the next release from
shipping a sidecar that still had the table -- on a build host that kept the old file, on
a fresh clone that was populated from a backup, or simply after someone ran
``scripts/restore_pgp_translations.py`` to measure against the old corpus and forgot to
undo it. That decision would then be quietly reversed by a build.

So the decision is enforced here, in a committed file, on the committed paths.

It also rejects a sidecar built before ``export_pgp_sidecar.py`` v1.1.0, which silently
dropped ``documents.doc_relation`` -- shipping one of those means shipping 891 documents
whose translations are presented as transcriptions.

USAGE
-----
    python scripts/check_shipping_sidecar.py
    python scripts/check_shipping_sidecar.py --allow-translations   # one-off override

Called by ``scripts/build_data_manifest.py`` (``check_sidecar``, for every ``pgp.db`` it
publishes) and by ``scripts/deploy_pgp_sidecar.ps1`` before an upload. Exit codes: 0 fit to ship,
1 not.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_SIDECAR = os.path.join(PROJECT_ROOT, "pgp_data", "pgp.db")

# Where PyInstaller left the bundled copy while the installer carried one. The installer no longer
# does: scripts/check_thin_bundle.py --dist refuses any pgp.db under dist\. --bundled still checks a
# dist built from an earlier checkout.
BUNDLED_SIDECARS = (
    os.path.join(PROJECT_ROOT, "dist", "GenizahSearchPro", "_internal", "pgp_data", "pgp.db"),
    os.path.join(PROJECT_ROOT, "dist", "GenizahSearchPro", "pgp_data", "pgp.db"),
)

# Tables that exist locally but must NOT reach a user. One line to reverse, in the one
# place a reader would look. See docs/plans/PGP_TRANSLATION_QUALITY.md.
WITHHELD_TABLES = {
    "pgp_translations": (
        "the Hebrew translations, ~28% of which are materially wrong "
        "(docs/plans/PGP_TRANSLATION_QUALITY.md)"
    ),
}

REQUIRED_TABLES = (
    "documents", "document_sources", "document_footnotes", "document_fragments", "meta",
)

# Carried from Supabase since export_pgp_sidecar.py 1.1.0. Its absence means the sidecar
# predates the fix and would ship translations labelled as transcriptions.
REQUIRED_DOCUMENT_COLUMNS = ("doc_relation",)


def _ro(path: str) -> sqlite3.Connection:
    """Read-only. A bare connect() on a missing path creates a 0-byte stub that later
    reads as 'no such table' -- a trap this repo has hit before."""
    return sqlite3.connect("file:%s?mode=ro" % path.replace("\\", "/"), uri=True)


def check_sidecar(path: str, allow_withheld: bool = False,
                  allow_stale_schema: bool = False) -> list:
    """Return a list of reasons this sidecar must not ship. Empty list = fit to ship."""
    problems = []

    if not os.path.exists(path):
        return ["%s does not exist" % path]

    conn = _ro(path)
    try:
        # SQLite identifiers are case-insensitive: `CREATE TABLE PGP_TRANSLATIONS` is read
        # by `SELECT ... FROM pgp_translations`, so every comparison here is lower-cased.
        tables = {
            row[0].lower() for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        # Views too: a view named pgp_translations serves TranslationService exactly as
        # the table would. And by prefix: restore_pgp_translations.py stages into
        # pgp_translations_restore_tmp, and an interrupted restore leaves that behind.
        relations = {
            row[0]: row[0].lower() for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
            )
        }

        for table in REQUIRED_TABLES:
            if table.lower() not in tables:
                problems.append("missing required table %r" % table)

        for table, reason in sorted(WITHHELD_TABLES.items()):
            wanted = table.lower()
            for name, lowered in sorted(relations.items()):
                if lowered != wanted and not lowered.startswith(wanted + "_"):
                    continue
                count = conn.execute('SELECT COUNT(*) FROM "%s"' % name).fetchone()[0]
                message = ("contains %r (%s rows) -- %s"
                           % (name, format(count, ","), reason))
                if allow_withheld:
                    print("WARNING: sidecar %s (--allow-translations)" % message)
                else:
                    problems.append(message)

        if "documents" in tables:
            columns = {r[1] for r in conn.execute("PRAGMA table_info(documents)")}
            for column in REQUIRED_DOCUMENT_COLUMNS:
                if column not in columns:
                    message = (
                        "documents has no %r column -- this sidecar predates "
                        "export_pgp_sidecar.py 1.1.0 and would ship translation-flagged "
                        "documents as transcriptions. Rebuild it." % column
                    )
                    if allow_stale_schema:
                        print("WARNING: %s (--allow-stale-schema)" % message)
                    else:
                        problems.append(message)
    except sqlite3.Error as exc:
        problems.append("could not be read as a SQLite database: %s" % exc)
    finally:
        conn.close()

    return problems


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--sidecar", default=None,
                        help="the pgp.db about to be bundled (default: %s)" % DEFAULT_SIDECAR)
    parser.add_argument("--allow-translations", action="store_true",
                        help="build anyway with the withheld tables present (one-off)")
    parser.add_argument("--allow-stale-schema", action="store_true",
                        help="build anyway from a pre-1.1.0 sidecar (one-off; it will "
                             "ship translation-flagged documents as transcriptions)")
    parser.add_argument("--bundled", action="store_true",
                        help="check a BUILT copy under dist/ instead of the source "
                             "sidecar (a dist from before the installer stopped carrying "
                             "the databases; the build itself runs check_thin_bundle.py --dist)")
    parser.add_argument("--print-source-revision", action="store_true",
                        help="print meta.source_revision (the repository revision this "
                             "sidecar was BUILT from) and exit; non-zero if it is absent "
                             "or the build was from a dirty tree. Used by "
                             "scripts/deploy_pgp_sidecar.ps1 to bind data to code.")
    return parser.parse_args(argv)


def read_source_revision(path: str):
    """(revision, problem). The revision is read from the SIDECAR, never derived from the
    current checkout: pgp_data/*.db is gitignored, so a database built at commit A survives
    a later checkout of B and would otherwise be labelled B and deployed against B's code."""
    if not os.path.exists(path):
        return (None, "%s does not exist" % path)
    conn = _ro(path)
    try:
        rows = dict(conn.execute("SELECT key, value FROM meta"))
    except sqlite3.Error as exc:
        return (None, "%s has no readable meta table: %s" % (path, exc))
    finally:
        conn.close()
    revision = (rows.get("source_revision") or "").strip()
    if not revision or revision == "unknown":
        return (None,
                "%s records no meta.source_revision, so the code it was built from is "
                "unknown and it cannot be bound to a deployment. Rebuild it with "
                "scripts/export_pgp_sidecar.py." % path)
    if rows.get("source_dirty") == "1":
        return (None,
                "%s was built from a working tree with uncommitted changes (%s), so the "
                "code that produced it exists in no commit and no server can be checked "
                "against it. Commit, rebuild, push." % (path, revision[:8]))
    return (revision, None)


def main(argv=None) -> int:
    args = parse_args(argv)

    if args.print_source_revision:
        revision, problem = read_source_revision(args.sidecar or DEFAULT_SIDECAR)
        if problem:
            print(problem, file=sys.stderr)
            return 1
        print(revision)
        return 0

    # `--sidecar X --bundled` checks BOTH. It used to check only the bundled copies,
    # silently dropping the sidecar the operator had explicitly named.
    targets = [args.sidecar] if args.sidecar else []
    if args.bundled:
        targets.extend(p for p in BUNDLED_SIDECARS if os.path.exists(p))
        if not any(p in BUNDLED_SIDECARS for p in targets):
            print("No built sidecar found under dist/. Looked in:", file=sys.stderr)
            for path in BUNDLED_SIDECARS:
                print("  %s" % path, file=sys.stderr)
            print("\nBuild first (build_app.bat), or drop the stale dist/ directory.",
                  file=sys.stderr)
            return 1
    if not targets:
        targets = [DEFAULT_SIDECAR]

    # EVERY candidate, not just the first. CompileScriptGenizah.iss packages the whole
    # dist tree recursively, so if both supported layouts are present a clean _internal
    # copy could pass the guard while a second, stale pgp_data/pgp.db still ships.
    found = []
    for target in targets:
        problems = check_sidecar(
            target,
            allow_withheld=args.allow_translations,
            allow_stale_schema=args.allow_stale_schema,
        )
        found.extend((target, problem) for problem in problems)

    if not found:
        for target in targets:
            print("Sidecar fit to ship: %s" % target)
        return 0

    print("", file=sys.stderr)
    print("REFUSING TO BUILD -- these must not be shipped as they stand:", file=sys.stderr)
    for target, problem in found:
        print("  - %s: %s" % (target, problem), file=sys.stderr)
    print("", file=sys.stderr)
    print("To withhold the translations again:", file=sys.stderr)
    print("    python scripts/export_pgp_sidecar.py    (rebuilds without them only if",
          file=sys.stderr)
    print("                                             they are already absent)", file=sys.stderr)
    print("  or drop the table from this copy, keeping the withheld sidecar as the backup.",
          file=sys.stderr)
    print("To build anyway, knowing exactly what ships:", file=sys.stderr)
    print("    --allow-translations   (withheld tables)", file=sys.stderr)
    print("    --allow-stale-schema   (pre-1.1.0 sidecar)", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
