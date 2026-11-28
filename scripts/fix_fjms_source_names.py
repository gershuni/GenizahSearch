# -*- coding: utf-8 -*-
"""Name the book behind every FJMS catalogue record that says only "Books", and name Cambridge
in the Hebrew names of Cambridge's sources (sidecar 5.1.1).

FIST files a record taken from a book under source 600 with the book's TitleId as the SubId;
the export kept only the category, so the record page, the catalogue dialogs and the "Catalog
Records (N)" counts said "Books". scripts/export_fist_enrichment.py now names the book itself;
this script renames the rows of a file built before that, in both tables that carry the label:

  catalog            (UnitCatalogRecId -> dbo_UnitCatalogRec.SignatureId -> dbo_Signature)
  catalog_free_desc  (SignatureId -> dbo_Signature)

A row is renamed only when its signature is source 600 and FIST names that book
(scripts/fjms_book_names.py); any other "Books" row is left as it was and counted.

The Hebrew names of three Cambridge sources did not say Cambridge, or spelled it otherwise than
the rest ("קמברידג"); HEBREW_LABEL_FIXES rewrites exactly those (source name, Hebrew name) pairs
(owner, 2026-11-28). A fresh export writes these names in English and
scripts/fix_instatution_sources.py brings back the GRU one, so this runs after both. The file's
meta.version becomes 5.1.1 and meta.book_names_built_at is set, in the same transaction. A
desktop copy downloaded earlier (5.1.0) then no longer masks the installer's file
(shared/fjms_service.py::_choose_sidecar).

The last step of the FJMS sidecar build sequence (docs/architecture/DATA_LIFECYCLE.md): after
scripts/migrate_fjms_criteria.py, which makes the file 5.1.0 and refuses any other version.
Accepts 5.1.0 or 5.1.1 and refuses anything else. Idempotent.

Usage
-----
    python scripts/fix_fjms_source_names.py --db COPY.db              # dry run, read-only
    python scripts/fix_fjms_source_names.py --db COPY.db --apply      # rename and stamp 5.1.1
    python scripts/fix_fjms_source_names.py --db COPY.db --fist PATH  # another FIST.db

Run it on a copy of the sidecar, never on the file the app is serving.

Exit codes: 0 done (or dry run), 1 a file is missing, 2 refused (version).
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from scripts.fjms_book_names import BOOKS_SOURCE_ID, read_book_names  # noqa: E402

TARGET_VERSION = "5.1.1"
ACCEPTED_VERSIONS = ("5.1.0", TARGET_VERSION)
LABEL = "Books"   # what the export wrote for a source-600 record (dbo_CodeSource.EngDesc)
EXIT_OK, EXIT_MISSING, EXIT_REFUSED = 0, 1, 2
_BATCH = 500
#: A FIST.db that names too few of the books (wrong, empty or outdated) must not leave a 5.1.1
#: that looks complete. Refused when more "Books" rows stay unresolved than both of these; the
#: 2026-11-01 file leaves 1 of 14,218 (a book missing from FIST's title list), and a rerun on a
#: renamed file has only those few left.
MAX_UNRESOLVED_ROWS = 50
MAX_UNRESOLVED_SHARE = 0.01

_DASH = "–"   # the en dash in the GRU label, kept as the sidecar has it
#: (SourceName, SourceNameHeb as the sidecar has it) -> SourceNameHeb as it should read. Cambridge
#: is written as the undated catalogue's name already writes it ("קיימברידג'", plain apostrophe).
HEBREW_LABEL_FIXES = {
    ("CUL Genizah Research Unit (10/2015) Catalog", "קטלוג יחידת המחקר לגניזה (10/2015)"):
        "קטלוג יחידת המחקר לגניזה, קיימברידג' (10/2015)",
    ("CUL Genizah Research Unit (2018) Catalog", "קטלוג יחידת המחקר לגניזה (2018)"):
        "קטלוג יחידת המחקר לגניזה, קיימברידג' (2018)",
    (f"GRU {_DASH} Cambridge", f"יחידת הגניזה {_DASH} קמברידג"):
        f"יחידת הגניזה {_DASH} קיימברידג'",
}
_LABEL_TABLES = ("catalog", "catalog_free_desc")


def log(msg: str) -> None:
    print(msg, flush=True)


def _signatures_of_records(fist: sqlite3.Connection, ucr_ids: list[int]) -> dict[int, tuple]:
    """{UnitCatalogRecId: (SourceId, SubId)}."""
    out: dict[int, tuple] = {}
    for i in range(0, len(ucr_ids), _BATCH):
        batch = ucr_ids[i:i + _BATCH]
        marks = ",".join("?" * len(batch))
        for ucr, source_id, sub_id in fist.execute(
                "SELECT u.UnitCatalogRecId, s.SourceId, s.SubId FROM dbo_UnitCatalogRec u "
                "JOIN dbo_Signature s ON s.SignatureId = u.SignatureId "
                "WHERE u.UnitCatalogRecId IN (" + marks + ")", batch):
            out[ucr] = (source_id, sub_id)
    return out


def _signatures(fist: sqlite3.Connection, sig_ids: list[int]) -> dict[int, tuple]:
    """{SignatureId: (SourceId, SubId)}."""
    out: dict[int, tuple] = {}
    for i in range(0, len(sig_ids), _BATCH):
        batch = sig_ids[i:i + _BATCH]
        marks = ",".join("?" * len(batch))
        for sig, source_id, sub_id in fist.execute(
                "SELECT SignatureId, SourceId, SubId FROM dbo_Signature "
                "WHERE SignatureId IN (" + marks + ")", batch):
            out[sig] = (source_id, sub_id)
    return out


def plan(enrich: sqlite3.Connection, fist: sqlite3.Connection,
         names: dict[int, tuple[str, str]], table: str, key: str) -> tuple[list[tuple], Counter]:
    """The renames for one table: [(eng, heb, AlmaId, key value)] and what was left, by reason."""
    rows = enrich.execute(
        "SELECT AlmaId, " + key + " FROM " + table + " WHERE SourceName = ?", (LABEL,)
    ).fetchall()
    ids = sorted({r[1] for r in rows})
    lookup = (_signatures_of_records if key == "UnitCatalogRecId" else _signatures)(fist, ids)
    updates: list[tuple] = []
    left: Counter = Counter()
    for alma, ident in rows:
        source_sub = lookup.get(ident)
        if source_sub is None:
            left["not in FIST"] += 1
        elif source_sub[0] != BOOKS_SOURCE_ID:
            left[f"source {source_sub[0]}, not a book"] += 1
        elif source_sub[1] not in names:
            left[f"book {source_sub[1]} has no title in FIST"] += 1
        else:
            eng, heb = names[source_sub[1]]
            updates.append((eng, heb, alma, ident))
    return updates, left


def plan_hebrew_labels(enrich: sqlite3.Connection) -> dict[str, int]:
    """How many rows of each table carry a Hebrew name HEBREW_LABEL_FIXES rewrites."""
    counts: dict[str, int] = {}
    for table in _LABEL_TABLES:
        counts[table] = sum(
            enrich.execute("SELECT COUNT(*) FROM " + table
                           + " WHERE SourceName = ? AND SourceNameHeb = ?", key).fetchone()[0]
            for key in HEBREW_LABEL_FIXES)
    return counts


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", required=True, help="the FJMS sidecar copy to rename")
    ap.add_argument("--fist", default=str(_PROJECT_ROOT / "fist_data" / "FIST.db"),
                    help="the FIST.db the names are read from")
    ap.add_argument("--apply", action="store_true", help="write the renames and stamp 5.1.1")
    args = ap.parse_args(argv)

    db, fist_path = Path(args.db), Path(args.fist)
    for path in (db, fist_path):
        if not path.is_file():
            log(f"MISSING: {path}")
            return EXIT_MISSING

    fist = sqlite3.connect(f"file:{fist_path.as_posix()}?mode=ro", uri=True)
    mode = "rw" if args.apply else "ro"
    enrich = sqlite3.connect(f"file:{db.as_posix()}?mode={mode}", uri=True, timeout=30)
    try:
        row = enrich.execute("SELECT value FROM meta WHERE key = 'version'").fetchone()
        version = row[0] if row else ""
        if version not in ACCEPTED_VERSIONS:
            log(f"REFUSED: expected version {' or '.join(ACCEPTED_VERSIONS)}, found '{version}'. "
                "Run scripts/migrate_fjms_criteria.py first.")
            return EXIT_REFUSED

        names = read_book_names(fist)
        log(f"FIST books with a name: {len(names):,}")
        cat_updates, cat_left = plan(enrich, fist, names, "catalog", "UnitCatalogRecId")
        fd_updates, fd_left = plan(enrich, fist, names, "catalog_free_desc", "SignatureId")
        for table, updates, left in (("catalog", cat_updates, cat_left),
                                     ("catalog_free_desc", fd_updates, fd_left)):
            log(f"  {table}: {len(updates):,} rows to rename; left as '{LABEL}': "
                f"{sum(left.values()):,} {dict(left) if left else ''}")
        by_book = Counter(u[0] for u in cat_updates)
        for name, count in by_book.most_common(5):
            log(f"    {count:>6,}  {name}")
        label_counts = plan_hebrew_labels(enrich)
        log(f"  Hebrew names that do not name Cambridge: {label_counts}")

        unresolved = sum(cat_left.values()) + sum(fd_left.values())
        books_rows = unresolved + len(cat_updates) + len(fd_updates)
        if unresolved > MAX_UNRESOLVED_ROWS and unresolved > MAX_UNRESOLVED_SHARE * books_rows:
            log(f"REFUSED: {unresolved:,} of {books_rows:,} '{LABEL}' rows cannot be named from "
                f"{fist_path}. Is it the FIST.db this sidecar was exported from? Nothing written.")
            return EXIT_REFUSED

        if not args.apply:
            log("Dry run: nothing written. Re-run with --apply.")
            return EXIT_OK
        if (not cat_updates and not fd_updates and not any(label_counts.values())
                and version == TARGET_VERSION):
            log(f"Already {TARGET_VERSION} with nothing to rename. Nothing written.")
            return EXIT_OK

        with enrich:   # one transaction: the renames and the version, or neither
            enrich.executemany(
                "UPDATE catalog SET SourceName = ?, SourceNameHeb = ? "
                "WHERE AlmaId = ? AND UnitCatalogRecId = ? AND SourceName = '" + LABEL + "'",
                cat_updates)
            enrich.executemany(
                "UPDATE catalog_free_desc SET SourceName = ?, SourceNameHeb = ? "
                "WHERE AlmaId = ? AND SignatureId = ? AND SourceName = '" + LABEL + "'",
                fd_updates)
            for table in _LABEL_TABLES:
                enrich.executemany(
                    "UPDATE " + table + " SET SourceNameHeb = ? "
                    "WHERE SourceName = ? AND SourceNameHeb = ?",
                    [(new, sn, old) for (sn, old), new in HEBREW_LABEL_FIXES.items()])
            enrich.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('version', ?)",
                           (TARGET_VERSION,))
            enrich.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('book_names_built_at', ?)",
                (datetime.now(timezone.utc).replace(microsecond=0).isoformat(),))
        after = enrich.execute("SELECT COUNT(*) FROM catalog WHERE SourceName = ?",
                               (LABEL,)).fetchone()[0]
        log(f"Done: version {TARGET_VERSION}; catalog rows still '{LABEL}': {after:,}")
        return EXIT_OK
    finally:
        enrich.close()
        fist.close()


if __name__ == "__main__":
    sys.exit(main())
