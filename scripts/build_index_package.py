# -*- coding: utf-8 -*-
"""Package a built search index for download, after checking its build record.

    python scripts/build_index_package.py --index-dir Genizah_Index --corpus Transcriptions.txt \\
        --libraries-csv libraries.csv --version 2026.12.6 --out out-index\\ [--previous <signed list>]
    python scripts/build_index_package.py --index-dir Genizah_Index --measure

The index must have been built by this checkout's code (the app's Build / Rebuild, or
``python build_index.py main``), which writes its build record ``tantivy_db/index_provenance.json``.
The package is refused when the record is missing (an index built before it existed: rebuild
it), when it disagrees with the index (build id, marker, schema, document count), when the corpus
files or ``libraries.csv`` given are not the ones it was built from, or when this checkout's
builder, analyzers, tantivy or format differ from the build's (``shared/index_package.py``).

It writes ``main-index-<version>.tar.zst`` split into parts of at most 1,900 MiB, unpacks them
into a temporary folder and runs the app's own check on the result, and writes the list entry
to ``index-entry.json`` (the parts go to the release ``index-<version>``). With ``--previous``
it also writes the next list (``manifest-<seq>.json``) carrying the other entries over; sign it
with ``sign_data_manifest.py`` and publish with ``publish_data_release.py``.

``--measure`` writes nothing: it prints the index's size and its compressed size and time at
zstd levels 3, 10 and 19, so the level and the number of parts can be chosen.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import time

import zstandard

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared import index_package as ip  # noqa: E402
from shared.data_manifest import PART_LIMIT  # noqa: E402


def measure(index_dir: str, levels=(3, 10, 19), log=print) -> dict:
    files = ip.index_files(index_dir)
    raw = sum(os.path.getsize(p) for _n, p in files)
    log(f"index: {raw:,} bytes in {len(files)} files ({raw / 1024 ** 3:.2f} GB)")
    out = {'raw': raw}
    for level in levels:
        cctx = zstandard.ZstdCompressor(level=level, threads=-1)
        started = time.perf_counter()
        size = 0
        for _name, path in files:
            with open(path, 'rb') as f:
                reader = cctx.stream_reader(f)
                for chunk in iter(lambda: reader.read(8 * 1024 * 1024), b''):
                    size += len(chunk)
        secs = time.perf_counter() - started
        parts = -(-size // PART_LIMIT)
        log(f"zstd -{level}: {size:,} bytes ({size / 1024 ** 3:.2f} GB, {100 * size / max(raw, 1):.0f}%), "
            f"{secs:.0f} s, {parts} part(s)")
        out[level] = {'bytes': size, 'seconds': round(secs, 1), 'parts': parts}
    return out


def build(index_dir: str, out: str, *, corpus, libraries_csv: str, version: str, level: int = 19,
          app: str = '', previous: str = None, log=print) -> dict:
    tag = f"index-{version}"
    entry = ip.pack(index_dir, out, corpus=corpus, libraries_csv=libraries_csv, version=version, tag=tag,
                    app=app, level=level, log=log)
    parts = [os.path.join(out, p['url'].rsplit('/', 1)[1]) for p in entry['parts']]
    check = tempfile.mkdtemp(prefix='gs-index-check-')
    try:
        ip.extract(parts, check, max_bytes=entry['unpacked_bytes'])
        note = ip.verify_staged(check, entry, libraries_csv)
        log("self-check passed" + (f" ({note})" if note else ""))
    finally:
        shutil.rmtree(check, ignore_errors=True)
    with open(os.path.join(out, 'index-entry.json'), 'w', encoding='utf-8') as f:
        json.dump(entry, f, indent=1, sort_keys=True, ensure_ascii=False)
    if previous:
        from scripts.build_data_manifest import read_previous
        import datetime
        prev = read_previous(previous)
        seq = int(prev.get('sequence', 0)) + 1
        manifest = {'format': 2, 'sequence': seq,
                    'created': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
                    'artifacts': dict(prev.get('artifacts') or {}, **{'main-index': entry})}
        path = os.path.join(out, f"manifest-{seq:08d}.json")
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(manifest, f, indent=1, sort_keys=True, ensure_ascii=False)
            f.write('\n')
        log(f"List {seq} written to {path}")
    return entry


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--index-dir', required=True)
    ap.add_argument('--measure', action='store_true')
    ap.add_argument('--corpus', action='append', default=[], help='each corpus file the build read; may repeat')
    ap.add_argument('--libraries-csv')
    ap.add_argument('--version')
    ap.add_argument('--out')
    ap.add_argument('--level', type=int, default=19)
    ap.add_argument('--app', default='', help='the app versions it fits (PEP 440)')
    ap.add_argument('--previous', help='the last published signed list, to write the next list')
    args = ap.parse_args(argv)
    if args.measure:
        measure(args.index_dir)
        return 0
    if not (args.corpus and args.libraries_csv and args.version and args.out):
        ap.error('--corpus, --libraries-csv, --version and --out are required to package')
    try:
        build(args.index_dir, args.out, corpus=args.corpus, libraries_csv=args.libraries_csv,
              version=args.version, level=args.level, app=args.app, previous=args.previous)
    except ip.PackageError as e:
        print("REFUSED:", e)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
