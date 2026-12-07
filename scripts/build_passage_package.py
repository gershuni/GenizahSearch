# -*- coding: utf-8 -*-
"""Package a built letter-level index for download, after checking it.

    python scripts/build_passage_package.py --passage-dir Genizah_Index\\passage_index \\
        --corpus Transcriptions.txt --version 2026.12.7 --out out-letter\\ [--previous <list>]
    python scripts/build_passage_package.py --passage-dir Genizah_Index\\passage_index --measure

``--passage-dir`` is the letter-level index's folder (``Config.PASSAGE_INDEX_DIR``: the one that
holds ``current/``), or ``current/`` itself. Build it first in the app (Settings > Indexes built
on this computer > Letter-level index > Build / Rebuild) from the same ``Transcriptions.txt`` the
search index published beside it was built from.

The package is refused when the index does not open, was built with another layout than this
checkout reads, or was not built from the ``--corpus`` file given (its manifest records each
source's size and SHA-256) (``shared/passage_package.py``).

It writes ``letter-level-index-<version>.tar.zst`` split into parts of at most 1,900 MiB, unpacks
them into a temporary folder and runs the app's own check on the result, and writes the list
entry to ``letter-level-entry.json`` (the parts go to the release ``index-<version>``, beside the
search index's). With ``--previous`` it also writes the next list (``manifest-<seq>.json``)
carrying the other entries over: give it the last signed list, or the list
``build_index_package.py`` has just written, so one list carries both indexes (its sequence is
then one higher; sign the last list written). Then ``sign_data_manifest.py`` →
``publish_data_release.py`` → ``verify_data_release.py``, as for the search index.

``--measure`` writes nothing: it prints the index's size and its compressed size and time at
zstd levels 3, 10 and 19.
"""
from __future__ import annotations

import argparse
import datetime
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

from shared import passage_package as pp  # noqa: E402
from shared.data_manifest import PART_LIMIT  # noqa: E402
from shared.index_package import PackageError  # noqa: E402

ENTRY_FILE = 'letter-level-entry.json'


def index_folder(path: str) -> str:
    """The index itself: ``path``, or its ``current/`` when ``path`` is the lifecycle's root."""
    live = os.path.join(path, pp.LIVE_DIRNAME)
    return live if os.path.isdir(live) else path


def measure(passage_dir: str, levels=(3, 10, 19), log=print) -> dict:
    files = pp.index_files(index_folder(passage_dir))
    raw = sum(os.path.getsize(p) for _n, p in files)
    log(f"letter-level index: {raw:,} bytes in {len(files)} files ({raw / 1024 ** 3:.2f} GB)")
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


def build(passage_dir: str, out: str, *, corpus, version: str, level: int = 19, app: str = '',
          previous: str = None, limit: int = None, log=print) -> dict:
    tag = f"index-{version}"
    entry = pp.pack(index_folder(passage_dir), out, corpus=corpus, version=version, tag=tag, app=app,
                    level=level, limit=limit, log=log)
    parts = [os.path.join(out, p['url'].rsplit('/', 1)[1]) for p in entry['parts']]
    check = tempfile.mkdtemp(prefix='gs-letter-check-')
    try:
        pp.extract(parts, check, max_bytes=entry['unpacked_bytes'])
        pp.verify_staged(check, entry)
        log("self-check passed")
    finally:
        shutil.rmtree(check, ignore_errors=True)
    with open(os.path.join(out, ENTRY_FILE), 'w', encoding='utf-8') as f:
        json.dump(entry, f, indent=1, sort_keys=True, ensure_ascii=False)
    if previous:
        from scripts.build_data_manifest import read_previous
        prev = read_previous(previous)
        seq = int(prev.get('sequence', 0)) + 1
        manifest = {'format': 2, 'sequence': seq,
                    'created': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
                    'artifacts': dict(prev.get('artifacts') or {}, **{pp.NAME: entry})}
        path = os.path.join(out, f"manifest-{seq:08d}.json")
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(manifest, f, indent=1, sort_keys=True, ensure_ascii=False)
            f.write('\n')
        log(f"List {seq} written to {path}")
    return entry


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--passage-dir', required=True)
    ap.add_argument('--measure', action='store_true')
    ap.add_argument('--corpus', action='append', default=[], help='the transcriptions file the index was built from')
    ap.add_argument('--version')
    ap.add_argument('--out')
    ap.add_argument('--level', type=int, default=19)
    ap.add_argument('--app', default='', help='the app versions it fits (PEP 440)')
    ap.add_argument('--previous', help='the last list (signed, or the one build_index_package.py wrote)')
    args = ap.parse_args(argv)
    if args.measure:
        measure(args.passage_dir)
        return 0
    if not (args.corpus and args.version and args.out):
        ap.error('--corpus, --version and --out are required to package')
    try:
        build(args.passage_dir, args.out, corpus=args.corpus, version=args.version, level=args.level,
              app=args.app, previous=args.previous)
    except PackageError as e:
        print("REFUSED:", e)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
