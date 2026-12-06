# -*- coding: utf-8 -*-
"""Build the next research-data update list and its assets, ready to sign and publish.

    python scripts/build_data_manifest.py --sidecars D:\\release-data --out out\\ \\
        --previous out-last\\data-manifest-00000016.signed.json [--version libraries_translations.db=2026.12.1]

For every database ``shared/data_catalog.py`` lists that is found under ``--sidecars`` (as
``<dir>/<name>`` or ``<name>``):

* it must open and pass a full check by this checkout's reader (corrupt or incompatible: refused);
* its version is the one the app reads from the file (``--version NAME=VER`` for a file that
  carries none);
* it is compressed with zstd (``--compress none`` to skip) to ``<stem>-<version>.db.zst`` and
  split into parts of at most 1,900 MiB (GitHub's limit is 2 GiB per asset);
* its entry names each part's size and SHA-256 and the installed file's size and SHA-256.

``--corpus Transcriptions.txt --corpus-version X`` adds the corpus (CC BY) as a download for the
local index build. The entries of the previous list for databases not given now are carried over unchanged, and the
sequence is the previous one plus one (``--sequence`` to set it). The legacy
``sidecar-versions.json`` that older apps read is written from the same files, with a raw copy of
each database older apps know (``pgp.db``, ``fjms_enrichment.db``, ``nli_crossref.db``,
``fgp_transcriptions.db``) that is under the asset limit.

Then: ``sign_data_manifest.py`` → ``publish_data_release.py`` → ``verify_data_release.py``.
"""
from __future__ import annotations

import argparse
import base64
import datetime
import hashlib
import json
import os
import shutil
import sys
from typing import Dict, Optional

import zstandard

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared import data_catalog as dc  # noqa: E402
from shared.data_manifest import PART_LIMIT, parse_version  # noqa: E402
from shared.index_package import part_entries, split_file  # noqa: E402
from version import APP_VERSION  # noqa: E402

TAG = 'data-latest'
LEGACY = 'sidecar-versions.json'
LEGACY_NAMES = ('pgp.db', 'fjms_enrichment.db', 'nli_crossref.db', 'fgp_transcriptions.db')
DOWNLOAD = "https://github.com/gershuni/GenizahSearch/releases/download/"


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def compress_zstd(src: str, dst: str, level: int) -> None:
    cctx = zstandard.ZstdCompressor(level=level, write_checksum=True, threads=-1)
    with open(src, 'rb') as fin, open(dst, 'wb') as fout:
        cctx.copy_stream(fin, fout, size=os.path.getsize(src))


def find_sidecar(root: str, spec: dc.ArtifactSpec) -> Optional[str]:
    for cand in (os.path.join(root, spec.subdir, spec.name), os.path.join(root, spec.name)):
        if os.path.isfile(cand):
            return cand
    return None


def read_previous(path: Optional[str]) -> dict:
    """The previous list (from its signed envelope or a plain list file), or an empty one."""
    if not path:
        return {'sequence': 0, 'artifacts': {}}
    with open(path, 'rb') as f:
        data = json.loads(f.read().decode('utf-8'))
    if 'manifest_b64' in data:
        data = json.loads(base64.b64decode(data['manifest_b64']).decode('utf-8'))
    return data


def asset_stem(spec: dc.ArtifactSpec, version: str) -> str:
    stem, ext = os.path.splitext(spec.name)
    return f"{stem}-{version}{ext}"


def build(sidecars: str, out: str, *, previous: Optional[str] = None, sequence: Optional[int] = None,
          versions: Optional[Dict[str, str]] = None, compress: str = 'zstd', level: int = 19,
          app: Optional[str] = None, tag: str = TAG, corpus: Optional[str] = None,
          corpus_version: Optional[str] = None, log=print) -> str:
    """Write the list, its assets and the legacy file into ``out``; returns the list's path."""
    versions = versions or {}
    app = app if app is not None else f">={APP_VERSION}"
    os.makedirs(out, exist_ok=True)
    prev = read_previous(previous)
    seq = sequence if sequence is not None else int(prev.get('sequence', 0)) + 1
    if seq <= int(prev.get('sequence', 0)):
        raise ValueError(f"sequence {seq} is not above the previous list's {prev.get('sequence')}")
    artifacts = dict(prev.get('artifacts') or {})
    legacy = {}
    for spec in dc.SPECS:
        if spec.kind != dc.SQLITE:
            continue
        path = find_sidecar(sidecars, spec)
        if path is None:
            continue
        status, file_ver, detail = dc.check_sqlite_file(path, spec, deep=True)
        if status != dc.INSTALLED:
            raise ValueError(f"{spec.name}: {status}: {detail}")
        version = versions.get(spec.name) or file_ver
        if not version or parse_version(version) is None:
            raise ValueError(f"{spec.name}: no readable version in the file; give --version {spec.name}=X.Y.Z")
        size, sha = os.path.getsize(path), sha256_file(path)
        stem = asset_stem(spec, version)
        if compress == 'zstd':
            packed = os.path.join(out, stem + '.zst')
            compress_zstd(path, packed, level)
        else:
            packed = os.path.join(out, stem)
            shutil.copyfile(path, packed)
        files = split_file(packed, PART_LIMIT)
        artifacts[spec.name] = {'kind': dc.SQLITE, 'version': version, 'dir': spec.subdir, 'app': app,
                                'compression': compress, 'bytes': size, 'sha256': sha,
                                'parts': part_entries(files, tag)}
        log(f"{spec.name} {version}: {size:,} bytes -> {sum(os.path.getsize(f) for f in files):,} in "
            f"{len(files)} part(s)")
        if spec.name in LEGACY_NAMES and size <= PART_LIMIT:
            raw = os.path.join(out, stem)
            if not os.path.exists(raw):
                shutil.copyfile(path, raw)
            legacy[spec.name] = {'version': version, 'size_mb': round(size / (1024 * 1024), 1),
                                 'url': f"{DOWNLOAD}{tag}/{stem}", 'sha256': sha, 'bytes': size}
    if corpus:
        if not corpus_version or parse_version(corpus_version) is None:
            raise ValueError("the corpus needs --corpus-version X.Y.Z")
        size, sha = os.path.getsize(corpus), sha256_file(corpus)
        packed = os.path.join(out, f"Transcriptions-{corpus_version}.txt.zst")
        compress_zstd(corpus, packed, level)
        files = split_file(packed, PART_LIMIT)
        artifacts[dc.CORPUS_NAME] = {'kind': dc.FILE, 'version': corpus_version, 'dir': 'corpus', 'app': app,
                                     'compression': 'zstd', 'bytes': size, 'sha256': sha,
                                     'parts': part_entries(files, tag),
                                     'attribution': {'license': 'CC BY 4.0',
                                                     'url': 'https://doi.org/10.5281/zenodo.17734473'}}
        log(f"{dc.CORPUS_NAME} {corpus_version}: {size:,} bytes -> {sum(os.path.getsize(f) for f in files):,}")
    manifest = {'format': 2, 'sequence': seq,
                'created': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
                'artifacts': artifacts}
    path = os.path.join(out, f"manifest-{seq:08d}.json")
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(manifest, f, indent=1, sort_keys=True)
        f.write('\n')
    if legacy:
        with open(os.path.join(out, LEGACY), 'w', encoding='utf-8') as f:
            json.dump(legacy, f, indent=1, sort_keys=True)
            f.write('\n')
    log(f"List {seq} written to {path}. Next: python scripts/sign_data_manifest.py --manifest {path} --key ...")
    return path


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--sidecars', required=True)
    ap.add_argument('--out', required=True)
    ap.add_argument('--previous', help="the last published signed list (or its plain list)")
    ap.add_argument('--sequence', type=int)
    ap.add_argument('--version', action='append', default=[], metavar='NAME=VER')
    ap.add_argument('--compress', choices=('zstd', 'none'), default='zstd')
    ap.add_argument('--level', type=int, default=19)
    ap.add_argument('--app', help='the app versions the new entries fit (PEP 440; default >= this version)')
    ap.add_argument('--tag', default=TAG, help='the release the assets go to (a test prerelease for a hand test)')
    ap.add_argument('--corpus', help='Transcriptions.txt, offered as a download for the local index build')
    ap.add_argument('--corpus-version', help="the corpus's version (e.g. its Zenodo version)")
    args = ap.parse_args(argv)
    versions = dict(v.split('=', 1) for v in args.version)
    try:
        build(args.sidecars, args.out, previous=args.previous, sequence=args.sequence, versions=versions,
              compress=args.compress, level=args.level, app=args.app, tag=args.tag, corpus=args.corpus,
              corpus_version=args.corpus_version)
    except ValueError as e:
        print("REFUSED:", e)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
