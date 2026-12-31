# -*- coding: utf-8 -*-
"""Build the next research-data update list and its assets, ready to sign and publish.

    python scripts/build_data_manifest.py --sidecars D:\\release-data --out out\\ \\
        --previous out-last\\data-manifest-00000016.signed.json [--version libraries_translations.db=2026.12.1]

For every database ``shared/data_catalog.py`` lists that is found under ``--sidecars`` (as
``<dir>/<name>`` or ``<name>``):

* its WAL journal is checkpointed into it; a journal that stays non-empty (a program still has
  the file open) refuses it (``scripts/checkpoint_sidecars.py::checkpoint_one``);
* it must open and pass a full check by this checkout's reader (corrupt or incompatible: refused);
* its version is the one the app reads from the file (``--version NAME=VER`` for a file that
  carries none), and above the previous list's when the file is another one: an app takes only a
  newer version;
* it passes the gates the installer build ran while the installer carried the databases
  (:data:`GATES`; decision 0013): ``pgp.db`` the shipping check (no withheld translations,
  ``documents.doc_relation`` present), ``catalog_text.db`` and ``shelfmark_tree.db`` their
  verifiers, ``fgp_transcriptions.db`` its check at the version published;
* it is compressed with zstd (``--compress none`` to skip) to ``<stem>-<version>.db.zst`` and
  split into parts of at most 1,900 MiB (GitHub's limit is 2 GiB per asset);
* its entry names each part's size and SHA-256 and the installed file's size and SHA-256.

``--corpus Transcriptions.txt --corpus-version X`` adds the corpus (CC BY) as a download for the
local index build. The entries of the previous list for databases not given now are carried over unchanged, and the
sequence is the previous one plus one (``--sequence`` to set it). An entry's app range
(``app``, PEP 440) is ``--app`` when given, else the previous list's range for that artifact;
an artifact the previous list does not have needs ``--app`` (never "this checkout's version or
later": data published from a checkout already bumped to the next version would be refused by
the released app). The legacy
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
import importlib
import json
import os
import shutil
import sys
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

import zstandard

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared import data_catalog as dc  # noqa: E402
from shared.data_manifest import PART_LIMIT, is_newer, parse_version  # noqa: E402
from shared.export_utils import (  # noqa: E402
    DICTA_PAGES_ATTRIBUTION,
    MIDRASH_CORPUS_ATTRIBUTION,
    MIDRASH_LICENCE_NAME,
    MIDRASH_READINGS_ATTRIBUTION,
    WORD_PLACES_ATTRIBUTION,
)
from shared.index_package import part_entries, split_file  # noqa: E402

TAG = 'data-latest'
LEGACY = 'sidecar-versions.json'
LEGACY_NAMES = ('pgp.db', 'fjms_enrichment.db', 'nli_crossref.db', 'fgp_transcriptions.db')
DOWNLOAD = "https://github.com/gershuni/GenizahSearch/releases/download/"
MIDRASH_URL = 'https://doi.org/10.5281/zenodo.17734473'
#: The credit that goes with a database in the list, and so in the offline data pack's README.
ATTRIBUTIONS = {
    'readings.db': {'text': MIDRASH_READINGS_ATTRIBUTION.strip(), 'license': MIDRASH_LICENCE_NAME, 'url': MIDRASH_URL},
    'new_pages.db': {'text': DICTA_PAGES_ATTRIBUTION},
    'text_corrections.db': {'text': MIDRASH_CORPUS_ATTRIBUTION.strip(), 'license': MIDRASH_LICENCE_NAME,
                            'url': MIDRASH_URL},
    'word_positions.db': {'text': WORD_PLACES_ATTRIBUTION},
}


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


# ── The gates a database passes before it is published ──────────────


def _pgp_gate(path: str, version: str) -> List[str]:
    from scripts.check_shipping_sidecar import check_sidecar
    return check_sidecar(path)


@dataclass(frozen=True)
class ScriptGate:
    """A check script under ``scripts/``, run in this process through its ``main``: ``--db
    <file>`` and ``args`` (``{version}``: the version being published). Its reasons are printed
    by the script; a non-zero exit refuses the file."""
    script: str
    args: Tuple[str, ...]

    def __call__(self, path: str, version: str) -> List[str]:
        argv = ['--db', path] + [a.format(version=version) for a in self.args]
        how = f"scripts/{self.script}.py {' '.join(argv[2:])}"
        try:
            code = importlib.import_module(f"scripts.{self.script}").main(argv)
        except (Exception, SystemExit) as e:                         # noqa: BLE001
            return [f"{how} could not check it: {e!r}"]
        return [] if code == 0 else [f"refused by {how} (its reasons are printed above)"]


#: Beyond the reader's own check: the gates the installer build ran while it carried the
#: databases. They run here now that the databases reach users only through the list.
GATES = {
    'pgp.db': _pgp_gate,
    'catalog_text.db': ScriptGate('verify_catalog_text_sidecar', ('--rows-from-meta',)),
    'shelfmark_tree.db': ScriptGate('verify_shelfmark_tree_sidecar', ('--leaves-from-meta',)),
    'fgp_transcriptions.db': ScriptGate('check_fgp_sidecar', ('--version', '{version}', '--rows-from-meta')),
}


def checkpoint(spec: dc.ArtifactSpec, path: str) -> None:
    """Fold the file's WAL journal into it (what a reader of the file alone would miss)."""
    from scripts.checkpoint_sidecars import checkpoint_one
    if not checkpoint_one(path):
        raise ValueError(f"{spec.name}: its WAL journal is not empty after a checkpoint; close every "
                         "program that has the file open")


def app_ranges(names: List[str], previous: dict, app: Optional[str]) -> Dict[str, str]:
    """Each new entry's app range: ``app`` when given, else the previous list's for it."""
    if app is not None:
        return {name: app for name in names}
    before = previous.get('artifacts') or {}
    new = [name for name in names if name not in before]
    if new:
        raise ValueError(f"not in the previous list: {', '.join(new)}; give --app with the app versions "
                         "they fit (PEP 440, e.g. --app '>=11.7.0', or --app= for any version)")
    return {name: str(before[name].get('app', '')) for name in names}


def build(sidecars: str, out: str, *, previous: Optional[str] = None, sequence: Optional[int] = None,
          versions: Optional[Dict[str, str]] = None, compress: str = 'zstd', level: int = 19,
          app: Optional[str] = None, tag: str = TAG, corpus: Optional[str] = None,
          corpus_version: Optional[str] = None, log=print) -> str:
    """Write the list, its assets and the legacy file into ``out``; returns the list's path.
    ``app``: the app range of every entry built now; None keeps each one's previous range."""
    versions = versions or {}
    prev = read_previous(previous)
    seq = sequence if sequence is not None else int(prev.get('sequence', 0)) + 1
    if seq <= int(prev.get('sequence', 0)):
        raise ValueError(f"sequence {seq} is not above the previous list's {prev.get('sequence')}")
    found = [(spec, find_sidecar(sidecars, spec)) for spec in dc.SPECS if spec.kind == dc.SQLITE]
    found = [(spec, path) for spec, path in found if path is not None]
    ranges = app_ranges([spec.name for spec, _ in found] + ([dc.CORPUS_NAME] if corpus else []), prev, app)
    os.makedirs(out, exist_ok=True)
    artifacts = dict(prev.get('artifacts') or {})
    legacy = {}
    for spec, path in found:
        checkpoint(spec, path)
        status, file_ver, detail = dc.check_sqlite_file(path, spec, deep=True)
        if status != dc.INSTALLED:
            raise ValueError(f"{spec.name}: {status}: {detail}")
        version = versions.get(spec.name) or file_ver
        if not version or parse_version(version) is None:
            raise ValueError(f"{spec.name}: no readable version in the file; give --version {spec.name}=X.Y.Z")
        gate = GATES.get(spec.name)
        problems = gate(path, version) if gate else []
        if problems:
            raise ValueError(f"{spec.name}: not fit to publish: " + "; ".join(problems))
        size, sha = os.path.getsize(path), sha256_file(path)
        last = (prev.get('artifacts') or {}).get(spec.name) or {}
        if last and last.get('sha256') != sha and not is_newer(version, last.get('version')):
            raise ValueError(f"{spec.name}: another file than the previous list's, but its version {version} is not "
                             f"above {last.get('version')}, so no reader who has that one would get it")
        stem = asset_stem(spec, version)
        if compress == 'zstd':
            packed = os.path.join(out, stem + '.zst')
            compress_zstd(path, packed, level)
        else:
            packed = os.path.join(out, stem)
            shutil.copyfile(path, packed)
        files = split_file(packed, PART_LIMIT)
        artifacts[spec.name] = {'kind': dc.SQLITE, 'version': version, 'dir': spec.subdir,
                                'app': ranges[spec.name],
                                'compression': compress, 'bytes': size, 'sha256': sha,
                                'parts': part_entries(files, tag)}
        if spec.name in ATTRIBUTIONS:
            artifacts[spec.name]['attribution'] = ATTRIBUTIONS[spec.name]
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
        artifacts[dc.CORPUS_NAME] = {'kind': dc.FILE, 'version': corpus_version, 'dir': 'corpus',
                                     'app': ranges[dc.CORPUS_NAME],
                                     'compression': 'zstd', 'bytes': size, 'sha256': sha,
                                     'parts': part_entries(files, tag),
                                     'attribution': {'text': MIDRASH_CORPUS_ATTRIBUTION.strip(),
                                                     'license': MIDRASH_LICENCE_NAME,
                                                     'url': MIDRASH_URL}}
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
    ap.add_argument('--app', help="the app versions the entries built now fit (PEP 440, e.g. '>=11.7.0'; --app= "
                    "for any); default: each keeps the previous list's range; required for an artifact new to the list")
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
