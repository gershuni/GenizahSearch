# -*- coding: utf-8 -*-
"""Refuse a desktop build whose users could not get the research data it leaves out.

The installer carries the program and its core files. The research databases and the search
index reach a user only through the signed update list, online (decision 0013; the list itself:
decision 0012). Three checks, each naming every gap it finds:

    python scripts/check_thin_bundle.py --source   # GenizahSearchPro.spec, before Analysis
    python scripts/check_thin_bundle.py --dist     # build_app.bat after PyInstaller, and
                                                   # CompileScriptGenizah.iss before [Files]
    python scripts/check_thin_bundle.py --online   # the publisher's machine, before a release

``--source``
    ``shared/data_signing_keys.py`` pins at least two valid, non-revoked 32-byte Ed25519 public
    keys (a primary and an offline backup); ``MIN_MANIFEST_SEQUENCE`` is at least 1 and not
    below the newest published list (``tests/fixtures/data_manifest_latest.json``); the spec's
    literal ``datas`` names no research database. A build that fails this could never download
    anything, so the release that pins the keys is the first that passes it.
    ``GENIZAH_DEV_THIN_BUILD=1`` makes the spec build anyway, a test copy marked
    ``NOT_FOR_RELEASE.txt``, which ``--dist`` refuses.
``--dist [DIR]``
    ``dist/GenizahSearchPro`` (or DIR) holds the program and its core files (``libraries.csv``,
    also the root every service's lookup of a bundled copy walks up to; ``oxford_full_db.json``,
    ``ie_volume_map.json``, ``Help.html``, ``icon.ico``, ``shared/``), and no research database,
    ``vs_manifest.txt``, ``bodleian_master_index.csv`` or ``NOT_FOR_RELEASE.txt``. The installer
    script packages that folder whole and is often compiled by hand, so the built tree is what
    reaches users.
``--online [--release-url URL]``
    The published list, read as the app reads it (``shared/data_manifest.py::read_manifest`` with
    this checkout's keys, no state file): it verifies; its sequence is not below this build's
    floor; every recommended artifact is offered to this version (``offers``: present, usable,
    its ``app`` range includes ``version.APP_VERSION``); the search index's build record fits
    this checkout (``shared/index_provenance.py::compat_problems``); the offline data pack of that
    list is published (the prerelease ``offline-<seq>``, ``scripts/build_offline_pack.py``) with
    every file of its index and recommended-databases sets, so a computer that never goes online
    can be set up too. ``--release-url`` reads another release of this repository (a
    ``data-test`` prerelease for the hand test); the pack release is looked up beside it.

Exit codes: 0 fit, 1 refused.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import sys
from typing import Iterable, List, Optional
from urllib.parse import urlparse

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared import data_catalog as dc  # noqa: E402

SPEC = os.path.join(REPO_ROOT, 'GenizahSearchPro.spec')
PUBLISHED = os.path.join(REPO_ROOT, 'tests', 'fixtures', 'data_manifest_latest.json')
DIST = os.path.join(REPO_ROOT, 'dist', 'GenizahSearchPro')
EXE = 'GenizahSearchPro.exe'
DEV_MARKER = 'NOT_FOR_RELEASE.txt'
DEV_SWITCH = 'GENIZAH_DEV_THIN_BUILD'
INDEX_NAME = 'main-index'
#: A primary key and an offline backup (decision 0012).
KEYS_NEEDED = 2
#: The program's core files. ``libraries.csv`` is the catalogue and also the marker every
#: service's lookup of a bundled copy walks up to (decision 0008), so it stays.
CORE = ('libraries.csv', 'oxford_full_db.json', 'ie_volume_map.json', 'Help.html', 'icon.ico', 'shared')
#: Besides every file of the data catalogue, these left the bundle: the visual-similarity
#: manifest (nothing reads what it stamps) and the Bodleian index (nothing reads it).
ALSO_LEFT = ('vs_manifest.txt', 'bodleian_master_index.csv')
RELEASES_API = 'https://api.github.com/repos/gershuni/GenizahSearch/releases/'


def research_files() -> frozenset:
    """Every file the data catalogue lists (``shared/data_catalog.py::SPECS``; the indexes are
    folders that were never bundled)."""
    return frozenset(s.filename for s in dc.SPECS if s.kind not in dc.INDEX_KINDS)


def left_the_bundle() -> frozenset:
    return research_files() | frozenset(ALSO_LEFT)


def recommended(spec) -> bool:
    """Whether a first run downloads ``spec``: the catalogue's own ``recommended`` where it has
    one, else the first run's set: the index and every database, except visual similarity (the
    corpus and visual similarity are one click in the Data Manager)."""
    default = spec.kind != dc.FILE and spec.name != 'visual_similarity.db'
    return bool(getattr(spec, 'recommended', default))


# ── --source ────────────────────────────────────────────────────────


def spec_datas(path: str = SPEC) -> List[str]:
    """The source path of every entry of the spec's literal ``datas`` list."""
    with open(path, encoding='utf-8') as f:
        tree = ast.parse(f.read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.List) and \
                any(isinstance(t, ast.Name) and t.id == 'datas' for t in node.targets):
            return [ast.literal_eval(e)[0] for e in node.value.elts if isinstance(e, ast.Tuple)]
    raise ValueError(f"{path} assigns no literal datas list")


def published_sequence(path: str = PUBLISHED) -> int:
    with open(path, encoding='utf-8') as f:
        return int(json.load(f)['sequence'])


def key_problems(keys, revoked: Iterable[str]) -> List[str]:
    from shared.data_signing import load_public_key
    revoked = frozenset(revoked)
    usable, problems, skipped = [], [], []
    for key_id, b64 in sorted(keys.items()):
        if key_id in revoked:
            skipped.append(f"{key_id} (revoked)")
            continue
        try:
            load_public_key(b64)
        except Exception as e:                                       # noqa: BLE001
            problems.append(f"key {key_id!r} is not a 32-byte Ed25519 public key: {e}")
            skipped.append(f"{key_id} (unreadable)")
            continue
        usable.append(key_id)
    if len(usable) < KEYS_NEEDED:
        also = f" (not counted: {', '.join(skipped)})" if skipped else ''
        problems.append(
            f"{len(usable)} usable signing key(s) pinned in shared/data_signing_keys.py{also}; a release "
            f"pins {KEYS_NEEDED}, a primary and an offline backup (python scripts/data_signing_keygen.py, "
            "on the publisher's machine)")
    return problems


def source_problems(*, keys=None, revoked=None, floor: Optional[int] = None,
                    published: Optional[int] = None, spec: str = SPEC) -> List[str]:
    """Why this checkout must not be built into a release installer (empty: it may). The
    defaults are this checkout's pinned keys, floor and published-list fixture."""
    from shared import data_signing_keys as pinned
    keys = pinned.KEYS if keys is None else keys
    revoked = pinned.REVOKED if revoked is None else revoked
    floor = pinned.MIN_MANIFEST_SEQUENCE if floor is None else floor
    published = published_sequence() if published is None else published
    problems = key_problems(keys, revoked)
    if floor < 1:
        problems.append(f"MIN_MANIFEST_SEQUENCE is {floor}: a release raises it to the newest published "
                        "list (scripts/sign_data_manifest.py --write-floor)")
    elif floor < published:
        problems.append(f"MIN_MANIFEST_SEQUENCE is {floor}, below the newest published list ({published}, "
                        "tests/fixtures/data_manifest_latest.json)")
    left = left_the_bundle()
    for source in spec_datas(spec):
        name = os.path.basename(source.replace('\\', '/'))
        if name in left:
            problems.append(f"GenizahSearchPro.spec bundles {source}: the installer carries no research "
                            "data (it comes through the signed update list)")
    return problems


# ── --dist ──────────────────────────────────────────────────────────


def dist_problems(root: str = DIST) -> List[str]:
    """Why the built tree at ``root`` must not become an installer (empty: it may)."""
    if not os.path.isdir(root):
        return [f"no built program at {root}: run build_app.bat"]
    problems = []
    if not os.path.isfile(os.path.join(root, EXE)):
        problems.append(f"{EXE} is missing")
    bases = (os.path.join(root, '_internal'), root)
    for name in CORE:
        if not any(os.path.exists(os.path.join(base, name)) for base in bases):
            problems.append(f"the core file {name} is missing")
    refused = {n.lower(): n for n in left_the_bundle()}
    for folder, dirs, files in os.walk(root):
        dirs.sort()
        for name in sorted(files):
            rel = os.path.relpath(os.path.join(folder, name), root)
            if name.lower() == DEV_MARKER.lower():
                problems.append(f"{rel}: a {DEV_SWITCH}=1 test copy, not for release; build again without it")
            elif name.lower() in refused:
                problems.append(f"{rel}: research data the installer no longer carries (a stale dist from "
                                "an earlier build? delete dist and build again)")
    return problems


# ── --online ────────────────────────────────────────────────────────


def release_url_allowed(url: str) -> bool:
    """Only this repository's releases API, as the app's GENIZAH_DATA_RELEASE_URL."""
    p = urlparse(url or '')
    return p.scheme == 'https' and f"{p.scheme}://{p.hostname}{p.path}".startswith(RELEASES_API)


def online_problems(get=None, *, release_url: Optional[str] = None, keys=None, revoked=None,
                    floor: Optional[int] = None, app_version: Optional[str] = None) -> List[str]:
    """Where the published list falls short of what this build's first run needs (empty: it does
    not). ``keys``, ``revoked``, ``floor`` and ``app_version`` default to this checkout's."""
    from shared import data_manifest as dm
    from shared import data_signing_keys as pinned
    if app_version is None:
        from version import APP_VERSION as app_version
    floor = pinned.MIN_MANIFEST_SEQUENCE if floor is None else floor
    result = dm.read_manifest(get, release_url=release_url or dm.RELEASE_API, keys=keys, revoked=revoked)
    if result.status != dm.VERIFIED:
        return [f"the published list cannot be used ({result.status}): {result.detail}"]
    problems = []
    if result.sequence < floor:
        problems.append(f"the published list is {result.sequence}, below this build's floor "
                        f"(MIN_MANIFEST_SEQUENCE {floor}): the app would refuse it")
    reasons = {}
    offered = dm.offers(result.manifest, app_version, problems=reasons)
    for spec in dc.SPECS:
        if recommended(spec) and spec.name not in offered:
            why = reasons.get(spec.name) or f"not in list {result.sequence}"
            problems.append(f"{spec.name} (downloaded at a first run): {why}")
    index = offered.get(INDEX_NAME)
    if index is not None:
        from shared.index_provenance import compat_problems
        for problem in compat_problems(index.extra.get('provenance') or {}):
            problems.append(f"{INDEX_NAME} {index.version}: its build record does not fit this checkout: {problem}")
    problems += offline_problems(get, result.sequence, release_url or dm.RELEASE_API)
    return problems


def offline_release_url(release_url: str, sequence: int) -> str:
    """The releases-API address of the offline pack of ``sequence``, beside ``release_url``."""
    from shared.offline_pack import offline_tag
    return release_url.rsplit('/tags/', 1)[0] + '/tags/' + offline_tag(sequence)


def offline_problems(get, sequence: int, release_url: str) -> List[str]:
    """What the published offline data pack of ``sequence`` lacks for a first run on a computer
    that never goes online (the prerelease ``offline-<seq>``: every file of the index and the
    recommended databases' sets, fully uploaded)."""
    from scripts.verify_data_release import pack_series_problems
    from shared import data_http
    from shared.offline_pack import offline_tag
    url = offline_release_url(release_url, sequence)
    try:
        resp = (get or data_http.get)(url, timeout=10, headers={'Accept': 'application/vnd.github+json'})
    except Exception as e:                                           # noqa: BLE001
        return [f"the offline data pack release {offline_tag(sequence)} could not be looked up: {e}"]
    if resp.status_code == 404:
        return [f"the offline data pack of list {sequence} is not published ({offline_tag(sequence)}): "
                "python scripts/build_offline_pack.py, then python scripts/publish_data_release.py --offline <out>"]
    if resp.status_code != 200:
        return [f"the offline data pack release {offline_tag(sequence)} lookup returned HTTP {resp.status_code}"]
    try:
        assets = resp.json().get('assets') or []
    except Exception as e:                                           # noqa: BLE001
        return [f"the offline data pack release {offline_tag(sequence)} answer is unreadable: {e}"]
    names = [a.get('name', '') for a in assets if isinstance(a, dict) and a.get('state', 'uploaded') == 'uploaded']
    return [f"the offline data pack {offline_tag(sequence)}: {p}" for p in pack_series_problems(names, sequence)]


# ── The command ─────────────────────────────────────────────────────


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--source', action='store_true',
                      help='this checkout: two pinned keys, the floor, no research database in the spec')
    mode.add_argument('--dist', nargs='?', const=DIST, metavar='DIR',
                      help=f'the built tree (default {DIST}): the core files, no research data')
    mode.add_argument('--online', action='store_true',
                      help='the published list fits this build (network; the publisher, before a release)')
    ap.add_argument('--release-url', help=f"with --online: another release of this repository ({RELEASES_API}...)")
    args = ap.parse_args(argv)
    if args.release_url and not args.online:
        ap.error('--release-url goes with --online')
    if args.release_url and not release_url_allowed(args.release_url):
        ap.error(f"--release-url must be this repository's releases API ({RELEASES_API}...)")
    if args.source:
        what, problems = 'this checkout is not ready for a release build', source_problems()
    elif args.dist:
        what, problems = f'{args.dist} is not a release build without research data', dist_problems(args.dist)
    else:
        what, problems = "the published list does not serve this version's first run", \
            online_problems(release_url=args.release_url)
    if problems:
        print(f"REFUSED -- {what}:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        if args.source:
            print(f"(To test the screens of an install without data: {DEV_SWITCH}=1 builds a copy marked "
                  f"{DEV_MARKER}, which is never released.)", file=sys.stderr)
        return 1
    print("OK: " + ('ready for a release build' if args.source else
                    'the built tree carries the core files and no research data' if args.dist else
                    "the published list serves this version's first run"))
    return 0


if __name__ == '__main__':
    sys.exit(main())
