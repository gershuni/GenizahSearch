# -*- coding: utf-8 -*-
"""Check a published research-data release the way the app reads it.

    python scripts/verify_data_release.py                # data-latest on GitHub, through gh
    python scripts/verify_data_release.py --deep         # also download and hash assets with no digest
    python scripts/verify_data_release.py --offline [<out>]   # the offline data pack of the newest list

It picks the generation exactly as the app does (``shared/data_manifest.py::select_generation``),
verifies its signatures with the keys pinned in this checkout, checks the sequence against the
shipped floor, then checks every part the list names: present in its release, fully uploaded, of
the listed size and, from the asset's ``digest`` in the releases API, of the listed SHA-256 (with
``--deep`` an asset without a digest is downloaded and hashed). Every asset the legacy
``sidecar-versions.json`` names is checked the same way. Exit 0 when nothing is wrong.

``--offline`` checks the offline data pack of the newest list instead (``offline-<seq>``,
``scripts/build_offline_pack.py``): the release is there; every asset is a pack file of that
sequence, fully uploaded; each set's files ``1of<n>`` to ``<n>of<n>`` are all there, and the index
and the recommended databases have a set; with the folder ``build_offline_pack.py`` wrote, every
file in it is published with the same size and SHA-256 (from the asset's ``digest``, or hashed
with ``--deep``).

Nothing is changed on the release.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import List, Optional

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.data_release_client import GhClient, asset_location, digest_hex  # noqa: E402
from shared import data_manifest, data_signing  # noqa: E402

TAG = 'data-latest'
LEGACY = 'sidecar-versions.json'


def referenced_assets(manifest: dict) -> List[dict]:
    """Every part the list names: ``{'tag', 'name', 'bytes', 'sha256'}``."""
    out = []
    for entry in (manifest.get('artifacts') or {}).values():
        for p in (entry.get('parts') or []) if isinstance(entry, dict) else []:
            loc = asset_location(p.get('url', ''))
            if loc:
                out.append({'tag': loc[0], 'name': loc[1], 'bytes': p.get('bytes'),
                            'sha256': str(p.get('sha256') or '').lower()})
    return out


def legacy_assets(legacy: dict) -> List[dict]:
    """Every raw database the legacy ``sidecar-versions.json`` names."""
    out = []
    for entry in (legacy or {}).values():
        loc = asset_location(entry.get('url', '')) if isinstance(entry, dict) else None
        if loc:
            out.append({'tag': loc[0], 'name': loc[1], 'bytes': entry.get('bytes'),
                        'sha256': str(entry.get('sha256') or '').lower()})
    return out


def check_asset(client, want: dict, listing: dict, deep: bool) -> Optional[str]:
    """The problem with one named asset, or None."""
    a = listing.get(want['name'])
    where = f"{want['tag']}/{want['name']}"
    if a is None:
        return f"{where}: missing"
    if a.get('state') != 'uploaded':
        return f"{where}: not fully uploaded (state {a.get('state')})"
    if want.get('bytes') is not None and a.get('size') != want['bytes']:
        return f"{where}: {a.get('size')} bytes, the list says {want['bytes']}"
    if want.get('sha256'):
        got = digest_hex(a)
        if got is None:
            if not deep:
                return f"{where}: GitHub gives no digest; run with --deep to hash it"
            got = client.sha256_of(a['url'])
        if got != want['sha256']:
            return f"{where}: SHA-256 differs from the list"
    return None


def verify(client, *, keys=None, revoked=None, shipped_floor: Optional[int] = None, deep: bool = False,
           tag: str = TAG) -> List[str]:
    """Every problem with the published release; empty when the app would read it cleanly."""
    from shared.data_signing_keys import MIN_MANIFEST_SEQUENCE
    floor = MIN_MANIFEST_SEQUENCE if shipped_floor is None else shipped_floor
    problems = []
    listing = {a['name']: a for a in client.list_assets(tag)}
    api_like = [{'name': a['name'], 'state': a['state'], 'browser_download_url': a['url']}
                for a in listing.values()]
    chosen = data_manifest.select_generation(api_like)
    if chosen is None:
        return [f"{tag}: no fully uploaded signed list"]
    seq, url = chosen
    try:
        body, key_id = data_signing.verify_envelope(client.download(url), keys, revoked)
    except data_signing.VerificationError as e:
        return [f"{data_signing.envelope_name(seq)}: {e}"]
    manifest = json.loads(body.decode('utf-8'))
    if manifest.get('sequence') != seq:
        problems.append(f"the list says sequence {manifest.get('sequence')} but is named {seq}")
    if seq < floor:
        problems.append(f"sequence {seq} is below this checkout's floor {floor}")
    listings = {tag: listing}
    named = referenced_assets(manifest)
    legacy = listing.get(LEGACY)
    if legacy is not None:
        try:
            named += legacy_assets(json.loads(client.download(legacy['url']).decode('utf-8')))
        except ValueError as e:
            problems.append(f"{LEGACY}: not readable: {e}")
    for want in named:
        if want['tag'] not in listings:
            listings[want['tag']] = {a['name']: a for a in client.list_assets(want['tag'])}
        problem = check_asset(client, want, listings[want['tag']], deep)
        if problem:
            problems.append(problem)
    return problems


#: The sets a first run on a computer that never goes online needs (the index and the
#: recommended databases); the others are optional.
OFFLINE_REQUIRED = ('index', 'databases')


def newest_sequence(client, tag: str = TAG) -> Optional[int]:
    listing = [{'name': a['name'], 'state': a['state'], 'browser_download_url': a['url']}
               for a in client.list_assets(tag)]
    chosen = data_manifest.select_generation(listing)
    return chosen[0] if chosen else None


def pack_series_problems(names, sequence: int, required=OFFLINE_REQUIRED) -> List[str]:
    """What a set of pack file names lacks: a file of another sequence or not a pack, a set
    without all its ``k of n`` files, a required set absent."""
    from shared import offline_pack
    from scripts.data_release_client import INSTALLER_RE
    problems, sets = [], {}
    for name in sorted(names):
        if INSTALLER_RE.match(name):
            continue                      # the installer beside the pack (publish_data_release --installer)
        m = offline_pack.PACK_RE.match(name)
        if m is None or int(m.group('seq')) != sequence:
            problems.append(f"{name}: not a pack file of list {sequence}")
            continue
        n = int(m.group('n') or 1)
        sets.setdefault(m.group('set'), {}).setdefault(n, set()).add(int(m.group('k') or 1))
    for set_name, series in sorted(sets.items()):
        if len(series) != 1:
            problems.append(f"the {set_name} set is split two ways ({', '.join(f'of {n}' for n in sorted(series))})")
            continue
        (n, ks), = series.items()
        missing = sorted(set(range(1, n + 1)) - ks)
        if missing:
            problems.append(f"the {set_name} set lacks file(s) {', '.join(f'{k}of{n}' for k in missing)}")
    for set_name in required:
        if set_name not in sets:
            problems.append(f"no {set_name} set for list {sequence}")
    return problems


def verify_offline(client, *, out: Optional[str] = None, deep: bool = False, tag: str = TAG,
                   sequence: Optional[int] = None) -> List[str]:
    """Every problem with the offline data pack of ``sequence`` (default: the newest list on
    ``tag``); empty when a computer that never goes online could install from it."""
    from shared import offline_pack
    seq = sequence if sequence is not None else newest_sequence(client, tag)
    if seq is None:
        return [f"{tag}: no fully uploaded signed list"]
    off = offline_pack.offline_tag(seq)
    if not client.release_exists(off):
        return [f"{off}: missing (python scripts/build_offline_pack.py ..., then "
                f"python scripts/publish_data_release.py --offline <out>)"]
    listing = {a['name']: a for a in client.list_assets(off)}
    problems = [f"{off}/{n}: not fully uploaded (state {a.get('state')})"
                for n, a in sorted(listing.items()) if a.get('state') != 'uploaded']
    problems += [f"{off}: {p}" for p in pack_series_problems(listing, seq)]
    problems += installer_problems(client, off, listing, deep)
    if out:
        for name in sorted(n for n in os.listdir(out) if offline_pack.PACK_RE.match(n)):
            path = os.path.join(out, name)
            want = {'tag': off, 'name': name, 'bytes': os.path.getsize(path), 'sha256': _sha256_file(path)}
            problem = check_asset(client, want, listing, deep)
            if problem:
                problems.append(problem)
    return problems


def installer_problems(client, off: str, listing: dict, deep: bool = False) -> List[str]:
    """An installer on the offline release ``off`` must be the one its program release
    ``v<version>`` publishes: the same size and SHA-256."""
    from scripts.data_release_client import INSTALLER_RE, digest_hex, program_tag
    problems = []
    for name, a in sorted(listing.items()):
        m = INSTALLER_RE.match(name)
        if m is None:
            continue
        program = program_tag(m.group('version'))
        published = ({x['name']: x for x in client.list_assets(program)}.get(name)
                     if client.release_exists(program) else None)
        if published is None:
            problems.append(f"{off}/{name}: {program} does not publish this installer")
            continue
        ours, theirs = digest_hex(a), digest_hex(published)
        if (ours is None or theirs is None) and deep:
            ours, theirs = client.sha256_of(a['url']), client.sha256_of(published['url'])
        if a.get('size') != published.get('size') or ours is None or ours != theirs:
            problems.append(f"{off}/{name}: not the installer {program} publishes"
                            + ("" if ours and theirs else " (no digest to compare: --deep)"))
    return problems


def _sha256_file(path: str) -> str:
    import hashlib
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--deep', action='store_true', help='download and hash assets GitHub gives no digest for')
    ap.add_argument('--tag', default=TAG)
    ap.add_argument('--offline', nargs='?', const='', metavar='OUT',
                    help="the offline data pack of the newest list (offline-<seq>); with the folder "
                         "build_offline_pack.py wrote, each file's size and SHA-256 too")
    args = ap.parse_args(argv)
    if args.offline is not None:
        problems = verify_offline(GhClient(), out=args.offline or None, deep=args.deep, tag=args.tag)
    else:
        problems = verify(GhClient(), deep=args.deep, tag=args.tag)
    for p in problems:
        print("PROBLEM:", p)
    print("OK: the release reads cleanly" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main())
