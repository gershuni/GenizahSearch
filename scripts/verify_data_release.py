# -*- coding: utf-8 -*-
"""Check a published research-data release the way the app reads it.

    python scripts/verify_data_release.py                # data-latest on GitHub, through gh
    python scripts/verify_data_release.py --deep         # also download and hash assets with no digest

It picks the generation exactly as the app does (``shared/data_manifest.py::select_generation``),
verifies its signatures with the keys pinned in this checkout, checks the sequence against the
shipped floor, then checks every part the list names: present in its release, fully uploaded, of
the listed size and, from the asset's ``digest`` in the releases API, of the listed SHA-256 (with
``--deep`` an asset without a digest is downloaded and hashed). Every asset the legacy
``sidecar-versions.json`` names is checked the same way. Exit 0 when nothing is wrong.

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


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--deep', action='store_true', help='download and hash assets GitHub gives no digest for')
    ap.add_argument('--tag', default=TAG)
    args = ap.parse_args(argv)
    problems = verify(GhClient(), deep=args.deep, tag=args.tag)
    for p in problems:
        print("PROBLEM:", p)
    print("OK: the release reads cleanly" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main())
