# -*- coding: utf-8 -*-
"""Publish one signed generation of the research data, in an order no reader can catch half-done.

    python scripts/publish_data_release.py --dir <out dir of build_data_manifest + sign_data_manifest>
    python scripts/publish_data_release.py --dir <dir> --prune     # afterwards, once verified

Run on the publisher's machine with ``gh`` signed in (``publish_data_release.ps1`` wraps it).
``--dir`` holds the signed list ``data-manifest-<seq>.signed.json``, every asset it names (under
the asset's own name) and the legacy ``sidecar-versions.json`` with the raw databases it names.

Each step reads the release's asset list first, so running it again after an interruption does
only what is left:

1. every part the list (and the legacy file) names: an asset already there, fully uploaded, of
   the expected size AND the expected SHA-256 (the asset's ``digest`` from the releases API when
   GitHub gives one, else downloaded and hashed) is skipped; one of the same name with another
   size or hash stops the script (a versioned name never changes content: a SQLite file can
   change without changing size); an upload that never finished is deleted and redone. An
   index's parts go to their own release (``index-<version>``), created when missing;
2. the signed list, only once every asset it names is there; a list of the same name with other
   content stops the script (a sequence is never reused);
3. the legacy ``sidecar-versions.json``, replaced (GitHub: delete, then upload; older apps see
   a 404 for a moment and report a failed check);
4. ``--prune``, only after ``scripts/verify_data_release.py`` passes against the release as now
   published: the lists older than the newest two, and the data assets and index releases named
   by neither of the newest two lists nor by the published legacy file, are deleted.

A reader therefore sees the old generation (before step 2), the new one (after), or for a moment
"unavailable"; never a list without its signature or a list naming a missing file.

Nothing is uploaded from a development container: this is the publisher's tool.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import sys
from typing import List

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.data_release_client import GhClient, digest_hex  # noqa: E402
from scripts.verify_data_release import LEGACY, TAG, legacy_assets, referenced_assets, verify  # noqa: E402
from shared import data_signing  # noqa: E402


class PublishRefused(Exception):
    """A step would change content a published name already has."""


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def find_envelope(folder: str) -> str:
    names = sorted(n for n in os.listdir(folder) if data_signing.envelope_sequence(n) is not None)
    if len(names) != 1:
        raise PublishRefused(f"{folder} must hold exactly one signed list, not {names or 'none'}")
    return os.path.join(folder, names[0])


def _present_matches(client, asset: dict, size: int, sha: str) -> bool:
    """True when the asset already holds exactly this content; PublishRefused when it holds
    other content under the same name."""
    if asset.get('size') != size:
        raise PublishRefused(f"{asset['name']} is published with {asset.get('size')} bytes, not {size}: "
                             f"a versioned name never changes content")
    got = digest_hex(asset) or client.sha256_of(asset['url'])
    if got != sha:
        raise PublishRefused(f"{asset['name']} is published with another SHA-256 at the same size: "
                             f"a versioned name never changes content")
    return True


def put_asset(client, tag: str, path: str, name: str, log=print) -> str:
    """Upload ``path`` as ``name`` unless the release already has exactly it. Returns what it did."""
    size, sha = os.path.getsize(path), _sha256_file(path)
    listing = {a['name']: a for a in client.list_assets(tag)}
    a = listing.get(name)
    if a is not None and a.get('state') != 'uploaded':
        log(f"  {tag}/{name}: an upload that did not finish; deleting it")
        client.delete(tag, name)
        a = None
    if a is not None and _present_matches(client, a, size, sha):
        log(f"  {tag}/{name}: already published")
        return 'skipped'
    log(f"  {tag}/{name}: uploading {size:,} bytes")
    client.upload(tag, path, name)
    return 'uploaded'


def publish(client, folder: str, *, keys=None, revoked=None, tag: str = TAG, log=print) -> dict:
    """Steps 1-3. Returns what was uploaded and skipped."""
    env_path = find_envelope(folder)
    env_name = os.path.basename(env_path)
    with open(env_path, 'rb') as f:
        body, _key = data_signing.verify_envelope(f.read(), keys, revoked)   # never publish a list the app refuses
    manifest = json.loads(body.decode('utf-8'))
    named = referenced_assets(manifest)
    legacy_path = os.path.join(folder, LEGACY)
    legacy = None
    if os.path.isfile(legacy_path):
        with open(legacy_path, encoding='utf-8') as f:
            legacy = json.load(f)
        named += legacy_assets(legacy)
    done = {'uploaded': [], 'skipped': []}
    log("Step 1: the data assets")
    seen = set()
    for want in named:
        key = (want['tag'], want['name'])
        if key in seen:
            continue
        seen.add(key)
        path = os.path.join(folder, want['name'])
        if not os.path.isfile(path):
            raise PublishRefused(f"{want['name']} is named by the list but is not in {folder}")
        if want.get('bytes') is not None and os.path.getsize(path) != want['bytes']:
            raise PublishRefused(f"{want['name']} in {folder} does not have the size the list names")
        if want.get('sha256') and _sha256_file(path) != want['sha256']:
            raise PublishRefused(f"{want['name']} in {folder} does not have the SHA-256 the list names")
        client.ensure_release(want['tag'])
        done[put_asset(client, want['tag'], path, want['name'], log)].append(key)
    log("Step 2: the signed list")
    client.ensure_release(tag)
    done[put_asset(client, tag, env_path, env_name, log)].append((tag, env_name))
    if legacy is not None:
        log("Step 3: the legacy sidecar-versions.json")
        listing = {a['name']: a for a in client.list_assets(tag)}
        a = listing.get(LEGACY)
        sha = _sha256_file(legacy_path)
        if a is not None and a.get('state') == 'uploaded' and (digest_hex(a) or client.sha256_of(a['url'])) == sha:
            log(f"  {tag}/{LEGACY}: already published")
            done['skipped'].append((tag, LEGACY))
        else:
            if a is not None:
                client.delete(tag, LEGACY)
            client.upload(tag, legacy_path, LEGACY)
            done['uploaded'].append((tag, LEGACY))
    return done


def retention(client, keep: int = 2, tag: str = TAG) -> set:
    """``(tag, name)`` of everything the newest ``keep`` lists and the published legacy file name,
    plus those files themselves."""
    listing = {a['name']: a for a in client.list_assets(tag)}
    envs = sorted(((data_signing.envelope_sequence(n), n) for n in listing
                   if data_signing.envelope_sequence(n) is not None), reverse=True)[:keep]
    keep_set = {(tag, n) for _seq, n in envs}
    for _seq, n in envs:
        env = json.loads(client.download(listing[n]['url']).decode('utf-8'))
        manifest = json.loads(base64.b64decode(env['manifest_b64']).decode('utf-8'))
        keep_set |= {(w['tag'], w['name']) for w in referenced_assets(manifest)}
    if LEGACY in listing:
        keep_set.add((tag, LEGACY))
        legacy = json.loads(client.download(listing[LEGACY]['url']).decode('utf-8'))
        keep_set |= {(w['tag'], w['name']) for w in legacy_assets(legacy)}
    return keep_set


def prune(client, *, keys=None, revoked=None, shipped_floor=None, deep=False, tag: str = TAG,
          log=print) -> List[tuple]:
    """Step 4: delete what neither of the newest two lists nor the legacy file names. Refuses
    unless the release verifies first."""
    problems = verify(client, keys=keys, revoked=revoked, shipped_floor=shipped_floor, deep=deep, tag=tag)
    if problems:
        raise PublishRefused("not pruning: the release does not verify: " + "; ".join(problems))
    keep = retention(client, tag=tag)
    removed = []
    for a in client.list_assets(tag):
        if (tag, a['name']) not in keep:
            log(f"  deleting {tag}/{a['name']}")
            client.delete(tag, a['name'])
            removed.append((tag, a['name']))
    kept_tags = {t for t, _n in keep}
    for tag in client.list_tags():
        if tag and tag.startswith('index-') and tag not in kept_tags:
            log(f"  deleting the release {tag}")
            client.delete_release(tag)
            removed.append((tag, '*'))
    return removed


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--dir', required=True, help='the folder build_data_manifest.py and sign_data_manifest.py wrote')
    ap.add_argument('--prune', action='store_true', help='afterwards, delete what the newest two lists do not name')
    ap.add_argument('--deep', action='store_true', help='hash assets GitHub gives no digest for when verifying')
    ap.add_argument('--tag', default=TAG, help='the release holding the list (a test prerelease for a hand test)')
    args = ap.parse_args(argv)
    client = GhClient()
    try:
        publish(client, args.dir, tag=args.tag)
        if args.prune:
            prune(client, deep=args.deep, tag=args.tag)
    except PublishRefused as e:
        print("REFUSED:", e)
        return 2
    print("Published. Check it with: python scripts/verify_data_release.py")
    return 0


if __name__ == '__main__':
    sys.exit(main())

