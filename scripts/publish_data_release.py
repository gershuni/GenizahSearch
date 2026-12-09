# -*- coding: utf-8 -*-
"""Publish one signed generation of the research data, in an order no reader can catch half-done.

    python scripts/publish_data_release.py --dir <out dir of build_data_manifest + sign_data_manifest>
    python scripts/publish_data_release.py --dir <dir> --prune     # afterwards, once verified
    python scripts/publish_data_release.py --offline <out of build_offline_pack> [--prune]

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

``--offline <out>``, once the list is live: the offline data pack ``scripts/build_offline_pack.py``
wrote goes to the prerelease ``offline-<seq>`` (a prerelease, as every data release is, so it never
becomes ``/releases/latest``, which the app's own update check reads). It refuses unless every
file is a pack of one sequence and carries, byte for byte, the list published on ``data-latest``
under that sequence. Each file follows step 1's rule: skipped when published with the same size
and SHA-256, refused when published with other content. ``--prune`` then keeps the newest two
``offline-*`` releases, after ``verify_data_release.py --offline`` passes for this one.
``--installer <exe>`` puts the desktop installer on that release too, so that a computer without
internet finds everything on one page: only the file the program release ``v<version>`` publishes
under the same name, byte for byte (the release wrapper checked and froze it there), and an
installer of another version on the offline release is then deleted. Its notes say how to install
without internet (``offline_release_notes``) and name the installer.

Nothing is uploaded from a development container: this is the publisher's tool.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import sys
from typing import List, Optional

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.data_release_client import (  # noqa: E402
    INSTALLER_RE, GhClient, digest_hex, offline_release_notes, program_tag)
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


# ── The offline data pack ──────────────────────────────────────────

#: Offline pack releases kept by ``--prune``.
OFFLINE_KEEP = 2


def offline_files(folder: str):
    """``(sequence, [paths])`` of the pack files in ``folder``; PublishRefused unless there are
    some, all of one sequence."""
    from shared import offline_pack
    names = sorted(n for n in os.listdir(folder) if offline_pack.PACK_RE.match(n))
    if not names:
        raise PublishRefused(f"{folder} holds no offline data pack file (GenizahSearch-data-<seq>-<set>.zip)")
    seqs = {int(offline_pack.PACK_RE.match(n).group('seq')) for n in names}
    if len(seqs) != 1:
        raise PublishRefused(f"{folder} holds pack files of several lists ({', '.join(map(str, sorted(seqs)))})")
    return seqs.pop(), [os.path.join(folder, n) for n in names]


def released_installer(client, path: str) -> str:
    """The asset name of ``path``, an installer the program release of its version publishes
    byte for byte; PublishRefused otherwise (an offline page offers no other installer)."""
    name = os.path.basename(path)
    m = INSTALLER_RE.match(name)
    if m is None:
        raise PublishRefused(f"{name} is not an installer name (GenizahSearchPro_V<x.y.z>_Setup.exe)")
    program = program_tag(m.group('version'))
    if not client.release_exists(program):
        raise PublishRefused(f"{program} is not released: release the program (pubgate.release) before "
                             f"putting its installer beside the offline pack")
    published = {a['name']: a for a in client.list_assets(program)}.get(name)
    if published is None or published.get('state') != 'uploaded':
        raise PublishRefused(f"{program} does not publish {name}")
    size, sha = os.path.getsize(path), _sha256_file(path)
    if published.get('size') != size or (digest_hex(published) or client.sha256_of(published['url'])) != sha:
        raise PublishRefused(f"{name} is not the installer {program} publishes (size or SHA-256 differ)")
    return name


def publish_offline(client, folder: str, *, tag: str = TAG, installer: Optional[str] = None,
                    log=print) -> dict:
    """The pack files in ``folder`` to the prerelease ``offline-<seq>``, once the list they carry
    is the one published on ``tag``; with ``installer``, that installer too (``released_installer``)."""
    from shared import offline_pack
    seq, paths = offline_files(folder)
    installer_name = released_installer(client, installer) if installer else None
    env_name = data_signing.envelope_name(seq)
    listing = {a['name']: a for a in client.list_assets(tag)}
    live = listing.get(env_name)
    if live is None or live.get('state') != 'uploaded':
        raise PublishRefused(f"{tag}/{env_name} is not published: publish the list (--dir) before its offline pack")
    published = client.download(live['url'])
    for path in paths:
        try:
            pack = offline_pack.open_pack([path])
        except offline_pack.PackError as e:
            raise PublishRefused(str(e)) from e
        if pack.envelope != published:
            raise PublishRefused(f"{os.path.basename(path)} does not carry the list published as {tag}/{env_name}")
    off = offline_pack.offline_tag(seq)
    if installer_name is None and client.release_exists(off):
        # Republishing the pack alone keeps the installer the release already offers named.
        installer_name = next((a['name'] for a in client.list_assets(off)
                               if INSTALLER_RE.match(a['name'] or '') and a.get('state') == 'uploaded'), None)
    client.ensure_release(off, f"Offline data pack {seq}", notes=offline_release_notes(installer_name))
    done = {'uploaded': [], 'skipped': []}
    log(f"The offline data pack of list {seq}")
    for path in paths:
        name = os.path.basename(path)
        done[put_asset(client, off, path, name, log)].append((off, name))
    if installer:
        done[put_asset(client, off, installer, installer_name, log)].append((off, installer_name))
        for a in client.list_assets(off):
            if INSTALLER_RE.match(a['name'] or '') and a['name'] != installer_name:
                log(f"  {off}/{a['name']}: an older installer; deleting it")
                client.delete(off, a['name'])
    return done


def prune_offline(client, *, keep: int = OFFLINE_KEEP, log=print) -> List[str]:
    """Delete the ``offline-*`` releases older than the newest ``keep``."""
    from shared import offline_pack
    tags = []
    for tag in client.list_tags():
        rest = (tag or '')[len(offline_pack.OFFLINE_TAG_PREFIX):]
        if (tag or '').startswith(offline_pack.OFFLINE_TAG_PREFIX) and rest.isdigit():
            tags.append((int(rest), tag))
    removed = []
    for _seq, tag in sorted(tags, reverse=True)[keep:]:
        log(f"  deleting the release {tag}")
        client.delete_release(tag)
        removed.append(tag)
    return removed


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument('--dir', help='the folder build_data_manifest.py and sign_data_manifest.py wrote')
    what.add_argument('--offline', metavar='OUT', help='the folder build_offline_pack.py wrote: its files go to '
                      'the prerelease offline-<seq>')
    ap.add_argument('--installer', metavar='EXE', help='with --offline: also put this installer on the '
                    'offline release (only the file its program release v<version> publishes)')
    ap.add_argument('--prune', action='store_true', help='afterwards, delete what the newest two lists do not name '
                    '(with --offline: the offline-* releases but the newest two)')
    ap.add_argument('--deep', action='store_true', help='hash assets GitHub gives no digest for when verifying')
    ap.add_argument('--tag', default=TAG, help='the release holding the list (a test prerelease for a hand test)')
    args = ap.parse_args(argv)
    if args.installer and not args.offline:
        ap.error('--installer goes with --offline')
    client = GhClient()
    try:
        if args.offline:
            from scripts.verify_data_release import verify_offline
            publish_offline(client, args.offline, tag=args.tag, installer=args.installer)
            if args.prune:
                seq, _paths = offline_files(args.offline)
                problems = verify_offline(client, out=args.offline, deep=args.deep, tag=args.tag, sequence=seq)
                if problems:
                    raise PublishRefused("not pruning: the offline pack does not verify: " + "; ".join(problems))
                prune_offline(client)
            print("Published. Check it with: python scripts/verify_data_release.py --offline " + args.offline)
            return 0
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

