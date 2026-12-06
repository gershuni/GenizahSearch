# -*- coding: utf-8 -*-
"""Build the offline data pack of one published generation of the research data.

    python scripts/build_offline_pack.py --dir <the folder publish_data_release.py used> \\
        [--assets <folder> ...] --out <folder> [--sets index,databases,visual,corpus] [--measure]

For a computer that cannot reach GitHub (decision 0013; the format: ``shared/offline_pack.py``).
Each set -- ``index``, ``databases`` (the recommended ones), ``visual`` (the optional ones),
``corpus`` -- becomes one or more store-only zips, ``GenizahSearch-data-<seq>-<set>[-<k>of<n>].zip``,
of at most 2,000 MiB each (``PACK_LIMIT``), holding whole parts. Every file carries the signed list
byte for byte, its parts under their release asset names and a ``README.txt`` (English and
Hebrew: how to install, the set's files and the parts each holds, the CC BY attribution the list
carries for the index and the corpus). Members are sorted and carry one fixed timestamp, so a
second build of the same list gives the same bytes.

It refuses, naming each reason:

* unless ``--dir`` holds exactly one signed list, and it verifies against this checkout's pinned
  keys (the app's own function, ``data_manifest.accept_envelope``);
* a part of a chosen set found neither in ``--dir`` nor in an ``--assets`` folder. An entry carried
  over from an earlier list is not in ``--dir`` (``build_data_manifest.py`` writes only what it
  built); the message names the ``gh release download`` command that fetches it;
* a part whose size or SHA-256 differs from the list.

Parts go into files first-fit decreasing. Then a self-check opens every file with the importer's
own functions (``open_pack``, ``Pack.verify``, ``Pack.presence``): every artifact of a set must be
complete across that set's files, and no file above the limit.

``--measure`` prints each set's bytes and file count from the list alone, and writes nothing.

Then: ``python scripts/publish_data_release.py --offline <out>`` (the prerelease
``offline-<seq>``) and ``python scripts/verify_data_release.py --offline``.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sys
from typing import Dict, List, Sequence, Tuple

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.data_release_client import REPO, asset_location  # noqa: E402
from shared import data_catalog as dc  # noqa: E402
from shared import data_manifest as dm  # noqa: E402
from shared import offline_pack as op  # noqa: E402
from shared.data_signing import envelope_sequence  # noqa: E402

#: What a file holds besides its parts: the README (reserved generously) and every member's
#: local and central headers.
README_RESERVE = 256 * 1024
ZIP_END = 22
MEMBER_HEADERS = 30 + 46


class PackRefused(Exception):
    """The pack cannot be built as asked; ``str(e)`` names every reason."""


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def find_envelope(folder: str) -> str:
    names = sorted(n for n in os.listdir(folder) if envelope_sequence(n) is not None)
    if len(names) != 1:
        raise PackRefused(f"{folder} must hold exactly one signed list (data-manifest-<seq>.signed.json), "
                          f"not {names or 'none'}")
    return os.path.join(folder, names[0])


def read_list(folder: str, keys=None, revoked=None) -> Tuple[str, bytes, dict]:
    """``(envelope name, envelope bytes, the verified list)``; PackRefused unless this checkout's
    pinned keys verify it."""
    path = find_envelope(folder)
    with open(path, 'rb') as f:
        envelope = f.read()
    name = os.path.basename(path)
    result = dm.accept_envelope(envelope, envelope_sequence(name), keys=keys, revoked=revoked)
    if result.status != dm.VERIFIED:
        raise PackRefused(f"{name} does not verify against this checkout's pinned keys: {result.detail}")
    return name, envelope, result.manifest


def chosen_artifacts(manifest: dict, sets: Sequence[str]) -> Dict[str, List[Tuple[str, dict]]]:
    """``{set: [(artifact name, entry)]}`` for the chosen sets, in the catalogue's order. An
    artifact this checkout does not know belongs to no set."""
    out = {s: [] for s in sets}
    arts = manifest.get('artifacts') or {}
    for spec in dc.SPECS:
        entry = arts.get(spec.name)
        if isinstance(entry, dict) and op.set_of(spec) in out:
            out[op.set_of(spec)].append((spec.name, entry))
    return out


def parts_of(entry: dict) -> List[dict]:
    """The entry's parts as ``{'name', 'tag', 'url', 'bytes', 'sha256'}``."""
    out = []
    for p in entry.get('parts') or []:
        loc = asset_location(p.get('url', ''))
        name = op.part_name(p.get('url', ''))
        if loc is None or not op.safe_member(name):
            raise PackRefused(f"a part's link is not one of this project's release assets: {p.get('url')!r}")
        out.append({'name': name, 'tag': loc[0], 'url': p['url'], 'bytes': p.get('bytes'),
                    'sha256': str(p.get('sha256') or '').lower()})
    return out


def download_command(part: dict, folder: str) -> str:
    return f"gh release download {part['tag']} --repo {REPO} --pattern {part['name']} --dir {folder}"


def locate(parts: List[dict], folders: Sequence[str]) -> Dict[str, str]:
    """``{part name: its file}``, each found in the first folder holding it and checked against
    the list; PackRefused naming every part missing or different."""
    found, problems = {}, []
    for part in parts:
        if part['name'] in found:
            continue
        path = next((os.path.join(f, part['name']) for f in folders
                     if os.path.isfile(os.path.join(f, part['name']))), None)
        if path is None:
            problems.append(f"{part['name']} is in none of {', '.join(folders)}; fetch it with: "
                            f"{download_command(part, folders[-1])}")
            continue
        size = os.path.getsize(path)
        if size != part['bytes']:
            problems.append(f"{path} has {size:,} bytes; the list says {part['bytes']:,}")
            continue
        if _sha256_file(path) != part['sha256']:
            problems.append(f"{path}: its SHA-256 differs from the list")
            continue
        found[part['name']] = path
    if problems:
        raise PackRefused("; ".join(problems))
    return found


def capacity(envelope_name: str, envelope: bytes) -> int:
    """The bytes a file has for parts: the limit less the list, the README and the zip's own
    records."""
    envelope_member = MEMBER_HEADERS + 2 * len(envelope_name) + len(envelope)
    readme_member = MEMBER_HEADERS + 2 * len(op.README_NAME) + README_RESERVE
    return op.PACK_LIMIT - envelope_member - readme_member - ZIP_END


def first_fit_decreasing(parts: List[dict], room: int) -> List[List[dict]]:
    """Parts into bins of at most ``room`` bytes (each part's headers counted), largest first;
    ties by name, so the same list always packs the same way."""
    bins: List[Tuple[int, List[dict]]] = []
    for part in sorted(parts, key=lambda p: (-p['bytes'], p['name'])):
        need = part['bytes'] + MEMBER_HEADERS + 2 * len(part['name'])
        if need > room:
            raise PackRefused(f"{part['name']} ({part['bytes']:,} bytes) does not fit in one pack file")
        for i, (used, held) in enumerate(bins):
            if used + need <= room:
                bins[i] = (used + need, held + [part])
                break
        else:
            bins.append((need, [part]))
    return [held for _used, held in bins]


def _attributions(artifacts: List[Tuple[str, dict]]) -> List[Tuple[str, dict]]:
    return [(dc.spec(name).label, entry['attribution']) for name, entry in artifacts
            if isinstance(entry.get('attribution'), dict)]


def plan(manifest: dict, envelope_name: str, envelope: bytes, sets: Sequence[str]) -> Dict[str, List[List[dict]]]:
    """``{set: [the parts of each file]}`` for the chosen sets that the list has."""
    room = capacity(envelope_name, envelope)
    out = {}
    for set_name, artifacts in chosen_artifacts(manifest, sets).items():
        parts, seen = [], {}
        for _name, entry in artifacts:
            for part in parts_of(entry):
                before = seen.get(part['name'])
                if before is not None and (before['bytes'], before['sha256']) != (part['bytes'], part['sha256']):
                    raise PackRefused(f"two parts of the {set_name} set share the name {part['name']}")
                if before is None:
                    seen[part['name']] = part
                    parts.append(part)
        if parts:
            out[set_name] = first_fit_decreasing(parts, room)
    return out


def build(folder: str, out: str, *, assets: Sequence[str] = (), sets: Sequence[str] = op.SETS,
          keys=None, revoked=None, log=print) -> Dict[str, List[str]]:
    """Write the pack files into ``out``; ``{set: [file paths]}``."""
    env_name, envelope, manifest = read_list(folder, keys, revoked)
    seq = manifest['sequence']
    layout = plan(manifest, env_name, envelope, sets)
    if not layout:
        raise PackRefused(f"list {seq} has nothing in the sets {', '.join(sets)}")
    folders = [folder, *assets]
    files = locate([p for bins in layout.values() for held in bins for p in held], folders)
    os.makedirs(out, exist_ok=True)
    written = {}
    arts = chosen_artifacts(manifest, list(layout))
    for set_name, bins in layout.items():
        names = [op.pack_name(seq, set_name, k, len(bins)) for k in range(1, len(bins) + 1)]
        listing = [(name, sorted(p['name'] for p in held)) for name, held in zip(names, bins)]
        readme = op.readme_text(seq, set_name, listing, _attributions(arts[set_name])).encode('utf-8')
        if len(readme) > README_RESERVE:
            raise PackRefused(f"the {set_name} set's README is {len(readme):,} bytes, above its reserve")
        written[set_name] = []
        for name, held in zip(names, bins):
            path = os.path.join(out, name)
            members = [(env_name, envelope), (op.README_NAME, readme)] + [(p['name'], files[p['name']]) for p in held]
            op.write_zip(path, members)
            log(f"{name}: {len(held)} part(s), {os.path.getsize(path):,} bytes")
            written[set_name].append(path)
    problems = self_check(written, keys=keys, revoked=revoked)
    if problems:
        raise PackRefused("the files written do not pass the importer's own check: " + "; ".join(problems))
    log(f"Offline data pack for list {seq} written to {out}. Next: python scripts/publish_data_release.py "
        f"--offline {out}")
    return written


def self_check(written: Dict[str, List[str]], *, keys=None, revoked=None) -> List[str]:
    """Open each set's files as the app does: the list verifies, every artifact of the set is
    complete across them, no file is above the limit."""
    problems = []
    for set_name, paths in written.items():
        for path in paths:
            if os.path.getsize(path) > op.PACK_LIMIT:
                problems.append(f"{os.path.basename(path)} is above {op.PACK_LIMIT:,} bytes")
        try:
            pack = op.open_pack(paths)
        except op.PackError as e:
            problems.append(f"{set_name}: {e}")
            continue
        result = pack.verify(keys=keys, revoked=revoked)
        if result.status != dm.VERIFIED:
            problems.append(f"{set_name}: the list inside does not verify: {result.detail}")
            continue
        presence = pack.presence()
        for name, _entry in chosen_artifacts(pack.manifest, [set_name])[set_name]:
            p = presence.get(name)
            if p is None or p.status != op.COMPLETE:
                problems.append(f"{set_name}: {name} is not complete in its files (missing part(s) "
                                f"{', '.join(map(str, p.missing)) if p else '?'})")
    return problems


def measure(folder: str, sets: Sequence[str] = op.SETS, keys=None, revoked=None, log=print) -> Dict[str, Tuple[int, int]]:
    """``{set: (bytes, files)}`` from the list alone; nothing is read beside it, nothing written."""
    env_name, envelope, manifest = read_list(folder, keys, revoked)
    out = {}
    for set_name, bins in plan(manifest, env_name, envelope, sets).items():
        size = sum(p['bytes'] for held in bins for p in held) + len(bins) * (len(envelope) + README_RESERVE)
        out[set_name] = (size, len(bins))
        log(f"{set_name}: about {size / 1024 ** 3:.2f} GiB in {len(bins)} file(s)")
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--dir', required=True, help='the folder publish_data_release.py published (one signed list)')
    ap.add_argument('--assets', action='append', default=[], metavar='DIR',
                    help='another folder holding parts (entries carried over from an earlier list)')
    ap.add_argument('--out', help='where the pack files go')
    ap.add_argument('--sets', default=','.join(op.SETS), help=f"comma-separated, of {', '.join(op.SETS)}")
    ap.add_argument('--measure', action='store_true', help="print each set's bytes and file count; write nothing")
    args = ap.parse_args(argv)
    sets = [s.strip() for s in args.sets.split(',') if s.strip()]
    unknown = [s for s in sets if s not in op.SETS]
    if unknown or not sets:
        ap.error(f"--sets takes {', '.join(op.SETS)}, not {', '.join(unknown) or 'nothing'}")
    if not args.measure and not args.out:
        ap.error('--out is required unless --measure')
    try:
        if args.measure:
            measure(args.dir, sets)
        else:
            build(args.dir, args.out, assets=args.assets, sets=sets)
    except (PackRefused, op.PackError) as e:
        print("REFUSED:", e)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
