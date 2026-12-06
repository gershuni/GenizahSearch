# -*- coding: utf-8 -*-
"""Sign a research-data update list into its envelope, and check it against the pinned keys.

    python scripts/sign_data_manifest.py --manifest out/manifest-00000017.json \\
        --key D:\\keys\\gs-data-1.pem [--key E:\\gs-data-2.pem] [--write-floor]

Writes ``data-manifest-<seq>.signed.json`` beside the list: the list's exact bytes and one
signature per key. Each key's id is the pinned id whose public key it matches
(``shared/data_signing_keys.py``); a key matching none is refused, so a list signed with the
wrong key never reaches the release. The envelope is then verified exactly as the app verifies
it. Passphrases are asked for (``--passphrase-env NAME`` reads one from the environment).

It prints ``MIN_MANIFEST_SEQUENCE = <seq>``: raise the floor in ``shared/data_signing_keys.py``
to it before the next app release. ``--write-floor`` writes it there and into
``tests/fixtures/data_manifest_latest.json``.
"""
from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import sys

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared import data_signing, data_signing_keys  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def pinned_id_for(key, keys=None) -> str:
    keys = data_signing_keys.KEYS if keys is None else keys
    pub = data_signing.public_key_b64(key)
    for key_id, pinned in keys.items():
        if pinned == pub:
            return key_id
    raise ValueError("this private key matches no key pinned in shared/data_signing_keys.py")


def sign(manifest_path: str, private_keys, keys=None, revoked=None) -> str:
    """Write the envelope; returns its path. Refuses a list without a sequence."""
    with open(manifest_path, 'rb') as f:
        body = f.read()
    manifest = json.loads(body.decode('utf-8'))
    seq = manifest.get('sequence')
    if manifest.get('format') != 2 or not isinstance(seq, int):
        raise ValueError("not a format-2 list with a sequence")
    signers = [(pinned_id_for(k, keys), k) for k in private_keys]
    out = os.path.join(os.path.dirname(os.path.abspath(manifest_path)), data_signing.envelope_name(seq))
    envelope = data_signing.make_envelope(body, signers)
    checked, _key_id = data_signing.verify_envelope(envelope, keys, revoked)
    if checked != body:
        raise ValueError("the envelope does not carry the list's exact bytes")
    with open(out, 'wb') as f:
        f.write(envelope)
    return out


def write_floor(seq: int, repo: str = REPO) -> None:
    path = os.path.join(repo, 'shared', 'data_signing_keys.py')
    with open(path, encoding='utf-8') as f:
        text = f.read()
    text, n = re.subn(r'^MIN_MANIFEST_SEQUENCE = \d+$', f'MIN_MANIFEST_SEQUENCE = {seq}', text, flags=re.M)
    if n != 1:
        raise ValueError("MIN_MANIFEST_SEQUENCE not found in shared/data_signing_keys.py")
    with open(path, 'w', encoding='utf-8') as f:
        f.write(text)
    fixture = os.path.join(repo, 'tests', 'fixtures', 'data_manifest_latest.json')
    with open(fixture, encoding='utf-8') as f:
        data = json.load(f)
    data['sequence'] = seq
    with open(fixture, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=1)
        f.write('\n')


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--manifest', required=True)
    ap.add_argument('--key', action='append', required=True, help='an encrypted private key (PEM); may repeat')
    ap.add_argument('--passphrase-env', help='read the passphrase from this environment variable')
    ap.add_argument('--write-floor', action='store_true')
    args = ap.parse_args(argv)
    keys = []
    for path in args.key:
        phrase = os.environ.get(args.passphrase_env, '') if args.passphrase_env else \
            getpass.getpass(f"Passphrase for {path}: ")
        with open(path, 'rb') as f:
            keys.append(data_signing.load_private_key_pem(f.read(), phrase.encode('utf-8')))
    try:
        out = sign(args.manifest, keys)
    except (ValueError, data_signing.VerificationError) as e:
        print("REFUSED:", e)
        return 2
    seq = data_signing.envelope_sequence(os.path.basename(out))
    print(f"Signed list written to {out}")
    print(f"MIN_MANIFEST_SEQUENCE = {seq}   (raise the floor in shared/data_signing_keys.py before the next release)")
    if args.write_floor:
        write_floor(seq)
        print("Floor written to shared/data_signing_keys.py and tests/fixtures/data_manifest_latest.json")
    return 0


if __name__ == '__main__':
    sys.exit(main())
