# -*- coding: utf-8 -*-
"""Make an Ed25519 key pair for signing the research-data update list.

    python scripts/data_signing_keygen.py --key-id gs-data-1 --out D:\\keys\\gs-data-1.pem

The private key is written once, as a passphrase-encrypted PEM, to the path given, and nowhere
else. The script refuses a path inside any git work tree (this repository, the private one, or
another), so the key cannot be committed by accident. Keep a second key (``gs-data-2``) offline,
apart from the first: both public keys are pinned, so losing one does not strand installed apps.

It prints the line to put in ``shared/data_signing_keys.py::KEYS``.
"""
from __future__ import annotations

import argparse
import getpass
import os
import re
import sys

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

# Run as `python scripts/<name>.py`: the repository root goes on the path for its packages.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared.data_signing import private_key_pem, public_key_b64  # noqa: E402

KEY_ID_RE = re.compile(r'^[a-z0-9][a-z0-9-]{1,40}$')


def inside_git_work_tree(path: str) -> bool:
    """True when ``path`` (or the folder it would be written in) is inside a git work tree."""
    folder = os.path.abspath(os.path.dirname(os.path.abspath(path)) or '.')
    while True:
        if os.path.exists(os.path.join(folder, '.git')):
            return True
        parent = os.path.dirname(folder)
        if parent == folder:
            return False
        folder = parent


def write_key(out: str, key_id: str, passphrase: bytes) -> str:
    """Write a new key to ``out``; returns the pinned-key line. Refuses unsafe places."""
    if not KEY_ID_RE.match(key_id):
        raise ValueError("a key id is lower-case letters, digits and hyphens")
    if inside_git_work_tree(out):
        raise ValueError(f"{out} is inside a git work tree; write the private key outside every repository")
    if os.path.exists(out):
        raise ValueError(f"{out} exists; a key is never overwritten")
    key = Ed25519PrivateKey.generate()
    pem = private_key_pem(key, passphrase)
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as f:
        f.write(pem)
    return f"    {key_id!r}: {public_key_b64(key)!r},"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--key-id', required=True)
    ap.add_argument('--out', required=True, help='where the encrypted private key goes (outside every repository)')
    args = ap.parse_args(argv)
    first = getpass.getpass("Passphrase for the private key: ").encode('utf-8')
    if first != getpass.getpass("Again: ").encode('utf-8'):
        print("The passphrases differ; nothing written.")
        return 2
    try:
        line = write_key(args.out, args.key_id, first)
    except ValueError as e:
        print("REFUSED:", e)
        return 2
    print(f"Private key written to {args.out} (encrypted). Add this line to KEYS in shared/data_signing_keys.py:")
    print(line)
    return 0


if __name__ == '__main__':
    sys.exit(main())
