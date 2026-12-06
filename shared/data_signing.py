# -*- coding: utf-8 -*-
"""The signed envelope of the research-data update list: make it, verify it.

One release asset per generation of the list, ``data-manifest-<seq>.signed.json`` (``<seq>``
zero-padded to 8 digits), holds the exact bytes of the list and the signatures over them:

    {"format": 2,
     "manifest_b64": "<base64 of the exact manifest bytes>",
     "signatures": [{"key_id": "gs-data-1", "sig": "<base64 Ed25519 signature>"}]}

One file is always consistent with itself, so a client never sees a list without its signature
or a signature of another list. The signature covers the decoded bytes; the list is parsed as
JSON only after one signature by a pinned, non-revoked key (``shared/data_signing_keys.py``) has
verified. Ed25519 comes from ``cryptography``.

A checksum published beside a file shows a damaged download, not a replaced one: whoever can
replace the file can replace its checksum. The signature is made on the publisher's own machine
with a key that never reaches the release, so a replaced list fails here.
"""
from __future__ import annotations

import base64
import binascii
import json
import re
from typing import Iterable, Mapping, Optional, Tuple

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

ENVELOPE_FORMAT = 2
ENVELOPE_RE = re.compile(r'^data-manifest-(\d{8})\.signed\.json$')
NO_KEY_PINNED = "no signing key pinned in this build"


class VerificationError(Exception):
    """The update list cannot be trusted; ``str(e)`` says why, fit for the log and the banner."""


def envelope_name(sequence: int) -> str:
    if not isinstance(sequence, int) or isinstance(sequence, bool) or not 0 <= sequence < 10 ** 8:
        raise ValueError(f"a list sequence is a whole number below 10^8, not {sequence!r}")
    return f"data-manifest-{sequence:08d}.signed.json"


def envelope_sequence(name: str) -> Optional[int]:
    """The sequence an asset name carries, or None when it is not an envelope's name."""
    m = ENVELOPE_RE.match(name or '')
    return int(m.group(1)) if m else None


# ── Keys ────────────────────────────────────────────────────────────


def public_key_b64(key) -> str:
    """The base64 of the raw 32-byte public key (of a private or a public key), as pinned."""
    if isinstance(key, Ed25519PrivateKey):
        key = key.public_key()
    raw = key.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return base64.b64encode(raw).decode('ascii')


def load_public_key(b64: str) -> Ed25519PublicKey:
    raw = base64.b64decode(b64, validate=True)
    if len(raw) != 32:
        raise ValueError("an Ed25519 public key is 32 bytes")
    return Ed25519PublicKey.from_public_bytes(raw)


def private_key_pem(key: Ed25519PrivateKey, passphrase: bytes) -> bytes:
    if not passphrase:
        raise ValueError("a private key is written only under a passphrase")
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.BestAvailableEncryption(passphrase))


def load_private_key_pem(data: bytes, passphrase: bytes) -> Ed25519PrivateKey:
    key = serialization.load_pem_private_key(data, password=passphrase)
    if not isinstance(key, Ed25519PrivateKey):
        raise ValueError("not an Ed25519 private key")
    return key


# ── The envelope ────────────────────────────────────────────────────


def make_envelope(manifest_bytes: bytes, signers: Iterable[Tuple[str, Ed25519PrivateKey]]) -> bytes:
    """The envelope's bytes for ``manifest_bytes`` signed by each ``(key_id, private key)``."""
    signatures = [{'key_id': key_id, 'sig': base64.b64encode(key.sign(manifest_bytes)).decode('ascii')}
                  for key_id, key in signers]
    if not signatures:
        raise ValueError("an envelope needs at least one signature")
    payload = {'format': ENVELOPE_FORMAT,
               'manifest_b64': base64.b64encode(manifest_bytes).decode('ascii'),
               'signatures': signatures}
    return (json.dumps(payload, indent=1) + '\n').encode('utf-8')


def pinned_keys(keys: Optional[Mapping[str, str]] = None) -> dict:
    """The keys that can verify a list: ``keys``, or this build's pinned ones; empty in a build
    made before the keygen ran, which can verify nothing."""
    if keys is None:
        from shared import data_signing_keys
        keys = data_signing_keys.KEYS
    return {k: v for k, v in keys.items() if v}


def verify_envelope(envelope_bytes: bytes, keys: Optional[Mapping[str, str]] = None,
                    revoked: Optional[Iterable[str]] = None) -> Tuple[bytes, str]:
    """The manifest bytes and the id of the key whose signature verified. Raises
    VerificationError. ``keys`` / ``revoked`` default to the pinned ones."""
    if revoked is None:
        from shared import data_signing_keys
        revoked = data_signing_keys.REVOKED
    revoked = frozenset(revoked)
    pinned = pinned_keys(keys)
    if not pinned:
        raise VerificationError(NO_KEY_PINNED)
    trusted = {k: v for k, v in pinned.items() if k not in revoked}
    try:
        envelope = json.loads(envelope_bytes.decode('utf-8'))
    except (UnicodeDecodeError, ValueError) as e:
        raise VerificationError(f"the signed list is not readable: {e}") from e
    if not isinstance(envelope, dict) or envelope.get('format') != ENVELOPE_FORMAT:
        raise VerificationError("the signed list has an unknown format")
    sigs = envelope.get('signatures')
    if not isinstance(envelope.get('manifest_b64'), str) or not isinstance(sigs, list) or not sigs:
        raise VerificationError("the signed list has no list or no signature")
    try:
        manifest = base64.b64decode(envelope['manifest_b64'], validate=True)
    except (binascii.Error, ValueError) as e:
        raise VerificationError(f"the signed list's content is not base64: {e}") from e
    seen = []
    for entry in sigs:
        if not isinstance(entry, dict):
            continue
        key_id, sig = entry.get('key_id'), entry.get('sig')
        seen.append(str(key_id))
        if key_id not in trusted or not isinstance(sig, str):
            continue
        try:
            load_public_key(trusted[key_id]).verify(base64.b64decode(sig, validate=True), manifest)
        except (InvalidSignature, binascii.Error, ValueError):
            continue
        return manifest, key_id
    if any(k in revoked for k in seen):
        raise VerificationError("the list is signed only by a key this build no longer trusts")
    if not any(k in trusted for k in seen):
        raise VerificationError("the list is signed by no key this build trusts")
    raise VerificationError("the list's signature does not verify")
