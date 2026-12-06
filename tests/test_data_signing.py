# -*- coding: utf-8 -*-
"""shared/data_signing.py: the signed envelope of the research-data update list.

A list is accepted only when a signature by a pinned, non-revoked key verifies over its exact
bytes; a flipped byte, an unknown or revoked key, a damaged envelope, or a build with no key
pinned is refused with its reason. Verification happens before the list is parsed.
"""
import base64
import json

import pytest

from shared import data_signing, data_signing_keys
from tests.data_release_fakes import manifest_bytes, new_key


def test_a_list_signed_by_a_pinned_key_verifies_and_returns_its_exact_bytes():
    key_id, key, keys = new_key()
    body = manifest_bytes(5)
    out, used = data_signing.verify_envelope(data_signing.make_envelope(body, [(key_id, key)]), keys, ())
    assert out == body and used == key_id


def test_a_flipped_byte_in_the_list_fails():
    key_id, key, keys = new_key()
    env = json.loads(data_signing.make_envelope(manifest_bytes(5), [(key_id, key)]))
    raw = bytearray(base64.b64decode(env['manifest_b64']))
    raw[10] ^= 1
    env['manifest_b64'] = base64.b64encode(bytes(raw)).decode()
    with pytest.raises(data_signing.VerificationError, match="does not verify"):
        data_signing.verify_envelope(json.dumps(env).encode(), keys, ())


def test_a_list_signed_by_an_unknown_key_fails():
    _, other, _ = new_key('other')
    _, _, keys = new_key('pinned')
    with pytest.raises(data_signing.VerificationError, match="no key this build trusts"):
        data_signing.verify_envelope(data_signing.make_envelope(manifest_bytes(1), [('other', other)]), keys, ())


def test_a_list_signed_only_by_a_revoked_key_fails():
    key_id, key, keys = new_key()
    with pytest.raises(data_signing.VerificationError, match="no longer trusts"):
        data_signing.verify_envelope(data_signing.make_envelope(manifest_bytes(1), [(key_id, key)]), keys,
                                     {key_id})


def test_one_good_signature_among_several_is_enough_during_a_key_rotation():
    old_id, old, old_keys = new_key('old')
    new_id, new, new_keys = new_key('new')
    env = data_signing.make_envelope(manifest_bytes(9), [(old_id, old), (new_id, new)])
    assert data_signing.verify_envelope(env, new_keys, ())[1] == 'new'     # a build that pins only the new key
    assert data_signing.verify_envelope(env, old_keys, ())[1] == 'old'     # an older build


def test_a_build_with_no_key_pinned_refuses_every_list():
    key_id, key, _ = new_key()
    env = data_signing.make_envelope(manifest_bytes(1), [(key_id, key)])
    with pytest.raises(data_signing.VerificationError, match=data_signing.NO_KEY_PINNED):
        data_signing.verify_envelope(env, {}, ())
    with pytest.raises(data_signing.VerificationError, match=data_signing.NO_KEY_PINNED):
        data_signing.verify_envelope(env, {key_id: ''}, ())     # a placeholder entry


def test_this_build_pins_the_primary_and_the_backup_key():
    """Two keys (decision 0012), each a valid raw Ed25519 public key, neither revoked."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    assert set(data_signing_keys.KEYS) == {'gs-data-1', 'gs-data-2'}
    for value in data_signing_keys.KEYS.values():
        Ed25519PublicKey.from_public_bytes(base64.b64decode(value, validate=True))
    assert len(set(data_signing_keys.KEYS.values())) == 2
    assert not set(data_signing_keys.KEYS) & set(data_signing_keys.REVOKED)


def test_this_build_refuses_a_list_no_pinned_key_signed():
    """A list signed with any other key, even under a pinned key's id, is refused."""
    for key_id in ('test-key-1', 'gs-data-1'):
        key_id, key, _ = new_key(key_id)
        envelope = data_signing.make_envelope(manifest_bytes(1), [(key_id, key)])
        with pytest.raises(data_signing.VerificationError) as refused:
            data_signing.verify_envelope(envelope)
        assert data_signing.NO_KEY_PINNED not in str(refused.value)


@pytest.mark.parametrize('envelope, words', [
    (b'\xff\xfe not utf8', 'not readable'),
    (b'{"format": 2', 'not readable'),
    (b'[]', 'unknown format'),
    (b'{"format": 1, "manifest_b64": "", "signatures": []}', 'unknown format'),
    (b'{"format": 2, "manifest_b64": "e30=", "signatures": []}', 'no signature'),
    (b'{"format": 2, "manifest_b64": "@@@", "signatures": [{"key_id": "k", "sig": "x"}]}', 'not base64'),
])
def test_a_damaged_envelope_is_refused_with_its_reason(envelope, words):
    _, _, keys = new_key('k')
    with pytest.raises(data_signing.VerificationError, match=words):
        data_signing.verify_envelope(envelope, keys, ())


def test_the_list_is_never_parsed_before_its_signature_verifies(monkeypatch):
    calls = []
    real = json.loads
    monkeypatch.setattr(data_signing.json, 'loads', lambda s, *a, **k: calls.append(s) or real(s, *a, **k))
    _, other, _ = new_key('other')
    _, _, keys = new_key('pinned')
    env = data_signing.make_envelope(b'{"format": 2, "sequence": 1, "artifacts": {}}', [('other', other)])
    with pytest.raises(data_signing.VerificationError):
        data_signing.verify_envelope(env, keys, ())
    assert len(calls) == 1          # the envelope only; the list inside was never parsed


def test_envelope_names_carry_an_eight_digit_sequence():
    assert data_signing.envelope_name(17) == 'data-manifest-00000017.signed.json'
    assert data_signing.envelope_sequence('data-manifest-00000017.signed.json') == 17
    assert data_signing.envelope_sequence('data-manifest-17.signed.json') is None
    assert data_signing.envelope_sequence('sidecar-versions.json') is None
    with pytest.raises(ValueError):
        data_signing.envelope_name(-1)


def test_a_private_key_round_trips_only_under_its_passphrase():
    _, key, _ = new_key()
    pem = data_signing.private_key_pem(key, b'secret words')
    assert b'ENCRYPTED' in pem
    back = data_signing.load_private_key_pem(pem, b'secret words')
    assert data_signing.public_key_b64(back) == data_signing.public_key_b64(key)
    with pytest.raises(ValueError):
        data_signing.load_private_key_pem(pem, b'wrong')
    with pytest.raises(ValueError):
        data_signing.private_key_pem(key, b'')
