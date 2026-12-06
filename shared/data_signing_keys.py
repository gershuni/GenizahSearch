# -*- coding: utf-8 -*-
"""The public keys the desktop trusts for its research-data update list, and the list's floor.

The update list (``data-manifest-<seq>.signed.json`` on the ``data-latest`` release) is accepted
only when a signature from one of these keys verifies (``shared/data_signing.py``). The private
keys never enter any repository: ``scripts/data_signing_keygen.py`` writes one to a path outside
every git work tree and prints the line to paste here.

* ``KEYS``: ``{key_id: base64 of the raw 32-byte Ed25519 public key}``. Two keys are pinned, a
  primary and an offline backup, so losing one does not strand the installed apps. A build with
  none refuses every list with "no signing key pinned in this build" (nothing is downloaded; what
  is installed stays).
* ``REVOKED``: key ids that are pinned in older builds but no longer trusted. A revocation
  reaches only the builds that receive an app update.
* ``MIN_MANIFEST_SEQUENCE``: the floor for the list's sequence when this computer has no saved
  state (deleted, damaged) or a lower one. Raise it at every app release to the sequence of the
  newest published list (``scripts/sign_data_manifest.py`` prints it);
  ``tests/test_data_state.py`` compares it with ``tests/fixtures/data_manifest_latest.json``.

Rotation: a release pins the old and the new key; the lists of the overlap carry a signature by
each; a later release drops the old key.
"""
from __future__ import annotations

KEYS: dict[str, str] = {
    # Pinned 2026-12-06: the primary and the offline backup (decision 0012).
    'gs-data-1': '5r6BnKgrAyX0i7ifkU35vp3tjagZisqoQWOQwivuiQo=',
    'gs-data-2': 'waN/OYrle5WOV+yGQ9eHPmKObcpnqeW5wJTuTnFmxrY=',
}

REVOKED: frozenset[str] = frozenset()

MIN_MANIFEST_SEQUENCE = 0
