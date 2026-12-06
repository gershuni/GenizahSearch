# -*- coding: utf-8 -*-
"""Test helpers for the signed research-data list: throwaway keys, envelopes, a fake release.

Not a test module (no ``test_`` prefix). The keys are generated per run and exist only in
memory; nothing here touches the network.
"""
from __future__ import annotations

import hashlib
import json

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from shared import data_signing

RELEASE_API = "https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-latest"
RELEASES_TAGS = "https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/"
DOWNLOAD = "https://github.com/gershuni/GenizahSearch/releases/download/data-latest/"


def new_key(key_id='test-key-1'):
    key = Ed25519PrivateKey.generate()
    return key_id, key, {key_id: data_signing.public_key_b64(key)}


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def manifest_bytes(sequence, artifacts=None, **extra) -> bytes:
    body = {'format': 2, 'sequence': sequence, 'created': '2026-12-06T00:00:00Z',
            'artifacts': artifacts or {}}
    body.update(extra)
    return json.dumps(body, indent=1).encode('utf-8')


def sqlite_entry(data: bytes, name='pgp.db', version='2.0.0', **kw) -> dict:
    entry = {'kind': 'sqlite', 'version': version, 'compression': 'none', 'bytes': len(data),
             'sha256': sha(data), 'app': '',
             'parts': [{'url': DOWNLOAD + f"{name}-{version}", 'bytes': len(data), 'sha256': sha(data)}]}
    entry.update(kw)
    return entry


class FakeResp:
    def __init__(self, status=200, content=b'', json_data=None, headers=None):
        self.status_code = status
        self.content = content
        self._json = json_data
        self.headers = headers or {}

    def json(self):
        if self._json is None:
            return json.loads(self.content.decode('utf-8'))
        return self._json


class FakeRelease:
    """A GitHub release in memory: assets with a state, a size, a digest, content.

    ``replace`` is GitHub's delete-then-upload; ``begin_upload`` lists an asset that is still
    uploading (state 'open'), as the API does."""

    def __init__(self):
        self.assets = {}          # name -> dict(state, content, digest)
        self.others = {}          # another release's tag -> [asset names] (listed, all uploaded)
        self.calls = []

    def put_release(self, tag, names):
        """Another release of the project (an offline pack's), listed by the releases API."""
        self.others[tag] = list(names)

    def put(self, name, content, state='uploaded', digest=True):
        self.assets[name] = {'state': state, 'content': content,
                             'digest': ('sha256:' + sha(content)) if digest else None}

    def begin_upload(self, name, content):
        self.put(name, content, state='open')

    def finish_upload(self, name):
        self.assets[name]['state'] = 'uploaded'

    def delete(self, name):
        self.assets.pop(name, None)

    def listing(self):
        out = []
        for name, a in sorted(self.assets.items()):
            entry = {'name': name, 'state': a['state'], 'size': len(a['content']),
                     'browser_download_url': DOWNLOAD + name}
            if a['digest']:
                entry['digest'] = a['digest']
            out.append(entry)
        return out

    def get(self, url, **kw):
        self.calls.append(url)
        if url == RELEASE_API:
            return FakeResp(json_data={'assets': self.listing()})
        if url.startswith(RELEASES_TAGS) and url[len(RELEASES_TAGS):] in self.others:
            return FakeResp(json_data={'assets': [{'name': n, 'state': 'uploaded'}
                                                  for n in self.others[url[len(RELEASES_TAGS):]]]})
        if url.startswith(DOWNLOAD):
            a = self.assets.get(url[len(DOWNLOAD):])
            if a is None or a['state'] != 'uploaded':
                return FakeResp(status=404)
            return FakeResp(content=a['content'])
        return FakeResp(status=404)
