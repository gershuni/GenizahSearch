# -*- coding: utf-8 -*-
"""The GitHub release operations the data-publishing scripts need, through ``gh``.

Used by ``scripts/publish_data_release.py`` and ``scripts/verify_data_release.py`` on the
publisher's machine (``gh`` signed in with write access to the project). The tests give the
scripts an in-memory client with the same methods instead.

An asset is ``{'name', 'state', 'size', 'digest' ('sha256:<hex>' or None), 'url'}``. GitHub lists
an asset whose upload has not finished with a state other than ``uploaded``; replacing an asset
is a delete followed by an upload.
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import urllib.request
from typing import List, Optional
from urllib.parse import urlparse

REPO = "gershuni/GenizahSearch"
DOWNLOAD_PREFIX = f"/{REPO}/releases/download/"


def asset_location(url: str):
    """``(tag, asset name)`` of a release-asset link of this project, or None."""
    p = urlparse(url or '')
    if p.scheme != 'https' or p.hostname != 'github.com' or not p.path.startswith(DOWNLOAD_PREFIX):
        return None
    rest = p.path[len(DOWNLOAD_PREFIX):].split('/')
    if len(rest) != 2 or not all(rest):
        return None
    return rest[0], rest[1]


def asset_url(tag: str, name: str) -> str:
    return f"https://github.com{DOWNLOAD_PREFIX}{tag}/{name}"


def digest_hex(asset: dict) -> Optional[str]:
    d = asset.get('digest') or ''
    return d[len('sha256:'):].lower() if d.startswith('sha256:') else None


class GhClient:
    """The real client: ``gh api`` for reads, ``gh release`` for writes."""

    def __init__(self, repo: str = REPO):
        self.repo = repo

    def _gh(self, *args, capture=True) -> str:
        out = subprocess.run(['gh', *args], check=True, capture_output=capture, text=True)
        return out.stdout if capture else ''

    def release_exists(self, tag: str) -> bool:
        try:
            self._gh('api', f'repos/{self.repo}/releases/tags/{tag}')
            return True
        except subprocess.CalledProcessError:
            return False

    def ensure_release(self, tag: str, title: str = '') -> None:
        if not self.release_exists(tag):
            self._gh('release', 'create', tag, '--repo', self.repo, '--title', title or tag,
                     '--notes', 'Research data for GenizahSearch Pro (desktop).', '--prerelease', capture=False)

    def list_assets(self, tag: str) -> List[dict]:
        data = json.loads(self._gh('api', f'repos/{self.repo}/releases/tags/{tag}'))
        return [{'name': a.get('name'), 'state': a.get('state'), 'size': a.get('size'),
                 'digest': a.get('digest'), 'url': a.get('browser_download_url'), 'id': a.get('id')}
                for a in data.get('assets', [])]

    def list_tags(self) -> List[str]:
        data = json.loads(self._gh('api', f'repos/{self.repo}/releases?per_page=100'))
        return [r.get('tag_name') for r in data]

    def upload(self, tag: str, path: str, name: str, clobber: bool = False) -> None:
        if name != path.replace('\\', '/').rsplit('/', 1)[-1]:
            raise ValueError("gh uploads a file under its own name: stage it under the asset's name first")
        args = ['release', 'upload', tag, path, '--repo', self.repo]
        if clobber:
            args.append('--clobber')
        self._gh(*args, capture=False)

    def delete(self, tag: str, name: str) -> None:
        self._gh('release', 'delete-asset', tag, name, '--repo', self.repo, '--yes', capture=False)

    def delete_release(self, tag: str) -> None:
        self._gh('release', 'delete', tag, '--repo', self.repo, '--yes', '--cleanup-tag', capture=False)

    def download(self, url: str) -> bytes:
        with urllib.request.urlopen(url, timeout=60) as resp:
            return resp.read()

    def sha256_of(self, url: str) -> str:
        h = hashlib.sha256()
        with urllib.request.urlopen(url, timeout=60) as resp:
            for chunk in iter(lambda: resp.read(1024 * 1024), b''):
                h.update(chunk)
        return h.hexdigest()
