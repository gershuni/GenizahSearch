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
import re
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


#: The desktop installer, as the program release ``v<version>`` carries it. An offline data pack
#: release may carry it too (``publish_data_release.py --offline <out> --installer <exe>``), so
#: that a computer without internet finds everything on one page.
INSTALLER_RE = re.compile(r'^GenizahSearchPro_V(?P<version>\d+\.\d+\.\d+)_Setup\.exe$')


def program_tag(version: str) -> str:
    """The program release that publishes the installer of ``version``."""
    return f"v{version}"


def _credit() -> List[str]:
    from shared.export_utils import MIDRASH_INLINE_CITATION, MIDRASH_LICENCE_NAME, MIDRASH_LICENCE_URL
    return [
        "The transcriptions file (Transcriptions.txt, unchanged: only compressed and split here) and "
        "the search index made from it come from the MiDRASH Automatic Transcriptions:",
        "",
        MIDRASH_INLINE_CITATION,
        "",
        f"Licensed {MIDRASH_LICENCE_NAME}: {MIDRASH_LICENCE_URL}",
    ]


def release_notes() -> str:
    """Every data release's notes: what the files are, and the CC BY credit of the transcriptions
    and the search index made from them (shared/export_utils.py), which the release hands on."""
    return '\n'.join([
        "Research data for GenizahSearch Pro (desktop). The program downloads and checks these "
        "files itself.",
        "",
        *_credit(),
    ])


def offline_release_notes(installer: Optional[str] = None) -> str:
    """An offline data pack release's notes: how a computer without internet installs from it
    (English, then Hebrew; the menu names are the program's), naming ``installer`` when the
    release carries it, then the credit."""
    from shared.genizah_translations import TRANSLATIONS
    steps = ("Settings", "Data", "Manage data...", "From a folder or zip file...")
    path_en = " → ".join(steps)
    path_he = " ← ".join(TRANSLATIONS[s] for s in steps)
    program_en = f"the installer ({installer})" if installer else "the installer (from the newest program release)"
    program_he = f"את תוכנת ההתקנה ({installer})" if installer else "את תוכנת ההתקנה (מהגרסה החדשה של התוכנה)"
    return '\n'.join([
        "Research data for GenizahSearch Pro (desktop), for a computer without internet. A computer "
        "with internet needs none of these files: the program downloads and checks them itself.",
        "",
        "**To install on a computer without internet:**",
        f"1. On a computer with internet, download {program_en} and the data-pack files: at least "
        "the index and databases files. The others are optional: letter-level (the letter-level "
        "index), visual (the visual similarity databases) and corpus (the transcriptions file).",
        "2. Copy them all into one folder on the computer without internet.",
        "3. Run the installer from that folder. The first start shows where the data will be kept, "
        "then installs it.",
        "",
        f"If the program is already installed: {path_en}, and choose that folder.",
        "",
        "**התקנה במחשב בלי אינטרנט:**",
        f"1. במחשב עם אינטרנט, הורידו {program_he} ואת קובצי החבילה: לפחות את קובצי index ו-databases. "
        "השאר אינם חובה: letter-level (האינדקס לחיפוש ברמת האות), visual (המאגרים של דמיון חזותי) "
        "ו-corpus (קובץ התעתיקים).",
        "2. העתיקו את כולם לתיקייה אחת במחשב שאין בו אינטרנט.",
        "3. הפעילו את תוכנת ההתקנה מאותה תיקייה. ההפעלה הראשונה מראה היכן יישמרו הנתונים, ואז מתקינה אותם.",
        "",
        f"אם התוכנה כבר מותקנת: {path_he}, ובחרו את אותה תיקייה.",
        "",
        *_credit(),
    ])


def digest_hex(asset: dict) -> Optional[str]:
    d = asset.get('digest') or ''
    return d[len('sha256:'):].lower() if d.startswith('sha256:') else None


class GhClient:
    """The real client: ``gh api`` for reads, ``gh release`` for writes."""

    def __init__(self, repo: str = REPO):
        self.repo = repo

    def _gh(self, *args, capture=True) -> str:
        # gh writes UTF-8. Without an encoding the output is decoded with the locale's code page
        # (cp1255 on a Hebrew Windows), which cannot read the offline release's Hebrew notes.
        out = subprocess.run(['gh', *args], check=True, capture_output=capture, text=True, encoding='utf-8')
        return out.stdout if capture else ''

    def release_exists(self, tag: str) -> bool:
        try:
            self._gh('api', f'repos/{self.repo}/releases/tags/{tag}')
            return True
        except subprocess.CalledProcessError:
            return False

    def ensure_release(self, tag: str, title: str = '', notes: Optional[str] = None) -> None:
        """The release, created as a prerelease when missing; its notes (``notes``, by default
        ``release_notes``) brought up to date when it is there with other notes, so the credit
        reaches releases published before it was written."""
        notes = release_notes() if notes is None else notes
        try:
            data = json.loads(self._gh('api', f'repos/{self.repo}/releases/tags/{tag}'))
        except subprocess.CalledProcessError:
            self._gh('release', 'create', tag, '--repo', self.repo, '--title', title or tag,
                     '--notes', notes, '--prerelease', capture=False)
            return
        if (data.get('body') or '').strip() != notes.strip():
            self._gh('release', 'edit', tag, '--repo', self.repo, '--notes', notes, capture=False)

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
