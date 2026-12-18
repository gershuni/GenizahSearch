# -*- coding: utf-8 -*-
"""Reading the research-data update list: which generation, verified, above the floor, checked.

The list lives on the ``data-latest`` GitHub release as one immutable asset per generation,
``data-manifest-<seq>.signed.json`` (``shared/data_signing.py``). A client:

1. reads the release's asset list (one API call);
2. keeps the envelopes whose ``state`` is ``uploaded`` (an upload in progress is listed with
   another state) and takes the highest sequence (:func:`select_generation`);
3. downloads it; a 404 (pruned between the list and the download) re-reads the list once, then
   answers ``unavailable`` -- "try later", installed data untouched, not a verification failure;
4. verifies the signatures over the decoded bytes, then parses the list, whose ``sequence`` must
   equal the name's; a failure here is reported as one, with no fall-back to a lower generation;
5. refuses a sequence below this computer's floor (``shared/data_state.py``) and raises the floor.

Steps 4-5 are :func:`accept_envelope`, which an offline data pack's envelope goes through too
(``shared/offline_pack.py``: the same keys and checks, the floor checked there and written only
when the user installs).

A new generation is uploaded beside the old one and old ones are pruned last, so the asset list
is the pointer: a reader gets the old generation, the new one, or ``unavailable``, never a list
without its signature. Older clients keep reading the unsigned ``sidecar-versions.json``, which
this module never reads.

One read serves for :data:`MEMO_SECONDS`: the envelope fetched over the network (steps 1-3) is
kept per release URL, and readers in that time (the first-run box, the Data Manager, the startup
check) verify the same bytes again without asking GitHub, whose unauthenticated API allows 60
requests an hour per address -- an institution installing on one day shares one. A lock makes
concurrent readers wait for the first one's answer. ``fresh=True`` ("Check for updates", "Try
again") reads anew. Only the default network reader is memoized (``shared/data_http.py``); a
``get`` passed in is always asked.

Each artifact entry (:func:`parse_offer`) names its parts (each at most :data:`PART_LIMIT`, each
with its size and SHA-256, each a link to this project's own release assets), the installed
file's size and SHA-256, its compression, and the app versions it fits (a PEP 440 specifier).
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Mapping, NamedTuple, Optional, Tuple, Union
from urllib.parse import urlparse

LOGGER = logging.getLogger("genizah." + __name__)

RELEASE_API = "https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-latest"
ALLOWED_HOST = "github.com"
ALLOWED_PATH_PREFIX = "/gershuni/GenizahSearch/"
MANIFEST_FORMAT = 2
TIMEOUT = 10
#: Each release asset must be under 2 GiB on GitHub; parts stay under 1,900 MiB for margin.
PART_LIMIT = 1900 * 1024 * 1024
COMPRESSIONS = ('none', 'zstd')
_SHA256_RE = re.compile(r'^[0-9a-f]{64}$')
#: How long one read of the list serves later readers.
MEMO_SECONDS = 600
#: What ``Offer.as_update`` says is installed when no version can be named.
NOT_INSTALLED = 'not installed'
VERSION_UNKNOWN = 'installed (version unknown)'

# ManifestResult.status
VERIFIED = 'verified'
UNAVAILABLE = 'unavailable'        # nothing to read now: try later; installed data untouched
RATE_LIMITED = 'rate_limited'
FAILED = 'failed'                  # the lookup itself failed (network, HTTP status), or see below
UNVERIFIED = 'unverified'          # signature, key, floor or format: the list is not trusted

#: The start of a FAILED result's detail when the list was read and verified but this computer's
#: floor could not be written (a read-only folder, a full disk): checking the connection cannot
#: help there, so the reader is told something else (``desktop/data_manager.py::banner_text``).
STATE_NOT_SAVED = "the update-list state could not be saved"


# ── Versions ────────────────────────────────────────────────────────


def parse_version(text):
    """``packaging.version.Version`` of ``text`` (a leading ``v`` allowed), or None.

    A name outside PEP 440 with a numeric head (``11.6.1-hotfix``, ``11.6.1-hotfix2``) reads as a
    post-release of that head, so it is later than ``11.6.1``, never earlier; a name with no
    numeric head (``data-latest``) is None."""
    from packaging.version import InvalidVersion, Version
    if not isinstance(text, str) or not text.strip():
        return None
    text = text.strip().lstrip('vV')
    try:
        return Version(text)
    except InvalidVersion:
        pass
    m = re.match(r'^(\d+(?:\.\d+)*)[-_.+]?(.*)$', text)
    if not m:
        return None
    digits = re.search(r'\d+', m.group(2) or '')
    try:
        return Version(f"{m.group(1)}.post{digits.group(0) if digits else 0}")
    except InvalidVersion:
        return None


def is_newer(remote: str, local: Optional[str]) -> bool:
    """True when ``remote`` is later than ``local``. Nothing installed (or an unreadable local
    version) makes any readable remote version newer; an unreadable remote one never is."""
    r = parse_version(remote)
    if r is None:
        if remote:
            LOGGER.warning("Data update: list version %r is not a version; skipped", remote)
        return False
    loc = parse_version(local) if local else None
    return loc is None or r > loc


def version_allows(offered: str, installed: Optional[str], *, repair: bool) -> bool:
    """Whether ``offered`` may replace ``installed``: newer for an update, the same or newer for a
    repair. Never an older version, and never an unreadable one."""
    off = parse_version(offered)
    if off is None:
        return False
    cur = parse_version(installed) if installed else None
    if cur is None:
        return True
    return off >= cur if repair else off > cur


def app_fits(specifier: str, app_version: str) -> bool:
    """Whether this app's version is inside the entry's PEP 440 ``app`` range (empty: any)."""
    from packaging.specifiers import InvalidSpecifier, SpecifierSet
    if not specifier:
        return True
    try:
        spec = SpecifierSet(specifier)
    except InvalidSpecifier:
        return False
    ver = parse_version(app_version)
    return ver is not None and spec.contains(ver, prereleases=True)


def url_allowed(url: str) -> bool:
    """Only https links to the project's own GitHub releases."""
    try:
        p = urlparse(url or '')
    except ValueError:
        return False
    return p.scheme == 'https' and p.hostname == ALLOWED_HOST and p.path.startswith(ALLOWED_PATH_PREFIX)


# ── One artifact's entry ────────────────────────────────────────────


@dataclass
class Part:
    url: str
    bytes: int
    sha256: str


@dataclass
class Offer:
    """What the verified list offers for one artifact."""
    name: str
    kind: str
    version: str
    parts: List[Part]
    compression: str = 'none'
    bytes: int = 0                 # the installed file's size (sqlite / file)
    sha256: str = ''               # the installed file's SHA-256 (sqlite / file)
    app: str = ''
    sequence: int = 0
    extra: dict = field(default_factory=dict)   # kind-specific fields, as the list has them

    @property
    def download_bytes(self) -> int:
        return sum(p.bytes for p in self.parts)

    def as_update(self, subdir: str, current: str, installed: bool = False) -> dict:
        """The dict a run takes (``desktop/data_update.py::UpdateItem.from_dict``). ``current`` is
        the installed version; without one, ``installed`` tells a copy whose version is unknown
        (a file with no version of its own, or one that does not open) from none at all."""
        return {'name': self.name, 'kind': self.kind, 'subdir': subdir,
                'url': self.parts[0].url if self.parts else '',
                'current': current or (VERSION_UNKNOWN if installed else NOT_INSTALLED),
                'available': self.version,
                'size_mb': round(self.download_bytes / (1024 * 1024), 1),
                'sha256': self.sha256, 'bytes': self.bytes, 'compression': self.compression,
                'parts': [{'url': p.url, 'bytes': p.bytes, 'sha256': p.sha256} for p in self.parts],
                'sequence': self.sequence}


def _is_size(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def parse_offer(name: str, entry, *, sequence: int = 0, app_version: Optional[str] = None) -> Offer:
    """The entry as an :class:`Offer`; ValueError with the reason when it is unusable."""
    if not isinstance(entry, dict):
        raise ValueError("the entry is not an object")
    kind = entry.get('kind')
    version = entry.get('version')
    if not isinstance(kind, str) or not isinstance(version, str) or not version.strip():
        raise ValueError("the entry has no kind or no version")
    if parse_version(version) is None:
        raise ValueError(f"version {version!r} is not a version")
    compression = entry.get('compression', 'none')
    if compression not in COMPRESSIONS:
        raise ValueError(f"unknown compression {compression!r}")
    raw_parts = entry.get('parts')
    if not isinstance(raw_parts, list) or not raw_parts:
        raise ValueError("the entry lists no parts")
    parts = []
    for p in raw_parts:
        if not isinstance(p, dict):
            raise ValueError("a part is not an object")
        url, size, sha = p.get('url', ''), p.get('bytes'), str(p.get('sha256') or '').lower()
        if not url_allowed(url):
            raise ValueError("a part's link is not a GenizahSearch release asset")
        if not _is_size(size) or size > PART_LIMIT:
            raise ValueError(f"a part's size {size!r} is missing or above the {PART_LIMIT}-byte limit")
        if not _SHA256_RE.match(sha):
            raise ValueError("a part has no SHA-256")
        parts.append(Part(url, size, sha))
    size, sha = entry.get('bytes'), str(entry.get('sha256') or '').lower()
    if kind in ('sqlite', 'file'):
        if not _is_size(size) or not _SHA256_RE.match(sha):
            raise ValueError("the entry has no installed size or SHA-256")
        if compression == 'none' and sum(p.bytes for p in parts) != size:
            raise ValueError("the parts do not add up to the installed size")
    if kind == 'tantivy-index':
        if compression != 'zstd' or entry.get('format') != 'tar':
            raise ValueError("an index comes as a zstd-compressed tar")
        if not _SHA256_RE.match(str(entry.get('files_sha256') or '')) or \
                not _SHA256_RE.match(str(entry.get('provenance_sha256') or '')):
            raise ValueError("the index entry has no file-list or build-record SHA-256")
        if not isinstance(entry.get('provenance'), dict) or not _is_size(entry.get('unpacked_bytes')):
            raise ValueError("the index entry has no build record or unpacked size")
    if kind == 'passage-index':
        if compression != 'zstd' or entry.get('format') != 'tar':
            raise ValueError("an index comes as a zstd-compressed tar")
        if not _SHA256_RE.match(str(entry.get('files_sha256') or '')) or \
                not _SHA256_RE.match(str(entry.get('manifest_sha256') or '')):
            raise ValueError("the index entry has no file-list or manifest SHA-256")
        if not _is_size(entry.get('unpacked_bytes')):
            raise ValueError("the index entry has no unpacked size")
    app = entry.get('app', '')
    if not isinstance(app, str):
        raise ValueError("the entry's app range is not text")
    if app_version is not None and not app_fits(app, app_version):
        raise ValueError(f"the entry is for app versions {app}, not {app_version}")
    known = {'kind', 'version', 'compression', 'parts', 'bytes', 'sha256', 'app'}
    return Offer(name=name, kind=kind, version=version.strip(), parts=parts, compression=compression,
                 bytes=size if _is_size(size) else 0, sha256=sha, app=app, sequence=sequence,
                 extra={k: v for k, v in entry.items() if k not in known})


# ── The generation ──────────────────────────────────────────────────


class ManifestResult(NamedTuple):
    status: str                          # VERIFIED | UNAVAILABLE | RATE_LIMITED | FAILED | UNVERIFIED
    manifest: Optional[dict] = None      # the parsed list, VERIFIED only
    sequence: Optional[int] = None
    detail: str = ''
    key_id: str = ''


def select_generation(assets) -> Optional[tuple]:
    """``(sequence, download url)`` of the highest fully uploaded envelope, or None."""
    from shared.data_signing import envelope_sequence
    best = None
    for a in assets or []:
        if not isinstance(a, dict) or a.get('state', 'uploaded') != 'uploaded':
            continue
        seq = envelope_sequence(a.get('name', ''))
        url = a.get('browser_download_url', '')
        if seq is None or not url_allowed(url):
            continue
        if best is None or seq > best[0]:
            best = (seq, url)
    return best


def _rate_limited(resp) -> Optional[str]:
    headers = getattr(resp, 'headers', {}) or {}
    if resp.status_code == 429 or (resp.status_code == 403 and headers.get('X-RateLimit-Remaining') == '0'):
        reset = headers.get('X-RateLimit-Reset', '')
        when = ''
        if str(reset).isdigit():
            import time
            when = f"; it resets in about {max(0, int(reset) - int(time.time())) // 60 + 1} min"
        return f"GitHub API rate limit reached (HTTP {resp.status_code}{when})"
    return None


def _list_assets(get, release_url):
    """``(assets, None)`` or ``(None, ManifestResult)`` for a lookup that did not answer."""
    try:
        resp = get(release_url, timeout=TIMEOUT, headers={'Accept': 'application/vnd.github+json'})
    except Exception as e:
        return None, ManifestResult(FAILED, detail=f"release lookup failed: {e}")
    limited = _rate_limited(resp)
    if limited:
        return None, ManifestResult(RATE_LIMITED, detail=limited)
    if resp.status_code == 404:
        return None, ManifestResult(UNAVAILABLE, detail="the data release is not published")
    if resp.status_code != 200:
        return None, ManifestResult(FAILED, detail=f"release lookup returned HTTP {resp.status_code}")
    try:
        assets = resp.json().get('assets', [])
    except Exception as e:
        return None, ManifestResult(FAILED, detail=f"release response unreadable: {e}")
    return (assets if isinstance(assets, list) else []), None


_memo: Dict[str, Tuple[float, int, bytes]] = {}   # release URL -> (when, sequence, envelope)
_memo_lock = threading.Lock()
_clock = time.monotonic


def forget_memo() -> None:
    """Drop every kept read (the next read asks GitHub)."""
    with _memo_lock:
        _memo.clear()


def _fetch_envelope(get, release_url: str) -> Union[Tuple[int, bytes], ManifestResult]:
    """``(sequence, envelope bytes)`` of the newest fully uploaded generation, or the
    ManifestResult of a lookup that did not give one (steps 1-3)."""
    for attempt in (1, 2):
        assets, failure = _list_assets(get, release_url)
        if failure is not None:
            return failure
        chosen = select_generation(assets)
        if chosen is None:
            return ManifestResult(UNAVAILABLE, detail="the release has no signed update list")
        seq, url = chosen
        try:
            resp = get(url, timeout=TIMEOUT)
        except Exception as e:
            return ManifestResult(FAILED, detail=f"update list download failed: {e}")
        if resp.status_code == 404 and attempt == 1:
            continue                      # pruned between the list and the download
        if resp.status_code == 404:
            return ManifestResult(UNAVAILABLE, detail="the signed update list was replaced while it was read")
        if resp.status_code != 200:
            return ManifestResult(FAILED, detail=f"update list download returned HTTP {resp.status_code}")
        return seq, resp.content
    return ManifestResult(UNAVAILABLE, detail="the signed update list was replaced while it was read")


def _fetch_memoized(release_url: str, fresh: bool) -> Union[Tuple[int, bytes], ManifestResult]:
    """The network read, kept for MEMO_SECONDS; one at a time, so a reader that waited finds the
    answer the one before it got. Only an envelope is kept: a failed lookup is asked again."""
    from shared import data_http
    with _memo_lock:
        kept = _memo.get(release_url)
        if not fresh and kept is not None and _clock() - kept[0] < MEMO_SECONDS:
            LOGGER.debug("Data update: the update list read %.0f s ago serves", _clock() - kept[0])
            return kept[1], kept[2]
        fetched = _fetch_envelope(data_http.get, release_url)
        if not isinstance(fetched, ManifestResult):          # (a ManifestResult is a tuple too)
            _memo[release_url] = (_clock(), fetched[0], fetched[1])
        return fetched


def read_manifest(get=None, *, release_url: str = RELEASE_API, state_file: Optional[str] = None,
                  keys: Optional[Mapping[str, str]] = None, revoked=None,
                  shipped_floor: Optional[int] = None, fresh: bool = False) -> ManifestResult:
    """Find, download, verify and accept the newest generation of the list. With no ``get``, the
    read goes through the data session and is kept for later readers (``fresh`` reads anew)."""
    from shared import data_signing
    if not data_signing.pinned_keys(keys):
        # Nothing could be verified: say so at once, without asking GitHub (whose answer,
        # "no list yet", read as "unavailable right now; try later").
        return ManifestResult(UNVERIFIED, detail=data_signing.NO_KEY_PINNED)
    fetched = _fetch_memoized(release_url, fresh) if get is None else _fetch_envelope(get, release_url)
    if isinstance(fetched, ManifestResult):
        return fetched
    seq, envelope = fetched
    return accept_envelope(envelope, seq, keys=keys, revoked=revoked, state_file=state_file,
                           shipped_floor=shipped_floor)


def accept_envelope(envelope: bytes, seq: int, *, keys: Optional[Mapping[str, str]] = None, revoked=None,
                    state_file: Optional[str] = None, shipped_floor: Optional[int] = None,
                    write_floor: bool = True) -> ManifestResult:
    """Steps 4-5 for an envelope named for ``seq``, however it arrived: from the release
    (:func:`read_manifest`) or from an offline data pack (``shared/offline_pack.py``). The
    signatures by a pinned, non-revoked key, then the format, then the name's sequence against
    the list's own, then this computer's floor (with ``state_file``). ``write_floor`` raises the
    saved floor to ``seq``; without it the floor is only checked (a pack being looked at: its
    floor is written when the user installs from it)."""
    from shared import data_signing, data_state
    try:
        manifest_bytes, key_id = data_signing.verify_envelope(envelope, keys, revoked)
    except data_signing.VerificationError as e:
        return ManifestResult(UNVERIFIED, sequence=seq, detail=str(e))
    try:
        manifest = json.loads(manifest_bytes.decode('utf-8'))
    except (UnicodeDecodeError, ValueError) as e:
        return ManifestResult(UNVERIFIED, sequence=seq, detail=f"the signed list is not JSON: {e}")
    if not isinstance(manifest, dict) or manifest.get('format') != MANIFEST_FORMAT \
            or not isinstance(manifest.get('artifacts'), dict):
        return ManifestResult(UNVERIFIED, sequence=seq, detail="the signed list has an unknown format")
    if manifest.get('sequence') != seq:
        return ManifestResult(UNVERIFIED, sequence=seq,
                              detail=f"the list says sequence {manifest.get('sequence')!r} but is named {seq}")
    if state_file:
        try:
            (data_state.accept_sequence if write_floor else data_state.check_sequence)(
                state_file, seq, shipped_floor)
        except data_state.RollbackRefused as e:
            return ManifestResult(UNVERIFIED, sequence=seq, detail=str(e))
        except OSError as e:
            return ManifestResult(FAILED, sequence=seq, detail=f"{STATE_NOT_SAVED}: {e}")
    return ManifestResult(VERIFIED, manifest=manifest, sequence=seq, key_id=key_id)


def offers(manifest: dict, app_version: str, known: Callable[[str], bool] = lambda name: True,
           problems: Optional[dict] = None) -> dict:
    """``{name: Offer}`` for the entries this build knows and can use; the others' reasons go to
    ``problems`` (and the log)."""
    out = {}
    seq = manifest.get('sequence', 0)
    for name, entry in (manifest.get('artifacts') or {}).items():
        if not known(name):
            continue
        try:
            out[name] = parse_offer(name, entry, sequence=seq, app_version=app_version)
        except ValueError as e:
            LOGGER.warning("Data update: list entry %s skipped: %s", name, e)
            if problems is not None:
                problems[name] = str(e)
    return out
