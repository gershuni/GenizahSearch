# -*- coding: utf-8 -*-
"""Every database and index the desktop can use, what is on disk for each, and what may be done.

The Data Manager (``desktop/data_manager.py``) lists one row per :class:`ArtifactSpec`. Three
things are kept apart, as in ``desktop/data_update.py``:

* **on disk** (:func:`inspect_artifact`, run off the UI thread): absent; installed, beside the
  program or downloaded, with its version; corrupt (the file is there but is not a readable
  database, or a full check fails); incompatible (this build's reader refuses it, e.g. a schema
  version it does not serve); :func:`missing` is the cheap question (no file opened);
* **the offer** (``shared/data_manifest.py::Offer``, from the verified list): newer, the same,
  older, or none;
* **the attempt** (the run's own states: queued, downloading, verifying, cancelled, failed).

:func:`decide` turns the first two into the row's status word and its actions; the screen
overlays the attempt. A downloaded copy sits under ``%LOCALAPPDATA%\\GenizahSearchPro\\data\\<dir>``,
which every service reads before a copy in the program's folder (``Config.INTERNAL_DIR``), so
removing a downloaded copy brings back that one (or nothing, for an optional database). The
installer carries no research data: in an installed app a copy in the program's folder is one an
earlier version of the app left there (:func:`bundled_word`); run from source, it is the checkout's
own file.

``ArtifactSpec.recommended`` marks what a new installation is offered first (the search index and
every database the installer used to carry, except visual similarity): the first-run box
(``desktop/first_run_data.py``) ticks those, and Settings lists them with an "Install ..." button
when one is missing. Visual similarity and the corpus are one click in the Data Manager.

``ArtifactSpec.follows`` is for a small database that completes another artifact and that the list may
gain after the app came out (the corrections of the transcriptions follow the search index). The update
check offers it to a computer that has what it follows and not it (:func:`completes_installed`), and a
new installation takes it with the recommended databases when the list has it. Until the list has one it
is nowhere named as missing: nothing opens for it, and its row in the Data Manager is hidden.

The corpus (``Transcriptions.txt``, CC BY) is listed as a download for the local index build: a
copy beside the program wins over a downloaded one (``shared/config.py``). The dictionaries
(Blau, Lane, Friedman) and the discovery data are not listed: the desktop does
not read them. User data (saved joins, My Library) is never listed.
"""
from __future__ import annotations

import importlib
import logging
import os
import sqlite3
import sys
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional, Tuple

from shared import data_location
from shared.thread_local_db import sqlite_file_uri
from shared.data_manifest import is_newer, version_allows

LOGGER = logging.getLogger("genizah." + __name__)

SQLITE = 'sqlite'
INDEX = 'tantivy-index'
PASSAGE = 'passage-index'          # the letter-level index (shared/passage_package.py)
FILE = 'file'
#: The indexes: folders with a download and a local build each, never a database's file.
INDEX_KINDS = (INDEX, PASSAGE)
LETTER_LEVEL_NAME = 'letter-level-index'
CORPUS_NAME = 'Transcriptions.txt'

SQLITE_HEADER = b"SQLite format 3\x00"

# On disk
ABSENT = 'absent'
INSTALLED = 'installed'
CORRUPT = 'corrupt'
INCOMPATIBLE = 'incompatible'
# Row status words beyond those (the attempt's words come from the run)
REMOVABLE = 'removable'
QUEUED = 'queued'
DOWNLOADING = 'downloading'
VERIFYING = 'verifying'
CANCELLED = 'cancelled'
RETRYABLE = 'retryable'
FAILED = 'failed'

BUNDLED = 'bundled'
DOWNLOADED = 'downloaded'
BUILT_HERE = 'built here'

#: The older (V0.7) transcriptions' file. A search index built on the computer also holds its pages
#: when it sits beside the program (``shared/indexer.py::iter_corpus_pages``); the published index
#: never does, so a download in place of such an index loses them (``replacing_built_index``).
V07_CORPUS_NAME = 'AllGenizah_OLD.txt'

# Actions
DOWNLOAD = 'download'
UPDATE = 'update'
REPAIR = 'repair'
REMOVE = 'remove'
CHECK = 'check'
BUILD = 'build'


@dataclass(frozen=True)
class ArtifactSpec:
    name: str                       # the list's key, and the file name for a file artifact
    label: str
    powers: str                     # one line: what it gives the user
    kind: str = SQLITE
    subdir: str = ''                # under the data folder and the bundle alike ('' = their root)
    version_tables: Tuple[str, ...] = ()   # where the file's own version is (key 'version')
    check: str = ''                 # 'module:function(conn) -> reason or ""': this build's reader
    reset: str = ''                 # 'module:function()': closes the service's connection
    optional: bool = True
    bundle_root: str = 'internal'   # where a copy in the program's folder is: 'internal' (the
                                    # bundle, Config.INTERNAL_DIR) or 'base' (beside the program)
    recommended: bool = False       # offered, ticked, to a new installation (desktop/first_run_data.py)
    follows: str = ''               # the artifact this database completes (see the module docstring)

    @property
    def filename(self) -> str:
        return self.name

    @property
    def with_the_databases(self) -> bool:
        """Taken together with the recommended ones, under their one tickbox."""
        return self.recommended or bool(self.follows)


SPECS: Tuple[ArtifactSpec, ...] = (
    ArtifactSpec('main-index', 'Search index', 'Every text search in the transcriptions',
                 kind=INDEX, optional=False, recommended=True),
    ArtifactSpec(LETTER_LEVEL_NAME, 'Letter-level index',
                 'Letter-level search in Parallels Search: parallels found letter by letter',
                 kind=PASSAGE, recommended=True),
    ArtifactSpec('pgp.db', 'PGP documents',
                 'Princeton Geniza Project descriptions, dates, people and tags',
                 subdir='pgp_data', version_tables=('meta',),
                 reset='shared.document_service:reset_pgp_service', recommended=True),
    ArtifactSpec('fjms_enrichment.db', 'Friedberg catalogue details and joins',
                 'From the Friedberg Genizah Project (FJMS): catalogue details, criteria filters and joins',
                 subdir='fist_data', version_tables=('meta',),
                 reset='shared.fjms_service:reset_fjms_service', recommended=True),
    ArtifactSpec('visual_similarity.db', 'Visual similarity', 'Similar-looking fragments (join suggestions)',
                 subdir='fist_data', version_tables=('vs_metadata',),
                 reset='shared.visual_similarity_service:reset_vs_service'),
    ArtifactSpec('nli_crossref.db', 'National Library of Israel links', 'National Library of Israel record links',
                 subdir='nli_data', version_tables=('meta',),
                 reset='shared.nli_crossref_service:reset_nli_crossref_service', recommended=True),
    ArtifactSpec('fgp_transcriptions.db', 'FGP transcriptions',
                 'Friedberg Genizah Project transcriptions and the scholarly transcriptions search',
                 subdir='fgp_data', version_tables=('fgp_meta', 'meta'),
                 reset='shared.fgp_service:reset_fgp_service', recommended=True),
    ArtifactSpec('readings.db', 'New automatic readings (MiDRASH-Dicta)',
                 'Newer automatic transcriptions, searched and shown beside MiDRASH-v0.8',
                 subdir='readings_data', version_tables=('meta',), check='shared.readings_data:_validate',
                 reset='shared.new_readings:close_installed', recommended=True),
    ArtifactSpec('new_pages.db', 'Pages without a MiDRASH-v0.8 text',
                 'New automatic readings of pages that MiDRASH-v0.8 has no transcription of',
                 subdir='readings_data', version_tables=('meta',), check='shared.new_pages:_validate',
                 reset='shared.new_pages:close_installed', follows='readings.db'),
    ArtifactSpec('text_corrections.db', 'Corrections to the transcriptions',
                 "Takes out of a page's transcription a text that belongs to another manuscript",
                 subdir='text_corrections_data', version_tables=('meta',), check='shared.text_corrections:_validate',
                 reset='shared.text_corrections:reset_text_corrections', follows='main-index'),
    ArtifactSpec('word_positions.db', 'Word places on the images',
                 'On Browse, point at a word to see it on the image, or at the image to find its word',
                 subdir='word_positions_data', check='shared.word_positions_service:_validate',
                 reset='shared.word_positions_service:reset_word_positions_service', recommended=True),
    ArtifactSpec('catalog_text.db', 'Catalogue text', 'Catalog mode: search in catalogue descriptions',
                 subdir='catalog_data', check='shared.catalog_text_service:_validate',
                 reset='shared.catalog_text_service:reset_catalog_text_service', recommended=True),
    ArtifactSpec('shelfmark_tree.db', 'Shelfmark map', 'Pick from the shelf; previous and next in shelf order',
                 subdir='shelfmark_tree_data', check='shared.shelfmark_tree_service:_validate',
                 reset='shared.shelfmark_tree_service:reset_shelfmark_tree_service', recommended=True),
    ArtifactSpec('libraries_translations.db', 'Title translations',
                 'English and Hebrew translations of catalogue titles', recommended=True),
    ArtifactSpec(CORPUS_NAME, 'Transcriptions (MiDRASH)',
                 'The text the search index is built from on this computer (CC BY 4.0, '
                 'doi.org/10.5281/zenodo.17734473)', kind=FILE, subdir='corpus', bundle_root='base'),
)

BY_NAME: Dict[str, ArtifactSpec] = {s.name: s for s in SPECS}


def spec(name: str) -> Optional[ArtifactSpec]:
    return BY_NAME.get(name)


def recommended_specs(kind: Optional[str] = None) -> Tuple[ArtifactSpec, ...]:
    """The recommended artifacts, in the list's order; only those of ``kind`` when given."""
    return tuple(s for s in SPECS if s.recommended and (kind is None or s.kind == kind))


def user_data_dir() -> str:
    """Where downloaded data goes (the bundled location is read-only)."""
    return data_location.data_dir()


def bundle_dir(root: str = 'internal') -> str:
    from shared.config import Config
    return Config.BASE_DIR if root == 'base' else Config.INTERNAL_DIR


#: The credit written beside the installed transcriptions file (CC BY: the credit goes with the
#: copy). Removed with it, by the Data Manager and by the uninstaller.
CORPUS_ATTRIBUTION_NAME = 'ATTRIBUTION.txt'


def corpus_attribution_path(corpus_path: str) -> str:
    return os.path.join(os.path.dirname(corpus_path), CORPUS_ATTRIBUTION_NAME)


def write_corpus_attribution(corpus_path: str) -> bool:
    """The transcriptions' credit beside ``corpus_path`` (shared/export_utils.py). A failure is
    logged and does not undo the install."""
    from shared.export_utils import MIDRASH_CORPUS_ATTRIBUTION
    path = corpus_attribution_path(corpus_path)
    try:
        with open(path, 'w', encoding='utf-8', newline='\n') as f:
            f.write(MIDRASH_CORPUS_ATTRIBUTION)
        return True
    except OSError:
        LOGGER.warning("Could not write %s beside the transcriptions", path, exc_info=True)
        return False


def use_downloaded_corpus(path: str) -> None:
    """After the corpus was downloaded: the local index build reads it, unless a copy beside
    the program (or one the user located) is there."""
    from shared.config import Config
    if not os.path.isfile(getattr(Config, 'FILE_V8', '') or ''):
        Config.FILE_V8 = path


def missing(name: str, data_dir: Optional[str] = None) -> bool:
    """Neither a downloaded copy of ``name`` nor one in the program's folder is on disk (no file
    is opened: fit for the UI thread). The corpus also counts as there when the local build has a
    copy beside the program, or one the user located (``Config.FILE_V8``). The index is never
    "missing" here: it has its own check (``desktop/index_download.py::index_present``)."""
    s = spec(name)
    if s is None or s.kind in INDEX_KINDS:
        return False
    downloaded, bundled = paths(s, data_dir)
    if os.path.isfile(downloaded) or os.path.isfile(bundled):
        return False
    if s.kind == FILE and s.name == CORPUS_NAME:
        from shared.config import Config
        return not os.path.isfile(getattr(Config, 'FILE_V8', '') or '')
    return True


def completes_installed(name: str) -> bool:
    """Is ``name`` a database that completes an artifact on this computer (``ArtifactSpec.follows``)? The
    index is looked at on disk: off the UI thread."""
    s = spec(name)
    if s is None or not s.follows:
        return False
    other = BY_NAME[s.follows]
    return inspect_artifact(other).present if other.kind in INDEX_KINDS else not missing(other.name)


def _resolve(dotted: str) -> Callable:
    module, _, func = dotted.partition(':')
    return getattr(importlib.import_module(module), func)


def reset_services() -> None:
    """Close every connection a listed service holds (they reopen on their next use)."""
    for s in SPECS:
        if not s.reset:
            continue
        try:
            _resolve(s.reset)()
        except Exception:
            LOGGER.exception("Data manager: closing %s failed", s.name)


# ── On disk ─────────────────────────────────────────────────────────


@dataclass
class DiskState:
    status: str = ABSENT            # ABSENT | INSTALLED | CORRUPT | INCOMPATIBLE
    source: Optional[str] = None    # BUNDLED | DOWNLOADED | BUILT_HERE
    path: Optional[str] = None
    version: Optional[str] = None
    detail: str = ''
    size: int = 0
    bundled_exists: bool = False
    bundled_version: Optional[str] = None
    built_from: Optional[Tuple[str, ...]] = None   # an index built here: the corpus files its build
                                                   # record names (None: no record to read)

    @property
    def present(self) -> bool:
        return self.status != ABSENT


def paths(s: ArtifactSpec, data_dir: Optional[str] = None, bundle: Optional[str] = None) -> Tuple[str, str]:
    """(the downloaded copy's path, the bundled copy's path)."""
    data_dir = data_dir or user_data_dir()
    bundle = bundle or bundle_dir(s.bundle_root)
    return (os.path.join(data_dir, s.subdir, s.filename), os.path.join(bundle, s.subdir, s.filename))


def file_version(path: str, tables=('meta',)) -> Optional[str]:
    """The version a database file reports (key ``version`` in the first table that has it)."""
    conn = None
    try:
        conn = sqlite3.connect(sqlite_file_uri(path, "mode=ro&immutable=1"), uri=True)
        for table in tables:
            try:
                row = conn.execute(f"SELECT value FROM {table} WHERE key = 'version'").fetchone()
            except sqlite3.Error:
                continue
            if row and row[0]:
                return str(row[0])
    except sqlite3.Error:
        return None
    finally:
        if conn is not None:
            conn.close()
    return None


def check_sqlite_file(path: str, s: ArtifactSpec, deep: bool = False,
                      cancelled: Callable[[], bool] = lambda: False) -> Tuple[str, Optional[str], str]:
    """``(INSTALLED | CORRUPT | INCOMPATIBLE, version, detail)`` for the database at ``path``.
    ``deep`` runs ``PRAGMA quick_check`` (seconds on a large file: never on the UI thread)."""
    try:
        with open(path, 'rb') as f:
            if f.read(len(SQLITE_HEADER)) != SQLITE_HEADER:
                return CORRUPT, None, "not a database"
    except OSError as e:
        return CORRUPT, None, f"cannot be read: {e}"
    conn = None
    try:
        conn = sqlite3.connect(sqlite_file_uri(path, "mode=ro&immutable=1"), uri=True)
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        if deep:
            conn.set_progress_handler(lambda: 1 if cancelled() else 0, 100_000)
            rows = [r[0] for r in conn.execute("PRAGMA quick_check").fetchall()]
            conn.set_progress_handler(None, 0)
            if rows != ['ok']:
                return CORRUPT, None, "damaged: " + "; ".join(str(r) for r in rows[:3])
        if s.check:
            reason, _meta = _resolve(s.check)(conn)
            if reason:
                return INCOMPATIBLE, None, reason
    except sqlite3.Error as e:
        return CORRUPT, None, f"damaged: {e}"
    finally:
        if conn is not None:
            conn.close()
    return INSTALLED, (file_version(path, s.version_tables) if s.version_tables else None), ''


def _inspect_index(index_dir: Optional[str]) -> DiskState:
    from shared.index_swap import live_index_path
    from shared.tantivy_commit import index_ready
    db = live_index_path(index_dir)
    # One the program opens: not a folder without its meta.json, nor one whose build did not finish
    if not index_ready(db):
        return DiskState(detail="no search index on this computer")
    source = BUILT_HERE
    version = None
    built_from = None
    detail = "built on this computer (no build record)"
    try:
        import json
        with open(os.path.join(db, 'index_source.json'), encoding='utf-8') as f:
            src = json.load(f)
        if isinstance(src, dict) and src.get('source') == DOWNLOADED:
            source, version = DOWNLOADED, src.get('version')
            detail = f"downloaded, built {src.get('built', '?')}"
    except (OSError, ValueError):
        built_from = _built_from(db)
        if built_from is not None:
            detail = ("built on this computer, with the V0.7 transcriptions" if V07_CORPUS_NAME in built_from
                      else "built on this computer")
    return DiskState(status=INSTALLED, source=source, path=db, version=version, detail=detail,
                     built_from=built_from)


def _built_from(db: str) -> Optional[Tuple[str, ...]]:
    """The corpus files the build record of the index at ``db`` names (``shared/index_provenance.py``),
    or None when there is no record or it cannot be read."""
    import json

    from shared.index_provenance import PROVENANCE_FILE
    try:
        with open(os.path.join(db, PROVENANCE_FILE), encoding='utf-8') as f:
            corpus = json.load(f).get('corpus')
        return tuple(str(c.get('name')) for c in corpus if isinstance(c, dict))
    except (OSError, ValueError, AttributeError, TypeError):
        return None


#: What the app says before a download replaces the search index built on this computer.
REPLACE_BUILT_V07 = ("The search index on this computer was built here, and it includes the older V0.7 "
                     "transcriptions. The downloaded index has the V0.8 transcriptions only, so searches "
                     "would no longer find the V0.7 pages. To get them back, the index would have to be "
                     "built here again.")
REPLACE_BUILT_UNKNOWN = ("The search index on this computer was built here, and there is no record of what it "
                         "was built from. If it includes the older V0.7 transcriptions, those pages would be "
                         "lost: the downloaded index has the V0.8 transcriptions only.")
REPLACE_BUILT_V08 = "The search index on this computer was built here. The downloaded index will replace it."


def replacing_built_index(disk: DiskState) -> str:
    """The warning (English; the window translates it) before a download replaces ``disk``, the
    search index: '' when it was not built on this computer. An index built here may hold the V0.7
    pages, which the published one never does."""
    if disk.source != BUILT_HERE or not disk.present:
        return ''
    if disk.built_from is None:
        return REPLACE_BUILT_UNKNOWN
    return REPLACE_BUILT_V07 if V07_CORPUS_NAME in disk.built_from else REPLACE_BUILT_V08


def passage_root(index_dir: Optional[str] = None) -> str:
    """The letter-level index's folder (``Config.PASSAGE_INDEX_DIR``, under the index folder)."""
    from shared.config import Config
    return os.path.join(index_dir, 'passage_index') if index_dir else Config.PASSAGE_INDEX_DIR


def _inspect_passage(root: str) -> DiskState:
    """The letter-level index in ``root/current``: downloaded (its ``index_source.json``) or
    built here. File checks only; Check opens it (``check_passage``)."""
    from shared import passage_package as pp
    live = os.path.join(root, pp.LIVE_DIRNAME)
    if not all(os.path.isfile(os.path.join(live, n)) for n in pp.FILES):
        return DiskState(detail="no letter-level index on this computer")
    size = pp.index_bytes(live)
    src = pp.source_record(live)
    if src is not None and src.get('source') == DOWNLOADED:
        return DiskState(status=INSTALLED, source=DOWNLOADED, path=live, version=src.get('version'), size=size)
    return DiskState(status=INSTALLED, source=BUILT_HERE, path=live, detail="built on this computer", size=size)


def passage_offer_fits(offer) -> bool:
    """The list's letter-level index has this build's layout (another is refused after the
    download: offer none)."""
    from shared.passage_index import layout_fingerprint
    return (getattr(offer, 'extra', None) or {}).get('layout') == layout_fingerprint()


def _same_path(a: str, b: str) -> bool:
    return os.path.normcase(os.path.abspath(a)) == os.path.normcase(os.path.abspath(b))


def matched_version(state: Optional[dict], name: str, path: str) -> Optional[str]:
    """The list's version that the copy at ``path`` was found to be, byte for byte, while it is the
    same file (path, size and time unchanged): ``data_state.record_matched``. None otherwise."""
    rec = ((state or {}).get('matched') or {}).get(name)
    if not isinstance(rec, dict) or not isinstance(rec.get('version'), str) or not rec['version']:
        return None
    try:
        st = os.stat(path)
    except OSError:
        return None
    if not _same_path(str(rec.get('file') or ''), path):
        return None
    if rec.get('size') != st.st_size or rec.get('mtime_ns') != st.st_mtime_ns:
        return None
    return rec['version']


def inspect_artifact(s: ArtifactSpec, data_dir: Optional[str] = None, bundle: Optional[str] = None,
                     state: Optional[dict] = None, deep: bool = False, index_dir: Optional[str] = None,
                     cancelled: Callable[[], bool] = lambda: False) -> DiskState:
    """What the app reads for ``s`` now. Off the UI thread: it opens the file."""
    if s.kind == INDEX:
        return _inspect_index(index_dir)
    if s.kind == PASSAGE:
        return _inspect_passage(passage_root(index_dir))
    downloaded, bundled = paths(s, data_dir, bundle)
    bundled_exists = os.path.isfile(bundled)
    bundled_version = None
    if os.path.isfile(downloaded):
        path, source = downloaded, DOWNLOADED
    elif bundled_exists:
        path, source = bundled, BUNDLED
    else:
        return DiskState(bundled_exists=False)
    try:
        size = os.path.getsize(path)
    except OSError:
        size = 0
    if s.kind == SQLITE:
        status, version, detail = check_sqlite_file(path, s, deep, cancelled)
        if source == DOWNLOADED and bundled_exists and s.version_tables:
            bundled_version = file_version(bundled, s.version_tables)
    else:
        status, version, detail = INSTALLED, None, ''
    if version is None and source == DOWNLOADED and state:
        rec = (state.get('installed') or {}).get(s.name)
        if isinstance(rec, dict) and isinstance(rec.get('version'), str):
            version = rec['version']
    if version is None and status == INSTALLED and state:
        version = matched_version(state, s.name, path)
    return DiskState(status=status, source=source, path=path, version=version, detail=detail, size=size,
                     bundled_exists=bundled_exists, bundled_version=bundled_version)


# ── What the row says and offers ────────────────────────────────────


@dataclass
class Row:
    name: str
    status: str
    detail: str = ''
    actions: Tuple[str, ...] = ()
    disk: DiskState = field(default_factory=DiskState)
    offer: object = None


def decide(s: ArtifactSpec, disk: DiskState, offer=None, list_note: str = '',
           corpus_available: bool = False) -> Row:
    """The row's status word, detail and actions from the disk and the verified offer (None: the
    list does not offer it, or no verified list). The attempt's state is overlaid by the screen."""
    actions = []
    detail = disk.detail
    status = disk.status
    if s.kind == PASSAGE and offer is not None and not passage_offer_fits(offer):
        offer, detail = None, "the update list's copy is for another version of the app"
    if s.kind in INDEX_KINDS:
        if offer is not None and not disk.present:
            actions.append(DOWNLOAD)
        elif offer is not None and disk.source == DOWNLOADED and is_newer(offer.version, disk.version):
            actions.append(UPDATE)
            detail = f"version {offer.version} available"
        elif offer is not None and disk.present and version_allows(offer.version, disk.version, repair=True):
            actions.append(REPAIR)
        if corpus_available:
            actions.append(BUILD)
        return Row(s.name, status, detail, tuple(actions), disk, offer)

    if status == ABSENT:
        detail = "not installed"
        if offer is not None:
            actions.append(DOWNLOAD)
    elif status in (CORRUPT, INCOMPATIBLE):
        if offer is not None and version_allows(offer.version, disk.version, repair=True):
            actions.append(REPAIR)
    else:
        if offer is not None:
            if version_allows(offer.version, disk.version, repair=False):
                actions.append(UPDATE)
                detail = f"version {offer.version} available"
            elif disk.version and not version_allows(offer.version, disk.version, repair=True):
                detail = "installed version is newer than the update list"
            else:
                actions.append(REPAIR)
        if disk.source == DOWNLOADED and UPDATE not in actions and offer is None:
            status = REMOVABLE
            detail = detail or "downloaded copy; the update list does not offer it now"
    if disk.present:
        actions.append(CHECK)
    if disk.source == DOWNLOADED:
        actions.append(REMOVE)
    if list_note and not actions:
        detail = f"{detail} ({list_note})" if detail else list_note
    return Row(s.name, status, detail, tuple(actions), disk, offer)


def frozen_build() -> bool:
    """Run as the installed app (PyInstaller), not from a checkout."""
    return bool(getattr(sys, 'frozen', False))


def bundled_word(frozen: Optional[bool] = None) -> str:
    """Where a copy in the program's folder comes from, for the Data Manager's Source column.
    The installer carries no research data, so in an installed app such a copy was left there by
    an earlier version; run from source, it is the checkout's own file."""
    frozen = frozen_build() if frozen is None else frozen
    return "from an earlier version of the app" if frozen else "in the program folder"


#: The Remove confirmation: (a version of its own?, what comes back, installed app?) -> template.
#: What comes back is a copy in the program's folder ('version' when its version is known,
#: 'copy' when not) or nothing ('none'). Each template is translated before it is filled, so a
#: translation table can carry it.
REMOVE_TEMPLATES = {
    (True, 'version', True): "Remove the downloaded version {version} of {label}? The app will then use "
                             "the copy an earlier version of the app left, version {bundled}.",
    (True, 'copy', True): "Remove the downloaded version {version} of {label}? The app will then use the "
                          "copy an earlier version of the app left.",
    (True, 'version', False): "Remove the downloaded version {version} of {label}? The app will then use "
                              "the copy in the program folder, version {bundled}.",
    (True, 'copy', False): "Remove the downloaded version {version} of {label}? The app will then use the "
                           "copy in the program folder.",
    (False, 'version', True): "Remove the downloaded copy of {label}? The app will then use the copy an "
                              "earlier version of the app left, version {bundled}.",
    (False, 'copy', True): "Remove the downloaded copy of {label}? The app will then use the copy an "
                           "earlier version of the app left.",
    (False, 'version', False): "Remove the downloaded copy of {label}? The app will then use the copy in "
                               "the program folder, version {bundled}.",
    (False, 'copy', False): "Remove the downloaded copy of {label}? The app will then use the copy in the "
                            "program folder.",
}
for _frozen in (True, False):
    REMOVE_TEMPLATES[(True, 'none', _frozen)] = (
        "Remove the downloaded version {version} of {label}? The app will have none until it is "
        "downloaded again.")
    REMOVE_TEMPLATES[(False, 'none', _frozen)] = (
        "Remove the downloaded copy of {label}? The app will have none until it is downloaded again.")
del _frozen


def remove_confirmation(s: ArtifactSpec, disk: DiskState, tr: Callable[[str], str] = lambda t: t,
                        value: Callable[[str], str] = str, frozen: Optional[bool] = None) -> str:
    """The sentence the Remove confirmation shows, naming what goes and what comes back.
    ``tr`` translates the template and the label before they are filled; ``value`` wraps each
    version (a left-to-right isolate in a right-to-left window)."""
    back = ('none' if not disk.bundled_exists else 'version' if disk.bundled_version else 'copy')
    frozen = frozen_build() if frozen is None else frozen
    template = tr(REMOVE_TEMPLATES[(bool(disk.version), back, frozen)])
    return template.format(version=value(disk.version or ''), label=tr(s.label),
                           bundled=value(disk.bundled_version or ''))
