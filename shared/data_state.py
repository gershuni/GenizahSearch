# -*- coding: utf-8 -*-
"""What this computer has accepted from the research-data update list: the rollback floors.

``<data dir>/data_manager_state.json``::

    {"state_format": 1, "max_sequence": 17,
     "installed": {"pgp.db": {"version": "2.3.0", "sha256": "...", "sequence": 17}, ...}}

* The list's floor is ``max(saved max_sequence, MIN_MANIFEST_SEQUENCE)``: a list below it is
  refused (an older, validly signed list replayed), an equal one is the same list read again.
  ``max_sequence`` is raised and written before any download starts.
* An installed artifact's version is a floor of its own (``shared/data_manifest.py::version_allows``,
  fed from ``installed_record``): an update installs
  only a newer version, a repair the same or a newer one. Only removing a downloaded copy goes
  back, to the copy the installed app came with.
* ``matched``: a copy with no version of its own (one an earlier installer left) that was found to
  be byte for byte the list's file, with its path, size and time (``record_matched``): it counts as
  that version, so an upgrade is not offered what it already has (owner, 2026-12-09).
* Writes are durable: a temporary file beside the state, flushed and ``fsync``-ed, then one
  replace (``shared/atomic_io.replace_file``), then the folder ``fsync``-ed where the system
  allows it. An interrupted write leaves the previous state.
* A missing file and a damaged one are told apart and logged apart; a damaged one is renamed
  aside (``.bad-<UTC stamp>``) and the shipped floor is used.
* The highest sequence accepted is also kept outside the data folder, in
  ``<base>/update-floor.json`` (``shared/data_location.py::update_floor_path``), for the user's
  own data folder only. The floor is the highest of the three: the shipped one, the data folder's
  and the base's. So a data folder that is replaced, set up afresh or (later) chosen elsewhere
  never lowers it. It is seeded from the data folder's at the desktop's startup check, and
  raised with it whenever a list is accepted.

Anyone who can write to the local data folder can delete this file and replace the databases
directly; that is outside this protection, which guards the download path, not the local disk.
"""
from __future__ import annotations

import datetime
import json
import logging
import os
from typing import Optional, Tuple

from shared import data_location
from shared.atomic_io import replace_file

LOGGER = logging.getLogger("genizah." + __name__)

STATE_FILENAME = 'data_manager_state.json'
STATE_FORMAT = 1
BASE_FLOOR_FORMAT = 1

OK = 'ok'
MISSING = 'missing'
MALFORMED = 'malformed'


class RollbackRefused(Exception):
    """The list is older than one this computer has accepted (or than this build's floor)."""


def empty_state() -> dict:
    return {'state_format': STATE_FORMAT, 'max_sequence': 0, 'installed': {}}


def state_path(data_dir: str) -> str:
    return os.path.join(data_dir, STATE_FILENAME)


def write_state_durable(path: str, state: dict) -> None:
    """Write ``state`` so that a crash leaves either the old file or the new one, whole."""
    folder = os.path.dirname(path) or '.'
    os.makedirs(folder, exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}"
    data = (json.dumps(state, indent=1, sort_keys=True) + '\n').encode('utf-8')
    try:
        with open(tmp, 'wb') as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        replace_file(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    _fsync_dir(folder)


def _fsync_dir(folder: str) -> None:
    if os.name == 'nt':
        return                        # Windows cannot open a folder for fsync
    try:
        fd = os.open(folder, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _valid(state) -> bool:
    if not isinstance(state, dict) or state.get('state_format') != STATE_FORMAT:
        return False
    seq = state.get('max_sequence')
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        return False
    installed = state.get('installed')
    if not isinstance(installed, dict):
        return False
    return all(isinstance(k, str) and isinstance(v, dict) for k, v in installed.items())


def load_state(path: str) -> Tuple[dict, str]:
    """``(state, OK | MISSING | MALFORMED)``. A damaged file is renamed aside."""
    try:
        with open(path, 'rb') as f:
            raw = f.read()
    except FileNotFoundError:
        LOGGER.info("Data manager: no saved update-list state at %s; using the floor this build ships", path)
        return empty_state(), MISSING
    except OSError as e:
        LOGGER.warning("Data manager: the update-list state could not be read (%s); using the floor "
                       "this build ships", e)
        return empty_state(), MALFORMED
    try:
        state = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        state = None
    if _valid(state):
        return state, OK
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    aside = f"{path}.bad-{stamp}"
    try:
        os.replace(path, aside)
    except OSError:
        aside = '(could not be renamed aside)'
    LOGGER.warning("Data manager: the saved update-list state is damaged; kept as %s, using the floor "
                   "this build ships", aside)
    return empty_state(), MALFORMED


def shipped_floor() -> int:
    from shared.data_signing_keys import MIN_MANIFEST_SEQUENCE
    return MIN_MANIFEST_SEQUENCE


def effective_floor(state: dict, shipped: Optional[int] = None, base: int = 0) -> int:
    shipped = shipped_floor() if shipped is None else shipped
    return max(int(state.get('max_sequence', 0) or 0), shipped, base)


def base_floor_file(path: str) -> Optional[str]:
    """``<base>/update-floor.json`` when ``path`` is the state of the user's own data folder
    (``data_location.data_dir()``); None for any other state file, a test's or a tool's."""
    try:
        mine = state_path(data_location.data_dir())
        same = os.path.normcase(os.path.abspath(path)) == os.path.normcase(os.path.abspath(mine))
    except (OSError, ValueError, TypeError):
        return None
    return data_location.update_floor_path() if same else None


def load_base_floor(path: Optional[str]) -> int:
    """The base floor's sequence, or 0 when there is none. A damaged file is logged and read as 0;
    the next raise writes it again."""
    if not path:
        return 0
    try:
        with open(path, 'rb') as f:
            raw = f.read()
    except FileNotFoundError:
        return 0
    except OSError as e:
        LOGGER.warning("Data manager: the update-list floor %s could not be read (%s)", path, e)
        return 0
    try:
        data = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        data = None
    seq = data.get('max_sequence') if isinstance(data, dict) and data.get('format') == BASE_FLOOR_FORMAT else None
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        LOGGER.warning("Data manager: the update-list floor %s is damaged; it is written again "
                       "when a list is next accepted", path)
        return 0
    return seq


def raise_base_floor(path: Optional[str], sequence: int) -> None:
    """Raise the base floor to ``sequence``, durably; never lower it."""
    if path and sequence > load_base_floor(path):
        write_state_durable(path, {'format': BASE_FLOOR_FORMAT, 'max_sequence': sequence})


def seed_base_floor(data_dir: Optional[str] = None) -> None:
    """Raise the base floor to the data folder's own (the desktop's startup check). Best effort:
    a failure is logged, and the floor is raised again when a list is next accepted."""
    path = state_path(data_dir or data_location.data_dir())
    base = base_floor_file(path)
    if base is None or not os.path.isfile(path):
        return
    try:
        state, _status = load_state(path)
        raise_base_floor(base, int(state.get('max_sequence', 0) or 0))
    except OSError as e:
        LOGGER.warning("Data manager: the update-list floor %s could not be saved (%s)", base, e)


def check_sequence(path: str, sequence: int, shipped: Optional[int] = None) -> dict:
    """Refuse a verified list of ``sequence`` below the floor, writing nothing (a look at an offline
    data pack: the floor is raised only when the user installs from it). Returns the state."""
    state, _status = load_state(path)
    floor = effective_floor(state, shipped, load_base_floor(base_floor_file(path)))
    if sequence < floor:
        raise RollbackRefused(f"this update list ({sequence}) is older than one already accepted ({floor})")
    return state


def accept_sequence(path: str, sequence: int, shipped: Optional[int] = None) -> dict:
    """Accept a verified list of ``sequence``: refuse one below the floor, else raise the saved
    floor to it (written durably before anything downloads), and the base floor with it.
    Returns the state."""
    state = check_sequence(path, sequence, shipped)
    if sequence > int(state.get('max_sequence', 0) or 0):
        state['max_sequence'] = sequence
        write_state_durable(path, state)
    raise_base_floor(base_floor_file(path), sequence)
    return state


def installed_record(state: dict, name: str) -> Optional[dict]:
    rec = (state.get('installed') or {}).get(name)
    return rec if isinstance(rec, dict) else None


def record_installed(path: str, name: str, version: str, sha256: str, sequence: int) -> None:
    state, _status = load_state(path)
    state.setdefault('installed', {})[name] = {'version': version, 'sha256': sha256, 'sequence': sequence}
    write_state_durable(path, state)


def record_matched(path: str, name: str, *, file: str, size: int, mtime_ns: int, sha256: str,
                   version: str) -> None:
    """``name``'s copy at ``file``, which has no version of its own (one an earlier installer left), is
    byte for byte the list's ``version``: kept with the copy's size and time, so the next start reads
    the version here instead of hashing the file again (``data_catalog.matched_version``)."""
    state, status = load_state(path)
    if status == MALFORMED:
        return      # just renamed aside: writing now would replace it with an empty state
    state.setdefault('matched', {})[name] = {'file': file, 'size': size, 'mtime_ns': mtime_ns,
                                             'sha256': sha256, 'version': version}
    write_state_durable(path, state)


def forget_installed(path: str, name: str) -> None:
    state, status = load_state(path)
    if status == OK and name in state.get('installed', {}):
        del state['installed'][name]
        write_state_durable(path, state)
