# -*- coding: utf-8 -*-
"""Where the desktop keeps the data it downloads and saves: every path under the program's
per-user folder, ``%LOCALAPPDATA%\\GenizahSearchPro``, comes from here.

Until this module, about twenty places wrote that folder out by hand, each reading
``LOCALAPPDATA`` itself. They all agree when ``LOCALAPPDATA`` is set, which it always is on
Windows. They disagree when it is not (a Linux developer machine, the web server), and each
keeps its own behaviour there, named by ``without_localappdata``:

* ``HOME``: ``~/GenizahSearchPro/data``. The Data Manager (``shared/data_catalog.py``),
  ``Config.DOWNLOADED_CORPUS`` and the visual-similarity cache.
* ``RELATIVE``: ``GenizahSearchPro/data``, relative to the working folder. The PGP, FJMS,
  NLI cross-reference, FGP, visual-similarity and translation services.
* ``NONE``: no downloaded copy is looked for; the service reads the copy beside the code.
  The Blau, Lane, Friedman, catalogue-text and shelf-tree services.

A later change may unify them; this module only gives them one home, so that the folder the
data is kept in can later be chosen by the user (``root()``) in one place.

Pure Python: no Qt, and no import of ``shared.config``, which imports this module. The
environment is read when a function is called, never at import, because tests change
``LOCALAPPDATA``.

The program owns exactly the folders ``owned_entries`` lists. Nothing else under the base folder
is the program's to read, copy or delete: a developer's machine may keep unrelated work there.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import List, Optional

#: The program's folder, under ``LOCALAPPDATA`` and inside a folder the user chooses.
APP_FOLDER = "GenizahSearchPro"

#: What a caller has always done when ``LOCALAPPDATA`` is not set (see the module docstring).
HOME = "home"
RELATIVE = "relative"
NONE = "none"
_MODES = (HOME, RELATIVE, NONE)

#: The update list's floor kept beside the data, whatever folder holds the data
#: (``shared/data_state.py``).
UPDATE_FLOOR_FILENAME = "update-floor.json"


def _local_appdata() -> str:
    """``LOCALAPPDATA``, or ``''`` when it is not set or empty."""
    return os.environ.get("LOCALAPPDATA", "")


def base_dir() -> str:
    """``%LOCALAPPDATA%\\GenizahSearchPro``: the program's per-user folder.

    With ``LOCALAPPDATA`` not set, ``~/GenizahSearchPro``, the fallback the Data Manager has
    always used. (Set but empty, the folder name alone, relative, as before.)
    """
    return os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")), APP_FOLDER)


def root() -> str:
    """The folder that holds the data. Today it is always ``base_dir()``."""
    return base_dir()


def index_dir() -> str:
    """``<root>\\Index``: the installed copy's index folder (``Config.INDEX_DIR`` when neither
    ``GENIZAH_INDEX_DIR``, the portable folder nor the legacy folder decides it)."""
    return os.path.join(root(), "Index")


def data_dir(*, without_localappdata: str = HOME) -> Optional[str]:
    """``<root>\\data``: where downloaded databases and the corpus go.

    ``without_localappdata`` names what the caller does when ``LOCALAPPDATA`` is not set: see
    the module docstring. Only ``NONE`` can return ``None``.
    """
    if without_localappdata not in _MODES:
        raise ValueError(f"without_localappdata must be one of {_MODES}, not {without_localappdata!r}")
    if _local_appdata():
        return os.path.join(root(), "data")
    if without_localappdata == HOME:
        return os.path.join(base_dir(), "data")
    if without_localappdata == RELATIVE:
        return os.path.join(APP_FOLDER, "data")
    return None


def data_path(*parts: str, without_localappdata: str = HOME) -> Optional[str]:
    """A path under ``data_dir()``, for example ``data_path('pgp_data', 'pgp.db')``; ``None``
    when ``data_dir`` is."""
    folder = data_dir(without_localappdata=without_localappdata)
    return None if folder is None else os.path.join(folder, *parts)


def cache_dir(name: str) -> Optional[str]:
    """``<root>\\cache\\<name>``, or ``None`` when ``LOCALAPPDATA`` is not set (the caller then
    uses a cache beside the code, as the puzzle image cache does)."""
    if not _local_appdata():
        return None
    return os.path.join(root(), "cache", name)


def joins_dir() -> str:
    """The per-user ``joins_data`` folder, which holds the saved puzzles when the folder beside
    the code cannot be written (an installed copy; ``shared/puzzle_service.py``).

    With ``LOCALAPPDATA`` not set: ``%APPDATA%\\GenizahSearchPro\\joins_data``, else
    ``~/.genizahsearch/joins_data``, as the puzzle service has always done.
    """
    if _local_appdata():
        return os.path.join(root(), "joins_data")
    appdata = os.environ.get("APPDATA", "")
    if appdata:
        return os.path.join(appdata, APP_FOLDER, "joins_data")
    return os.path.join(os.path.expanduser("~"), ".genizahsearch", "joins_data")


def update_floor_path() -> str:
    """``<base>\\update-floor.json``: the highest update-list sequence accepted on this computer.
    It stays at the base folder whatever folder holds the data (``shared/data_state.py``)."""
    return os.path.join(base_dir(), UPDATE_FLOOR_FILENAME)


@dataclass(frozen=True)
class Entry:
    """One folder the program owns: its name inside a data folder, and where it is now."""

    name: str
    source: str


def owned_entries(index_folder: str) -> List[Entry]:
    """The folders that make up the data set, each with where it is now; one that does not exist
    is left out.

    ``index_folder`` is ``Config.INDEX_DIR`` (this module cannot import ``Config``). For an
    install that has kept its index in the legacy ``~\\Genizah_Tantivy_Index``, that is its
    ``Index`` entry.
    """
    candidates = [
        Entry("Index", index_folder),
        Entry("data", data_dir()),
        Entry(os.path.join("cache", "puzzle"), cache_dir("puzzle") or ""),
        Entry("joins_data", os.path.join(root(), "joins_data") if _local_appdata() else ""),
    ]
    return [e for e in candidates if e.source and os.path.isdir(e.source)]
