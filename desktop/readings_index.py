# -*- coding: utf-8 -*-
"""The search index of MiDRASH-Dicta's readings on the desktop: built here, kept current, opened.

The readings come as one downloaded database (``shared/readings_data.py``). This builds their
search index at ``<INDEX_DIR>/Readings`` in the background, the way the scholarly transcriptions'
is built and put in place (``desktop/editions_index.py``, whose lifecycle this is): built beside the
one in use, giving way to the user's searches, promoted once nothing reads the index. Until it is
open, the automatic transcription is V0.8's alone, everywhere: a page is never shown in a text that
the search did not read.

It follows the scholarly transcriptions' index (``EditionsIndex.follow``): what suspends, resumes
or closes that one does so here too, and a pass starts once that one's has ended.
"""
from __future__ import annotations

import gc
import logging
import os
from typing import Any, Dict

from PyQt6.QtCore import QTimer

from desktop.editions_index import (BUILT, CANCELLED, CURRENT, FAILED, INPUTS_CHANGED, OPENED, PREVIOUS_SUFFIX,
                                    UNAVAILABLE, EditionsIndex, EditionsIndexWorker, _free_bytes, remove_dir,
                                    staged_dir)
from shared import new_readings, readings_data
from shared.dictionary_switch import OFF, read_switch
from shared.indexer import IndexBuildCancelled

LOGGER = logging.getLogger("genizah." + __name__)

#: Free space a build asks for: a part of the main index's size (the index is about twice its file).
ROOM_TIMES = 3
ROOM_LEAST = 512 * 1024 ** 2


class ReadingsIndexWorker(EditionsIndexWorker):
    """One pass: ``result['leaf']`` is ``(the readings, the engine on their index)``."""

    def _check(self) -> Dict[str, Any]:
        def ended(kind, reason, path=None, **more):
            return {"kind": kind, "leaf": None, "path": path, "reason": reason, **more}
        path = self.inputs or readings_data.installed_file()
        if not path:
            return ended(UNAVAILABLE, "no readings on this computer")
        try:
            build = readings_data.file_facts(path)["meta"]["build_id"]
        except ValueError as e:
            return ended(UNAVAILABLE, str(e))
        live, new = self.live_dir, staged_dir(self.live_dir)
        if readings_data.generation_build(live) == build:
            remove_dir(new)
            return ended(CURRENT, "", live) if self.installed_build == build else self._opened(live)
        if self.should_stop():
            return ended(CANCELLED, "stopped")
        if readings_data.generation_build(new) == build:
            return ended(BUILT, "built earlier", new)
        parent = os.path.dirname(os.path.abspath(live))
        os.makedirs(parent, exist_ok=True)
        remove_dir(new)
        remove_dir(live + PREVIOUS_SUFFIX)
        room = max(ROOM_LEAST, ROOM_TIMES * os.path.getsize(path))
        if _free_bytes(parent) < room:
            return ended(UNAVAILABLE, f"less than {room // 1024 ** 2} MB free in {parent}")
        LOGGER.info("Building the readings' index at %s", new)
        try:
            readings_data.build_generation(path, new, self.meta_mgr, self.give_way_or_stop)
        except IndexBuildCancelled:
            gc.collect()
            remove_dir(new)
            return ended(CANCELLED, "stopped")
        except Exception:
            gc.collect()
            remove_dir(new)
            raise
        if readings_data.generation_build(new) != readings_data.file_facts(path)["meta"]["build_id"]:
            remove_dir(new)
            return ended(INPUTS_CHANGED, "another file of the readings came during the build", again=True)
        return ended(BUILT, "", new)

    def _opened(self, gen_dir: str) -> Dict[str, Any]:
        path = self.inputs or readings_data.installed_file()
        try:
            leaf = readings_data.open_generation(gen_dir, path, self.meta_mgr, self.var_mgr)
        except Exception as e:                                       # noqa: BLE001
            LOGGER.exception("The readings' index did not open")
            return {"kind": FAILED, "leaf": None, "path": gen_dir, "reason": repr(e)}
        return {"kind": OPENED, "leaf": leaf, "path": gen_dir, "reason": "",
                "build_id": readings_data.generation_build(gen_dir)}


class _Slot:
    """The main engine, with the readings' index where the lifecycle speaks of the editions'."""

    def __init__(self, engine):
        self._engine = engine
        self.meta_mgr, self.var_mgr = engine.meta_mgr, engine.var_mgr

    def editions_ready(self) -> bool:
        return self._engine._readings is not None

    def install_editions(self, leaf, _path=None):
        readings, child = leaf
        self._engine.install_readings(child)
        new_readings.install(readings)

    def close_editions(self):
        new_readings.close_installed()
        self._engine.install_readings(None)

    detach_editions = close_editions


class ReadingsIndex(EditionsIndex):
    """The lifecycle, on the UI thread. *leader*: the scholarly transcriptions' (module docstring)."""

    WORKER = ReadingsIndexWorker
    NAME = "MiDRASH-Dicta's index"
    LEADER_WAIT_MS = 1000

    def __init__(self, engine, *, leader=None, **kw):
        super().__init__(engine, **kw)
        self._leader = leader
        self._leader_wait = False
        if leader is not None:
            leader.follow(self)

    def _engine_now(self):
        engine = super()._engine_now()
        return _Slot(engine) if hasattr(engine, "install_readings") else None

    def live_dir(self) -> str:
        return self._live_dir or new_readings.readings_dir()

    def check(self) -> None:
        if self._closed or self._leader_wait or read_switch(new_readings.SWITCH_ENV, "on") == OFF:
            return
        if self._leader is not None and self._leader.passing():
            self._leader_wait = True
            QTimer.singleShot(self.LEADER_WAIT_MS, self._after_leader)
            return
        super().check()

    def _after_leader(self):
        self._leader_wait = False
        self.check()

    @staticmethod
    def _discard(leaf) -> None:
        leaf[1].close_index()
