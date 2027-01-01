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
from shared import new_pages, new_readings, readings_data
from shared.dictionary_switch import OFF, read_switch
from shared.index_build_progress import READINGS_WEIGHTS
from shared.indexer import IndexBuildCancelled

LOGGER = logging.getLogger("genizah." + __name__)

#: Free space a build asks for: a part of the main index's size (the index is about twice its file).
ROOM_TIMES = 3
ROOM_LEAST = 512 * 1024 ** 2


class ReadingsIndexWorker(EditionsIndexWorker):
    """One pass: ``result['leaf']`` is ``(the readings, the engine on their index)``."""

    def _files(self):
        """The readings' file, and that of the pages with no other text (shared/new_pages.py), or None."""
        if self.inputs:
            beside = os.path.join(os.path.dirname(self.inputs), new_pages.ARTIFACT)
            return self.inputs, beside if os.path.isfile(beside) else None
        return readings_data.installed_file(), readings_data.installed_file(name=new_pages.ARTIFACT)

    def _check(self) -> Dict[str, Any]:
        def ended(kind, reason, path=None, **more):
            return {"kind": kind, "leaf": None, "path": path, "reason": reason, **more}
        path, pages = self._files()
        if not path:
            return ended(UNAVAILABLE, "no readings on this computer")
        try:
            build = readings_data.build_of(path, pages)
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
        room = max(ROOM_LEAST, ROOM_TIMES * sum(os.path.getsize(f) for f in (path, pages) if f))
        if _free_bytes(parent) < room:
            return ended(UNAVAILABLE, f"less than {room // 1024 ** 2} MB free in {parent}")
        LOGGER.info("Building the readings' index at %s", new)
        self.ticked.emit(READINGS_WEIGHTS[0][0], 0, 0)
        try:
            readings_data.build_generation(path, new, self.meta_mgr, self.give_way_or_stop, pages, self.ticked.emit)
        except IndexBuildCancelled:
            gc.collect()
            remove_dir(new)
            return ended(CANCELLED, "stopped")
        except Exception:
            gc.collect()
            remove_dir(new)
            raise
        if readings_data.generation_build(new) != readings_data.build_of(*self._files()):
            remove_dir(new)
            return ended(INPUTS_CHANGED, "another file of the readings came during the build", again=True)
        return ended(BUILT, "", new)

    def _opened(self, gen_dir: str) -> Dict[str, Any]:
        path, pages = self._files()
        try:
            leaf = readings_data.open_generation(gen_dir, path, self.meta_mgr, self.var_mgr, pages)
        except Exception as e:                                       # noqa: BLE001
            LOGGER.exception("The readings' index did not open")
            return {"kind": FAILED, "leaf": None, "path": gen_dir, "reason": repr(e)}
        return {"kind": OPENED, "leaf": leaf, "path": gen_dir, "reason": "",
                "build_id": readings_data.generation_build(gen_dir)}


class _Slot:
    """The main engine, with the readings' index where the lifecycle speaks of the editions'."""

    def __init__(self, engine, on_pages=None):
        self._engine = engine
        self._on_pages = on_pages or (lambda: None)
        self.meta_mgr, self.var_mgr = engine.meta_mgr, engine.var_mgr

    def editions_ready(self) -> bool:
        return self._engine._readings is not None

    def install_editions(self, leaf, _path=None):
        readings, child = leaf
        self._engine.install_readings(child)
        self._serve(readings)

    def close_editions(self):
        self._serve(None)
        self._engine.install_readings(None)

    def _serve(self, readings):
        """Serve *readings*; where pages of theirs come or go, the engine looks its pages up again."""
        had = new_pages.opened()
        new_readings.install(readings)
        if new_pages.opened() is not had:
            self._engine.pages_changed()
            try:
                self._on_pages()
            except Exception:                                        # noqa: BLE001 - the readings are open all the same
                LOGGER.exception("The page list was not made anew")

    detach_editions = close_editions


class ReadingsIndex(EditionsIndex):
    """The lifecycle, on the UI thread. *leader*: the scholarly transcriptions' (module docstring). *on_pages*:
    called when pages without a transcription of MiDRASH's came or went."""

    WORKER = ReadingsIndexWorker
    WEIGHTS = READINGS_WEIGHTS
    NAME = "MiDRASH-Dicta's index"
    LEADER_WAIT_MS = 1000

    def __init__(self, engine, *, leader=None, on_pages=None, **kw):
        super().__init__(engine, **kw)
        self._on_pages = on_pages
        self._leader = leader
        self._leader_wait = False
        if leader is not None:
            leader.follow(self)

    def _engine_now(self):
        engine = super()._engine_now()
        return _Slot(engine, self._on_pages) if hasattr(engine, "install_readings") else None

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
