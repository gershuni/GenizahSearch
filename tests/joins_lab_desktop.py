# -*- coding: utf-8 -*-
"""The desktop Joins Lab for its tests: a results pane on a stand-in window, and results to put in it.

Nothing here reads a file, asks the network or starts a thread: a search is a ``Stub`` that keeps what it was
asked, the sizes and domains are the ones given, and a result's picture is never looked for.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

ANCHOR = "990000000000000099"


def sid(n: int) -> str:
    return f"99{n:016d}"


def result_row(n: int, *, page: int = 1, library: str = "CUL", text: str = "x", title: str = "", **more) -> dict:
    """A row of the search engine: manuscript *n*, its page and text."""
    return {"display": {"id": sid(n), "shelfmark": f"T-S {n}", "title": title, "library_code": library, "img": page},
            "uid": f"{sid(n)}_P{page:04d}", "full_text": text, **more}


def candidate(n: int, **row):
    from shared.joins_lab import normalize_candidate
    return normalize_candidate(result_row(n, **row))


def look_alike(n: int, score: float = 0.9):
    """A visual similarity suggestion, as the pane keeps them."""
    from desktop.join_workbench import _normalize_vs_row
    from shared.joins_lab import normalize_candidate
    return normalize_candidate(_normalize_vs_row({"alma_id": sid(n), "svm_score": score, "rank": n},
                                                 shelfmark=f"T-S {n}", title="", library_code="CUL"))


def english(monkeypatch, lang: str = "en") -> None:
    """The program's language, whatever an earlier test left (tr() reads genizah_core's)."""
    import importlib
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    for name in ("join_workbench", "joins_compare", "joins_fill_form", "joins_filters", "joins_find", "joins_fragment_panel",
                 "joins_marks", "joins_page_pane", "joins_pane", "joins_parts", "joins_results", "joins_search_form",
                 "joins_sentence", "joins_start", "dialogs_filter"):
        module = importlib.import_module(f"desktop.{name}")
        if hasattr(module, "CURRENT_LANG"):
            monkeypatch.setattr(module, "CURRENT_LANG", lang)


class Signal:
    """A signal that can be sent by hand: ``emit`` calls what is connected."""

    def __init__(self) -> None:
        self.slots: list = []

    def connect(self, slot) -> None:
        self.slots.append(slot)

    def disconnect(self, *_slot) -> None:
        self.slots.clear()

    def emit(self, *values) -> None:
        for slot in list(self.slots):
            slot(*values)


class Stub:
    """A worker that never runs: what it was made with, and its signals to send by hand."""

    made: list = []

    def __init__(self, *args, **kwargs) -> None:
        self.args, self.kwargs, self.started, self.cancel_flag, self.cancelled = args, kwargs, False, False, False
        for name in ("results_signal", "error_signal", "progress_signal", "preview_signal", "done", "refused",
                     "enriched", "measured", "resolved", "finished", "image_loaded", "load_failed", "finished_signal"):
            setattr(self, name, Signal())
        type(self).made.append(self)

    def start(self) -> None:
        self.started = True

    def cancel(self) -> None:
        self.cancelled = True

    def isRunning(self) -> bool:  # noqa: N802 - Qt API
        return False


def stub_class() -> type:
    """A Stub of its own, with a list of its own of those made."""
    return type("Stub", (Stub,), {"made": []})


def make_window(**more) -> SimpleNamespace:
    """What the pane asks of the lab's window."""
    window = SimpleNamespace(
        _anchor_sid=ANCHOR, _anchor_meas={}, _pick_callback=None, _app=MagicMock(), _grid_img_threads=[], meta_mgr=None,
        searcher=SimpleNamespace(get_browse_page=lambda *_a, **_k: {}), triage={}, filtered=[], form_opened=lambda _on: None,
        read_other_page=lambda _page, _done: None, anchor_shelfmark=lambda: "T-S NS 157.175", _cancel_images=lambda: None)
    for name, value in more.items():
        setattr(window, name, value)

    def mark(sys_id: str, value: str) -> None:
        if window.triage.get(sys_id) == value:
            window.triage.pop(sys_id)
        else:
            window.triage[sys_id] = value
        window.pane.marked(sys_id)
    window.mark = mark
    return window


def make_pane(monkeypatch, catalogue: bool = False, **window):
    """The results pane on a stand-in window; ``pane.made`` holds the workers it started, by class name.
    *catalogue*: the test gives the catalogue file itself."""
    import shared.fjms_service as fjms
    from desktop import joins_pane

    def no_file():
        raise RuntimeError("no catalogue file in this test")
    if not catalogue:
        monkeypatch.setattr(fjms, "get_fjms_service", no_file)
    made = {}
    for name in ("SearchThread", "FillThread", "CrossSideWorker", "EnrichWorker", "PictureFinder", "ImageLoaderThread"):
        made[name] = stub_class()
        monkeypatch.setattr(joins_pane, name, made[name])
    monkeypatch.setattr(joins_pane, "_retire_worker", lambda worker, *_signals: worker is not None and worker.cancel())
    monkeypatch.setattr(joins_pane, "_keep_until_finished", lambda _worker: None)
    monkeypatch.setattr(joins_pane.lab, "_load_card_size", lambda: "m")
    monkeypatch.setattr(joins_pane.lab, "_save_card_size", lambda _size: None)
    wb = make_window(**window)
    pane = wb.pane = joins_pane.JoinCandidatePane(wb, executor=None)
    pane.made = {name: stub.made for name, stub in made.items()}
    pane.find.set_alike(0)
    return pane


def show(pane, candidates, known=None) -> None:
    """*candidates* as the results of a search of the texts; *known*: their domains and sizes, by their keys."""
    from desktop.joins_pane import Run
    ask = SimpleNamespace(way="text", hits=(), query="", sentence="", other=None)
    pane._runs["text"] = Run(ask, cands=list(candidates))
    pane.find.way = "text"
    pane.find.fold()
    pane._enrich.update(known or {})
    pane.results = list(candidates)
    pane._shown_way = "text"
    pane._on_enriched({})
    pane.view.draw_all()


def shown(pane) -> list:
    """The numbers of the manuscripts on show, in their order."""
    return [int(c.sys_id[2:]) for c in pane.wb.filtered]


def chips(pane) -> list:
    layout = pane.view.chips_layout
    return [layout.itemAt(i).widget() for i in range(layout.count())]


# -- a fragment's page ----------------------------------------------------------------------------------------

def stub_readers(monkeypatch) -> dict:
    """The page's readers and image loaders of desktop/joins_page_pane.py, those of its versions and the details'
    reader, as Stubs with ``text_ready`` and ``images_ready``: {name: those made}."""
    from desktop import joins_compare, joins_page_pane, page_versions
    made = {}
    for module, name in ((joins_page_pane, "PageReader"), (joins_page_pane, "ImageLoaderThread"), (joins_compare, "DetailsReader")):
        stub = stub_class()
        first = stub.__init__

        def init(self, *args, first=first, **kwargs):
            self.text_ready, self.images_ready = Signal(), Signal()
            first(self, *args, **kwargs)
        stub.__init__ = init
        monkeypatch.setattr(module, name, stub)
        made[name] = stub.made
    for name in ("PageSources", "CorrectionsReader"):
        made[name] = _stub(monkeypatch, page_versions, name)
    for module in (joins_page_pane, page_versions):
        monkeypatch.setattr(module, "_retire_worker", lambda worker, *_signals: worker is not None and worker.cancel())
    monkeypatch.setattr(joins_compare, "_retire_worker", lambda worker, *_signals: worker is not None and worker.cancel())
    monkeypatch.setattr(joins_page_pane, "load_app_config", lambda: {})
    monkeypatch.setattr(joins_page_pane, "save_app_config", lambda _changes: None)
    monkeypatch.setattr(joins_page_pane, "get_volumes_for_sys_id", lambda _sid: [])
    return made


def picture(width: int = 60, height: int = 80):
    from PyQt6.QtGui import QImage
    image = QImage(width, height, QImage.Format.Format_RGB32)
    image.fill(0xFF886644)
    return image


# -- the whole window -----------------------------------------------------------------------------------------

def make_lab(monkeypatch, alike=(), **app):
    """The real JoinWorkbenchWindow on a stand-in program; ``lab.made`` holds the workers it and its parts made,
    by class name. *alike*: the numbers of the look-alikes every fragment has. *app*: the program's own."""
    import shared.visual_similarity_service as vs
    from desktop import join_workbench as module
    from desktop import joins_pane
    made = stub_readers(monkeypatch)
    for name in ("PictureFinder", "DetailsReader", "ImageLoaderThread", "ThumbBatchWorker", "_KnownJoinsLoadWorker"):
        made[f"lab.{name}"] = _stub(monkeypatch, module, name)
    for name in ("SearchThread", "FillThread", "CrossSideWorker", "EnrichWorker", "PictureFinder", "ImageLoaderThread"):
        made[name] = _stub(monkeypatch, joins_pane, name)
    for where in (module, joins_pane):
        monkeypatch.setattr(where, "_retire_worker", lambda worker, *_signals: worker is not None and worker.cancel())
        monkeypatch.setattr(where, "_keep_until_finished", lambda _worker: None)
    monkeypatch.setattr(module, "_load_card_size", lambda: "m")
    monkeypatch.setattr(module, "_save_card_size", lambda _size: None)
    rows = [{"alma_id": sid(n), "svm_score": 10.0 - at, "rank": at + 1} for at, n in enumerate(alike)]
    monkeypatch.setattr(vs, "get_vs_service", lambda: SimpleNamespace(
        is_available=lambda: True, has_suggestions=lambda _sid: bool(rows), get_suggestions=lambda _sid, _most: list(rows)))
    program = MagicMock()
    program.lab_engine = SimpleNamespace(settings=SimpleNamespace(variant_max_changes=1))
    program.meta_mgr = SimpleNamespace(
        csv_bank={}, get_meta_for_id=lambda s: (f"T-S {int(s[2:])}", ""), get_library_for_id=lambda _sid: "CUL",
        resolve_system_by_shelfmark=lambda _typed: {})
    program.searcher = SimpleNamespace(get_browse_page=lambda *_a, **_k: {})
    program.corrections_client = None
    program.recent = []
    monkeypatch.setattr(module.browse_bars, "recent_entries",
                        lambda app, skip: [entry for entry in app.recent if not skip(entry[1])])
    for name, value in app.items():
        setattr(program, name, value)
    lab = module.JoinWorkbenchWindow(None, program)
    lab.made, lab.pane = made, lab._candidate_pane
    return lab


def _stub(monkeypatch, module, name: str) -> list:
    stub = stub_class()
    monkeypatch.setattr(module, name, stub)
    return stub.made


def opened(n: int, page: int = 1) -> dict:
    """A result of the main window's search, as the lab is given it."""
    return {"display": {"id": sid(n), "shelfmark": f"T-S {n}", "img": page}, "uid": f"{sid(n)}_P{page:03d}"}
