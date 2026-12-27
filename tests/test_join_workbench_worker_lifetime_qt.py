# -*- coding: utf-8 -*-
"""Joins Lab workers: a replaced worker is kept until its QThread finishes, and what it
still emits reaches nobody.

The real JoinWorkbenchWindow, results pane, page pane and Compare on real QThreads.
The only fakes are the workers' run() bodies (a gate or a sleep instead of the network,
Tantivy or a sidecar database) and the app services the window reads.

Every Lab worker a test creates is also held in KEEP until it has finished, so a worker
the code under test drops makes an assertion fail instead of aborting pytest
("QThread: Destroyed while thread is still running", 0xC0000409). The keeper list is
replaced per test (fresh_orphans), so membership assertions read only this test's
workers and the module list other code relies on is never cleared.
"""
import gc
import re
import sys
import threading
import time
import weakref
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.gui  # real QThreads + a real window: gui bucket only

from PyQt6.QtCore import QCoreApplication, QThread, pyqtSignal  # noqa: E402
from PyQt6.QtGui import QImage  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import desktop.gui_threads as gt  # noqa: E402
import desktop.join_workbench as jw  # noqa: E402
from desktop import joins_compare, joins_page_pane, joins_pane, page_versions  # noqa: E402
from desktop.image_loader import ImageLoaderThread  # noqa: E402
from desktop.joins_results import PER_PAGE  # noqa: E402
from joins_lab_desktop import candidate, english, opened, show, sid  # noqa: E402

KEEP = []            # every Lab worker a test created, held until it has finished
GATES = []           # every gate a test created; all are opened at teardown
WINDOWS = []
DOWNLOADS = []       # URLs a real ImageLoaderThread tried to download (must stay empty)
_LEFTOVER = []       # threads still running after the teardown wait (never cleared)
GATE = threading.Event()

#: The lab's threads, by the module that starts them, and whether a test runs them for real.
_LAB_THREADS = ((jw, "_KnownJoinsLoadWorker", False), (jw, "ThumbBatchWorker", False), (jw, "DetailsReader", False),
                (jw, "PictureFinder", False), (joins_compare, "DetailsReader", False), (joins_pane, "PictureFinder", True),
                (joins_page_pane, "PageReader", True), (page_versions, "PageSources", False),
                (page_versions, "CorrectionsReader", False))
_ORIG = {(module.__name__, name): getattr(module, name) for module, name, _real in _LAB_THREADS}


def _gate():
    g = threading.Event()
    GATES.append(g)
    return g


def _alive(w):
    try:
        return w.isRunning()
    except RuntimeError:
        return False


def _orphans():
    """This test's keeper list (fresh_orphans installed it)."""
    return gt._ORPHANED_WORKERS


def _kept(w):
    return any(x is w for x in _orphans())


def _recording(base, run=None):
    """base, recorded in KEEP. *run*: another run() (no network, no sidecar db)."""
    class Recording(base):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            KEEP.append(self)

    if run is not None:
        Recording.run = run
    Recording.__name__ = base.__name__
    return Recording


def _busy(_self):
    """A run() that waits for the gate."""
    GATE.wait(10)


def _worker(monkeypatch, module, name, run):
    """The worker *name* of *module*, running *run* instead."""
    monkeypatch.setattr(module, name, _recording(_ORIG[(module.__name__, name)], run))


@pytest.fixture(autouse=True)
def _private_state(monkeypatch, tmp_path):
    """No test reads or writes the user's data folder, lists file or image cache."""
    from shared.config import Config
    import shared.lists_manager as lm

    state = str(tmp_path / "state")
    root = Config.INDEX_DIR
    for name, val in list(vars(Config).items()):
        if isinstance(val, str) and val.startswith(root):
            monkeypatch.setattr(Config, name, state + val[len(root):])
    monkeypatch.setattr(Config, "IMAGE_CACHE_DIR", str(tmp_path / "images_cache"))
    monkeypatch.setattr(lm.ListsManager, "LISTS_FILE", str(tmp_path / "lists.pkl"))


@pytest.fixture(autouse=True)
def fresh_orphans(monkeypatch, _private_state):
    """A private keeper list per test; at teardown every gate opens and this test's own
    threads are waited for (bounded) before anything they belong to is dropped."""
    import shared.fjms_service as fjms
    import shared.visual_similarity_service as vs

    def no_file():
        raise RuntimeError("no catalogue file in this test")
    english(monkeypatch)
    monkeypatch.setattr(fjms, "get_fjms_service", no_file)
    monkeypatch.setattr(vs, "get_vs_service", lambda: SimpleNamespace(is_available=lambda: False))
    monkeypatch.setattr(jw, "load_app_config", lambda: {})
    monkeypatch.setattr(joins_page_pane, "load_app_config", lambda: {})
    monkeypatch.setattr(joins_page_pane, "get_volumes_for_sys_id", lambda _sid: [])
    monkeypatch.setattr(jw.browse_bars, "recent_entries", lambda _app, _skip: [])
    monkeypatch.setattr(gt, "_ORPHANED_WORKERS", [], raising=False)
    errors = []
    monkeypatch.setattr(sys, "excepthook", lambda *a: errors.append(a))
    monkeypatch.setattr(ImageLoaderThread, "_download_bytes",
                        lambda self, url, headers: DOWNLOADS.append(url))
    for module, name, real in _LAB_THREADS:
        _worker(monkeypatch, module, name, None if real else lambda self: None)
    for module in (jw, joins_pane, joins_page_pane):
        monkeypatch.setattr(module, "ImageLoaderThread", GatedLoader)
    monkeypatch.setattr(GatedLoader, "delays", {})
    GATE.clear()
    GATES[:] = [GATE]
    DOWNLOADS.clear()
    yield
    for wb in WINDOWS:            # the real closeEvent
        wb.close()
    for g in GATES:
        g.set()
    # Delivering queued results can start more loaders, so settle until a round of
    # event processing leaves nothing running.
    end = time.monotonic() + 10
    while time.monotonic() < end:
        if any(_alive(w) for w in list(KEEP) + list(_orphans())):
            QTest.qWait(10)
            continue
        for _ in range(5):
            QCoreApplication.processEvents()
        if not any(_alive(w) for w in list(KEEP) + list(_orphans())):
            break
    stuck = [w for w in list(KEEP) + list(_orphans()) if _alive(w)]
    _LEFTOVER.extend(stuck)       # never dropped while running, even on a failure
    KEEP.clear()
    WINDOWS.clear()
    assert not stuck, f"{len(stuck)} worker(s) still running after the teardown wait"
    assert not errors, errors
    assert DOWNLOADS == [], DOWNLOADS


# --- fakes -------------------------------------------------------------------------

class FakeMeta:
    """A catalogue whose every page has an image; the fragment at work has *images*."""

    csv_bank = {}

    def __init__(self, images=()):
        self.images = [{"url": url} if url else {} for url in images]

    def enrich_metadata(self, _sid):
        return {"images": self.images}

    def get_meta_for_id(self, _sid):
        return ("T-S 1", "")

    def parse_full_id_components(self, header):
        return {"fl_id": header}

    def _resolve_thumbnail(self, images):
        return f"https://h.invalid/iiif/{images[0]}/full/400,/0/default.jpg"


class FakeSearcher:
    """get_browse_page sleeps delays[page] seconds, or waits for GATE when it is 'gate'."""

    def __init__(self, delays=None):
        self.delays = delays or {}

    def get_browse_page(self, sys_id, p=None, **kw):
        d = self.delays.get(p, 0.0)
        if d == "gate":
            GATE.wait(10)
        elif d:
            time.sleep(d)
        return {"text": f"TEXT OF FOLIO {p}", "total_pages": 3, "full_header": f"FL{sys_id[-6:]}{p}"}


class GatedLoader(ImageLoaderThread):
    """A download: waits for GATE, or sleeps delays[url-part] seconds. Like the real
    loader, a cancel() that arrives before the download returns yields load_failed.
    The image is 10 x its folio number wide (8 px when the URL names no folio)."""
    delays = {}

    def __init__(self, url, instead=None):
        super().__init__(url)
        KEEP.append(self)

    def run(self):
        if not self.url:                    # no address: the library's own is asked for, and there is none here
            self.load_failed.emit()
            return
        d = next((v for k, v in self.delays.items() if k in self.url), None)
        if d is None:
            GATE.wait(10)
        else:
            time.sleep(d)
        if self._cancelled:
            self.load_failed.emit()
            return
        m = re.search(r"/p(\d+)\.jpg", self.url)
        self.image_loaded.emit(QImage(10 * int(m.group(1)) if m else 8, 8,
                                      QImage.Format.Format_RGB32))


def _window(searcher=None, meta=None):
    app = MagicMock()
    app.meta_mgr = meta or FakeMeta()
    app.searcher = searcher or FakeSearcher()
    app.corrections_client = None
    wb = jw.JoinWorkbenchWindow(None, app)
    WINDOWS.append(wb)
    return wb


def _results(wb, first=1, count=PER_PAGE):
    show(wb._candidate_pane, [candidate(n) for n in range(first, first + count)])


def _pump_until(pred, timeout=5.0, what="condition"):
    end = time.monotonic() + timeout
    while not pred():
        assert time.monotonic() < end, f"timed out waiting for {what}"
        QTest.qWait(10)


def _pump(ms=100):
    end = time.monotonic() + ms / 1000.0
    while time.monotonic() < end:
        QTest.qWait(10)


def _running(kind):
    return [w for w in KEEP if isinstance(w, kind) and _alive(w)]


def _with_pictures(wb):
    return sum(card.img.pixmap() is not None for card in wb._candidate_pane.cards.values())


def _wait_for_loaders(count=PER_PAGE):
    _pump_until(lambda: len(_running(GatedLoader)) == count, what=f"{count} picture loaders")
    return _running(GatedLoader)


ROWS = [{"other_sid": sid(8), "other_shelf": "T-S OLD", "source": "user"}]
NEW_ROWS = [{"other_sid": sid(9), "other_shelf": "T-S NEW", "source": "user"}]


# --- lifetime: a replaced running worker must stay referenced until it finishes -----

def test_a_turned_page_of_results_keeps_the_running_picture_loaders():
    wb = _window()
    _results(wb, count=2 * PER_PAGE)
    first_page = _wait_for_loaders()
    wb._candidate_pane._next_page()                     # the real page turn
    assert all(_alive(w) and _kept(w) for w in first_page)
    assert not any(w is held for w in first_page for held in wb._grid_img_threads), "a retired loader is still listed"


def test_a_turned_page_of_results_keeps_the_running_finder(monkeypatch):
    started = threading.Event()

    class SlowMeta(FakeMeta):
        def _resolve_thumbnail(self, _images):
            started.set()
            GATE.wait(10)
            return ""

    wb = _window(meta=SlowMeta())
    _results(wb, count=2 * PER_PAGE)
    finders = list(wb._candidate_pane._finders)
    assert started.wait(3)
    first = next(w for w in finders if _alive(w))
    wb._candidate_pane._next_page()
    assert _alive(first) and _kept(first) and first not in wb._candidate_pane._finders


def test_a_retired_finder_delivers_nothing_to_the_new_results(monkeypatch):
    """Its addresses go by a result's place in the list: only the disconnect stops one
    it already queued from putting an old picture on a new result."""
    old_gate = _gate()

    class OldThenNew(FakeMeta):
        def _resolve_thumbnail(self, images):
            old_gate.wait(10)
            return f"https://h.invalid/iiif/{images[0]}/full/400,/0/default.jpg"

    wb = _window(meta=OldThenNew())
    pane = wb._candidate_pane
    pane.results = wb.filtered = [candidate(n) for n in range(1, 4)]
    pane.render_results()
    pane.view.draw_all()
    old = list(pane._finders)
    old_gate.set()
    assert all(w.wait(5000) for w in old)               # their results are QUEUED, not delivered
    KEEP[:] = [w for w in KEEP if not isinstance(w, GatedLoader)]
    wb.filtered = [candidate(n) for n in range(101, 104)]
    pane.render_results()                               # the same places, other results
    pane.view.draw_all()
    _wait_for_loaders(3)
    loaders = [w for w in KEEP if isinstance(w, GatedLoader)]
    assert len(loaders) == 3 and all(re.search(r"/FL00010[123]1/", w.url) for w in loaders), [w.url for w in loaders]
    assert all(w.receivers(w.resolved) == 0 for w in old)


def test_a_turned_leaf_keeps_the_running_reader_and_image_loader():
    wb = _window(FakeSearcher({2: "gate", 3: "gate"}), FakeMeta(["https://h/p1.jpg", "https://h/p2.jpg", "https://h/p3.jpg"]))
    wb.set_anchor(opened(1))
    pages = wb._panel.pages
    _pump_until(lambda: pages.images, what="the fragment's images")
    pages.step(1)
    first_text, first_image = pages._reader, pages._loader
    pages.step(1)
    assert _alive(first_text) and _kept(first_text)
    assert _alive(first_image) and _kept(first_image)


def test_another_fragment_keeps_what_was_read_of_the_last(monkeypatch):
    """Its page, its details, its known joins and the pictures of those."""
    for name in ("_KnownJoinsLoadWorker", "DetailsReader", "ThumbBatchWorker"):
        _worker(monkeypatch, jw, name, _busy)
    wb = _window(FakeSearcher({1: "gate"}))
    wb.set_anchor(opened(1))
    joins = wb._known_joins_worker
    wb._on_known_joins_loaded(wb._gen, ROWS)
    first = [wb._panel.pages._reader, wb._details, wb._thumb_worker, joins]
    wb.set_anchor(opened(2))
    for w in first:
        assert _alive(w) and _kept(w), type(w).__name__


def test_the_known_joins_read_again_keep_the_running_reader(monkeypatch):
    """The window that adds a join has closed, possibly while the previous reading still
    runs: the fragment, and so the generation, is the same, and only the disconnect
    drops the old rows."""
    first_gate, runs = _gate(), []

    def run(self):
        runs.append(self)
        if len(runs) == 1:
            first_gate.wait(10)
            self.done.emit(self._gen, ROWS)
        else:
            self.done.emit(self._gen, NEW_ROWS)
    _worker(monkeypatch, jw, "_KnownJoinsLoadWorker", run)
    wb = _window()
    listed = []
    show_known = wb._show_known
    monkeypatch.setattr(wb, "_show_known", lambda rows: (listed.append([row["other_shelf"] for row in rows]), show_known(rows)))
    wb.set_anchor(opened(1))
    first = wb._known_joins_worker
    _pump_until(lambda: runs, what="the first reading")
    wb._reload_known_joins(wb._gen)                     # same generation
    assert wb._known_joins_worker is not first and _alive(first) and _kept(first)
    first_gate.set()
    assert first.wait(5000)
    _pump_until(lambda: ["T-S NEW"] in listed, what="the new rows")
    _pump(200)
    assert ["T-S OLD"] not in listed and first.receivers(first.done) == 0


def test_a_replaced_batch_of_pictures_delivers_nothing_to_the_new_rows(monkeypatch):
    """The known joins' pictures go by place under one generation: only the disconnect
    keeps the previous batch's picture off the new row 0."""
    t1_gate, batches = _gate(), []

    def run(self):
        batches.append(self)
        if len(batches) == 1:
            t1_gate.wait(10)
            img = QImage(77, 33, QImage.Format.Format_RGB32)
            img.fill(0xFFFF0000)
            self.resolved.emit(self._gen, 0, img, False)
        else:
            GATE.wait(10)                               # the new batch stays busy
    _worker(monkeypatch, jw, "ThumbBatchWorker", run)
    wb = _window()
    wb.set_anchor(opened(1))
    wb._on_known_joins_loaded(wb._gen, ROWS)
    t1 = wb._thumb_worker
    t1_gate.set()
    assert t1.wait(5000)                                # resolved(gen, 0, the old one) is queued
    wb._on_known_joins_loaded(wb._gen, NEW_ROWS)        # same generation: another batch
    _pump(300)
    assert wb._panel.known.rows[0].picture.pixmap() is None, "the old batch's picture reached the new row"
    assert t1.receivers(t1.resolved) == 0


@pytest.mark.parametrize("rows", [[], NEW_ROWS], ids=["none left", "others"])
def test_a_new_list_of_joins_keeps_the_running_batch(monkeypatch, rows):
    """One that leaves no rows starts no batch, but must still retire the old one."""
    _worker(monkeypatch, jw, "ThumbBatchWorker", _busy)
    wb = _window()
    wb.set_anchor(opened(1))
    wb._on_known_joins_loaded(wb._gen, ROWS)
    first = wb._thumb_worker
    wb._on_known_joins_loaded(wb._gen, rows)            # same generation
    assert _alive(first) and _kept(first), "the running batch was dropped"
    assert first.receivers(first.resolved) == 0, "the old batch is still connected"


def test_a_results_own_page_turned_twice_loads_the_last_picture_alone(monkeypatch):
    monkeypatch.setattr(GatedLoader, "delays", {"0000011/": 0.0, "0000012/": 0.3, "0000013/": 0.0})
    wb = _window()
    _results(wb, count=1)
    card = wb._candidate_pane.cards[0]
    card._folio_next_btn.click()
    _pump(100)
    card._folio_next_btn.click()
    _pump_until(lambda: card.img.pixmap() is not None, what="the picture of page 3")
    shown = card.img.pixmap().cacheKey()
    _pump_until(lambda: not _running(GatedLoader), what="the loaders to finish")
    _pump(100)
    assert card.img.pixmap().cacheKey() == shown, "the picture of an earlier page took its place"


def test_a_closed_lab_shows_its_pictures_when_reopened():
    """Closing the Lab only hides it (open_join_workbench shows the same window again),
    so the pictures still loading must not be cancelled by the close."""
    wb = _window()
    wb.show()
    wb.set_anchor(opened(1))
    _results(wb)
    _wait_for_loaders()
    wb.close()
    GATE.set()
    _pump_until(lambda: not _running(GatedLoader), what="the loaders to finish")
    _pump(100)
    wb.show()
    assert _with_pictures(wb) == PER_PAGE


def test_closing_keeps_the_running_searches(monkeypatch):
    """The window waits for none of them: it is only hidden, and the program's exit has
    its own step."""
    from desktop.joins_workers import CrossSideWorker, FillThread

    monkeypatch.setattr(joins_pane, "FillThread", _recording(FillThread, _busy))
    monkeypatch.setattr(joins_pane, "CrossSideWorker", _recording(CrossSideWorker, _busy))
    wb = _window()
    wb.set_anchor(opened(1))
    pane = wb._candidate_pane
    pane.start_search(SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={}))
    search = pane._search_thread
    cross = pane._cross_worker = joins_pane.CrossSideWorker(None, [], None, {}, "AND", None)
    cross.start()
    began = time.monotonic()
    wb.close()
    assert time.monotonic() - began < 1.0
    for w in (search, cross):
        assert _alive(w) and _kept(w), type(w).__name__
    assert search.cancel_flag and search.receivers(search.results_signal) == 0 and cross.receivers(cross.done) == 0


def test_an_image_of_compare_does_not_wait_for_the_results_pictures(monkeypatch):
    monkeypatch.setattr(GatedLoader, "delays", {"/p1.jpg": 0.0})
    wb = _window(meta=FakeMeta(["https://h/p1.jpg"]))
    wb.set_anchor(opened(1))
    _results(wb)
    _pump_until(lambda: len(_running(GatedLoader)) >= PER_PAGE, what="the results' pictures")
    wb._candidate_pane.open_compare(0)
    window = wb._candidate_pane._compare
    _pump_until(lambda: window.found.pages._full is not None and window.anchor.pages._full is not None, timeout=2.0, what="Compare's images")
    assert len(_running(GatedLoader)) == PER_PAGE, "the results' pictures finished early"


def test_compare_turned_and_closed_keeps_what_it_was_reading(monkeypatch):
    _worker(monkeypatch, joins_compare, "DetailsReader", _busy)
    wb = _window(FakeSearcher({1: "gate"}))
    wb.set_anchor(opened(1))
    _results(wb, count=3)
    pane = wb._candidate_pane
    pane.open_compare(0)
    window = pane._compare
    first = [window.found.pages._reader, window.found._reader]
    window.step(1)
    second = [window.found.pages._reader, window.found._reader, window.anchor.pages._reader, window.anchor._reader]
    window.close()
    for w in first + second:
        assert _alive(w) and _kept(w), type(w).__name__
    assert pane._compare is None or pane._compare is not window or not window.isVisible()


# --- late results: an earlier page must never replace the current one ----------------

def test_late_text_of_an_earlier_page_does_not_replace_the_current_one():
    wb = _window(FakeSearcher({2: 0.4, 3: 0.02}))
    wb.set_anchor(opened(1))
    pages = wb._panel.pages
    _pump_until(lambda: pages.pages == 3, what="the first page")
    pages.step(1)
    QTest.qWait(50)
    pages.step(1)
    _pump_until(lambda: not _running(_ORIG[(joins_page_pane.__name__, "PageReader")]), what="the readers")
    _pump(100)
    text = pages.browser.toPlainText()
    assert pages.page == 3 and "TEXT OF FOLIO 3" in text and "TEXT OF FOLIO 2" not in text, text


@pytest.mark.parametrize("third", ["https://h/p3.jpg", None], ids=["p3", "no-image"])
def test_late_image_of_an_earlier_page_does_not_replace_the_current_one(monkeypatch, third):
    monkeypatch.setattr(GatedLoader, "delays", {"/p1.jpg": 0.0, "/p2.jpg": 0.4, "/p3.jpg": 0.02})
    wb = _window(meta=FakeMeta(["https://h/p1.jpg", "https://h/p2.jpg", third]))
    wb.set_anchor(opened(1))
    pages = wb._panel.pages
    _pump_until(lambda: pages._full is not None, what="the first image")
    pages.step(1)
    QTest.qWait(50)
    pages.step(1)
    _pump_until(lambda: not _running(GatedLoader), what="the image loaders")
    _pump(100)
    assert pages.page == 3
    assert (None if pages._full is None else pages._full.width()) == (30 if third else None)


# --- no cycle: a released worker is freed without the cycle collector ----------------

class _GatedQThread(QThread):
    done = pyqtSignal(object, int)

    def __init__(self, gate):
        super().__init__()
        self._gate = gate

    def cancel(self):
        pass

    def run(self):
        self._gate.wait(10)


@pytest.mark.parametrize("retired", [False, True], ids=["kept", "retired"])
def test_a_kept_worker_is_freed_without_the_cycle_collector(retired):
    """A slot that holds the worker (a default argument or closure) forms worker -> slot
    -> worker: the released worker then lives until the cyclic GC runs, on whatever
    thread triggers it. Released by a weak reference, the last reference drops in the
    finished slot."""
    gate = _gate()
    gc.collect()
    gc.disable()
    try:
        w = _GatedQThread(gate)
        if retired:
            w.done.connect(lambda *_what: None)
        w.start()
        if retired:
            gt._retire_worker(w, "done")
        else:
            gt._keep_until_finished(w)
        ref = weakref.ref(w)
        assert _kept(w)
        del w
        gate.set()
        _pump_until(lambda: not _orphans(), what="the keeper to release the worker")
        _pump(50)
        assert ref() is None, "the released worker is alive until gc.collect()"
    finally:
        gc.enable()


@pytest.mark.parametrize("part", ["reader", "loader", "finder"])
def test_the_labs_own_worker_is_freed_without_the_cycle_collector(monkeypatch, part):
    """Through the lab's own slots: none holds the worker it is connected to."""
    made = []

    def remember(base):
        class Remembered(base):
            def __init__(self, *a, **k):
                super().__init__(*a, **k)
                made.append(weakref.ref(self))
        return Remembered
    monkeypatch.setattr(GatedLoader, "delays", {"/p": 0.05})
    monkeypatch.setattr(joins_page_pane, "PageReader", remember(_ORIG[(joins_page_pane.__name__, "PageReader")]))
    monkeypatch.setattr(joins_pane, "PictureFinder", remember(_ORIG[(joins_pane.__name__, "PictureFinder")]))
    wb = _window(FakeSearcher({2: 0.05, 3: 0.05}), FakeMeta(["https://h/p1.jpg", "https://h/p2.jpg", "https://h/p3.jpg"]))
    wb.set_anchor(opened(1))
    pages = wb._panel.pages
    _pump_until(lambda: pages._full is not None, what="the first page")
    gc.collect()
    made.clear()
    gc.disable()
    try:
        if part == "finder":
            wb._candidate_pane._find_pictures([(0, sid(1), 1)])
            wb._cancel_images()
        else:
            pages.step(1)
            if part == "loader":
                made[:] = [weakref.ref(pages._loader)]
                KEEP.remove(pages._loader)
            pages.step(1)
        ref = made[0]
        _pump_until(lambda: ref() is None or not _alive(ref()), what="the worker to finish")
        _pump(100)
        assert ref() is None, f"the {part} given up is alive until gc.collect()"
    finally:
        gc.enable()


def test_a_finished_worker_is_released_at_once():
    """Most retirements hand over workers that have already finished (every grid
    re-render retires a page of loaded thumbnails, every folio step the previous
    loader). Their finished() has fired, so holding them would grow the keeper for ever."""
    gate = _gate()
    gate.set()
    w = _GatedQThread(gate)
    w.start()
    assert w.wait(5000)
    gt._keep_until_finished(w)
    assert not _kept(w), "a finished worker was kept"


class _FakeSignal:
    def __init__(self):
        self.slots = []

    def connect(self, slot):
        self.slots.append(slot)


class _FakeWorker:
    """All the keeper touches: finished.connect and isRunning."""

    def __init__(self, running):
        self.finished = _FakeSignal()
        self._running = running

    def isRunning(self):
        return self._running


def test_a_late_release_never_drops_a_worker_kept_since():
    """A worker handed over during its finish step is released at once, yet its queued
    finished() is still delivered after it has been freed; a worker kept in between
    usually gets the freed address. The late release must not match that worker."""
    newer = None
    try:
        for _ in range(50):
            early = _FakeWorker(running=False)      # in its finish step
            gt._keep_until_finished(early)
            late_release = early.finished.slots[0]  # its finished() is still queued
            early_id = id(early)
            del early
            newer = _FakeWorker(running=True)
            gt._keep_until_finished(newer)
            if id(newer) == early_id:
                break
            newer._running = False
            for slot in newer.finished.slots:
                slot()
        else:
            pytest.skip("no freed address was reused")
        late_release()                               # the freed worker's finished()
        assert _kept(newer), "a late release dropped a worker kept after it"
    finally:
        if newer is not None:
            newer._running = False
            for slot in newer.finished.slots:
                slot()
