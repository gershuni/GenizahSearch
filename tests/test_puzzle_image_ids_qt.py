# -*- coding: utf-8 -*-
"""The desktop Puzzle finds a saved fragment's NLI image again after NLI renumbered its ids (GS-318).

* The image loader thread asks for the id NLI has now before it loads, and reports the id it used.
* Opening a saved join keeps the found-again id: the save that follows the load writes it.
* A fragment whose image did not come keeps the id it was saved with.

The finder itself is tested in tests/test_puzzle_image_ids.py; NLI's lists here are the test's.
"""
from __future__ import annotations

import os
import sys

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402

pytestmark = pytest.mark.gui

import puzzle_window_harness as pwh  # noqa: E402

S1, S2 = '990000000000000101', '990000000000000102'
OLD1, OLD2 = '1000001', '1000002'
NOW = ['2000010', '2000011', '2000012', '2000013']


@pytest.fixture(autouse=True)
def _qt_callback_errors_fail_the_test(monkeypatch):
    caught = []
    monkeypatch.setattr(sys, "excepthook", lambda *exc: caught.append(exc))
    yield
    assert caught == [], f"raised inside a Qt callback: {caught[0][1]!r}"


@pytest.fixture
def nli_now(monkeypatch):
    """NLI's lists now: both manuscripts renumbered, one volume each; no image in the cache."""
    import time

    import shared.puzzle_image_ids as ids
    asked = []

    def _lists(sys_id, suffix):
        asked.append((sys_id, suffix))
        time.sleep(0.05)
        labels = ['Frag. 001r', 'Frag. 001v', 'Frag. 002r', 'Frag. 002v']
        return list(zip(NOW, labels)) if suffix == 1 else []  # no second volume

    monkeypatch.setattr(ids, '_nli_canvases_now', _lists)
    monkeypatch.setattr(ids, '_in_image_cache', lambda *_a: False)
    monkeypatch.setattr(ids, '_volumes', lambda _s: [])
    monkeypatch.setattr(ids, '_searcher_getter', None)
    return asked


@pytest.fixture
def env(tmp_path, monkeypatch):
    e = pwh.PuzzleEnv.create(tmp_path, monkeypatch)
    yield e
    e.close()


def _join():
    from shared.puzzle_model import PuzzleFragment
    return [PuzzleFragment(sys_id=S1, folio_label='2r', fl_id=OLD1, shelfmark='T-S A 1', x=10.0, y=20.0),
            PuzzleFragment(sys_id=S2, folio_label='1v', fl_id=OLD2, shelfmark='T-S B 2', x=300.0, y=40.0)]


def _deliver_as_the_thread_does(loader):
    """What PuzzleImageLoaderThread.run does: the found-again id first, then the image under
    the id it used."""
    refind = loader.kwargs.get('refind')
    used = (refind() if refind else None) or loader.fl_id
    loader.image_ready.emit(used, pwh.png_bytes())


# ── the loader thread ───────────────────────────────────────────────────────

def _run_loader(monkeypatch, **kwargs):
    import shared.puzzle_image_service as pis
    from desktop.gui_threads import PuzzleImageLoaderThread
    loaded, ready, failed = [], [], []
    monkeypatch.setattr(pis, 'resolve_fragment_image',
                        lambda fl_id, **kw: loaded.append(fl_id) or b'png')
    thread = PuzzleImageLoaderThread(OLD1, **kwargs)
    thread.image_ready.connect(lambda fl_id, data: ready.append(fl_id))
    thread.load_failed.connect(lambda fl_id, err: failed.append(fl_id))
    thread.run()                    # in this thread: what the started thread runs
    return loaded, ready, failed


def test_the_loader_loads_and_reports_the_id_found_again(monkeypatch):
    loaded, ready, failed = _run_loader(monkeypatch, refind=lambda: NOW[2])
    assert (loaded, ready, failed) == ([NOW[2]], [NOW[2]], [])


@pytest.mark.parametrize('refind', [None, lambda: None, lambda: 1 / 0])
def test_the_loader_keeps_its_id_when_none_is_found_again(monkeypatch, refind):
    loaded, ready, failed = _run_loader(monkeypatch, refind=refind)
    assert (loaded, ready, failed) == ([OLD1], [OLD1], [])


# ── opening a saved join ────────────────────────────────────────────────────

def test_opening_a_join_keeps_the_ids_found_again(env, nli_now):
    doc_id = env.save(_join())
    env.win._load_document(doc_id)
    loaders = pwh.take_started()
    assert [t.fl_id for t in loaders] == [OLD1, OLD2]
    for loader in loaders:
        _deliver_as_the_thread_does(loader)
    env.settle()

    stored = {f.sys_id: f for f in env.stored_doc(doc_id).fragments}
    assert (stored[S1].fl_id, stored[S2].fl_id) == (NOW[2], NOW[1])
    assert (stored[S1].x, stored[S2].x) == (10.0, 300.0)
    assert env.item(S1, '2r').puzzle_frag.fl_id == NOW[2]


def test_a_fragment_whose_image_did_not_come_keeps_its_saved_id(env, nli_now):
    doc_id = env.save(_join())
    env.win._load_document(doc_id)
    first, second = pwh.take_started()
    _deliver_as_the_thread_does(first)
    second.fail()
    env.settle()

    stored = {f.sys_id: f for f in env.stored_doc(doc_id).fragments}
    assert (stored[S1].fl_id, stored[S2].fl_id) == (NOW[2], OLD2)


def test_the_reading_desks_puzzle_picture_is_composed_under_the_ids_now(monkeypatch, nli_now):
    from PIL import Image

    import shared.puzzle_export as pe
    import shared.puzzle_image_service as pis
    from desktop.reading_desk_puzzles import PuzzlePictureThread
    composed, pictures = [], []

    def _compose(fragments, images, **_kw):
        composed.append([f.fl_id for f in fragments])
        return Image.new('RGB', (40, 30), 'white')

    monkeypatch.setattr(pe, 'compose_puzzle_export', _compose)
    monkeypatch.setattr(pis, 'get_puzzle_image_service', lambda *a, **k: object())
    join = {'id': 'j1', 'fragments': [
        {'sys_id': S1, 'folio_label': '2r', 'fl_id': OLD1, 'shelfmark': 'T-S A 1'},
        {'sys_id': S2, 'folio_label': '1r', 'fl_id': NOW[0], 'shelfmark': 'T-S B 2'}]}
    thread = PuzzlePictureThread(join)
    thread.image_loaded.connect(lambda image, missing: pictures.append(missing))
    thread.run()
    assert composed == [[NOW[2], NOW[0]]]
    assert pictures == [0]
    assert join['fragments'][0]['fl_id'] == OLD1      # the reader's saved row is not rewritten here


def test_the_loaders_of_one_opened_join_ask_each_list_once(env, nli_now):
    import threading
    from shared.puzzle_model import PuzzleFragment
    frags = [PuzzleFragment(sys_id=S1, folio_label=label, fl_id=f'10000{n}', shelfmark='T-S A 1',
                            x=10.0 * n, y=0.0)
             for n, label in enumerate(['1r', '1v', '2r', 'Frag. 002v'])]
    doc_id = env.save(frags)
    env.win._load_document(doc_id)
    loaders = pwh.take_started()
    found = {}

    def _ask(loader):
        found[loader.fl_id] = loader.kwargs['refind']()

    threads = [threading.Thread(target=_ask, args=(t,)) for t in loaders]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert sorted(nli_now) == [(S1, 1), (S1, 2)]
    assert [found[f.fl_id] for f in frags] == NOW


def test_the_lookup_does_not_change_the_saved_fragment_before_its_image_is_in(env, nli_now):
    doc_id = env.save(_join())
    env.win._load_document(doc_id)
    first = pwh.take_started()[0]
    assert first.kwargs['refind']() == NOW[2]
    assert env.win._unplaced[(S1, '2r')].fl_id == OLD1
