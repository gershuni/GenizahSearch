# -*- coding: utf-8 -*-
"""desktop/catalog_warmup.py: the lists first, the Hebrew labels only once a list can be read; and
the two sets of ids every list needs are read once, however many threads ask for them."""
import os
import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6")
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop.catalog_warmup import CatalogWarmup  # noqa: E402
from shared.catalog_criteria import CRITERIA  # noqa: E402
from shared.fjms_service import FjmsService  # noqa: E402
from shared.metadata_manager import MetadataManager  # noqa: E402

LABELS = [c.key for c in CRITERIA if c.kind == 'list']


@pytest.fixture(scope="module", autouse=True)
def _app():
    yield QApplication.instance() or QApplication([])


@pytest.fixture
def warmup():
    """``make(labels)`` starts one: what it read is in ``did``, the manager in ``manager[0]``."""
    did, manager, threads = [], [None], []
    fjms = SimpleNamespace(pre_warm_caches=lambda: did.append('lists'),
                           catalogued_ids=lambda: did.append('catalogued'),
                           criterion_value_labels=did.append)

    def make(labels=True, **more):
        thread = CatalogWarmup(fjms, None, lambda: manager[0], labels)
        for name, value in more.items():
            setattr(thread, name, value)
        threads.append(thread)
        thread.start()
        return thread

    yield SimpleNamespace(make=make, did=did, manager=manager)
    for thread in threads:
        thread.requestInterruption()
        assert thread.wait(5000)


def _manager(did, loaded=True):
    return SimpleNamespace(_csv_bank_loaded=loaded, corpus_sys_ids=lambda: did.append('corpus'))


def _until(ready):
    end = time.monotonic() + 5
    while not ready() and time.monotonic() < end:
        time.sleep(.01)
    assert ready()


def test_the_labels_wait_until_a_list_can_be_read(warmup):
    thread = warmup.make(STEP_MS=5)
    _until(lambda: thread.tree_ready)
    time.sleep(.1)
    assert warmup.did == ['lists'], "no manager yet"
    warmup.manager[0] = _manager(warmup.did, loaded=False)
    time.sleep(.1)
    assert warmup.did == ['lists'], "libraries.csv is still being read"
    warmup.manager[0]._csv_bank_loaded = True
    assert thread.wait(5000)
    assert warmup.did == ['lists', 'corpus', 'catalogued'] + LABELS


def test_the_labels_are_read_all_the_same_when_the_list_never_comes(warmup):
    assert warmup.make(STEP_MS=5, MOST_WAIT_S=.05).wait(5000)
    assert warmup.did == ['lists'] + LABELS


def test_the_wait_ends_with_the_program(warmup):
    thread = warmup.make(STEP_MS=5)
    _until(lambda: thread.tree_ready)
    thread.requestInterruption()
    assert thread.wait(5000) and warmup.did == ['lists']


def test_english_reads_no_labels_and_waits_for_nothing(warmup):
    assert warmup.make(labels=False).wait(5000)
    assert warmup.did == ['lists']


def _from_threads(ask, n=4):
    out, gate = [], threading.Barrier(n)

    def run():
        gate.wait()
        out.append(ask())

    threads = [threading.Thread(target=run) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert len(out) == n
    return out


def test_the_corpus_is_read_once_for_all_who_ask():
    reads = []

    class Bank(dict):
        def __iter__(self):
            reads.append(1)
            time.sleep(.05)
            return super().__iter__()

    manager = MetadataManager.__new__(MetadataManager)
    manager.csv_bank, manager._csv_bank_loaded = Bank({"990001000205171": {}}), True
    got = _from_threads(manager.corpus_sys_ids)
    assert len(reads) == 1 and all(ids is got[0] for ids in got)


def test_the_catalogued_ids_are_read_once_for_all_who_ask():
    reads = []

    def execute(_sql):
        reads.append(1)
        time.sleep(.05)
        return [("990001000205171",)]

    service = FjmsService.__new__(FjmsService)
    service._conn = SimpleNamespace(execute=execute)
    got = _from_threads(service.catalogued_ids)
    assert len(reads) == 1 and got[0] == {"990001000205171"} and all(ids is got[0] for ids in got)
    service._conn = None
