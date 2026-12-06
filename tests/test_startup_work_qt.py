# -*- coding: utf-8 -*-
"""The window's side of the startup queue (desktop/startup_work.py, 2026-11-23): the shelfmark
completer filled across event-loop turns with the same rows as at once, and attached only when
full; and a step that waits for the queue (the restored Browse page for the browse map) runs
once, whether the queue was there first or not.
"""
from __future__ import annotations

import re
import types

import pytest
from PyQt6.QtCore import QObject, Qt, pyqtSignal
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QLineEdit, QWidget

import genizah_app

pytestmark = pytest.mark.gui

UR = Qt.ItemDataRole.UserRole


def _host():
    csv_bank = {
        '990000000000000001': {'shelfmark': 'T-S 12.123'},
        '990000000000000002': {'shelfmark': 'T-S 12.123'},
        '990000000000000003': {'shelfmark': 'MS. Heb. a.1'},
        '990000000000000004': {'shelfmark': 'Or. 5557B'},
        '990000000000000005': {'shelfmark': 'ENA 1052.1'},
        '990000000000000006': {'shelfmark': ''},
    }
    parts = [{'display': 'heb. d. 29 part 2', 'normalized': 'hebd29part2',
              'part_id': 'MS. Heb. d. 29/2'}]
    host = QWidget()
    host.meta_mgr = types.SimpleNamespace(csv_bank=csv_bank, get_part_autocomplete_list=lambda: parts)
    host.browse_shelf_input = QLineEdit(host)
    return host


def _rows(model):
    return [(model.item(i).text(), model.item(i).data(UR), model.item(i).data(UR + 1))
            for i in range(model.rowCount())]


def test_the_completer_filled_in_turns_has_the_rows_filled_at_once():
    whole = _host()
    assert genizah_app.GenizahGUI.setup_shelfmark_completer(whole) is True
    from desktop.startup_work import shelfmark_completer_rows
    host = _host()
    host._COMPLETER_CHUNK = 2
    genizah_app.GenizahGUI._fill_shelfmark_completer(host, shelfmark_completer_rows(host.meta_mgr))
    assert getattr(host, 'shelf_completer', None) is None        # never offered half-filled
    QTest.qWait(200)
    assert _rows(host.shelf_model) == _rows(whole.shelf_model)
    assert host.valid_shelf_keys == whole.valid_shelf_keys
    assert host.browse_shelf_input.completer() is host.shelf_completer
    assert host.shelf_completer.filterMode() == Qt.MatchFlag.MatchStartsWith


def test_parts_alone_make_no_completer():
    host = _host()
    rows = [('heb. d. 29 part 2', 'hebd29part2', 'MS. Heb. d. 29/2')]
    assert genizah_app.GenizahGUI.setup_shelfmark_completer(host, rows) is False
    genizah_app.GenizahGUI._fill_shelfmark_completer(host, rows)
    QTest.qWait(50)
    assert getattr(host, 'shelf_completer', None) is None


class _Work(QObject):
    browse_map_ready = pyqtSignal()

    def __init__(self, loaded):
        super().__init__()
        self.browse_map_loaded = loaded


def _waiter(work):
    host = types.SimpleNamespace(_startup_work=work, calls=[])
    step = genizah_app._after_startup_step
    return host, lambda: step(host, 'browse_map_loaded', 'browse_map_ready',
                              lambda: host.calls.append(1))


def test_a_step_waits_for_the_browse_map_and_runs_once():
    work = _Work(False)
    host, wait = _waiter(work)
    wait()
    assert host.calls == []
    work.browse_map_loaded = True
    work.browse_map_ready.emit()
    work.browse_map_ready.emit()
    assert host.calls == [1]


def test_a_step_runs_at_once_when_the_map_is_in_or_there_is_no_queue():
    host, wait = _waiter(_Work(True))
    wait()
    assert host.calls == [1]
    host, wait = _waiter(None)
    wait()
    assert host.calls == [1]


def test_the_restore_no_longer_rebuilds_the_history_menus():
    import inspect
    src = inspect.getsource(genizah_app.GenizahGUI._restore_session)
    assert '_refresh_search_history' not in src and '_refresh_comp_history' not in src
    # A saved sys_id waits for the browse map only; a shelfmark or FL id alone for Browse's
    # resolver index, with the gate opened (nothing is shown until it is resolved).
    assert "self, *wait_for, _restore_browse" in src
    assert "('browse_map_loaded', 'browse_map_ready')" in src
    assert re.search(r"_open_startup_gate\(self\)\s+wait_for = \('browse_resolver_built', "
                     r"'browse_resolver_ready'\)", src)


def test_the_fallback_builds_the_completer_once_the_loaders_end():
    host = _host()
    finished = []
    host.meta_mgr.background_loading_finished = lambda: bool(finished)
    host.setup_shelfmark_completer = lambda: genizah_app.GenizahGUI.setup_shelfmark_completer(host)
    genizah_app.GenizahGUI._completer_after_background_loading(host)
    QTest.qWait(700)
    assert getattr(host, 'shelf_completer', None) is None          # libraries.csv still loading
    finished.append(True)
    QTest.qWait(700)
    assert host.browse_shelf_input.completer() is host.shelf_completer
    assert not host._completer_fallback_timer.isActive()


def test_a_restored_desk_waits_for_the_queues_first_phase_only():
    # PR #105 x #111: the old loaders never start, so background_loading_finished() is True at
    # once; the desk waits for phase 1 (the catalogue read), not for phase 2's builds.
    busy = genizah_app._startup_loading_busy
    window = types.SimpleNamespace(_startup_work=types.SimpleNamespace(phase1_done=False),
                                   meta_mgr=types.SimpleNamespace(background_loading_finished=lambda: True),
                                   searcher=types.SimpleNamespace(_fl_id_index_building=True))
    assert busy(window) is True
    window._startup_work.phase1_done = True
    assert busy(window) is False                 # phase 2 (here the FL-id build) does not hold it
    window._startup_work = None                  # no queue: the loaders' own answer, as before
    assert busy(window) is True


def test_a_qthread_s_mark_goes_with_the_thread():
    from PyQt6.QtCore import QThread
    from desktop.gui_threads import mark_user_work_started
    from shared import background_work

    class _Worker(QThread):
        def run(self):
            mark_user_work_started()               # and never says it ended (terminated)
    worker = _Worker()
    worker.start()
    assert worker.wait(2000)
    try:
        assert background_work.user_work_running()
        background_work._drop_gone_workers()
        assert not background_work.user_work_running()
    finally:
        background_work._user_threads.clear()


# --- Composition grouping waits for the queue's catalogue and Oxford parts (2026-12-06) ---------
# A search shown before the queue had loaded libraries.csv and the Oxford parts was grouped by
# whatever titles the cache held and with each Oxford folio alone: the same search gave one
# list before the load and another after.

TORAH = [f"99000000000000010{n}" for n in range(1, 6)]
TORAH_WITH = "990000000000000106"
FOLIOS = ["990000000000000401", "990000000000000402"]
PART = "MS. Heb. d. 62/83"


@pytest.fixture
def grouping(tmp_path, monkeypatch):
    """A real queue, catalogue load and engine; the queue held in its first step (the browse
    map) until ``release`` is set. The cache holds the network title ``תורה `` for TORAH_WITH."""
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from desktop.gui_threads import GroupingThread
    from desktop.startup_work import StartupWork
    from shared import shelfmark_bridge
    from shared.codicological import CodicologicalManager
    from shared.config import Config
    from shared.metadata_manager import MetadataManager, _BoundedLRUCache
    from shared.search_engine import SearchEngine

    monkeypatch.setattr(shelfmark_bridge, '_CUDL_ALIAS_INDEX', None)
    monkeypatch.setattr(shelfmark_bridge, '_ALIAS_SOURCE', None)
    rows = [f"{sid},,Ms. EVR II B {sid[-2:]},RNL,,,,תורה" for sid in TORAH]
    rows.append(f"{TORAH_WITH},,Ms. EVR II B 27,RNL,,,,תורה : ; עם ניקוד וטעמים")
    rows += [f"{sid},{PART},MS heb. d.62/{sid[-2:]},Oxford,,,,Siddur" for sid in FOLIOS]
    csv_path = tmp_path / 'libraries.csv'
    csv_path.write_text('system_number,oxford_part_id,call_numbers,library_code,a,b,c,titles\n'
                        + '\n'.join(rows) + '\n', encoding='utf-8')
    monkeypatch.setattr(Config, 'LIBRARIES_CSV', str(csv_path))

    mgr = MetadataManager.__new__(MetadataManager)
    mgr.csv_bank = {}
    mgr._csv_bank_loaded = False
    mgr._csv_bank_done = threading.Event()
    mgr.nli_cache = _BoundedLRUCache(data={TORAH_WITH: {'shelfmark': 'Ms. EVR II B 27', 'title': 'תורה '}})
    mgr.nli_executor = ThreadPoolExecutor(max_workers=2)
    mgr.save_caches = lambda: None
    mgr.fetched = []
    mgr._fetch_single_worker = lambda sid: mgr.fetched.append(sid) or (sid, {'title': 'תורה '})
    codico = mgr.codico_mgr = CodicologicalManager()

    def load_parts(csv_bank=None):
        codico.folio_to_part = {sid: PART for sid in FOLIOS if sid in csv_bank}
        codico.part_to_folios = {PART: list(FOLIOS)}
        codico.part_metadata = {PART: {'title': 'Siddur'}}
        codico._loaded = True
        return True
    codico.load = load_parts
    engine = SearchEngine.__new__(SearchEngine)
    engine.meta_mgr = mgr

    release = threading.Event()
    work = StartupWork(mgr, types.SimpleNamespace(_load_browse_map=lambda: release.wait(10),
                                                  build_fl_id_index_now=lambda: None),
                       gate_timeout=0, gc_freeze=lambda: None)
    work.phase2_steps = lambda: []
    work.start()
    pages = [{'raw_header': f"{sid}_IE{sid[-4:]}_P000001_FL{sid[-6:]}", 'uid': f"{sid}_P1",
              'score': 10 + n, 'text': 'בראשית ברא אלהים'} for n, sid in enumerate(TORAH + [TORAH_WITH] + FOLIOS)]
    # The search ended now: its pages grouped by manuscript on the UI thread, parts not in yet.
    items = engine.group_pages_by_manuscript(pages)
    assert len(items) == 8
    thread = GroupingThread(engine, items, 5)
    seen = types.SimpleNamespace(status=[], finished=[], errors=[])
    direct = Qt.ConnectionType.DirectConnection
    thread.status_signal.connect(seen.status.append, direct)
    thread.finished_signal.connect(lambda *a: seen.finished.append(a), direct)
    thread.error_signal.connect(seen.errors.append, direct)
    yield types.SimpleNamespace(thread=thread, release=release, seen=seen, mgr=mgr, work=work)
    release.set()
    thread.requestInterruption()
    assert thread.wait(5000) and not thread.isRunning()
    work._thread.join(5)
    mgr.nli_executor.shutdown(wait=True)


def _until(cond, seconds=5.0):
    import time
    deadline = time.monotonic() + seconds
    while not cond() and time.monotonic() < deadline:
        time.sleep(0.01)
    return cond()


def test_grouping_waits_for_the_catalogue_and_the_parts_then_groups_with_them(grouping):
    g = grouping
    g.thread.start()
    assert _until(lambda: g.seen.status)
    assert g.seen.status[0] == genizah_app.tr("Waiting for the catalogue to load...")
    assert not _until(lambda: g.seen.finished, seconds=0.3) and g.thread.isRunning()
    g.release.set()
    assert g.thread.wait(5000) and not g.thread.isRunning()
    assert g.seen.errors == [] and len(g.seen.finished) == 1
    main, appendix = g.seen.finished[0][0], g.seen.finished[0][1]
    # The catalogue's titles: "תורה" has 5 members, not more than 5, so none is collapsed;
    # the two folios are one item, their part.
    assert appendix == {}
    assert sorted((i['type'], i['sys_id']) for i in main) == sorted(
        [('manuscript', sid) for sid in TORAH + [TORAH_WITH]] + [('part', FOLIOS[0])])
    assert g.mgr.fetched == []                   # every id is in the catalogue


def test_grouping_stopped_while_it_waits_ends_and_delivers_nothing(grouping):
    g = grouping
    g.thread.start()
    assert _until(lambda: g.seen.status)
    g.thread.requestInterruption()
    assert g.thread.wait(2000) and not g.thread.isRunning()
    assert g.seen.finished == [] and g.seen.errors == []
    assert not g.work.phase1_done                # it did not wait for the queue to end
