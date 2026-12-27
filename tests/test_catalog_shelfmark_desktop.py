"""Desktop pickers for shelfmarks that name several records.

The Puzzle add box, the Joins dialog fragment B and Share a Discovery.
The resolver worker is replaced by a fake
whose answer the test delivers, so each case is exact about what the user sees:
two options call the picker with numbered labels, choosing adds the chosen record,
cancel adds nothing, and a Puzzle lookup answered after New/Open adds nothing.
"""
import gc
import sys
import time
import types

import pytest

pytestmark = pytest.mark.gui

from PyQt6.QtWidgets import (  # noqa: E402
    QApplication, QComboBox, QLineEdit, QPushButton, QWidget,
)

sys.path.insert(0, __file__.rsplit('\\', 1)[0].rsplit('/', 1)[0])
import puzzle_window_harness as pwh  # noqa: E402

TWO = [{'sys_id': '990000000000000011', 'shelfmark': 'Moss. VIII,402.1', 'title': ''},
       {'sys_id': '990000000000000012', 'shelfmark': 'Moss. VIII,402.2', 'title': 'Part two'}]


class FakeResolver:
    """Stands in for desktop.gui_threads.ShelfmarkResolveThread."""
    made: list = []

    def __init__(self, meta_mgr, text):
        self.meta_mgr, self.text = meta_mgr, text
        self.resolved, self.failed = pwh.FakeSignal(), pwh.FakeSignal()
        FakeResolver.made.append(self)

    def start(self):
        pass

    def isRunning(self):
        return False

    def wait(self, *_a):
        return True


@pytest.fixture(autouse=True)
def _fresh():
    FakeResolver.made.clear()
    yield


def _wait(condition, timeout=10.0):
    """Deliver queued cross-thread signals until `condition()` holds."""
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, 'timed out waiting'
        QApplication.processEvents()
        time.sleep(0.01)


# ---------------------------------------------------------------- C: Puzzle

@pytest.fixture
def env(tmp_path, monkeypatch):
    e = pwh.PuzzleEnv.create(tmp_path, monkeypatch)
    monkeypatch.setattr(e.dp, 'ShelfmarkResolveThread', FakeResolver)
    e.host.meta_mgr = types.SimpleNamespace(get_meta_for_id=lambda sid: ('', ''),
                                            get_library_for_id=lambda sid: '')
    e.host._ensure_shelf_map = lambda: None
    e.host._shelf_to_sys = {}
    yield e
    e.close()


def _type_and_add(env, text):
    env.win.shelfmark_input.setText(text)
    env.win._on_add_shelfmark()
    assert len(FakeResolver.made) == 1 and FakeResolver.made[0].text == text
    assert not env.win.btn_add.isEnabled()          # busy while the lookup runs
    return FakeResolver.made[0]


def _labels_seen(env):
    seen = []

    def answer(_text, labels, _current, _editable):
        seen.append(list(labels))
        return labels[1], True
    env.static_answers[env.dp.tr('Shelfmark')] = answer
    return seen


def test_puzzle_two_options_open_the_picker_and_add_the_chosen_one(env):
    seen = _labels_seen(env)
    lookup = _type_and_add(env, 'Mosseri, Jacques, Ms. VIII.402')
    lookup.resolved.emit({'sys_id': None, 'options': TWO, 'selected_shelfmark': None})
    assert seen == [['1. Moss. VIII,402.1', '2. Moss. VIII,402.2 | Part two']]
    assert [m.sys_id for m in pwh.FakeMetaLoader.made] == ['990000000000000012']
    assert env.win.btn_add.isEnabled() and env.win.shelfmark_input.text() == ''


def test_puzzle_cancelled_picker_adds_nothing(env):
    env.static_answers[env.dp.tr('Shelfmark')] = lambda *a: ('', False)
    lookup = _type_and_add(env, 'Mosseri, Jacques, Ms. VIII.402')
    lookup.resolved.emit({'sys_id': None, 'options': TWO, 'selected_shelfmark': None})
    assert pwh.FakeMetaLoader.made == []
    assert env.win.shelfmark_input.text() == 'Mosseri, Jacques, Ms. VIII.402'


@pytest.mark.parametrize('replacement', ['new', 'open_join'])
def test_puzzle_lookup_answered_after_the_canvas_was_replaced_adds_nothing(env, replacement):
    from shared.puzzle_model import PuzzleFragment
    doc_b = env.save([PuzzleFragment(sys_id='990011', folio_label='1r', fl_id='FL11', shelfmark='T-S B 11',
                                     x=10.0, y=20.0)], title='B')
    lookup = _type_and_add(env, 'T-S K 08.026')
    if replacement == 'new':
        env.win._on_new_puzzle()
    else:
        env.open(doc_b)
    lookup.resolved.emit({'sys_id': '990051208260205171', 'options': [], 'selected_shelfmark': 'T-S K8.26'})
    lookup.resolved.emit({'sys_id': None, 'options': TWO, 'selected_shelfmark': None})   # no picker either
    asked = {'990051208260205171'} | {o['sys_id'] for o in TWO}
    assert [m.sys_id for m in pwh.FakeMetaLoader.made if m.sys_id in asked] == []   # opening B loads its own
    assert env.static_calls == []
    assert env.win.btn_add.isEnabled()


def test_puzzle_unique_answer_adds_and_none_says_not_found(env):
    lookup = _type_and_add(env, 'T-S K 08.026')
    lookup.resolved.emit({'sys_id': '990051208260205171', 'options': [], 'selected_shelfmark': 'T-S K8.26'})
    assert [m.sys_id for m in pwh.FakeMetaLoader.made] == ['990051208260205171']
    FakeResolver.made.clear()
    lookup = _type_and_add(env, 'nothing 999')
    lookup.resolved.emit({'sys_id': None, 'options': [], 'selected_shelfmark': None})
    assert env.dp.tr('Shelfmark not found') in env.win.statusBar().currentMessage()


def test_puzzle_quick_map_hit_needs_no_lookup(env):
    env.host._shelf_to_sys = {env.dp.normalize_shelfmark('T-S X 7'): '990077'}
    env.win.shelfmark_input.setText('T-S X 7')
    env.win._on_add_shelfmark()
    assert FakeResolver.made == []
    assert [m.sys_id for m in pwh.FakeMetaLoader.made] == ['990077']


# ---------------------------------------------------------------- D: Joins dialog fragment B

class _Host(QWidget):
    visible = True

    def isVisible(self):
        return self.visible


def _joins_host(monkeypatch, csv_bank=None):
    import desktop.corrections_ui as cu
    import desktop.gui_threads as gt
    monkeypatch.setattr(gt, 'ShelfmarkResolveThread', FakeResolver)
    monkeypatch.setattr(gt, '_keep_until_finished', lambda w: None)
    host = _Host()
    host.frag_a_input, host.frag_b_input = QLineEdit(host), QLineEdit(host)
    host.notes_input, host.type_combo = QLineEdit(host), QComboBox(host)
    host.btn_create = QPushButton(host)
    host.document_id = '990000000000000001'
    host._selected_doc_id_b = None
    host.meta_mgr = types.SimpleNamespace(csv_bank=csv_bank or {}, resolve_system_by_shelfmark=None)
    host.finished = []
    for name in ('create_new_join', '_resolve_frag_b_then_create', '_on_frag_b_resolved', '_normalize_shelfmark'):
        setattr(host, name, types.MethodType(getattr(cu.JoinsDialog, name), host))
    host._finish_create_join = lambda *a: host.finished.append(a)
    return host


def _choose_second(monkeypatch, seen=None):
    import desktop.shelfmark_picker as sp

    def get_item(parent, title, text, labels, current, editable):
        if seen is not None:
            seen.append(list(labels))
        return labels[1], True
    monkeypatch.setattr(sp.QInputDialog, 'getItem', staticmethod(get_item))


def test_joins_fragment_b_picker_sends_the_chosen_record(monkeypatch):
    seen = []
    _choose_second(monkeypatch, seen)
    host = _joins_host(monkeypatch)
    host.frag_a_input.setText('T-S 1.1')
    host.frag_b_input.setText('Mosseri, Jacques, Ms. VIII.402')
    host.create_new_join()
    assert len(FakeResolver.made) == 1 and not host.btn_create.isEnabled()
    FakeResolver.made[0].resolved.emit({'sys_id': None, 'options': TWO, 'selected_shelfmark': None})
    assert seen == [['1. Moss. VIII,402.1', '2. Moss. VIII,402.2 | Part two']]
    assert host.finished == [('T-S 1.1', 'Moss. VIII,402.2', None, None, '990000000000000001', '990000000000000012')]
    assert host.btn_create.isEnabled()


def test_joins_fragment_b_cancel_creates_nothing(monkeypatch):
    import desktop.shelfmark_picker as sp
    monkeypatch.setattr(sp.QInputDialog, 'getItem', staticmethod(lambda *a: ('', False)))
    host = _joins_host(monkeypatch)
    host.frag_a_input.setText('T-S 1.1')
    host.frag_b_input.setText('Mosseri, Jacques, Ms. VIII.402')
    host.create_new_join()
    FakeResolver.made[0].resolved.emit({'sys_id': None, 'options': TWO, 'selected_shelfmark': None})
    assert host.finished == []


def test_joins_fragment_b_not_found_or_failed_creates_by_shelfmark_as_before(monkeypatch):
    host = _joins_host(monkeypatch)
    host.frag_a_input.setText('T-S 1.1')
    host.frag_b_input.setText('Unknown 5')
    host.create_new_join()
    FakeResolver.made[0].resolved.emit({'sys_id': None, 'options': [], 'selected_shelfmark': None})
    host.create_new_join()
    FakeResolver.made[1].failed.emit('boom')
    assert host.finished == [('T-S 1.1', 'Unknown 5', None, None, '990000000000000001', None)] * 2


def test_joins_fragment_b_inline_hit_needs_no_lookup_and_closed_dialog_ignores_answers(monkeypatch):
    host = _joins_host(monkeypatch, csv_bank={'990000000000000044': {'shelfmark': 'T-S 4.4'}})
    host.frag_a_input.setText('T-S 1.1')
    host.frag_b_input.setText('T-S 4.4')
    host.create_new_join()
    assert FakeResolver.made == []
    assert host.finished[-1][-1] == '990000000000000044'
    host.frag_b_input.setText('Unknown 5')
    host.create_new_join()
    host.visible = False                            # closed while the lookup ran
    FakeResolver.made[0].resolved.emit({'sys_id': '990000000000000055', 'options': [], 'selected_shelfmark': 'U 5'})
    assert len(host.finished) == 1


def test_joins_fragment_b_real_worker_survives_until_it_answers(monkeypatch):
    """The real ShelfmarkResolveThread and keeper: a worker handed to the keeper before
    start() was released at once and destroyed while running (0xC0000409)."""
    import desktop.corrections_ui as cu

    def slow_resolve(text):
        time.sleep(0.3)
        return {'sys_id': '990000000000000066', 'options': [], 'selected_shelfmark': 'T-S 6.6'}
    host = _Host()
    host.frag_a_input, host.frag_b_input = QLineEdit(host), QLineEdit(host)
    host.notes_input, host.type_combo, host.btn_create = QLineEdit(host), QComboBox(host), QPushButton(host)
    host.document_id, host._selected_doc_id_b = '990000000000000001', None
    host.meta_mgr = types.SimpleNamespace(csv_bank={}, resolve_system_by_shelfmark=slow_resolve)
    host.finished = []
    for name in ('create_new_join', '_resolve_frag_b_then_create', '_on_frag_b_resolved', '_normalize_shelfmark'):
        setattr(host, name, types.MethodType(getattr(cu.JoinsDialog, name), host))
    host._finish_create_join = lambda *a: host.finished.append(a)
    host.frag_a_input.setText('T-S 1.1')
    host.frag_b_input.setText('T-S 06.006')
    host.create_new_join()
    gc.collect()                                    # nothing but the keeper/dialog holds it
    _wait(lambda: host.finished)
    assert host.finished == [('T-S 1.1', 'T-S 6.6', None, None, '990000000000000001', '990000000000000066')]
    assert host._frag_b_pending is None and host.btn_create.isEnabled()
