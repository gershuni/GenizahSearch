# -*- coding: utf-8 -*-
"""The Lists tab's export (desktop/list_export.py): a list named with characters Excel
refuses still exports, a file open in Excel or Word asks instead of failing silently,
and any other failure is shown in a message box.

Before, ``ws.title = list_name[:31]`` raised openpyxl's ValueError for ``: / \\ [ ] * ?``
and every ``wb.save`` / ``doc.save`` / ``open(path, 'w')`` let a PermissionError escape
to ``sys.excepthook``, which only logs: the user clicked Export and nothing happened.
"""
from __future__ import annotations

import builtins
import io
import json
import os

import openpyxl
import pytest
from PyQt6.QtWidgets import QApplication, QLabel, QWidget

import desktop.export_save as es
import genizah_core
from desktop import list_export as le

pytestmark = pytest.mark.gui  # imports PyQt6

APP = QApplication.instance() or QApplication([])

ITEMS = [{'sys_id': '990001', 'shelfmark': 'T-S 12.123', 'title': 'Letter', 'tags': ['a'], 'notes': 'n',
          'img': 3, 'source': 'search'}]


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


class _Meta:
    def get_library_for_id(self, sys_id):
        return 'CUL'


class _Lists:
    def __init__(self, name):
        self.data = {'lists': {'L1': {'name': name}}}

    def get_items_sorted(self, list_id, sort_by=None):
        return list(ITEMS)


class Window(QWidget):
    """What the export reads from GenizahGUI, with its methods bound the way the class binds them."""
    _export_list_format = le.export_list_format
    _format_item_text = le.format_item_text
    _export_as_text = le.export_as_text
    _export_as_json = le.export_as_json
    _export_as_excel = le.export_as_excel
    _export_as_word = le.export_as_word
    _save_text_to_file = le.save_text_to_file

    def __init__(self, name='My list'):
        super().__init__()
        self.status_label = QLabel(self)
        self.meta_mgr = _Meta()
        self.lists_mgr = _Lists(name)

    def _format_image_display(self, img):
        return str(img) if img not in (None, "") else ""


@pytest.fixture
def boxes(monkeypatch):
    shown = []
    monkeypatch.setattr(le.QMessageBox, 'warning', lambda *a, **k: shown.append(('warning',) + a[1:]))
    monkeypatch.setattr(le.QMessageBox, 'information', lambda *a, **k: shown.append(('information',) + a[1:]))
    return shown


def _save_to(monkeypatch, path):
    """The Save dialog answers ``path``; the default it was offered is recorded."""
    offered = []

    def dialog(parent, title, default, filt):
        offered.append(default)
        return (str(path) if path else '', '')
    monkeypatch.setattr(le.QFileDialog, 'getSaveFileName', dialog)
    return offered


@pytest.fixture
def lock(monkeypatch):
    """Writes to the locked path raise PermissionError (a file open in Excel or Word)
    until the returned state's path is cleared."""
    real_open = io.open
    state = {'path': None}

    def fake_open(file, mode='r', *a, **k):
        if (state['path'] and isinstance(file, (str, os.PathLike)) and any(c in mode for c in 'wax+')
                and os.path.normcase(os.path.abspath(os.fspath(file))) == state['path']):
            raise PermissionError(13, 'Permission denied', os.fspath(file))
        return real_open(file, mode, *a, **k)

    monkeypatch.setattr(builtins, 'open', fake_open)
    monkeypatch.setattr(io, 'open', fake_open)

    def _lock(path):
        state['path'] = os.path.normcase(os.path.abspath(str(path)))
        return state
    return _lock


# ── the sheet title and the file name ────────────────────────────────


@pytest.mark.parametrize('name, title', [
    ('My list', 'My list'),
    ('a:b/c\\d[e]*f?', 'a_b_c_d_e__f_'),
    ("'quoted'", 'quoted'),
    ('x' * 40, 'x' * 31),
    ('', 'List'),
    ('[]', 'List'),
    ('History', 'History_'),
    ('רשימה: גניזה', 'רשימה_ גניזה'),
])
def test_the_sheet_title_is_one_excel_accepts(name, title):
    assert le.excel_sheet_title(name) == title
    openpyxl.Workbook().active.title = le.excel_sheet_title(name)   # raises ValueError if refused


def test_openpyxl_refuses_the_raw_names_this_guards():
    ws = openpyxl.Workbook().active
    for bad in ('a:b', 'a/b', 'a\\b', 'a[b', 'a]b', 'a*b', 'a?b'):
        with pytest.raises(ValueError):
            ws.title = bad


@pytest.mark.parametrize('text, stem', [
    ('My list', 'My list'),
    ('a/b:c*?"<>|', 'a_b_c______'),
    ('CON', '_CON'),
    ('com1.backup', '_com1.backup'),
    ('name. ', 'name'),
    ('...', 'list'),
    ('', 'list'),
    ('א' * 200, 'א' * 80),
])
def test_the_default_file_name_is_one_windows_accepts(text, stem):
    assert es.safe_file_stem(text, 'list') == stem


# ── the export ───────────────────────────────────────────────────────


def test_a_list_named_with_characters_excel_refuses_still_exports(monkeypatch, tmp_path, boxes):
    out = tmp_path / 'out.xlsx'
    offered = _save_to(monkeypatch, out)
    w = Window('Notes: T-S 12/1 [draft]?')
    w._export_list_format('L1', 'excel')
    assert boxes == []
    wb = openpyxl.load_workbook(out)
    assert wb.active.title == 'Notes_ T-S 12_1 _draft__'
    assert wb.active.cell(row=2, column=1).value == 'T-S 12.123'
    assert os.path.basename(offered[0]) == 'Notes_ T-S 12_1 [draft]_.xlsx'   # brackets are fine in a file name
    assert w.status_label.text() == 'List exported successfully.'


@pytest.mark.parametrize('fmt, ext', [('excel', 'xlsx'), ('word', 'docx'), ('json', 'json')])
def test_a_file_open_in_another_program_is_saved_after_retry(monkeypatch, tmp_path, lock, boxes, fmt, ext):
    out = tmp_path / f'out.{ext}'
    _save_to(monkeypatch, out)
    state = lock(out)
    asked = []

    def ask(parent, path):
        asked.append(path)
        state.update(path=None)        # the user closed Excel / Word, then chose Retry
        return es.RETRY
    monkeypatch.setattr(es, 'ask_locked', ask)
    w = Window()
    w._export_list_format('L1', fmt)
    assert asked == [str(out)] and boxes == []
    assert out.exists() and out.stat().st_size > 0
    assert w.status_label.text() == 'List exported successfully.'


def test_a_locked_file_can_be_saved_under_another_name(monkeypatch, tmp_path, lock, boxes):
    out, other = tmp_path / 'out.xlsx', tmp_path / 'out (2).xlsx'
    _save_to(monkeypatch, out)
    lock(out)
    monkeypatch.setattr(es, 'ask_locked', lambda parent, path: es.RENAME)
    monkeypatch.setattr(es, 'pick_other_path', lambda parent, path: str(other))
    Window()._export_list_format('L1', 'excel')
    assert other.exists() and not out.exists() and boxes == []


def test_cancel_on_a_locked_file_writes_nothing_and_shows_no_error(monkeypatch, tmp_path, lock, boxes):
    out = tmp_path / 'out.docx'
    _save_to(monkeypatch, out)
    lock(out)
    monkeypatch.setattr(es, 'ask_locked', lambda parent, path: es.CANCEL)
    w = Window()
    w._export_list_format('L1', 'word')
    assert not out.exists() and boxes == [] and w.status_label.text() == ''


def test_the_text_file_goes_through_the_same_question(monkeypatch, tmp_path, boxes):
    out = tmp_path / 'out.txt'
    _save_to(monkeypatch, out)
    tries = []

    def fake_write(path, text, *a, **k):     # the fake writer: locked once, then written
        tries.append(path)
        if len(tries) == 1:
            raise PermissionError(13, 'Permission denied', path)
        with open(path, 'w', encoding='utf-8') as f:
            f.write(text)
    monkeypatch.setattr(le, 'write_text', fake_write)
    monkeypatch.setattr(es, 'ask_locked', lambda parent, path: es.RETRY)
    w = Window('My list')
    w._save_text_to_file("=== My list ===", 'My list')
    assert tries == [str(out), str(out)]
    assert out.read_text(encoding='utf-8') == "=== My list ==="


def test_any_other_write_error_is_shown(monkeypatch, tmp_path, boxes):
    _save_to(monkeypatch, tmp_path / 'out.json')

    def full(path, text, *a, **k):
        raise OSError(28, 'No space left on device')
    monkeypatch.setattr(le, 'write_text', full)
    w = Window()
    w._export_list_format('L1', 'json')
    assert len(boxes) == 1 and boxes[0][0] == 'warning' and boxes[0][1] == 'Export Error'
    assert 'No space left on device' in boxes[0][2]
    assert w.status_label.text() == ''


def test_a_failure_while_building_the_file_is_shown(monkeypatch, tmp_path, boxes):
    _save_to(monkeypatch, tmp_path / 'out.xlsx')

    class Broken(_Meta):
        def get_library_for_id(self, sys_id):
            raise RuntimeError('metadata unavailable')
    w = Window()
    w.meta_mgr = Broken()
    w._export_list_format('L1', 'excel')
    assert len(boxes) == 1 and 'metadata unavailable' in boxes[0][2]


def test_the_json_export_is_what_it_was(monkeypatch, tmp_path, boxes):
    out = tmp_path / 'out.json'
    _save_to(monkeypatch, out)
    Window('My list')._export_list_format('L1', 'json')
    data = json.loads(out.read_text(encoding='utf-8'))
    assert data['list_name'] == 'My list' and data['items'] == ITEMS


def test_an_empty_list_says_so(monkeypatch, boxes):
    w = Window()
    w.lists_mgr.get_items_sorted = lambda *a, **k: []
    w._export_list_format('L1', 'excel')
    assert boxes == [('information', 'Export List', 'List is empty.')]


def test_every_list_export_writes_through_the_one_helper():
    """No export function in desktop/list_export.py writes its file itself: each hands a
    writer to _save, which is the module's only save_export call."""
    import ast
    from pathlib import Path
    tree = ast.parse(Path(le.__file__).read_text(encoding='utf-8'))
    for fn in (n for n in tree.body if isinstance(n, ast.FunctionDef)):
        calls = [n for n in ast.walk(fn) if isinstance(n, ast.Call)]
        names = {c.func.id for c in calls if isinstance(c.func, ast.Name)}
        assert 'open' not in names, fn.name
        if fn.name != '_save':
            assert 'save_export' not in names, fn.name
        if fn.name in ('export_as_json', 'export_as_excel', 'export_as_word', 'save_text_to_file'):
            assert '_save' in names, f"{fn.name} does not write through _save"
