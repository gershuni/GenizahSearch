"""
"Export selected" for rows without a uid.

A Shelfmark (`#`), Title (`$`) or Catalog (`%`) search gives metadata-only rows, each with
`uid` ''. The selection used to reach the export handlers as a list of uids, so ticking three
such rows sent ['', '', ''] and the handlers kept every row whose uid is '': the file held the
whole result set, with nothing in its name to say so. A row is now named by its uid, else its
manuscript (web/export_state.py::export_row_key), the same on the page's rows and on the
stored export rows.

These go the whole way: the page's selection (compute_selected_uids over the shown rows),
the session's export payload, and the three search export routes.
"""
import io
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _sys_id(i: int) -> str:
    return f'99{i:016d}'


def _metadata_row(i: int) -> dict:
    """A row as the Shelfmark / Title search builds it (shared/search_engine.py)."""
    return {
        'display': {'id': _sys_id(i), 'shelfmark': f'T-S 10.{i}', 'title': f'title {i}',
                    'library_code': 'CUL', 'source': '', 'img': ''},
        'snippet': '', 'full_text': '', 'uid': '', 'raw_header': '', 'raw_file_hl': '',
        'highlight_pattern': None, 'metadata_only': True,
    }


def _text_row(i: int) -> dict:
    return {
        'uid': f'u{i}',
        'display': {'id': _sys_id(i), 'shelfmark': f'T-S 12.{i}', 'title': f'text {i}',
                    'library_code': 'CUL'},
        'raw_header': f'header_{_sys_id(i)}_IE99_P1',
        'snippet': f'a *match* {i}', 'full_text': 'lorem ipsum', 'sort_score': 0.5,
    }


class _Page:
    """The attributes compute_selected_uids reads off SearchUIState."""
    def __init__(self, rows, ticked):
        from web.pages.search_helpers import selection_key
        self.displayed_results = rows
        self.results = rows
        self.selected_keys = {selection_key(rows[i]) for i in ticked}


@pytest.fixture(scope='module')
def client():
    from web.api import init_api_routes
    bare = FastAPI()
    init_api_routes(app_override=bare)
    return TestClient(bare)


@pytest.fixture
def session(monkeypatch):
    from web.api import state
    mgr = MagicMock()
    mgr.get_meta_for_id.side_effect = lambda sid: (f'SM {sid[-2:]}', f'title {sid[-2:]}')
    mgr.get_library_for_id.return_value = 'CUL'
    mgr.parse_full_id_components.return_value = {
        'sys_id': _sys_id(0), 'ie_id': 'IE99', 'p_num': '1', 'fl_id': None}
    monkeypatch.setattr(state, 'meta_mgr', mgr)
    monkeypatch.setattr('web.safe_storage.app',
                        SimpleNamespace(storage=SimpleNamespace(user={})))

    def load(rows, ticked):
        from web import export_state
        from web.pages.search_helpers import compute_selected_uids
        export_state.set_search_export(results=rows, query='#T-S', mode='shelfmark', gap=None,
                                       filters=None, warnings=[], selected_uids=None)
        export_state.update_search_export_selection(compute_selected_uids(_Page(rows, ticked)))
    return load


def _json_ids(client):
    r = client.get('/api/export/json')
    assert r.status_code == 200, r.text
    body = r.json()
    return body['count'], r.headers.get('content-disposition', ''), body['results']


def _excel_rows(client):
    from openpyxl import load_workbook
    r = client.get('/api/export/excel')
    assert r.status_code == 200, r.text
    sheet = load_workbook(io.BytesIO(r.content)).worksheets[0]
    return sheet.max_row - 1, r.headers.get('content-disposition', '')


def test_three_ticked_metadata_rows_of_ten_export_three(client, session):
    rows = [_metadata_row(i) for i in range(10)]
    session(rows, ticked=[1, 4, 7])
    from web import export_state
    assert export_state.get_search_export()['selected_uids'] == [
        _sys_id(1), _sys_id(4), _sys_id(7)]

    count, cd, results = _json_ids(client)
    assert count == 3
    assert '-selected-3' in cd
    assert [r['shelfmark'] for r in results] == ['SM 01', 'SM 04', 'SM 07'], results

    n, cd = _excel_rows(client)
    assert n == 3 and '-selected-3.xlsx' in cd

    r = client.get('/api/export/word')
    assert r.status_code == 200
    assert '-selected-3.docx' in r.headers.get('content-disposition', '')


def test_mixed_text_and_metadata_rows(client, session):
    rows = [_text_row(i) for i in range(5)] + [_metadata_row(i) for i in range(5, 10)]
    session(rows, ticked=[2, 6, 8])
    count, cd, results = _json_ids(client)
    assert count == 3 and '-selected-3' in cd
    assert results[0]['uid'] == 'u2'
    assert [r['shelfmark'] for r in results[1:]] == ['SM 06', 'SM 08'], results
    n, _cd = _excel_rows(client)
    assert n == 3


def test_a_text_row_and_a_metadata_row_of_the_same_manuscript_are_told_apart(client, session):
    rows = [_text_row(3), _metadata_row(3), _metadata_row(4)]
    session(rows, ticked=[0])
    count, _cd, results = _json_ids(client)
    assert count == 1 and results[0]['uid'] == 'u3'


def test_nothing_ticked_exports_every_row(client, session):
    rows = [_metadata_row(i) for i in range(10)]
    session(rows, ticked=[])
    count, cd, _results = _json_ids(client)
    assert count == 10 and '-selected-' not in cd
    n, cd = _excel_rows(client)
    assert n == 10 and '-selected-' not in cd


def test_the_key_is_the_same_on_the_page_row_and_the_stored_row():
    from web.export_state import _compact_search_result_row, export_row_key
    for row in (_metadata_row(3), _text_row(3),
                {'uid': '', 'display': {'id': _sys_id(5)}, 'sys_id': _sys_id(5)}):
        stored, _changed = _compact_search_result_row(row)
        assert export_row_key(row) == export_row_key(stored) != ''
    assert export_row_key({'uid': '', 'display': {}}) == ''
