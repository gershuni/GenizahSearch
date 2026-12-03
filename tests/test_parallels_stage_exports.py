""""Also very short passages" in the Parallels page's downloads: the rows the
page publishes (web/export_state.py::set_parallels_stage_groups), the Excel
column and Word sections (web/export_service.py), and the JSON key
(web/api.py). The page side (`_publish`) is tested in
tests/test_parallels_stages_page.py.
"""
from __future__ import annotations

import io
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from web import export_state
from web.export_service import ExportService, _stage_rows

MS_A = '990000000010205171'
MS_B = '990000000020205171'
FOUND = 'Found only in very short passages'
FURTHER = 'Further very short passages, in manuscripts listed above'


def _row(ms, page=1, score=40):
    return {'raw_header': f'header_{ms}_IE1_P{page}', 'score': score,
            'source_ctx': 'source *ctx*', 'text': 'manuscript *text*'}


@pytest.fixture
def storage(monkeypatch):
    store: dict = {}
    monkeypatch.setattr('web.safe_storage.app', SimpleNamespace(storage=SimpleNamespace(user=store)))
    return store


def _publish_search(fingerprint='fp-1', results=None):
    export_state.set_parallels_export(
        results=[_row(MS_A)] if results is None else results, filtered=[],
        meta={'source_text': 'hello world', 'search_fingerprint': fingerprint})


def _groups(status='complete'):
    return {'status': status, 'main': [_row(MS_B, 3, 12)], 'filtered': [],
            'evidence': [_row(MS_A, 7, 9)], 'evidence_filtered': []}


# -- the payload -----------------------------------------------------------------

def test_the_groups_attach_to_the_search_they_came_from(storage):
    _publish_search('fp-1')
    assert export_state.set_parallels_stage_groups('fp-1', _groups()) is True
    stage = export_state.parallels_stage_groups(export_state.get_parallels_export())
    assert stage['status'] == 'complete'
    assert [r['raw_header'] for r in stage['main']] == [_row(MS_B, 3)['raw_header']]
    assert [r['raw_header'] for r in stage['evidence']] == [_row(MS_A, 7)['raw_header']]
    assert stage['main_total'] == 1 and stage['truncated'] is False


def test_a_late_redraw_of_another_search_is_refused(storage):
    _publish_search('fp-new')
    assert export_state.set_parallels_stage_groups('fp-old', _groups()) is False
    assert export_state.set_parallels_stage_groups('', _groups()) is False
    assert export_state.parallels_stage_groups(export_state.get_parallels_export()) is None


def test_no_payload_takes_no_groups(storage):
    assert export_state.set_parallels_stage_groups('fp-1', _groups()) is False
    assert export_state.get_parallels_export() is None


def test_a_new_search_drops_the_groups(storage):
    _publish_search('fp-1')
    export_state.set_parallels_stage_groups('fp-1', _groups())
    _publish_search('fp-1')
    assert export_state.parallels_stage_groups(export_state.get_parallels_export()) is None


def test_groups_without_rows_are_none(storage):
    _publish_search('fp-1')
    export_state.set_parallels_stage_groups('fp-1', {'status': 'complete'})
    assert export_state.parallels_stage_groups(export_state.get_parallels_export()) is None


# -- Excel and Word --------------------------------------------------------------

def test_stage_rows_label_each_list_and_say_when_incomplete():
    assert [(label, flt) for label, _rows, flt in _stage_rows(_groups())] == [
        (FOUND, False), (FURTHER, False)]
    both = dict(_groups(status='partial'), filtered=[_row(MS_B, 4)])
    assert [label for label, _rows, _f in _stage_rows(both)] == [
        FOUND + ' (incomplete)', FOUND + ' (incomplete): filtered', FURTHER + ' (incomplete)']
    assert _stage_rows(None) == [] and _stage_rows({'status': 'complete'}) == []


@pytest.fixture
def service():
    mgr = MagicMock()
    mgr.get_meta_for_id.return_value = ('T-S 12.345', 'Test Title')
    mgr.get_library_for_id.return_value = 'CUL'
    mgr.parse_full_id_components.return_value = {}
    return ExportService(meta_mgr=mgr)


def _sheet_rows(content):
    openpyxl = pytest.importorskip('openpyxl')
    ws = openpyxl.load_workbook(io.BytesIO(content)).worksheets[0]
    return [[c.value for c in row] for row in ws.iter_rows()]


def test_the_excel_has_a_column_naming_each_rows_group(service):
    content, _ = service.export_parallels_excel([_row(MS_A)], [], stage_groups=_groups())
    rows = _sheet_rows(content)
    header = next(r for r in rows if 'Very short passages' in r)
    col = header.index('Very short passages')
    body = [r for r in rows[rows.index(header) + 1:] if isinstance(r[0], int)]
    assert [r[col] for r in body] == [None, FOUND, FURTHER]  # an empty cell reads None
    assert [r[0] for r in body] == [1, 2, 3], 'numbered on from the first list'


def test_the_excel_without_groups_is_unchanged(service):
    rows = _sheet_rows(service.export_parallels_excel([_row(MS_A)], [])[0])
    assert not any('Very short passages' in [str(v) for v in r] for r in rows)


def test_only_very_short_rows_still_export(service):
    content, _ = service.export_parallels_excel([], [], stage_groups=_groups())
    assert FOUND in [v for r in _sheet_rows(content) for v in r]
    with pytest.raises(ValueError):
        service.export_parallels_excel([], [], stage_groups={'status': 'complete'})


def test_the_word_file_has_a_section_for_each_group(service):
    docx = pytest.importorskip('docx')
    content, _ = service.export_parallels_word([_row(MS_A)], [], stage_groups=_groups('partial'))
    headings = [p.text for p in docx.Document(io.BytesIO(content)).paragraphs
                if p.style.name.startswith('Heading')]
    assert FOUND + ' (incomplete)' in headings and FURTHER + ' (incomplete)' in headings


# -- the download routes ---------------------------------------------------------

@pytest.fixture(scope='module')
def client():
    from web.api import init_api_routes
    bare = FastAPI()
    init_api_routes(app_override=bare)
    return TestClient(bare)


@pytest.fixture
def meta_mgr():
    from web.api import state
    mgr = MagicMock()
    mgr.get_meta_for_id.return_value = ('T-S 12.345', 'Test Title')
    mgr.get_library_for_id.return_value = 'CUL'
    mgr.parse_full_id_components.return_value = {}
    saved, state.meta_mgr = state.meta_mgr, mgr
    yield mgr
    state.meta_mgr = saved


def test_the_json_download_has_its_own_key(client, storage, meta_mgr):
    _publish_search('fp-1')
    assert 'very_short_passages' not in client.get('/api/export/parallels/json').json()
    export_state.set_parallels_stage_groups('fp-1', _groups('partial'))
    body = client.get('/api/export/parallels/json').json()
    vs = body['very_short_passages']
    assert vs['status'] == 'partial'
    assert len(vs['found_only']) == 1 and len(vs['further']) == 1
    assert vs['found_only_filtered'] == [] and vs['further_filtered'] == []
    assert len(body['results']) == 1, 'the first list keeps its shape'


@pytest.mark.parametrize('fmt', ['excel', 'word', 'json'])
def test_every_download_answers_with_only_very_short_rows(client, storage, meta_mgr, fmt):
    _publish_search('fp-1', results=[])
    assert client.get(f'/api/export/parallels/{fmt}').status_code == 400
    export_state.set_parallels_stage_groups('fp-1', _groups())
    assert client.get(f'/api/export/parallels/{fmt}').status_code == 200
