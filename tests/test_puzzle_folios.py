# -*- coding: utf-8 -*-
"""The Puzzle's page and the list its fragments' pages are turned by name the same images
(``web/puzzle_folios.py``)."""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.api as api
import web.pages.puzzle as puzzle_page
from web.puzzle_folios import folios_of_last_resort, library_folios, place_of_page
from web.state import state

SYS = '990053835020205171'
CANVASES = [{'label': '1r', 'url': 'https://images.example/iiif/a'}, {'label': '', 'url': 'https://images.example/iiif/b'}]


class _Codico:
    _loaded = True

    def __init__(self, part='MS. Heb. d. 41/10'):
        self.part = part

    def get_part_for_folio(self, sys_id):
        return self.part

    def parse_part_identifier(self, shelfmark):
        return shelfmark, True

    def get_part_images(self, part_id):
        return [{'label': f'{n}{side}', 'full_url': f'https://b.example/full/{n}{side}.jpg', 'folio_num': n}
                for n in (9, 10) for side in 'ab']


class _Meta:
    def __init__(self, library, images=CANVASES, provider='', shelfmark='', codico=None):
        self.library, self.data = library, {'images_ext': images, 'external_provider': provider}
        self.shelfmark, self.codico_mgr = shelfmark, codico

    def enrich_metadata(self, sys_id):
        return self.data

    def get_library_for_id(self, sys_id):
        return self.library

    def get_meta_for_id(self, sys_id):
        return (self.shelfmark, '')


def _both(monkeypatch, meta):
    """What the page is given, and what the canvas asks the list of."""
    monkeypatch.setattr(state, 'meta_mgr', meta)
    app = FastAPI()
    api.init_api_routes(app_override=app)
    with TestClient(app) as client:
        turned_by = client.get(f'/api/puzzle_folios/{SYS}').json()
    return puzzle_page._resolve_folios(SYS), turned_by


@pytest.mark.parametrize('meta', [
    _Meta('Mosseri', provider='cambridge'),          # a private collection in Cambridge's library
    _Meta('Manchester', provider='manchester'),
    _Meta('JTS', provider='jts'),
    _Meta('Oxford'),                                 # its record names no provider
    _Meta('Oxford', images=[], shelfmark='MS. Heb. d. 41/10', codico=_Codico()),
    _Meta('Oxford', images=[], shelfmark='MS. Heb. d. 41/10', codico=_Codico(part=None)),
], ids=['mosseri', 'manchester', 'jts', 'oxford', 'oxford part', 'oxford part by shelfmark'])
def test_the_page_and_the_list_it_is_turned_by_name_the_same_images(monkeypatch, meta):
    added, turned_by = _both(monkeypatch, meta)
    assert added == turned_by
    assert [f['page_index'] for f in added] == [0, 1]
    assert all(f['external_provider'] and f['image_url'] and f['label'] and not f['fl_id'] for f in added)


# --- Cambridge's own order ------------------------------------------------------------------------

def _canvas(label):
    leaf = label[:-1] if label[0].isdigit() else None
    return {'label': label, 'url': f'https://images.lib.cam.ac.uk/iiif/{label}',
            'folio_num': leaf and int(leaf), 'folio_side': leaf and label[-1]}


class _Photographs:
    """The manuscript's photographs at NLI, which are the pages of its record."""

    def __init__(self, *labels):
        self.rows = [{'folio_label': label, 'fgp_image_number_id': label} for label in labels]

    def is_available(self):
        return True

    def get_folio_images(self, sys_id, **_):
        return self.rows


@pytest.fixture
def cambridge(monkeypatch, tmp_path):
    """Cambridge's list has a cover, and the versos last; the record's pages are in the order of the leaves."""
    import shared.nli_crossref_service as crossref
    import shared.puzzle_image_service as images
    photographs = _Photographs('1r', '1v', '2r', '2v')
    monkeypatch.setattr(crossref, 'get_nli_crossref_service', lambda **_: photographs)
    meta = _Meta('Mosseri', [_canvas(label) for label in ('cover', '1r', '2r', '1v', '2v')], 'cambridge')
    meta.nli_cache = {}
    monkeypatch.setattr(state, 'meta_mgr', meta)
    monkeypatch.setattr('shared.cudl_identity.fresh_external_entry', lambda mm, sys_id: meta.data)
    monkeypatch.setattr('shared.cudl_identity.entry_decision_stale', lambda mm, entry: False)
    monkeypatch.setattr(images, '_service_instance', images.PuzzleImageService(cache_dir=tmp_path))

    class Answer:
        status_code, headers = 200, {'Content-Type': 'image/jpeg'}

        def __init__(self, url):
            self.content = url.encode().ljust(200)
    monkeypatch.setattr(images, 'get_with_checked_redirects', lambda url, **_: Answer(url))
    app = FastAPI()
    api.init_api_routes(app_override=app)
    with TestClient(app) as client:
        yield client


def test_each_image_of_cambridges_is_the_one_its_label_names(cambridge):
    folios = cambridge.get(f'/api/puzzle_folios/{SYS}').json()
    assert [f['label'] for f in folios] == ['cover', '1r', '2r', '1v', '2v']
    for folio in folios:
        got = cambridge.get('/api/puzzle_ext_image', params={
            'sys_id': SYS, 'page': folio['page_index'], 'provider': 'cambridge', 'processed': 'false'})
        assert got.content.decode().split('/')[4] == folio['label']
        assert folio['image_url'].endswith('/' + folio['label'])
    # A page of the record is still found by its leaf and side.
    assert cambridge.get(f'/api/cambridge_image/{SYS}?page=1').content.decode().split('/')[4] == '1v'


def test_a_page_sent_from_browse_is_the_same_page_in_cambridges_list(cambridge):
    folios = puzzle_page._resolve_folios(SYS)
    assert [folios[place_of_page(state.meta_mgr, SYS, page, folios)]['label'] for page in range(4)] == ['1r', '1v', '2r', '2v']
    assert place_of_page(state.meta_mgr, SYS, -1, folios) == -1                    # no page was named
    nli = [{'fl_id': '1', 'label': '1r'}, {'fl_id': '2', 'label': '1v'}]
    assert place_of_page(state.meta_mgr, SYS, 1, nli) == 1
    assert puzzle_page._folios_and_place(SYS, 1, 1) == (folios, 3)


def test_an_oxford_part_is_shown_from_the_folio_its_shelfmark_names():
    meta = _Meta('Oxford', images=[], shelfmark='MS. Heb. d. 41/10', codico=_Codico())
    assert [f['label'] for f in library_folios(meta, SYS, meta.data)] == ['10a', '10b']
    meta.shelfmark = 'MS. Heb. d. 41'
    assert len(library_folios(meta, SYS, meta.data)) == 4


def test_the_university_librarys_own_are_nlis():
    meta = _Meta('CUL', provider='cambridge')
    assert library_folios(meta, SYS, meta.data) is None
    assert [f['external_provider'] for f in folios_of_last_resort(meta.data)] == ['cambridge'] * 2
    assert library_folios(_Meta('CUL', images=[]), SYS, None) is None and folios_of_last_resort(None) == []
