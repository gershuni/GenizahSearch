# -*- coding: utf-8 -*-
"""The Puzzle's page and the list its fragments' pages are turned by name the same images
(``web/puzzle_folios.py``)."""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.api as api
import web.pages.puzzle as puzzle_page
from web.puzzle_folios import folios_of_last_resort, library_folios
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
