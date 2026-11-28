# -*- coding: utf-8 -*-
"""No image address is built from a search-index locator's FL id.

NLI renumbered its image ids. The index's page locators (``IE…_P…_FL…``: a page's uid, its
full_header, the browse map) carry the ids from when the index was built, and on 2026-11-28
none of 33 seeded locators (3 per library, 11 libraries and 3 others) was in NLI's current
manifest for its volume; NLI answered each one's info.json HTTP 500 ``identifier``, while
the id at the locator's position in that manifest answered 200 (5 of 5 checked).

Browse asks for a page's NLI image by its place (``/api/nli_image_by_sysid``, the locator's P
number in its volume's current manifest) and uses the locator's FL only to pair a Katz Center
scan. Every other address built from it is dead, so none is built.
"""
from __future__ import annotations

import pytest

SYS = '990052311600205171'
STALE = '167754066'
HEADER = f'{SYS}_IE167754064_P000001_FL{STALE}'


class _Meta:
    def get_meta_for_id(self, sys_id):
        return 'T-S 13J17.18', ''

    def get_library_for_id(self, sys_id):
        return 'CUL'

    def parse_full_id_components(self, header):
        return {'fl_id': header.rsplit('_FL', 1)[1]}


class _Searcher:
    def _row(self, sys_id):
        return {'uid': HEADER.split('_', 1)[1], 'p_num': 1, 'full_header': HEADER, 'text': 'x',
                'total_pages': 2, 'current_idx': 1, 'internal_index': 0, 'sys_id': sys_id,
                'volume_ie': 'IE167754064'}

    def get_browse_page(self, sys_id, **_kw):
        return self._row(sys_id)

    def get_browse_page_by_fl(self, fl_id, sys_id=None):
        return self._row(sys_id or SYS)


@pytest.fixture()
def service(monkeypatch):
    from web.state import state
    from web.services import GenizahService
    monkeypatch.setattr(state, 'searcher', _Searcher())
    monkeypatch.setattr(state, 'meta_mgr', _Meta())
    return GenizahService()


@pytest.mark.parametrize('how', ['by_page', 'by_fl'])
def test_a_browse_page_carries_no_nli_address_from_its_locator(service, how):
    page = (service.get_browse_page(SYS, p_num=1) if how == 'by_page'
            else service.get_browse_page_by_fl(STALE, sys_id=SYS))
    assert page is not None and page.fl_id == STALE        # the locator's id is still carried
    assert page.thumb_url is None and page.image_url is None


def test_the_address_builders_are_gone():
    # get_thumbnail_url(fl) / get_full_image_url(fl) built iiif.nli.org.il/IIIFv21/FL<fl>/...;
    # every caller passed a locator's (or a catalogue folio's) id.
    import web.services as services
    assert not hasattr(services, 'get_thumbnail_url')
    assert not hasattr(services, 'get_full_image_url')


# ---------------------------------------------------------------- Add to Puzzle

def test_the_puzzle_is_given_the_pages_place_not_its_locator_id():
    from web.puzzle_add_link import puzzle_add_param
    assert puzzle_add_param(SYS, 1) == f'{SYS},page:0'
    assert puzzle_add_param(SYS, 7) == f'{SYS},page:6'
    assert puzzle_add_param(SYS, None) == SYS          # the page not known: its first image
    assert puzzle_add_param(SYS, 0) == SYS
    # A later volume is named with its manifest's suffix: index 6 of volume 1 is another page.
    assert puzzle_add_param(SYS, 7, 2) == f'{SYS},page:6:2'
    assert puzzle_add_param(SYS, 7, 1) == f'{SYS},page:6'


@pytest.mark.parametrize('value,parsed', [
    (f'{SYS},page:6:2', (SYS, '', 6, 2)),
    (f'{SYS},page:6', (SYS, '', 6, 1)),
    (f'{SYS},page:x', (SYS, '', 0, 1)),            # as before: a bad index is the first image
    (f'{SYS},page:3:0', (SYS, '', 3, 1)),
    (f'{SYS},167754069', (SYS, '167754069', -1, 1)),   # an id, from an older link
    (SYS, (SYS, '', -1, 1)),
])
def test_the_puzzle_reads_its_add_parameter(value, parsed):
    from web.puzzle_add_link import parse_puzzle_add
    assert parse_puzzle_add(value) == parsed


def test_the_puzzle_resolves_a_later_volume_in_its_own_manifest(monkeypatch):
    import shared.puzzle_image_service as pis
    import web.pages.puzzle as puzzle_page
    from web.state import state
    asked = []

    def get(url, *a, **kw):
        asked.append(url)

        class _R:
            status_code = 200

            def json(self):
                return {'sequences': [{'canvases': [{'images': [{'resource': {'service': {
                    '@id': 'https://iiif.nli.org.il/IIIFv21/FL900'}}}]}]}]}
        return _R()
    monkeypatch.setattr(pis, 'get_with_checked_redirects', get)
    monkeypatch.setattr(state, 'meta_mgr', None)
    monkeypatch.setattr(puzzle_page, '_nli_circuit_is_open', lambda: False)
    assert [f['fl_id'] for f in puzzle_page._resolve_folios(SYS, 2)] == ['900']
    assert asked == [f'https://iiif.nli.org.il/IIIFv21/DOCID/PNX_MANUSCRIPTS{SYS}-2/manifest']
    asked.clear()
    puzzle_page._resolve_folios(SYS)
    assert asked == [f'https://iiif.nli.org.il/IIIFv21/DOCID/PNX_MANUSCRIPTS{SYS}-1/manifest']


def test_a_later_volume_of_manchester_keeps_its_library_images_from_that_volume_on(monkeypatch):
    # Manchester's NLI entries are catalogue stubs; its canvases run through all the volumes, so
    # a later volume's page is offset by the earlier volumes' pages, as Browse offsets it
    # (image_resolution.py) -- Codex on #169.
    import genizah_core
    import web.pages.puzzle as puzzle_page
    from web.state import state
    canvases = [{'label': f'c{i}', 'url': f'https://luna.example/iiif/{i}'} for i in range(7)]

    class _Meta:
        def enrich_metadata(self, sys_id):
            return {'images_ext': canvases, 'external_provider': 'manchester'}

        def get_library_for_id(self, sys_id):
            return 'Manchester'
    monkeypatch.setattr(state, 'meta_mgr', _Meta())
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda sys_id: [
        {'ie_id': 'IE1', 'suffix': 1, 'transcription_pages': 4},
        {'ie_id': 'IE2', 'suffix': 2, 'transcription_pages': 3}])
    folios = puzzle_page._resolve_folios(SYS, 2)
    assert [f['page_index'] for f in folios] == [4, 5, 6]
    assert folios[0]['image_url'] == 'https://luna.example/iiif/4'
    assert all(f['external_provider'] == 'manchester' for f in folios)
    assert len(puzzle_page._resolve_folios(SYS)) == 7       # volume 1: the whole list, as before
    # An earlier volume without its page count (ie_volume_map.json has such entries, e.g.
    # 990001835240205171): the offset is not known, so no image rather than volume 1's at that
    # index (Codex on #169).
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda sys_id: [
        {'ie_id': 'IE1', 'suffix': 1, 'page_count': 4},
        {'ie_id': 'IE2', 'suffix': 2, 'transcription_pages': 3}])
    assert puzzle_page._resolve_folios(SYS, 2) == []


def test_the_puzzle_page_hands_the_volume_to_the_resolver():
    import inspect
    import web.pages.puzzle as puzzle_page
    source = inspect.getsource(puzzle_page.create_puzzle_page)
    assert 'parse_puzzle_add(initial_add)' in source
    assert 'run.io_bound(_resolve_folios, add_sys_id, add_suffix)' in source


def test_search_s_add_to_puzzle_names_the_page_by_its_place():
    # The Quick View handler used to send '<sys_id>,<locator FL>' (search_results.py).
    import inspect
    import web.pages.search_results as sr
    source = inspect.getsource(sr)
    assert "param = f'{sid},{fid}'" not in source
    assert 'puzzle_add_param(sid, p_num, suffix)' in source


# ---------------------------------------------------------------- Oxford's NLI fallback

def test_quick_view_s_oxford_image_falls_back_to_nli_by_place():
    # An Oxford image that fails falls back to NLI's (manuscript_viewer.js handleImageError). With
    # data-nli-fl it asked /api/nli_image/<that id>; the locator's id is dead, so it is not given,
    # and the fallback asks by place (the manifest's list, then /api/nli_image_by_sysid).
    from web.pages.search_results import quick_view_img_html
    from web.services import BrowsePage
    page = BrowsePage(uid=HEADER.split('_', 1)[1], p_num=1, text='', full_header=HEADER, total_pages=2,
                      current_idx=1, sys_id=SYS, fl_id=STALE, library_code='Oxford', is_oxford=True,
                      bodleian_links={'current': 'https://hebrew.bodleian.ox.ac.uk/fragments/full/x.jpg'})
    html = quick_view_img_html('https://hebrew.bodleian.ox.ac.uk/fragments/full/x.jpg', SYS, 0,
                               is_oxford=True, page=page)
    assert 'data-oxford-direct=' in html
    assert 'data-nli-fl' not in html and STALE not in html
