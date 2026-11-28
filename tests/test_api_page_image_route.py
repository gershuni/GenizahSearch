# -*- coding: utf-8 -*-
"""The image address the public API gives a page: /api/browse's ``image.url``, /api/search's
``image_url`` (``shared.search_serializer.page_image_route``).

What the live site answered on 2026-11-28 (seeded sample, read-only GETs a few seconds apart):

* ``/api/nli_image_by_sysid`` at the page's place: CUL, JTS, RNL, BL, AIU, NLI and Katz 3 of 3
  each, pages in a later volume 6 of 6 with ``suffix``; Mosseri 0 of 4, Oxford 0 of 3, HUC 1 of
  4, Lehmann 0 of 4. A second sample (seed 20261129, 3 pages each): HAS, Strasbourg, Lutzki,
  RSL, Vienna, Columbia and InstFrance 3 of 3, Geneva 0 of 3.
* ``/api/manchester_image``: Manchester 3 of 3 (one-volume manuscripts).
* ``/api/oxford_image``: 0 of 3 -- HTTP 200 with an HTML page (the Bodleian's bot check).
* ``/api/jts_image``: 2 of 3 (a JTS manuscript without JTS's own images: 404); the NLI route
  answered all three. ``/api/cambridge_image`` answered 3 of 3, with no volume.

So the API asks for a page by the plain record pages' rules (PR #166's ``page_image_href``):
NLI's route, in the page's own volume; Manchester's for a one-volume Manchester manuscript;
nothing where no route was seen to answer (Oxford, Mosseri, Lehmann, Geneva), or where the
page's volume is not known. Unlike those pages it keeps NLI's route for a library not measured,
the best-effort address the API promised (R-PR-01). ``image.url`` used to take volume 1's image
for a page in a later volume (5 of the 6 such live pages that answered without ``suffix`` gave a
different image), and sent Oxford
and Mosseri to routes that do not answer.
"""
from __future__ import annotations

import pytest

from shared.search_serializer import page_image_route

SYS = '990001433560205171'


@pytest.mark.parametrize('library', ['CUL', 'JTS', 'RNL', 'BL', 'AIU', 'NLI', 'Katz',
                                     'HAS', 'Strasbourg', 'Lutzki', 'RSL', 'Vienna', 'Columbia',
                                     'HUC', 'Gaster'])
def test_nli_route_at_the_pages_place(library):
    # Measured libraries that answered, and (HUC 1 of 4; Gaster not measured) the best-effort
    # address the API promised before (R-PR-01) -- Codex on #169: HAS answered.
    assert page_image_route(SYS, 7, library) == (f'/api/nli_image_by_sysid/{SYS}?page=6', 'nli')


def test_a_later_volume_is_asked_for_in_its_own_manifest():
    assert page_image_route(SYS, 7, 'RNL', volume_suffix=2, canvas_offset=4) == (
        f'/api/nli_image_by_sysid/{SYS}?page=6&suffix=2', 'nli')     # NLI's list is per volume


def test_manchester_takes_its_own_route_offset_by_the_earlier_volumes():
    # Manchester's canvases run through all the volumes, so a later volume's page is offset by
    # the earlier volumes' pages, as Browse offsets it (image_resolution.py); volume 1 is not
    # (Codex on #169: its pages lost their image when a manuscript had several volumes).
    assert page_image_route(SYS, 1, 'Manchester') == (f'/api/manchester_image/{SYS}?page=0', 'manchester')
    assert page_image_route(SYS, 3, 'Manchester', volume_suffix=1, canvas_offset=0) == (
        f'/api/manchester_image/{SYS}?page=2', 'manchester')
    assert page_image_route(SYS, 1, 'Manchester', volume_suffix=2, canvas_offset=4) == (
        f'/api/manchester_image/{SYS}?page=4', 'manchester')
    # An earlier volume's page count not known: no address rather than another page's.
    assert page_image_route(SYS, 1, 'Manchester', volume_suffix=2, canvas_offset=None) == (None, None)


@pytest.mark.parametrize('library', ['Oxford', 'Mosseri', 'Lehmann', 'Geneva', '', None])
def test_no_address_where_no_route_answered(library):
    assert page_image_route(SYS, 3, library) == (None, None)


def test_no_address_for_a_volume_the_map_does_not_know():
    assert page_image_route(SYS, 3, 'CUL', volume_known=False) == (None, None)


@pytest.mark.parametrize('p_num', [None, 0, -1, 'x', ''])
def test_no_address_without_a_page(p_num):
    assert page_image_route(SYS, p_num, 'CUL') == (None, None)
    assert page_image_route('', 3, 'CUL') == (None, None)


# ---------------------------------------------------------------- /api/browse

def _page(**kw):
    from web.services import BrowsePage
    base = dict(uid='IE57573653_P000007_FL57573667', p_num=7, text='', full_header='', total_pages=9,
                current_idx=7, sys_id=SYS, library_code='RNL')
    base.update(kw)
    return BrowsePage(**base)


def test_browse_image_url_in_a_later_volume_carries_its_suffix():
    from shared.search_serializer import _build_browse_image
    volumes = [{'ie_id': 'IE1', 'suffix': 1, 'page_count': 3}, {'ie_id': 'IE57573653', 'suffix': 2, 'page_count': 9}]
    image = _build_browse_image(_page(volume_ie='IE57573653', volume_suffix=2, volume_count=2, volumes=volumes))
    assert image['url'] == f'/api/nli_image_by_sysid/{SYS}?page=6&suffix=2'
    assert image['provider'] == 'nli'
    assert image['sources'][0]['url'] == image['url']


def test_browse_manchester_page_in_a_later_volume_is_offset():
    from shared.search_serializer import _build_browse_image
    volumes = [{'ie_id': 'IE1', 'suffix': 1, 'transcription_pages': 4},
               {'ie_id': 'IE57573653', 'suffix': 2, 'transcription_pages': 9}]
    later = _build_browse_image(_page(library_code='Manchester', volume_ie='IE57573653', volume_suffix=2,
                                      volume_count=2, volumes=volumes))
    assert later['url'] == f'/api/manchester_image/{SYS}?page=10'      # 4 earlier pages + index 6
    first = _build_browse_image(_page(library_code='Manchester', volume_ie='IE1', volume_suffix=1,
                                      volume_count=2, volumes=volumes))
    assert first['url'] == f'/api/manchester_image/{SYS}?page=6'


def test_browse_image_url_is_null_for_a_volume_the_map_does_not_list():
    from shared.search_serializer import _build_browse_image
    volumes = [{'ie_id': 'IE1', 'suffix': 1, 'page_count': 3}, {'ie_id': 'IE2', 'suffix': 2, 'page_count': 9}]
    image = _build_browse_image(_page(volume_ie='IE57573653', volume_count=2, volumes=volumes))
    assert image['url'] is None and image['provider'] is None


def test_browse_oxford_page_has_no_image_url_but_keeps_its_viewer():
    from shared.search_serializer import _build_browse_image
    viewer = {'url': 'https://hebrew.bodleian.ox.ac.uk/catalog/volume_215', 'library_abbrev': 'Bodleian'}
    image = _build_browse_image(_page(library_code='Oxford', library_viewer_url=viewer))
    assert image['url'] is None
    assert [s['role'] for s in image['sources']] == ['external_viewer']


# ---------------------------------------------------------------- /api/search

def test_search_image_url_follows_the_same_rule(monkeypatch):
    import shared.search_serializer as ser
    monkeypatch.setattr(ser, '_volume_of', lambda sys_id, ie_id: (2, 4, True))
    assert ser._build_image_url(SYS, '7', 'RNL', 'IE57573653') == f'/api/nli_image_by_sysid/{SYS}?page=6&suffix=2'
    assert ser._build_image_url(SYS, '7', 'Manchester', 'IE57573653') == f'/api/manchester_image/{SYS}?page=10'
    monkeypatch.setattr(ser, '_volume_of', lambda sys_id, ie_id: (1, 0, True))
    assert ser._build_image_url(SYS, '1', 'Manchester', 'IE1') == f'/api/manchester_image/{SYS}?page=0'
    assert ser._build_image_url(SYS, '1', 'Mosseri', 'IE1') is None


def test_volume_of_reads_the_volume_map(monkeypatch):
    import shared.search_serializer as ser
    import shared.browse_map_utils as bmu
    vmap = {SYS: {'volumes': [{'ie_id': 'IE1', 'suffix': 1, 'transcription_pages': 4},
                              {'ie_id': 'IE57573653', 'suffix': 2, 'transcription_pages': 9}]},
            '990000000000015171': {'volumes': [{'ie_id': 'IE1', 'suffix': 1},
                                               {'ie_id': 'IE2', 'suffix': 2}]}}
    monkeypatch.setattr(bmu, '_load_ie_volume_map', lambda: vmap)
    assert ser._volume_of(SYS, 'IE57573653') == (2, 4, True)
    assert ser._volume_of(SYS, 'IE1') == (1, 0, True)
    assert ser._volume_of(SYS, 'IE999') == (1, 0, False)                 # not among its volumes
    assert ser._volume_of('990000000000005171', 'IE5') == (1, 0, True)    # one volume
    assert ser._volume_of('990000000000015171', 'IE2') == (2, None, True)  # page counts not known
