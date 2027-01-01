# -*- coding: utf-8 -*-
"""A transcribed page of a Katz Center manuscript shows its Penn scan, paired by the page's place.

A Penn scan is matched to an NLI image (``shared/nli_crossref_service.py::katz_canvases``: every
canvas of NLI's current list, in its order, one volume). A transcribed page used to find its scan
by its locator's NLI id. NLI renumbered its image ids and the index's locators carry the old
ones, so no transcribed page found its scan any more; Browse showed NLI's image instead. Now a
page whose id is not in NLI's current list takes the scan at its place, P-1: the scan matched to
the very NLI image Browse shows for the page (``/api/nli_image_by_sysid`` at the same place).

Measured 2026-11-28 on 30 seeded single-volume Katz manuscripts (70 transcribed pages): the old
ids and the current ids at the pages' places rise together in all 30; in 10 pages checked by eye
NLI's image at the place and the Penn scan paired by place show the same side.
"""
from __future__ import annotations

import inspect

from web.components.image_resolution import resolve_image_url

SYS = '990001932460205171'
SCANS = [{'fl_id': f'16836600{d}', 'label': side, 'url': f'https://iiif-images.library.upenn.edu/iiif/3/{side}'}
         for d, side in zip('89', ('1r', '1v'))] + \
        [{'fl_id': fl, 'label': side, 'url': f'https://iiif-images.library.upenn.edu/iiif/3/{side}'}
         for fl, side in (('168366017', '2r'), ('168366021', '2v'))]
STALE = '168366002'   # the index's id for page 2: not in NLI's current list


def _resolve(**kw):
    args = dict(sys_id=SYS, cambridge_images=SCANS, external_provider='katz', nli_circuit_open=False)
    args.update(kw)
    return resolve_image_url(**args)


def test_a_transcribed_page_with_a_stale_id_shows_the_scan_at_its_place():
    got = _resolve(p_num=2, fl_id=STALE)
    assert got['active_source'] == 'katz' and got['has_katz_image']
    assert got['img_url'] == f'/api/katz_image/{SYS}?page=1&fl=168366009&a=1'
    assert got['katz_fl_id'] == '168366009'    # NLI's current id for that image, not the stale one


def test_switching_to_nli_asks_by_the_scan_s_place_not_its_cached_id():
    # The scans' ids come from a cached manifest (up to 30 days, shared/nli_metadata_store.py):
    # one built before the renumbering hands out ids NLI no longer knows. The
    # scan's index is NLI's position of the same image, whichever ids the cache holds.
    got = _resolve(p_num=2, fl_id=STALE, active_source='nli', source_user_override=True)
    assert got['active_source'] == 'nli'
    assert got['img_url'] == f'/api/nli_image_by_sysid/{SYS}?page=1&_cb=2&a=1'
    assert got['katz_idx'] == 1


def test_an_id_in_the_current_list_still_wins_over_the_place():
    # A sparse transcription whose page 2 is the fourth image, when its id is current.
    got = _resolve(p_num=2, fl_id='168366021')
    assert got['img_url'] == f'/api/katz_image/{SYS}?page=3&fl=168366021&a=1' and got['katz_idx'] == 3
    nli = _resolve(p_num=2, fl_id='168366021', active_source='nli', source_user_override=True)
    assert nli['img_url'] == f'/api/nli_image_by_sysid/{SYS}?page=3&_cb=2&a=1'   # the same side


def test_no_scan_past_the_list_or_in_a_later_volume():
    assert not _resolve(p_num=5, fl_id=STALE)['has_katz_image']
    assert not _resolve(p_num=2, fl_id=STALE, volume_suffix=2)['has_katz_image']


def test_the_viewers_fall_back_to_nli_by_the_scan_s_place():
    # A Katz image that fails falls back to NLI's (manuscript_viewer.js handleImageError). With
    # data-nli-fl it asked /api/nli_image/<that id>, which a stale cache makes dead; without it
    # the fallback asks by place, at the index the viewers pass: the scan's (katz_idx).
    import web.pages.browse as browse
    import web.pages.search_results as sr
    quick = inspect.getsource(sr)
    assert 'nli_fl=' not in quick.split('def quick_view_img_html', 1)[1].split('\ndef ', 1)[1]
    # the source switch's and the image card's, which the normal layout and full screen both draw
    assert quick.count("katz_place(") >= 2
    card = quick.split('def _draw_image_card(', 1)[1].split('\n            def ', 1)[0]
    assert 'katz_place(' in card
    assert quick.count('_draw_image_card(') >= 3   # its def, full screen's and the normal layout's
    page = inspect.getsource(browse.create_browse_page)
    assert 'data-nli-fl' not in page
    assert "handleImageError(this, '{safe_sys_id}', {_fallback_page_idx}," in page
    # the fullscreen editor's image too
    assert "handleImageError(this, \\'{safe_sys_id}\\', {_fallback_page_idx}," in page
    assert "{page_idx}, {is_oxford_js}" not in page


def test_katz_place_is_the_scan_s_index_else_the_page_s():
    from web.components.image_resolution import katz_place
    assert katz_place({'katz_idx': 3}, 1) == 3
    assert katz_place({'katz_idx': 0}, 1) == 0
    assert katz_place({'katz_idx': None}, 1) == 1
    assert katz_place({}, 4) == 4
