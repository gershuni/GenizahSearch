# -*- coding: utf-8 -*-
"""The plain record page for the sample manuscript, on the real data (local-data lane).

L-G Bib.VI.26 (sys_id 990053927650205171) is the sample: its catalogue records give no date of
copying, and nothing on the site said so. Its record page must hold, as visible text, the shelfmark, the library, the material, the
vocalization, the dimensions (which are in its full text, not its size field), the no-date
sentence, a bibliography row and its page list. Needs libraries.csv, the Tantivy index and its
browse map, and the FJMS, PGP and NLI cross-reference sidecars (tests/needs_local_data.py).
"""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from tests.test_record_page import NO_DATE, UNREAD, visible

SID = '990053927650205171'


def _sidecars_or_skip():
    from shared.document_service import get_pgp_service
    from shared.fgp_service import get_fgp_service
    from shared.fjms_service import get_fjms_service
    from shared.nli_crossref_service import get_nli_crossref_service
    missing = [name for name, service in (('FJMS', get_fjms_service(thread_safe=True)),
                                          ('PGP', get_pgp_service(thread_safe=True)),
                                          ('FGP', get_fgp_service(thread_safe=True)),
                                          ('NLI cross-reference', get_nli_crossref_service(thread_safe=True)))
               if not service.is_available()]
    if missing:
        pytest.skip('sidecars not found where the services look: ' + ', '.join(missing))


def test_the_sample_manuscripts_record_page(real_web_state):
    _sidecars_or_skip()
    from web.record_page import RecordPool, register_record_routes
    # The cold loads are not this test's subject: the browse map, and the resolver's indexes
    # (its first call builds them, longer than the lookup's deadline, which then answers 503
    # with Retry-After while the build finishes in its place in the pool).
    real_web_state.searcher._load_browse_map()
    # real_web_state reads the catalogue as the desktop does, leaving the CUDL alias index to
    # be built on first need, never on the main thread; the website builds it at load.
    from shared.shelfmark_bridge import ensure_alias_index
    ensure_alias_index()
    from web.services import resolve_shelfmark
    warm = resolve_shelfmark('L-G Bib.VI.26')
    assert (warm.kind, [m.sys_id for m in warm.manuscripts]) == ('exact', [SID])
    pool = RecordPool(places=12)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    try:
        with TestClient(app) as client:
            response = client.get(f'/manuscript/{SID}')
            lookup = client.get('/manuscript', params={'shelfmark': 'L-G Bib.VI.26'}, follow_redirects=False)
    finally:
        pool.shutdown()
    assert response.status_code == 200
    text = visible(response.text)
    for fact in ('L-G Bib.VI.26', 'Cambridge University Library', 'Vellum', 'Babylonian', '23.3',
                 NO_DATE, 'Kahle, Paul', 'Transcribed pages', 'IE168653005_P000001_FL168653008',
                 'Images recorded', '1r'):
        assert fact in text, fact
    assert UNREAD not in text
    assert lookup.status_code == 302 and lookup.headers['location'] == f'/manuscript/{SID}'


def test_the_sample_manuscripts_pages_have_their_texts(real_web_state):
    """Each transcribed page's own page (PR 3e) shows the text /api/browse gives for it, and its
    previous and next links are the page list's neighbours.

    The index's first page holds Psalm 45 ("בת מלך פנימה", 45:14) and its second holds Psalm 44
    ("שמנו חרפה לשכנינו", 44:14), as the automatic transcription reads them (2026-11-29); the
    catalogue's "Psalms 44:5 - 47:7" names the leaf's other side first.
    """
    _sidecars_or_skip()
    from tests.test_record_page_text import _neighbours, element_text
    from web.record_page import RecordPool, register_record_routes
    from web.search_api import _browse_rate_limiter, init_search_api
    real_web_state.searcher._load_browse_map()
    uids = [page['uid'] for page in real_web_state.searcher._load_browse_map()[SID]]
    assert uids == ['IE168653005_P000001_FL168653008', 'IE168653005_P000002_FL168653009']
    first, second = (f'/manuscript/{SID}/page/{uid}' for uid in uids)
    pool = RecordPool(places=12)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    init_search_api(app_override=app)
    _browse_rate_limiter.reset_for_tests()
    try:
        with TestClient(app) as client:
            pages = [client.get(first), client.get(second)]
            apis = [client.get('/api/browse', params={'sys_id': SID, 'uid': uid}).json() for uid in uids]
            record = client.get(f'/manuscript/{SID}')
    finally:
        pool.shutdown()
        _browse_rate_limiter.reset_for_tests()
    assert [page.status_code for page in pages] == [200, 200]
    for page, api in zip(pages, apis):
        assert api['text_source'] == 'snippet' and api['text']
        assert element_text(page.text)[0] == api['text']
        assert 'Transcription: automatic (MiDRASH)' in visible(page.text)
    assert 'בת מלך פנימה' in apis[0]['text']         # Psalm 45:14
    assert 'שמנו חרפה לשכנינו' in apis[1]['text']    # Psalm 44:14
    assert _neighbours(pages[0].text) == {'next': second}
    assert _neighbours(pages[1].text) == {'prev': first}
    assert 'L-G Bib.VI.26' in visible(pages[0].text) and 'Page 1, volume IE168653005' in visible(pages[0].text)
    for path in (first, second):
        assert f'href="{path}"' in record.text


# ---------------------------------------------------------------- every version, joins, Oxford parts
# The three manuscripts the owner named on 2026-11-29, each for what its page did not say.

NS_J22 = '990051749070205171'       # T-S NS J22: a PGP edition, an FGP edition and a Hebrew translation
AS_151_33 = '990052164620205171'    # T-S AS 151.33: PGP's document joins it with T-S NS J384
NS_J384 = '990051753060205171'
HEB_E_25_5 = '990053631110205171'   # MS heb. e.25/5: leaf 5 of a volume, in part 1 of the catalogue


def _pages_of(real_web_state, sys_id):
    return [page['uid'] for page in real_web_state.searcher._load_browse_map()[sys_id]]


def _get(real_web_state, *paths):
    from web.record_page import RecordPool, register_record_routes
    from web.search_api import _browse_rate_limiter
    real_web_state.searcher._load_browse_map()
    pool = RecordPool(places=12)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    _browse_rate_limiter.reset_for_tests()
    try:
        with TestClient(app) as client:
            return [client.get(path) for path in paths]
    finally:
        pool.shutdown()
        _browse_rate_limiter.reset_for_tests()


def test_a_page_shows_every_version_of_its_text(real_web_state):
    """T-S NS J22's first page showed only PGP's edition. It has four texts: PGP's edition,
    FGP's edition, FGP's Hebrew translation and the automatic transcription."""
    _sidecars_or_skip()
    from tests.test_record_page_text import element_text
    first = _pages_of(real_web_state, NS_J22)[0]
    [page] = _get(real_web_state, f'/manuscript/{NS_J22}/page/{first}')
    assert page.status_code == 200
    text = visible(page.text)
    for heading in ('Transcription: Princeton Geniza Project', 'Transcription: Friedberg Genizah Project',
                    'Translation into Hebrew', 'Transcription: automatic (MiDRASH)'):
        assert heading in text, heading
    assert 'This page has 4 texts, each with its credit:' in text
    assert 'India Book 4' in text and 'ספר הודו ד' in text
    _, tags = element_text(page.text)
    ids = [attrs['id'] for tag, attrs in tags if tag == 'div' and attrs.get('class') == 'text']
    assert len(ids) == 4 and ids[0].startswith('text-pgp-') and ids[-1] == 'text-automatic'
    assert 'ואין [ת]נאי עליהם' in page.text          # the translation's own words
    assert UNREAD not in text


def test_a_joins_text_names_the_other_fragment(real_web_state):
    """PGP's text on T-S AS 151.33 is of its document, which joins it with T-S NS J384: the page
    and the record say so, and link the other fragment's record."""
    _sidecars_or_skip()
    first = _pages_of(real_web_state, AS_151_33)[0]
    page, record, whole = _get(real_web_state, f'/manuscript/{AS_151_33}/page/{first}',
                               f'/manuscript/{AS_151_33}', f'/manuscript/{AS_151_33}/text')
    said = ('The Princeton Geniza Project gives this text for one document made of 2 fragments: '
            'T-S AS 151.33 (this manuscript) + T-S NS J384')
    for response in (page, whole):
        assert response.status_code == 200
        assert said in visible(response.text)
        assert f'<a href="/manuscript/{NS_J384}"><bdi>T-S NS J384</bdi></a>' in response.text
    assert ('The document is made of 2 fragments: T-S AS 151.33 (this manuscript) + T-S NS J384'
            in visible(record.text))


def test_the_whole_text_of_a_manuscript_is_on_one_page(real_web_state):
    """T-S NS J22: its three scholarly texts, each once, then both pages' automatic text."""
    _sidecars_or_skip()
    from tests.test_record_page_text import element_text
    uids = _pages_of(real_web_state, NS_J22)
    whole, record = _get(real_web_state, f'/manuscript/{NS_J22}/text', f'/manuscript/{NS_J22}')
    assert whole.status_code == 200
    text = visible(whole.text)
    assert 'Texts shown 1 to 5 of 5' in text
    _, tags = element_text(whole.text)
    ids = [attrs['id'] for tag, attrs in tags if tag == 'div' and attrs.get('class') == 'text']
    assert len(ids) == 5 and ids[3:] == ['text-' + uid for uid in uids]
    for uid in uids:
        assert f'href="/manuscript/{NS_J22}/page/{uid}"' in whole.text
    assert f'href="/manuscript/{NS_J22}/text"' in record.text
    assert UNREAD not in text


def test_an_oxford_leaf_names_its_part_and_its_catalogue_number(real_web_state):
    """MS heb. e.25/5 is leaf 5 of its volume; the catalogue describes leaves 1 to 40 as one
    part (Saadia Gaon's Siddur), number 2701.1 in Neubauer - Cowley. The record said none of it."""
    _sidecars_or_skip()
    if getattr(real_web_state.meta_mgr.codico_mgr, '_loaded', False) is not True:
        real_web_state.meta_mgr.codico_mgr.load(real_web_state.meta_mgr.csv_bank)
    [record] = _get(real_web_state, f'/manuscript/{HEB_E_25_5}')
    assert record.status_code == 200
    text = visible(record.text)
    for fact in ('Its part in the Bodleian catalogue',
                 'MS heb. e.25/5 is leaf 5 of the volume MS. Heb. e. 25 . It belongs to this part:',
                 'MS. Heb. e. 25, part 1', "Fragment of Seadiah Gaon's Siddur",
                 'Number in the Neubauer - Cowley catalogue 2701.1',
                 'https://hebrew.bodleian.ox.ac.uk/catalog/volume_114#MS_Heb_e_25-part1',
                 'MS heb. e.25/5 (this manuscript)', 'Catalogue references', 'Neubauer - Cowley 2701.1'):
        assert fact in text, fact
    assert 'leaves with a record here, in leaf order:' in text
    assert UNREAD not in text
