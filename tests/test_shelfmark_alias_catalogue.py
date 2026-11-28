# -*- coding: utf-8 -*-
"""A loose shelfmark resolves, on the real catalogue (AI traffic PR 3b).

The sample is `L-G Bib.VII.37` (sys_id 990053928670205171), which an agent asked for as
`L-G Bible 7.37`, `L-G Bib. 7.37`, `Lewis-Gibson Bible 7.37` and `MS-LG-BIBLE-00007-00037`,
and found nothing. Here 41 spellings of it, in the classes the plan measured, are looked up
with the alias step and without it, through ``web/services.py::resolve_shelfmark`` (the plain
record page) and ``GenizahService.search_by_shelfmark`` (Browse, Joins Lab): an input that
resolves today keeps its answer, and only the alias classes change.

libraries.csv is tracked, so this runs in CI; it skips only on a sparse checkout (fewer than
``MIN_ROWS`` rows). The API's and MCP's Shelfmark search over the real index are in
tests/test_shelfmark_alias_surfaces_real.py (local-data lane).
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from tests.shelfmark_corpus import MIN_ROWS, load_real_manager
from tests.test_shelfmark_alias import LOGGED_ALIAS_SPELLINGS
from web.state import state

SID = '990053928670205171'
SPELLING = 'L-G Bib. VII 37'
V_37 = '990053927170205171'          # `L-G Bib. V 37`: a real manuscript, not the sample
T_S_AR_7_37 = '990051257460205171'   # `T-S Ar.7.37`: its own manuscript

# Spelling -> what it gives with the alias on: 'today' (it resolves to the sample today and
# must keep that answer), 'alias' (it resolves to the sample by the alias), or 'unchanged'
# (it does not name the sample, today or now).
SPELLINGS = {
    # stored forms
    'L-G Bib.VII.37': 'today', 'Ms. Bib. VII 37': 'today',
    # dots, spaces, commas, case, `LG`
    'l-g bib vii 37': 'today', 'L-G Bib. VII/37': 'today', 'L-G Bib VII 37': 'today',
    'L-G Bib. VII 37': 'today', 'L-G Bib.VII 37': 'today', 'L-G, Bib. VII, 37': 'today',
    'LG Bib.VII.37': 'today', 'L-G BIB. VII. 37': 'today', 'l-g bib.vii.37': 'today',
    # a library's short name in front
    'CUL L-G Bib. VII 37': 'today', 'Cambridge L-G Bib.VII.37': 'today',
    'Cambridge University Library L-G Bib. VII 37': 'today',
    # the series word written out
    'L-G Bible VII 37': 'alias', 'L-G Bible VII.37': 'alias', 'L-G Bible. VII 37': 'alias',
    # an Arabic numeral for the volume
    'L-G Bib. 7.37': 'alias', 'L-G Bib 7 37': 'alias', 'L-G Bib. 7/37': 'alias', 'L-G Bib. 7 37': 'alias',
    'L-G Bib.7.37': 'alias', 'L-G Bib/7/37': 'alias',
    # the collection written out
    'Lewis-Gibson Bib. VII 37': 'alias', 'Lewis Gibson Bib. VII 37': 'alias', 'Lewis-Gibson Bib.VII.37': 'alias',
    # two or three of those together
    'L-G Bible 7.37': 'alias', 'Lewis-Gibson Bible 7.37': 'alias', 'Lewis Gibson Bible 7.37': 'alias',
    'lewis-gibson bible 7.37': 'alias', 'LG Bible 7.37': 'alias', 'Lewis-Gibson Bible VII 37': 'alias',
    # Cambridge's classmark id
    'MS-LG-BIBLE-00007-00037': 'alias', 'ms-lg-bible-00007-00037': 'alias',
    # a library's name in front of a loose spelling
    'CUL L-G Bible 7.37': 'alias',
    # from the log, and not the sample: text-search spellings, guesses, a wrong volume
    'West. Coll. Bib.VII.37': 'unchanged', 'Wm. Bibl. VII 37': 'unchanged', 'L-G Bib.737': 'unchanged',
    'L-G Bib. 7.3.7': 'unchanged', '737': 'unchanged', 'L-G Bib. V 37': 'unchanged',
}


@pytest.fixture(scope='module')
def real(tmp_path_factory):
    saved = (state.meta_mgr, state.searcher)
    mm = load_real_manager(tmp_path_factory.mktemp('catalogue'))
    if len(mm.csv_bank) < MIN_ROWS:
        pytest.skip(f'libraries.csv has {len(mm.csv_bank)} rows: not the full catalogue (sparse checkout)')
    state.meta_mgr, state.searcher = mm, SimpleNamespace()   # search_by_shelfmark wants a searcher
    try:
        yield mm
    finally:
        state.meta_mgr, state.searcher = saved


def _shape(match):
    return (match.kind, [m.sys_id for m in match.manuscripts], match.total)


def _both(text):
    """(resolve_shelfmark, search_by_shelfmark) for *text*, with the alias step on."""
    from web.services import GenizahService, resolve_shelfmark
    return resolve_shelfmark(text), GenizahService().search_by_shelfmark(text, limit=20)


def _without_alias(text, monkeypatch):
    import web.services as services
    with monkeypatch.context() as patch:
        patch.setattr(services, '_alias_lookups', lambda text: ())
        return _both(text)


def test_the_list_holds_41_spellings():
    assert len(SPELLINGS) == 41


@pytest.mark.parametrize('text', list(SPELLINGS))
def test_each_spelling_with_the_alias_on(real, monkeypatch, text):
    today_match, today_browse = _without_alias(text, monkeypatch)
    match, browse = _both(text)
    expected = SPELLINGS[text]
    if expected == 'today':
        assert _shape(today_match) == ('exact', [SID], 1), _shape(today_match)
        assert (_shape(match), browse) == (_shape(today_match), today_browse)
    elif expected == 'alias':
        assert today_match.kind in ('suggestions', 'none') and SID not in [m.sys_id for m in today_match.manuscripts]
        assert (_shape(match), match.spelling) == (('alias', [SID], 1), SPELLING)
        assert ([m.sys_id for m in browse[0]], browse[1]) == ([SID], True)
    else:
        assert (_shape(match), match.spelling, browse) == (_shape(today_match), '', today_browse)
        assert SID not in [m.sys_id for m in match.manuscripts]


def test_the_three_controls_answer_as_today(real, monkeypatch):
    """A wrong volume that names a real manuscript keeps it; a partial shelfmark stays
    unresolved; another collection's Arabic volume keeps its own manuscript."""
    v37, v37_browse = _both('L-G Bib. V 37')
    assert _shape(v37) == ('exact', [V_37], 1) and [m.sys_id for m in v37_browse[0]] == [V_37]
    partial, _ = _both('L-G Bib.737')
    assert partial.kind == 'none'
    ar, ar_browse = _both('T-S Ar.7.37')
    assert _shape(ar) == ('exact', [T_S_AR_7_37], 1) and [m.sys_id for m in ar_browse[0]] == [T_S_AR_7_37]


def test_the_classmark_id_comes_from_the_alias_step(real):
    from web.services import resolve_shelfmark
    assert real.resolve_catalog_form('MS-LG-BIBLE-00007-00037')['total'] == 0
    match = resolve_shelfmark('MS-LG-BIBLE-00007-00037')
    assert (match.kind, match.spelling) == ('alias', SPELLING)


def test_a_catalogue_form_keeps_its_answer_and_its_way_of_matching(real, monkeypatch):
    text = 'Cambridge University Library, Ms. T-S K 08.026'
    today_match, today_browse = _without_alias(text, monkeypatch)
    match, browse = _both(text)
    assert today_match.kind == 'catalogue_form' and today_match.manuscripts
    assert (_shape(match), browse) == (_shape(today_match), today_browse)


def test_t_s_as_31_1_and_3_11_stay_two_records(real, monkeypatch):
    first, first_browse = _both('T-S AS 31.1')
    second, second_browse = _both('T-S AS 3.11')
    assert first.kind == second.kind == 'exact' and first.total == second.total == 1
    assert first.manuscripts[0].sys_id != second.manuscripts[0].sys_id
    assert [m.sys_id for m in first_browse[0]] == [first.manuscripts[0].sys_id]
    assert [m.sys_id for m in second_browse[0]] == [second.manuscripts[0].sys_id]


def test_several_by_the_alias_are_the_stored_spellings_list(real, monkeypatch):
    """`L-G Talm. II 71` is stored on two records: its loose spelling lists both, as Browse
    lists them for the stored one."""
    from web.services import GenizahService
    stored, stored_browse = _both('L-G Talm. II 71')
    loose, loose_browse = _both('L-G Talmud 2.71')
    assert stored.kind == 'exact' and stored.total == 2
    assert (loose.kind, loose.total, loose.spelling) == ('alias', 2, 'L-G Talm. II 71')
    assert [m.sys_id for m in loose.manuscripts] == [m.sys_id for m in stored.manuscripts]
    assert loose_browse == stored_browse and stored_browse[1] is False
    assert GenizahService().search_by_shelfmark('L-G Talmud 2.71', limit=50) == \
        GenizahService().search_by_shelfmark('L-G Talm. II 71', limit=50)


@pytest.mark.parametrize('text', LOGGED_ALIAS_SPELLINGS)
def test_the_record_page_opens_the_sample(real, text):
    from web.record_page import RecordPool, register_record_routes
    pool = RecordPool(places=4)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    try:
        with TestClient(app, base_url='http://127.0.0.1:8081') as client:
            response = client.get('/manuscript', params={'shelfmark': text}, follow_redirects=False)
    finally:
        pool.shutdown()
    assert response.status_code == 302, response.text[:300]
    assert response.headers['location'] == f'/manuscript/{SID}'


@pytest.mark.parametrize('text, searched_as', [(t, SPELLING) for t in LOGGED_ALIAS_SPELLINGS] + [
    ('CUL L-G Bib. VII 37', 'L-G Bib. VII 37'),
    ('Cambridge L-G Bib.VII.37', 'L-G Bib.VII.37'),
    ('CUL L-G Bible 7.37', SPELLING),
])
def test_the_api_retry_spelling_and_what_its_search_finds(real, text, searched_as):
    """The spelling the API's Shelfmark search tries again with, the manuscripts it is bound
    to, and the catalogue part of that search (``search_by_meta``, what the engine's Shelfmark
    search reads): the input finds nothing, the spelling finds the sample."""
    from web.services import shelfmark_search_retry
    assert real.search_by_meta(text, 'shelfmark') == []
    assert shelfmark_search_retry(text) == (searched_as, frozenset({SID}))
    assert SID in real.search_by_meta(searched_as, 'shelfmark')


@pytest.mark.parametrize('text, searched_as, widest', [
    # Measured 2026-11-27: the bare spelling's Shelfmark search finds more than this many.
    ('Manchester A 1', 'A 1', 50_000),
    ('JTS T-S 12.1', 'T-S 12.1', 300),
    ('Halper 441', '441', 80),
])
def test_a_library_prefix_retry_is_bound_to_what_the_resolver_names(real, text, searched_as, widest):
    """Taking a library's name off can leave a spelling the Shelfmark search reads very widely;
    the retry searches only among the records the resolver names for the input as typed, its
    library's name included -- what the record page and Browse answer for it."""
    from web.services import resolve_shelfmark, shelfmark_search_retry
    spelling, named = shelfmark_search_retry(text)
    assert spelling == searched_as
    assert len(real.search_by_meta(spelling, 'shelfmark')) > widest
    exact = resolve_shelfmark(text)
    assert exact.kind == 'exact' and named == frozenset(m.sys_id for m in exact.manuscripts)
    assert len(named) <= 3


@pytest.mark.parametrize('text', ['L-G Bib.VII.37', 'L-G Bib. V 37', 'T-S Ar.7.37', 'L-G Bib.737', '737',
                                  'West. Coll. Bib.VII.37'])
def test_no_api_retry_spelling_where_no_rule_applies(real, text):
    from web.services import shelfmark_search_retry
    assert shelfmark_search_retry(text) is None
