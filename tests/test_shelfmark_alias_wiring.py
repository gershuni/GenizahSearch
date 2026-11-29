# -*- coding: utf-8 -*-
"""A loose shelfmark resolves (AI traffic PR 3b): the alias step in ``web/services.py``.

``resolve_shelfmark`` answers in one order -- an exact match, a catalogue form, the alias, the
similar-shelfmark suggestions -- and an alias answer replaces only suggestions. Browse and
Joins Lab get it through ``GenizahService.search_by_shelfmark``, the plain page directly. The
catalogue is a small fixture read through the real ``MetadataManager`` resolver
(tests/record_page_fixture.py); the real catalogue's answers are in
tests/test_shelfmark_alias_catalogue.py.
"""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from tests.test_record_page import NO_EXACT, visible
from tests.test_shelfmark_alias import LOOSE_SPELLINGS
from web.state import state

SPELLING = 'L-G Bib. VI 26'          # the catalogue's spelling every loose one becomes
TALM_A, TALM_B = '990000000210205171', '990000000220205171'
LITERAL = '990000000230205171'
VI_5 = '990000000240205171'
NEAR = '990000000250205171'

ROWS = dict(fx.CATALOGUE)
ROWS.update({
    # One shelfmark on two records, as `L-G Talm. II 71` is in the real catalogue.
    TALM_A: ('L-G Talm. II 71', 'CUL', 'First Talmud', ['L-G Talm. II 71']),
    TALM_B: ('Ms. L-G Talm. II 71', 'CUL', 'Second Talmud', ['Ms. L-G Talm. II 71']),
    # A record that stores a loose-looking spelling as its own shelfmark: the exact match wins.
    LITERAL: ('Lewis-Gibson Bible 6.5', 'CUL', 'Stored as written', ['Lewis-Gibson Bible 6.5']),
    VI_5: ('L-G Bib.VI.5', 'CUL', 'The alias would name this one', ['L-G Bib.VI.5']),
    # A similar shelfmark: today the resolver offers it, alone, for `L-G Bible 6.26`.
    NEAR: ('L-G Bible 6.261', 'CUL', 'Only similar', ['L-G Bible 6.261']),
})


@pytest.fixture(autouse=True)
def _no_bridge(monkeypatch):
    # The CUDL alias index is process-global and may hold the real corpus.
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)


@pytest.fixture
def catalogue(monkeypatch):
    mm = fx.manager(ROWS)
    monkeypatch.setattr(state, 'meta_mgr', mm)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    return mm


def ids(match):
    return [m.sys_id for m in match.manuscripts]


# ---------------------------------------------------------------- resolve_shelfmark

@pytest.mark.parametrize('spelling', LOOSE_SPELLINGS + ['Lewis-Gibson Bib. VI 26', 'LG Bible 6.26'])
def test_each_loose_spelling_resolves_by_the_alias(catalogue, spelling):
    from web.services import resolve_shelfmark
    match = resolve_shelfmark(spelling)
    assert (match.kind, ids(match), match.total, match.spelling) == ('alias', [fx.SYS], 1, SPELLING)
    assert match.manuscripts[0].shelfmark == 'L-G Bib.VI.26'


def test_the_classmark_id_is_answered_by_the_alias_step(catalogue):
    """Its numbers are zero-padded, so the catalogue-form step tries it first: it must find
    nothing there, and the answer must come from the alias step."""
    from web.services import resolve_shelfmark
    assert catalogue.resolve_catalog_form('MS-LG-BIBLE-00006-00026')['total'] == 0
    match = resolve_shelfmark('MS-LG-BIBLE-00006-00026')
    assert (match.kind, ids(match), match.spelling) == ('alias', [fx.SYS], SPELLING)


def test_a_library_name_in_front_of_a_loose_spelling(catalogue):
    from web.services import resolve_shelfmark
    match = resolve_shelfmark('CUL L-G Bible 6.26')
    assert (match.kind, ids(match), match.spelling) == ('alias', [fx.SYS], SPELLING)


def test_a_library_name_in_front_keeps_its_library(catalogue, monkeypatch):
    """`L-G Bib. VI 5` here on two records, one at CUL and one at JTS: a library's name in front
    of the loose spelling is looked up with it, so the resolver keeps that library's record
    (as it does for `JTS L-G Bib. VI 5` written out)."""
    from web.services import resolve_shelfmark
    twin = '990000000280205171'
    rows = dict(ROWS)
    rows[twin] = ('L-G Bib.VI.5', 'JTS', 'The JTS twin', ['L-G Bib.VI.5'])
    monkeypatch.setattr(state, 'meta_mgr', fx.manager(rows))
    assert sorted(ids(resolve_shelfmark('JTS L-G Bib. VI 5'))) == [twin]
    jts = resolve_shelfmark('JTS L-G Bible 6.5')
    assert (jts.kind, ids(jts), jts.spelling) == ('alias', [twin], 'L-G Bib. VI 5')
    cul = resolve_shelfmark('CUL L-G Bible 6.5')
    assert (cul.kind, ids(cul)) == ('alias', [VI_5])
    both = resolve_shelfmark('L-G Bible 6.5')
    assert (both.kind, sorted(ids(both))) == ('alias', sorted([VI_5, twin]))


def test_browse_lists_an_alias_answer_as_the_stored_spelling_does_nli_cache_included(catalogue):
    """Browse's alias answer is the old resolver's answer for the catalogue's spelling, as for
    that spelling typed: a manuscript the NLI cache adds is listed in both (Browse can show
    one; only the plain record page, which cannot, leaves it out)."""
    from web.services import GenizahService, resolve_shelfmark
    catalogue.nli_cache = {'990000000290205171': {'shelfmark': 'L-G Bib.VI.26', 'title': 'Cached twin'}}
    assert ids(resolve_shelfmark('L-G Bible 6.26')) == [fx.SYS]
    stored = GenizahService().search_by_shelfmark('L-G Bib.VI.26')
    assert sorted(m.sys_id for m in stored[0]) == sorted([fx.SYS, '990000000290205171'])
    assert GenizahService().search_by_shelfmark('L-G Bible 6.26') == stored


def test_an_exact_match_comes_before_the_alias(catalogue):
    """`Lewis-Gibson Bible 6.5` is a record's own shelfmark here; the alias would read it as
    `L-G Bib. VI 5`, another record. The exact match answers."""
    from web.services import alias_spellings, resolve_shelfmark
    assert alias_spellings('Lewis-Gibson Bible 6.5') == ('L-G Bib. VI 5',)
    match = resolve_shelfmark('Lewis-Gibson Bible 6.5')
    assert (match.kind, ids(match), match.spelling) == ('exact', [LITERAL], '')


def test_the_alias_replaces_the_suggestions(catalogue):
    """Without the alias the resolver offers only the similar `L-G Bible 6.261`."""
    from web.services import resolve_shelfmark
    assert catalogue.resolve_system_by_shelfmark('L-G Bible 6.26')['options'][0]['sys_id'] == NEAR
    match = resolve_shelfmark('L-G Bible 6.26')
    assert (match.kind, ids(match)) == ('alias', [fx.SYS])
    # A spelling whose alias (`L-G Bib. VI 2`) names no record keeps its suggestions.
    similar = resolve_shelfmark('L-G Bible 6.2')
    assert (similar.kind, ids(similar), similar.spelling) == ('suggestions', [NEAR], '')


def test_several_by_the_alias_are_what_the_stored_spelling_gives(catalogue):
    from web.services import resolve_shelfmark
    stored = resolve_shelfmark('L-G Talm. II 71')
    assert (stored.kind, sorted(ids(stored)), stored.total) == ('exact', [TALM_A, TALM_B], 2)
    loose = resolve_shelfmark('L-G Talmud 2.71')
    assert (loose.kind, loose.total, loose.spelling) == ('alias', 2, 'L-G Talm. II 71')
    assert [(m.sys_id, m.shelfmark, m.title) for m in loose.manuscripts] == [
        (m.sys_id, m.shelfmark, m.title) for m in stored.manuscripts]
    cut = resolve_shelfmark('L-G Talmud 2.71', limit=1)
    assert (cut.kind, len(cut.manuscripts), cut.total) == ('alias', 1, 2)


@pytest.mark.parametrize('spelling', ['L-G Bible 6.37', 'L-G Bible 3.1'])
def test_a_spelling_the_catalogue_does_not_hold_is_no_alias(catalogue, spelling):
    from web.services import alias_spellings, resolve_shelfmark
    assert alias_spellings(spelling)
    assert resolve_shelfmark(spelling).kind == 'none'


def test_only_an_exact_answer_counts(catalogue, monkeypatch):
    """A candidate the resolver answers only as a catalogue form is not the manuscript meant."""
    from web.services import resolve_shelfmark
    real = catalogue.resolve_catalog_forms

    def forms(queries, limit=100):
        answers = real(queries, limit=limit)
        if SPELLING in answers:
            answers[SPELLING] = dict(answers[SPELLING], tier='direct')
        return answers
    monkeypatch.setattr(catalogue, 'resolve_catalog_forms', forms)
    assert resolve_shelfmark('L-G Bible 6.26').kind == 'suggestions'


def test_the_candidates_are_checked_together_in_one_pass(catalogue, monkeypatch):
    from web.services import resolve_shelfmark
    asked = []
    real_forms, real_old = catalogue.resolve_catalog_forms, catalogue.resolve_system_by_shelfmark
    monkeypatch.setattr(catalogue, 'resolve_catalog_forms',
                        lambda queries, limit=100: asked.append(list(queries)) or real_forms(queries, limit=limit))
    monkeypatch.setattr(catalogue, 'resolve_system_by_shelfmark',
                        lambda *a, **k: asked.append('old resolver') or real_old(*a, **k))
    assert resolve_shelfmark('L-G Bible 6.26').kind == 'alias'
    # Step 1 for the input, then one pass for every candidate; no suggestions pass after.
    assert asked == [['L-G Bible 6.26'], [SPELLING]]


def test_a_manuscript_only_in_the_nli_cache_is_no_alias_answer(catalogue):
    from web.services import resolve_shelfmark
    catalogue.nli_cache = {'990000000260205171': {'shelfmark': 'L-G Bib.IV.9', 'title': 'Cached only'}}
    match = resolve_shelfmark('L-G Bible 4.9')
    assert '990000000260205171' not in ids(match)
    assert match.kind == 'none'


def test_inputs_that_resolve_today_answer_the_same(catalogue):
    """PR 3a's fixtures, now with the alias step in place: exact, a catalogue form, two exact
    matches, a lone suggestion and nothing at all, each as before."""
    from web.services import resolve_shelfmark
    answers = {text: resolve_shelfmark(text) for text in (
        'T-S 12.123', 'Cambridge University Library, Ms. T-S K 08.026', 'T-S AS 99.1', 'ZZ 12.3', 'QQ 999',
        'L-G Bib.VI.26', 'Ms. Bib. VI 26')}
    assert {text: (m.kind, sorted(ids(m)), m.total, m.spelling) for text, m in answers.items()} == {
        'T-S 12.123': ('exact', [fx.SYS_DATED], 1, ''),
        'Cambridge University Library, Ms. T-S K 08.026': ('catalogue_form', ['990000000080205171'], 1, ''),
        'T-S AS 99.1': ('exact', ['990000000050205171', '990000000060205171'], 2, ''),
        'ZZ 12.3': ('suggestions', ['990000000070205171'], 1, ''),
        'QQ 999': ('none', [], 0, ''),
        'L-G Bib.VI.26': ('exact', [fx.SYS], 1, ''),
        'Ms. Bib. VI 26': ('exact', [fx.SYS], 1, ''),
    }


# ---------------------------------------------------------------- Browse and Joins Lab

def test_browse_opens_the_alias_answer(catalogue):
    """Browse used to open the lone similar shelfmark `L-G Bible 6.261` for `L-G Bible 6.26`."""
    from web.services import GenizahService
    found, exact = GenizahService().search_by_shelfmark('L-G Bible 6.26')
    assert ([m.sys_id for m in found], exact) == ([fx.SYS], True)
    assert found[0].shelfmark == 'L-G Bib.VI.26'


def test_browse_lists_several_as_the_stored_spelling_does(catalogue):
    from web.services import GenizahService
    service = GenizahService()
    stored = service.search_by_shelfmark('L-G Talm. II 71', limit=50)
    loose = service.search_by_shelfmark('L-G Talmud 2.71', limit=50)
    assert stored[1] is False and len(stored[0]) == 2
    assert loose == stored


@pytest.mark.parametrize('text', ['ZZ 12.3', 'T-S AS 99.1', 'T-S 12.123', 'QQ 999'])
def test_browse_asks_for_no_alias_when_no_rule_rewrites_the_input(catalogue, monkeypatch, text):
    """The alias costs Browse nothing for an ordinary input: resolve_shelfmark is not asked."""
    import web.services as services
    before = services.GenizahService().search_by_shelfmark(text)
    monkeypatch.setattr(services, 'resolve_shelfmark', lambda *a, **k: pytest.fail('asked for an alias'))
    assert services.GenizahService().search_by_shelfmark(text) == before


def test_browse_pays_no_second_suggestions_pass_when_the_alias_finds_nothing(catalogue, monkeypatch):
    """`L-G Bible 6.37` is rewritten but names no record: Browse keeps the old resolver's
    answer, read once (resolve_shelfmark is asked without its suggestions step)."""
    from web.services import GenizahService
    passes = []
    real = catalogue.resolve_system_by_shelfmark
    monkeypatch.setattr(catalogue, 'resolve_system_by_shelfmark',
                        lambda *a, **k: passes.append(a[0]) or real(*a, **k))
    assert GenizahService().search_by_shelfmark('L-G Bible 6.37') == ([], False)
    assert passes == ['L-G Bible 6.37']


def test_browse_keeps_an_exact_match_over_the_alias(catalogue, monkeypatch):
    """...and does not look for an alias once the resolver named one manuscript."""
    import web.services as services
    monkeypatch.setattr(services, 'resolve_shelfmark', lambda *a, **k: pytest.fail('asked for an alias'))
    found, exact = services.GenizahService().search_by_shelfmark('Lewis-Gibson Bible 6.5')
    assert ([m.sys_id for m in found], exact) == ([LITERAL], True)


# ---------------------------------------------------------------- the plain record page

@pytest.fixture
def pool():
    from web.record_page import RecordPool
    p = RecordPool(places=12)
    yield p
    p.shutdown()


@pytest.fixture
def events(monkeypatch):
    captured = CapturedEvents()
    monkeypatch.setattr('web.api_hardening._event_queue', captured)
    monkeypatch.setattr('web.api_hardening._should_sample', lambda: True)
    return captured


def _client(pool):
    from web.record_page import register_record_routes
    app = FastAPI()
    register_record_routes(app, pool=pool)
    return TestClient(app, base_url='http://127.0.0.1:8081')


@pytest.mark.parametrize('spelling', LOOSE_SPELLINGS)
def test_the_record_page_opens_the_alias_answer(catalogue, pool, events, spelling):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': spelling}, follow_redirects=False)
    assert response.status_code == 302
    assert response.headers['location'] == f'/manuscript/{fx.SYS}'
    props = events.drain()[0]['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('redirect', 'alias')


def test_the_record_page_lists_several_alias_answers(catalogue, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'L-G Talmud 2.71'}, follow_redirects=False)
    assert response.status_code == 200
    text = visible(response.text)
    assert '2 manuscripts match this shelfmark.' in text
    for sys_id in (TALM_A, TALM_B):
        assert f'href="/manuscript/{sys_id}"' in response.text
    props = events.drain()[0]['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('candidates', 'alias')


def test_the_record_page_still_lists_a_lone_suggestion(catalogue, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'L-G Bible 6.2'}, follow_redirects=False)
    assert response.status_code == 404
    assert NO_EXACT in visible(response.text) and f'href="/manuscript/{NEAR}"' in response.text



# ---------------------------------------------------------------- the Bodleian (agent trial, 2026-11-29)

OX_LEAF, OX_VOLUME, OX_F = '990000000310205171', '990000000320205171', '990000000330205171'
OX_SPELLING = 'MS heb. e.25/5'
OX_ROWS = dict(ROWS)
OX_ROWS.update({
    OX_LEAF: ('MS heb. e.25/5', 'Oxford', 'A leaf', [
        'MS heb. e.25/5', 'Ms. heb. e. 25.5', 'The Bodleian Libraries, University of Oxford Ms. heb. e. 25.5']),
    OX_VOLUME: ('MS heb. f.111', 'Oxford', 'A volume', ['MS heb. f.111']),
    OX_F: ('MS heb. f.21/21', 'Oxford', 'Series f', ['MS heb. f.21/21']),
})
OXFORD_TRIAL = ['Bodl. MS Heb. e. 25, fol. 5', 'MS Heb. e. 25, fol. 5', 'Bodl. MS Heb. e. 25/5',
                'Bodleian MS Heb. e. 25 fol. 5']


@pytest.fixture
def oxford(monkeypatch):
    mm = fx.manager(OX_ROWS)
    monkeypatch.setattr(state, 'meta_mgr', mm)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    return mm


@pytest.mark.parametrize('spelling', OXFORD_TRIAL + [
    'MS Heb. e. 25 f. 5', 'MS Heb. e. 25, fols. 5', 'Oxford MS Heb. e. 25, fol. 5',
    'Oxford, Bodleian Library, MS Heb. e. 25, fol. 5', 'Bodleian Library MS Heb. e. 25/5'])
def test_a_bodleian_citation_resolves_by_the_alias(oxford, spelling):
    from web.services import resolve_shelfmark
    match = resolve_shelfmark(spelling)
    assert (match.kind, ids(match), match.total, match.spelling) == ('alias', [OX_LEAF], 1, OX_SPELLING)


@pytest.mark.parametrize('spelling, sys_id, spelled', [
    ('Bodl. MS Heb. f. 111', OX_VOLUME, 'MS heb. f.111'),
    ('Bodl. MS Heb. f. 21, f. 21', OX_F, 'MS heb. f.21/21'),
])
def test_a_bodleian_volume_and_series_f(oxford, spelling, sys_id, spelled):
    from web.services import resolve_shelfmark
    match = resolve_shelfmark(spelling)
    assert (match.kind, ids(match), match.spelling) == ('alias', [sys_id], spelled)


@pytest.mark.parametrize('spelling', [
    'MS heb. e.25/5', 'MS. Heb. e. 25/5', 'Ms. heb. e. 25.5', 'Oxford MS Heb. e. 25/5',
    'The Bodleian Libraries, University of Oxford Ms. heb. e. 25.5'])
def test_a_bodleian_spelling_that_resolves_today_is_answered_as_today(oxford, monkeypatch, spelling):
    import web.services as services
    match = services.resolve_shelfmark(spelling)
    assert (match.kind, ids(match), match.spelling) in [
        ('exact', [OX_LEAF], ''), ('catalogue_form', [OX_LEAF], '')]
    monkeypatch.setattr(services, '_alias_lookups', lambda text: ())
    assert services.resolve_shelfmark(spelling) == match


def test_browse_opens_a_bodleian_citation(oxford):
    from web.services import GenizahService
    found, exact = GenizahService().search_by_shelfmark('Bodl. MS Heb. e. 25, fol. 5')
    assert ([m.sys_id for m in found], exact) == ([OX_LEAF], True)


@pytest.mark.parametrize('spelling', OXFORD_TRIAL)
def test_the_record_page_opens_a_bodleian_citation(oxford, pool, events, spelling):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': spelling}, follow_redirects=False)
    assert response.status_code == 302
    assert response.headers['location'] == f'/manuscript/{OX_LEAF}'
    props = events.drain()[0]['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('redirect', 'alias')
