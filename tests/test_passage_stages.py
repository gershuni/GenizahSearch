# -*- coding: utf-8 -*-
"""Staged passage lengths ("Also very short passages"):
`shared.passage_policy.compose_stages` and `shared.passage_stages.merge_stages`.

1. The policies: a staged length is refused by `compose` (it is two searches,
   never one), and its second policy differs from the reference only in the
   fields verification reads -- the property that makes both searches check
   the same candidates.
2. The merge, on hand-made results: the reference result comes back
   untouched; membership is by manuscript across both buckets; new pages and
   new passages of a manuscript already found are evidence, never entries;
   stopped, capped and not-yet-run second searches say so.
3. End to end, on a tiny synthetic index: a run of letters only the 20/8 pair
   accepts becomes an addition, or evidence when its manuscript was already
   found, and both searches verify the same candidates.
"""
from __future__ import annotations

import copy
import os
import sys
from dataclasses import asdict

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.passage_builder import build_index  # noqa: E402
from shared.passage_index import open_index  # noqa: E402
from shared.passage_parallels import PassageSearcher  # noqa: E402
from shared.passage_policy import (  # noqa: E402
    DEPTH_PROFILES, LENGTH_PROFILES, PRESETS, STAGED_LENGTHS, compose,
    compose_stages,
)
from shared.passage_stages import merge_stages  # noqa: E402
from shared.sys_id_patterns import LOCAL_SYS_ID_RE  # noqa: E402

# ---------------------------------------------------------------------------
# 1. Policies.
# ---------------------------------------------------------------------------

# The fields verification reads; every other field shapes the candidates.
_VERIFY_FIELDS = {'name', 'min_span', 'verify_margin', 'min_record_letters'}


def test_a_staged_length_is_not_a_single_search_profile():
    # The measured choice (shared/passage_policy.py, STAGED_LENGTHS).
    assert STAGED_LENGTHS['very_short'] == ('short', (20, 8))
    assert set(STAGED_LENGTHS).isdisjoint(LENGTH_PROFILES)
    for reference, _pair in STAGED_LENGTHS.values():
        assert reference in LENGTH_PROFILES


def test_compose_refuses_a_staged_length():
    # Run as one search it would be a flat 20/8 list with nothing to say
    # which manuscripts the shorter pair added.
    with pytest.raises(ValueError):
        compose('widest-40', 'very_short')


@pytest.mark.parametrize('length', ['normal', 'short', 'long'])
def test_an_ordinary_length_is_one_stage_exactly_compose(length):
    (only,) = compose_stages('widest-40', length, 'deep')
    assert only == compose('widest-40', length, 'deep')


@pytest.mark.parametrize('width', sorted(PRESETS))
@pytest.mark.parametrize('depth', sorted(DEPTH_PROFILES))
def test_the_second_policy_differs_only_where_verification_reads(width, depth):
    reference, extra = compose_stages(width, 'very_short', depth)
    assert reference == compose(width, 'short', depth)
    ref_d, extra_d = asdict(reference), asdict(extra)
    differing = {k for k in ref_d if ref_d[k] != extra_d[k]}
    assert differing <= _VERIFY_FIELDS, differing
    assert (extra.min_span, extra.verify_margin) == STAGED_LENGTHS['very_short'][1]
    assert extra.min_record_letters == 0
    assert extra.policy_id != reference.policy_id


def test_the_second_policy_is_named_like_compose_names():
    _ref, extra = compose_stages('widest-40', 'very_short', 'deep')
    assert extra.name == 'widest-40+very_short+deep'
    _ref, extra = compose_stages('widest-40', 'very_short')
    assert extra.name == 'widest-40+very_short'


# ---------------------------------------------------------------------------
# 2. The merge, on hand-made results.
# ---------------------------------------------------------------------------

def _rid(ms: int, page: int, local: bool = False) -> str:
    prefix = '97' if local else '99'
    return f'{prefix}{ms:08d}_IE{ms}_P{page:07d}_FL1'


def _row(ms: int, page: int, windows=((100, 140),), score=40.0, **more) -> dict:
    return {'raw_header': _rid(ms, page), 'score': score,
            'page_windows': tuple(windows), **more}


def _result(main=(), filtered=(), **more) -> dict:
    return {'main': list(main), 'filtered': list(filtered),
            'truncated_to_200': False, 'dropped_text_lookup_failures': 0,
            'duplicate_photography_demoted': 0,
            'query_report': {'verified': 10}, **more}


def _merge(reference, extra, **kw):
    return merge_stages(reference, extra, length='very_short', **kw)


def test_the_reference_result_comes_back_untouched():
    reference = _result([_row(1, 1), _row(2, 1)], [_row(3, 1)],
                        witness_report={'searched': 1})
    extra = _result([_row(4, 1), _row(1, 2)])
    before_ref, before_extra = copy.deepcopy(reference), copy.deepcopy(extra)
    merged = _merge(reference, extra)
    for key, value in before_ref.items():
        assert merged[key] == value
    assert merged['main'] is reference['main']
    assert set(merged) == set(reference) | {'stages'}
    assert reference == before_ref and extra == before_extra   # nothing mutated


def test_additions_are_manuscripts_the_reference_holds_in_neither_bucket():
    reference = _result([_row(1, 1)], [_row(2, 1, filter_reason='duplicate_photography')])
    extra = _result([_row(5, 1, score=30), _row(2, 4), _row(6, 1, score=25),
                     _row(5, 2, score=20), _row(1, 1)])
    stages = _merge(reference, extra)['stages']
    assert [r['raw_header'] for r in stages['main']] == [
        _rid(5, 1), _rid(6, 1), _rid(5, 2)]          # the second search's order
    assert stages['manuscripts'] == 2
    assert all(r['passage_stage'] == 'very_short' for r in stages['main'])
    assert stages['status'] == 'complete' and stages['qualifiers'] == []
    assert (stages['reference'], stages['extra']) == ('short', 'very_short')


def test_a_new_page_of_a_found_manuscript_is_evidence_not_an_entry():
    reference = _result([_row(1, 1)])
    extra = _result([_row(1, 1), _row(1, 7)])
    stages = _merge(reference, extra)['stages']
    assert stages['main'] == [] and stages['manuscripts'] == 0
    (ev,) = stages['evidence'][_rid(1, 1)[:10]]
    assert ev['raw_header'] == _rid(1, 7) and ev['stage_evidence'] == 'page'


def test_a_new_passage_on_a_found_page_is_evidence_with_its_windows():
    reference = _result([_row(1, 1, windows=[(100, 140)])])
    extra = _result([_row(1, 1, windows=[(100, 140), (130, 150), (140, 160),
                                         (60, 100), (400, 420)])])
    stages = _merge(reference, extra)['stages']
    (ev,) = stages['evidence'][_rid(1, 1)[:10]]
    assert ev['stage_evidence'] == 'passage'
    # (130, 150) overlaps (100, 140); (140, 160) and (60, 100) abut it.
    assert ev['new_windows'] == [(400, 420)]


def test_the_same_page_and_passage_adds_nothing():
    reference = _result([_row(1, 1, windows=[(100, 140)])])
    extra = _result([_row(1, 1, windows=[(105, 138)])])
    assert _merge(reference, extra)['stages']['evidence'] == {}


def test_a_stretch_that_reaches_a_returned_passage_through_another_window_is_not_new():
    # Recorded on a piyyut query (normal depth): [52, 78) meets [55, 146),
    # which reaches the returned [143, 170); only [886, 896) stands apart.
    reference = _result([_row(1, 1, windows=[(923, 949), (143, 170)])])
    extra = _result([_row(1, 1, windows=[(52, 78), (55, 146), (143, 170),
                                         (886, 896), (923, 949)])])
    (ev,) = _merge(reference, extra)['stages']['evidence'][_rid(1, 1)[:10]]
    assert ev['new_windows'] == [(886, 896)]


def test_a_chain_of_new_windows_is_new_together():
    reference = _result([_row(1, 1, windows=[(0, 10)])])
    extra = _result([_row(1, 1, windows=[(200, 210), (58, 70), (50, 60)])])
    (ev,) = _merge(reference, extra)['stages']['evidence'][_rid(1, 1)[:10]]
    assert ev['new_windows'] == [(50, 60), (58, 70), (200, 210)]   # page order


def test_evidence_also_reaches_a_manuscript_held_only_in_filtered():
    reference = _result([], [_row(2, 1)])
    stages = _merge(reference, _result([_row(2, 3)]))['stages']
    assert stages['main'] == [] and list(stages['evidence']) == [_rid(2, 1)[:10]]


def test_the_second_searchs_filtered_rows_for_new_manuscripts_only():
    reference = _result([_row(1, 1)])
    extra = _result([_row(8, 1)], [_row(1, 9), _row(9, 1, filter_reason='x')])
    stages = _merge(reference, extra)['stages']
    assert [r['raw_header'] for r in stages['filtered']] == [_rid(9, 1)]
    assert stages['filtered'][0]['passage_stage'] == 'very_short'
    assert stages['manuscripts'] == 1                 # filtered rows are not counted


def test_a_filtered_new_page_of_a_found_manuscript_is_kept_as_evidence():
    # Recorded: 17 such pages on a Talmud query at normal depth, 127 at deep
    # (duplicate photographs and known-source pages the second search found).
    reference = _result([_row(1, 1, windows=[(100, 140)])])
    extra = _result([], [_row(1, 9, filter_reason='duplicate_photography'),
                         _row(1, 1, windows=[(500, 520)])])
    evidence = _merge(reference, extra)['stages']['evidence'][_rid(1, 1)[:10]]
    page, passage = evidence
    assert (page['raw_header'], page['stage_evidence'], page['stage_bucket']) == (
        _rid(1, 9), 'page', 'filtered')
    assert page['filter_reason'] == 'duplicate_photography'
    assert (passage['stage_evidence'], passage['stage_bucket'],
            passage['new_windows']) == ('passage', 'filtered', [(500, 520)])


def test_main_evidence_says_its_bucket():
    stages = _merge(_result([_row(1, 1)]), _result([_row(1, 2)]))['stages']
    assert stages['evidence'][_rid(1, 1)[:10]][0]['stage_bucket'] == 'main'


def test_rows_the_second_search_could_not_show_qualify_the_additions():
    stages = _merge(_result(), _result(dropped_text_lookup_failures=1))['stages']
    assert stages['dropped_text_lookup_failures'] == 1
    assert 'extra_text_lookup_failures' in stages['qualifiers']
    assert stages['manuscripts'] == 0


def test_a_row_with_no_sys_id_is_an_entry_of_its_own():
    odd = {'raw_header': 'no-identifier-here', 'page_windows': ((0, 30),)}
    stages = _merge(_result([_row(1, 1)]), _result([odd, _row(1, 1)]))['stages']
    assert [r['raw_header'] for r in stages['main']] == ['no-identifier-here']
    assert stages['manuscripts'] == 1


def test_no_second_result_yet_is_not_run():
    stages = _merge(_result([_row(1, 1)]), None)['stages']
    assert stages['status'] == 'not_run'
    assert stages['main'] == [] and stages['evidence'] == {}
    assert stages['query_report'] is None


def test_a_stopped_second_search_is_partial_and_qualified():
    stages = _merge(_result([_row(1, 1)]),
                    _result([_row(2, 1)], partial=True))['stages']
    assert stages['status'] == 'partial'
    assert 'extra_partial' in stages['qualifiers']
    assert stages['manuscripts'] == 1


def test_a_capped_second_search_is_qualified():
    stages = _merge(_result(), _result([_row(2, 1)], truncated_to_200=True))['stages']
    assert 'extra_capped' in stages['qualifiers']


def test_reference_rows_lost_to_text_lookup_qualify_the_additions():
    stages = _merge(_result(dropped_text_lookup_failures=2),
                    _result([_row(2, 1)]))['stages']
    assert 'reference_text_lookup_failures' in stages['qualifiers']


def test_a_capped_reference_is_refused():
    with pytest.raises(ValueError, match='uncapped'):
        _merge(_result(truncated_to_200=True), _result())


def test_a_stopped_reference_has_no_second_search():
    with pytest.raises(ValueError, match='stopped'):
        _merge(_result(partial=True), _result())
    # Showing the stopped reference alone is still fine.
    assert _merge(_result(partial=True), None)['stages']['status'] == 'not_run'


def test_an_ordinary_length_is_refused():
    with pytest.raises(ValueError, match='staged'):
        merge_stages(_result(), _result(), length='short')


def test_my_library_rows_group_by_their_own_sys_id():
    ref_row = {'raw_header': _rid(1, 1, local=True), 'page_windows': ((0, 40),)}
    new_page = {'raw_header': _rid(1, 2, local=True), 'page_windows': ((0, 40),)}
    other = {'raw_header': _rid(3, 1, local=True), 'page_windows': ((0, 40),)}
    stages = _merge(_result([ref_row]), _result([new_page, other]),
                    sys_id_re=LOCAL_SYS_ID_RE)['stages']
    assert [r['raw_header'] for r in stages['main']] == [_rid(3, 1, local=True)]
    assert list(stages['evidence']) == [_rid(1, 1, local=True)[:10]]


# ---------------------------------------------------------------------------
# 3. End to end, on a tiny synthetic index.
# ---------------------------------------------------------------------------

ALEF = 0x05D0


def _aperiodic(n: int, salt: int = 0) -> str:
    out, x = [], 987_654_321 + salt
    for _ in range(n):
        x = (x * 1_103_515_245 + 12_345) & 0x7FFFFFFF
        out.append(chr(ALEF + (x >> 7) % 22))
    return ''.join(out)


class _Texts:
    def __init__(self, mapping):
        self._mapping = mapping

    def get_full_text_by_header(self, header):
        return self._mapping.get(header)


# Verbatim shared runs, measured on this fixture's letters: 'short' (28/12)
# accepts 16 letters and more, the 20/8 pair 12 and more.
_LONG_RUN, _SHORT_RUN = 60, 14


@pytest.fixture(scope='module')
def staged_corpus(tmp_path_factory):
    query = _aperiodic(400, salt=1)
    plant = {
        _rid(1, 1): query[20:20 + _LONG_RUN],     # found by both searches
        _rid(1, 2): query[200:200 + _SHORT_RUN],  # a new page of manuscript 1
        _rid(2, 1): query[300:300 + _SHORT_RUN],  # found only by the second
    }
    originals, records = {}, []
    for n, rid in enumerate(list(plant) + [_rid(900 + k, 1) for k in range(20)]):
        body = _aperiodic(300, salt=5000 + n)
        text = body[:120] + plant.get(rid, '') + body[120:]
        originals[rid] = text
        records.append((rid, text))
    d = str(tmp_path_factory.mktemp('stages'))
    build_index(records, d, partitions=2, apply_hygiene=False)
    idx = open_index(d)
    assert idx is not None
    return idx, originals, query


def test_end_to_end_additions_evidence_and_shared_candidates(staged_corpus):
    idx, originals, query = staged_corpus
    results = [
        PassageSearcher(index=idx, text_fetcher=_Texts(originals), policy=policy,
                        render_cap=0).search_composition_logic(query)
        for policy in compose_stages('widest-40', 'very_short')]
    reference, extra = results
    assert [r['raw_header'] for r in reference['main']] == [_rid(1, 1)]

    merged = merge_stages(reference, extra, length='very_short')
    stages = merged['stages']
    assert merged['main'] is reference['main']
    assert [r['raw_header'] for r in stages['main']] == [_rid(2, 1)]
    assert stages['manuscripts'] == 1
    (ev,) = stages['evidence'][_rid(1, 1)[:10]]
    assert ev['raw_header'] == _rid(1, 2) and ev['stage_evidence'] == 'page'
    assert stages['status'] == 'complete' and stages['qualifiers'] == []
    # Both searches verified the same candidates: what makes "found only by
    # the second search" exact among the candidates checked.
    ref_report, extra_report = reference['query_report'], stages['query_report']
    assert ref_report['candidates'] == extra_report['candidates']
    assert ref_report['verified'] == extra_report['verified']


@pytest.fixture(scope='module')
def witness_corpus(tmp_path_factory):
    """Two query witnesses. Page P carries a 50-letter run of witness 1 and,
    far from it, a 40-letter run of witness 2, so both searches find P through
    both witnesses. Page B carries six 14-letter runs of witness 1 that only
    the 20/8 pair accepts: in the second search B outscores P in witness 1's
    list, P falls to rank 2 there, and the fused P row's winner -- whose
    windows `page_windows` shows -- changes from witness 1 to witness 2."""
    w1 = _aperiodic(600, salt=11)
    w2 = _aperiodic(400, salt=22)
    page_p, page_b = _rid(40, 1), _rid(41, 1)
    filler = _aperiodic(900, salt=33)
    p_text = filler[:60] + w1[:50] + filler[60:260] + w2[:40] + filler[260:400]
    # Reversed order on the page puts each run on its own diagonal, so no two
    # join into one alignment long enough for 'short' to accept.
    b_text = filler[400:440] + ''.join(
        w1[100 + 40 * k:114 + 40 * k] + filler[440 + 60 * k:500 + 60 * k]
        for k in reversed(range(6)))
    records = [(page_p, p_text), (page_b, b_text)] + [
        (_rid(950 + k, 1), _aperiodic(300, salt=7000 + k)) for k in range(20)]
    originals = dict(records)
    d = str(tmp_path_factory.mktemp('stages_witnesses'))
    build_index(records, d, partitions=2, apply_hygiene=False)
    idx = open_index(d)
    assert idx is not None
    return idx, originals, w1, w2, page_p, page_b


def test_a_passage_found_by_another_witness_is_not_new(witness_corpus):
    idx, originals, w1, w2, page_p, page_b = witness_corpus
    witnesses = [{'id': 'w1', 'label': 'one', 'text': w1},
                 {'id': 'w2', 'label': 'two', 'text': w2}]
    reference, extra = (
        PassageSearcher(index=idx, text_fetcher=_Texts(originals), policy=policy,
                        render_cap=0).search_composition_logic('', witnesses=witnesses)
        for policy in compose_stages('widest-40', 'very_short'))
    by_rid = {stage: {r['raw_header']: r for r in result['main']}
              for stage, result in (('ref', reference), ('extra', extra))}
    # The precondition this case exists for: the winner changed, so the two
    # rows' own page_windows show different passages of P.
    assert by_rid['ref'][page_p]['witness_id'] == 'w1'
    assert by_rid['extra'][page_p]['witness_id'] == 'w2'
    assert (set(by_rid['ref'][page_p]['page_windows'])
            != set(by_rid['extra'][page_p]['page_windows']))

    stages = merge_stages(reference, extra, length='very_short')['stages']
    assert stages['evidence'] == {}                    # both passages were found
    assert [r['raw_header'] for r in stages['main']] == [page_b]
    assert stages['manuscripts'] == 1                  # the count is unaffected


def test_a_query_shorter_than_the_reference_floor_is_all_additions(staged_corpus):
    # 24 letters: 'short' refuses the query outright, 20/8 searches it.
    idx, originals, query = staged_corpus
    reference, extra = (
        PassageSearcher(index=idx, text_fetcher=_Texts(originals), policy=policy,
                        render_cap=0).search_composition_logic(query[20:44])
        for policy in compose_stages('widest-40', 'very_short'))
    assert reference['query_report']['below_min_span_query'] is True
    assert reference['main'] == []
    stages = merge_stages(reference, extra, length='very_short')['stages']
    assert [r['raw_header'] for r in stages['main']] == [_rid(1, 1)]
