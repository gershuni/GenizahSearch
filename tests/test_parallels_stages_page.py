"""The second search of a staged passage length on the Parallels page
(web/pages/parallels_stages.py): its state, merge, run and wiring.

The merge rules themselves are tested in tests/test_passage_stages.py; this
file tests what the page module adds -- which rows each side is read from,
when the second search runs, and that the page calls it at the right places.
Drawing is covered by the render-smoke test of the same name.
"""
from __future__ import annotations

import ast
import asyncio
import inspect
from types import SimpleNamespace

import pytest

from shared.passage_witness_source import WITNESS_SEED_ID
from web.pages import parallels_stages as ps

MS_A = '990000000010205171'
MS_B = '990000000020205171'
MS_C = '990000000030205171'


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    """The notes are compared in English; outside a request `tr` answers in
    the default language."""
    monkeypatch.setattr(ps, 'tr', lambda text: text)


def _row(ms, page=1, score=40.0, windows=((0, 30),), **more):
    return {'raw_header': f'IE{ms}_{page}', 'score': score, 'text': 'x',
            'page_windows': tuple(windows), **more}


def _state(length='very_short', witnesses=()):
    return SimpleNamespace(
        last_passage_ctx={'length': length, 'width': 'widest-40', 'depth': 'normal'},
        witness_rows={}, witness_filtered={}, witnesses=list(witnesses),
        is_running=False, is_cancelled=False, excluded_manuscript_ids=set(),
        stage_run=None, results=[], filtered_results=[])


def _result(main=(), filtered=(), **more):
    return {'main': list(main), 'filtered': list(filtered), **more}


# -- capture -------------------------------------------------------------------

def test_an_ordinary_length_starts_no_staged_run():
    p = _state(length='short')
    p.stage_run = object()
    ps.capture(p, _result([_row(MS_A)]), 'text')
    assert p.stage_run is None


def test_a_failed_or_other_engine_search_clears_the_staged_run():
    p = _state()
    p.stage_run = object()
    ps.capture(p, None, 'text')
    assert p.stage_run is None


def test_capture_keeps_the_windows_the_page_compaction_drops():
    from web.export_state import compact_parallels_result_rows
    row = _row(MS_A, windows=((5, 40), (90, 120)))
    assert 'page_windows' not in compact_parallels_result_rows([row])[0], (
        'if the compaction keeps page_windows, capture no longer needs to restore them')
    p = _state()
    ps.capture(p, _result([row], partial=True, dropped_text_lookup_failures=2), 'seed text')
    run = p.stage_run
    assert run.length == 'very_short' and run.seed_text == 'seed text'
    assert run.seed['main'][0]['page_windows'] == ((5, 40), (90, 120))
    assert run.seed['partial'] is True and run.seed['dropped_text_lookup_failures'] == 2
    assert not ps.holds(p), 'nothing to draw before the second search starts'


# -- merge -----------------------------------------------------------------------

def _captured(seed_main, seed_filtered=(), witnesses=()):
    p = _state(witnesses=witnesses)
    ps.capture(p, _result(seed_main, seed_filtered), 'seed text')
    p.witness_rows[WITNESS_SEED_ID] = [{'raw_header': r['raw_header']} for r in seed_main]
    return p


def test_merge_reads_the_seed_from_its_capture_not_the_compacted_page_rows():
    p = _captured([_row(MS_A, windows=((0, 30),))])
    p.stage_run.extra[WITNESS_SEED_ID] = ps._slim(_result(
        [_row(MS_A, windows=((200, 220),)), _row(MS_B)]))
    stages = ps.merge(p, [WITNESS_SEED_ID], {})['stages']
    assert [r['raw_header'] for r in stages['main']] == [f'IE{MS_B}_1']
    assert stages['evidence'][MS_A][0]['new_windows'] == [(200, 220)]


def test_merge_holds_what_any_witness_found_in_the_first_search():
    w2 = {'id': 'w2', 'text': 'second witness', 'label': 'W2'}
    p = _captured([_row(MS_A)], witnesses=[w2])
    p.witness_rows['w2'] = [_row(MS_C, windows=((10, 40),))]
    p.witness_filtered['w2'] = []
    run = p.stage_run
    run.extra[WITNESS_SEED_ID] = ps._slim(_result([_row(MS_C, windows=((10, 40),))]))
    run.extra['w2'] = ps._slim(_result([_row(MS_B)]))
    stages = ps.merge(p, [WITNESS_SEED_ID, 'w2'], {'w2': 'W2'})['stages']
    assert [r['raw_header'] for r in stages['main']] == [f'IE{MS_B}_1']
    assert stages['evidence'] == {}, 'MS_C was found by witness 2 in the first search'
    assert stages['status'] == 'complete'


def test_a_witness_without_its_second_search_makes_the_merge_partial():
    w2 = {'id': 'w2', 'text': 'second witness', 'label': 'W2'}
    p = _captured([_row(MS_A)], witnesses=[w2])
    p.witness_rows['w2'] = [_row(MS_C)]
    p.stage_run.extra[WITNESS_SEED_ID] = ps._slim(_result([_row(MS_B)]))
    stages = ps.merge(p, [WITNESS_SEED_ID, 'w2'], {})['stages']
    assert stages['status'] == 'partial' and 'extra_partial' in stages['qualifiers']


def test_a_removed_witness_leaves_the_merge():
    w2 = {'id': 'w2', 'text': 'second witness', 'label': 'W2'}
    p = _captured([_row(MS_A)], witnesses=[w2])
    p.stage_run.extra[WITNESS_SEED_ID] = ps._slim(_result([_row(MS_B)]))
    p.stage_run.extra['w2'] = ps._slim(_result([_row(MS_C)]))
    # w2 is not searched (no rows), so neither of its searches counts
    stages = ps.merge(p, [WITNESS_SEED_ID, 'w2'], {})['stages']
    assert [r['raw_header'] for r in stages['main']] == [f'IE{MS_B}_1']
    assert stages['status'] == 'complete'


def test_a_stopped_first_search_is_not_compared_against():
    p = _state()
    ps.capture(p, _result([_row(MS_A)], partial=True), 'seed text')
    p.stage_run.extra[WITNESS_SEED_ID] = ps._slim(_result([_row(MS_B)]))
    assert ps.merge(p, [WITNESS_SEED_ID], {})['stages']['status'] == 'not_run'


# -- what is drawn -------------------------------------------------------------

def test_shown_applies_the_page_passes_and_lists_a_manuscript_once(monkeypatch):
    from web.state import state
    monkeypatch.setattr(state, 'meta_mgr', None)
    p = _state()
    p.excluded_manuscript_ids = {MS_C}
    stages = {'main': [_row(MS_A), _row(MS_B), _row(MS_C)],
              'filtered': [_row(MS_A, page=2), _row(MS_B, page=3, filter_reason='source_text'),
                           _row(MS_C, page=2)]}

    def post_filter(main, filtered):
        return [r for r in main if MS_B not in r['raw_header']], filtered
    main, filtered = ps._shown(p, stages, post_filter)
    assert list(main) == [MS_A]
    assert list(filtered) == [MS_B], 'MS_A is listed among the main ones; MS_C was excluded'


# -- running -------------------------------------------------------------------

def _run_extra(p, answers, order=(WITNESS_SEED_ID,)):
    calls, drawn = [], []

    async def fake_search(p_state, text, mark_cues=True):
        calls.append(text)
        answer = answers.get(text)
        if callable(answer):
            return answer()
        return (answer, '') if answer is not None else (None, 'failed')

    return calls, drawn, fake_search


def test_the_second_search_runs_once_per_searched_witness(monkeypatch):
    w2 = {'id': 'w2', 'text': 'second witness', 'label': 'W2'}
    p = _captured([_row(MS_A)], witnesses=[w2, {'id': 'w3', 'text': 'never searched'}])
    p.witness_rows['w2'] = [_row(MS_C)]
    calls, _drawn, fake = _run_extra(p, {'seed text': _result([_row(MS_B)]),
                                         'second witness': _result([])})
    monkeypatch.setattr(ps, '_search_one', fake)
    rerendered = []
    order = [WITNESS_SEED_ID, 'w2', 'w3']
    asyncio.run(ps.run_extra(p, order, lambda: rerendered.append(1)))
    assert calls == ['seed text', 'second witness'], 'w3 has no first search to compare'
    assert set(p.stage_run.extra) == {WITNESS_SEED_ID, 'w2'}
    assert p.is_running is False and p.stage_run.running is False
    assert rerendered, 'nothing was drawn yet, so the results are drawn'
    assert ps.holds(p)
    asyncio.run(ps.run_extra(p, order, lambda: None))
    assert calls == ['seed text', 'second witness'], 'a witness is searched again only once'


def test_a_failed_witness_is_recorded_and_not_retried(monkeypatch):
    p = _captured([_row(MS_A)])
    calls, _drawn, fake = _run_extra(p, {})
    monkeypatch.setattr(ps, '_search_one', fake)
    asyncio.run(ps.run_extra(p, [WITNESS_SEED_ID], lambda: None))
    asyncio.run(ps.run_extra(p, [WITNESS_SEED_ID], lambda: None))
    assert calls == ['seed text']
    assert p.stage_run.failed == {WITNESS_SEED_ID: 'failed'}
    notes = ps._notes(p.stage_run, ps.merge(p, [WITNESS_SEED_ID], {})['stages'])
    assert any('failed for 1 of the witnesses' in n for n in notes)


def test_stop_before_the_second_search_is_recorded_not_run(monkeypatch):
    p = _captured([_row(MS_A)])
    p.is_cancelled = True
    calls, _drawn, fake = _run_extra(p, {'seed text': _result([_row(MS_B)])})
    monkeypatch.setattr(ps, '_search_one', fake)
    asyncio.run(ps.run_extra(p, [WITNESS_SEED_ID], lambda: None))
    assert calls == [] and p.stage_run.stopped
    stages = ps.merge(p, [WITNESS_SEED_ID], {})['stages']
    assert stages['status'] == 'not_run'
    assert ps._notes(p.stage_run, stages) == [
        'The search was stopped before very short passages were searched.']


def test_stop_during_the_second_search_keeps_what_finished(monkeypatch):
    w2 = {'id': 'w2', 'text': 'second witness', 'label': 'W2'}
    p = _captured([_row(MS_A)], witnesses=[w2])
    p.witness_rows['w2'] = [_row(MS_C)]

    def stop_then_fail():
        p.is_cancelled = True
        return None, 'cancelled'
    calls, _drawn, fake = _run_extra(p, {'seed text': _result([_row(MS_B)]),
                                         'second witness': stop_then_fail})
    monkeypatch.setattr(ps, '_search_one', fake)
    asyncio.run(ps.run_extra(p, [WITNESS_SEED_ID, 'w2'], lambda: None))
    run = p.stage_run
    assert run.stopped and set(run.extra) == {WITNESS_SEED_ID} and run.failed == {}
    stages = ps.merge(p, [WITNESS_SEED_ID, 'w2'], {})['stages']
    assert stages['status'] == 'partial' and stages['manuscripts'] == 1
    assert 'The search for very short passages was stopped; this group is incomplete.' in ps._notes(run, stages)


def test_a_newer_search_discards_the_second_search(monkeypatch):
    p = _captured([_row(MS_A)])
    old = p.stage_run

    def replaced():
        p.stage_run = None          # a new search captured its own run
        return _result([_row(MS_B)]), ''
    calls, _drawn, fake = _run_extra(p, {'seed text': replaced})
    monkeypatch.setattr(ps, '_search_one', fake)
    p_running_before = p.is_running
    asyncio.run(ps.run_extra(p, [WITNESS_SEED_ID], lambda: None))
    assert old.extra == {} and p.stage_run is None
    assert p_running_before is False


@pytest.mark.parametrize('blocker', ['partial', 'running', 'not_staged'])
def test_the_second_search_does_not_start(monkeypatch, blocker):
    p = _captured([_row(MS_A)])
    if blocker == 'partial':
        p.stage_run.seed['partial'] = True
    elif blocker == 'running':
        p.is_running = True
    else:
        p.stage_run = None
    calls, _drawn, fake = _run_extra(p, {'seed text': _result([_row(MS_B)])})
    monkeypatch.setattr(ps, '_search_one', fake)
    asyncio.run(ps.run_extra(p, [WITNESS_SEED_ID], lambda: None))
    assert calls == []


def test_the_second_search_asks_for_the_second_policy(monkeypatch):
    """`_search_one` builds its searcher with stage=1 and the first search's
    settings, through the same research queue."""
    import web.passage_assets as pa
    import web.research_jobs as rj
    seen = {}

    class _Searcher:
        def search_composition_logic(self, text, **kwargs):
            seen['text'], seen['kwargs'] = text, kwargs
            return _result([])

    def factory(fetcher, **kwargs):
        seen['factory'] = kwargs
        return _Searcher()

    async def direct(function):
        return function()
    monkeypatch.setattr(pa, 'get_passage_searcher', factory)
    monkeypatch.setattr(rj, 'run_research_call', direct)
    p = _state()
    p.last_passage_ctx.update(filter_text='known', restrict_sys_ids={MS_A}, depth='deep')
    result, error = asyncio.run(ps._search_one(p, 'seed text'))
    assert error == '' and result == _result([])
    assert seen['factory'] == {'preset': 'widest-40', 'length': 'very_short', 'depth': 'deep',
                               'render_cap': 0, 'stage': 1}
    assert seen['text'] == 'seed text'
    assert seen['kwargs']['filter_text'] == 'known'
    assert seen['kwargs']['restrict_sys_ids'] == {MS_A}


# -- the page's searcher -------------------------------------------------------

def test_the_page_searcher_and_worker_compose_the_requested_stage():
    from shared.passage_policy import compose, compose_stages
    import shared.research_worker as rw
    import web.passage_assets as pa
    src = inspect.getsource(pa.get_passage_searcher)
    assert "'stage': stage" in src, 'the research worker must be told which search'
    assert "compose_stages(options['preset'], options['length'],\n" in inspect.getsource(rw)
    assert "[options.get('stage', 0)]" in inspect.getsource(rw)
    short, extra = compose_stages('widest-40', 'very_short')
    assert short == compose('widest-40', 'short')
    assert (extra.min_span, extra.verify_margin) == (20, 8)


# -- strings -------------------------------------------------------------------

def test_every_string_the_module_shows_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    from shared.passage_stages import TOOLTIPS
    tree = ast.parse(inspect.getsource(ps))
    strings = {n.args[0].value for n in ast.walk(tree)
               if isinstance(n, ast.Call) and getattr(n.func, 'id', None) == 'tr'
               and n.args and isinstance(n.args[0], ast.Constant)}
    assert len(strings) >= 15
    missing = sorted(s for s in strings | set(TOOLTIPS.values()) if s not in TRANSLATIONS)
    assert not missing
    assert ps.TOOLTIP == TOOLTIPS['very_short']
    assert TRANSLATIONS['Also very short passages'] == 'גם קטעים קצרים מאוד'
    assert TRANSLATIONS['Found only in very short passages'] == 'נמצאו רק בקטעים קצרים מאוד'


# -- wiring --------------------------------------------------------------------

def _page_source():
    import web.pages.parallels as pp
    return inspect.getsource(pp.create_parallels_page)


def test_the_page_captures_the_seed_before_compacting_its_rows():
    src = _page_source()
    capture = src.index('parallels_stages.capture(p_state, result_data if captured_passage_mode')
    assert capture < src.index('compact_parallels_result_rows(main_results)')
    assert src.index("result_data = None", src.index("result_data.get('worker_error')")) < capture


def test_the_page_runs_the_second_search_after_the_first_and_its_witnesses():
    src = _page_source()
    call = 'await parallels_stages.run_extra(p_state, _witness_order(), _rerender_with_exclusions)'
    assert src.count(call) == 2
    seed = src.index('await _search_pending_witnesses()', src.index('if captured_passage_mode:\n'
                                                                   '                p_state.witness_rows'))
    assert src.index(call, seed) - seed < 200, 'after the seed path dispatches its witnesses'
    pending = src.index('async def _search_pending_witnesses(')
    persist = src.index('_persist_witness_state()', pending)
    assert src.index(call, pending) > persist, 'after a witness run has been fused and drawn'


def test_the_page_draws_the_group_and_the_evidence():
    import web.pages.parallels as pp
    src = _page_source()
    render = src[src.index('def render_results('):src.index('def create_manuscript_group(')]
    assert 'parallels_stages.render_group(' in render
    assert 'not parallels_stages.holds(p_state)' in render, (
        'an empty first list must still draw when the second search found something')
    group = src[src.index('def create_manuscript_group('):src.index('def create_parallel_item(')]
    assert 'parallels_stages.evidence_slot(p_state, sys_id,' in group
    assert pp.parallels_stages is ps


# -- downloads -------------------------------------------------------------------

def _published(monkeypatch):
    calls = []
    monkeypatch.setattr('web.export_state.set_parallels_stage_groups',
                        lambda fingerprint, groups: calls.append((fingerprint, groups)) or True)
    return calls


def _stages(status='complete'):
    return {'status': status, 'evidence': {
        MS_A: [_row(MS_A, 7, stage_bucket='main'), _row(MS_A, 8, stage_bucket='filtered')],
        MS_B: [_row(MS_B, 2, stage_bucket='main')],   # not on the downloaded list
        MS_C: [_row(MS_C, 2, stage_bucket='main')]}}  # excluded


def test_publish_puts_the_group_and_the_listed_evidence_into_the_downloads(monkeypatch):
    calls = _published(monkeypatch)
    p = _state()
    p.search_fingerprint = 'fp-1'
    p.results, p.filtered_results = [_row(MS_A)], [_row(MS_C)]
    p.excluded_manuscript_ids = {MS_C}
    run = ps.StageRun('very_short', 'text', _result())
    main = {'k2': {'items': [_row(MS_B, 2)]}, 'k1': {'items': [_row(MS_B, 1)]}}
    ps._publish(p, run, _stages(), main, {}, sorted)
    (fingerprint, groups), = calls
    assert fingerprint == 'fp-1' and groups['status'] == 'complete'
    assert [r['raw_header'] for r in groups['main']] == [f'IE{MS_B}_1', f'IE{MS_B}_2'], 'page order'
    assert [r['raw_header'] for r in groups['evidence']] == [f'IE{MS_A}_7']
    assert [r['raw_header'] for r in groups['evidence_filtered']] == [f'IE{MS_A}_8']


def test_with_the_marked_words_filter_on_the_downloads_take_the_evidence_shown(monkeypatch):
    """`_fill` draws a listed manuscript's further passages through the
    filter; the downloads take the same ones, in both buckets."""
    from web.pages import parallels_cues
    calls = _published(monkeypatch)
    p = _state()
    p.search_fingerprint = 'fp-1'
    p.results = [_row(MS_A)]
    word = [{'cue': 'x', 'ms': 'a *x* b', 'src': 'c *x* d'}]
    stages = {'status': 'complete', 'evidence': {MS_A: [
        _row(MS_A, 7, stage_bucket='main', cue_hits=word), _row(MS_A, 8, stage_bucket='main', cue_hits=[]),
        _row(MS_A, 9, stage_bucket='filtered', cue_hits=word), _row(MS_A, 10, stage_bucket='filtered')]}}
    run = ps.StageRun('very_short', 'text', _result())
    ps._publish(p, run, stages, {}, {}, sorted)
    assert len(calls[-1][1]['evidence']) == 2, 'the filter is off: every passage'
    parallels_cues.set_only(p, True)
    ps._publish(p, run, stages, {}, {}, sorted)
    groups = calls[-1][1]
    assert [r['raw_header'] for r in groups['evidence']] == [f'IE{MS_A}_7']
    assert [r['raw_header'] for r in groups['evidence_filtered']] == [f'IE{MS_A}_9']


@pytest.mark.parametrize('why', ['partial merge', 'failed', 'stopped'])
def test_an_unfinished_group_is_published_as_partial(monkeypatch, why):
    calls = _published(monkeypatch)
    run = ps.StageRun('very_short', 'text', _result())
    run.failed = {'w2': 'error'} if why == 'failed' else {}
    run.stopped = why == 'stopped'
    ps._publish(_state(), run, _stages('partial' if why == 'partial merge' else 'complete'),
                {}, {}, sorted)
    assert calls[0][1]['status'] == 'partial'


def test_publish_again_repeats_the_last_drawn_group_only():
    p = _state()
    ps.publish_again(p)                       # no staged run: nothing
    p.stage_run = ps.StageRun('very_short', 'text', _result())
    ps.publish_again(p)                       # nothing drawn yet: nothing
    seen = []
    p.stage_run.publish = lambda: seen.append(1)
    ps.publish_again(p)
    assert seen == [1]


def test_the_group_drawn_is_what_the_downloads_get():
    src = inspect.getsource(ps.render_group)
    redraw = src[src.index('def redraw():'):]
    assert redraw.index('run.publish = None') < redraw.index("if stages['status'] == 'not_run'")
    assert redraw.index('_shown(p_state') < redraw.index('run.publish()') < redraw.index('_draw_group(')


def test_the_page_puts_the_group_back_after_republishing_its_downloads():
    src = _page_source()
    body = src[src.index('def _refresh_export_payload('):src.index('def _persist_witness_state(')]
    assert body.index('set_parallels_export(') < body.index('parallels_stages.publish_again(p_state)')
