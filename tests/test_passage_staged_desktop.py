"""The second search of a staged passage length in the desktop Composition
Search (desktop/passage_staged.py): the searcher that runs both, the merge
after a run, the cache, and the window's wiring.

The merge rules themselves are tested in tests/test_passage_stages.py; the
two tree groups on real widgets in tests/test_passage_staged_gui.py.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from desktop import passage_staged as ps
from desktop import passage_witnesses as pw
from shared.passage_witness_source import WITNESS_SEED_ID
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

ROOT = Path(__file__).resolve().parents[1]

MS_A = '990000000010205171'
MS_B = '990000000020205171'
MS_C = '990000000030205171'


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(ps, 'tr', lambda text: text)


def _row(ms, page=1, score=40.0, windows=((0, 30),), **more):
    return {'raw_header': f'IE{ms}_{page}', 'score': score, 'text': 'x',
            'page_windows': tuple(windows), **more}


def _result(main=(), filtered=(), **more):
    return {'main': list(main), 'filtered': list(filtered), **more}


class _Fake:
    """A searcher answering from a table: text -> result (or an exception)."""

    def __init__(self, answers):
        self.answers = answers
        self.calls = []
        self.marker = 'first'

    def search_composition_logic(self, text, *args, **kwargs):
        self.calls.append((text, args, kwargs))
        answer = self.answers[text]
        if isinstance(answer, Exception):
            raise answer
        return answer


def _group(rows):
    out = {}
    for row in rows:
        ms = CORPUS_SYS_ID_RE.search(row['raw_header']).group(1)
        out.setdefault(ms, []).append(row)
    return [{'sys_id': ms, 'rows': rs} for ms, rs in out.items()]


class _Win:
    def __init__(self, proxy=None, entries=(), rows=None):
        self.comp_thread = SimpleNamespace(searcher=proxy)
        self.searcher = SimpleNamespace(group_pages_by_manuscript=_group)
        self.comp_summary_text = 'Completed'
        self.formats = []
        self.comp_progress = SimpleNamespace(setFormat=self.formats.append)
        self._state = pw.WitnessSet()
        self._state.entries = list(entries)
        self._state.rows = dict(rows or {})
        self.refreshed = 0

    def _comp_witness_state(self):
        return self._state

    def _comp_witness_roster(self):
        labels = pw.labels(self._state, 'Your text')
        return [(wid, labels.get(wid, '')) for wid in pw.order(self._state)]

    def _comp_witness_cache_key(self, *parts):
        return parts

    def _refresh_witness_panel(self):
        self.refreshed += 1


def _staged(first_answers, second_answers, seed='seed text'):
    return ps.StagedSearcher(_Fake(first_answers), _Fake(second_answers),
                             'very_short', seed, {})


# -- the staged searcher ---------------------------------------------------------

def test_the_staged_searcher_runs_both_and_answers_with_the_first():
    first = _result([_row(MS_A)])
    second = _result([_row(MS_B)])
    proxy = _staged({'t': first}, {'t': second})
    got = proxy.search_composition_logic('t', filter_text='f', corpus_scope='genizah')
    assert got is first
    assert proxy.by_text == {'t': second}
    assert proxy.second.calls == [('t', (), {'filter_text': 'f', 'corpus_scope': 'genizah'})], (
        'the second search must get the same arguments as the first')
    assert proxy.marker == 'first', 'anything else is the first searcher\'s'


def test_a_stopped_first_search_runs_no_second():
    proxy = _staged({'t': _result(partial=True)}, {'t': _result([_row(MS_B)])})
    proxy.search_composition_logic('t')
    assert proxy.second.calls == [] and proxy.by_text == {}


def test_a_failing_second_search_leaves_the_first_list_and_is_counted():
    first = _result([_row(MS_A)])
    proxy = _staged({'t': first}, {'t': RuntimeError('boom')})
    assert proxy.search_composition_logic('t') is first
    assert proxy.failed == {'t'} and proxy.by_text == {}


# -- wrap ---------------------------------------------------------------------------

def test_an_ordinary_length_keeps_its_searcher_and_forgets_the_last_groups():
    win = _Win()
    win.comp_stage, win.comp_stage_added, win.comp_stage_evidence = {}, [1], [2]
    win.comp_stage_filtered, win.comp_stage_evidence_filtered = [3], [4]
    searcher = object()
    assert ps.wrap(win, searcher, None, 'widest-40', 'short', 'normal', 'genizah', 's') is searcher
    assert (win.comp_stage, win.comp_stage_added, win.comp_stage_evidence) == (None, [], [])
    assert win.comp_stage_filtered == [] and win.comp_stage_evidence_filtered == []
    assert not ps.has_rows(win)


def test_a_filtered_manuscript_only_the_second_search_found_is_a_row_to_show():
    from types import SimpleNamespace
    assert ps.has_rows(SimpleNamespace(comp_stage_filtered=[{'sys_id': MS_C}]))
    assert ps.has_rows(SimpleNamespace(comp_stage_evidence_filtered=[{'sys_id': MS_C}]))


def test_a_staged_length_builds_its_second_search_at_stage_1(monkeypatch):
    from desktop import passage_local
    built = []
    monkeypatch.setattr(passage_local, 'ScopedPassageSearcher',
                        lambda *a, **k: built.append((a, k)) or 'second')
    win = _Win()
    first = object()
    proxy = ps.wrap(win, first, 'engine', 'widest-40', 'very_short', 'deep', 'all', 'seed')
    assert isinstance(proxy, ps.StagedSearcher)
    assert proxy.first is first and proxy.second == 'second'
    assert proxy.length == 'very_short' and proxy.seed_text == 'seed'
    assert built == [(('engine', 'widest-40', 'very_short', 'deep'),
                      {'render_cap': pw.DESKTOP_GROUP_CAP, 'stage': 1})]


def test_the_second_results_are_kept_under_the_witness_cache_key(monkeypatch):
    from desktop import passage_local
    monkeypatch.setattr(passage_local, 'ScopedPassageSearcher', lambda *a, **k: None)
    win = _Win()
    a = ps.wrap(win, None, None, 'w', 'very_short', 'd', 'genizah', 'seed')
    a.by_text['seed'] = _result()
    b = ps.wrap(win, None, None, 'w', 'very_short', 'd', 'genizah', 'seed')
    assert b.by_text is a.by_text, 'same settings: the cached first rows need these'
    c = ps.wrap(win, None, None, 'w', 'very_short', 'deep', 'genizah', 'seed')
    assert c.by_text == {} and c.by_text is not a.by_text


def test_a_cached_witness_whose_second_search_did_not_finish_is_searched_again(monkeypatch):
    """Same settings again: the window reuses its witnesses' first rows and
    does not search them, so a stopped or failed second search would stay
    stopped for good."""
    from desktop import passage_local
    monkeypatch.setattr(passage_local, 'ScopedPassageSearcher', lambda *a, **k: None)
    done = pw.WitnessEntry(id='w1', label='One', text='one', status=pw.STATUS_SEARCHED)
    stopped = pw.WitnessEntry(id='w2', label='Two', text='two', status=pw.STATUS_SEARCHED)
    failed = pw.WitnessEntry(id='w3', label='Three', text='three', status=pw.STATUS_SEARCHED)
    win = _Win(entries=[done, stopped, failed],
               rows={WITNESS_SEED_ID: [], 'w1': [], 'w2': [], 'w3': []})
    win._state.filtered = {'w2': []}
    proxy = ps.wrap(win, None, None, 'w', 'very_short', 'd', 'genizah', 'seed')
    proxy.by_text.update({'seed': _result(), 'one': _result(), 'two': _result(partial=True)})

    proxy = ps.wrap(win, None, None, 'w', 'very_short', 'd', 'genizah', 'seed')
    assert set(win._state.rows) == {WITNESS_SEED_ID, 'w1'}
    assert 'w2' not in win._state.filtered
    assert [e.status for e in (done, stopped, failed)] == [
        pw.STATUS_SEARCHED, pw.STATUS_PENDING, pw.STATUS_PENDING]
    assert set(proxy.by_text) == {'seed', 'one'}
    assert win.refreshed == 1


# -- absorb -------------------------------------------------------------------------

def test_absorb_single_text_splits_new_manuscripts_from_further_evidence():
    reference = _result([_row(MS_A, 1, windows=((0, 30),))])
    extra = _result([_row(MS_A, 1, windows=((0, 30),)),        # same passage: dropped
                     _row(MS_A, 2),                            # another page: evidence
                     _row(MS_B)],                              # new manuscript
                    [_row(MS_C)])                              # new, filtered
    proxy = _staged({'seed text': reference}, {'seed text': extra})
    proxy.search_composition_logic('seed text')
    win = _Win(proxy)
    ps.absorb(win, reference)
    assert win.comp_stage['status'] == 'complete'
    assert win.comp_stage['manuscripts'] == 1, 'only main-list manuscripts are counted'
    assert [g['sys_id'] for g in win.comp_stage_added] == [MS_B]
    assert [g['sys_id'] for g in win.comp_stage_filtered] == [MS_C], 'filtered: a group apart'
    assert [g['sys_id'] for g in win.comp_stage_evidence] == [MS_A]
    assert [r['raw_header'] for r in win.comp_stage_evidence[0]['rows']] == [f'IE{MS_A}_2']
    assert win.comp_summary_text == 'Completed — Found only in very short passages: 1'
    assert win.formats == [win.comp_summary_text]
    assert ps.has_rows(win)


def test_absorb_keeps_further_pages_the_second_search_filtered_apart():
    """A further page in a listed manuscript that the second search put in
    its filtered bucket (a quoted text) is not shown among the unmarked
    further passages: it has a group of its own."""
    reference = _result([_row(MS_A, 1, windows=((0, 30),))])
    extra = _result([_row(MS_A, 1, windows=((0, 30),)), _row(MS_A, 2)],
                    [_row(MS_A, 3, filter_reason='source_text')])
    proxy = _staged({'seed text': reference}, {'seed text': extra})
    proxy.search_composition_logic('seed text')
    win = _Win(proxy)
    ps.absorb(win, reference)
    assert [r['raw_header'] for g in win.comp_stage_evidence for r in g['rows']] == [
        f'IE{MS_A}_2']
    assert [r['raw_header'] for g in win.comp_stage_evidence_filtered for r in g['rows']] == [
        f'IE{MS_A}_3']
    assert win.comp_stage_evidence_filtered[0]['rows'][0]['filter_reason'] == 'source_text'
    assert win.comp_stage['manuscripts'] == 0
    assert ps.has_rows(win)


def test_absorb_compares_against_every_witness_that_found_a_passage():
    """Two witnesses found the same page's two passages in the first search.
    In the second the other witness wins the row: neither passage is new."""
    seed_ref = _row(MS_A, windows=((0, 30),), score=50.0)
    w1_ref = _row(MS_A, windows=((100, 130),), score=40.0)
    from shared.passage_fusion import fuse_witness_buckets
    entry = pw.WitnessEntry(id='w1', label='Other', text='other text',
                            status=pw.STATUS_SEARCHED)
    win = _Win(entries=[entry])
    roster = win._comp_witness_roster()
    main, filtered = fuse_witness_buckets(
        [(WITNESS_SEED_ID, [seed_ref], []), ('w1', [w1_ref], [])], dict(roster))
    assert main[0]['page_windows'] == ((0, 30),)
    reference = {'main': main, 'filtered': filtered, 'witness_rows': {}}
    win._state.rows = {WITNESS_SEED_ID: [seed_ref], 'w1': [w1_ref]}

    proxy = ps.StagedSearcher(None, None, 'very_short', 'seed text', {
        'seed text': _result([_row(MS_A, windows=((0, 30),), score=10.0)]),
        'other text': _result([_row(MS_A, windows=((100, 130),), score=90.0), _row(MS_B)])})
    win.comp_thread.searcher = proxy
    ps.absorb(win, reference)
    assert win.comp_stage['status'] == 'complete'
    assert win.comp_stage_evidence == []
    assert [g['sys_id'] for g in win.comp_stage_added] == [MS_B]


def test_absorb_a_witness_without_a_second_result_makes_the_group_incomplete():
    entry = pw.WitnessEntry(id='w1', label='Other', text='other text',
                            status=pw.STATUS_SEARCHED)
    win = _Win(entries=[entry], rows={WITNESS_SEED_ID: [], 'w1': []})
    proxy = ps.StagedSearcher(None, None, 'very_short', 'seed text',
                              {'seed text': _result([_row(MS_B)])})
    win.comp_thread.searcher = proxy
    ps.absorb(win, {'main': [_row(MS_A)], 'filtered': [], 'witness_rows': {}})
    assert win.comp_stage['status'] == 'partial'
    assert 'The search for very short passages was stopped; this group is incomplete.' in win.comp_summary_text


def test_absorb_names_a_failed_second_search():
    proxy = _staged({'seed text': _result([_row(MS_A)])}, {'seed text': RuntimeError('x')})
    proxy.search_composition_logic('seed text')
    win = _Win(proxy)
    ps.absorb(win, _result([_row(MS_A)]))
    assert win.comp_stage['status'] == 'not_run'
    assert win.comp_summary_text == (
        'Completed — The search for very short passages failed; this group is incomplete.')


def test_absorb_after_a_stopped_first_search_says_the_second_did_not_run():
    proxy = _staged({}, {})
    proxy.by_text['seed text'] = _result([_row(MS_B)])   # from an earlier run
    win = _Win(proxy)
    ps.absorb(win, _result([_row(MS_A)], partial=True))
    assert win.comp_stage['status'] == 'not_run'
    assert win.comp_stage_added == [] and not ps.has_rows(win)
    assert win.comp_summary_text.endswith(
        'Very short passages were not searched: the first search did not finish.')


def test_absorb_leaves_an_unstaged_run_alone():
    win = _Win(object())
    win.comp_stage, win.comp_stage_added, win.comp_stage_evidence = {}, [1], [2]
    ps.absorb(win, _result([_row(MS_A)]))
    assert (win.comp_stage, win.comp_stage_added, win.comp_stage_evidence) == (None, [], [])
    assert win.comp_summary_text == 'Completed'


def test_absorb_does_not_merge_against_a_capped_first_list():
    proxy = _staged({}, {})
    proxy.by_text['seed text'] = _result([_row(MS_B)])
    win = _Win(proxy)
    ps.absorb(win, _result([_row(MS_A)], truncated_to_200=True))
    assert win.comp_stage is None and not ps.has_rows(win)


# -- conditions ---------------------------------------------------------------------

def test_conditions_are_refused_only_with_a_staged_length(monkeypatch):
    from PyQt6 import QtWidgets
    warned = []
    monkeypatch.setattr(QtWidgets.QMessageBox, 'warning',
                        staticmethod(lambda *a: warned.append(a)))
    assert ps.refuse_conditions(None, 'short') is False and warned == []
    assert ps.refuse_conditions(None, 'very_short') is True
    assert len(warned) == 1 and 'Also very short passages' in warned[0][2]


# -- the searchers it builds ---------------------------------------------------------

def test_the_scoped_searcher_passes_its_stage_to_both_indexes(monkeypatch):
    from desktop import passage_local
    seen = []
    monkeypatch.setattr(passage_local.passage_lifecycle, 'get_passage_searcher',
                        lambda *a, **k: seen.append(k) or None)
    s = passage_local.ScopedPassageSearcher('engine', 'w', 'very_short', 'd', stage=1)
    s._genizah()
    s._local(object())
    assert [k['stage'] for k in seen] == [1, 1]
    assert passage_local.ScopedPassageSearcher('engine', 'w', 'short', 'd')._stage == 0


def test_an_ordinary_length_has_no_second_search():
    from desktop import passage_lifecycle as pl
    with pytest.raises(ValueError):
        pl.get_passage_searcher(None, length='short', stage=1)
    assert pl.get_passage_searcher(None, length='very_short', stage=1)._stage == 1


# -- texts ----------------------------------------------------------------------------

def test_every_desktop_string_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    src = (ROOT / 'desktop' / 'passage_staged.py').read_text(encoding='utf-8')
    strings = {node.args[0].value for node in ast.walk(ast.parse(src))
               if isinstance(node, ast.Call) and getattr(node.func, 'id', None) == 'tr'
               and node.args and isinstance(node.args[0], ast.Constant)}
    strings |= {ps.TOOLTIP, 'Also very short passages', 'Found only in very short passages group',
                'Further very short passages group'}
    assert len(strings) > 10
    assert sorted(s for s in strings if s not in TRANSLATIONS) == []


# -- the window's wiring ---------------------------------------------------------------

def _methods():
    src = (ROOT / 'genizah_app.py').read_text(encoding='utf-8')
    out = {}
    for m in re.finditer(r'\n    def (\w+)\(', src):
        out.setdefault(m.group(1), m.start())
    starts = sorted(out.values()) + [len(src)]
    return {name: src[at:starts[starts.index(at) + 1]] for name, at in out.items()}, src


def _only_staged_window(staged_rows):
    from types import SimpleNamespace
    drawn = []
    win = SimpleNamespace(
        is_comp_running=False, comp_has_grouped_results=False, comp_raw_items=[],
        comp_raw_filtered=[], comp_grouped_main={}, comp_grouped_appendix={},
        comp_grouped_summary={}, comp_grouped_filtered_main={},
        comp_grouped_filtered_appendix={}, comp_grouped_filtered_summary={},
        comp_stage_added=list(staged_rows), comp_stage_evidence=[],
        comp_sort_mode='score', comp_sort_reverse=True,
        chk_comp_flat=SimpleNamespace(isChecked=lambda: True),
        comp_tree=SimpleNamespace(header=lambda: SimpleNamespace(setSortIndicator=lambda *a: None)),
        _has_comp_results=lambda: False, _comp_sort_mode_for_column=lambda section: 'shelfmark',
        display_comp_results=lambda *a: drawn.append(a))
    return win, drawn


@pytest.mark.parametrize('staged_rows, redraws', [([{'sys_id': '99'}], 1), ([], 0)])
def test_a_result_only_the_very_short_search_found_follows_the_view_and_the_sort(
        staged_rows, redraws):
    """A 20-27-letter text finds nothing at 28 letters and can find rows at
    20: the first list is empty and the staged group is all there is. Its view
    change and its sort redraw it; with nothing at all they do nothing."""
    import genizah_app
    win, drawn = _only_staged_window(staged_rows)
    genizah_app.GenizahGUI.on_comp_display_mode_changed(win, True)
    assert len(drawn) == redraws
    win, drawn = _only_staged_window(staged_rows)
    genizah_app.GenizahGUI.on_comp_header_clicked(win, 2)
    assert len(drawn) == redraws


def test_the_window_calls_each_hook_where_it_belongs():
    methods, src = _methods()
    run = methods['run_composition']
    assert run.index('passage_local.ScopedPassageSearcher(') < run.index(
        '_comp_searcher = passage_staged.wrap(self, _comp_searcher,') < run.index(
        'passage_witnesses.invalidate_cache('), (
        'wrap the letter-level searcher, before the witness cache is checked')
    done = methods['on_comp_scan_finished']
    assert done.index('self._absorb_witness_result(result_obj)') < done.index(
        'passage_staged.absorb(self, result_obj)') < done.index(
        'not passage_staged.has_rows(self)')
    assert 'passage_staged.refuse_conditions(self, length)' in methods['_comp_compound_gate']
    for name in ('_clear_compound_results', '_reset_composition'):
        assert 'passage_staged.clear(self)' in methods[name], name
    display = methods['display_comp_results']
    draw = 'passage_staged.add_groups(self, add_manuscript_node, make_checkable)'
    assert display.count(draw) == 2, 'the flat view and the grouped view'
    flat = display.index('if self.chk_comp_flat.isChecked():')
    assert flat < display.index(draw) < display.index('_start_batched_tree_load(root, visible_flat)')
    assert display.index('self._add_compound_groups(') < display.rindex(draw)
    assert "('very_short', tr(\"Also very short passages\"))" in src
    assert '+ " " + tr(passage_staged.TOOLTIP)' in src


@pytest.mark.parametrize('category, subgroup, expected', [
    ('stage_added', 'Filtered', ('source_text',)),
    ('stage_evidence', 'Filtered', ('source_text',)),
    ('stage_evidence', None, ()),
    ('main', None, ()),
])
def test_the_viewer_says_why_a_staged_filtered_page_was_filtered(category, subgroup, expected):
    """The Manuscript Viewer entry of a page in a staged Filtered subgroup
    carries its filter reason, as one in the Filtered group does."""
    import genizah_app
    from desktop import comp_view_filter as cvf
    gui = genizah_app.GenizahGUI
    cat = {'stage_added': cvf.CATEGORY_STAGE_ADDED, 'stage_evidence': cvf.CATEGORY_STAGE_EVIDENCE,
           'main': cvf.CATEGORY_MAIN}[category]
    win = SimpleNamespace(_COMP_CATEGORY_LABELS=gui._COMP_CATEGORY_LABELS,
                          _get_meta_for_header=lambda h: (MS_A, '3', 'shelf', 'title'),
                          _comp_item_is_local=lambda it: False,
                          _compound_viewer_fields=lambda ms: {})
    page = _row(MS_A, 3, filter_reason='source_text')
    group = SimpleNamespace(category=cat, subgroup=subgroup)
    entry = gui._comp_viewer_entry(win, group, {'sys_id': MS_A, 'pages': [page]}, page)
    assert entry['category']['reasons'] == expected
