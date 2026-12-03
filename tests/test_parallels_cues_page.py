"""Marked words on the Parallels page (web/pages/parallels_cues.py): the
filter's state, which rows it keeps, where the page and the very-short group
call it, and that the stored rows keep the words found.

Finding the words is tested in tests/test_passage_cues.py; drawing, in the
render-smoke test of the same name.
"""
from __future__ import annotations

import ast
import inspect
from types import SimpleNamespace

from web.pages import parallels_cues as pc

MS_A = '990000000010205171'
MS_B = '990000000020205171'


def _row(ms, page=1, words=None):
    row = {'raw_header': f'IE{ms}_{page}', 'score': 30.0}
    if words is not None:
        row['cue_hits'] = [{'cue': w, 'ms': f'x *{w}* y', 'src': f'a *{w}* b'} for w in words]
    return row


def _state(fingerprint='fp-1'):
    return SimpleNamespace(search_fingerprint=fingerprint)


def test_only_rows_from_a_search_with_marked_words_are_checked():
    assert not pc.checked([_row(MS_A), _row(MS_B)])
    assert pc.checked([_row(MS_A), _row(MS_B, words=[])])


def test_the_filter_is_off_until_turned_on_and_off_for_a_new_search():
    p = _state()
    assert not pc.only(p)
    pc.set_only(p, True)
    assert pc.only(p)
    p.search_fingerprint = 'fp-2'          # another search on the page
    assert not pc.only(p)
    pc.set_only(p, True)
    pc.set_only(p, False)
    assert not pc.only(p)


def test_keep_holds_the_rows_with_a_word_found_in_their_order():
    rows = [_row(MS_A, 1, ['אחת']), _row(MS_B, 1, []), _row(MS_A, 2, ['שתיים']), _row(MS_B, 2)]
    p = _state()
    assert pc.keep(p, rows) == rows
    pc.set_only(p, True)
    assert pc.keep(p, rows) == [rows[0], rows[2]]
    assert pc.keep(p, None) == []


def test_the_bar_leaves_rows_alone_when_no_word_was_marked():
    p = _state()
    pc.set_only(p, True)
    results, filtered = [_row(MS_A)], [_row(MS_B)]
    assert pc.bar(p, container=None, results=results, filtered=filtered, rerender=None) == (
        results, filtered)


def test_the_count_is_of_the_main_list_as_the_header_counts_it(monkeypatch):
    shown = []

    class _Ui:
        def __getattr__(self, name):
            def make(*args, **kwargs):
                if name == 'label':
                    shown.append(args[0])
                return self
            return make

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(pc, 'ui', _Ui())
    results = [_row(MS_A, 1, ['אחת']), _row(MS_A, 2, []), _row(MS_B, 1, [])]
    filtered = [_row('990000000030205171', 1, ['אחת'])]
    pc.bar(_state(), _Ui(), results, filtered, rerender=None)
    assert pc.tr('{n} of {m} manuscripts').format(n=1, m=2) in shown


def test_marked_word_html_escapes_the_text_and_marks_the_word():
    html = pc._marked_html('a <b> *מילה* c\nd')
    assert html == 'a &lt;b&gt; <span class="highlight-cue">מילה</span> c d'


def test_every_string_the_module_shows_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    tree = ast.parse(inspect.getsource(pc))
    strings = {n.args[0].value for n in ast.walk(tree)
               if isinstance(n, ast.Call) and getattr(n.func, 'id', None) == 'tr'
               and n.args and isinstance(n.args[0], ast.Constant)}
    strings |= {pc.FILTER_LABEL, pc.HINT}
    assert len(strings) >= 6
    assert not sorted(s for s in strings if s not in TRANSLATIONS)
    assert TRANSLATIONS[pc.FILTER_LABEL] == 'הצג רק מקבילות שלידן נמצאה מילת זיהוי'


# -- wiring --------------------------------------------------------------------

def _page_source():
    import web.pages.parallels as pp
    return inspect.getsource(pp.create_parallels_page)


def test_every_letter_level_search_of_the_page_asks_for_marked_words():
    import web.pages.parallels_stages as ps
    src = _page_source()
    seed = src[src.index('def _run_passage_search_sync('):src.index('if captured_passage_mode:\n')]
    assert 'mark_cues=True' in seed
    witness = src[src.index("ctx = p_state.last_passage_ctx or {}"):]
    witness = witness[:witness.index('run_research_call(_sync)')]
    assert "mark_cues=entry.get('kind') != 'manuscript'" in witness, (
        'a promoted manuscript is a transcription: never parsed for marked words')
    assert 'mark_cues=mark_cues' in inspect.getsource(ps._search_one)
    assert "mark_cues=wid not in manuscripts" in inspect.getsource(ps.run_extra)


def test_the_results_draw_the_bar_before_deciding_they_are_empty():
    src = _page_source()
    render = src[src.index('def render_results('):src.index('def create_manuscript_group(')]
    bar = render.index('parallels_cues.bar(p_state, results_container, results, filtered_results,')
    assert render.index('results_container.clear()') < bar < render.index('show_empty_state()')
    assert 'and not parallels_cues.only(p_state)' in render, (
        'a filter that leaves nothing says so; it is not "No parallels found"')


def test_a_parallel_draws_its_badge_and_its_words():
    src = _page_source()
    item = src[src.index('def create_parallel_item('):]
    assert item.index('parallels_cues.badge(item)') < item.index('# Expanded content')
    assert item.index('ui.html(ms_text_html') < item.index('parallels_cues.block(item)') < item.index(
        '# Action buttons')


def test_the_hint_is_in_the_source_box_with_letter_level_search_only():
    box = SimpleNamespace(props={})
    pc.set_placeholder(box, True)
    assert box.props['placeholder'] == pc.tr('Paste your Hebrew text here...') + '\n\n' + pc.tr(pc.HINT)
    pc.set_placeholder(box, False)
    assert box.props['placeholder'] == pc.tr('Paste your Hebrew text here...')
    src = _page_source()
    switch = src[src.index('def on_passage_mode_change():'):src.index('letter_options_col.set_visibility(True)')]
    assert 'parallels_cues.set_placeholder(text_input, _letter_level_selected())' in switch
    assert 'parallels_cues.hint' not in src, 'no label of its own among the options'


def test_the_very_short_group_and_its_evidence_follow_the_filter(monkeypatch):
    import web.pages.parallels_stages as ps
    p = SimpleNamespace(search_fingerprint='fp', excluded_manuscript_ids=set())
    pc.set_only(p, True)
    monkeypatch.setattr(ps, '_group', lambda rows, groups: groups.update(
        {r['raw_header']: {'sys_id': None, 'items': [r]} for r in rows}))
    stages = {'main': [_row(MS_A, 1, ['אחת']), _row(MS_B, 1, [])], 'filtered': [_row(MS_B, 2, ['x'])]}
    main, filtered = ps._shown(p, stages, lambda m, f: (m, f))
    assert list(main) == [f'IE{MS_A}_1'] and list(filtered) == [f'IE{MS_B}_2']
    assert 'parallels_cues.keep(p_state, evidence)' in inspect.getsource(ps._fill)


# -- a marked word found only in a very short passage ----------------------------

MS_C = '990000000030205171'


class _QuietUi:
    """Stands in for nicegui.ui in the bar: records the labels shown."""

    def __init__(self):
        self.shown = []

    def __getattr__(self, name):
        def make(*args, **kwargs):
            if name == 'label':
                self.shown.append(args[0])
            return self
        return make

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _staged(p, evidence):
    """`p` after a staged search whose last merge holds `evidence`
    (manuscript -> very short passages drawn under it)."""
    p.stage_run = SimpleNamespace(merged={'stages': {'evidence': evidence}})
    return p


def test_a_manuscript_marked_only_in_a_very_short_passage_keeps_its_best_row(monkeypatch):
    quiet = _QuietUi()
    monkeypatch.setattr(pc, 'ui', quiet)
    weak, best = dict(_row(MS_A, 1, []), score=30.0), dict(_row(MS_A, 2, []), score=50.0)
    own = _row(MS_B, 1, ['אחת'])
    plain = _row(MS_C, 1, [])
    results = [weak, best, own, plain]
    p = _staged(_state(), {MS_A: [_row(MS_A, 3, ['אחת'])], MS_C: [_row(MS_C, 2, [])]})
    assert pc.bar(p, quiet, results, [], rerender=None) == (results, [])   # the filter is off
    pc.set_only(p, True)
    shown, _filtered = pc.bar(p, quiet, results, [], rerender=None)
    assert shown == [best, own], 'MS_A is listed for its passage, by its best row; MS_C is not'
    assert pc.tr('{n} of {m} manuscripts').format(n=2, m=3) in quiet.shown


def test_a_manuscript_with_its_own_marked_word_keeps_only_those_rows():
    p = _staged(_state(), {MS_A: [_row(MS_A, 3, ['אחת'])]})
    pc.set_only(p, True)
    rows = [_row(MS_A, 1, []), _row(MS_A, 2, ['שתיים'])]
    assert pc._listed(p, rows, pc.marked_by_evidence(p)) == [rows[1]]


def test_the_list_is_drawn_again_when_the_very_short_passages_change_what_it_holds():
    p = _staged(_state(), {})
    assert not pc.stale(p), 'no bar drawn, nothing to redraw'
    p.cue_marked_drawn = pc.marked_by_evidence(p)
    assert not pc.stale(p)
    p.stage_run.merged['stages']['evidence'] = {MS_A: [_row(MS_A, 3, ['אחת'])]}
    assert pc.stale(p), 'the count changed, even with the filter off'
    pc.set_only(p, True)
    assert pc.stale(p)


def test_the_bar_merges_for_the_witnesses_as_they_are_now(monkeypatch):
    """The bar is drawn before the staged group merges: after a witness is
    removed it would otherwise read the merge from before."""
    quiet = _QuietUi()
    monkeypatch.setattr(pc, 'ui', quiet)
    p = _staged(_state(), {})
    fresh = {'stages': {'evidence': {MS_A: [_row(MS_A, 3, ['אחת'])]}}}

    def remerge():
        p.stage_run.merged = fresh
        return fresh
    p.stage_run.remerge = remerge
    pc.set_only(p, True)
    row = _row(MS_A, 1, [])
    assert pc.bar(p, quiet, [row], [], rerender=None)[0] == [row]
    assert p.cue_marked_drawn == frozenset({MS_A})


def _only_staged(added):
    """A staged search whose first list is empty and whose second found
    `added`: the page draws its results, the bar first."""
    p = _state()
    p.stage_run = SimpleNamespace(merged={'stages': {'main': added, 'filtered': [], 'evidence': {}}})
    return p


def test_a_list_only_the_very_short_search_filled_has_the_bar(monkeypatch):
    quiet = _QuietUi()
    monkeypatch.setattr(pc, 'ui', quiet)
    p = _only_staged([_row(MS_A, 1, ['אחת']), _row(MS_B, 1, [])])
    pc.set_only(p, True)
    assert pc.bar(p, quiet, [], [], rerender=None) == ([], [])
    assert p.cue_marked_drawn == frozenset(), 'drawn'
    assert pc.tr('{n} of {m} manuscripts').format(n=0, m=0) not in quiet.shown, (
        'no count of an empty first list')
    assert pc.tr('No manuscript in this list has a marked word beside its parallel.') not in quiet.shown
    quiet.shown.clear()
    p = _only_staged([_row(MS_B, 1, [])])
    pc.set_only(p, True)
    pc.bar(p, quiet, [], [], rerender=None)
    assert pc.tr('No manuscript in this list has a marked word beside its parallel.') in quiet.shown
    p = _only_staged([_row(MS_B, 1)])
    pc.bar(p, quiet, [], [], rerender=None)
    assert p.cue_marked_drawn is None, 'not checked for marked words: no bar'


def test_the_list_is_drawn_again_when_the_very_short_search_alone_was_checked():
    """The second search ends after the page drew an empty first list,
    without the bar: the staged redraw draws the list again, which draws it."""
    import web.pages.parallels_stages as ps
    p = _only_staged([_row(MS_A, 1, [])])
    assert pc.stale(p)
    assert not pc.stale(_only_staged([_row(MS_A, 1)])), 'nothing to filter by'
    assert not pc.stale(_only_staged([]))
    calls = []
    ps._redraw(SimpleNamespace(redraw=lambda: calls.append('group')),
               lambda: calls.append('list'), p)
    assert calls == ['group', 'list']


def test_a_search_without_marked_words_forgets_the_last_bar():
    p = _state()
    p.cue_marked_drawn = frozenset({MS_A})
    pc.bar(p, None, [_row(MS_A)], [], rerender=None)
    assert p.cue_marked_drawn is None and not pc.stale(p)


def test_the_staged_group_lets_the_bar_merge_for_the_page_witnesses():
    import web.pages.parallels_stages as ps
    src = inspect.getsource(ps.render_group)
    assert 'run.remerge = lambda: merge(p_state, order(), labels())' in src


def test_the_staged_redraw_redraws_the_list_when_it_is_stale():
    import web.pages.parallels_stages as ps
    calls = []
    p = _staged(_state(), {MS_A: [_row(MS_A, 3, ['אחת'])]})
    run = SimpleNamespace(redraw=lambda: calls.append('group'))
    p.cue_marked_drawn = frozenset()
    ps._redraw(run, lambda: calls.append('list'), p)
    assert calls == ['group', 'list']
    calls.clear()
    p.cue_marked_drawn = pc.marked_by_evidence(p)
    ps._redraw(run, lambda: calls.append('list'), p)
    assert calls == ['group']


def test_with_the_filter_on_the_very_short_passages_open():
    import web.pages.parallels_stages as ps
    assert 'value=parallels_cues.only(p_state)' in inspect.getsource(ps._fill)


# -- storage -------------------------------------------------------------------

def test_stored_rows_keep_their_words_bounded():
    """The page's rows are these compacted rows, so the words found must
    survive the compaction; the desktop-only highlight pattern need not."""
    from web.export_state import compact_parallels_result_rows
    row = _row(MS_A, 1, ['אחת'])
    row['cue_pattern'] = 'אחת'
    (kept,) = compact_parallels_result_rows([row])
    assert kept['cue_hits'] == row['cue_hits'] and 'cue_pattern' not in kept
    many = _row(MS_A, 1, [f'w{i}' for i in range(50)])
    many['cue_hits'][0]['ms'] = '*' + 'א' * 1000 + '*'
    many['cue_hits'][0]['extra'] = {'nested': list(range(100))}
    (kept,) = compact_parallels_result_rows([many])
    assert len(kept['cue_hits']) == 20
    assert set(kept['cue_hits'][0]) == {'cue', 'ms', 'src'}
    assert len(kept['cue_hits'][0]['ms']) == 401 and kept['cue_hits'][0]['ms'].count('*') == 2
    (plain,) = compact_parallels_result_rows([_row(MS_A)])
    assert 'cue_hits' not in plain and 'cue_pattern' not in plain
