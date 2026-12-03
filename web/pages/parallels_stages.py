"""The second search of a staged passage length on the Parallels page.

"Also very short passages" ('very_short' in
`shared.passage_policy.STAGED_LENGTHS`) runs the 'short' search exactly as
before -- the page's own seed and witness searches, unchanged, shown as soon
as they finish -- and then a second search with the shorter pair for every
witness that was searched. `shared.passage_stages.merge_stages` decides what
only the second search found; this module runs that search, keeps its state
and draws it:

* a line at the top of the results: the second search running, or what it
  added, with a button that opens the group and scrolls to it;
* the group itself, below the results, with its own count and Load more;
* under a manuscript the first search already lists, what the second search
  found there besides: another page, or another passage on a returned page.

The first list is never changed, and a manuscript it holds is never a second
entry. The state is the page's ``p_state.stage_run`` (a `StageRun`, or None
when the search was not staged). It is not kept across a reload: the page
then says so instead of showing a first list as though it were the whole
answer.

Both sides are fused over the same witnesses with the same rule
(`shared.passage_fusion.fuse_witness_buckets`), so a manuscript the first
search found with any witness is held. The seed's first-search rows are
captured here before the page compacts them (`capture`), because the page's
stored rows lose the page windows the comparison reads; the other witnesses'
rows are stored by the page with their windows.

The page's library, domain and exclusion passes are applied to what is drawn
(`_shown`), the same passes its own rows go through.
"""
from __future__ import annotations

import logging

from nicegui import ui

from shared.passage_policy import STAGED_LENGTHS
from shared.passage_stages import TOOLTIPS
from shared.passage_witness_source import WITNESS_SEED_ID
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.pages import parallels_cues
from web.translations import tr

logger = logging.getLogger(__name__)

BATCH_SIZE = 50

#: The Passage length tooltip's sentence for the staged choice.
TOOLTIP = TOOLTIPS['very_short']


class StageRun:
    """One staged search: the seed's first result and every second result."""

    def __init__(self, length: str, seed_text: str, seed: dict):
        self.length = length
        self.seed_text = seed_text
        self.seed = seed            # the seed's first search, rows with windows
        self.extra: dict = {}       # witness id -> second search, rows with windows
        self.failed: dict = {}      # witness id -> why its second search failed
        self.running = False
        self.stopped = False        # Stop ended or prevented a second search
        self.merged = None          # the last merge_stages result drawn
        self.remerge = None         # set by render_group: merge for the page's witnesses now
        self.slots: dict = {}       # manuscript -> [(column, make_item)]
        self.redraw = None          # set by render_group
        self.publish = None         # puts the group drawn into the downloads


def _slim(result: dict) -> dict:
    """A search result kept for comparison: the page's compact rows, plus
    the page windows the compaction drops."""
    from web.export_state import compact_parallels_result_rows

    def rows(bucket):
        raw = list(result.get(bucket) or [])
        out = compact_parallels_result_rows(raw)
        for slim, row in zip(out, raw):
            if row.get('page_windows') is not None:
                slim['page_windows'] = tuple(tuple(w) for w in row['page_windows'])
        return out

    return {'main': rows('main'), 'filtered': rows('filtered'),
            'partial': bool(result.get('partial')),
            'dropped_text_lookup_failures': int(result.get('dropped_text_lookup_failures') or 0)}


def capture(p_state, result_data, seed_text: str) -> None:
    """After the seed's first search: start a staged run, or clear one.

    `result_data` is the letter-level result as the search returned it (None
    for a failed search or another engine); the length is the one the search
    ran with (``p_state.last_passage_ctx``)."""
    length = (p_state.last_passage_ctx or {}).get('length')
    if not result_data or length not in STAGED_LENGTHS:
        p_state.stage_run = None
        return
    p_state.stage_run = StageRun(length, seed_text, _slim(result_data))


def _order(p_state, order) -> list:
    """The witnesses the first list was fused from, in the page's order."""
    return [wid for wid in order
            if wid == WITNESS_SEED_ID or p_state.witness_rows.get(wid) is not None]


def _reference(run: StageRun, p_state, order, labels) -> dict:
    from shared.passage_fusion import fuse_witness_buckets
    buckets = [(WITNESS_SEED_ID, run.seed['main'], run.seed['filtered']) if wid == WITNESS_SEED_ID
               else (wid, p_state.witness_rows.get(wid), p_state.witness_filtered.get(wid))
               for wid in order]
    main, filtered = fuse_witness_buckets(buckets, labels)
    return {'main': main, 'filtered': filtered, 'partial': run.seed['partial'],
            'dropped_text_lookup_failures': run.seed['dropped_text_lookup_failures']}


def _extra(run: StageRun, order, labels):
    from shared.passage_fusion import fuse_witness_buckets
    done = [wid for wid in order if wid in run.extra]
    if not done:
        return None
    main, filtered = fuse_witness_buckets(
        [(wid, run.extra[wid]['main'], run.extra[wid]['filtered']) for wid in done], labels)
    return {'main': main, 'filtered': filtered,
            # Not every witness was searched again: what is shown is incomplete.
            'partial': len(done) < len(order) or any(run.extra[w]['partial'] for w in done),
            'dropped_text_lookup_failures': sum(
                run.extra[w]['dropped_text_lookup_failures'] for w in done)}


def merge(p_state, order, labels):
    """The merged result for the witnesses searched now, or None."""
    from shared.passage_stages import merge_stages
    run = getattr(p_state, 'stage_run', None)
    if run is None:
        return None
    order = _order(p_state, order)
    reference = _reference(run, p_state, order, labels)
    extra = None if reference['partial'] else _extra(run, order, labels)
    run.merged = merge_stages(reference, extra, length=run.length)
    return run.merged


async def _search_one(p_state, text: str, mark_cues: bool = True):
    """The second search of one witness text. Returns (result, error).
    `mark_cues` is False for a manuscript's transcription, which is never
    parsed for marked words."""
    from shared.api_errors import APIError
    from web.passage_assets import get_passage_searcher
    from web.research_jobs import ResearchJobError, run_research_call
    from web.state import state
    ctx = dict(p_state.last_passage_ctx or {})

    def check_cancel(*_):
        if p_state.is_cancelled:
            raise InterruptedError('Search cancelled')

    def _sync():
        searcher = get_passage_searcher(
            state.searcher, preset=ctx.get('width') or 'widest-40',
            length=ctx.get('length'), depth=ctx.get('depth') or 'normal',
            render_cap=0, stage=1)
        if searcher is None:
            return None
        return searcher.search_composition_logic(
            text, progress_callback=check_cancel,
            filter_text=ctx.get('filter_text') or None, boundary_mode='full',
            min_boundary_matches=ctx.get('min_boundary_matches') or 0,
            restrict_sys_ids=ctx.get('restrict_sys_ids'), mark_cues=mark_cues)

    try:
        result = await run_research_call(_sync)
    except ResearchJobError as exc:
        return None, str(exc)
    except APIError as exc:
        if exc.code == 'passage_search_busy':
            return None, tr('Letter-level search is busy right now — please try again in a moment.')
        return None, tr('Letter-level search failed.')
    except Exception as exc:
        if not p_state.is_cancelled:
            logger.exception(f'Parallels search for very short passages failed: {exc}')
        return None, tr('Letter-level search failed.')
    if result is None:
        return None, tr('Letter-level search failed.')
    return result, ''


def holds(p_state) -> bool:
    """Whether the staged search has something to draw: running, run, or
    stopped. The page draws its results even when the first list is empty
    then, because the second search can find what the first did not."""
    run = getattr(p_state, 'stage_run', None)
    return bool(run and (run.running or run.extra or run.failed or run.stopped))


async def run_extra(p_state, order, rerender) -> None:
    """Run the second search for every searched witness that has none yet
    (`order`: the page's witness ids), then redraw. A no-op when the search
    is not staged, when the seed's first search did not finish (nothing
    whole to compare against) or while another search runs; after Stop it
    only records that the second search was stopped. `rerender` redraws the
    page's results; it is called when they were never drawn (an empty first
    list), so the staged line has a place."""
    run = getattr(p_state, 'stage_run', None)
    if run is None or run.running or run.seed['partial'] or p_state.is_running:
        return
    order = _order(p_state, order)
    texts = {w['id']: w.get('text') or '' for w in p_state.witnesses}
    texts[WITNESS_SEED_ID] = run.seed_text
    manuscripts = {w['id'] for w in p_state.witnesses if w.get('kind') == 'manuscript'}
    todo = [wid for wid in order if wid not in run.extra and wid not in run.failed]
    if not todo:
        return
    if p_state.is_cancelled:
        run.stopped = True
        _redraw(run, rerender, p_state)
        return
    run.running = True
    p_state.is_running = True
    _redraw(run, rerender, p_state)
    try:
        for wid in todo:
            if p_state.is_cancelled:
                break
            result, error = await _search_one(p_state, texts.get(wid, ''),
                                              mark_cues=wid not in manuscripts)
            if p_state.stage_run is not run:
                return              # a newer search replaced this one
            if result is not None:
                run.extra[wid] = _slim(result)
            elif not p_state.is_cancelled:
                run.failed[wid] = error
    finally:
        run.running = False
        if p_state.stage_run is run:
            p_state.is_running = False
    run.stopped = p_state.is_cancelled
    _redraw(run, rerender, p_state)


def _redraw(run: StageRun, rerender, p_state) -> None:
    """Redraw the staged line and group; when they were never drawn, redraw
    the page's results (`rerender`), which draws them. So too when the very
    short passages now give another manuscript of the first list a marked
    word: the bar's count, and with the filter on the list, change
    (parallels_cues.stale)."""
    try:
        if run.redraw is None:
            rerender()
            return
        run.redraw()
        if parallels_cues.stale(p_state):
            rerender()
    except RuntimeError:            # the page is gone
        run.redraw = None


def _group(rows, groups: dict) -> None:
    """Group rows by manuscript, the way the page groups its own."""
    from web.state import state
    for row in rows:
        match = CORPUS_SYS_ID_RE.search(row.get('raw_header') or '')
        sys_id = match.group(1) if match else None
        shelfmark = 'Unknown'
        if sys_id and state.meta_mgr:
            try:
                shelfmark = state.meta_mgr.get_meta_for_id(sys_id)[0] or shelfmark
            except Exception:
                pass                # the shelfmark lookup failed; keep the fallback
        group = groups.setdefault(sys_id or shelfmark, {
            'sys_id': sys_id, 'shelfmark': shelfmark, 'items': [],
            'max_score': 0, 'avg_score': 0})
        group['items'].append(row)
        group['max_score'] = max(group['max_score'], row.get('score', 0))
    for group in groups.values():
        scores = [it.get('score', 0) for it in group['items']]
        group['avg_score'] = sum(scores) / len(scores) if scores else 0


def _shown(p_state, stages: dict, post_filter):
    """The additions as drawn, ``(main groups, filtered groups)``: the
    page's own passes applied, a manuscript the researcher excluded left out,
    and one with pages in both buckets shown once, among the main ones."""
    main, filtered = post_filter(list(stages['main']), list(stages['filtered']))
    main, filtered = parallels_cues.keep(p_state, main), parallels_cues.keep(p_state, filtered)
    excluded = p_state.excluded_manuscript_ids
    main_groups: dict = {}
    _group(main, main_groups)
    filtered_groups: dict = {}
    _group(filtered, filtered_groups)
    main_groups = {k: g for k, g in main_groups.items()
                   if not (g['sys_id'] and g['sys_id'] in excluded)}
    return main_groups, {k: g for k, g in filtered_groups.items()
                         if k not in main_groups and k not in excluded}


def _notes(run: StageRun, stages: dict) -> list:
    notes = []
    if run.seed['partial']:
        notes.append(tr('Very short passages were not searched: the first search did not finish.'))
    elif run.stopped and stages['status'] == 'not_run':
        notes.append(tr('The search was stopped before very short passages were searched.'))
    elif run.stopped and stages['status'] == 'partial':
        notes.append(tr('The search for very short passages was stopped; this group is incomplete.'))
    if run.failed and not run.running:
        notes.append(tr('The search for very short passages failed for {n} of the witnesses; '
                        'this group is incomplete.').format(n=len(run.failed)))
    if 'extra_text_lookup_failures' in stages['qualifiers']:
        notes.append(tr('Some pages could not be loaded; manuscripts may be missing from this group.'))
    if 'reference_text_lookup_failures' in stages['qualifiers']:
        notes.append(tr('Some pages of the first search could not be loaded; a manuscript '
                        'listed above may appear here too.'))
    return notes


def render_group(p_state, results_container, make_group, sort_groups, post_filter,
                 order, labels) -> None:
    """Draw the staged search's line and group into the results.

    Called at the end of the page's `render_results`, so every redraw of the
    results draws it again. `make_group` is the page's
    `create_manuscript_group`, `sort_groups` orders ``(key, group)`` pairs
    by the page's sort control, `post_filter` is its post-search pass, and
    `order` / `labels` give its witnesses (all read at draw time)."""
    run = getattr(p_state, 'stage_run', None)
    if run is None:
        length = (getattr(p_state, 'searched_config', None) or {}).get('length')
        if length in STAGED_LENGTHS and (p_state.results or p_state.filtered_results):
            with results_container:
                ui.label(tr('Manuscripts found only in very short passages are not kept when '
                            'the page reloads: search again to see them.')).classes('text-sm').style(
                    'color: var(--text-secondary);').move(results_container, 0)
        return
    # The bar for marked words (web/pages/parallels_cues.py) is drawn before
    # this group, from a merge for the witnesses as they are now.
    run.remerge = lambda: merge(p_state, order(), labels())
    with results_container:
        line = ui.column().classes('w-full gap-1 mb-2')
        group = ui.column().classes('w-full')
    line.move(results_container, 0)

    def redraw():
        run.publish = None
        line.clear()
        group.clear()
        stages = merge(p_state, order(), labels())['stages']
        _fill_slots(run, p_state)
        with line:
            if run.running:
                with ui.row().classes('items-center gap-2'):
                    ui.spinner(size='sm')
                    ui.label(tr('Searching very short passages…')).classes('text-sm')
            for note in _notes(run, stages):
                ui.label(note).classes('text-sm').style('color: #856404;')
        if stages['status'] == 'not_run' or run.running:
            return
        main_groups, filtered_groups = _shown(p_state, stages, post_filter)
        run.publish = lambda: _publish(p_state, run, stages, main_groups, filtered_groups,
                                       sort_groups)
        run.publish()
        _draw_group(line, group, main_groups, filtered_groups, make_group, sort_groups)

    run.redraw = redraw
    redraw()


def publish_again(p_state) -> None:
    """Put the group drawn back into the downloads after the page published
    them anew for the same rows (a witness removed: a new identity, which a
    new payload carries without the group)."""
    run = getattr(p_state, 'stage_run', None)
    if run is not None and run.publish is not None:
        run.publish()


def _row_sys_id(row) -> str:
    match = CORPUS_SYS_ID_RE.search(row.get('raw_header') or '')
    return row.get('sys_id') or (match.group(1) if match else '')


def _publish(p_state, run: StageRun, stages: dict, main_groups: dict, filtered_groups: dict,
             sort_groups) -> None:
    """Put the very short passages into the page's downloads, as shown: the
    group in its order, and the further passages of the manuscripts the
    downloaded list holds (web/export_state.py), both as the filter for
    marked words leaves them (`_fill` draws the passages through it too).
    Best effort: the screen is right either way."""
    listed = {_row_sys_id(row) for row in list(p_state.results or [])
              + list(p_state.filtered_results or [])} - set(p_state.excluded_manuscript_ids)
    evidence = [row for sys_id, rows in stages['evidence'].items() if sys_id in listed
                for row in parallels_cues.keep(p_state, rows)]
    partial = stages['status'] == 'partial' or bool(run.failed) or run.stopped
    try:
        from web.export_state import set_parallels_stage_groups
        set_parallels_stage_groups(getattr(p_state, 'search_fingerprint', None), {
            'status': 'partial' if partial else 'complete',
            'main': [row for _k, g in sort_groups(main_groups.items()) for row in g['items']],
            'filtered': [row for _k, g in sort_groups(filtered_groups.items()) for row in g['items']],
            'evidence': [row for row in evidence if row.get('stage_bucket') != 'filtered'],
            'evidence_filtered': [row for row in evidence if row.get('stage_bucket') == 'filtered'],
        })
    except Exception:
        logger.warning('very short passages: not added to the downloads', exc_info=True)


def _draw_group(line, group, main_groups, filtered_groups, make_group, sort_groups):
    n = len(main_groups)
    with line:
        if not n:
            ui.label(tr('No further manuscripts were found in very short passages.')).classes('text-sm')
            if not filtered_groups:
                return
    title = f"{tr('Found only in very short passages')} ({n})"
    with group:
        with ui.expansion(text=title, icon='short_text', value=False).classes('w-full').style(
                'border: 1px dashed var(--primary-600); border-radius: 8px; margin-top: 16px;'
        ).props('dense header-class="text-primary text-subtitle1 text-weight-medium"') as expansion:
            _batched(sort_groups(main_groups.items()), make_group, False)
            if filtered_groups:
                with ui.expansion(text=f"{tr('Excluded Results')} ({len(filtered_groups)})",
                                  icon='filter_alt', value=False).classes('w-full'):
                    _batched(sort_groups(filtered_groups.items()), make_group, True)
    if n:
        def jump():
            expansion.value = True
            ui.run_javascript(f'document.getElementById("c{expansion.id}")'
                              '.scrollIntoView({behavior: "smooth", block: "start"})')
        with line:
            with ui.row().classes('items-center gap-2'):
                ui.label(f"{tr('Found only in very short passages')}: {n}").classes(
                    'text-sm font-medium')
                ui.button(tr('Show'), icon='south', on_click=jump).props(
                    'flat dense no-caps size=sm color=primary')


def _batched(groups: list, make_group, is_filtered: bool) -> None:
    """The page's Load more, for one list of manuscript groups."""
    shown = [0]
    column = ui.column().classes('w-full gap-4')
    more = ui.row().classes('w-full justify-center py-4')

    def load_more():
        start, end = shown[0], min(shown[0] + BATCH_SIZE, len(groups))
        with column:
            for _key, group_data in groups[start:end]:
                make_group(group_data, is_filtered=is_filtered)
        shown[0] = end
        more.clear()
        remaining = len(groups) - end
        if remaining > 0:
            with more:
                ui.button(f"{tr('Load more')} ({remaining} {tr('remaining')})", icon='expand_more',
                          on_click=load_more).props('flat color=primary')

    load_more()


def evidence_slot(p_state, sys_id, make_item) -> None:
    """Under a listed manuscript: a place for what the second search found
    there besides. `make_item(index, row)` draws one row the page's way."""
    run = getattr(p_state, 'stage_run', None)
    if run is None or not sys_id:
        return
    column = ui.column().classes('w-full gap-0')
    run.slots.setdefault(sys_id, []).append((column, make_item))
    _fill(run, sys_id, column, make_item, p_state)


def _fill_slots(run: StageRun, p_state) -> None:
    for sys_id, slots in list(run.slots.items()):
        live = [(c, m) for c, m in slots if not c.is_deleted]
        if live:
            run.slots[sys_id] = live
        else:
            del run.slots[sys_id]
        for column, make_item in live:
            _fill(run, sys_id, column, make_item, p_state)


def _fill(run: StageRun, sys_id, column, make_item, p_state) -> None:
    column.clear()
    evidence = ((run.merged or {}).get('stages') or {}).get('evidence', {}).get(sys_id)
    evidence = parallels_cues.keep(p_state, evidence)
    if not evidence:
        return
    with column:
        # Open when the filter for marked words is on: what qualifies the
        # manuscript may be only in here.
        with ui.expansion(text=f"{tr('Further very short passages')} ({len(evidence)})",
                          icon='short_text', value=parallels_cues.only(p_state)).classes('w-full').props(
                'dense header-class="text-primary text-sm"'):
            for idx, row in enumerate(evidence):
                caption = (tr('Another page of this manuscript') if row['stage_evidence'] == 'page'
                           else tr('A further passage on this page'))
                if row.get('stage_bucket') == 'filtered':
                    caption += f" ({tr('Filtered')})"
                ui.label(caption).classes('text-xs px-4 pt-2').style('color: var(--text-secondary);')
                make_item(idx, row)
