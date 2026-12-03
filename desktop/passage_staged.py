"""The second search of a staged passage length in the desktop Composition Search.

"Also very short passages" ('very_short' in
`shared.passage_policy.STAGED_LENGTHS`) runs the 'short' search, as before,
and a second search with the shorter pair; `shared.passage_stages.merge_stages`
decides what only the second search found. Here:

* `wrap` gives the run a `StagedSearcher` in place of its letter-level
  searcher. Each call runs the first search, then the second, keeps the
  second's result by query text, and answers with the FIRST -- so the
  existing threads (one text, or several witnesses fused) run unchanged and
  what they show is the first list, exactly as for 'short'.
* `absorb`, once the run has finished, fuses the second results over the
  same witnesses with the same rule (`fuse_witness_buckets`) and merges them
  with the first list: the manuscripts only the second search found, and
  the further pages and passages it found in manuscripts the first list
  already holds.
* `add_groups` draws them as collapsed groups after the window's own. What
  the second search put in its filtered bucket (a quoted text, a duplicate
  photograph) is in a group of its own, marked filtered, as the window keeps
  its own filtered results apart -- both for the manuscripts only the second
  search found and for the further pages in manuscripts already listed. The
  progress line does not count them.

A manuscript the first list holds is never a second entry: what the second
search adds to it goes to the second group, whose title says so. The second
results are kept by text under the same key the window's witness cache uses,
so a witness whose first rows are reused from that cache reuses its second
rows too.

Conditions are not combined with a staged length (`refuse_conditions`).
"""
from __future__ import annotations

import logging

from genizah_core import tr
from shared.passage_fusion import fuse_witness_buckets
from shared.passage_policy import STAGED_LENGTHS
from shared.passage_stages import TOOLTIPS, merge_stages
from shared.passage_witness_source import WITNESS_SEED_ID
from shared.sys_id_patterns import ANY_SYS_ID_RE

logger = logging.getLogger(__name__)

#: The Passage length tooltip's sentence for the staged choice.
TOOLTIP = TOOLTIPS['very_short']

#: Tree roots and Manuscript Viewer categories of the two groups.
ROOT_ADDED = 'ROOT_STAGE_ADDED'
ROOT_ADDED_FILTERED = 'ROOT_STAGE_ADDED_FILTERED'
ROOT_EVIDENCE = 'ROOT_STAGE_EVIDENCE'
ROOT_EVIDENCE_FILTERED = 'ROOT_STAGE_EVIDENCE_FILTERED'
_ROOTS = (ROOT_ADDED, ROOT_ADDED_FILTERED, ROOT_EVIDENCE, ROOT_EVIDENCE_FILTERED)
_LISTS = ('comp_stage_added', 'comp_stage_filtered', 'comp_stage_evidence',
          'comp_stage_evidence_filtered')


def is_staged(length) -> bool:
    return length in STAGED_LENGTHS


class StagedSearcher:
    """A staged run's letter-level searcher: the first search, then the
    second, answering with the first (see the module docstring)."""

    def __init__(self, first, second, length: str, seed_text: str, by_text: dict):
        self.first = first
        self.second = second
        self.length = length
        self.seed_text = seed_text
        self.by_text = by_text      # query text -> second search result
        self.failed = set()         # query texts whose second search raised

    def search_composition_logic(self, text, *args, **kwargs):
        result = self.first.search_composition_logic(text, *args, **kwargs)
        if isinstance(result, dict) and not result.get('partial'):
            _status(tr('Searching very short passages…'))
            self.by_text.pop(text, None)
            self.failed.discard(text)
            try:
                self.by_text[text] = self.second.search_composition_logic(text, *args, **kwargs)
            except Exception:
                # The first list stands on its own; the group says it is
                # incomplete. (A stop is not an exception here: the engine
                # answers it with a partial result.)
                logger.warning('staged search: the second search failed', exc_info=True)
                self.failed.add(text)
        return result

    def __getattr__(self, name):
        return getattr(self.first, name)


def _status(message: str) -> None:
    """Say so on the running thread's status line, if it has one."""
    try:
        from PyQt6.QtCore import QThread
        signal = getattr(QThread.currentThread(), 'status_signal', None)
        if signal is not None:
            signal.emit(message)
    except Exception:
        logger.debug('staged search: no status line', exc_info=True)


def wrap(win, searcher, text_fetcher, width, length, depth, scope, seed_text):
    """The searcher a run uses: `searcher` itself for an ordinary length, a
    `StagedSearcher` for a staged one. Clears the previous run's groups."""
    from desktop import passage_local, passage_witnesses
    clear(win)
    if not is_staged(length):
        return searcher
    key = win._comp_witness_cache_key(seed_text, scope, width, length, depth)
    cache = getattr(win, '_comp_stage_cache', None)
    if not cache or cache['key'] != key:
        cache = win._comp_stage_cache = {'key': key, 'by_text': {}}
    else:
        _search_unfinished_again(win, cache['by_text'], seed_text)
    second = passage_local.ScopedPassageSearcher(
        text_fetcher, width, length, depth,
        render_cap=passage_witnesses.DESKTOP_GROUP_CAP, stage=1)
    return StagedSearcher(searcher, second, length, seed_text, cache['by_text'])


def _search_unfinished_again(win, by_text: dict, seed_text: str) -> None:
    """A witness whose first rows the window reuses from its cache is not
    searched again, so neither is its second search. Where that one was
    stopped or failed, forget the witness's first rows too: the run then
    searches it again, both times, instead of showing the same incomplete
    group for as long as the settings stay the same."""
    from desktop import passage_witnesses
    state = win._comp_witness_state()
    texts = {passage_witnesses.WITNESS_SEED_ID: seed_text}
    texts.update({e.id: e.text or '' for e in state.entries})
    changed = False
    for wid, text in texts.items():
        if state.rows.get(wid) is None:
            continue
        done = by_text.get(text)
        if isinstance(done, dict) and not done.get('partial'):
            continue
        by_text.pop(text, None)
        state.rows.pop(wid, None)
        state.filtered.pop(wid, None)
        for entry in state.entries:
            if entry.id == wid:
                entry.status = passage_witnesses.STATUS_PENDING
        changed = True
    if changed and hasattr(win, '_refresh_witness_panel'):
        win._refresh_witness_panel()


def _extra(proxy: StagedSearcher, texts: dict, order: list, labels: dict):
    done = [wid for wid in order if texts.get(wid) in proxy.by_text]
    if not done:
        return None
    results = [proxy.by_text[texts[wid]] for wid in done]
    main, filtered = fuse_witness_buckets(
        [(wid, r.get('main'), r.get('filtered')) for wid, r in zip(done, results)], labels)
    return {'main': main, 'filtered': filtered,
            'partial': len(done) < len(order) or any(r.get('partial') for r in results),
            'truncated_to_200': any(r.get('truncated_to_200') for r in results),
            'dropped_text_lookup_failures': sum(
                int(r.get('dropped_text_lookup_failures') or 0) for r in results)}


def absorb(win, result_obj) -> None:
    """After a run: merge what its second searches found with its first
    list, into ``win.comp_stage`` (the `stages` of `merge_stages`) and the
    two groups' manuscript items. A no-op for a run that was not staged."""
    clear(win)
    proxy = getattr(getattr(win, 'comp_thread', None), 'searcher', None)
    if not isinstance(proxy, StagedSearcher) or not isinstance(result_obj, dict):
        return
    texts = {WITNESS_SEED_ID: proxy.seed_text}
    order = [WITNESS_SEED_ID]
    labels = {}
    if 'witness_rows' in result_obj:            # several witnesses, fused
        state = win._comp_witness_state()
        texts.update({e.id: e.text or '' for e in state.entries})
        roster = list(win._comp_witness_roster())
        labels = dict(roster)
        order = [wid for wid, _label in roster if state.rows.get(wid) is not None]
    reference = {k: result_obj.get(k) for k in (
        'main', 'filtered', 'partial', 'truncated_to_200', 'dropped_text_lookup_failures')}
    extra = None if reference.get('partial') else _extra(proxy, texts, order, labels)
    try:
        stages = merge_stages(reference, extra, length=proxy.length,
                              sys_id_re=ANY_SYS_ID_RE)['stages']
    except ValueError as exc:      # a capped first list says nothing about what it lacks
        logger.warning('staged search: not merged: %s', exc)
        return
    group = win.searcher.group_pages_by_manuscript
    win.comp_stage = stages
    win.comp_stage_added = group(list(stages['main']))
    win.comp_stage_filtered = group(list(stages['filtered']))
    # Further pages in listed manuscripts: those the second search filtered
    # (`stage_bucket`, shared/passage_stages.py) are a group of their own.
    evidence = [row for rows in stages['evidence'].values() for row in rows]
    win.comp_stage_evidence = group([r for r in evidence if r.get('stage_bucket') != 'filtered'])
    win.comp_stage_evidence_filtered = group(
        [r for r in evidence if r.get('stage_bucket') == 'filtered'])
    missing = [texts.get(wid) for wid in order if texts.get(wid) not in proxy.by_text]
    failed = sum(1 for text in missing if text in proxy.failed)
    stopped = (len(missing) > failed or any(
        (proxy.by_text.get(texts.get(wid)) or {}).get('partial') for wid in order))
    note = summary(stages, bool(reference.get('partial')), failed=failed,
                   stopped=stopped, witnesses=len(order) > 1)
    if note:
        win.comp_summary_text = f"{win.comp_summary_text} — {note}"
        win.comp_progress.setFormat(win.comp_summary_text)


def summary(stages: dict, reference_partial: bool, *, failed: int = 0,
            stopped: bool = False, witnesses: bool = False) -> str:
    """The progress line's part: how many manuscripts only the second search
    found, and why that number may be short. `failed` counts the texts whose
    second search raised, `stopped` says one was stopped (or never reached),
    `witnesses` that the run searched more than one text."""
    if reference_partial:
        return tr('Very short passages were not searched: the first search did not finish.')
    parts = []
    if stages['status'] != 'not_run':
        parts.append(f"{tr('Found only in very short passages')}: {stages['manuscripts']}")
    elif stopped and not failed:
        parts.append(tr('The search was stopped before very short passages were searched.'))
    if stopped and stages['status'] == 'partial':
        parts.append(tr('The search for very short passages was stopped; this group is incomplete.'))
    if failed:
        parts.append(tr('The search for very short passages failed for {n} of the witnesses; '
                        'this group is incomplete.').format(n=failed) if witnesses
                     else tr('The search for very short passages failed; this group is incomplete.'))
    if 'extra_text_lookup_failures' in stages['qualifiers']:
        parts.append(tr('Some pages could not be loaded; manuscripts may be missing from this group.'))
    if parts and 'reference_text_lookup_failures' in stages['qualifiers']:
        parts.append(tr('Some pages of the first search could not be loaded; a manuscript '
                        'listed above may appear here too.'))
    return ' — '.join(parts)


def clear(win) -> None:
    """Forget the last run's groups (a new run, New, a restored result)."""
    win.comp_stage = None
    for name in _LISTS:
        setattr(win, name, [])


def has_rows(win) -> bool:
    return any(getattr(win, name, None) for name in _LISTS)


def refuse_conditions(win, length) -> bool:
    """Conditions with a staged length: refused, with the reason (fail closed)."""
    if not is_staged(length):
        return False
    from PyQt6.QtWidgets import QMessageBox
    QMessageBox.warning(win, tr('Conditions'), tr(
        'Conditions do not work with "Also very short passages". Choose another '
        'passage length, or remove the conditions.'))
    return True


def _titles() -> tuple:
    return (tr('Found only in very short passages'),
            tr('Further very short passages, in manuscripts listed above'))


def _filtered_title(title: str = '') -> str:
    """A group's filtered part: by default the manuscripts only the second
    search found."""
    return f"{title or _titles()[0]} — {tr('Filtered')}"


def _all_titles() -> tuple:
    """The four groups' titles, in `_ROOTS` order."""
    added, evidence = _titles()
    return (added, _filtered_title(added), evidence, _filtered_title(evidence))


def _shown(win) -> tuple:
    """The four groups as the tree shows them (in `_ROOTS` order): a
    manuscript in Exclude Manuscripts left out, as from the window's other
    groups."""
    def kept(items):
        items = list(items or [])
        apply = getattr(win, '_apply_manual_exclusions', None)
        return apply(items, {})[0] if apply else items
    return tuple(kept(getattr(win, name, None)) for name in _LISTS)


def export_groups(win, has_selection: bool) -> list:
    """`[(title, manuscripts)]` of the four groups for an export: the rows
    checked under them, or everything they show."""
    titles = _all_titles()
    if not has_selection:
        return list(zip(titles, _shown(win)))
    from PyQt6.QtCore import Qt
    found = {key: [] for key in _ROOTS}
    root = win.comp_tree.invisibleRootItem()
    for i in range(root.childCount()):
        node = root.child(i)
        kind = node.data(0, Qt.ItemDataRole.UserRole + 100)
        if kind in found:
            found[kind].extend(win._checked_items_under(node))
    return [(title, found[key]) for title, key in zip(titles, _ROOTS)]


def add_groups(win, add_node, make_checkable) -> None:
    """The collapsed groups after the window's own: the manuscripts only
    the second search found, and what it found besides in manuscripts the
    first list holds -- each with what the second search filtered apart in
    a group of its own, in amber as the window's Filtered group. Each gets
    its Manuscript Viewer group."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtGui import QColor
    from PyQt6.QtWidgets import QTreeWidgetItem
    from desktop import comp_view_filter as cvf
    added, filtered, evidence, evidence_filtered = _shown(win)
    titles = _all_titles()
    for items, title, root_key, category, subgroup, color in (
            (added, titles[0], ROOT_ADDED, cvf.CATEGORY_STAGE_ADDED, None, '#1d6fa5'),
            (filtered, titles[1], ROOT_ADDED_FILTERED, cvf.CATEGORY_STAGE_ADDED,
             tr('Filtered'), '#f39c12'),
            (evidence, titles[2], ROOT_EVIDENCE, cvf.CATEGORY_STAGE_EVIDENCE, None, '#1d6fa5'),
            (evidence_filtered, titles[3], ROOT_EVIDENCE_FILTERED, cvf.CATEGORY_STAGE_EVIDENCE,
             tr('Filtered'), '#f39c12')):
        if not items:
            continue
        root = QTreeWidgetItem(win.comp_tree, [f'{title} ({len(items)})'])
        root.setData(0, Qt.ItemDataRole.UserRole + 100, root_key)
        root.setForeground(0, QColor(color))
        root.setExpanded(False)
        make_checkable(root)
        ordered = win._sort_comp_items(items)
        win._comp_view_groups.append(cvf.ViewGroup(category, tuple(ordered), subgroup))
        for item in ordered:
            add_node(root, item)
