"""The two searches of a staged passage length, merged.

A staged length (`shared.passage_policy.STAGED_LENGTHS`, today only
'very_short', the "Also very short passages" choice) runs two letter-level
searches with the same text, witnesses, width, depth, scope and
restrictions: its reference length first, then a shorter pair
(`compose_stages` gives both policies). The researcher reads the reference
result exactly as before, and what only the second search found as a group
of its own. The apps run the two searches, each its own way (a research
job on the web, a worker thread on the desktop), so the first group can be
shown while the second search runs; this module decides what "found only by
the second search" means.

`merge_stages` returns the reference result itself -- every key, every row,
in its order, untouched -- plus one key, ``stages``::

    reference, extra   the two length names
    status             'complete'; 'partial' when the second search was
                       stopped (its rows are what it verified before the
                       stop); 'not_run' when there is no second result yet
    main               rows of manuscripts the reference result holds in
                       neither bucket, in the second search's order, each
                       tagged ``passage_stage``
    filtered           the same, from the second search's filtered bucket
    manuscripts        how many manuscripts `main` holds
    evidence           manuscript -> second-search rows, from either of its
                       buckets (``stage_bucket`` 'main' or 'filtered', the
                       row's own ``filter_reason`` kept), for a manuscript the
                       reference already holds: a page it did not return
                       (``stage_evidence`` 'page'), or a passage on a returned
                       page ('passage', its windows in ``new_windows``)
    dropped_text_lookup_failures  the second search's own count
    query_report       the second search's own budget report
    qualifiers         why `main` may be inexact (see below)

Membership is by MANUSCRIPT -- the sys_id of a row's record id, the identity
both apps group and count by; a row with no parseable sys_id is an entry of
its own, keyed by its record id -- and evidence is kept by PAGE, the full
record id. A manuscript the reference holds stays one entry: the second
search can add evidence to it, never a second entry and, in a multi-witness
search, never another vote. The second search's rows were fused among its
own witnesses; nothing is fused again here.

A passage is new when its window, together with every second-search window
on the page that touches it (overlapping or abutting) and so on, reaches no
window the reference returned for that page: a stretch that merely continues
a returned passage is not new. In a multi-witness search both sides are read
through every contributing witness's windows (`contributor_page_windows`), not
the winner's `page_windows`: the winner can change between the two searches
while both passages were found by both.

Both searches must run UNCAPPED (render_cap=0, which both apps pass). A
capped reference result no longer says which manuscripts it found, so the
ones past its cap would come back as additions: that raises. A capped second
result is kept and qualified ('extra_capped'), as are a stopped second search
('extra_partial'), a second search that could not show some rows because
their page text failed to load ('extra_text_lookup_failures' -- additions can
be missing), and a reference that could not ('reference_text_lookup_failures'
-- such a manuscript can reappear among the additions).
"""
from __future__ import annotations

from typing import Optional

from shared.passage_policy import STAGED_LENGTHS
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

#: The Passage length tooltip's sentence for each staged choice (both apps;
#: each translates it).
TOOLTIPS = {
    'very_short': ('"Also very short" adds possible short quotations and damaged '
                   'parallels. The additional manuscripts appear in their own group.'),
}


def _manuscript(record_id: str, sys_id_re) -> str:
    """The manuscript a row belongs to: its sys_id, else the record id."""
    m = (sys_id_re or CORPUS_SYS_ID_RE).search(record_id or '')
    return m.group(1) if m else (record_id or '')


def _windows(row: dict):
    """A row's page-side windows: every fused contributor's when the row was
    fused (`contributor_page_windows`, shared/passage_fusion.py), else its
    own. A fused row's `page_windows` are its winning witness's only, and the
    winner can change between the two searches while both passages were
    found by both."""
    windows = row.get('contributor_page_windows')
    if windows is None:
        windows = row.get('page_windows')
    return windows or ()


def _new_windows(extra_windows, reference_windows) -> list:
    """The second search's windows on one page (end-exclusive page offsets)
    whose connected stretch -- every window touching it, overlapping or
    abutting, transitively, from either search -- holds no reference window.
    In page order."""
    spans = sorted([(int(a), int(b), True) for a, b in reference_windows]
                   + [(int(a), int(b), False) for a, b in extra_windows])
    new: list = []
    stretch: list = []
    end = None
    has_reference = False
    for a, b, is_reference in spans:
        if end is not None and a > end:
            if not has_reference:
                new.extend(stretch)
            stretch, has_reference, end = [], False, None
        end = b if end is None else max(end, b)
        has_reference = has_reference or is_reference
        if not is_reference:
            stretch.append((a, b))
    if not has_reference:
        new.extend(stretch)
    return new


def merge_stages(reference: dict, extra: Optional[dict], *, length: str,
                 sys_id_re=None) -> dict:
    """Merge the two results of a search at staged `length`.

    `reference` and `extra` are `PassageSearcher.search_composition_logic`
    results for the policies `compose_stages(width, length, depth)` returns,
    in that order; `extra` is None while the second search has not run.
    `sys_id_re` is the searcher's own (None for the Genizah corpus).

    Raises:
        ValueError: if `length` is not a staged length; if `reference` was
            capped (``truncated_to_200``); or if `reference` was stopped
            (``partial``) and an `extra` is given -- a second search after a
            stopped first one compares against a list that is not whole.
    """
    try:
        reference_length, _pair = STAGED_LENGTHS[length]
    except KeyError:
        raise ValueError(f'{length!r} is not a staged passage length; '
                         f'staged: {sorted(STAGED_LENGTHS)}')
    if reference.get('truncated_to_200'):
        raise ValueError('a staged search needs an uncapped reference result '
                         '(render_cap=0): a capped one does not say which '
                         'manuscripts it found')
    if extra is not None and reference.get('partial'):
        raise ValueError('the reference search was stopped; there is no '
                         'second search to merge')

    stages = {
        'reference': reference_length, 'extra': length,
        'status': 'not_run', 'main': [], 'filtered': [], 'manuscripts': 0,
        'evidence': {}, 'dropped_text_lookup_failures': 0,
        'query_report': None, 'qualifiers': [],
    }
    merged = dict(reference)
    merged['stages'] = stages
    if extra is None:
        return merged

    # What the reference holds, in both buckets: manuscript -> page -> windows.
    held: dict = {}
    for row in list(reference.get('main') or ()) + list(reference.get('filtered') or ()):
        rid = row.get('raw_header') or ''
        pages = held.setdefault(_manuscript(rid, sys_id_re), {})
        pages.setdefault(rid, []).extend(tuple(w) for w in _windows(row))

    def tagged(row: dict, **more) -> dict:
        return {**row, 'passage_stage': length, **more}

    added = set()
    for bucket in ('main', 'filtered'):
        for row in extra.get(bucket) or ():
            rid = row.get('raw_header') or ''
            key = _manuscript(rid, sys_id_re)
            pages = held.get(key)
            if pages is None:
                stages[bucket].append(tagged(row))
                if bucket == 'main':
                    added.add(key)
                continue
            if rid not in pages:
                evidence = tagged(row, stage_evidence='page', stage_bucket=bucket)
            else:
                new = _new_windows(_windows(row), pages[rid])
                if not new:
                    continue
                evidence = tagged(row, stage_evidence='passage',
                                  stage_bucket=bucket, new_windows=new)
            stages['evidence'].setdefault(key, []).append(evidence)

    dropped = extra.get('dropped_text_lookup_failures') or 0
    stages['manuscripts'] = len(added)
    stages['dropped_text_lookup_failures'] = dropped
    stages['query_report'] = extra.get('query_report')
    stages['status'] = 'partial' if extra.get('partial') else 'complete'
    if extra.get('partial'):
        stages['qualifiers'].append('extra_partial')
    if extra.get('truncated_to_200'):
        stages['qualifiers'].append('extra_capped')
    if dropped:
        stages['qualifiers'].append('extra_text_lookup_failures')
    if reference.get('dropped_text_lookup_failures'):
        stages['qualifiers'].append('reference_text_lookup_failures')
    return merged
