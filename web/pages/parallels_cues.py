# -*- coding: utf-8 -*-
"""Marked words on the Parallels page (shared/passage_cues.py).

A letter-level search runs with `mark_cues`, so a word the researcher marks in
the source text with an asterisk on each side (`*השעירים*`) is taken out of
the searched text and looked for beside every match: each row the search
returns carries `cue_hits`, the marked words found there.

Only when the search was checked for marked words (its rows, or with an
empty first list the very short passages', carry `cue_hits`), this module
draws:

- `bar`: at the top of the results, the filter "Show only parallels with a
  marked word nearby" (off by default, and off again for a new search) with
  the count of manuscripts that have one. It filters every row the search
  returned, not the page of results drawn, and keeps their order; the very
  short passages (web/pages/parallels_stages.py) follow it too
  (`keep`). A listed manuscript whose marked word is only in a very short
  passage drawn under it is counted and keeps its best row, so that passage
  can be shown (`marked_by_evidence`, from a merge for the witnesses as they
  are when the bar is drawn). When no row qualifies it says so and offers
  the way back.
- `badge`: a mark on a parallel with a marked word nearby.
- `block`: in an opened parallel, each marked word with the page text around
  it and the source text around it.

`set_placeholder` puts the one line of help in the source text box's
placeholder, under the paste prompt, while letter-level search is chosen.
"""
from __future__ import annotations

import html
import re

from nicegui import ui

from shared.passage_cues import has_cue_hit
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.translations import tr

FILTER_LABEL = 'Show only parallels with a marked word nearby'
HINT = ('Mark a word or phrase unique to the text you are searching for *with an asterisk on '
        'each side* to single out the passages that contain it')

_MARK_RE = re.compile(r'\*(.*?)\*')


def checked(rows) -> bool:
    """True when these rows came from a search that looked for marked words."""
    return any('cue_hits' in row for row in rows or ())


def only(p_state) -> bool:
    """The filter is on, for the search on the page now."""
    on = getattr(p_state, 'cue_only_for', None)
    return on is not None and on == (getattr(p_state, 'search_fingerprint', '') or '')


def set_only(p_state, value: bool) -> None:
    p_state.cue_only_for = (getattr(p_state, 'search_fingerprint', '') or '') if value else None


def keep(p_state, rows) -> list:
    """`rows` as the filter shows them: all of them, or the ones with a marked
    word nearby, in their order."""
    rows = list(rows or ())
    return [r for r in rows if has_cue_hit(r)] if only(p_state) else rows


def _manuscript(row) -> str:
    match = CORPUS_SYS_ID_RE.search(row.get('raw_header') or '')
    return match.group(1) if match else (row.get('sys_id') or row.get('raw_header') or '')


def marked_by_evidence(p_state) -> frozenset:
    """Listed manuscripts with a very short passage that has a marked word
    nearby: the evidence the staged search (web/pages/parallels_stages.py)
    draws under a manuscript of the first list, as of its last merge."""
    run = getattr(p_state, 'stage_run', None)
    stages = (getattr(run, 'merged', None) or {}).get('stages') or {}
    return frozenset(sys_id for sys_id, rows in (stages.get('evidence') or {}).items()
                     if any(has_cue_hit(r) for r in rows or ()))


def _staged_rows(p_state, evidence: bool = True) -> list:
    """Rows of the staged search's last merge: of the manuscripts only the
    second search found and, with `evidence`, what it found besides in
    listed ones."""
    run = getattr(p_state, 'stage_run', None)
    stages = (getattr(run, 'merged', None) or {}).get('stages') or {}
    rows = list(stages.get('main') or ()) + list(stages.get('filtered') or ())
    if evidence:
        rows += [r for group in (stages.get('evidence') or {}).values() for r in group or ()]
    return rows


def stale(p_state) -> bool:
    """The bar was drawn from other very short passages than the staged
    search's last merge holds: its count, and with the filter on the list,
    must be drawn again. So too when no bar was drawn and the very short
    passages were checked for marked words (an empty first list)."""
    drawn = getattr(p_state, 'cue_marked_drawn', None)
    if drawn is None:
        return checked(_staged_rows(p_state))
    return drawn != marked_by_evidence(p_state)


def _listed(p_state, rows, marked) -> list:
    """The first list's rows as the filter shows them: those with a marked
    word nearby and, for a manuscript in `marked` with none of its own, its
    best-scored row, which carries the very short passage drawn under it."""
    if not only(p_state):
        return rows
    own = {_manuscript(r) for r in rows if has_cue_hit(r)}
    anchors: dict = {}
    for r in rows:
        m = _manuscript(r)
        if m in marked and m not in own and (
                m not in anchors or r.get('score', 0) > anchors[m].get('score', 0)):
            anchors[m] = r
    keep_ids = {id(r) for r in anchors.values()}
    return [r for r in rows if has_cue_hit(r) or id(r) in keep_ids]


def bar(p_state, container, results, filtered, rerender):
    """Draw the filter at the top of the results and return the rows to draw,
    ``(results, filtered)``. Nothing is drawn, and the rows come back as they
    are, unless the search looked for marked words."""
    rows = list(results or ()) + list(filtered or ())
    if not checked(rows) and not checked(_staged_rows(p_state)):
        p_state.cue_marked_drawn = None
        return results, filtered
    on = only(p_state)
    run = getattr(p_state, 'stage_run', None)
    if getattr(run, 'remerge', None) is not None:
        run.remerge()               # the staged group is drawn after the bar
    marked = marked_by_evidence(p_state)
    p_state.cue_marked_drawn = marked
    every = {_manuscript(r) for r in results or ()}       # as the header counts them
    found = {_manuscript(r) for r in results or () if has_cue_hit(r)} | (marked & every)

    def toggle(value: bool) -> None:
        set_only(p_state, value)
        rerender()

    with container:
        with ui.row().classes('w-full items-center gap-3 mb-2 px-1'):
            ui.checkbox(tr(FILTER_LABEL), value=on,
                        on_change=lambda e: toggle(bool(e.value))).props('dense')
            if every:       # an empty first list: the very short passages count themselves
                ui.label(tr('{n} of {m} manuscripts').format(n=len(found), m=len(every))).classes(
                    'text-sm').style('color: var(--text-secondary);')
        if on and not found and not any(has_cue_hit(r) for r in _staged_rows(p_state, False)):
            with ui.row().classes('w-full items-center gap-2 mb-2 px-1'):
                ui.label(tr('No manuscript in this list has a marked word beside its parallel.')).classes(
                    'text-sm')
                ui.button(tr('Show all'), on_click=lambda: toggle(False)).props(
                    'flat dense no-caps size=sm color=primary')
    return _listed(p_state, list(results or ()), marked), _listed(p_state, list(filtered or ()), marked)


def placeholder(letter_level: bool) -> str:
    """The source text box's placeholder: the paste prompt, and with letter-level
    search the help on marking words below it. It takes no room of its own and
    is gone once there is text."""
    text = tr('Paste your Hebrew text here...')
    return f'{text}\n\n{tr(HINT)}' if letter_level else text


def set_placeholder(box, letter_level) -> None:
    box.props['placeholder'] = placeholder(bool(letter_level))


def _words(item) -> list:
    return [entry.get('cue', '') for entry in item.get('cue_hits') or ()]


def badge(item) -> None:
    """A mark on a parallel with a marked word nearby."""
    if not has_cue_hit(item):
        return
    ui.icon('sell').classes('text-sm').style('color: var(--accent-blue, #2563eb);').tooltip(
        tr('Marked word nearby: {words}').format(words=', '.join(_words(item))))


def _marked_html(text: str) -> str:
    escaped = html.escape((text or '').replace('\n', ' '))
    return _MARK_RE.sub(r'<span class="highlight-cue">\1</span>', escaped)


def block(item) -> None:
    """In an opened parallel: each marked word found beside it, the page text
    around it and the source text around it."""
    if not has_cue_hit(item):
        return
    box = ('background: var(--bg-tertiary); direction: rtl; text-align: right; '
           'line-height: 1.8; color: var(--text-primary); border: 1px dashed {};')
    for entry in item.get('cue_hits') or ():
        with ui.column().classes('w-full gap-1'):
            ui.label(tr('Marked word: {word}').format(word=entry.get('cue', ''))).classes(
                'text-xs font-bold').style('color: var(--accent-blue, #2563eb); direction: rtl;')
            with ui.row().classes('w-full gap-3'):
                with ui.element('div').classes('flex-1 p-2 rounded-lg text-sm').style(
                        box.format('var(--success)')):
                    ui.html(_marked_html(entry.get('src', '')), sanitize=False)
                with ui.element('div').classes('flex-1 p-2 rounded-lg text-sm').style(
                        box.format('var(--accent-amber)')):
                    ui.html(_marked_html(entry.get('ms', '')), sanitize=False)
