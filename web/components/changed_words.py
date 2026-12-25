# -*- coding: utf-8 -*-
"""A correction drawn as what it changed (``shared.text_changes`` compares; this draws).

* ``brief_html(original, corrected)`` -- one line for a list: the first change, the word it was struck
  through and the word it became, and how many more places.
* ``draw_changes(original, corrected)`` -- the whole page: the corrected text with every change in its
  place, long unchanged runs folded behind their count, and a switch to the two texts side by side. A page
  read anew almost whole opens on the two texts.

Everything is escaped here; the readings carry ``translate="no"``. Used by the Community page and by My
Edits & Comments (web/pages/corrections.py). Styles: ``.cw-*`` in web/static/common.css.
Tests: tests/test_changed_words.py.
"""
from __future__ import annotations

from html import escape
from typing import Optional

from nicegui import ui

from shared.text_changes import IN, OUT, Comparison, Fold, compare, folded
from web.translations import tr
from web.verbatim import ATTR as VERBATIM

#: The words of one change shown in a list; a longer one is cut.
BRIEF_WORDS = 6
#: The tag and the class of each side of a change.
_TAGS = {OUT: ('del', 'cw-out'), IN: ('ins', 'cw-in')}


def _cut(text: str) -> str:
    words = text.split()
    return ' '.join(words[:BRIEF_WORDS]) + (' …' if len(words) > BRIEF_WORDS else '')


def _marked(kind: str, text: str) -> str:
    tag = _TAGS.get(kind)
    return f'<{tag[0]} class="{tag[1]}">{escape(text)}</{tag[0]}>' if tag else escape(text)


def places_text(count: int) -> str:
    """How many places changed, as a sentence of its own."""
    return tr('1 place changed') if count == 1 else tr('{n} places changed').format(n=count)


def brief_html(comparison: Comparison, total: Optional[int] = None) -> str:
    """The first change of *comparison*, and how many more there are of *total* (this page's when None)."""
    total = len(comparison.changes) if total is None else total
    if comparison.same_words:
        return f'<span class="cw-more">{escape(tr("Only the line breaks changed"))}</span>'
    if comparison.rewritten and len(comparison.changes[0].after.split()) > BRIEF_WORDS:
        return f'<span class="cw-more">{escape(tr("Most of the page read anew"))}</span>'
    # A change with both sides says the most in one line
    change = next((c for c in comparison.changes if c.before and c.after), comparison.changes[0])
    parts = [_marked(OUT, _cut(change.before)) if change.before else '', _marked(IN, _cut(change.after)) if change.after else '']
    if not (change.before and change.after):
        parts = [escape(change.lead), *filter(None, parts), escape(change.tail)]
    words = f'<span class="cw-words" dir="rtl" {VERBATIM}>{" ".join(filter(None, parts))}</span>'
    more = total - 1
    if more > 0:
        text = tr('and 1 more place') if more == 1 else tr('and {n} more places').format(n=more)
        words += f' <span class="cw-more">{escape(text)}</span>'
    return words


def _line_html(line: tuple) -> str:
    return f'<div class="cw-line">{" ".join(_marked(kind, text) for kind, text in line)}</div>'


def marked_html(comparison: Comparison) -> str:
    """The corrected page with every change in its place."""
    out = []
    for item in folded(comparison.lines):
        if isinstance(item, Fold):
            count = tr('{n} lines without a change').format(n=len(item.lines))
            out.append(f'<details class="cw-fold"><summary>{escape(count)}</summary>'
                       f'{"".join(map(_line_html, item.lines))}</details>')
        else:
            out.append(_line_html(item))
    return f'<div class="cw-text" dir="rtl" {VERBATIM}>{"".join(out)}</div>'


def _whole_html(title: str, text: str) -> str:
    return (f'<div class="cw-side"><div class="cw-side-title">{escape(title)}</div>'
            f'<div class="cw-text cw-plain" dir="rtl" {VERBATIM}>{escape(text or "") or "—"}</div></div>')


def draw_changes(original: Optional[str], corrected: Optional[str]) -> None:
    """Draw the page's changes in the current container."""
    comparison = compare(original, corrected)
    both = comparison.rewritten or comparison.same_words

    with ui.element('div').classes('cw w-full'):
        with ui.element('div').classes('cw-head'):
            count = ui.label(tr('Only the line breaks changed') if comparison.same_words else
                             tr('Most of the page read anew') if comparison.rewritten else
                             places_text(len(comparison.changes))).classes('cw-count')
            count.props('data-testid="cw-count"')
            view = ui.toggle({'marked': tr('Changes marked'), 'both': tr('Side by side')},
                             value='both' if both else 'marked').props('dense no-caps unelevated').classes('cw-view')
        marked = ui.html(marked_html(comparison), sanitize=False).classes('w-full')
        sides = ui.html(f'<div class="cw-sides">{_whole_html(tr("Automatic reading"), original or "")}'
                        f'{_whole_html(tr("Corrected reading"), corrected or "")}</div>',
                        sanitize=False).classes('w-full')
        marked.bind_visibility_from(view, 'value', value='marked')
        sides.bind_visibility_from(view, 'value', value='both')


__all__ = ['brief_html', 'draw_changes', 'marked_html', 'places_text']
