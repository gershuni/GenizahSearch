# -*- coding: utf-8 -*-
"""A correction drawn as what it changed (``shared.text_changes`` compares; this draws).

* ``brief_html(original, corrected)`` -- one line for a list: the first change, the word it was struck
  through and the word it became, and how many more places.
* ``draw_changes(original, corrected)`` -- the whole page: the corrected text with every change in its
  place, long unchanged runs folded behind their count, and a switch to the two texts side by side, where the
  words that differ have a pale ground that can be taken off ("Mark the changes"). A page read anew almost
  whole opens on the two texts, without the marks: they would cover it.

Everything is escaped here; the readings carry ``translate="no"``. Used by the Community page and by My
Edits & Comments (web/pages/corrections.py). Styles: ``.cw-*`` in web/static/common.css.
Tests: tests/render_smoke/test_changed_words.py.
"""
from __future__ import annotations

from html import escape
from typing import Optional

from nicegui import ui

from shared.text_changes import IN, OUT, SAME, Comparison, Fold, brief, compare, folded, sides
from web.translations import tr
from web.verbatim import ATTR as VERBATIM

#: The tag and the class of each side of a change.
_TAGS = {OUT: ('del', 'cw-out'), IN: ('ins', 'cw-in')}
#: The two texts side by side: the words that are only in this one.
_PALE = {OUT: 'cw-was', IN: 'cw-now'}


def _marked(kind: str, text: str) -> str:
    tag = _TAGS.get(kind)
    return f'<{tag[0]} class="{tag[1]}">{escape(text)}</{tag[0]}>' if tag else escape(text)


def places_text(count: int) -> str:
    """How many places changed, as a sentence of its own."""
    return tr('1 place changed') if count == 1 else tr('{n} places changed').format(n=count)


def brief_html(comparison: Comparison, total: Optional[int] = None) -> str:
    """The first change of *comparison*, and how many more there are of *total* (this page's when None)."""
    total = len(comparison.changes) if total is None else total
    line = brief(comparison)
    if not line:
        said = tr('Only the line breaks changed') if comparison.same_words else tr('Most of the page read anew')
        return f'<span class="cw-more">{escape(said)}</span>'
    words = f'<span class="cw-words" dir="rtl" {VERBATIM}>{" ".join(_marked(kind, text) for kind, text in line)}</span>'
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


def _whole_html(title: str, pieces: tuple) -> str:
    text = ''.join(escape(text) if kind == SAME else f'<span class="{_PALE[kind]}">{escape(text)}</span>'
                   for kind, text in pieces)
    return (f'<div class="cw-side"><div class="cw-side-title">{escape(title)}</div>'
            f'<div class="cw-text cw-plain" dir="rtl" {VERBATIM}>{text or "—"}</div></div>')


def sides_html(original: Optional[str], corrected: Optional[str]) -> str:
    """The two readings whole, side by side, the words that differ marked in each."""
    before, after = sides(original, corrected)
    return _whole_html(tr('Automatic reading'), before) + _whole_html(tr('Corrected reading'), after)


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
            with ui.element('div').classes('cw-choices'):
                if comparison.changes:
                    pale = ui.checkbox(tr('Mark the changes'), value=not comparison.rewritten).props(
                        'dense data-testid="cw-pale"')
                view = ui.toggle({'marked': tr('In one text'), 'both': tr('Side by side')},
                                 value='both' if both else 'marked').props('dense no-caps unelevated').classes('cw-view')
        marked = ui.html(marked_html(comparison), sanitize=False).classes('w-full')
        whole = ui.html(sides_html(original, corrected), sanitize=False).classes('cw-sides w-full')
        marked.bind_visibility_from(view, 'value', value='marked')
        whole.bind_visibility_from(view, 'value', value='both')
        if comparison.changes:
            pale.bind_visibility_from(view, 'value', value='both')
            whole.classes(add='' if pale.value else 'is-unmarked')
            pale.on_value_change(lambda e: whole.classes(add='' if e.value else 'is-unmarked',
                                                         remove='is-unmarked' if e.value else ''))


__all__ = ['brief_html', 'draw_changes', 'marked_html', 'places_text', 'sides_html']
