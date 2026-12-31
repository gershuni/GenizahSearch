# -*- coding: utf-8 -*-
"""Joins Lab, a simple search: one box, as on the Search page -- a word or a phrase, the kind of matching, and
how many words may stand between two of them. "Line by line" (web/components/joins_builder.py) is the other
half of the same way. It may look in the page's first or last lines alone.

A ``|`` beside a word says that it starts a line or ends one (shared/line_marks.py); in Regex it is "or".
``query()`` says what the engine is asked, in the shape the line-by-line form's ``build_query`` has. Tests:
tests/test_joins_simple.py.
"""
from __future__ import annotations

from html import escape
from typing import Any, Callable

from nicegui import ui

from shared.indexer import EDGE_LINES
from shared.joins_lab import BuilderRow, SideQuery
from shared.line_marks import edges, lines_of
from web.components import option_help
from web.components.joins_builder import (
    Choice, SEARCH_TYPE_LABELS, SEARCH_TYPES, about_matching, build_side_query, line_marks_hint, plain_words,
)
from web.joins_lab_storage import MAX_GAP, MAX_TEXT_CHARS, clean_text_search
from web.pages.joins_sentence import search_sentence
from web.translations import tr

_PAGE_PLACES = (('anywhere', 'Anywhere'), ('first', 'First lines'), ('last', 'Last lines'))
#: The engine's mode of each kind (web.search_defaults.engine_mode names the website's whole-word Exact).
_MODES = {'exact': 'exact', 'variants': 'variants', 'fuzzy': 'fuzzy', 'regex': 'Regex'}


class SimpleForm:
    """Builds itself into the current slot. ``on_submit``: Enter in the box; ``on_change``: anything changed."""

    def __init__(self, *, on_submit: Callable[[], Any], on_change: Callable[[], Any]) -> None:
        self._on_change = on_change
        self.kind, self.page = 'exact', 'anywhere'
        with ui.element('div').classes('jl-simple').mark('joins-simple') as self.box:
            self.input = ui.input(placeholder=tr('A word or a phrase')).props(
                f'outlined dense dir=rtl maxlength={MAX_TEXT_CHARS} autocomplete=off spellcheck=false '
                f'aria-label="{tr("A word or a phrase")}"').classes('w-full jl-simple-box jl-rtl-field').mark(
                'joins-simple-box')
            self.input.on_value_change(lambda: on_change())
            self.input.on('keydown.enter', on_submit).props('enterkeyhint=search')
            self._hint = line_marks_hint().classes('jl-fill-tip')
            with ui.element('div').classes('jl-builder-head'):
                with ui.element('div').classes('jl-field'):
                    with ui.element('div').classes('jl-field-label'):
                        ui.label(tr('Matching'))
                        about_matching()
                    self._choice = Choice([(k, SEARCH_TYPE_LABELS[k]) for k in SEARCH_TYPES], self.kind,
                                          self._set_kind, label=tr('Matching'), marker='joins-simple-matching',
                                          after=_syntax_help)
                with ui.element('div').classes('jl-field') as self._gap_field:
                    ui.label(tr('Words between them')).classes('jl-field-label')
                    self.gap = ui.number(value=0, min=0, max=MAX_GAP, step=1, format='%d').props(
                        f'outlined dense aria-label="{tr("Words between them")}"').classes('jl-gap-count').mark(
                        'joins-simple-gap')
                    self.gap.on_value_change(lambda: on_change())
                with ui.element('div').classes('jl-field') as field:
                    ui.label(tr('Place on the page')).classes('jl-field-label')
                    self._page_choice = Choice(_PAGE_PLACES, self.page, self._set_page, label=tr('Place on the page'),
                                               marker='joins-simple-page')
                field.tooltip(tr('The first or the last {n} lines of the page').format(n=EDGE_LINES))

    def _set_kind(self, kind: str) -> None:
        self.kind = kind
        self._show_kind()
        self._on_change()

    def _set_page(self, page: str) -> None:
        self.page = page
        self._page_choice.show(page)
        self._on_change()

    def _show_kind(self) -> None:
        self._choice.show(self.kind)
        self._gap_field.set_visibility(self.kind not in ('regex', 'responsa'))   # their own syntax says it
        self._hint.set_visibility(self.kind not in ('fuzzy', 'regex'))

    def text(self) -> str:
        return str(self.input.value or '').strip()

    def is_empty(self) -> bool:
        return not self.text()

    def between(self) -> int:
        """How many words may stand between two of the phrase's words."""
        try:
            return max(0, min(MAX_GAP, int(self.gap.value or 0))) if self.kind not in ('regex', 'responsa') else 0
        except (TypeError, ValueError):
            return 0

    def query(self, variants: bool) -> dict:
        """One text, ``{'kind': 'simple', 'mode', 'query'}``, or lines of words, ``{'kind': 'responsa', 'side'}``;
        *variants*: Advanced's own "Spelling may differ"."""
        text = self.text()
        if self.kind == 'responsa':
            # As typed: its signs, its | and its [3] are the engine's to read.
            return {'kind': 'responsa', 'side': SideQuery(rows=(BuilderRow(term=text),), variants=variants)}
        lines = lines_of(text) if self.kind != 'regex' else [(text, False, False)]
        # Lines of words for a place in the line: they can have several places, and run over one page alone.
        if self.kind in ('exact', 'variants') and (len(lines) > 1 or any(s or e for _w, s, e in lines)):
            return {'kind': 'responsa', 'side': build_side_query(
                _as_lines([(plain_words(w), s, e) for w, s, e in lines], self.between()),
                self.kind == 'variants', None)}
        return {'kind': 'simple', 'mode': _MODES[self.kind], 'query': ' '.join(words for words, _s, _e in lines)}

    def place(self) -> str:
        """Where the text stands on its page and in its line, for ``execute_search`` ('first_lines+line_start')."""
        page = {'first': 'first_lines', 'last': 'last_lines'}.get(self.page)
        line = self._place_in_line()
        return line if page is None else page if line == 'anywhere' else f'{page}+{line}'

    def _place_in_line(self) -> str:
        """Where in its line one text stands; lines of words say it themselves."""
        if self.kind == 'regex' or self.query(False)['kind'] == 'responsa':
            return 'anywhere'
        _words, starts, ends = edges(self.text())
        return 'line_start' if starts else 'line_end' if ends else 'anywhere'

    def state(self) -> dict:
        return {'q': self.text(), 'type': self.kind, 'gap': self.between(),
                **({'page': self.page} if self.page != 'anywhere' else {})}

    def restore(self, raw: Any) -> None:
        """Fill the form from a kept or linked state; anything unreadable leaves it as new."""
        kept = clean_text_search(raw)
        self.kind = kept.get('type', 'exact')
        self.input.value = kept.get('q', '')
        self.gap.value = kept.get('gap', 0)
        self.page = kept.get('page', 'anywhere')
        self._page_choice.show(self.page)
        self._show_kind()

    def reset(self) -> None:
        self.restore(None)


def _as_lines(lines: list, between: int) -> list[dict]:
    """Lines of words as the line-by-line form keeps them, *between* words allowed after each word."""
    return [{'words': [{'term': word, 'mods': {}, 'gap_to_next_word': between}
                       for word in (words.split() if between else [words])],
             'line_start': starts, 'line_end': ends, 'gap_to_next_line': 0} for words, starts, ends in lines]


def lines_state(state: dict, variants: bool) -> dict:
    """The simple search's *state* as the line-by-line form's, when a ``|`` makes it one of lines; {} otherwise."""
    kind, text = state.get('type'), str(state.get('q') or '')
    if '|' not in text or '[|' in text or kind not in ('exact', 'variants', 'responsa'):
        return {}
    return {'search_type': kind, 'lines_state': _as_lines(lines_of(text), 0), 'variants_on': variants}


def _syntax_help(kind: str) -> None:
    if kind == 'responsa':
        option_help.button('standard_syntax', omit=('Tabular Search',))
    elif kind == 'regex':
        option_help.button('regex')


def simple_sentence(state: dict, variants: bool) -> str:
    """The search in words, as HTML; '' with nothing typed."""
    text, kind = str(state.get('q') or '').strip(), state.get('type')
    if not text:
        return ''
    where = {'first': ' ' + tr('Only in the first {n} lines of a page.').format(n=EDGE_LINES),
             'last': ' ' + tr('Only in the last {n} lines of a page.').format(n=EDGE_LINES)}.get(state.get('page'), '')
    in_lines = lines_state(state, variants)
    if in_lines or (kind == 'fuzzy' and '|' in text):
        return search_sentence(in_lines or {'search_type': kind, 'single_text': text}) + where
    words = f'<b dir="rtl" translate="no">{escape(text)}</b>'
    if kind in ('fuzzy', 'regex'):
        return tr('Pages that have {words}, or nearly: a letter or two may differ.' if kind == 'fuzzy'
                  else 'Pages where something matches {words}.').format(words=words) + where
    out = tr('Pages that have {words}.').format(words=words)
    if state.get('gap') and len(text.split()) > 1:
        out += ' ' + tr('Up to {n} words may stand between them.').format(n=state['gap'])
    if kind == 'variants' or (kind == 'responsa' and variants):
        out += ' ' + tr('Other spellings count too.')
    return out + where


__all__ = ['SimpleForm', 'lines_state', 'simple_sentence']
