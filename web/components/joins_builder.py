# -*- coding: utf-8 -*-
"""Joins Lab line-builder widget (web).

Provides:
  _apply_modifiers_to_term(term, mods) -> str
      Pure helper: applies per-word modifier flags to a user-typed term before
      constructing a BuilderRow. Desktop parity: wildcard_prefix is NOT
      applied to slash-groups (multi-token terms containing '/').

  build_side_query(lines_state, variants, page_position) -> Optional[SideQuery]
      Converts a lines-with-words state list into a SideQuery.
      Each entry in lines_state:
        {
          'words': [{'term': str, 'mods': dict, 'gap_to_next_word': int}, ...],
          'line_start': bool,
          'line_end': bool,
          'gap_to_next_line': int,
        }
      Returns None when no word in any line has a non-empty term.

  create_joins_builder(...) -> dict
      The Joins Lab's search form ("Build a search"): the kind of matching, the place on
      the page, and a row for each line of the missing piece -- its words with their
      options, where in the line they stand, and how many lines come before the next.
      Its docstring lists the handle.

No raw app.storage.user access. All per-user state is closure-local.
"""
from __future__ import annotations

import copy
import re
from typing import Optional

from nicegui import ui

from shared.joins_lab import BuilderRow, SideQuery
from shared.line_marks import edges, marked_lines
from web.components import option_help
from web.translations import is_rtl, tr


# ---------------------------------------------------------------------------
# Pure modifier-hoist helper
# ---------------------------------------------------------------------------

def _apply_modifiers_to_term(term: str, mods: dict) -> str:
    """Apply per-word modifier flags to a user-typed term.

    Desktop parity: desktop/join_workbench.py:1272-1347.

    The web builder accepts a single text field (Responsa syntax):
      - space = token sequence, a/b = OR-alternatives
      - '/' inside a term makes it a slash-group (wrapped in parens)

    Modifier application order (mirrors genizah_core.py:6014-6027):
      negation -> returns '-{wrapped}' immediately (overrides all other mods)
      else:
        plene         -> '%' prefix
        prefix        -> '#' prefix
        suffix        -> '#' suffix (appended)
        wildcard_prefix -> '*' prefix  (ONLY when NOT a slash-group)
        wildcard_suffix -> '*' suffix (appended)

    line_start / line_end are NOT text transforms - they become BuilderRow flags
    and are handled in build_side_query().
    """
    t = term.strip()
    if not t:
        return t

    # Determine if this is a slash-group (multi-token alternative expression).
    # has_slash_group: ANY '/' makes it a slash group — including an ALREADY-wrapped
    # '(א/ב)'. is_group (whether WE need to add parens) excludes the pre-wrapped
    # form. The wildcard-prefix guard must key off has_slash_group, not
    # is_group, or '*' wrongly applies to a pre-wrapped '(א/ב)'
    has_slash_group = '/' in t
    is_group = has_slash_group and not t.startswith('(')
    wrapped = f'({t})' if is_group else t

    if mods.get('negation'):
        return f'-{wrapped}'

    if mods.get('plene'):
        wrapped = f'%{wrapped}'
    if mods.get('prefix'):
        wrapped = f'#{wrapped}'
    if mods.get('suffix'):
        wrapped = f'{wrapped}#'
    # wildcard_prefix NOT supported on slash-groups (parity - parser limitation)
    if mods.get('wildcard_prefix') and not has_slash_group:
        wrapped = f'*{wrapped}'
    if mods.get('wildcard_suffix'):
        wrapped = f'{wrapped}*'

    return wrapped


# ---------------------------------------------------------------------------
# Word/line model helpers
# ---------------------------------------------------------------------------

def _default_word() -> dict:
    """Return a new default word-state dict."""
    return {'term': '', 'mods': {}, 'gap_to_next_word': 0}


def _default_line() -> dict:
    """Return a new default line-state dict (one empty word)."""
    return {
        'words': [_default_word()],
        'line_start': False,
        'line_end': False,
        'gap_to_next_line': 0,
    }


def _normalize_word_mods(mods: dict) -> dict:
    """Return a mods dict with all expected keys present (defaulting to False)."""
    keys = ('prefix', 'suffix', 'plene', 'wildcard_prefix', 'wildcard_suffix', 'negation')
    return {k: bool(mods.get(k, False)) for k in keys}


def _coerce_gap_int(val) -> int:
    """Coerce a persisted gap value to a non-negative int (0 on anything odd)."""
    try:
        n = int(val or 0)
        return n if n >= 0 else 0
    except (TypeError, ValueError):
        return 0


def _normalize_word(raw) -> dict:
    """Coerce a (possibly malformed/legacy) word dict to the current schema."""
    if not isinstance(raw, dict):
        return _default_word()
    term = raw.get('term', '')
    mods = raw.get('mods', {})
    return {
        'term': str(term) if term is not None else '',
        'mods': dict(mods) if isinstance(mods, dict) else {},
        'gap_to_next_word': _coerce_gap_int(raw.get('gap_to_next_word', 0)),
    }


def _normalize_line(raw) -> dict:
    """Coerce a (possibly malformed/legacy) line dict to the current line schema.

    RESTORE TOLERANCE: persisted state written by an older builder schema (e.g.
    before the word-level model) — or any partial blob — may lack ``'words'`` or
    carry malformed entries. A session restore must NEVER crash the page on stale
    state (the observed ``KeyError: 'words'`` in _render_line), so every required
    key is defaulted and at least one word is guaranteed.
    """
    if not isinstance(raw, dict):
        return _default_line()
    raw_words = raw.get('words')
    if isinstance(raw_words, list) and raw_words:
        words = [_normalize_word(w) for w in raw_words]
    else:
        words = [_default_word()]
    return {
        'words': words,
        'line_start': bool(raw.get('line_start', False)),
        'line_end': bool(raw.get('line_end', False)),
        'gap_to_next_line': _coerce_gap_int(raw.get('gap_to_next_line', 0)),
    }


def _toggle_line_anchor(line: dict, which: str) -> None:
    """Toggle a line's 'line_start'/'line_end' anchor in place, mutually exclusive.

    ⊢ and ⊣ are exclusive (a line is anchored to its start OR its end, not both),
    and either can be cleared (clicking the active one turns it off → both off).
    Selecting one clears the other.
    """
    other = 'line_end' if which == 'line_start' else 'line_start'
    new_val = not line.get(which, False)
    line[which] = new_val
    if new_val:
        line[other] = False


# ---------------------------------------------------------------------------
# Lines-with-words -> SideQuery converter (word-level model)
# ---------------------------------------------------------------------------

def build_side_query(
    lines_state: list,
    variants: bool,
    page_position: Optional[str],
) -> Optional[SideQuery]:
    """Build a SideQuery from a list of line-state dicts.

    Each entry in lines_state:
      {
        'words': [
          {'term': str, 'mods': dict, 'gap_to_next_word': int},
          ...
        ],
        'line_start': bool,
        'line_end': bool,
        'gap_to_next_line': int,
      }

    For each line: hoist each word via _apply_modifiers_to_term, join them with
    [N] word-gap tokens (gap > 0) or plain space (gap == 0), then build ONE
    BuilderRow(term=line_term, line_start=..., line_end=..., gap_to_next=...).

    Returns None when no word in any line has a non-empty stripped term.
    """
    builder_rows = []
    for line in lines_state:
        words = line.get('words', [])
        hoisted_parts = []
        for w in words:
            h = _apply_modifiers_to_term(w.get('term', ''), w.get('mods', {}))
            hoisted_parts.append((h, int(w.get('gap_to_next_word', 0) or 0)))

        # Build the line term: join words with [N] gap tokens or spaces
        # Each element is (hoisted_term, gap_to_next) where gap applies AFTER this word
        line_tokens = []
        for i, (h, gap) in enumerate(hoisted_parts):
            if h:  # skip empty words
                line_tokens.append(h)
                # If not last word and there is a gap, emit [N] gap marker
                if i < len(hoisted_parts) - 1:
                    next_gap = gap
                    if next_gap > 0:
                        line_tokens.append(f'[{next_gap}]')

        if not line_tokens:
            # Entire line is empty - still create a BuilderRow with empty term
            # (empty-builder guard below will catch it)
            line_term = ''
        else:
            line_term = ' '.join(line_tokens)

        builder_rows.append(BuilderRow(
            term=line_term,
            line_start=bool(line.get('line_start', False)),
            line_end=bool(line.get('line_end', False)),
            gap_to_next=int(line.get('gap_to_next_line', 0) or 0),
        ))

    # Empty-builder guard: if no row has a non-empty stripped term, return None
    if not any(r.term.strip() for r in builder_rows):
        return None

    return SideQuery(
        rows=tuple(builder_rows),
        variants=variants,
        page_position=page_position,
    )


# ---------------------------------------------------------------------------
# NiceGUI widget factory
# ---------------------------------------------------------------------------

# Labels are looked up at REQUEST time (inside create_joins_builder), never at import:
# tr() reads the visitor's language, set per page by web/main.py.
_TEXT_POSITION_KEYS = ['anywhere', 'start', 'end', 'line_start', 'line_end']
#: The place on the page, for every kind of matching.
_PAGE_PLACES = (('anywhere', 'Anywhere'), ('start', 'Top'), ('end', 'Bottom'))
#: The place in the line; a line of words keeps it as its line_start / line_end.
_LINE_PLACES = (('any', 'Anywhere in the line'), ('start', 'Starts it'), ('end', 'Ends it'))


def _coerce_text_position(v) -> str:
    """Normalize a Text-Position value to a known option KEY string.

    A kept session or a link may hold anything, among them the option object
    ``{'label': ..., 'value': ...}`` an older form once stored; anything unrecognized
    is ``'anywhere'``.
    """
    if isinstance(v, dict):
        v = v.get('value', 'anywhere')
    return v if v in _TEXT_POSITION_KEYS else 'anywhere'


# Per-WORD modifier symbol table
# Each entry: (mod_key, symbol, tr_label_key, tr_tooltip_key)
_WORD_MOD_TABLE = [
    ('prefix',          '#_',  lambda: tr('Prefix'),           lambda: tr('May carry a prefix')),
    ('suffix',          '_#',  lambda: tr('Suffix'),           lambda: tr('May carry a suffix')),
    ('plene',           '%',   lambda: tr('Plene / defective'), lambda: tr('Plene / defective spelling variants')),
    ('wildcard_prefix', '*_',  lambda: tr('Wildcard before'),  lambda: tr('Wildcard before')),
    ('wildcard_suffix', '_*',  lambda: tr('Wildcard after'),   lambda: tr('Wildcard after')),
    ('negation',        '−',   lambda: tr('Negation'),         lambda: tr('Must NOT appear')),
]

# The kinds of matching. 'exact', 'variants' and 'responsa' (Advanced) are searches for
# lines of words; 'fuzzy' and 'regex' for one text, which runs as the Search page's.
# In 'exact' and 'variants' a word is what is typed; in 'responsa' the signs of the
# Advanced syntax (#, *, %, -, /) may be typed in the boxes too.
SEARCH_TYPES = ['exact', 'variants', 'fuzzy', 'regex', 'responsa']
_LINE_TYPES = ('exact', 'variants', 'responsa')
SEARCH_TYPE_LABELS = {
    'responsa': 'Advanced',
    'exact': 'Exact',
    'variants': 'Variants',
    'fuzzy': 'Fuzzy',
    'regex': 'Regex',
}
# One text, or one plain line of words -> the engine mode for execute_search(mode=...).
# 'regex' -> 'Regex' (the engine checks the capitalized literal).
_SIMPLE_TYPE_TO_ENGINE_MODE = {
    'exact': 'exact',
    'variants': 'variants',
    'fuzzy': 'fuzzy',
    'regex': 'Regex',
}
#: The most lines, or words, between two of them.
MAX_BETWEEN = 20
#: The Advanced syntax's signs; its "[3]" is a distance, any other bracket is the text's own.
_SIGNS_RE = re.compile(r'\[\|?\d*\]|[#%*|()/]|(?<!\S)-')

# Advanced operator legend: the operators and meanings the Search page lists
# (web/pages/search.py). Operators are literal (Hebrew מילה = "word"); meanings
# go through tr().
_RESPONSA_SYNTAX_OPS = [
    ('#מילה', 'prefix'),
    ('מילה#', 'suffix'),
    ('%מילה', 'plene'),
    ('*מילה / מילה*', 'wildcard'),
    ('(א/ב)', 'OR'),
    ('-מילה', 'Exclude'),
    ('|מילה', 'Line starts'),
    ('מילה|', 'Line ends'),
]


def _responsa_syntax_tooltip() -> str:
    """The word box's tooltip in Advanced: its signs as the Search page lists them."""
    legend = '  ·  '.join(f'{op} = {tr(mk)}' for op, mk in _RESPONSA_SYNTAX_OPS)
    return (
        tr('Advanced syntax') + ': ' + legend + '. '
        + tr('Space separates words; click the gear icon for the same options per word.')
    )


def plain_words(term: str) -> str:
    """*term* with the Advanced syntax's signs out: what Exact and Variants search for."""
    return ' '.join(_SIGNS_RE.sub(' ', term or '').split())


def one_plain_line(lines: list) -> Optional[dict]:
    """The only line with words, when it is one box with no option: such a search runs as
    the Search page's Exact or Variants does. None for any other form."""
    filled = [line for line in lines
              if any(str(w.get('term') or '').strip() for w in line.get('words') or [])]
    if len(filled) != 1:
        return None
    words = [w for w in filled[0]['words'] if str(w.get('term') or '').strip()]
    if len(words) != 1 or any((words[0].get('mods') or {}).values()):
        return None
    return filled[0]


def move_edge_to_lines(lines: list, position: str) -> str:
    """'line_start' / 'line_end' of older sessions and links, which said it of the whole
    search: the first (last) line with words now says it. Returns the place on the page."""
    if position not in ('line_start', 'line_end'):
        return position
    filled = [line for line in lines
              if any(str(w.get('term') or '').strip() for w in line.get('words') or [])] or lines
    line = filled[0] if position == 'line_start' else filled[-1]
    if not (line.get('line_start') or line.get('line_end')):
        line[position] = True
    return 'anywhere'


def between_label(n: int, what: str) -> str:
    """The button between two lines or two words, and each choice of its menu."""
    if what == 'lines':
        return (tr('on the next line') if n == 0 else tr('1 line between') if n == 1
                else tr('{n} lines between').format(n=n))
    return (tr('right after it') if n == 0 else tr('up to 1 word between') if n == 1
            else tr('up to {n} words between').format(n=n))


def _between(value: int, what: str, on_pick) -> None:
    """The button between two lines (words) with its menu."""
    with ui.button(between_label(value, what), icon='south' if what == 'lines' else None, color=None).props(
            'flat dense no-caps icon-right=arrow_drop_down').classes('jl-between').mark(
            f'joins-between-{what}') as button:
        with ui.menu().props('auto-close max-height=260px'):
            for n in range(MAX_BETWEEN + 1):
                ui.menu_item(between_label(n, what), on_click=lambda _e=None, k=n: _pick(k))

    def _pick(n: int) -> None:
        button.set_text(between_label(n, what))
        on_pick(n)


class Choice:
    """A row of choices, one of them on (the drawing's joined buttons)."""

    def __init__(self, options, value: str, on_pick, *, label: str, marker: str, after=None) -> None:
        self._buttons: dict = {}
        with ui.element('div').classes('jl-seg').props(f'role=radiogroup aria-label="{label}"').mark(marker):
            for key, text in options:
                self._buttons[key] = ui.button(tr(text), color=None).props(
                    'flat dense no-caps role=radio').classes('jl-seg-item').on(
                    'click', lambda _e=None, k=key: on_pick(k))
                if after is not None:
                    after(key)
        self.show(value)

    def show(self, value: str) -> None:
        for key, button in self._buttons.items():
            on = key == value
            button.classes(add='is-on' if on else None, remove=None if on else 'is-on')
            button.props(f'aria-checked={"true" if on else "false"}')


def create_joins_builder(
    allow_page_position: bool = True,
    on_submit=None,
    show_search_type: bool = True,
    on_type_change=None,
) -> dict:
    """The search form, built into the current slot.

    show_search_type: True for the fragment's own side, with the kinds of matching (Exact at
    first). False for the leaf's other side, whose search is always the lines of words, their
    signs included ('responsa').
    allow_page_position: False leaves out the place on the page.
    on_type_change(kind): on every change of the kind, and once when the form is built.

    Returns a handle dict:
      container             the form's element
      build_query(plain=True)
                            {'kind': 'responsa', 'side': SideQuery | None} for lines of words;
                            {'kind': 'simple', 'mode': <engine mode>, 'query': str} for one text
                            and for one plain line (*plain* False: that too as lines of words)
      build_side_query()    the lines of words as a SideQuery; None for Fuzzy and Regex
      get_search_type()     'exact' | 'variants' | 'fuzzy' | 'regex' | 'responsa'
      get_mode()            'exact' | 'variants' | 'fuzzy' | 'regex'
      get_text_position()   for execute_search: 'anywhere' | 'start' | 'end' | 'line_start' | 'line_end'
      is_empty()            no words typed
      set_variants(on)      Advanced's "Spelling may differ" (the page's own box)
      reset()               one empty line, Exact, anywhere
      get_state() / set_state(state)
                            a plain, JSON-ready snapshot; set_state reads older ones too and
                            calls no on_change
      on_change(cb)         cb() after every change the reader makes
    """
    first_type = 'exact' if show_search_type else 'responsa'
    # In-memory state (closure-local, not app.storage.user)
    lines_state: list = [_default_line()]
    type_state: dict = {'type': first_type}
    variants_state: dict = {'on': False}         # Advanced's own; Variants is a type
    single_state: dict = {'text': ''}            # Fuzzy's and Regex's one text
    position_state: dict = {'value': 'anywhere'}

    _on_change_cbs: list = []

    def _fire_on_change() -> None:
        for _cb in _on_change_cbs:
            try:
                _cb()
            except Exception:  # noqa: BLE001 - one listener's fault is not the form's
                pass

    # ---- what the form says ----------------------------------------------

    def _is_lines() -> bool:
        return type_state['type'] in _LINE_TYPES

    def _get_search_type() -> str:
        return type_state['type']

    def _variants() -> bool:
        return type_state['type'] == 'variants' or (type_state['type'] == 'responsa' and variants_state['on'])

    def _get_mode() -> str:
        if _is_lines():
            return 'variants' if _variants() else 'exact'
        return type_state['type']

    def _is_empty() -> bool:
        if not _is_lines():
            return not single_state['text'].strip()
        return not any(str(w.get('term') or '').strip() for line in lines_state for w in line['words'])

    def _page_place() -> str:
        return position_state['value'] if allow_page_position else 'anywhere'

    def _plain_line() -> Optional[dict]:
        """The line of a search that runs as the Search page's Exact or Variants."""
        if type_state['type'] not in ('exact', 'variants'):
            return None
        line = one_plain_line(marked_lines(lines_state))
        if line is None or line['line_start'] or line['line_end']:
            return None      # a place in the line: as one text the engine finds few of the pages that have it there
        return line

    def _get_text_position() -> str:
        """Where execute_search is to look. Lines of words say their own place in the line
        (compose() writes it into the query); Fuzzy's one text says it here."""
        if type_state['type'] == 'fuzzy':
            _words, starts, ends = edges(single_state['text'])
            if starts or ends:
                return 'line_start' if starts else 'line_end'
        return _coerce_text_position(_page_place())

    def _build_sq() -> Optional[SideQuery]:
        if not _is_lines():
            return None
        lines = marked_lines(lines_state)
        if type_state['type'] != 'responsa':
            lines = [{**line, 'words': [{**w, 'term': plain_words(str(w.get('term') or ''))}
                                        for w in line['words']]} for line in lines]
        place = _page_place()
        return build_side_query(_with_words(lines), _variants(), place if place in ('start', 'end') else None)

    def _build_query(plain: bool = True) -> dict:
        kind = type_state['type']
        if not _is_lines():
            text = single_state['text'].strip()
            return {'kind': 'simple', 'mode': _SIMPLE_TYPE_TO_ENGINE_MODE[kind],
                    'query': edges(text)[0] if kind == 'fuzzy' else text}      # in Regex a | is "or"
        line = _plain_line() if plain else None
        if line is not None:
            text = next(str(w['term']) for w in line['words'] if str(w.get('term') or '').strip())
            return {'kind': 'simple', 'mode': _SIMPLE_TYPE_TO_ENGINE_MODE[kind], 'query': text.strip()}
        return {'kind': 'responsa', 'side': _build_sq()}

    # ---- lines and words --------------------------------------------------

    refs: dict = {'lines': None, 'type': None, 'place': None, 'single': None, 'single_place': None,
                  'lines_box': None, 'single_box': None}
    _sym_rows: dict = {}     # (line, word) -> the row of its options' signs
    _line_places: dict = {}  # line -> its choice of place

    def _render_all() -> None:
        """Draw every line. For a line or a word added or taken away, never for typing."""
        box = refs['lines']
        box.clear()
        _sym_rows.clear()
        with box:
            for li in range(len(lines_state)):
                if li:
                    with ui.element('div').classes('jl-lines-between'):
                        _between(lines_state[li - 1]['gap_to_next_line'], 'lines',
                                 lambda n, i=li - 1: _set_line_gap(i, n))
                _render_line(li)
            with ui.element('div').classes('jl-lines-foot'):
                ui.button(tr('Add a line'), icon='add', on_click=lambda: _add_line()).props(
                    'flat dense no-caps').classes('jl-link').mark('joins-add-line')

    def _set_line_gap(li: int, n: int) -> None:
        lines_state[li]['gap_to_next_line'] = n
        _fire_on_change()

    def _render_line(li: int) -> None:
        line = lines_state[li]
        if not line.get('words'):
            line['words'] = [_default_word()]
        with ui.element('div').classes('jl-bline').mark('joins-line'):
            ui.label(tr('Line {n}').format(n=li + 1)).classes('jl-bline-no')
            # The words run from right to left in every language, so the first word is the
            # rightmost and "Word" adds the next one where it will be read. In the page's
            # own order they stay first to last, which is the order of the query.
            with ui.row().classes('jl-words-row').style('direction: rtl;'):
                for wi in range(len(line['words'])):
                    if wi:
                        _between(line['words'][wi - 1]['gap_to_next_word'], 'words',
                                 lambda n, i=li, j=wi - 1: _set_word_gap(i, j, n))
                    _render_word(li, wi)
                ui.button(tr('Word'), icon='add', on_click=lambda i=li: _add_word(i)).props(
                    f'flat dense no-caps dir={"rtl" if is_rtl() else "ltr"} '
                    f'aria-label="{tr("Add a word to this line")}"').classes(
                    'jl-link').mark('joins-add-word')
            place = Choice(_LINE_PLACES, _line_place(line), lambda key, i=li: _set_line_place(i, key),
                           label=tr('Place in the line'), marker='joins-line-place')
            _line_places[li] = place
            if len(lines_state) > 1:
                ui.button(icon='close', color=None, on_click=lambda i=li: _remove_line(i)).props(
                    f'flat dense round aria-label="{tr("Remove line")}"').classes('jl-icon').tooltip(tr('Remove line'))

    def _line_place(line: dict) -> str:
        """The choice shown for the line, a | typed in its box included; '' (none) for both ends."""
        read = marked_lines([line])
        starts, ends = bool(read and read[0]['line_start']), bool(read and read[-1]['line_end'])
        return '' if starts and ends else 'start' if starts else 'end' if ends else 'any'

    def _set_line_place(li: int, key: str) -> None:
        lines_state[li].update(line_start=key == 'start', line_end=key == 'end')
        _line_places[li].show(_line_place(lines_state[li]))
        _fire_on_change()

    def _set_word_gap(li: int, wi: int, n: int) -> None:
        lines_state[li]['words'][wi]['gap_to_next_word'] = n
        _fire_on_change()

    def _render_word(li: int, wi: int) -> None:
        """A word's box, its options in the gear inside it, the signs of those chosen under it."""
        word = lines_state[li]['words'][wi]
        alone = len(lines_state[li]['words']) == 1
        with ui.element('div').classes('jl-word is-alone' if alone else 'jl-word'):
            box = ui.input(value=word.get('term', ''),
                           placeholder=tr('A word or a phrase') if alone else '').props(
                f'outlined dense dir=rtl autocomplete=off spellcheck=false '
                f'aria-label="{tr("Words of line {n}").format(n=li + 1)}"').classes(
                'w-full jl-word-rtl jl-rtl-field').mark('joins-word')
            if type_state['type'] == 'responsa':
                box.tooltip(_responsa_syntax_tooltip())
            else:
                with box, ui.tooltip():
                    line_marks_hint()

            def _typed(e) -> None:
                word['term'] = str(e.args or '')
                if li in _line_places and li < len(lines_state):
                    _line_places[li].show(_line_place(lines_state[li]))
                _fire_on_change()
            box.on('update:model-value', _typed)
            if on_submit is not None:
                box.on('keydown.enter', on_submit)
            with box.add_slot('append'):
                _word_options(li, wi)
                if not alone:
                    ui.button(icon='close', color=None, on_click=lambda: _remove_word(li, wi)).props(
                        f'flat dense round size=sm aria-label="{tr("Remove word")}"').classes(
                        'jl-icon').tooltip(tr('Remove word'))
            _sym_rows[(li, wi)] = ui.element('div').classes('jl-word-signs')
            _refresh_symbol_row(li, wi)

    def _word_options(li: int, wi: int) -> None:
        mods = lines_state[li]['words'][wi].setdefault('mods', {})
        with ui.button(icon='settings', color=None).props(
                f'flat dense round size=sm aria-label="{tr("Word options")}"').classes(
                'jl-icon').tooltip(tr('Word options')) as gear:
            with ui.menu():
                for key, symbol, label, _tip in _WORD_MOD_TABLE:
                    def _changed(e, k=key) -> None:
                        mods[k] = bool(e.value)
                        _tint()
                        _refresh_symbol_row(li, wi)
                        _fire_on_change()
                    ui.checkbox(f'{symbol} {label()}', value=bool(mods.get(key))).on_value_change(_changed)

        def _tint() -> None:
            on = any(mods.get(key) for key, *_rest in _WORD_MOD_TABLE)
            gear.classes(add='is-on' if on else None, remove=None if on else 'is-on')
        _tint()

    def _refresh_symbol_row(li: int, wi: int) -> None:
        row = _sym_rows.get((li, wi))
        if row is None:
            return
        row.clear()
        mods = lines_state[li]['words'][wi].get('mods') or {}
        with row:
            for key, symbol, _label, tip in _WORD_MOD_TABLE:
                if mods.get(key):
                    ui.label(symbol).classes('jl-word-sign').tooltip(tip())

    def _add_word(li: int) -> None:
        lines_state[li]['words'].append(_default_word())
        _render_all()
        _fire_on_change()

    def _remove_word(li: int, wi: int) -> None:
        if len(lines_state[li]['words']) > 1:
            lines_state[li]['words'].pop(wi)
        _render_all()
        _fire_on_change()

    def _add_line() -> None:
        # A second line usually stands where the first does: at the same end of its line.
        last = lines_state[-1]
        lines_state.append({**_default_line(), 'line_start': last['line_start'], 'line_end': last['line_end']})
        _render_all()
        _fire_on_change()

    def _remove_line(li: int) -> None:
        if len(lines_state) > 1:
            lines_state.pop(li)
        _render_all()
        _fire_on_change()

    # ---- the kind of matching and the place on the page ------------------

    def _show_type() -> None:
        kind = type_state['type']
        if refs['type'] is not None:
            refs['type'].show(kind)
        refs['lines_box'].set_visibility(_is_lines())
        refs['single_box'].set_visibility(not _is_lines())
        if on_type_change is not None:
            on_type_change(kind)

    def _set_search_type(kind: str) -> None:
        before = type_state['type']
        if kind == before:
            return
        type_state['type'] = kind
        # Words already typed come along to an empty form of the other sort (a regular
        # expression is not words, so it stays where it is).
        words = ' '.join(plain_words(str(w.get('term') or '')) for w in lines_state[0]['words']).strip()
        if kind in ('fuzzy', 'regex') and before in _LINE_TYPES and not single_state['text'].strip():
            single_state['text'] = words
            refs['single'].value = words
        elif kind in _LINE_TYPES and before == 'fuzzy' and _is_empty():
            lines_state[0]['words'][0]['term'] = single_state['text'].strip()
        if kind in _LINE_TYPES:
            position_state['value'] = move_edge_to_lines(lines_state, _coerce_text_position(position_state['value']))
        _show_places()
        _render_all()
        _show_type()
        _fire_on_change()

    def _show_places() -> None:
        place = _coerce_text_position(position_state['value'])
        if refs['place'] is not None:
            refs['place'].show(place if place in ('start', 'end') else 'anywhere')
        refs['single_place'].show({'line_start': 'start', 'line_end': 'end'}.get(place, 'any'))

    def _set_place(value: str) -> None:
        position_state['value'] = value
        _show_places()
        _fire_on_change()

    with ui.element('div').classes('jl-builder') as container:
        with ui.element('div').classes('jl-builder-head'):
            if show_search_type:
                with ui.element('div').classes('jl-field'):
                    with ui.element('div').classes('jl-field-label'):
                        ui.label(tr('Matching'))
                        about_matching()

                    def _syntax_help(key: str) -> None:
                        # The Search page's "?" for the same syntax (shared/option_help.py):
                        # Advanced's signs (the Joins Lab has no Tabular Search), Regex's guide.
                        if key == 'responsa':
                            option_help.button('standard_syntax', omit=('Tabular Search',))
                        elif key == 'regex':
                            option_help.button('regex')
                    refs['type'] = Choice([(k, SEARCH_TYPE_LABELS[k]) for k in SEARCH_TYPES], first_type,
                                           _set_search_type, label=tr('Matching'), marker='joins-matching',
                                           after=_syntax_help)
            if allow_page_position:
                with ui.element('div').classes('jl-field'):
                    ui.label(tr('Place on the page')).classes('jl-field-label')
                    refs['place'] = Choice(_PAGE_PLACES, 'anywhere', _set_place,
                                            label=tr('Place on the page'), marker='joins-page-place')

        with ui.element('div').classes('jl-blines') as refs['lines_box']:
            refs['lines'] = ui.element('div').classes('w-full')
            _render_all()

        with ui.element('div').classes('jl-blines') as refs['single_box']:
            with ui.element('div').classes('jl-bline'):
                refs['single'] = ui.input(placeholder=tr('Enter Hebrew text to search')).props(
                    'outlined dense dir=rtl autocomplete=off spellcheck=false').classes(
                    'jl-single-rtl jl-rtl-field')

                def _typed_single(e) -> None:
                    single_state['text'] = str(e.args or '')
                    _fire_on_change()
                refs['single'].on('update:model-value', _typed_single)
                if on_submit is not None:
                    refs['single'].on('keydown.enter', on_submit).props('enterkeyhint=search')
                refs['single_place'] = Choice(
                    _LINE_PLACES, 'any',
                    lambda key: _set_place({'start': 'line_start', 'end': 'line_end'}.get(key, 'anywhere')),
                    label=tr('Place in the line'), marker='joins-line-place')
        _show_type()

    # ---- state ------------------------------------------------------------

    def _reset() -> None:
        lines_state[:] = [_default_line()]
        type_state['type'] = first_type
        variants_state['on'] = False
        single_state['text'] = ''
        position_state['value'] = 'anywhere'
        _show_state()

    def _show_state() -> None:
        _render_all()
        refs['single'].value = single_state['text']
        _show_places()
        _show_type()

    def _set_variants(on: bool) -> None:
        variants_state['on'] = bool(on)
        _fire_on_change()

    def _get_state() -> dict:
        """A plain, JSON-ready snapshot: lines_state, search_type, variants_on, single_text, text_position."""
        return {
            'lines_state': copy.deepcopy(lines_state),
            'search_type': type_state['type'],
            'variants_on': variants_state['on'],
            # Fuzzy's and Regex's own: beside the lines it would be read as an older snapshot's words (_set_state)
            'single_text': '' if _is_lines() else single_state['text'],
            'text_position': _coerce_text_position(position_state['value']),
        }

    def _set_state(state: Optional[dict]) -> None:
        """Fill the form from a snapshot, an older one included: its Exact and Variants kept
        their words in 'single_text', and 'line_start' / 'line_end' spoke for the whole
        search. Anything unreadable is left as the form has it."""
        if not isinstance(state, dict):
            return
        raw_lines = state.get('lines_state')
        if raw_lines and isinstance(raw_lines, list):
            lines_state[:] = [_normalize_line(raw) for raw in raw_lines]
        if state.get('search_type') in SEARCH_TYPES and show_search_type:
            type_state['type'] = state['search_type']
        if 'variants_on' in state:
            variants_state['on'] = bool(state['variants_on'])
        if 'single_text' in state:
            single_state['text'] = str(state.get('single_text') or '')
        if 'text_position' in state:
            position_state['value'] = _coerce_text_position(state['text_position'])
        if _is_lines():
            if type_state['type'] != 'responsa' and single_state['text'].strip():
                lines_state[:] = [_default_line()]
                lines_state[0]['words'][0]['term'] = single_state['text'].strip()
                single_state['text'] = ''
            position_state['value'] = move_edge_to_lines(lines_state, position_state['value'])
        _show_state()

    return {
        'container': container,
        'build_side_query': _build_sq,
        'build_query': _build_query,
        'get_search_type': _get_search_type,
        'get_mode': _get_mode,
        'get_text_position': _get_text_position,
        'is_empty': _is_empty,
        'reset': _reset,
        'set_variants': _set_variants,
        'get_state': _get_state,
        'set_state': _set_state,
        'on_change': _on_change_cbs.append,
    }


def _with_words(lines: list) -> list:
    """*lines* without the empty ones: an empty line between two others is a line between
    them, and one before the first or after the last says nothing."""
    out: list = []
    for line in lines:
        if any(str(w.get('term') or '').strip() for w in line.get('words') or []):
            out.append(dict(line))
        elif out:
            out[-1]['gap_to_next_line'] = (
                int(out[-1].get('gap_to_next_line') or 0) + 1 + int(line.get('gap_to_next_line') or 0))
    return out


def line_marks_hint(brackets: bool = False) -> ui.html:
    """How to say that words start a line or end one (shared/line_marks.py), with its two examples. *brackets*:
    and that a bracket is looked for too."""
    def example(text: str) -> str:
        return f'<b class="jl-mark-example" dir="rtl" translate="no">{text}</b>'
    text = tr('Write {start} for words that start a line, {end} for words that end one.').format(
        start=example('|מילה'), end=example('מילה|'))
    if brackets:
        text += ' ' + tr('Brackets are looked for as typed: {word}.').format(word=example(']מילה'))
    return ui.html(text, sanitize=False).mark('joins-marks-hint')


def about_matching() -> None:
    """The "i" beside Matching. An "i", not a "?": the "?" beside Regex and Advanced are
    their syntax guides. 'info': the page's icons are the outlined font's, which has no
    'info_outline'."""
    with ui.button(icon='info', color=None).props(
            f'flat dense round size=sm aria-label="{tr("About the kinds of matching")}"').classes(
            'jl-icon').tooltip(tr('About the kinds of matching')):
        with ui.menu(), ui.element('div').classes('jl-about'):
            for name, what in (
                ('Exact', 'The words as you write them.'),
                ('Variants', 'Other spellings of the words count too.'),
                ('Fuzzy', 'One text, with a letter or two different.'),
                ('Regex', 'One text, written as a regular expression.'),
                ('Advanced', 'Lines of words, with signs in the words: #, *, %, -.'),
            ):
                with ui.element('div').classes('jl-about-row'):
                    ui.label(tr(name)).classes('jl-about-name')
                    ui.label(tr(what))
