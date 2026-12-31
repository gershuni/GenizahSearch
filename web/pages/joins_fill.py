# -*- coding: utf-8 -*-
"""Joins Lab, "Fill in the missing words": the fragment's own lines, with a box wherever the leaf breaks off.

The reader says where the leaf is torn -- any of the left, the right, the top and the bottom, for a tear seldom
keeps to one side -- and writes a word or two that stood there, beside a few of the lines. The places go to
shared/torn_lines.py, which looks for the page that could hold them all:

* beside a line, on the **left**: the left piece's line starts there (Hebrew runs from right to left); on the
  **right**: the right piece's line ends there;
* **above** the first line: the last lines of the piece above, or of the page before; **below** the last one: the
  first lines of the piece below, or of the page after.

The lines are a machine reading's and need not be the leaf's own, so a place is only roughly a line: the search
allows for it, and the form says so. At first the sides are read off the transcription, which writes ``[`` at a
line's end and ``]`` at its beginning where the leaf breaks off (``torn_sides``).

Where the reader sees that the fragment's first line is its page's first, or its last line the last, a box says so:
the words are then looked for at that height alone, and what stood above the first line, or below the last, on the
page before or after. It holds for both sides of the leaf.

"The other side of the leaf too" shows the lines of the leaf's other page as well: what is missing on the left
of one page is missing on the right of the other. Tests: tests/test_joins_fill.py.
"""
from __future__ import annotations

import re
from html import escape
from typing import Any, Awaitable, Callable, Iterable, Optional

from nicegui import background_tasks, ui

from shared.line_marks import edges
from shared.torn_lines import limits_note
from web.components.joins_builder import line_marks_hint
from web.joins_lab_storage import MAX_FILL_CHARS, MISSING_SIDES, clean_fill
from web.translations import tr
from web.verbatim import PROPS as VERBATIM_PROPS

SIDES = (('left', 'Left side'), ('right', 'Right side'), ('top', 'Top'), ('bottom', 'Bottom'))
#: What is missing on one page of a leaf, seen from its other page.
OTHER_SIDE = {'left': 'right', 'right': 'left', 'top': 'top', 'bottom': 'bottom'}
#: The form's sides as the search names them (shared/torn_lines.py).
_SEARCHED = {'left': 'left', 'right': 'right', 'top': 'above', 'bottom': 'below'}
#: How many empty lines stand above and below the fragment's own.
BEYOND = 3
#: The edges of the page the fragment may have, and what the box beside its first (last) line says.
EDGES = {'first': "This is the page's first line", 'last': "This is the page's last line"}
#: "Gap between words": how many other words may stand between two of one box.
GAP = 3
_OPTIONS = (
    ('variants', 'Spelling may differ', ''),
    ('prefixes', 'Prefixes', 'A word is found with a grammatical prefix too.'),
    ('suffixes', 'Suffixes', 'A word is found with a grammatical suffix too.'),
    ('gap', 'Gap between words', 'Up to {n} other words may stand between two words typed beside one line.'),
)
#: With no transcription there are no lines to show: as many empty ones.
BLANK_LINES = 8
_LEAF = {
    'left': 'M8 2h12v20H9l2-4-3-3 2-4-3-4z',
    'right': 'M4 2h12l-1 5 2 4-3 4 2 3-1 4H4z',
    'top': 'M4 9l4-2 4 3 4-3 4 2v13H4z',
    'bottom': 'M4 2h16v13l-4 2-4-3-4 3-4-2z',
}


def page_lines(text: Optional[str]) -> list[tuple[int, str]]:
    """(number, text) of the page's written lines, numbered as the Text tab numbers them."""
    return [(i, line.strip()) for i, line in enumerate((text or '').split('\n'), start=1) if line.strip()]


def torn_sides(text: Optional[str]) -> list[str]:
    """The sides a transcription shows as torn: two lines or more, and one in six, that break off there.
    The left when it shows none, the commonest."""
    lines = [line for _n, line in page_lines(text)]
    need = max(2, len(lines) / 6)
    left = sum(']' not in line[line.rfind('['):] for line in lines if '[' in line)
    right = sum('[' not in line[:line.find(']')] for line in lines if ']' in line)
    return [side for side, count in (('left', left), ('right', right)) if count >= need] or ['left']


def other_page(page: int, pages: int) -> Optional[int]:
    """The page on the back of *page*'s leaf: images run recto, verso, recto... None for a single page."""
    if page < 1:
        return None
    back = page + 1 if page % 2 else page - 1
    return back if 1 <= back <= (pages or back) else None


def line_of(side: str, index: int, count: int) -> int:
    """Where on the leaf the *index*-th box of *side* stands, the first of the page's *count* lines being 0."""
    return index - BEYOND if side == 'top' else count + index if side == 'bottom' else index


class FillOptions:
    """How the missing words are looked for: a row of boxes beside Find, all off at first (on real joins the words as
    typed found nearly as many of the pieces, sooner)."""

    def __init__(self, on_change: Callable[[], Any]) -> None:
        self._boxes = {}
        with ui.element('div').classes('jl-fill-options').mark('joins-fill-options') as self.row:
            for key, label, tip in _OPTIONS:
                self._boxes[key] = box = ui.checkbox(tr(label), on_change=lambda: on_change()).mark(f'joins-fill-{key}')
                if tip:
                    box.tooltip(tr(tip).format(n=GAP))

    def state(self) -> dict:
        """'variants' and whichever others are on."""
        return {key: bool(box.value) for key, box in self._boxes.items() if box.value or key == 'variants'}

    def asked(self) -> dict:
        """All of them, as shared/torn_lines.py takes them."""
        return {key: (GAP if box.value else 0) if key == 'gap' else bool(box.value) for key, box in self._boxes.items()}

    def restore(self, kept: dict) -> None:
        for key, box in self._boxes.items():
            box.value = bool(kept.get(key))


class FillForm:
    """Builds itself into the current slot. ``on_submit``: Enter in a box; ``on_change``: something was typed
    or chosen; ``fetch_text(page)``: the transcription of another page of the fragment."""

    def __init__(self, *, on_submit: Callable[[], Any], on_change: Callable[[], Any],
                 fetch_text: Callable[[int], Awaitable[str]]) -> None:
        self._on_submit, self._on_change, self._fetch = on_submit, on_change, fetch_text
        self.sides: list[str] = ['left']
        self._chosen = False            # the reader said which; until then the transcription does
        self.page, self.pages, self.text = 1, 0, ''
        self.both = False
        self._shown = False             # a page of the fragment is on show: its other side can be read
        self._other_text: Optional[str] = None
        self._turn = 0                  # which page's other side is awaited: a late answer is not another page's
        #: what was typed, by (page, side): turning the page or taking a side off loses nothing
        self._words: dict[tuple[int, str], dict] = {}
        #: the edges of the page the reader sees on the fragment, by page
        self._edges: dict[int, set] = {}
        self._titles: list = []
        self._buttons: dict = {}
        with ui.element('div').classes('jl-fill').mark('joins-fill') as self.box:
            with ui.element('div').classes('jl-question'):
                ui.label(tr('Where is it torn?')).classes('jl-question-label')
                with ui.element('div').classes('jl-sides').props(f'role=group aria-label="{tr("Where is it torn?")}"'):
                    for key, label in SIDES:
                        button = ui.element('button').classes('jl-side').props(
                            f'type=button data-testid=joins-side-{key}').mark(f'joins-side-{key}')
                        with button:
                            ui.html(f'<svg width="20" height="20" viewBox="0 0 24 24" fill="none" '
                                    f'stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" '
                                    f'aria-hidden="true"><path d="{_LEAF[key]}"/></svg>', sanitize=False)
                            ui.label(tr(label))
                        button.on('click', lambda _e=None, k=key: self._toggle_side(k))
                        self._buttons[key] = button
            self._front = ui.element('div').classes('w-full')
            self._back = ui.element('div').classes('w-full')
            self._limits = ui.label().classes('jl-fill-tip').props('role=status').mark('joins-fill-limits')
            ui.label(tr('Two words in each of three or four lines work best. They need not be beside exactly the '
                        'right line: the transcription may count the lines differently.')).classes('jl-fill-tip')
            line_marks_hint(brackets=True).classes('jl-fill-tip')
        self._mark_sides()
        self._draw()

    # -- what the page tells the form ------------------------------------------------

    def show_page(self, page: int, pages: int, text: str) -> None:
        """The fragment's page on show: its lines."""
        if self._shown and (page, pages, text) == (self.page, self.pages, self.text):
            return
        self.page, self.pages, self.text, self._shown = page, pages, text or '', True
        self._forget_other()
        if not self._chosen and self.text and self.is_empty():
            self.sides = torn_sides(self.text)
            self._mark_sides()
        self._draw()

    def _forget_other(self) -> None:
        self._other_text = None
        self._turn += 1

    def new_fragment(self) -> None:
        """The words go with the fragment they were typed for; the other side, an option of the page's, stays."""
        self._words.clear()
        self._edges.clear()
        self.page, self.pages, self.text, self._shown = 1, 0, '', False
        self._forget_other()
        self.sides, self._chosen = ['left'], False
        self._mark_sides()
        self._draw()

    def clear_words(self) -> None:
        self._words.clear()
        self._edges.clear()
        self._draw()

    def edges(self) -> list[str]:
        """The edges of the page that are on the fragment, as the reader marked them: 'first', 'last'."""
        return [edge for edge in EDGES if edge in self._edges.get(self.page, ())]

    def drop_edges(self) -> None:
        self._edges.clear()
        self._draw()

    def signs(self) -> str:
        """The signs typed beside the words, which hold a page to them: any of ``|[]``."""
        typed = ''.join(p['words'] for p in self.places())
        return ''.join(sign for sign in '|[]' if sign in typed)

    def drop_signs(self) -> None:
        """The ``|`` and the brackets out of every box: the same words, near their place."""
        for typed in self._words.values():
            typed.update({i: ' '.join(re.sub(r'[\[\]]', '', t.replace('|', ' ')).split()) for i, t in typed.items()})
        self._draw()

    def none_found(self) -> tuple[str, list[tuple[str, Callable[[], None]]]]:
        """What is said when no page has the words, and the ways to ask for less: (a button's text, what it takes
        out of the form)."""
        signs, edges = self.signs(), any('from_top' in p or 'from_end' in p for p in self.places())
        text = tr('No page has two of these places near each other. Try other words, or more lines.')
        ways: list = []
        if signs:
            text, label = none_with_signs(signs)
            ways.append((label, self.drop_signs))
        if edges:
            text = tr('No page has the words exactly as typed at this height.') if signs else tr(
                'No page has the words at this height. They may stand elsewhere on a page.')
            ways.append((tr('Search the whole page'), self.drop_edges))
        return text, ways

    def set_both(self, both: bool) -> None:
        """The leaf's other side too: its lines under these."""
        if bool(both) != self.both:
            self.both = bool(both)
            self._draw()

    def can_turn(self) -> bool:
        """Whether the page has another side to search."""
        return other_page(self.page, self.pages) is not None

    # -- what the form says -----------------------------------------------------------

    def words(self, back: bool = False) -> dict[str, dict[int, str]]:
        """{side: {the box's place: what was typed}} for the sides chosen, on this page or the leaf's other."""
        page = other_page(self.page, self.pages) if back else self.page
        if page is None:
            return {}
        out = {}
        for side in self.sides:
            side = OTHER_SIDE[side] if back else side
            typed = {i: t.strip() for i, t in sorted(self._words.get((page, side), {}).items()) if t.strip()}
            if typed:
                out[side] = typed
        return out

    def is_empty(self) -> bool:
        return not self.words() and not (self.both and self.words(back=True))

    async def ready(self) -> None:
        """Wait for the other side's lines when words are typed beside them: places() counts from them, and a link's
        search starts before they are drawn."""
        if self.both and self._other_text is None and self.words(back=True):
            await self._read_back(other_page(self.page, self.pages), self._turn)

    def places(self) -> list[dict]:
        """The words at the tear, as shared/torn_lines.py takes them."""
        out = []
        for back in (False, True) if self.both else (False,):
            own = len(page_lines(self._other_text if back else self.text))
            edges = [e for e in self.edges() if own or e == 'first']     # with no lines to count, the last is not known
            count = own or BLANK_LINES
            for side, typed in self.words(back).items():
                out += [{'side': _SEARCHED[side], 'line': line_of(side, i, count), 'words': words, 'back': back,
                         **height(side, i, count, edges)} for i, words in typed.items()]
        return out

    def state(self, options: dict) -> dict:
        def _kept(back: bool) -> dict:
            return {side: {str(i): t for i, t in typed.items()} for side, typed in self.words(back).items()}
        return {'sides': list(self.sides), 'page': self.page, 'words': _kept(False),
                'both': self.both, 'other': _kept(True), **options, **({'edges': self.edges()} if self.edges() else {})}

    def restore(self, raw: Any) -> dict:
        """Fill the form from a kept or linked state (joins_lab_storage.clean_fill); returns it
        cleaned, {} when there is none."""
        kept = clean_fill(raw)
        if kept:
            self.sides, self.both, self._chosen = list(kept['sides']), kept['both'], True
            page = kept['page']
            self._edges[page] = set(kept.get('edges', ()))
            back = page + 1 if page % 2 else page - 1
            for on, sides in ((page, kept['words']), (back, kept['other'])):
                for side, typed in sides.items():
                    self._words[(on, side)] = {int(i): t for i, t in typed.items()}
            self._mark_sides()
            self._draw()
        return kept

    # -- drawing ----------------------------------------------------------------------

    def _toggle_side(self, side: str) -> None:
        on = side not in self.sides
        if not on and len(self.sides) == 1:
            return          # it is torn somewhere
        self.sides = [s for s in MISSING_SIDES if (s in self.sides or s == side) and (on or s != side)]
        self._chosen = True
        self._mark_sides()
        self._draw()
        if on and side in ('top', 'bottom'):
            # Its lines are at the list's end, often out of sight.
            edge = 'el.scrollHeight' if side == 'bottom' else '0'
            ui.run_javascript(f'setTimeout(() => {{ const el = document.querySelector(".jl-fill .jl-lines-body");'
                              f' if (el) el.scrollTo({{top: {edge}, behavior: "smooth"}}); }}, 60)')
        self._on_change()

    def _mark_sides(self) -> None:
        for key, button in self._buttons.items():
            on = key in self.sides
            button.classes(add='is-on' if on else None, remove=None if on else 'is-on')
            button.props(f'aria-pressed={"true" if on else "false"}')

    def _on_edge(self, edge: str, on: bool) -> None:
        kept = self._edges.setdefault(self.page, set())
        (kept.add if on else kept.discard)(edge)
        self._show_titles()
        self._on_change()

    def _show_titles(self) -> None:
        """What the lines above and below are, by the edges marked."""
        for side, title in self._titles:
            if side == 'top':
                title.set_text(tr('At the end of the page before') if 'first' in self.edges()
                               else tr('Above it, or at the end of the page before'))
            else:
                title.set_text(tr('At the start of the page after') if 'last' in self.edges()
                               else tr('Below it, or at the start of the page after'))

    def _say_limits(self) -> None:
        """What is typed beyond what the search reads, said under the boxes."""
        said = limits_note(self.places(), tr)
        self._limits.set_text(said)
        self._limits.set_visibility(bool(said))

    def _draw(self) -> None:
        self._say_limits()
        self._titles.clear()
        self._front.clear()
        with self._front:
            self._block(self.page, self.sides, self.text)
        self._back.clear()
        back = other_page(self.page, self.pages)
        if not self.both or back is None or not self._shown:
            return
        with self._back:
            ui.label(tr('The other side of the leaf, page {n}').format(n=back)).classes('jl-question-label jl-back-label')
            if self._other_text is None:
                ui.spinner(size='1.2rem').classes('browse-start-wait')
                background_tasks.create(self._read_back(back, self._turn), name='joins-fill-other-side')
            else:
                self._block(back, [OTHER_SIDE[s] for s in self.sides], self._other_text)

    async def _read_back(self, page: int, turn: int) -> None:
        try:
            text = await self._fetch(page)
        except Exception:
            text = ''
        if self.both and self._other_text is None and self._turn == turn:
            self._other_text = text or ''
            if not self._back.is_deleted:
                self._draw()

    def _block(self, page: int, sides: Iterable[str], text: str) -> None:
        """One page's lines, with a box wherever the leaf breaks off."""
        own = page_lines(text)
        lines = [(str(number), line) for number, line in own] or [('', '')] * BLANK_LINES
        beside = [s for s in ('right', 'left') if s in sides]
        with ui.element('div').classes('jl-lines ' + ' '.join(f'has-{s}' for s in sides)).props('dir=rtl'):
            with ui.element('div').classes('jl-lines-body'):
                if not own:
                    ui.label(tr('This page has no transcription here: write what you expect on the missing piece, '
                                'line by line.')).classes('jl-none').props('dir=auto')
                if 'top' in sides:
                    self._beyond(page, 'top')
                if beside and own:
                    with ui.element('div').classes('jl-line jl-lines-head'):
                        ui.element('span')
                        for column in ('right', 'own', 'left'):
                            if column == 'own' or column in beside:
                                ui.label(tr('On this fragment') if column == 'own' else tr('What stood there?')).classes(
                                    'jl-lines-own' if column == 'own' else 'jl-lines-gap').props('dir=auto')
                if page == self.page:
                    self._edge('first')
                for i, (number, line) in enumerate(lines):
                    with ui.element('div').classes('jl-line'):
                        ui.label(number).classes('jl-line-no')
                        for column in ('right', 'own', 'left'):
                            if column == 'own':
                                with ui.element('div').classes('jl-line-own').props(VERBATIM_PROPS):
                                    ui.label(line).classes('jl-line-text')
                            elif column in beside:
                                self._gap(page, column, i)
                if page == self.page and own:       # without the lines nobody knows which is the last
                    self._edge('last')
                if 'bottom' in sides:
                    self._beyond(page, 'bottom')
        self._show_titles()

    def _edge(self, edge: str) -> None:
        """Whether the fragment's first (last) line is its page's."""
        with ui.checkbox(tr(EDGES[edge]), value=edge in self.edges(),
                         on_change=lambda e: self._on_edge(edge, bool(e.value))).props('dense size=xs').classes(
                'jl-edge').mark(f'joins-edge-{edge}'):
            # Above it: below stand the words it speaks of.
            ui.tooltip(tr('The words are then looked for at the same height on the page, give or take a few lines.')
                       ).props('anchor="top middle" self="bottom middle"')

    def _beyond(self, page: int, side: str) -> None:
        """The empty lines above the fragment's own, or below them."""
        with ui.element('div').classes(f'jl-beyond is-{side}'):
            self._titles.append((side, ui.label().classes('jl-beyond-title').props('dir=auto')))
            for i in range(BEYOND):
                with ui.element('div').classes('jl-line is-alone'):
                    ui.element('span')
                    self._gap(page, side, i)

    def _gap(self, page: int, side: str, index: int) -> None:
        words = self._words.setdefault((page, side), {})
        box = ui.input(value=words.get(index, '')).props(
            f'dense borderless dir=rtl maxlength={MAX_FILL_CHARS} autocomplete=off spellcheck=false '
            f'aria-label="{tr("What stood there?")}"').classes('jl-gap jl-rtl-field').mark('joins-fill-box')
        box.classes(add='is-filled' if words.get(index) else None)

        def _typed(e) -> None:
            words[index] = str(e.value or '')
            filled = bool(words[index].strip())
            box.classes(add='is-filled' if filled else None, remove=None if filled else 'is-filled')
            self._say_limits()
            self._on_change()
        box.on_value_change(_typed)
        box.on('keydown.enter', self._on_submit)


def height(side: str, index: int, count: int, edges: Iterable[str]) -> dict:
    """How far from the page's first and last line the *index*-th box of *side* stands, where *edges* say:
    ``{'from_top', 'from_end'}``. What stood above the first line ends the page before."""
    if side == 'top':
        return {'from_end': BEYOND - 1 - index} if 'first' in edges else {}
    if side == 'bottom':
        return {'from_top': index} if 'last' in edges else {}
    return {**({'from_top': index} if 'first' in edges else {}),
            **({'from_end': max(0, count - 1 - index)} if 'last' in edges else {})}


def none_with_signs(signs: str) -> tuple[str, str]:
    """(what is said when no page has the words as the *signs* typed (``FillForm.signs``) ask, the button that
    searches without them), translated."""
    if signs == '|':
        return (tr('No page has the words exactly where the | puts them. Without it, words that stand near that place '
                   'are found too.'), tr('Search without the |'))
    if '|' not in signs:
        return (tr('No page has the words with the brackets as typed. Without the brackets, words that stand near that '
                   'place are found too.'), tr('Search without the brackets'))
    return (tr('No page has the words exactly as typed. Without the | and the brackets, words that stand near that '
               'place are found too.'), tr('Search without the signs'))


_WHERE = {'left': 'on the left: {words}', 'right': 'on the right: {words}', 'above': 'above: {words}',
          'below': 'below: {words}'}


def _words_html(typed: str) -> str:
    words, starts, ends = edges(typed)
    where = tr('a whole line') if starts and ends else tr('starts a line') if starts else tr('ends a line') if ends else ''
    return f'<b dir="rtl" translate="no">{escape(words)}</b>' + (f' ({where})' if where else '')


_ON_IT = {('first',): "the page's first line is on the fragment", ('last',): "the page's last line is on the fragment",
          ('first', 'last'): "the page's first and last lines are on the fragment"}


def fill_sentence(places: list[dict], edges: Iterable[str] = ()) -> str:
    """The words asked for, side by side, as HTML: "Missing on the left: **x** … **y**; below: **z**"; and which
    *edges* of the page the fragment has."""
    parts = []
    for back in (False, True):
        for side in ('above', 'right', 'left', 'below'):
            words = [str(p['words']) for p in places if p['side'] == side and bool(p.get('back')) == back]
            if words:
                bold = ' … '.join(_words_html(w) for w in words)
                parts.append((tr('on the other side of the leaf, ') if back else '')
                             + tr(_WHERE[side]).format(words=bold))
    if parts and tuple(edges) in _ON_IT:
        parts.append(tr(_ON_IT[tuple(edges)]))
    return tr('Missing {places}').format(places='; '.join(parts)) if parts else ''


__all__ = ['BEYOND', 'EDGES', 'FillForm', 'FillOptions', 'GAP', 'OTHER_SIDE', 'SIDES', 'fill_sentence', 'height', 'line_of', 'none_with_signs',
           'other_page', 'page_lines', 'torn_sides']
