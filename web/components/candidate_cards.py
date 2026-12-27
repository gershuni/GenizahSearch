# -*- coding: utf-8 -*-
"""One Joins Lab result: a card with its image over it (fragments that look alike), or a row with the lines
that matched beside a smaller image (a search for words). Both offer the same things in the same order: the
box that selects it, Compare, the four other actions, and the reader's mark -- Fits, Maybe or No.

``MarkBook`` keeps the marks on screen in step: a mark set on one page of a manuscript, or in the Compare
window, shows on all of its cards. One is made per render, so nothing is shared between visitors.

The grid (web/components/candidate_grid.py) gives the addresses and the callbacks. The matched lines are the
only text drawn as HTML: ``matched_lines`` escapes it before it adds its own marks; the rest are labels.
Styles: ``.jl-card`` and ``.jl-row`` in web/static/common.css. Tests: tests/test_candidate_cards.py.
"""
from __future__ import annotations

import html
import re
from dataclasses import dataclass
from itertools import groupby
from typing import Any, Callable, Optional

from nicegui import ui

from shared.joins_lab import TRIAGE_ICONS, badge_and_tooltip, normalize_candidate, snippet_html
from shared.line_spacing import SpacingMatch
from shared.snippet_hit import snippet_hit_span
from web.components.line_spacing import spacing_mark
from web.hit_marks import merge_spans, pattern_spans, whole_words_first
from web.translations import get_language, tr
from web.verbatim import PROPS as VERBATIM_PROPS

#: The marks as the reader sees them; the kept values are 'yes', 'maybe', 'no'.
MARK_WORDS = {'yes': 'Fits', 'maybe': 'Maybe', 'no': 'No'}
#: The lines of text in a row, the line before the match among them; a longer match shows whole, up to MOST.
ROW_LINES, MOST_LINES = 4, 8


@dataclass(frozen=True)
class CardActions:
    """What a result's buttons do; an action left out has no button."""
    on_compare: Optional[Callable[[Any], Any]] = None
    on_set_as_anchor: Optional[Callable[[str], Any]] = None
    on_add_as_join: Optional[Callable[[str, str], Any]] = None
    on_add_to_puzzle: Optional[Callable[[str], Any]] = None
    on_card_select: Optional[Callable[[str, bool], Any]] = None
    on_triage_change: Optional[Callable[[str, Optional[str]], Any]] = None


class MarkBook:
    """The marks of one render's results. *triage*: the page's {sys_id: verdict} (or a TriageState over it)."""

    def __init__(self, triage: Any) -> None:
        self._triage = triage
        self._boxes: dict[str, list] = {}
        self._buttons: dict[str, list[dict]] = {}

    def add(self, sys_id: str, box: Any, buttons: dict) -> None:
        self._boxes.setdefault(sys_id, []).append(box)
        self._buttons.setdefault(sys_id, []).append(buttons)
        self.show(sys_id)

    def show(self, sys_id: str, _triage: Any = None) -> None:
        """Every result of *sys_id* shows its mark. (The second argument: callers pass the marks they
        changed, which are the ones kept here.)"""
        verdict = self._triage.get(sys_id)
        for box in self._boxes.get(sys_id, []):
            _only(box, {key: f'is-{key}' for key in MARK_WORDS}, verdict)
        for buttons in self._buttons.get(sys_id, []):
            for key, button in buttons.items():
                button.classes(add='is-on' if key == verdict else None, remove=None if key == verdict else 'is-on')
                button.props(f'aria-pressed={"true" if key == verdict else "false"}')

    def toggle(self, sys_id: str, verdict: str) -> Optional[str]:
        """Set the mark, or take it off when it is the one already there. Returns the mark now."""
        now = None if self._triage.get(sys_id) == verdict else verdict
        if now is None:
            self._triage.pop(sys_id, None)
        elif hasattr(self._triage, 'set'):
            self._triage.set(sys_id, now)
        else:
            self._triage[sys_id] = now
        self.show(sys_id)
        return now


def _only(element: Any, classes: dict, on: Optional[str]) -> None:
    element.classes(remove=' '.join(name for key, name in classes.items() if key != on))
    if on in classes:
        element.classes(add=classes[on])


def marked_words(text: str, start: int, end: int, hits: Any) -> list[tuple[int, int]]:
    """What to mark in the match ``text[start:end]``: the words searched for alone, when it runs over lines
    and *hits* (joins_sentence.hit_lines) says how many of them each line has and where; else all of it.

    A match over two line ends holds the whole second line, though only its last words were asked for."""
    lines, at = [], start
    for part in text[start:end].split('\n'):
        lines.append((at, at + len(part)))
        at += len(part) + 1
    if len(lines) < 2 or not hits or hits[-1][0] != len(lines) - 1:
        return [(start, end)]
    out = []
    for line, count, place in hits:
        a, b = lines[line]
        words = [m.span() for m in re.finditer(r'\S+', text[a:b])]
        # The match opens with the first line's words and closes with the last one's.
        words = words[:count] if line == 0 or (place == 'start' and line != hits[-1][0]) else words[-count:]
        if words:
            out.append((a + words[0][0], a + words[-1][1]))
    return out or [(start, end)]


def matched_lines(cand: Any, hits: Any = ()) -> str:
    """The lines of the page the search matched, as escaped HTML with the match marked (*hits*: marked_words).

    The match is found by the words the engine's own snippet marks: its pattern alone is tried line by
    line, which misses a match over two lines. Where they are not found, the pattern decides."""
    text = getattr(cand, 'full_text', None) or getattr(cand, 'snippet', None) or ''
    if not text:
        return ''
    span = snippet_hit_span(text, getattr(cand, 'snippet', None))
    if span is None:
        return snippet_html(text, getattr(cand, 'highlight_pattern', None), ROW_LINES)
    start, end = span
    lines = text.split('\n')
    first_hit, last_hit = text.count('\n', 0, start), text.count('\n', 0, end)
    first = max(0, first_hit - 1)
    last = min(max(last_hit, first + ROW_LINES - 1), first + MOST_LINES - 1, len(lines) - 1)
    head = sum(len(line) + 1 for line in lines[:first])
    tail = head + len('\n'.join(lines[first:last + 1]))
    out, at = '', head
    for a, b in marked_words(text, start, end, hits):
        if a >= tail:
            break
        b = min(b, tail)
        out += f'{html.escape(text[at:a])}<mark>{html.escape(text[a:b])}</mark>'
        at = b
    return (out + html.escape(text[at:tail])).replace('\n', '<br>')


def fit_spans(text: str, lines: Any) -> list[tuple[int, int]]:
    """Where in the page's *text* the words found at the tear stand: *lines* are those its row shows
    (shared/torn_lines.py::shown_lines), found again one after the other, a long one by the part shown."""
    page, at = [], 0
    for line in text.split('\n'):
        if line.strip():
            page.append((at, line))
        at += len(line) + 1

    def _at(line: str, shown: str) -> int:
        """Where *shown* begins in *line*; -1 when it is another line."""
        if shown == line:
            return 0
        head, tail = shown.startswith('…'), shown.endswith('…')
        part = shown[head:len(shown) - tail]
        k = line.find(part) if part and (head or tail) else -1
        return k if k >= 0 and (head or k == 0) and (tail or k + len(part) == len(line)) else -1

    out, first = [], 0
    runs = [list(run) for skip, run in groupby(lines or [], key=lambda line: line is None) if not skip]
    for run in runs:
        for n in range(first, len(page) - len(run) + 1):
            found = [_at(page[n + i][1], shown) for i, (shown, _spans) in enumerate(run)]
            if min(found) < 0:
                continue
            for i, (shown, spans) in enumerate(run):
                begin = page[n + i][0] + found[i] - (shown != page[n + i][1] and shown.startswith('…'))
                out += [(begin + a, begin + b) for a, b in spans]
            first = n + len(run)
            break
    return out


def found_spans(text: str, cand: Any, hits: Any = (), fit: Optional[dict] = None) -> list[tuple[int, int]]:
    """Where the words searched for stand in *text*, a page of *cand* whole, as its row marks them: Compare's
    transcription. *hits*: ``marked_words``; *fit*: how this page stands at the tear (fits_of)."""
    if fit:
        return merge_spans(fit_spans(text, fit['lines']))
    matches = whole_words_first(text, pattern_spans(text, getattr(cand, 'highlight_pattern', None)))
    own = snippet_hit_span(text, getattr(cand, 'snippet', None))
    if own and not any(a < own[1] and own[0] < b for a, b in matches):
        matches.append(own)
    return merge_spans(span for a, b in matches for span in marked_words(text, a, b, hits))


def found_reading(text: str, cand: Any, hits: Any = (), fit: Optional[dict] = None,
                  readings: Optional[Callable[[str], list]] = None) -> tuple[str, list[tuple[int, int]]]:
    """(the text of the page found, ``found_spans`` in it). A page can have two machine readings: where the words
    are not in the one at hand, *text*, the reading the search found them in takes its place. *readings(uid)* gives
    them all, whole; the result's own text can be only its beginning (results kept from an earlier visit)."""
    spans = found_spans(text, cand, hits, fit)
    if spans or not (fit or getattr(cand, 'highlight_pattern', None)):
        return text, spans
    own = cand.full_text or ''
    others = readings(cand.uid) if readings and cand.uid else []
    for other in [*sorted(others, key=lambda reading: not reading.startswith(own)), own]:
        theirs = found_spans(other, cand, hits, fit) if other and other != text else []
        if theirs:
            return other, theirs
    return text, spans


def _image(url: Optional[str], px: int, on_click: Callable[[], Any]) -> None:
    """The image, or a page's outline when there is none or it does not come."""
    with ui.element('div').classes('jl-card-image' if url else 'jl-card-image no-image').style(
            f'--px: {px}px;').on('click', on_click):
        ui.icon('image_not_supported').classes('jl-card-no-image')
        if url:
            ui.element('img').props(f'src="{url}" alt="" loading=lazy draggable=false').on(
                'error', js_handler="(e) => e.target.parentNode.classList.add('no-image')")


def _names(cand: Any, line: str, tip: str, badge: bool, spacing: Optional[SpacingMatch]) -> None:
    """The shelfmark with its library, one line on what the manuscript holds, and its line spacing."""
    with ui.element('div').classes('jl-card-names'):
        ui.label(cand.shelfmark or '?').classes('jl-card-shelfmark').props(f'dir=ltr {VERBATIM_PROPS}')
        if cand.library_code:
            from genizah_core import get_library_display
            ui.label(cand.library_code).classes('jl-card-library').tooltip(
                get_library_display(cand.library_code, short=False, lang=get_language()))
        icon, why = badge_and_tooltip(cand) if badge else (None, '')
        if icon:
            ui.icon(icon).classes('jl-card-badge').mark('joins-card-badge').tooltip(tr(why))
    if line:
        ui.label(line).classes('jl-card-line').props('dir=auto').mark('joins-card-line').tooltip(tip or line)
    spacing_mark(spacing)


def _select_box(cand: Any, actions: CardActions, selected: bool) -> None:
    if actions.on_card_select is None:
        return
    ui.checkbox(value=selected).props(f'dense aria-label="{tr("Select for bulk actions")}"').classes(
        'jl-card-select').tooltip(tr('Select for bulk actions')).on_value_change(
        lambda e: actions.on_card_select(cand.sys_id, bool(e.value)))


def _icon(icon: str, label: str, on_click: Optional[Callable[[], Any]] = None):
    return ui.button(icon=icon, on_click=on_click, color=None).props(
        f'flat dense round aria-label="{tr(label)}"').classes('jl-icon').tooltip(tr(label))


def _action_row(cand: Any, actions: CardActions, browse_url: str) -> None:
    sid, shelfmark = cand.sys_id, cand.shelfmark or '?'
    with ui.element('div').classes('jl-actions'):
        if actions.on_compare is not None:
            # The full candidate: one manuscript may stand here with several of its pages.
            ui.button(tr('Compare'), icon='compare_arrows', on_click=lambda: actions.on_compare(cand)).props(
                'outline dense no-caps').classes('jl-compare').tooltip(tr('Compare side by side with your fragment'))
        with ui.element('div').classes('jl-action-icons'):
            # A real link to a new tab, so the Lab stays and Ctrl- and middle-click work.
            with ui.link(target=browse_url, new_tab=True).classes('no-underline'):
                _icon('menu_book', 'View in Browse')
            if actions.on_set_as_anchor is not None:
                _icon('push_pin', 'Work from this fragment instead', lambda: actions.on_set_as_anchor(sid))
            if actions.on_add_as_join is not None:
                _icon('add_link', 'Record it as a join of your fragment',
                      lambda: actions.on_add_as_join(sid, shelfmark))
            if actions.on_add_to_puzzle is not None:
                _icon('extension', 'Open both in the Fragment Puzzle',
                      lambda: actions.on_add_to_puzzle(sid)).mark('grid_card_add_to_puzzle')


def _mark_row(cand: Any, box: Any, book: MarkBook, actions: CardActions) -> None:
    sid = cand.sys_id
    buttons: dict = {}

    def _marked(verdict: str) -> None:
        now = book.toggle(sid, verdict)
        if actions.on_triage_change is not None:
            actions.on_triage_change(sid, now)      # the page keeps the marks between visits

    with ui.element('div').classes('jl-marks').props(f'role=group aria-label="{tr("Does it join your fragment?")}"'):
        for key, word in MARK_WORDS.items():
            with ui.element('button').classes(f'jl-mark is-{key}').props(
                    f'type=button aria-label="{tr(word)}"').mark(f'joins-mark-{key}') as button:
                ui.label(tr(word)).classes('jl-mark-word')
                ui.label(TRIAGE_ICONS[key]['glyph']).classes('jl-mark-sign').props('aria-hidden=true')
            button.on('click', lambda _e=None, k=key: _marked(k))
            buttons[key] = button
    book.add(sid, box, buttons)


def candidate_card(cand: Any, *, book: MarkBook, actions: CardActions, thumb_url: Optional[str], browse_url: str,
                   line: str = '', tip: str = '', px: int = 200, selected: bool = False,
                   spacing: Optional[SpacingMatch] = None) -> None:
    """A fragment that looks alike: its image, large. *spacing*: how its line spacing stands to the reader's
    fragment's; None: nothing is said of it."""
    with ui.element('div').classes('jl-card').mark('joins-card') as box:
        _image(thumb_url, px, lambda: actions.on_compare and actions.on_compare(cand))
        with ui.element('div').classes('jl-card-body'):
            with ui.element('div').classes('jl-card-head'):
                with ui.element('div').classes('jl-card-heading'):
                    _names(cand, line, tip, badge=False, spacing=spacing)
                _select_box(cand, actions, selected)
            _action_row(cand, actions, browse_url)
            _mark_row(cand, box, book, actions)


def fits_of(rows: Any) -> dict:
    """{(sys_id, page): how the page stands at the tear} of the engine's rows (shared/torn_lines.py)."""
    out: dict = {}
    for row in rows or []:
        if row.get('torn'):
            out.setdefault(normalize_candidate(row).key, row['torn'])     # the best comes first
    return out


def torn_lines_text(fit: dict) -> str:
    """The lines a page has at the tear that hold the words found, as plain text."""
    return ' … '.join(line[0] for line in fit['lines'] if line and line[1])


def _torn_lines_html(fit: dict) -> str:
    """The lines a page has at the tear, as escaped HTML with the words found marked."""
    out = []
    for line in fit['lines']:
        if line is None:
            out.append('<span class="jl-row-skip">⋯</span>')
            continue
        text, at, made = line[0], 0, ''
        for a, b in line[1]:
            made += f'{html.escape(text[at:a])}<mark>{html.escape(text[a:b])}</mark>'
            at = b
        out.append(made + html.escape(text[at:]))
    return '<br>'.join(out)


def candidate_row(cand: Any, *, book: MarkBook, actions: CardActions, thumb_url: Optional[str], browse_url: str,
                  line: str = '', tip: str = '', px: int = 120, selected: bool = False, hits: Any = (),
                  fits: Any = None, spacing: Optional[SpacingMatch] = None) -> None:
    """A page the search for words found: the lines that matched, beside its image. *fits* (fits_of): how the
    pages found from the missing words stand at the tear. *spacing*: as for a card."""
    fit = (fits or {}).get(cand.key)
    with ui.element('div').classes('jl-row').mark('joins-row') as box:
        _image(thumb_url, px, lambda: actions.on_compare and actions.on_compare(cand))
        with ui.element('div').classes('jl-row-names'):
            _names(cand, line, tip, badge=True, spacing=spacing)
            _action_row(cand, actions, browse_url)
            _mark_row(cand, box, book, actions)
        with ui.element('div').classes('jl-row-text').props(f'dir=rtl {VERBATIM_PROPS}'):
            text = _torn_lines_html(fit) if fit else matched_lines(cand, hits)
            if text:
                ui.html(text, sanitize=False).mark('joins-row-lines')
            if fit and fit['of'] > 1:
                ui.label(tr('{n} of {all} places').format(n=fit['places'], all=fit['of'])).classes(
                    'jl-row-fit').props('dir=auto').mark('joins-row-fit')
        _select_box(cand, actions, selected)


__all__ = ['CardActions', 'MARK_WORDS', 'MarkBook', 'candidate_card', 'candidate_row', 'fit_spans', 'fits_of',
           'found_reading', 'found_spans', 'marked_words', 'matched_lines', 'torn_lines_text']
