# -*- coding: utf-8 -*-
"""The line spacing of the Joins Lab's results beside that of the reader's fragment: on the cards, in the
table and in Compare, and what the page says of its sort and its filter; and, for a fragment FGP did not
measure, the reader's own measurement, taken on the image (``image_scale.js``) and kept with the filters, so
that a link and the session carry it. Beside it, the sign that a result may be from the same book. What is
similar and what is different: ``shared/line_spacing.py``, ``shared/same_book.py``. Neither is known of every
fragment, which the page says where it sorts or filters by them, as it does of visual similarity. Nothing of it is there while ``IMAGE_SCALE_ENABLED`` is off."""
from __future__ import annotations

import logging
from dataclasses import replace
from functools import lru_cache
from typing import Any, Callable, Optional

from nicegui import ui

from shared.image_scale import image_scale_enabled
from shared.line_spacing import (
    DIFFERENT_SPACING, NO_VERDICT, NOT_MEASURED, SIMILAR_SPACING, SpacingMatch, compare_spacings, computed_spacings,
    possible_spacing, steady_spacings,
)
from shared.same_book import similar_page, whole_pages
from web.translations import tr

logger = logging.getLogger(__name__)

#: How many of a search's results are computed where FGP has no line spacing: the first ones. Most searches have
#: fewer; the computing holds the others' answers back, some 10 ms a manuscript.
MOST_COMPUTED = 300
_WORDS = {SIMILAR_SPACING: 'Similar line spacing', NO_VERDICT: 'Line spacing',
          DIFFERENT_SPACING: 'Different line spacing', NOT_MEASURED: 'Line spacing not measured'}
#: Said once, for all the results: with nothing to compare them with they have no marks.
OWN_NOT_MEASURED = 'Line spacing was not measured on your fragment.'
_UNREAD = 'The catalogue data could not be read: the filters that need it are not applied.'
#: The filter's box, with how many of the results it hides, or would (the desktop app's words too).
HIDE = 'Hide a different line spacing ({n})'
#: The measuring tool, open on the fragment's own image.
_MEASURE_JS = """() => {
  const box = document.querySelector('.jl-frag'), tab = box && box.querySelector('[data-testid="joins-tab-image"]');
  if (!window.imageScale || !tab) return;
  tab.click();
  box.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
  window.imageScale.lines(box);
}"""
#: What an order by similar page says where there is nothing to order by.
NO_WHOLE_PAGE = 'No whole page of your fragment was measured: there is no similar page to sort by.'
#: How much of the Genizah has them, for whoever sorts or filters by them: about a third at most (34% of the fragments
#: with the computed ones, 27% without), and 17%. The first is also each mark's tooltip.
SPACING_NOTE = ('Line spacing is the distance from one line of writing to the next. It is known for about a third of '
                'the Genizah fragments at most: one that was not measured may match too.')
PAGE_NOTE = ('Similar pages are looked for only among the fragments with a whole page that was measured, about a sixth of '
             'the Genizah fragments.')
# In a manuscript's enrichment: its steady pages' spacings, and its whole pages' written areas; [] when it has none.
_KEY, _PAGES = 'line_spacings', 'whole_pages'


def _numbers(match: SpacingMatch) -> str:
    first, *middle, last = tr('{n} mm, yours {own}').format(
        n=f'{match.other_mm:.1f}', own=f'{match.own_mm:.1f}').split(' ')
    # On a narrow card the line breaks between the two, not inside one.
    return f"{first}\u00a0{' '.join(middle)}\u00a0{last}"


def spacing_text(match: Optional[SpacingMatch]) -> str:
    """"Similar line spacing: 8.1 mm, yours 7.9"; '' while nothing is known."""
    if match is None:
        return ''
    words = tr(_WORDS[match.verdict])
    return words if match.verdict == NOT_MEASURED else f'{words}: {_numbers(match)}'


def spacing_cell(match: Optional[SpacingMatch]) -> str:
    """The same under the table's own heading "Line spacing": "Similar: 8.1 mm, yours 7.9"."""
    if match is None or match.verdict == NOT_MEASURED:
        return '—'
    words = {SIMILAR_SPACING: tr('Similar') + ': ', DIFFERENT_SPACING: tr('Different') + ': '}
    return words.get(match.verdict, '') + _numbers(match)


def page_cell(match: Optional[SpacingMatch]) -> str:
    """Under the table's heading "Same book?"."""
    return tr('Similar page') if match is not None and match.similar_page else '—'


def spacing_mark(match: Optional[SpacingMatch]) -> None:
    """One line that says it, its icon coloured by the verdict, and one for a similar page; nothing while
    nothing is known."""
    if match is None:
        return
    with ui.element('div').classes(f'jl-spacing is-{match.verdict}').props('data-tour=joins-measures').mark('joins-spacing'):
        ui.tooltip(tr(SPACING_NOTE)).classes('jl-tip')
        ui.icon('format_line_spacing').props('aria-hidden=true')
        ui.label(spacing_text(match))
    if match.similar_page:
        with ui.element('div').classes('jl-spacing is-similar').mark('joins-same-book'):
            ui.icon('menu_book').props('aria-hidden=true')
            ui.label(tr('Similar page: perhaps the same book'))


def hide_box(own: Optional[list], hides: Optional[int], on: bool, on_change: Callable[[bool], None], *,
             unread: bool = False) -> None:
    """The filter, in the bar over the results. *own*: the fragment's (``LineSpacings.own``). *hides*: how many of the
    results it hides or would hide; None while that is not known, which is not 0. With none to hide it cannot be
    checked, but it can always be unchecked. *unread*: the measurements could not be read."""
    label = tr(HIDE).format(n=hides) if hides is not None else tr(HIDE).replace(' ({n})', '')
    box = ui.checkbox(label, value=on).props('dense').classes('jl-bar-alike jl-bar-spacing').mark('joins-hide-spacing')
    with box:
        ui.tooltip(tr(_UNREAD) if unread else tr(OWN_NOT_MEASURED) if own == [] else
                   f"{tr('Hide fragments with a different line spacing')}. {tr('Fragments that were not measured stay.')}"
                   ).classes('jl-tip')
    box.set_enabled(bool(hides or on))
    box.on_value_change(lambda e: on_change(bool(e.value)))


@lru_cache(maxsize=8192)
def _computed(sys_id: str, lines: Any, nli: Any, fjms: Any) -> tuple[tuple[float, ...], ...]:
    return computed_spacings(sys_id, lines=lines, nli=nli, fjms=fjms)


def _computed_ones(sys_ids: list, fjms: Any) -> dict:
    """sys_id → its computed spacings; {} where the lines are not served or cannot be read."""
    from shared.nli_crossref_service import get_nli_crossref_service
    from shared.word_positions_service import get_word_positions_service
    try:
        lines = get_word_positions_service()
        if not sys_ids or not lines.is_available():
            return {}
        nli = get_nli_crossref_service(thread_safe=True)
        return {sys_id: _computed(sys_id, lines, nli, fjms) for sys_id in sys_ids}
    except Exception:
        logger.warning('line spacing: the lines could not be read', exc_info=True)
        return {}


def add_line_spacings(enrichment: dict, sys_ids: list, fjms: Any) -> None:
    """Put each manuscript's line spacings in its enrichment (off the event loop): FGP's, and where it has none
    the computed ones, the reader's own fragment's first (the last of *sys_ids*). Where the measurements cannot be
    read nobody has them, which the page tells from "not measured"."""
    pages = fjms.get_line_pages_batch(sys_ids) if image_scale_enabled() else None
    if pages is None:
        return
    own = {sys_id: steady_spacings(pages.get(sys_id, ())) for sys_id in sys_ids}
    computed = _computed_ones([sys_id for sys_id in [*sys_ids[-1:], *sys_ids[:-1]] if not own[sys_id]][:MOST_COMPUTED], fjms)
    for sys_id in sys_ids:
        rows = pages.get(sys_id, ())
        enrichment.setdefault(sys_id, {}).update({
            _KEY: own[sys_id] or steady_spacings(rows, computed.get(sys_id, ())), _PAGES: whole_pages(rows)})


class LineSpacings:
    """One page's: *enrichment* is the page's own dict, *fragment* gives the sys_id of the reader's. *changed* is
    called when the reader has measured it, or takes that back."""

    def __init__(self, enrichment: dict, fragment: Callable[[], Optional[str]],
                 changed: Callable[[], None] = lambda: None) -> None:
        self.on = image_scale_enabled()
        self._enrichment, self._fragment, self._changed = enrichment, fragment, changed
        self._filters: dict = {}
        if self.on:
            ui.on('line_spacing', self._measured)

    def keep_in(self, filter_state: dict) -> dict:
        """The page's filters, among which the reader's own measurement is kept: ``own_spacing``, [sys_id, mm]."""
        self._filters = filter_state
        return filter_state

    def _measured(self, event: Any) -> None:
        """The browser: {page: image_scale.page_key, mm}."""
        said = event.args if isinstance(event.args, dict) else {}
        mm, fragment = possible_spacing(said.get('mm')), self._fragment()
        if mm and fragment and str(said.get('page') or '').split('/')[0] == fragment:
            self._filters['own_spacing'] = [fragment, mm]
            ui.notify(self._own_text(mm), type='positive')
            self._changed()

    def _forget(self) -> None:
        self._filters.pop('own_spacing', None)
        self._changed()

    @property
    def by_hand(self) -> Optional[float]:
        """The reader's own measurement of the fragment, in millimetres; only where there is no other."""
        sys_id, mm = self._filters.get('own_spacing') or (None, None)
        return mm if self.on and sys_id and sys_id == self._fragment() and self._stored == [] else None

    @property
    def _stored(self) -> Optional[list]:
        return self._enrichment.get(self._fragment() or '', {}).get(_KEY)

    @property
    def own(self) -> Optional[list]:
        """The fragment's own: [] when it was not measured, None while that is not known."""
        return [self.by_hand] if self.by_hand else self._stored

    @property
    def missing(self) -> bool:
        """The enrichment at hand came without them."""
        return self.on and self.own is None

    @property
    def of(self) -> Optional[Callable[[str], Optional[SpacingMatch]]]:
        """sys_id → how its line spacing stands to the fragment's (None: nothing to say of it); None while off."""
        return self._of if self.on else None

    def _of(self, sys_id: str) -> Optional[SpacingMatch]:
        own, entry = self.own, self._enrichment.get(sys_id, {})
        match = compare_spacings(own, entry[_KEY], by_hand=bool(self.by_hand)) if own and entry.get(_KEY) is not None else None
        whole = match is not None and similar_page(self._whole_pages, entry.get(_PAGES) or ())
        return replace(match, similar_page=True) if whole else match

    @property
    def _whole_pages(self) -> list:
        """The fragment's own; [] when it has none, as a torn one."""
        return self._enrichment.get(self._fragment() or '', {}).get(_PAGES) or []

    @property
    def draw(self) -> Optional[Callable[[str], None]]:
        """Draws the same in Compare, which has no line above it to say that the fragment was not measured."""
        return self._draw if self.on else None

    def _draw(self, sys_id: str) -> None:
        if self.own == []:
            ui.label(tr(OWN_NOT_MEASURED)).classes('jl-spacing').mark('joins-spacing')
        else:
            spacing_mark(self._of(sys_id))

    @staticmethod
    def _own_text(mm: float) -> str:
        return tr("Your fragment's line spacing: {n} mm, measured by you.").format(n=f'{mm:.1f}')

    def draw_own(self) -> None:
        """Over the results: the fragment was not measured, and the reader can; or what they measured."""
        mm = self.by_hand
        with ui.row().classes('items-center gap-x-3 gap-y-0 text-sm').style('color: var(--text-secondary);'):
            ui.label(self._own_text(mm) if mm else tr(OWN_NOT_MEASURED)).mark('joins-filter-notice')
            ui.button(tr('Measure again') if mm else tr('Measure it on the image'), icon='straighten').props(
                'flat dense no-caps').classes('jl-link').mark('joins-measure-spacing').on('click', js_handler=_MEASURE_JS)
            if mm:
                ui.button(tr('Remove'), on_click=self._forget).props('flat dense no-caps').classes('jl-link').mark(
                    'joins-forget-spacing')

    def no_filter(self) -> dict:
        """The filter, off: among the page's other filters."""
        return {'hide_spacing': False} if self.on else {}

    def notices(self, filter_state: dict, *, ready: bool, failed: bool, count: Callable[[dict], int]) -> list:
        """What is said over the results: a text, or what draws its own line (``draw_own``). *ready*, *failed*: whether the enrichment landed, or could not be
        read; *count*: how many results a set of filters keeps."""
        hides, own = filter_state.get('hide_spacing'), self.own
        if not self.on:
            return []
        if failed or (ready and own is None):
            return [tr(_UNREAD)] if hides or filter_state.get('order') in ('spacing', 'book') else []
        said: list = [self.draw_own] if own == [] or self.by_hand else []
        if own is not None and filter_state.get('order') == 'book':
            said.append(tr(PAGE_NOTE if self._whole_pages else NO_WHOLE_PAGE))
        if own and (hides or filter_state.get('order') == 'spacing'):
            said.append(tr(SPACING_NOTE))
        if own and hides:
            hidden = count({**filter_state, 'hide_spacing': False}) - count(filter_state)
            said.append(tr('Hidden for a different line spacing: {n}').format(n=hidden))
        return said


__all__ = ['LineSpacings', 'OWN_NOT_MEASURED', 'add_line_spacings', 'hide_box', 'spacing_cell', 'spacing_mark', 'spacing_text']
