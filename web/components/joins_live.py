# -*- coding: utf-8 -*-
"""The Joins Lab's search while it runs, and once it ran: the form folds into one line, what was asked for,
so the results stand where the reader is looking; under it how far the search is, and the first results as
they are found (the Search page's early rows).

A search runs in a worker thread, which calls ``progress`` and ``found``; ``follow`` shows them from the page's
own event loop until the run ends. Tests: tests/test_joins_live.py.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Awaitable, Callable, Optional

from nicegui import ui

from web.translations import tr

#: How often the bar moves, and how far apart two drawings of the first results are at least.
TICK, REDRAW = 0.2, 0.9


class LiveSearch:
    """Builds the folded line and the progress into the current slot; both hidden at first."""

    def __init__(self, *, on_change: Callable[[], Any], on_start_over: Callable[[], Any]) -> None:
        self._run = 0
        self._running = False
        self._now, self._all = 0, 0
        self._rows: tuple = (0, ())         # (the run they are of, the rows)
        self._seen = True
        with ui.element('div').classes('jl-asked').mark('joins-asked') as self.bar:
            self.sentence = ui.html('', sanitize=False).classes('jl-asked-text')
            with ui.element('div').classes('jl-asked-buttons'):
                ui.button(tr('Change the search'), icon='edit', on_click=on_change).props(
                    'flat dense no-caps').classes('jl-link').mark('joins-change-search')
                self.start_over = ui.button(tr('Start over'), icon='restart_alt', on_click=on_start_over).props(
                    'flat dense no-caps').classes('jl-link').mark('joins-start-over-folded')
        self.bar.set_visibility(False)
        with ui.element('div').classes('jl-progress').props('aria-live=polite') as self.progress_box:
            self.meter = ui.linear_progress(0, show_value=False).props('rounded').classes('jl-meter')
            self.count = ui.label('').classes('jl-progress-text').mark('joins-progress')
        self.progress_box.set_visibility(False)

    # -- the folded line ---------------------------------------------------------------

    def fold(self, sentence: str) -> None:
        self.sentence.set_content(sentence)
        self.bar.set_visibility(True)

    def unfold(self) -> None:
        self.bar.set_visibility(False)

    def bring_into_view(self) -> None:
        """What was asked for, and the results under it, where the reader is looking. Once for a run, with its
        first results: before them the page may be too short to scroll."""
        if self._seen:
            return
        self._seen = True
        self.bar.client.run_javascript(
            f'setTimeout(() => {{ const el = document.getElementById("c{self.bar.id}"); if (!el) return;'
            ' const top = el.getBoundingClientRect().top, bar = innerWidth < 1024 ? 60 : 84;'
            ' if (top < bar || top > innerHeight * 0.45)'
            ' window.scrollTo({top: scrollY + top - bar, behavior: "smooth"}); }, 80)')

    # -- from the search's own thread ---------------------------------------------------
    # *run* is what start() gave: a search left for a newer one may still say something, and is not heard.

    def progress(self, now: float, in_all: float, run: Optional[int] = None) -> None:
        """A negative *now*: the place in the queue. A search whose page is gone ends here: it would keep
        a worker from the next one."""
        if self.bar.is_deleted:
            raise InterruptedError('the page is gone')
        if run not in (None, self._run):
            return
        if now or in_all or not self._all:       # a worker that hands its answer over says (0, 0)
            self._now, self._all = now, in_all

    def found(self, rows: list, run: Optional[int] = None) -> None:
        """The first results so far, the whole list each time."""
        run = self._run if run is None else run
        if run == self._run:
            self._rows = (run, rows)        # with its run: a newer one may start right here

    # -- from the page -------------------------------------------------------------------

    def start(self) -> int:
        self._run += 1
        self._running, self._now, self._all, self._rows, self._seen = True, 0, 0, (self._run, ()), False
        self.meter.value = 0
        self.meter.props('indeterminate')
        self.count.set_text(tr('Searching...'))
        self.progress_box.set_visibility(True)
        return self._run

    def stop(self) -> None:
        """The run ended, whatever its end."""
        self._running = False
        self.count.set_text('')
        self.progress_box.set_visibility(False)

    def describe(self) -> str:
        if self._now < 0:
            return tr('Queued: {n}').format(n=int(-self._now))
        if not self._all:
            return tr('Searching...')
        return tr('{now} of {all} pages read').format(now=f'{int(self._now):,}', all=f'{int(self._all):,}')

    def latest(self) -> list:
        """The first results found so far: what a stopped search leaves."""
        run, rows = self._rows
        return list(rows) if run == self._run else []

    async def follow(self, run: int, draw: Callable[[list], Awaitable[Any]]) -> None:
        """Until *run* ends: move the bar, and hand the first results to *draw* when they changed."""
        drawn: tuple = ()
        last = 0.0
        try:
            while self._running and self._run == run and not self.bar.is_deleted:
                rows = self.latest()
                if rows and time.monotonic() - last >= REDRAW:
                    top = tuple(r.get('uid') for r in rows[:24])
                    if top != drawn:
                        drawn, last = top, time.monotonic()
                        await draw(rows)
                        self.bring_into_view()
                        if not (self._running and self._run == run):
                            return
                share = min(1.0, self._now / self._all) if self._all and self._now > 0 else 0
                self.meter.props(add='indeterminate' if not share else None,
                                 remove=None if not share else 'indeterminate')
                self.meter.value = round(share, 3)
                self.count.set_text(self.describe())
                await asyncio.sleep(TICK)
        except RuntimeError:
            return      # the page is gone


__all__ = ['LiveSearch', 'REDRAW', 'TICK']
