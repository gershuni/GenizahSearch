# -*- coding: utf-8 -*-
"""Browse: the words of the automatic reading on show that no other reading of the page has, marked; a
press on one shows the others.

One ``ReadingDifferences`` for each drawing of the text pane, held beside its word places by ``TextMarks``.
``show(text)`` compares the page's readings off the event loop (``shared/reading_differences.py``, which says
what a mark means) and hands the marks to ``web/static/js/reading_differences.js``. Nothing is drawn, the switch included, on a page or for a text
that cannot be compared, or while ``READING_DIFFERENCES_ENABLED`` or ``WORD_POSITIONS_ENABLED`` is off. The
marks themselves are on (``MARKED_AT_FIRST``) until the reader turns them off; the choice is kept.
"""
from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any, Optional

from nicegui import background_tasks, run, ui

from shared.new_readings import name_of
from shared.reading_differences import (ABSENT, MARKED_AT_FIRST, NO_LINE, Differences, card_rows, page_differences,
                                        reading_differences_enabled)
from shared.word_positions import utf16_columns
from shared.word_positions_service import kraken_credit
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import tr

logger = logging.getLogger(__name__)

SETTING = 'ui.reading_differences'
_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'reading_differences.js'

_STYLE = '''<style>
    html:not([data-reading-differences]) .reading-differences-switch { display: none !important; }
    .reading-differences-switch[aria-pressed="true"] { background: var(--bg-active, #d1fae5); }
    ::highlight(reading-differs) { text-decoration: underline dotted #b4530999 1.5px; }
    ::highlight(reading-lacks) { background-color: #f59e0b40; }
    ::highlight(reading-chosen) { background-color: #f59e0b38; }
    [data-theme="dark"] .browse-print-text-body ::highlight(reading-differs) { text-decoration-color: #fbbf2480; }
    .browse-print-text-body.is-on-difference * { cursor: pointer; }
    .reading-differences-line {
        position: sticky; bottom: var(--phone-bar-room, 0px); z-index: 5; flex: none; align-self: stretch; box-sizing: border-box;
        display: grid; grid-template-columns: auto minmax(0, 1fr) auto; align-items: center; gap: 4px 10px;
        margin-top: -16px; padding: 8px calc(8px + var(--reading-corner, 0px)) 8px 8px; min-height: 86px;         /* the same for most words: the text over it is still */
        background: var(--bg-primary, #fff); color: var(--text-primary, #1e293b); border-top: 1px solid var(--border-light, #e2e8f0);
        font-size: 0.8rem;
    }
    .reading-differences-line[hidden] { display: none; }
    .reading-differences-line canvas { grid-column: 1; border-radius: 4px; }
    .reading-differences-line dl { grid-column: 2; display: flex; flex-wrap: wrap; align-items: flex-end; gap: 4px 14px; margin: 0; }
    .reading-differences-line dl > div { display: flex; flex-direction: column-reverse; }
    .reading-differences-line dt { font-size: 0.72rem; line-height: 1.3; color: var(--text-secondary, #475569); }
    .reading-differences-line dd { margin: 0; font: 1.5rem/1.25 'David', 'Frank Ruehl', 'Noto Sans Hebrew', serif; }
    .reading-differences-line dd.is-none { font: inherit; font-size: 0.95rem; font-style: italic; color: var(--text-secondary, #475569); }
    .reading-differences-line dd b { font-weight: inherit; color: #b45309; }
    [data-theme="dark"] .reading-differences-line dd b { color: #fbbf24; }
    .reading-differences-line :is(.is-foot, .is-walk, .is-tools) { display: inline-flex; align-items: center; color: var(--text-secondary, #475569); }
    /* in the corner whatever the word's length: the arrows are pressed again and again */
    .reading-differences-line .is-foot { grid-column: 3; align-self: end; flex-direction: column; }
    .reading-differences-line .is-walk span { text-align: center; font-variant-numeric: tabular-nums; }
    .reading-differences-line button {
        display: inline-flex; align-items: center; justify-content: center; min-width: 30px; height: 28px; padding: 0;
        border: 0; border-radius: 6px; background: none; color: inherit; font-size: 1.15rem; line-height: 1; cursor: pointer;
    }
    .reading-differences-line button .material-icons { font-size: 18px; }
    .reading-differences-line button:hover { background: var(--bg-tertiary, #e2e8f0); }
    .reading-differences-line small { grid-column: 1 / -1; font-size: 0.7rem; line-height: 1.4; color: var(--text-secondary, #475569); white-space: pre-line; }
    @media (min-width: 641px) {
        .browse-print-text-body[style*="--reading-line"] > .q-scrollarea { height: calc(60vh - 80px - var(--reading-line)) !important; }
    }
    @media (max-width: 640px) {
        .reading-differences-line { padding-right: 8px; }
        .reading-differences-line .is-foot {
            grid-column: 1 / -1; flex-direction: row; justify-content: space-between; margin-right: var(--reading-corner, 0px);
        }
        .reading-differences-line button { min-width: 40px; height: 40px; }
    }
    @media print {
        .reading-differences-line { display: none !important; }
        ::highlight(reading-differs) { text-decoration: none; }
        ::highlight(reading-lacks), ::highlight(reading-chosen) { background-color: transparent; }
    }
</style>
'''


def head_html() -> str:
    """The page's styles and script, or '' while the feature is off."""
    if not reading_differences_enabled():
        return ''
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('reading_differences: %s is missing', _JS_PATH)
        return ''
    return f'{_STYLE}<script src="/static/js/reading_differences.js?v={version}" defer></script>\n'


def payload(text: str, found: Differences) -> dict[str, Any]:
    """What the script gets: each text line's length; the marked words, each [line, start, end, 1 for a space
    where a word is missing, its rows]; and what the line at the foot says. A row: [whose, why there is no word,
    [piece of the word, 1 when its letters are not the shown word's] ...]."""
    none = {ABSENT: tr('no word here'), NO_LINE: tr('line not found')}
    words = [[row, start, end, int(word.missing),
              [[', '.join(names), none.get(state, ''), [[piece, int(new)] for piece, new in parts]]
               for names, state, parts in card_rows(found, word, text)]]
             for row, start, end, word in utf16_columns(text, found.words)]
    return {'lines': [len(line.encode('utf-16-le')) // 2 for line in text.split('\n')], 'words': words,
            'say': {'card': tr('The word in each automatic reading'), 'previous': tr('Previous marked word'),
                    'next': tr('Next marked word'), 'close': tr('Close'), 'off': tr('Turn the marks off'),
                    'about': tr('About the readings'), 'credit': kraken_credit(tr)}}


def _line(pane: Any) -> None:
    """The line at *pane*'s foot, for the script to fill."""
    with pane.parent_slot:
        ui.element('div').classes('reading-differences-line print-hide').props('hidden')


class ReadingDifferences:
    """The marks of one drawn text pane. Every method does nothing while the feature is off."""

    def __init__(self, page: Any, pane: Any):
        """*pane*: what holds the text of *page*, a Browse page with its automatic readings."""
        self._page = (page.sys_id, page.volume_ie, page.p_num)
        reading = page.reading or {}
        self._v08, self._dicta = '' if reading.get('only') else page.text or '', reading.get('text') or ''
        self._name = name_of(reading)
        self._pane, self._client = pane, pane.client
        self._text: Any = object()         # no text yet: the first, or none, clears what the page before left
        self._asked = 0
        self._live = reading_differences_enabled()
        self._on = bool(safe_user_get(SETTING, MARKED_AT_FIRST))
        self._button: Any = None
        if self._live:
            _line(pane)

    def switch(self) -> None:
        """The button by the text's tools: in sight only while the text on show is compared."""
        if not self._live:
            return
        name = tr('Where the readings differ')
        self._button = ui.button(icon='difference', on_click=self._turn).props(
            f'flat round dense aria-label="{name}" data-testid="browse-reading-differences" '
            'data-tour=reading-differences').classes('reading-differences-switch')
        with self._button:
            ui.tooltip('\n'.join([name, tr('Underlined: no other automatic reading of this page has the word. It may still be right.'),
                                  tr('Press a marked word to see the other readings.')])
                       ).style('white-space: pre-line; max-width: 340px')
        self._draw()

    def show(self, text: Optional[str]) -> None:
        """The pane shows *text* now. The same text drawn again (the line numbers) keeps its marks."""
        if not self._live or text == self._text:
            return
        self._text = text
        self._asked += 1
        self._run('window.readingDifferences && window.readingDifferences.clear()')
        if text and text in (self._v08, self._dicta):
            background_tasks.create(self._find(self._asked, text), name='browse-reading-differences')

    async def _find(self, asked: int, text: str) -> None:
        try:
            found = await run.io_bound(page_differences, *self._page, text, self._v08, self._dicta, self._name)
        except Exception:
            logger.warning('reading differences failed for %s p. %s', self._page[0], self._page[2], exc_info=True)
            found = None
        if found is None or asked != self._asked or self._pane.is_deleted:     # another text, or another page, by now
            return
        with self._client:
            data = json.dumps(payload(text, found), ensure_ascii=False, separators=(',', ':'))
        self._run('(function go(n) { if (window.readingDifferences) { '
                  f'window.readingDifferences.setOn({json.dumps(self._on)}); window.readingDifferences.show({data}); '
                  '} else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')

    def _turn(self) -> None:
        self._on = not self._on
        safe_user_set(SETTING, self._on)
        self._run(f'window.readingDifferences && window.readingDifferences.setOn({json.dumps(self._on)})')
        self._draw()

    def _draw(self) -> None:
        self._button.props(f'aria-pressed={json.dumps(self._on)} color={"primary" if self._on else "grey-7"}')
        self._button.classes(add='is-on' if self._on else '', remove='' if self._on else 'is-on')

    def _run(self, js: str) -> None:
        try:
            self._client.run_javascript(js)
        except Exception as exc:  # the reader left: an aid never stops the page
            logger.debug('reading differences not sent: %s', exc)


class TextMarks:
    """What Browse marks in one drawn text pane: where its words are on the image, and where the readings differ."""

    def __init__(self, page: Any, pane: Any, places: Any):
        """*places*: the pane's ``word_positions.WordPlaces``."""
        self._marks = (places, ReadingDifferences(page, pane))

    def switch(self) -> None:
        """Their buttons by the text's tools, the word places' first."""
        for marks in self._marks:
            marks.switch()

    def show(self, text: Optional[str]) -> None:
        """The pane shows *text* now."""
        for marks in self._marks:
            marks.show(text)
