# -*- coding: utf-8 -*-
"""The Joins Lab's three ways to look for the other piece (web/pages/joins_ways.py)."""
from __future__ import annotations

import ast
import pathlib

import pytest
from nicegui import ui

from web.pages import joins_ways
from web.pages.joins_ways import BUILD, FILL, LOOK, TEXT, Ways, lookalikes_line


def _ways():
    chosen = []
    with ui.column() as root:
        ways = Ways(on_choose=chosen.append, on_csv=lambda: None, on_xlsx=lambda: None, on_copy_link=lambda: None)
    return ways, chosen, root


def _click(ways, way):
    next(li for li in ways._cards[way]._event_listeners.values() if li.type == 'click').handler(None)


def test_a_card_for_each_way_the_look_alikes_first():
    ways, chosen, _root = _ways()
    assert list(ways._cards) == [LOOK, FILL, TEXT]
    for way in (LOOK, FILL, TEXT):
        _click(ways, way)
    assert chosen == [LOOK, FILL, TEXT]


def test_one_way_is_on():
    ways, _chosen, _root = _ways()
    ways.show(FILL)
    ways.show(BUILD)
    assert [w for w, card in ways._cards.items() if 'is-on' in card._classes] == [TEXT]      # one card for both searches
    assert ways._cards[TEXT]._props['aria-checked'] == 'true'


@pytest.mark.parametrize('count, available', [(0, True), (None, False)])
def test_without_look_alikes_the_first_way_says_so_and_does_not_open(count, available):
    """None known for this fragment, or the data is not there: two answers, both known before the click."""
    ways, chosen, _root = _ways()
    ways.set_lookalikes(count, available)
    _click(ways, LOOK)
    assert chosen == [] and 'is-closed' in ways._cards[LOOK]._classes
    assert ways._lines[LOOK].text == lookalikes_line(count, available)
    ways.set_lookalikes(5)         # the next fragment has some
    _click(ways, LOOK)
    assert chosen == [LOOK] and 'is-closed' not in ways._cards[LOOK]._classes


def test_the_first_card_counts(monkeypatch):
    monkeypatch.setattr(joins_ways, 'tr', lambda text: text)
    said = [lookalikes_line(n) for n in (None, 0, 1, 100)] + [lookalikes_line(None, available=False)]
    assert said == ['Suggestions', 'No suggestions for this fragment', '1 suggestion', '100 suggestions',
                    'Not available now']


def test_the_first_card_says_where_its_suggestions_come_from():
    from nicegui import ui

    from web.components.candidate_grid import suggestions_note
    ways, _chosen, _root = _ways()
    tips = {way: [e.text for e in card.descendants() if isinstance(e, ui.tooltip)] for way, card in ways._cards.items()}
    assert tips.pop(LOOK) == [suggestions_note()] and not any(tips.values())


def test_my_marks_can_go_into_the_link_once_there_are_some():
    ways, _chosen, _root = _ways()
    assert not ways.include_marks.visible
    ways.set_marks(2)
    assert ways.include_marks.visible


def test_the_page_counts_look_alikes_off_the_loop_and_drops_a_late_count():
    """The count is a database read, and the reader may have moved to another fragment before it ends."""
    page = pathlib.Path('web/pages/joins_lab.py').read_text(encoding='utf-8')
    count = next(n for n in ast.walk(ast.parse(page))
                 if isinstance(n, ast.AsyncFunctionDef) and n.name == '_count_look_alikes')
    body = ast.unparse(count)
    asked, guard, said = (body.index(s) for s in (
        'await run.io_bound(run_vs_probe)', "my_anchor_gen != _anchor_generation['value']", 'ways.set_lookalikes('))
    assert asked < guard < said
