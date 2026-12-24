"""The place of a search on the page and in the line, as execute_search takes it.

A select once stored its option OBJECT (``{'label': ..., 'value': ...}``) where the KEY belongs: a
dict, which crashed the first search after "Start of text" and silently dropped the page's place.
The place is now chosen with buttons, and everything still passes ``_coerce_text_position``.
"""

from __future__ import annotations

import pytest

from web.components.joins_builder import (
    _TEXT_POSITION_KEYS,
    _coerce_text_position,
    create_joins_builder,
)
from web.translations import tr


@pytest.fixture(autouse=True)
def _storage_secret():
    from nicegui import app
    try:
        app.storage.secret = 'test-secret'  # noqa: S105 (test-only)
    except Exception:
        pass
    yield


# --- pure coercion guard (fast, no NiceGUI render) -------------------------

class TestCoerceTextPosition:
    def test_quasar_option_object_maps_to_key(self):
        assert _coerce_text_position({'label': 'Start of text', 'value': 'start'}) == 'start'

    def test_quasar_object_line_start(self):
        assert _coerce_text_position({'label': 'Line starts', 'value': 'line_start'}) == 'line_start'

    def test_plain_key_passes_through(self):
        for k in _TEXT_POSITION_KEYS:
            assert _coerce_text_position(k) == k

    def test_unknown_string_falls_back_to_anywhere(self):
        assert _coerce_text_position('garbage') == 'anywhere'

    def test_dict_without_value_falls_back(self):
        assert _coerce_text_position({'bogus': 1}) == 'anywhere'

    def test_result_is_always_hashable_str(self):
        for v in ['start', {'value': 'end'}, {'x': 1}, 'nope', 'line_end']:
            out = _coerce_text_position(v)
            assert isinstance(out, str)
            # the operation that failed
            {out: 1}.get(out)


# --- end-to-end: the real buttons -------------------------------------------

def _build():
    """(handle, click): click(row marker, label) presses a choice of this builder's own."""
    from nicegui import ui

    with ui.column() as root:
        handle = create_joins_builder(allow_page_position=True)

    def walk(el):
        for slot in el.slots.values():
            for child in slot.children:
                if child.visible:       # the other kinds' form is there, hidden
                    yield child
                    yield from walk(child)

    def click(marker: str, label: str) -> None:
        row = next(el for el in walk(root) if marker in getattr(el, '_markers', []))
        button = next(el for el in walk(row) if isinstance(el, ui.button) and el.text == tr(label))
        next(li for li in button._event_listeners.values() if li.type == 'click').handler()
    return handle, click


@pytest.mark.parametrize('label, place', [('Top', 'start'), ('Bottom', 'end'), ('Anywhere', 'anywhere')])
def test_a_place_on_the_page(label, place):
    handle, click = _build()
    click('joins-page-place', label)
    assert handle['get_text_position']() == place


@pytest.mark.parametrize('label, place', [('Starts it', 'line_start'), ('Ends it', 'line_end'),
                                          ('Anywhere in the line', 'anywhere')])
@pytest.mark.parametrize('kind', ['Exact', 'Regex'])
def test_a_place_in_the_line(kind, label, place):
    """One text's place is said to execute_search; lines of words carry their own, one plain line too."""
    handle, click = _build()
    handle['set_state']({'lines_state': [{'words': [{'term': 'אמר', 'mods': {}, 'gap_to_next_word': 0}]}],
                         'single_text': ''})
    click('joins-matching', kind)
    click('joins-line-place', label)
    if kind == 'Regex':
        assert handle['get_text_position']() == place
        return
    asked = handle['build_query']()
    assert handle['get_text_position']() == 'anywhere'
    assert asked['kind'] == ('simple' if place == 'anywhere' else 'responsa')
    if place != 'anywhere':
        row, = asked['side'].rows
        assert (row.line_start, row.line_end) == (place == 'line_start', place == 'line_end')
