"""Joins Lab: Enter in a word box runs the search, as the Find button does."""

from __future__ import annotations

import pytest

from web.components.joins_builder import create_joins_builder


@pytest.fixture(autouse=True)
def _storage_secret():
    from nicegui import app
    try:
        app.storage.secret = 'test-secret'  # noqa: S105 (test-only)
    except Exception:
        pass
    yield


class TestEnterToSearch:
    def _word_inputs(self, on_submit):
        from nicegui import context, ui
        before = set(context.client.elements.keys())
        with ui.column():
            create_joins_builder(allow_page_position=True, on_submit=on_submit)
        return [
            el for eid, el in context.client.elements.items()
            if eid not in before and isinstance(el, ui.input)
            and 'jl-word-rtl' in ' '.join(getattr(el, '_classes', []) or [])
        ]

    def test_keydown_enter_listener_present_when_on_submit(self):
        inputs = self._word_inputs(on_submit=lambda: None)
        assert inputs
        types = [getattr(li, 'type', None) for li in inputs[0]._event_listeners.values()]
        assert any('keydown' in (t or '') for t in types), f'no keydown.enter listener, got {types}'

    def test_enter_invokes_on_submit(self):
        fired = {'n': 0}

        def on_submit(*_a, **_k):
            fired['n'] += 1

        inputs = self._word_inputs(on_submit=on_submit)
        # fire the keydown.enter listener handler directly
        for li in inputs[0]._event_listeners.values():
            if 'keydown' in (getattr(li, 'type', '') or ''):
                li.handler()
                break
        assert fired['n'] == 1

    def test_no_enter_listener_without_on_submit(self):
        inputs = self._word_inputs(on_submit=None)
        assert inputs
        types = [getattr(li, 'type', None) for li in inputs[0]._event_listeners.values()]
        assert not any('keydown' in (t or '') for t in types)
