"""The options of a Joins Lab search are on the page itself, never folded away, and the choice of AND /
OR is read whichever way Quasar sends it."""

from __future__ import annotations

import pytest

from web.pages.joins_lab import (
    _coerce_combine_mode,
    create_joins_lab_page,
)


@pytest.fixture(autouse=True)
def _storage_secret():
    from nicegui import app
    try:
        app.storage.secret = 'test-secret'  # noqa: S105 (test-only)
    except Exception:
        pass
    yield


class TestCoerceCombineMode:
    def test_quasar_object_or(self):
        assert _coerce_combine_mode({'label': 'Widen (OR)', 'value': 'OR'}) == 'OR'

    def test_quasar_object_and(self):
        assert _coerce_combine_mode({'label': 'Narrow (AND)', 'value': 'AND'}) == 'AND'

    def test_plain_keys_pass_through(self):
        assert _coerce_combine_mode('AND') == 'AND'
        assert _coerce_combine_mode('OR') == 'OR'

    def test_unknown_and_dict_fallback_to_and(self):
        assert _coerce_combine_mode('garbage') == 'AND'
        assert _coerce_combine_mode({'no': 'value'}) == 'AND'

    def test_result_always_hashable_str(self):
        for v in ['AND', 'OR', {'value': 'OR'}, {'x': 1}, 'nope']:
            out = _coerce_combine_mode(v)
            assert isinstance(out, str)
            assert out in ('AND', 'OR')


class TestAdvancedOptionsInline:
    def test_no_expansion_advanced_options_are_inline(self):
        """#1: Advanced options must not be hidden inside a ui.expansion."""
        from nicegui import context, ui

        before = set(context.client.elements.keys())
        with ui.column():
            create_joins_lab_page()
        new_els = [
            el for eid, el in context.client.elements.items() if eid not in before
        ]
        expansions = [el for el in new_els if isinstance(el, ui.expansion)]
        assert not expansions, (
            f'Advanced options must render inline (#1) — found {len(expansions)} '
            f'ui.expansion element(s) on the page'
        )

    def test_other_side_checkbox_present(self):
        """The other-side toggle is built at page render (inline, not deferred)."""
        from nicegui import context, ui

        before = set(context.client.elements.keys())
        with ui.column():
            create_joins_lab_page()
        new_checkboxes = [
            el for eid, el in context.client.elements.items()
            if eid not in before and isinstance(el, ui.checkbox)
        ]
        assert new_checkboxes, 'expected the inline option checkboxes to be rendered'
