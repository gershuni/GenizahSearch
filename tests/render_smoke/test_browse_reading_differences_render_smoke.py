# -*- coding: utf-8 -*-
"""Render-smoke: "Where the readings differ" on ``/browse`` is a button by the text, off until the reader presses it;
the choice is kept and reaches the page's script. Nothing of it while the feature is off."""
from __future__ import annotations

from unittest.mock import patch

import pytest

from shared.genizah_translations import TRANSLATIONS
from tests.render_smoke.test_browse_button_icons_render_smoke import OPEN_PAGE, _all_elements, _open_browse, _run_browse
from web.components import reading_differences


def _buttons(user) -> list:
    return [e for e in _all_elements(user) if 'reading-differences-switch' in e.classes]


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_button_and_what_it_keeps(monkeypatch, lang):
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.delenv('READING_DIFFERENCES_ENABLED', raising=False)       # on by itself, beside the word places
    kept, told = {}, []

    async def driver(user):
        await _open_browse(user, lambda texts: bool(_buttons(user)))
        button, = _buttons(user)
        name = 'Where the readings differ'
        assert button.props['aria-label'] == (TRANSLATIONS[name] if lang == 'he' else name)
        assert button.props['icon'] == 'difference' and button.props['aria-pressed'] == 'true'     # marked at first
        with user._client:
            for listener in button._event_listeners.values():
                if listener.type == 'click':
                    listener.handler(None)
        assert button.props['aria-pressed'] == 'false' and kept == {reading_differences.SETTING: False}
        assert [js for js in told if js.endswith('setOn(false)')]

    with patch.object(reading_differences, 'safe_user_set', side_effect=kept.__setitem__), \
            patch.object(reading_differences.ReadingDifferences, '_run', lambda _self, js: told.append(js)):
        _run_browse(OPEN_PAGE, driver, lang=lang)


def test_nothing_of_it_while_the_feature_is_off(monkeypatch):
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setenv('READING_DIFFERENCES_ENABLED', '0')

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        assert _buttons(user) == []

    _run_browse(OPEN_PAGE, driver)
