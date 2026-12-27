# -*- coding: utf-8 -*-
"""Render-smoke: Words on image on ``/browse`` is one button with a menu, by the text, among the image's tools and
in a phone's menu of them; a choice made in one shows in the others, is kept, and reaches the page's script."""
from __future__ import annotations

from unittest.mock import patch

import pytest
from nicegui import ui

from shared.genizah_translations import TRANSLATIONS
from tests.render_smoke.test_browse_button_icons_render_smoke import OPEN_PAGE, _all_elements, _open_browse, _run_browse
from web.components import word_positions


def _drawn(user) -> list:
    return [e for e in _all_elements(user) if 'word-places-switch' in e.classes]


def _controls(user, kind, text='') -> list:
    return [e for e in _all_elements(user) if isinstance(e, kind) and (not text or e.text == text)]


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_one_button_with_its_menu_in_each_place(monkeypatch, lang):
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    kept, told = {}, []

    def tr(text):
        return TRANSLATIONS[text] if lang == 'he' else text

    async def driver(user):
        await _open_browse(user, lambda texts: bool(_drawn(user)))
        drawn = _drawn(user)
        buttons = [e for e in drawn if isinstance(e, ui.button)]
        assert {b.props['data-testid'] for b in buttons} == {'browse-word-places', 'browse-image-word-places'}
        assert all(b.props['aria-label'] == tr('Words on image') and b.props['icon'] == 'highlight_alt' for b in buttons)
        assert [e.props['data-image-entry'] for e in drawn if isinstance(e, ui.menu_item)] == ['word-places']
        switches = _controls(user, ui.checkbox, tr('Show words on the image'))
        ways = [r for r in _controls(user, ui.radio) if 'corner' in r.options]
        assert (len(switches), len(ways)) == (3, 3) and all(s.value for s in switches)

        with user._client:
            ways[1].value = 'corner'
        assert [w.value for w in ways] == ['corner'] * 3
        assert kept[word_positions.LOOK_SETTING]['enlarge'] == 'corner'
        assert [js for js in told if 'setLook' in js and 'corner' in js and 'show(' not in js] != []
        with user._client:
            switches[2].value = False
        assert [s.value for s in switches] == [False] * 3 and kept[word_positions.SETTING] is False
        assert len([js for js in told if 'setOn(false)' in js]) == 1, 'said once, not once for each menu'
        assert all('is-off' in b.classes for b in buttons)
        assert all(not w.parent_slot.parent.visible for w in ways), 'off, there is nothing to choose'

    with patch.object(word_positions, 'safe_user_set', side_effect=kept.__setitem__), \
            patch.object(word_positions.Choices, 'run', lambda _self, js: told.append(js)):
        _run_browse(OPEN_PAGE, driver, lang=lang)


def test_nothing_of_it_while_the_feature_is_off(monkeypatch):
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '0')

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        assert _drawn(user) == []

    _run_browse(OPEN_PAGE, driver)
