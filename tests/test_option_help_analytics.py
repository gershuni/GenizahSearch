# -*- coding: utf-8 -*-
"""The website's "?" popups are counted (web/components/option_help.py::button): PostHog
``option_help_opened`` (key, page) when one opens, ``option_help_learn_more`` (key) on its
"Learn more ›" link. Through the real /search page (the NiceGUI User simulation of
tests/test_web_variant_settings_per_visitor.py)."""
from __future__ import annotations

import pytest

from tests.test_web_translations_search import _stub_engine
from tests.test_web_variant_settings_per_visitor import (  # noqa: F401  (server is a fixture)
    _fire, run, server,
)
from web.translations import using_language


@pytest.fixture(autouse=True)
def _english_ui():
    with using_language('en'):
        yield


@pytest.mark.usefixtures('server')
def test_opening_a_popup_and_its_learn_more_are_counted(server, monkeypatch):  # noqa: F811
    from nicegui import ui

    import web.analytics as analytics
    _stub_engine(monkeypatch)
    captured = []

    def _capture(event, properties=None, **kwargs):
        if event.startswith('option_help'):
            captured.append((event, dict(properties or {})))
    monkeypatch.setattr(analytics, 'posthog_capture', _capture)
    seen = {}

    async def driver(a):
        await a.open('/search')
        with a._client:
            btn = next(e for e in a._client.elements.values()
                       if 'option-help-search_tab_mode' in getattr(e, '_markers', []))
            menu = next(e for e in btn.descendants() if isinstance(e, ui.menu))
            link = next(e for e in menu.descendants() if isinstance(e, ui.link))
            seen['before'] = list(captured)
            menu.value = True
            menu.value = False
            menu.value = True
        _fire(a, link, 'click')
        seen['after'] = list(captured)

    run(driver, count=1)
    assert seen['before'] == [], 'nothing is counted until a popup opens'
    opened = ('option_help_opened', {'key': 'search_tab_mode', 'page': '/search'})
    assert seen['after'] == [opened, opened, ('option_help_learn_more', {'key': 'search_tab_mode'})], seen
