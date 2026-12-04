# -*- coding: utf-8 -*-
"""Render-smoke: the side menu links to the website's privacy policy.

``web/main.py::create_layout`` puts "Privacy Policy" beside the accessibility statement at
the foot of the side menu on every page; it opens ``/privacy`` (web/public_pages.py). Harness:
the homepage User context of ``test_home_teaser_render_smoke.py``.
"""
from __future__ import annotations

import pytest
from nicegui import ui

from tests.render_smoke.test_home_teaser_render_smoke import _all_elements, _run_home_smoke


def _links(user) -> dict[str, str]:
    """Every rendered ``ui.link``: its address -> its text."""
    return {el._props['href']: el.text for el in _all_elements(user)
            if isinstance(el, ui.link) and isinstance(el._props.get('href'), str)}


@pytest.mark.parametrize('lang, label, neighbour', [
    ('he', 'מדיניות פרטיות', 'הצהרת נגישות'),
    ('en', 'Privacy Policy', 'Accessibility Statement'),
])
def test_the_side_menu_links_to_the_privacy_policy(lang, label, neighbour):
    async def driver(user):
        await user.open('/')
        links = _links(user)
        assert links.get('/privacy') == label, links
        assert links.get('/accessibility') == neighbour, links

    _run_home_smoke(driver, lang=lang)
