"""Browse's screen-reader title takes no width: in English it widened the page by 48-56 px.

The title "Browse Manuscripts" is for screen readers only (``.browse-page-title``). Its wrapper div
gets ``w-full`` from ``web/components/typography.py`` and was taken out of the column with
``position: absolute`` alone, so its box was the page's full width measured from where the column
starts: in a left-to-right page it ran past the window's right edge, and the page scrolled sideways
(1,488 px in a 1,432 px window at 1440x900; measured 2026-12-20 and 2026-12-21). Hebrew was not
affected: there the box ran off the left edge, which does not scroll.

This reads the rule; the measurement is in the browser.
"""
from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def _rule(selector: str) -> str:
    source = (REPO / 'web' / 'pages' / 'browse.py').read_text(encoding='utf-8')
    found = re.findall(r'^\s*' + re.escape(selector) + r'\s*\{([^}]*)\}', source, re.M)
    assert len(found) == 1, f'{selector}: {len(found)} rules'
    return found[0]


def test_the_title_wrapper_is_visually_hidden_and_takes_no_width():
    wrap = _rule('.browse-title-wrap')
    for prop in ('position: absolute !important;', 'width: 1px !important;', 'height: 1px !important;',
                 'overflow: hidden !important;'):
        assert prop in wrap, f'{prop} missing from .browse-title-wrap: {wrap}'


def test_the_title_is_still_on_the_page_for_screen_readers():
    """Visually hidden, not removed: no display: none or visibility: hidden on either."""
    for selector in ('.browse-title-wrap', '.browse-page-title'):
        rule = _rule(selector)
        assert 'display: none' not in rule and 'visibility: hidden' not in rule, (selector, rule)
    source = (REPO / 'web' / 'pages' / 'browse.py').read_text(encoding='utf-8')
    assert "h1(tr('Browse Manuscripts'), classes='" in source
