"""The "How to cite" chip is at the bottom right in both languages, away from the side menu.

It was fixed at the bottom of the inline start: the right in Hebrew, over the page, but the left in
English, where the side menu is too, so it covered the menu's foot (the theme buttons when the page
opened, the accessibility and privacy links once it scrolled; measured at 1440x900, 2026-12-17 and
2026-12-21). The menu is on the left in both languages: ``web/main.py`` asks Quasar for a drawer on
the 'right' in RTL, which Quasar draws on the left.

These read the sources; the measurements are in the browser.
"""
from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def _read(rel: str) -> str:
    return (REPO / rel).read_text(encoding='utf-8')


def _chip_style() -> str:
    found = re.search(r"chip = ui\.element\('div'\)\.classes\('citation-chip print-hide'\)\.style\(\s*f?'([^']*)'",
                      _read('web/citation_chip.py'))
    assert found, 'the chip is no longer built where this test looks for it'
    return found.group(1)


def test_the_chip_is_at_the_bottom_right_in_both_languages():
    style = _chip_style()
    assert 'position: fixed;' in style
    assert re.search(r'(^|;\s*)right:', style), style
    assert 'inset-inline' not in style and not re.search(r'(^|;\s*)left:', style), (
        'a side that follows the language puts the chip over the side menu in one of them')


def test_the_side_menu_is_on_the_left_in_both_languages():
    """What the chip's side rests on: Quasar draws a 'right' drawer on the left in RTL. If this
    pairing changes, the menu moves and the chip has to move with it."""
    assert "drawer_side = 'right' if rtl_mode else 'left'" in _read('web/main.py')


def test_the_menu_foot_keeps_no_room_for_the_chip():
    footer = re.search(r'\.sidebar-footer \{([^}]*)\}', _read('web/static/common.css')).group(1)
    assert re.search(r'padding:\s*10px 16px;', footer), footer


def test_the_lists_preview_scrolls_clear_of_the_chip():
    """In English the My Lists preview is on the right, its foot 16-20 px from the window's bottom."""
    css = _read('web/static/common.css')
    chip = _read('web/citation_chip.py')
    up = int(re.search(r'^CHIP_BOTTOM_PX = (\d+)$', chip, re.M).group(1))
    high = int(re.search(r'\.citation-chip-btn\.q-btn \{[^}]*min-height:\s*(\d+)px', css).group(1))
    foot = re.search(r'^\.lists-preview \{[^}]*padding: \d+px \d+px (\d+)px;', css, re.M)
    assert foot, 'the preview no longer gives its foot its own padding'
    assert int(foot.group(1)) >= up + high, (foot.group(1), up + high)
