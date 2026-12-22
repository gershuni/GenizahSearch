"""Three small layout faults, each a one-line cause that reads as correct in review.

- /download: the button's icon was named ``windows``, which is no Material icon. The font drew
  ``window`` and an empty ``s``, twice the icon's width, so the panes sat half an icon from
  their place: on the label in Hebrew, 33 px from it in English.
- /atlas: the page title had no classes, so it took the framework's own h1 (96 px, weight 300)
  beside every other page's 30 px bold.
- Phones: the page's bottom padding (12 px, 8 px) was less than the room the "How to cite" chip
  takes at the bottom corner (14 px up, 32 px high), so the chip sat on the last line of a page
  scrolled to its end.

These read the sources. The measurements are in the browser and are not repeated here.
"""
from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def _read(rel: str) -> str:
    return (REPO / rel).read_text(encoding='utf-8')


def test_no_page_names_the_icon_that_is_not_one():
    named = [str(path.relative_to(REPO)) for path in (REPO / 'web').rglob('*.py')
             if re.search(r"""icon\s*=\s*['"]windows['"]""", path.read_text(encoding='utf-8'))]
    assert not named, f"'windows' is no Material icon name (the four panes are 'window'): {named}"
    assert "icon='window'," in _read('web/pages/download.py')


def test_the_atlas_title_is_the_size_of_every_other_page_title():
    atlas = _read('web/pages/atlas.py')
    assert "h1(tr('The Visual Genizah Atlas'), classes='text-3xl font-bold'," in atlas
    assert "h1(tr('The Visual Genizah Atlas'))" not in atlas
    # The same size as the page it was measured against. /download's title has been the info
    # pages' own since 2026-12 (web/components/info_page.py): text-3xl's 30 px, bold.
    download = _read('web/pages/download.py')
    assert 'info_hero(' in download
    title = re.search(r'\.gs-info-title \{([^}]*)\}', _read('web/components/info_page.py')).group(1)
    assert 'font-size: 1.875rem;' in title and 'font-weight: 700;' in title


def test_a_phone_page_can_scroll_clear_of_the_cite_chip():
    css = _read('web/static/common.css')
    chip = _read('web/citation_chip.py')
    up = int(re.search(r'^CHIP_BOTTOM_PX = (\d+)$', chip, re.M).group(1))
    high = int(re.search(r'\.citation-chip-btn\.q-btn \{[^}]*min-height:\s*(\d+)px', css).group(1))
    for width in (640, 480):
        blocks = re.findall(r'@media \(max-width: %dpx\) \{(.*?)\n\}' % width, css, re.S)
        foot = re.search(r'\.main-content \{ padding: \d+px \d+px (\d+)px; \}', '\n'.join(blocks))
        assert foot, f'the {width}px block no longer gives .main-content its own bottom padding'
        assert int(foot.group(1)) >= up + high, (
            f'at {width}px the page ends {foot.group(1)}px from the bottom; the chip takes {up + high}px')
