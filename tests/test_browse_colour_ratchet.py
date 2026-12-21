# -*- coding: utf-8 -*-
"""Browse's fixed colours may become fewer, never more.

``web/pages/browse.py`` coloured its own cards, bars and buttons: 113 hex colours and 56 Tailwind
colour shades (``text-green-700``, ``bg-gray-100``) by this test's count before its light pass (design review
2026-12, web item 1). A fixed colour is the same in the light, parchment and dark themes, so the
page's title was dark green on the dark theme and its source chips white on ``#4caf50``.

The page now takes its colours from the theme: the variables in ``web/static/common.css``
(``--text-primary``, ``--bg-masthead``, ``--image-frame``...) and Quasar's theme classes
(``text-primary``, ``text-negative``), which those variables drive. What is left is fixed on
purpose: the search mark, the print sheet's black rule, the full-screen image's black, and a
list's default colour, which is data.

So both counts are pinned:

- a fixed colour added: the test fails. Use a theme variable or a theme class; a new colour
  gets a name in ``common.css``, in each theme;
- one removed: the test fails until the pin is lowered to the new number in the same change,
  so the room cannot fill again.
"""
from __future__ import annotations

import re
from pathlib import Path

BROWSE = Path(__file__).resolve().parents[1] / 'web' / 'pages' / 'browse.py'

#: 113 before the light pass. Left: the search mark (5), the print rules (2), the full-screen
#: image's black (1), a list's default colour (1).
PINNED_HEX = 9
#: 56 before the light pass.
PINNED_TAILWIND = 0

# A pull request or review named in a comment ("PR #484", "Codex on #434", or the reviewer's name just
# before the number): not a colour.
_REFERENCE = re.compile(r'(?:Codex|PR)(?: on)? #\d+')
_HEX = re.compile(r'(?<![\w#&])#(?:[0-9a-fA-F]{6}|[0-9a-fA-F]{3})(?![\w-])')
_TAILWIND = re.compile(
    r'(?<![\w-])(?:[a-z]+:)*'
    r'(?:text|bg|border|ring|from|via|to|fill|stroke|outline|divide|decoration|shadow|accent|caret|placeholder)'
    r'-(?:slate|gray|zinc|neutral|stone|red|orange|amber|yellow|lime|green|emerald|teal|cyan|sky|blue|indigo'
    r'|violet|purple|fuchsia|pink|rose)-\d{2,3}(?![\w-])'
)


def hex_colours(source: str) -> list[str]:
    return _HEX.findall(_REFERENCE.sub('', source))


def tailwind_shades(source: str) -> list[str]:
    return _TAILWIND.findall(source)


def test_the_counts_read_colours_and_nothing_else():
    sample = ("style('color: #fff; background: #1a1a1a') classes('text-green-700 hover:bg-gray-100')\n"
              "# (PR #107) (PR #484) (Codex on #434) &#123; id='#main-box' text-primary bg-green-7\n")
    assert hex_colours(sample) == ['#fff', '#1a1a1a']
    assert tailwind_shades(sample) == ['text-green-700', 'hover:bg-gray-100']


def _report(found: list[str]) -> str:
    counts: dict[str, int] = {}
    for colour in found:
        counts[colour] = counts.get(colour, 0) + 1
    return ', '.join(f'{c} x{n}' for c, n in sorted(counts.items(), key=lambda kv: -kv[1]))


def test_fixed_colours_do_not_grow_and_the_pins_follow_them_down():
    source = BROWSE.read_text(encoding='utf-8')
    for name, found, pinned, constant in (
            ('hex colours', hex_colours(source), PINNED_HEX, 'PINNED_HEX'),
            ('Tailwind colour shades', tailwind_shades(source), PINNED_TAILWIND, 'PINNED_TAILWIND')):
        total = len(found)
        assert total <= pinned, (
            f'{total} {name} in web/pages/browse.py, {total - pinned} more than the {pinned} pinned: '
            f'{_report(found)}. Use a theme variable (web/static/common.css) or a theme class '
            f'(text-primary, text-negative...); a new colour gets a name in common.css, in each theme.'
        )
        assert total == pinned, (
            f'{total} {name} in web/pages/browse.py, {pinned - total} fewer than the {pinned} pinned. '
            f'Lower {constant} in {Path(__file__).name} to {total}, so the room cannot fill again.'
        )


def test_the_theme_variables_browse_reads_exist_in_every_theme():
    """A variable the page names but no theme defines falls back to nothing: the Reading Desk's
    lists and the lookup's results named --border-subtle and --bg-surface, which never existed."""
    css = (BROWSE.parents[1] / 'static' / 'common.css').read_text(encoding='utf-8')
    defined = set(re.findall(r'(--[\w-]+)\s*:', css))
    used = set(re.findall(r'var\((--[\w-]+)', BROWSE.read_text(encoding='utf-8')))
    # set by the page itself or by Quasar and NiceGUI at run time
    used -= {'--gs-text-scale', '--q-primary', '--q-positive', '--q-negative', '--q-warning', '--q-info'}
    used = {v for v in used if not v.startswith(('--rd-', '--browse-'))}
    assert used <= defined, sorted(used - defined)


def test_the_masthead_reads_white_in_every_theme():
    """The manuscript's card and the dialogs' heads: white text, and the soft line under it,
    at 4.5:1 on both ends of the masthead's gradient, in each theme."""
    css = (BROWSE.parents[1] / 'static' / 'common.css').read_text(encoding='utf-8')

    def block(selector: str) -> str:
        return css[css.index(selector + ' {'):][:4000].split('\n}', 1)[0]

    def lum(colour: str) -> float:
        colour = colour.lstrip('#')
        chans = [int(colour[i:i + 2], 16) / 255 for i in (0, 2, 4)]
        chans = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in chans]
        return 0.2126 * chans[0] + 0.7152 * chans[1] + 0.0722 * chans[2]

    def ratio(a: str, b: str) -> float:
        hi, lo = sorted((lum(a), lum(b)), reverse=True)
        return (hi + 0.05) / (lo + 0.05)

    root = block(':root')
    for theme in (':root', '[data-theme="parchment"]', '[data-theme="dark"]'):
        own = block(theme)

        def var(name: str) -> str:
            for text in (own, root):
                m = re.search(re.escape(name) + r':\s*([^;]+);', text)
                if m:
                    return m.group(1).strip()
            raise AssertionError(f'{name} not in {theme}')

        ends = re.findall(r'#[0-9a-fA-F]{6}', var('--bg-masthead'))
        assert len(ends) == 2, (theme, ends)
        for ground in ends + [var('--primary-ground')]:
            for ink in (var('--text-on-masthead'), var('--text-on-masthead-soft')):
                assert ratio(ink, ground) >= 4.5, (theme, ink, ground, round(ratio(ink, ground), 2))
