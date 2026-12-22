# -*- coding: utf-8 -*-
"""Joins Lab and the Joined Fragments dialogs take their colours from the theme.

``web/pages/joins_lab.py``, ``web/components/joins_builder.py``, ``joins_panel.py`` and
``known_joins_group.py`` had 28 hex colours, 57 Tailwind colour shades (``text-gray-500``,
``bg-green-50``) and 22 Quasar colours by name (``color=green``, ``text-white``) by this test's
count before their light pass (design review 2026-12, web item 2). A fixed colour is the same in
the light, parchment and dark themes: the dialogs' heads were green on parchment, the fragment on
screen a pale green under the dark theme's light text, and Joins Lab's reset button read
``--negative``, which no theme defines.

Now the colours come from the theme: the variables in ``web/static/common.css`` (``--bg-masthead``,
``--text-muted``, ``--bg-active``...) and Quasar's theme colours (``color=primary``,
``text-negative``). Who recorded a join keeps its badge colour in every theme, as on the desktop:
those are named once in ``common.css`` (``--source-*``), not written in these files.

So the counts are pinned at nothing, and the joins rules in ``common.css`` hold no colour of
their own either.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FILES = [
    ROOT / 'web' / 'pages' / 'joins_lab.py',
    ROOT / 'web' / 'components' / 'joins_builder.py',
    ROOT / 'web' / 'components' / 'joins_panel.py',
    ROOT / 'web' / 'components' / 'known_joins_group.py',
]
CSS = ROOT / 'web' / 'static' / 'common.css'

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
# A Quasar colour by name in a props string rather than the theme's (color=green, text-color=white),
# and white or black as a class.
_QUASAR_NAMED = re.compile(
    r"""(?<![\w-])(?:color|text-color)="""
    r"""(?!(?:primary|secondary|accent|positive|negative|info|warning|dark|transparent)['"\s])"""
    r"""[a-z-]+\d*(?=['"\s])"""
)
_WHITE_BLACK = re.compile(r'(?<![\w-])(?:[a-z]+:)*(?:text|bg|border)-(?:white|black)(?:/\d+)?(?![\w-])')


def hex_colours(source: str) -> list[str]:
    return _HEX.findall(_REFERENCE.sub('', source))


def tailwind_shades(source: str) -> list[str]:
    return _TAILWIND.findall(source)


def quasar_named(source: str) -> list[str]:
    return _QUASAR_NAMED.findall(source) + _WHITE_BLACK.findall(source)


def _joins_rules() -> str:
    css = CSS.read_text(encoding='utf-8')
    start = css.index('/* Joins Lab and the Joined Fragments dialogs')
    return css[start:css.index('/* Compare on a phone', start)]


def _theme_block(css: str, selector: str) -> str:
    return css[css.index(selector + ' {'):][:4000].split('\n}', 1)[0]


@pytest.mark.parametrize('path', FILES, ids=lambda p: p.name)
def test_no_fixed_colour_in_the_page(path):
    source = path.read_text(encoding='utf-8')
    found = hex_colours(source) + tailwind_shades(source) + quasar_named(source)
    assert found == [], (
        f'{path.relative_to(ROOT)} names fixed colours: {found}. Use a theme variable '
        f'(web/static/common.css) or a theme colour (color=primary, text-negative); a new colour '
        f'gets a name in common.css, in each theme.'
    )


def test_the_joins_rules_name_no_colour_of_their_own():
    rules = _joins_rules()
    assert '.gs-joins-head' in rules and '.gs-joins-current' in rules
    assert hex_colours(rules) == [], hex_colours(rules)
    assert not re.search(r'\brgba?\(', rules), 'a colour written in the joins rules'


def test_the_theme_variables_the_pages_read_exist_in_every_theme():
    """A variable named but defined by no theme falls back to nothing: Joins Lab's reset button
    read --negative, which never existed."""
    css = CSS.read_text(encoding='utf-8')
    defined = set(re.findall(r'(--[\w-]+)\s*:', css))
    used = set()
    for path in FILES:
        used |= set(re.findall(r'var\((--[\w-]+)', path.read_text(encoding='utf-8')))
    used |= set(re.findall(r'var\((--[\w-]+)', _joins_rules()))
    assert used <= defined, sorted(used - defined)


def test_who_recorded_a_join_reads_white_in_every_theme():
    """The source badges (known_joins_group.badge_for_source, also in the Joined Fragments
    dialog): white on each ground at 4.5:1, in each theme."""
    from web.components.known_joins_group import _SOURCE_COLORS, _SOURCE_DEFAULT

    css = CSS.read_text(encoding='utf-8')

    def lum(colour: str) -> float:
        colour = colour.lstrip('#')
        chans = [int(colour[i:i + 2], 16) / 255 for i in (0, 2, 4)]
        chans = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in chans]
        return 0.2126 * chans[0] + 0.7152 * chans[1] + 0.0722 * chans[2]

    def ratio(a: str, b: str) -> float:
        hi, lo = sorted((lum(a), lum(b)), reverse=True)
        return (hi + 0.05) / (lo + 0.05)

    grounds = [colour for _label, colour in [*_SOURCE_COLORS.values(), _SOURCE_DEFAULT]]
    names = [re.fullmatch(r'var\((--[\w-]+)\)', g).group(1) for g in grounds]
    assert '--primary-ground' in names  # a reader's own join, in the theme's main colour
    root = _theme_block(css, ':root')
    for theme in (':root', '[data-theme="parchment"]', '[data-theme="dark"]'):
        own = _theme_block(css, theme)

        def var(name: str) -> str:
            for text in (own, root):
                m = re.search(re.escape(name) + r':\s*(#[0-9a-fA-F]{6})\s*;', text)
                if m:
                    return m.group(1)
            raise AssertionError(f'{name} not in {theme}')

        ink = var('--text-on-masthead')
        for name in names:
            ground = var(name)
            assert ratio(ink, ground) >= 4.5, (theme, name, ground, round(ratio(ink, ground), 2))


def test_the_count_can_fail():
    sample = ("style('color: #fff') classes('bg-green-100 text-primary hover:bg-gray-50') props('color=green')\n"
              "# (PR #107) (Codex on #434) props('flat color=primary') props('color=negative') id='#main-box'\n"
              "props('text-color=white') classes('text-white/80 text-negative') props('color=deep-orange-1 dense')\n"
              "create_list(name, color=chosen['value'], color=colour) props('color=warning')\n")
    assert hex_colours(sample) == ['#fff']
    assert tailwind_shades(sample) == ['bg-green-100', 'hover:bg-gray-50']
    assert quasar_named(sample) == ['color=green', 'text-color=white', 'color=deep-orange-1', 'text-white/80']
