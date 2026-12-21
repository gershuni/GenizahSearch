# -*- coding: utf-8 -*-
"""My Lists takes its colours from the theme; a list's own colour is the user's data.

``web/pages/lists.py`` and the lists column it draws (``web/components/project_tree.py``) had
16 hex colours and 28 Tailwind colour shades (``text-green-800``, ``bg-blue-100``) by this
test's count before the page was rebuilt (design review 2026-12). A fixed colour is the same in
the light, parchment and dark themes: the page's title was dark green on the dark theme's card
(2.05:1), the chosen list a pale green under light text.

Now the colours come from the theme: the variables in ``web/static/common.css`` (``--bg-card``,
``--primary-700``, ``--bg-active``...) and Quasar's theme colours (``color=primary``,
``text-negative``). What is the user's is drawn as it is: a list's and a project's colour, from
their data or from the palettes a new one is given (``shared/lists_manager.py``,
``web/user_lists.py``), never written in these files.

So both counts are pinned at nothing, and the page's rules in ``common.css`` hold no colour of
their own either.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FILES = [ROOT / 'web' / 'pages' / 'lists.py', ROOT / 'web' / 'components' / 'project_tree.py']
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
# A Quasar colour by name in a props string rather than the theme's (color=green, text-color=red).
_QUASAR_NAMED = re.compile(r"""(?<![\w-])(?:color|text-color)=(?!primary|negative|positive|transparent)[a-z-]+(?=['"\s])""")


def hex_colours(source: str) -> list[str]:
    return _HEX.findall(_REFERENCE.sub('', source))


def tailwind_shades(source: str) -> list[str]:
    return _TAILWIND.findall(source)


def quasar_named(source: str) -> list[str]:
    return _QUASAR_NAMED.findall(source)


def _lists_rules() -> str:
    css = CSS.read_text(encoding='utf-8')
    start = css.index('/* Lists (web/pages/lists.py, web/components/project_tree.py)')
    return css[start:css.index('/* The Blau dictionary companion', start)]


@pytest.mark.parametrize('path', FILES, ids=lambda p: p.name)
def test_no_fixed_colour_in_the_page(path):
    source = path.read_text(encoding='utf-8')
    found = hex_colours(source) + tailwind_shades(source) + quasar_named(source)
    assert found == [], (
        f'{path.relative_to(ROOT)} names fixed colours: {found}. Use a theme variable '
        f'(web/static/common.css) or a theme colour (color=primary, text-negative); a list\'s '
        f'colour comes from its data.'
    )


def test_the_pages_rules_name_no_colour_of_their_own():
    rules = _lists_rules()
    assert '.lists-layout' in rules and '.lists-preview' in rules
    assert hex_colours(rules) == [], hex_colours(rules)
    assert not re.search(r'\brgba?\(', rules), 'a colour written in the Lists rules'


def test_the_theme_variables_the_page_reads_exist_in_every_theme():
    """A variable named but defined by no theme falls back to nothing."""
    css = CSS.read_text(encoding='utf-8')
    defined = set(re.findall(r'(--[\w-]+)\s*:', css))
    used = set()
    for path in FILES:
        used |= set(re.findall(r'var\((--[\w-]+)', path.read_text(encoding='utf-8')))
    used |= set(re.findall(r'var\((--[\w-]+)', _lists_rules()))
    used -= {'--list-colour'}   # set on the element: the list's own colour
    assert used <= defined, sorted(used - defined)


def test_the_count_can_fail():
    sample = ("style('color: #fff') classes('bg-green-100 text-primary') props('color=green')\n"
              "# (PR #107) (Codex on #434) props('flat color=primary') props('color=negative') id='#main-box'\n"
              "create_list(name, color=chosen['value'], color=colour)\n")
    assert hex_colours(sample) == ['#fff']
    assert tailwind_shades(sample) == ['bg-green-100']
    assert quasar_named(sample) == ['color=green']
