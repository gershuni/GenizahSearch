# -*- coding: utf-8 -*-
"""Community, Parallels Search and five dialogs take their colours from the theme.

Design review 2026-12, web item 6, Browse's recipe (tests/test_browse_colour_ratchet.py). By this
test's count, before the pass:

=======================================  ===  ========  ======  ===
file                                     hex  Tailwind  Quasar  rgb
=======================================  ===  ========  ======  ===
the Community page (since replaced)       12        11      16    0
web/pages/parallels.py (Parallels)        13         2       9    2
web/components/text_editor.py              7        24       1    0
web/components/anchor_viewer.py           23         0      10    1
web/components/catalog_dialog.py          15         0       1    0
web/components/visual_similarity_dialog   15         0       5    1
web/components/comment_dialog.py           1        13       0    0
=======================================  ===  ========  ======  ===

A fixed colour is the same in the light, parchment and dark themes: Community's original and
corrected texts were dark on pale red and pale green in the dark theme, the anchor viewer's text a
cream box there, the editor's original text a light grey box.

Now the colours come from the theme: the variables in ``web/static/common.css`` and the classes
named after them (``gs-muted``, ``gs-ground``, ``gs-on-frame``...), and Quasar's theme colours
(``color=negative``, ``text-positive``), which the themes tune for contrast. The catalogue and
Visual Similarity dialogs keep their own purple and orange, named once in ``common.css``
(``--dialog-catalog``, ``--dialog-vs``), as the bibliography and measurements dialogs keep theirs.

What is left is fixed on purpose, and pinned:

- a list's default colour, ``#999`` (Community 2, the comment dialog 1): data, as on Browse;
- the anchor viewer's full-screen black (2) and the red of a join's marked words, the same span
  ``shared/joins_lab.py::htmlify`` writes (1, and 2 in its docstrings).

A fixed colour added fails the test: use a theme variable or class; a new colour gets a name in
``common.css``. One removed fails it too, until the pin is lowered in the same change.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CSS = ROOT / 'web' / 'static' / 'common.css'

#: (hex, Tailwind, Quasar by name, rgb) left in each file.
PINNED = {
    'web/pages/community.py': (0, 0, 0, 0),
    'web/pages/community_parts.py': (0, 0, 0, 0),
    'web/pages/community_post.py': (0, 0, 0, 0),
    'web/pages/community_share.py': (0, 0, 0, 0),
    'web/components/changed_words.py': (0, 0, 0, 0),
    'web/pages/parallels.py': (0, 0, 0, 0),
    'web/components/text_editor.py': (0, 0, 0, 0),
    'web/components/anchor_viewer.py': (5, 0, 0, 0),
    'web/components/catalog_dialog.py': (0, 0, 0, 0),
    'web/components/visual_similarity_dialog.py': (0, 0, 0, 0),
    'web/components/comment_dialog.py': (1, 0, 0, 0),
}

# A pull request or review named in a comment ("PR #484", "Codex on #434"): not a colour.
_REFERENCE = re.compile(r'(?:Codex|PR)(?: on)? #\d+')
_HEX = re.compile(r'(?<![\w#&])#(?:[0-9a-fA-F]{6}|[0-9a-fA-F]{3})(?![\w-])')
_TAILWIND = re.compile(
    r'(?<![\w-])(?:[a-z]+:)*'
    r'(?:text|bg|border|ring|from|via|to|fill|stroke|outline|divide|decoration|shadow|accent|caret|placeholder)'
    r'-(?:slate|gray|zinc|neutral|stone|red|orange|amber|yellow|lime|green|emerald|teal|cyan|sky|blue|indigo'
    r'|violet|purple|fuchsia|pink|rose)-\d{2,3}(?![\w-])'
)
# A shade picked at run time: text-{card["color"]}-500.
_TAILWIND_BUILT = re.compile(r'(?<![\w-])(?:text|bg|border)-\{[^}]+\}-\d{2,3}(?![\w-])')
_QUASAR_NAMED = re.compile(
    r"""(?<![\w-])(?:color|text-color)="""
    r"""(?!(?:primary|secondary|accent|positive|negative|info|warning|dark|transparent)['"\s])"""
    r"""[a-z-]+\d*(?=['"\s])"""
)
_WHITE_BLACK = re.compile(r'(?<![\w-])(?:[a-z]+:)*(?:text|bg|border)-(?:white|black)(?:/\d+)?(?![\w-])')
_RGB = re.compile(r'rgba?\(\s*\d')


def counts(source: str) -> tuple[int, int, int, int]:
    return (
        len(_HEX.findall(_REFERENCE.sub('', source))),
        len(_TAILWIND.findall(source)) + len(_TAILWIND_BUILT.findall(source)),
        len(_QUASAR_NAMED.findall(source)) + len(_WHITE_BLACK.findall(source)),
        len(_RGB.findall(source)),
    )


@pytest.mark.parametrize('path', sorted(PINNED))
def test_the_fixed_colours_are_pinned(path):
    found = counts((ROOT / path).read_text(encoding='utf-8'))
    assert found == PINNED[path], (
        f'{path}: (hex, Tailwind, Quasar by name, rgb) = {found}, pinned {PINNED[path]}. '
        'A new fixed colour: use a theme variable or class (web/static/common.css). '
        'One fewer: lower the pin in this change.')


def test_the_counter_sees_each_kind():
    sample = ("style('color: #fff; background: #1a1a1a') classes('text-green-700 hover:bg-gray-100')\n"
              "classes(f'text-2xl text-{card[\"color\"]}-500') props('color=red') classes('text-white')\n"
              "props('color=negative') style('background: rgba(0, 0, 0, .1)') PR #484")
    assert counts(sample) == (2, 3, 2, 1)


def _helpers() -> str:
    css = CSS.read_text(encoding='utf-8')
    start = css.index('/* Theme colours for pages and dialogs that coloured their own text and grounds')
    return css[start:]


def test_the_helper_classes_name_only_theme_colours():
    """The classes the seven files use hold no colour of their own, except the two dialogs' own
    colours, each named once with a dark-theme text shade."""
    helpers = _helpers()
    own = helpers[helpers.index(':root {'):helpers.index('.gs-vs-rank')]
    rest = helpers.replace(own, '')
    assert not _HEX.findall(rest), _HEX.findall(rest)
    assert not _RGB.findall(rest)
    for name in ('--dialog-catalog', '--dialog-catalog-light', '--dialog-catalog-text', '--dialog-vs',
                 '--dialog-vs-light', '--dialog-vs-text'):
        assert re.search(re.escape(name) + r':\s*#[0-9a-f]{6};', own), name
    dark = own[own.index('[data-theme="dark"]'):]
    assert '--dialog-catalog-text' in dark and '--dialog-vs-text' in dark


@pytest.mark.parametrize('name', ['gs-text', 'gs-secondary', 'gs-muted', 'gs-faint', 'gs-ground',
                                  'gs-ground-raised', 'gs-surface', 'gs-hover', 'gs-rule', 'gs-on-frame',
                                  'gs-on-frame-muted', 'gs-soft-warning', 'gs-soft-positive',
                                  'gs-soft-negative', 'gs-badge-neutral', 'gs-stripe-negative',
                                  'gs-stripe-positive', 'gs-vs-rank', 'gs-chip-primary'])
def test_each_helper_class_is_defined_once(name):
    assert len(re.findall(r'^\.' + re.escape(name) + r'(?::hover)?\s*\{', _helpers(), re.M)) == 1, name
