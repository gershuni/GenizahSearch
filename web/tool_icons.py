"""The site's own icons: one for each of its tools, and the mark beside its name in the header.

Material's icon font draws every other icon on the site (close, add, settings, help...). These
stand for the site's own tools, where a stock glyph said little (an open book for Browse by
Shelfmark, two arrows for Parallels Search, a Venn diagram for Joins Lab, a robot for AI tools),
and are drawn for it.

The drawings themselves are in ``shared/tool_drawings.py``, with their drawing rules: the desktop
draws the same ones.

``tool_icon(name)`` gives the string Quasar's icon component draws as an inline SVG: each path
as ``d@@style``, joined by ``&&``, then ``|`` and the view box. Quasar takes a name as a drawing
when it begins with M and a number (``tests/test_tool_icons.py`` reads that test from the bundled
Quasar). Anything that takes an icon name takes one: ``ui.icon(...)``, ``ui.button(icon=...)``.

The mark is not a drawing: no drawing at its size looked like a Genizah fragment rather than a page
of notes. It is the fragment of the app icon (``static/genizahsearch-icon-512.png``), cut from its
blue mount (``SITE_MARK``), in its own colours in every theme.

They are given by tool, never by Material name: the same Material names stand for other things
on buttons elsewhere. Used by the side menu (``web/main.py``), the home page's tool cards and its
More tools card (``web/pages/home.py``), the header's mark, and Browse (``web/pages/browse.py``:
Parallels Search, Add to Puzzle, the shelf beside its lookup box).
"""
from __future__ import annotations

import hashlib
from pathlib import Path

from shared.tool_drawings import DRAWINGS, RANDOM_FRAGMENT_ICON as _DIE

# Request the same outline as the desktop, even on pages with filled icons.
RANDOM_FRAGMENT_ICON = f'o_{_DIE}'

_LINE = 'fill:none;stroke:currentColor;stroke-width:2;stroke-linecap:round;stroke-linejoin:round'
_FILL = 'fill:currentColor;stroke:none'
_VIEW_BOX = '0 0 24 24'


def tool_icon(name: str) -> str:
    """The icon of the tool *name* (a key of ``DRAWINGS``), as the string Quasar draws."""
    paths = DRAWINGS[name]
    return '&&'.join(f'{d}@@{_FILL if filled else _LINE}' for d, filled in paths) + f'|{_VIEW_BOX}'


def tool_icon_html(name: str) -> str:
    """The same icon as HTML, for the rows a page writes itself: only Quasar's own component reads
    the string of ``tool_icon``."""
    paths = ''.join(f'<path d="{d}" style="{_FILL if filled else _LINE}"/>' for d, filled in DRAWINGS[name])
    return f'<i class="q-icon notranslate" aria-hidden="true"><svg viewBox="{_VIEW_BOX}">{paths}</svg></i>'


# The header's mark: the app icon's fragment, 84 px square for a 28 px place on a 3x screen. Its
# address carries the file's content hash, so /static answers it as immutable
# (web/framework_patches.py::versioned_static_cache_control) and a new picture is a new address.
SITE_MARK_FILE = Path(__file__).resolve().parent / 'static' / 'genizah-fragment-mark.png'


def _content_version(path: Path) -> str:
    try:
        return hashlib.md5(path.read_bytes()).hexdigest()[:10]
    except OSError:
        return '0' * 10


SITE_MARK = f'img:/static/{SITE_MARK_FILE.name}?v={_content_version(SITE_MARK_FILE)}'
