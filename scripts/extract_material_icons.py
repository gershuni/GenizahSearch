"""Write ``shared/material_icons.py``: the Material Icons drawings the desktop uses.

The website draws its icons with Material's icon fonts, which NiceGUI ships (Quasar's
``material-icons-outlined``). The desktop takes its icons from the same font file, so both apps
draw one set: the outlined one, the weight of the website's side menu and of its own tool drawings
(``shared/tool_drawings.py``). Nothing is downloaded: the font is read from the NiceGUI package
installed for the website.

Each icon is its glyph's outline as an SVG path on Material's 24 x 24 grid (y downwards), filled
with the non-zero rule. Run it after adding a name to ``NAMES`` or after a NiceGUI upgrade:

    python scripts/extract_material_icons.py           # write the module
    python scripts/extract_material_icons.py --check   # exit 1 if the module is out of date

``tests/test_desktop_icons.py`` runs the check where NiceGUI and fontTools are installed.
"""
from __future__ import annotations

import argparse
import functools
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "shared" / "material_icons.py"
#: The font family the icons come from.
FAMILY = "Material Icons Outlined"

# The Material names the desktop draws, by the website's name for each (``ui.icon('save')``).
NAMES = (
    "account_circle", "add_link", "anchor", "arrow_downward", "arrow_upward", "auto_stories", "block",
    "brightness_6", "cancel", "casino", "category", "check_circle", "chevron_left", "chevron_right", "close", "comment", "compare", "compare_arrows", "difference",
    "content_copy", "contrast", "crop", "crop_rotate", "delete", "density_medium", "description", "download", "edit", "edit_note",
    "expand_less", "expand_more", "explore", "fact_check", "filter_alt", "flip_to_back", "flip_to_front", "folder", "format_line_spacing", "format_quote", "fullscreen",
    "grid_view", "help_center", "help_outline", "highlight_alt", "history", "home", "hourglass_top", "image", "info", "invert_colors",
    "keyboard", "language", "library_add", "library_books", "lightbulb", "link", "lock", "menu", "menu_book",
    "new_releases", "note", "note_add", "open_in_new", "palette", "pause", "play_arrow", "print",
    "publish", "push_pin", "radio_button_unchecked", "refresh", "restart_alt", "rotate_left",
    "rotate_right", "save", "schedule", "science", "search", "search_off", "sell", "send", "settings", "skip_next", "skip_previous", "space_bar", "star", "star_border",
    "straighten", "swap_horiz", "sync_alt", "thumb_down", "thumb_up", "translate", "tune", "undo", "visibility",
    "visibility_off", "warning", "zoom_in", "zoom_out",
)


@functools.lru_cache(maxsize=None)
def _font_files() -> dict[str, pathlib.Path]:
    """NiceGUI's font files by family (their file names are hashes)."""
    import nicegui
    from fontTools.ttLib import TTFont

    files = {}
    for path in sorted((pathlib.Path(nicegui.__file__).parent / "static" / "fonts").glob("*.woff2")):
        files.setdefault(TTFont(str(path), lazy=True)["name"].getDebugName(1), path)
    return files


def font_path(family: str) -> pathlib.Path:
    """The NiceGUI font file whose family is *family*."""
    try:
        return _font_files()[family]
    except KeyError:
        raise FileNotFoundError(f"no {family!r} font in the installed NiceGUI") from None


def _ligature(font, name: str) -> str:
    """The glyph the font's ligature table makes of *name*'s letters."""
    cmap = font.getBestCmap()
    letters = [cmap[ord(c)] for c in name]
    for lookup in font["GSUB"].table.LookupList.Lookup:
        for sub in lookup.SubTable:
            ligatures = getattr(sub, "ligatures", None) or getattr(getattr(sub, "ExtSubTable", None),
                                                                   "ligatures", None)
            for lig in (ligatures or {}).get(letters[0], []):
                if lig.Component == letters[1:]:
                    return lig.LigGlyph
    raise KeyError(f"{name!r} is not an icon of {font['name'].getDebugName(1)}")


def _num(v: float) -> str:
    s = f"{v:.2f}".rstrip("0").rstrip(".")
    return "0" if s in ("-0", "") else s


def paths(family: str = FAMILY) -> dict[str, str]:
    """Each of ``NAMES`` in *family*, as an SVG path."""
    from fontTools.pens.basePen import BasePen
    from fontTools.pens.transformPen import TransformPen
    from fontTools.ttLib import TTFont

    class PathPen(BasePen):
        """The outline as SVG path commands. BasePen splits TrueType's quadratics with implied
        points, and contours of off-curve points only, into single segments."""

        def __init__(self, glyphs):
            super().__init__(glyphs)
            self.parts = []

        def _add(self, code, *pts):
            self.parts.append(code + " ".join(f"{_num(x)} {_num(y)}" for x, y in pts))

        def _moveTo(self, pt):  # noqa: N802 - fontTools API
            self._add("M", pt)

        def _lineTo(self, pt):  # noqa: N802
            self._add("L", pt)

        def _curveToOne(self, p1, p2, p3):  # noqa: N802
            self._add("C", p1, p2, p3)

        def _qCurveToOne(self, p1, p2):  # noqa: N802
            self._add("Q", p1, p2)

        def _closePath(self):  # noqa: N802
            self.parts.append("Z")

    font = TTFont(str(font_path(family)))
    glyphs = font.getGlyphSet()
    k = 24 / font["head"].unitsPerEm
    out = {}
    for name in NAMES:
        pen = PathPen(glyphs)
        glyphs[_ligature(font, name)].draw(TransformPen(pen, (k, 0, 0, -k, 0, 24)))
        out[name] = "".join(pen.parts)
    return out

def module_text() -> str:
    import nicegui

    lines = [
        '"""Material Icons Outlined, the drawings the desktop uses: written by',
        '``scripts/extract_material_icons.py`` from the font NiceGUI ships; do not edit by hand.',
        '',
        'Each value is the glyph\'s outline as an SVG path on Material\'s 24 x 24 grid, filled with the',
        'non-zero rule. Material Icons are Google\'s, under the Apache License, Version 2.0',
        '(https://www.apache.org/licenses/LICENSE-2.0); the outlines are unchanged.',
        '"""',
        '',
        '#: The NiceGUI release whose font these come from.',
        f'NICEGUI_VERSION = {nicegui.__version__!r}',
    ]
    lines += ['', f'#: {FAMILY}, by the website\'s name for each icon.', 'OUTLINE: dict[str, str] = {']
    for name, d in paths().items():
        lines.append(f'    {name!r}: (')
        for i in range(0, len(d), 88):
            lines.append(f'        {d[i:i + 88]!r}')
        lines.append('    ),')
    lines.append('}')
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="exit 1 if the module is out of date")
    args = ap.parse_args(argv)
    text = module_text()
    if args.check:
        same = OUT.exists() and OUT.read_text(encoding="utf-8") == text
        print("up to date" if same else f"{OUT.relative_to(ROOT)} is out of date: run this script")
        return 0 if same else 1
    OUT.write_text(text, encoding="utf-8", newline="\n")
    print(f"wrote {OUT.relative_to(ROOT)}: {len(NAMES)} icons")
    return 0


if __name__ == "__main__":
    sys.exit(main())
