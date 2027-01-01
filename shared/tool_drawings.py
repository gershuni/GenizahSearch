"""The site's drawings of its own tools, which both apps draw.

The website gives them to Quasar's icon component (``web/tool_icons.py::tool_icon``); the desktop
paints them on its buttons and in its side menu (``desktop/widgets/icons.py``), beside Material's
outlined icons (``shared/material_icons.py``). One file, so the two apps cannot drift apart.

Drawing rules, kept by every drawing here:
- a 24 x 24 grid, the live area inside 2..22, as Material's icons;
- a line is 2 wide with round ends and joins, the weight of Material's outlined icons, which the
  side menu's other rows use (``o_`` names) so the two sit together;
- a filled shape is a solid of the same colour; both are drawn in the colour of the text around
  the icon, so it follows the theme as a glyph of the font does;
- text lines are flush right and ragged left, as Hebrew is written.
"""
from __future__ import annotations

# Material calls the die "casino". Use it for Random Fragment in both apps.
RANDOM_FRAGMENT_ICON = 'casino'

#: The width of a drawing's lines, on its 24 x 24 grid.
LINE_WIDTH = 2

# name -> the paths, each (d, filled). The name is the tool's, not the Material icon it replaces.
DRAWINGS: dict[str, tuple[tuple[str, bool], ...]] = {
    # Text Search: the lens, two lines of words under it.
    'search': (
        ('M3 10.5a7.5 7.5 0 1 0 15 0a7.5 7.5 0 1 0 -15 0z', False),
        ('M16 16l5 5', False),
        ('M7 8h7M10 13h4', False),
    ),
    # Catalogue Search: a drawer of a card catalogue, a card standing in it with its line.
    'catalogue': (
        ('M6 11V5a1 1 0 0 1 1-1h10a1 1 0 0 1 1 1v6', False),
        ('M11 7.5h4', False),
        ('M3 11h18v8a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1z', False),
        ('M10 15.5h4', False),
    ),
    # Browse by Shelfmark: two volumes on the shelf, their classmark labels, and one leaning.
    'shelf': (
        ('M3 20h18', False),
        ('M4 20V4h5v16', False),
        ('M9 4h4v16', False),
        ('M4 15h9', False),
        ('M15 20l2.5-13 3.4.7L18.4 20', False),
    ),
    # Parallels Search: one page in two columns, line answering line.
    'parallels': (
        ('M4 4h16a1 1 0 0 1 1 1v14a1 1 0 0 1 -1 1h-16a1 1 0 0 1 -1 -1v-14a1 1 0 0 1 1 -1z', False),
        ('M12 4v16', False),
        ('M6.5 10h2M7.5 14h1', False),
        ('M15.5 10h2M16.5 14h1', False),
    ),
    # Browse by Identification: the title tag a fragment is given.
    'identification': (
        ('M4 6h12l5 6-5 6H4a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1z', False),
        ('M14.25 12a1.25 1.25 0 1 0 2.5 0a1.25 1.25 0 1 0 -2.5 0z', True),
        ('M7 10h4M9 14h2', False),
    ),
    # Joins Lab: two pieces of one leaf, the tear between them.
    'joins': (
        ('M4 4h6L8 9l3 5-2 6H4a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1z', False),
        ('M20 4h-5l-2 5 3 5-2 6h6a1 1 0 0 0 1-1V5a1 1 0 0 0-1-1z', False),
    ),
    # Computed Identifications: the same tag, with a spark: given by the machine.
    'computed': (
        ('M4 11h9.5l5 5-5 5H4a1 1 0 0 1-1-1v-8a1 1 0 0 1 1-1z', False),
        ('M12.25 16a1.25 1.25 0 1 0 2.5 0a1.25 1.25 0 1 0 -2.5 0z', True),
        ('M7 16h2.5', False),
        ('M17.5 2l1.35 3.15 3.15 1.35 -3.15 1.35 -1.35 3.15 -1.35 -3.15 -3.15 -1.35 3.15 -1.35z', True),
    ),
    # The Genizah Atlas: three leaves and the ties between them.
    'atlas': (
        ('M4 3h3a1 1 0 0 1 1 1v4a1 1 0 0 1 -1 1h-3a1 1 0 0 1 -1 -1v-4a1 1 0 0 1 1 -1z', False),
        ('M17 5h3a1 1 0 0 1 1 1v4a1 1 0 0 1 -1 1h-3a1 1 0 0 1 -1 -1v-4a1 1 0 0 1 1 -1z', False),
        ('M9 15h3a1 1 0 0 1 1 1v4a1 1 0 0 1 -1 1h-3a1 1 0 0 1 -1 -1v-4a1 1 0 0 1 1 -1z', False),
        ('M8 6l8 2M6 9l3 6M17 11l-4 5', False),
    ),
    # Fragment Puzzle: a piece of the puzzle.
    'puzzle': (
        ('M4 7h4a2.5 2.5 0 1 1 4 0h4a1 1 0 0 1 1 1v4a2.5 2.5 0 1 1 0 4v4a1 1 0 0 1-1 1h-4'
         'a2.5 2.5 0 1 0-4 0H4a1 1 0 0 1-1-1V8a1 1 0 0 1 1-1z', False),
    ),
    # Community: one voice, its lines.
    'community': (
        ('M4 4h16a1 1 0 0 1 1 1v10a1 1 0 0 1-1 1h-3v4l-5-4H4a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1z', False),
        ('M9 8h8M12 12h5', False),
    ),
    # My Lists: a list, a star in its last line.
    'lists': (
        ('M3 4h18M3 10h18M16 16h5', False),
        ('M7.5 12.5L8.73 15.8L12.26 15.95L9.5 18.15L10.44 21.55L7.5 19.6L4.56 21.55L5.5 18.15'
         'L2.74 15.95L6.27 15.8z', True),
    ),
    # The home page's More tools card (not a tool): three squares and a fourth to come.
    'more': (
        ('M4 4h6v6H4z', False),
        ('M14 4h6v6h-6z', False),
        ('M4 14h6v6H4z', False),
        ('M17 14v6M14 17h6', False),
    ),
    # AI tools: a sparkle, the sign the assistants themselves use, and a small one solid.
    'ai': (
        ('M10 4c.7 4.6 2.2 6.3 6.5 7-4.3.7-5.8 2.4-6.5 7-.7-4.6-2.2-6.3-6.5-7 4.3-.7 5.8-2.4 6.5-7z', False),
        ('M18.5 2.5l1 2.5 2.5 1-2.5 1-1 2.5-1-2.5-2.5-1 2.5-1z', True),
    ),
}
