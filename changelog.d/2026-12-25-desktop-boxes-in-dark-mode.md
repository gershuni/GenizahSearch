## [Unreleased] -- Desktop: check boxes and radio buttons show in dark mode, and the ticks of the Parallels Search results in both (desktop, branch `claude/friendly-panini-235d76`)

### Fixed

- **In Windows' dark mode an unticked box was close to invisible**, in every window: Fusion draws its
  edge from the window's colour, darkened (`#333333` on a `#1e1e1e` window or a `#2d2d2d` card), and
  Windows gives a check box and a radio button the darkest shade of the user's accent colour for a
  fill. A box in a list, a table, a table's header or a menu had no fill to see at all.
- The program's style is now Fusion with one thing drawn again (`desktop/box_style.py`, given to the
  application by `theme.fusion()`): in a dark window a box and a radio button have the text boxes'
  fill and a light grey edge (`theme.BOX_EDGE`, 5.4:1 on a card, 6.6:1 on the window), a dimmer
  one when disabled, the theme's green with the keyboard focus. It covers check boxes, radio buttons,
  group boxes, and the ticks of lists, trees, tables, the table header and menus. Light or dark is
  read as each box is drawn, so a change of Windows' theme while the program is open is followed.
- The shelfmark picker's own remedy for its lists (`box_palette`) is gone: the style does it.
- **In the Parallels Search results a ticked row looked like an unticked one** in light mode, and in
  dark mode a ticked box was a grey square with no tick. The ticks decide what "Search again" and the
  exports take. The results tree had boxes of its own (a style string whose tick was a wash of white);
  the string is gone and the program's style draws them, with a tick, in both themes.
- **Light mode is otherwise as it was**: every tab and Settings page of the program, drawn in Fusion
  and in this style, is the same to the pixel. Windows' high contrast keeps Fusion's boxes.

### Tests

- `tests/test_box_style_qt.py` measures the painted pixels of eight kinds of box: 3:1 or more
  unticked, the tick and the half tick against the empty box in both themes, disabled, on a card,
  light windows equal to Fusion's to the pixel, and an open window through a change of theme; and no
  widget may have an `::indicator` rule of its own. Tried: eight changes to `box_style.py`, each
  failed at least one test.
- `tests/test_parallels_search_layout_qt.py` draws a result of the real tab ticked, half ticked and
  unticked, in both themes; with the old style string it fails in both.
