# -*- coding: utf-8 -*-
"""The desktop's per-widget style strings may become fewer, never more.

The desktop app styled each widget where it was built: 598 ``setStyleSheet(`` calls in 34 files
when ``desktop/theme.py`` was added, with 216 distinct colours among them. The main action was a
different colour in each place, and a button with a literal background did not look disabled.

``desktop/theme.py`` is where a look is decided once: one stylesheet built from named colours
and sizes, and the button roles. A new button takes a role (``theme.set_role``); a new colour or
size gets a name there.

So the number of ``setStyleSheet`` calls under ``genizah_app.py`` and ``desktop/`` is pinned:

- A call added: the test fails. Use a role, or add what is missing to ``desktop/theme.py``.
- A call removed: the test fails until ``PINNED`` is lowered to the new number in the same
  change, so the room cannot fill again.

A call is counted in the syntax tree, whatever it is called on, so a comment or a docstring that
mentions the method does not count.
"""
from __future__ import annotations

import ast
import os

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

#: 598 before desktop/theme.py; 19 calls moved to roles and the module itself makes one. 494 ->
#: 475: the five notification bars' 19 style strings became one InfoBar (desktop/widgets/info_bar.py).
#: 474: the version in the main window's corner went, and its style with it.
#: 471: the Viewer's Edit is Exit Edit in the danger role (desktop/result_dialog.py, two), and Visual
#: Similarity the toggle role (the Joins Lab, desktop/join_workbench.py then).
#: 460 with the text size's eleven fewer: styles that held only a font size went (theme.follow_text_size).
#: 457: three more that held only a font size, in the Search and Browse toolbars.
#: 456: Browse's two ways out of edit mode are one.
#: 454: Browse's folio label and its filter button, in the bars of desktop/browse_bars.py.
#: 430: the Reading Desk is drawn in the window's own theme (desktop/reading_desk_{bar,images,puzzles}.py).
#: 391: the Search tab's chips, badges, results line and empty page take the theme's roles
#: (desktop/search_{bars,chips,idle,results_line}.py).
#: 314: the Community tab is drawn in the window's own theme (desktop/community_*.py), and its eleven
#: dialogs with their styles are gone.
#: 279: the Joins Lab is rebuilt from the theme's roles and named colours (desktop/joins_*.py).
#: 272: What's New, the version history and the ring are the theme's (desktop/whats_new_*.py, show_me.py).
#: 271: the Parallels Search results had boxes of their own, on which a tick could not be seen.
#: 268: the icons beside the tabs have one look, from one place (desktop/top_go_to.py::as_row_icon).
PINNED = 256


def _files():
    yield os.path.join(REPO, "genizah_app.py")
    for folder, dirs, names in os.walk(os.path.join(REPO, "desktop")):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for name in sorted(names):
            if name.endswith(".py"):
                yield os.path.join(folder, name)


def count_calls(source: str) -> int:
    return sum(1 for node in ast.walk(ast.parse(source))
               if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
               and node.func.attr == "setStyleSheet")


def _counts() -> dict:
    counts = {}
    for path in _files():
        with open(path, encoding="utf-8-sig") as fh:
            n = count_calls(fh.read())
        if n:
            counts[os.path.relpath(path, REPO).replace(os.sep, "/")] = n
    return counts


def test_the_count_reads_calls_and_nothing_else():
    assert count_calls("w.setStyleSheet('a')\napp.setStyleSheet(sheet)\n") == 2
    assert count_calls("# w.setStyleSheet('a')\nx = 'setStyleSheet('\n'''setStyleSheet()'''\n") == 0


def test_style_strings_do_not_grow_and_the_pin_follows_them_down():
    counts = _counts()
    total = sum(counts.values())
    most = ", ".join(f"{name} {n}" for name, n in sorted(counts.items(), key=lambda kv: -kv[1])[:5])
    assert total <= PINNED, (
        f"{total} setStyleSheet calls under genizah_app.py and desktop/, {total - PINNED} more than "
        f"the {PINNED} pinned. Give the widget a role (desktop/theme.py::set_role) or name the look "
        f"in desktop/theme.py; do not add a style string. Most calls: {most}."
    )
    assert total == PINNED, (
        f"{total} setStyleSheet calls, {PINNED - total} fewer than the {PINNED} pinned. Lower PINNED "
        f"in {os.path.basename(__file__)} to {total}, so the room cannot fill again."
    )


def test_the_theme_module_sets_its_one_sheet_in_one_place():
    """The module that names the look makes one call: the roles' sheet on a role button, and
    the on look on a button ``set_marked`` draws, both go through it."""
    assert _counts().get("desktop/theme.py") == 1
