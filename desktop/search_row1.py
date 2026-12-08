"""The Search tab's first row in PGP Tags mode.

PGP Tags searches by its tag list, so row 1's text controls hide and the mode list stays: it is
the way back to a text search. (The whole row used to hide, the list with it, and PGP Tags could
not be left.) The list sits in the row inside its "?" box (`desktop/option_help.py::wrap`), so the
widget kept is the one that is the list or holds it, and the "?" stays beside it. Leaving shows
again exactly what was hidden: the rest keep the visibility their own rules gave them (the refine
badge, the sources list).
"""

from __future__ import annotations


def show_for_tags(row, mode_list, tags: bool, hidden: list | None) -> list | None:
    """Hide (`tags`) or restore row 1's widgets other than the mode list's own.

    `hidden` is what the previous call returned; the result is what to pass next time.
    """
    if tags:
        if hidden:
            return hidden                                # already hidden: keep what to show again
        hidden = []
        for i in range(row.count()):
            widget = row.itemAt(i).widget()
            if widget is None or widget is mode_list or widget.isAncestorOf(mode_list):
                continue
            if not widget.isHidden():
                widget.setVisible(False)
                hidden.append(widget)
        return hidden
    if hidden:
        for widget in hidden:
            widget.setVisible(True)
        return []
    return hidden
