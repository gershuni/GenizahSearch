"""The desktop Parallels Search tab: its former name, its run button's look, and
"Search again with the results".

Kept out of `genizah_app.py`, which only wires these in (`tests/test_size_ratchet.py`):

* `note_former_name` -- the tab was called Composition Search until it took the
  website's name; the side menu's and the tab's hover say so.
* `RUN_STYLE` -- the run button (Search) at rest, set when the tab is built and
  whenever a run ends, so it reads the same before and after a run.
* `make_search_again_link` / `update_search_again_link` -- a chunk search can be
  run again with the full text of the pages it found added to the user's text,
  to reach copies the text alone does not find
  (`GenizahGUI.run_recursive_composition`). The action is a quiet link beside
  "☆ List" under the results, where the results it works on are, shown only
  once a chunk search has results; it says whether it uses all of them or only
  the ticked ones. It used to be a second filled button beside the run button,
  under three names.
* `add_results_menu` -- right-click on the results: Open, and, with ticks, the
  same search again.

Never in letter-level mode. There the Witnesses window's "Run auto-expand now"
does this job, by rank-fused expansion (concatenating the texts starves the
letter-level engine's posting budget), and a second name for one action would
read as a second feature.
"""
from __future__ import annotations

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QMenu, QPushButton

from genizah_core import tr

RUN_STYLE = "background-color: #2980b9; color: white; font-weight: bold;"

LINK_STYLE = ("QPushButton { color: #2e86c1; text-decoration: underline; border: none;"
              " padding: 2px 6px; }"
              "QPushButton:disabled { color: #95a5a6; }")


def note_former_name(nav_button, tabs, index) -> None:
    """Add "Formerly Composition Search" under the side menu button's and the tab's hover, which
    name the section and its key."""
    formerly = tr("Formerly Composition Search")

    def under(current: str) -> str:
        return f"{current}\n{formerly}" if current else formerly

    nav_button.setToolTip(under(nav_button.toolTip()))
    tabs.setTabToolTip(index, under(tabs.tabToolTip(index)))


def search_again_tip(kind: str) -> str:
    """The link's tooltip, by what it reads now: 'full' or 'checked'."""
    return {
        'full': tr("Search again with the full text of the pages found added to "
                   "yours, to reach copies your text alone does not find. Tick "
                   "results first to use only those."),
        'checked': tr("Search again with the full text of the ticked results added to "
                      "yours."),
    }[kind]


def make_search_again_link(on_click) -> QPushButton:
    """The link, hidden until a chunk search has results (`update_search_again_link`)."""
    link = QPushButton(tr("Search again with the results"))
    link.clicked.connect(on_click)
    link.setFlat(True)
    link.setCursor(Qt.CursorShape.PointingHandCursor)
    link.setStyleSheet(LINK_STYLE)
    link.setToolTip(search_again_tip('full'))
    link.setVisible(False)
    return link


def search_again_offered(win) -> bool:
    """True when "Search again with the results" is offered: a chunk search
    that has results. Never in letter-level mode."""
    if win._comp_method() == 'passage':
        return False
    try:
        return win._has_comp_results()
    except AttributeError:      # the tab is still being built
        return False


def update_search_again_link(win) -> None:
    """Show or hide the link, and say whether it uses all the results or the
    ticked ones. Runs on every render, on every tick and on a method switch."""
    link = win.btn_comp_recursive
    offered = search_again_offered(win)
    link.setVisible(offered)
    if not offered:
        return
    if win.is_comp_running:
        link.setEnabled(False)
        return
    kind = 'checked' if win._collect_checked_comp_page_uids() else 'full'
    link.setText(tr("Search again with the ticked results") if kind == 'checked'
                 else tr("Search again with the results"))
    link.setToolTip(search_again_tip(kind))
    link.setEnabled(True)


def context_actions(win, item) -> list:
    """``(label, handler)`` pairs for a right-click on *item* in the results
    (None: the click missed every row). Open, on a result row; Search again
    with the ticked results, in a chunk search with ticks. Group captions
    carry no data and offer no Open."""
    actions = []
    data = item.data(0, Qt.ItemDataRole.UserRole) if item is not None else None
    if isinstance(data, dict) and data:
        actions.append((tr("Open"), lambda: win.on_comp_item_double_clicked(item, 0)))
    if (search_again_offered(win) and not win.is_comp_running
            and win._collect_checked_comp_page_uids()):
        actions.append((tr("Search again with the ticked results"),
                        win.run_recursive_composition))
    return actions


def show_results_menu(win, pos) -> None:
    actions = context_actions(win, win.comp_tree.itemAt(pos))
    if not actions:
        return
    menu = QMenu(win)
    for i, (label, handler) in enumerate(actions):
        if i:
            menu.addSeparator()
        menu.addAction(label).triggered.connect(lambda _c=False, h=handler: h())
    menu.exec(win.comp_tree.viewport().mapToGlobal(pos))


def add_results_menu(win) -> None:
    """Give the results tree its right-click menu (`show_results_menu`)."""
    win.comp_tree.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
    win.comp_tree.customContextMenuRequested.connect(lambda pos: show_results_menu(win, pos))
