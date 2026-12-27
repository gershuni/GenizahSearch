# -*- coding: utf-8 -*-
"""Browse by Identification: what is done with a manuscript of the list, and with the ones ticked.

``ChosenBar`` is over the list, there while something is ticked, and while nothing is, for the manuscript
the user came to, by a press or the arrows: it says which that is, and does with it what it does with one
ticked. The list is scrolled as it comes and goes, so what was pressed stays under the pointer. The page
where to begin has one too, for what was ticked before. How many are ticked is a button (``Selected``): it opens the ones ticked
under the list each was ticked in, by their titles, to be unticked there one by one, a list at a time or all together
(``Ticked``). In the Manuscript Viewer, which has no such bar, what is done with them is there too.

What is done (``actions``) takes every manuscript ticked, from any page, in the order ticked: opened
together in the Reading Desk, gone through in the Manuscript Viewer, to one of the user's lists, to the
Puzzle, or as an Excel file (``desktop/catalog_excel.py``). One alone is opened, in Browse or in the
viewer. They stay ticked until they are cleared. What cannot take as many as are ticked is off, and its
tooltip says how many it takes; what a desk's pages leave out, the status bar says.

``menu_of`` is the menu of one manuscript, a press of the right button on it: all that is done with
it, by name.

The functions take the ``ManuscriptList`` (``desktop/catalog_list.py``).
"""
from __future__ import annotations

import html

from PyQt6.QtCore import QPoint, Qt, QUrl
from PyQt6.QtGui import QDesktopServices
from PyQt6.QtWidgets import (
    QFileDialog, QFrame, QHeaderView, QLabel, QMenu, QMessageBox, QPushButton, QTreeWidget, QTreeWidgetItem, QVBoxLayout,
)

from desktop.browse_bars import Group, Panel, _copy, flat, line
from desktop.catalog_excel import of_text, suggested_name
from desktop.catalog_list import BUTTONS, Titled, bold, count_tip, what_it_is
from desktop.search_results_line import tell
from desktop.widgets import ElidingButton
from desktop.widgets import shelfmark_tree_picker as shelf
from desktop.widgets.icons import icon, set_icon
from genizah_core import tr
from shared.fragment_details import ktiv_url
from shared.shelfmark_tree_limits import PUZZLE_AT_ONCE, READING_DESK_MAX_ITEMS, SelectionLimit, refusal_message
from shared.web_links import web_browse_url

#: The room of the ones ticked, opened from their number: its width, and the height their tree does not pass.
TICKED_WIDTH, TICKED_HEIGHT = 520, 360
#: As many as this are shown at once; of more, a list's are shown when it is opened.
SHOWN_AT_ONCE = 200


# -- the ones ticked, and what is done with them ------------------------------------------------

def actions(listed, picked) -> list:
    """What is done with the manuscripts *picked* (a ``Chosen``): ``(name, its words, its icon, the act, why
    it cannot)`` each. The act takes the button it is asked from."""
    n, rows, excel = len(picked), list(picked.rows.values()), listed.excel

    def room(most=0, words=tr("Up to {n} shelfmarks here")):
        return tr("No items selected") if not n else words.format(n=f"{most:,}", chosen=f"{n:,}") if n > most > 0 else ""

    def through(_from):
        if picked is listed.chosen:
            go_through(listed)
        else:
            open_page(listed, rows[0]["sys_id"])   # the current one: on through its list
    opened = ([("desk", tr("Browse"), "auto_stories", lambda _from: browse(listed, rows[0]), ""),
               ("view", tr("View result"), "visibility", through, "")] if n == 1 else
              [("desk", tr("Open in the Reading Desk"), "library_books", lambda _from: together(listed),
                room(READING_DESK_MAX_ITEMS)),
               ("view", tr("Go through them"), "visibility", through, room())])
    return [*opened,
            ("list", tr("Add to List"), "star_border", lambda asked: to_list(listed, rows, asked),
             room(listed.main.LIST_SHELF_MAX)),
            ("puzzle", tr("Puzzle"), "tool:puzzle", lambda _from: to_puzzle(listed, rows),
             room(PUZZLE_AT_ONCE, tr("Up to {n} shelfmarks can go to the Puzzle at once. {chosen} are selected."))),
            ("excel", tr("Excel"), "download", lambda asked: to_excel(listed, picked, asked), room()) if excel.at is None else
            ("excel", f"{tr('Cancel')} ({excel.at}%)", "close", lambda _from: excel.stop(), "")]


class Acts:
    """A button for each of ``actions``, which follow what *picked* gives. *asked*: where the act is asked
    from, where that is not its button; *then* is told the act's name before it."""

    def __init__(self, listed, picked, asked=None, then=lambda _name: None):
        self._now = lambda: actions(listed, picked())
        self._asked, self._then = asked, then
        self.buttons = {}
        for name, words, drawing, _act, _why in self._now():
            button = self.buttons[name] = flat(QPushButton(words), drawing)
            button.clicked.connect(lambda _checked=False, one=name: self._do(one))

    def say(self) -> None:
        for name, words, drawing, _act, why in self._now():
            button = self.buttons[name]
            if button.text() != words:
                button.setText(words)
                set_icon(button, drawing)
            button.setEnabled(not why)
            button.setToolTip(why)

    def _do(self, name: str) -> None:
        act = next((act for one, _words, _drawing, act, why in self._now() if one == name and not why), None)
        if act is not None:
            self._then(name)
            act(self._asked or self.buttons[name])


class ChosenBar(Panel):
    """How many are ticked, or which manuscript is the current one, and what is done with them."""

    def __init__(self, listed):
        self._listed, self._acts = listed, Acts(listed, listed.at_hand)
        self.count, self.name = Selected(listed), QLabel()
        self.name.setFont(bold(self.name.font()))
        self.name.setTextFormat(Qt.TextFormat.PlainText)
        clear = flat(QPushButton(tr("Clear the selection")), "close")
        clear.clicked.connect(lambda _checked=False: listed.clear())
        super().__init__(line(self.name, self.count, Group(*self._acts.buttons.values(), gap=6), after=(clear,)), card=True)
        self.buttons = {**self._acts.buttons, "clear": clear}
        listed.chosen.changed.connect(self.say)
        listed.moved.connect(self.say)
        listed.excel.moved.connect(self._acts.say)
        self.setVisible(False)
        self.say()

    def say(self) -> None:
        """What is at hand, and what can be done with it. Its words can take the bar to another line, or
        back to one: the list is held still over all of it, not only over the bar's coming and going."""
        self._listed.hold_still(self._say)

    def _say(self) -> None:
        ticked, picked = len(self._listed.chosen) > 0, self._listed.at_hand()
        self.count.say()
        self.count.setVisible(ticked)
        self.name.setVisible(not ticked)
        if not ticked and len(picked):
            row = next(iter(picked.rows.values()))
            self.name.setText(row["shelfmark"])
            self.name.setToolTip(f"<div>{html.escape(what_it_is(row))}</div>")     # the tag: else Qt shows the escapes
        self._acts.say()
        if bool(len(picked)) == self.isHidden():
            self.setVisible(len(picked) > 0)


class Selected(ElidingButton):
    """How many are ticked; a press opens them (``Ticked``). *acts*: with what is done with them."""

    SUFFIX = "  \u25be"

    def __init__(self, listed, acts=False):
        super().__init__("")
        self._listed, self._with_acts, self.panel = listed, acts, None
        flat(self, tip=tr("The shelfmarks you selected"))
        self.setFont(bold(self.font()))
        self.clicked.connect(lambda _checked=False: self.open())
        self.say()

    def say(self) -> None:
        self.setText(tr("{n} selected").format(n=f"{len(self._listed.chosen):,}"))
        self.setAccessibleName(tr("{n} selected").format(n=f"{len(self._listed.chosen):,}"))

    def open(self) -> None:
        self.panel = Ticked(self._listed, self, self._with_acts)
        self.panel.open_under(self)


class Ticked(QFrame):
    """The ones ticked, under the list each was ticked in. A box unticked here stays in its place while
    this is open, to be ticked again; a double click opens the manuscript."""

    def __init__(self, listed, button, acts: bool):
        super().__init__(button, Qt.WindowType.Popup)
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self.setAttribute(Qt.WidgetAttribute.WA_NoMouseReplay)       # a press on the button only closes it
        self.setFrameShape(QFrame.Shape.StyledPanel)
        self._listed, self._lists, self._writing = listed, list(listed.chosen.lists().items()), False
        column, self.acts = QVBoxLayout(self), None
        column.setContentsMargins(8, 8, 8, 8)
        column.setSpacing(6)
        if acts:
            self.acts = Acts(listed, lambda: listed.chosen, asked=button, then=self._leave)
            self._say_acts()
            listed.excel.moved.connect(self._say_acts)
            column.addWidget(Group(*self.acts.buttons.values(), gap=6))
        self.tree = tree = QTreeWidget()
        tree.setColumnCount(2)
        tree.setHeaderHidden(True)
        tree.setUniformRowHeights(True)
        tree.setIndentation(16)
        tree.setSelectionMode(QTreeWidget.SelectionMode.NoSelection)
        tree.setExpandsOnDoubleClick(False)
        tree.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        tree.setAccessibleName(tr("The shelfmarks you selected"))
        tree.setItemDelegate(Titled(tree))
        header = tree.header()
        header.setStretchLastSection(False)
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.ResizeToContents)
        for of, rows in self._lists:
            item = QTreeWidgetItem([of_text(of), f"{len(rows):,}"])
            item.setToolTip(0, of_text(of))
            item.setTextAlignment(1, Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)      # the far end
            item.setChildIndicatorPolicy(QTreeWidgetItem.ChildIndicatorPolicy.ShowIndicator)
            tree.addTopLevelItem(item)
            item.setFont(0, bold(tree.font()))
            item.setCheckState(0, Qt.CheckState.Checked)
        if len(listed.chosen) <= SHOWN_AT_ONCE:
            for item in map(tree.topLevelItem, range(len(self._lists))):
                self._fill(item)                   # before it is opened: filled from the signal of
                item.setExpanded(True)             # expandAll, the tree went round without end
        tree.itemExpanded.connect(self._opened)
        tree.itemCollapsed.connect(self._fit)
        tree.itemChanged.connect(self._pressed)
        tree.itemActivated.connect(self._open)     # a double click, but not on the box; and Enter
        column.addWidget(tree, 1)
        self.clear = flat(QPushButton(tr("Clear the selection")), "close")
        self.clear.clicked.connect(lambda _checked=False: (self.close(), listed.clear()))
        column.addWidget(line(self.clear))

    def _fit(self, _item=None) -> None:
        """As tall as what is open in it, to a limit."""
        rows = sum(1 + (item.childCount() if item.isExpanded() else 0)
                   for item in map(self.tree.topLevelItem, range(len(self._lists))))
        self.tree.setFixedHeight(min(TICKED_HEIGHT, max(1, self.tree.sizeHintForRow(0)) * rows + 6))
        self.setFixedSize(TICKED_WIDTH, self.layout().totalHeightForWidth(TICKED_WIDTH))

    def _opened(self, item) -> None:
        self._fill(item)
        self._fit()

    def open_under(self, button) -> None:
        """Under *button*, from its near side, on its screen."""
        self._fit()
        at = button.mapToGlobal(QPoint(button.width() - self.width() if button.isRightToLeft() else 0, button.height() + 2))
        screen = button.screen().availableGeometry()
        self.move(max(screen.left(), min(at.x(), screen.right() - self.width())),
                  max(screen.top(), min(at.y(), screen.bottom() - self.height())))
        self.show()
        self.tree.setFocus()

    def _rows(self, item) -> tuple:
        """The list *item* stands for, or is of, and its manuscripts, or the one *item* is."""
        above = item.parent()
        of, rows = self._lists[self.tree.indexOfTopLevelItem(above or item)]
        return of, rows if above is None else [rows[above.indexOfChild(item)]]

    def _fill(self, item) -> None:
        """A list's manuscripts, when it is first opened."""
        if item.childCount():
            return
        made = []
        for row in self._rows(item)[1]:
            one = QTreeWidgetItem([row["shelfmark"], ""])
            one.setData(0, Titled.TITLE, row["identification"] or row["title"])
            one.setToolTip(0, "\n".join(filter(None, (what_it_is(row), tr("Double-click to open")))))
            one.setCheckState(0, self._state([row]))
            made.append(one)
        self._write(lambda: item.addChildren(made))

    def _state(self, rows: list):
        on = sum(row["sys_id"] in self._listed.chosen for row in rows)
        return (Qt.CheckState.Unchecked if not on else Qt.CheckState.Checked if on == len(rows)
                else Qt.CheckState.PartiallyChecked)

    def _write(self, what) -> None:
        self._writing = True
        try:
            what()
        finally:
            self._writing = False

    def _pressed(self, item, column: int) -> None:
        if self._writing or column:
            return
        of, rows = self._rows(item)
        self._listed.chosen.tick(rows, item.checkState(0) == Qt.CheckState.Checked, of)

        def say():
            above = item.parent() or item
            every = self._rows(above)[1]
            for i in range(above.childCount()):
                above.child(i).setCheckState(0, self._state([every[i]]))
            above.setCheckState(0, self._state(every))
            above.setText(1, f"{sum(row['sys_id'] in self._listed.chosen for row in every):,}")
        self._write(say)
        self._say_acts()

    def _say_acts(self) -> None:
        if self.acts is not None:
            self.acts.say()

    def _open(self, item, _column: int) -> None:
        if item.parent() is not None:
            of, (row,) = self._rows(item)
            self.close()
            if row["sys_id"] in self._listed.chosen:
                go_through(self._listed, row["sys_id"])
            else:                                  # unticked here: by itself, and it stays unticked
                from desktop.catalog_window import Through
                Through.of_one(self._listed, row, of).open(row["sys_id"])

    def _leave(self, name: str) -> None:
        """Before an act asked from the viewer: what opens in the main window needs it in front."""
        self.close()
        main = self._listed.main
        if name == "desk":
            if main.isMinimized():
                main.showNormal()
            main.raise_()
            main.activateWindow()


# -- one manuscript -----------------------------------------------------------------------------

def open_page(listed, sys_id: str) -> None:
    """The Manuscript Viewer at *sys_id*, to go on from there through the whole list."""
    from desktop.catalog_window import Through
    Through.of_list(listed).open(sys_id)


def browse(listed, row: dict) -> None:
    """Browse by Shelfmark at the manuscript."""
    listed.main._browse_open_field("sys_id", row["sys_id"])


def to_list(listed, rows: list, anchor=None) -> None:
    """The menu of the user's lists, for these manuscripts."""
    main = listed.main
    fits = _that_fit(main, SelectionLimit(max_items=main.LIST_SHELF_MAX), rows)
    main.show_add_to_list_menu([{"sys_id": row["sys_id"]} for row in fits], source="catalog", anchor_widget=anchor)
    listed.shown().update()
    listed.rows.changed()                          # the stars


def show_catalog(listed, row: dict) -> None:
    """The catalogue records of the manuscript, in the window Browse and the viewer show them in."""
    from desktop.dialogs_scholarly import FjmsCatalogDialog
    from shared.fjms_service import get_fjms_service
    main = listed.main
    detail = get_fjms_service().get_catalog_detail(row["sys_id"])
    main._emit_feature_opened(dialog_name="fjms_catalog")
    FjmsCatalogDialog(detail, sys_id=row["sys_id"], shelfmark=row["shelfmark"], parent=main).exec()


def show_bibliography(listed, row: dict) -> None:
    """The publications that discuss the manuscript, in the window Browse and the viewer show them in."""
    from desktop.dialogs_scholarly import FjmsBibliographyDialog
    from shared.fjms_service import get_fjms_service
    entries = get_fjms_service().get_bibliography(row["sys_id"])
    FjmsBibliographyDialog(entries, sys_id=row["sys_id"], shelfmark=row["shelfmark"], parent=listed.main).exec()


def find_joins(listed, row: dict) -> None:
    """The Joins Lab, on the manuscript."""
    listed.main.open_joins_workbench({"display": {"id": row["sys_id"], "shelfmark": row["shelfmark"], "img": 1,
                                                  "library_code": "", "title": ""}, "full_text": "", "uid": ""})


def menu_of(listed, row: dict) -> QMenu:
    """See the module docstring."""
    main, sid, shelfmark = listed.main, row["sys_id"], row["shelfmark"]
    menu = QMenu(listed)

    def add(to, words, do, drawing=None):
        action = to.addAction(words)
        if drawing:
            action.setIcon(icon(drawing, menu))
        action.triggered.connect(lambda _checked=False: do())
        return action

    def named(name, words=None):
        return add(menu, words or tr(BUTTONS[name][1]), lambda: listed.act(name, row), BUTTONS[name][0])
    menu.setDefaultAction(named("view"))
    named("browse")
    for name in ("catalog", "bib"):
        if row[name]:
            named(name, count_tip(name, row))
    menu.addSeparator()
    tick = add(menu, tr("Select this one"), lambda: listed.act("tick", row))
    tick.setCheckable(True)
    tick.setChecked(sid in listed.chosen)
    add(menu, tr("Select all on this page"), listed.tick_page)
    named("star")
    if main.browse_reading_desk_active:
        add(menu, tr("Add to Reading Desk"), lambda: to_the_desk(listed, [row]), "library_books")
    add(menu, tr("Add to Puzzle"), lambda: to_puzzle(listed, [row]), "tool:puzzle")
    add(menu, tr("Find joins"), lambda: find_joins(listed, row), "tool:joins")
    menu.addSeparator()
    community = menu.addMenu(icon("tool:community", menu), tr("Community"))
    # The words of the search results' menu (_show_results_context_menu)
    for words, do in ((tr("Submit Correction..."), main._context_submit_correction),
                      (tr("Comment or ask") + "...", main._context_add_comment), ("", None),
                      (tr("View Corrections..."), main._context_view_corrections),
                      (tr("View Comments..."), main._context_view_comments)):
        if do is None:
            community.addSeparator()
        else:
            add(community, words, lambda act=do: act(sid, shelfmark))
    menu.addSeparator()
    for words, url in (("Go to Ktiv", ktiv_url(sid)), ("Open on the website", web_browse_url(sid))):
        if url:
            add(menu, tr(words), lambda address=url: QDesktopServices.openUrl(QUrl(address)), "open_in_new")
    if web_browse_url(sid):
        add(menu, tr("Copy link"), lambda: _copy(main, web_browse_url(sid)), "link")
    add(menu, tr("Copy Shelfmark"), lambda: _copy(main, shelfmark), "content_copy")
    return menu


# -- the ones ticked ----------------------------------------------------------------------------

def _that_fit(main, limit: SelectionLimit, rows: list) -> list:
    """The first of *rows* that *limit* lets in; the status bar says what kept the others out."""
    ids = [row["sys_id"] for row in rows]
    fits = limit.take(ids)
    if len(fits) < len(ids):
        refusal = limit.refusal(fits, [*fits, next(sid for sid in ids if sid not in fits)])
        if refusal is not None:
            tell(main, refusal_message(refusal, tr))
    return [row for row in rows if row["sys_id"] in fits]


def go_through(listed, sys_id: str = "") -> None:
    """The Manuscript Viewer, to go through the ones ticked from the first, or from *sys_id*."""
    from desktop.catalog_window import Through
    Through.of_ticked(listed).open(sys_id or next(iter(listed.chosen.rows)))


def to_the_desk(listed, rows: list) -> None:
    """*rows* join the Reading Desk that is open."""
    main = listed.main
    main._browse_rd_take_from_shelf(rows, "")
    main._set_active_tab(main.browse_tab)


def together(listed) -> None:
    """A Reading Desk of the ones ticked. One already open is asked about: these may join it, or take
    its place."""
    main = listed.main
    rows = _that_fit(main, main._shelf_choice_limit(), list(listed.chosen.rows.values()))
    if not rows:
        return
    if main.browse_reading_desk_active:
        joins = _join_the_desk(main, len(main.browse_reading_desk_state.entries))
        if joins is None:
            return
        if joins:
            to_the_desk(listed, rows)
            return
    main._browse_rd_preloaded = main._browse_rd_preload([row["sys_id"] for row in rows])
    try:
        rows = _that_fit(main, main._shelf_choice_limit(), rows)       # with the images it has now read of
        if not rows:
            return
        main._browse_enter_reading_desk([{"sys_id": row["sys_id"], "shelfmark": row["shelfmark"], "sequence_order": i}
                                         for i, row in enumerate(rows)])
    finally:
        main._browse_rd_preloaded = None
    main._set_active_tab(main.browse_tab)


def _join_the_desk(main, held: int):
    """True: add them to the open desk; False: a new desk in its place; None: neither."""
    box = QMessageBox(main)
    box.setIcon(QMessageBox.Icon.Question)
    box.setWindowTitle(tr("Reading Desk"))
    box.setText(tr("A Reading Desk is already open, with {n} manuscripts.").format(n=held))
    add = box.addButton(tr("Add to it"), QMessageBox.ButtonRole.AcceptRole)
    replace = box.addButton(tr("Open a new one instead"), QMessageBox.ButtonRole.DestructiveRole)
    box.addButton(tr("Cancel"), QMessageBox.ButtonRole.RejectRole)
    box.setDefaultButton(add)
    box.exec()
    return {add: True, replace: False}.get(box.clickedButton())


def to_puzzle(listed, rows: list) -> None:
    """The Puzzle takes *rows*: what its canvas has room for, and it says when it has not enough."""
    main = listed.main
    main._open_puzzle_window()
    window = main._puzzle_window
    if window is not None and not window.take_entries_from_shelf(rows, shelf.shelf_tree_service()):
        tell(main, tr("Resolving images..."))      # behind a batch still loading: taken when it has landed


def to_excel(listed, picked, asked) -> None:
    """Ask where the file of the manuscripts *picked* goes, with a name that says what is in it, and build
    it there."""
    main = listed.main
    start = main._default_report_path(suggested_name(picked), "genizah_shelfmarks").removesuffix(".txt") + ".xlsx"
    path, _kind = QFileDialog.getSaveFileName(asked.window(), tr("Excel"), start, "Excel (*.xlsx)")
    if path:
        listed.excel.save(path, picked)
