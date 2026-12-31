# -*- coding: utf-8 -*-
"""The Reading Desk's bar, which takes the place of the manuscript's card and the page bar in Browse
while the desk is open (``desktop/browse_bars.py``), as the website's does.

The desk had a green strip over the text, its box filled with the last shelfmark, while the card and
the page bar over it stayed as they were for one manuscript: nothing said which box added to the desk.
Now one bar says what is open ("Reading Desk, 3 manuscripts"), and has the four ways to add a
manuscript beside each other -- the box, what was viewed lately, the shelf, a list -- and at its far
end the way to the Puzzle and back to the page.

``DeskButton`` is the way in: the third choice beside "Page" and "All pages".

The functions take the main window, whose desk methods (``_browse_rd_*``) they call.
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QObject, Qt
from PyQt6.QtWidgets import QHBoxLayout, QLabel, QLineEdit, QPushButton, QWidget

from desktop import browse_bars, theme
from desktop.browse_bars import Group, Panel, QuietLabel, flat, line
from desktop.help_button import help_button
from desktop.widgets import grow_with_text
from desktop.widgets.flow_layout import flow_group
from desktop.widgets.icons import IconLabel, set_icon
from desktop.widgets.shelf_pick_button import ShelfPickButton
from desktop.widgets.tab_order import chain_layouts
from genizah_core import tr
from shared.local_sys_id import is_local_sys_id

#: How long the status bar says what was added, in ms.
SAID_FOR = 6000


# -- the way in ---------------------------------------------------------------------------------

def desk_button(win):
    """"Reading Desk", beside "All pages": the desk with the manuscript that is open, and with the one
    typed in the card's box when there is one."""
    button = flat(QPushButton(tr("Reading Desk")), tip=tr("Open the Reading Desk with this manuscript, and add others beside it"))
    button.setEnabled(False)
    button.clicked.connect(lambda: open_desk(win))
    win.browse_go_box.textChanged.connect(lambda _text: offer(win))
    return button


def _open_now(win):
    """The manuscript open in Browse, '' for none and for a My Library file."""
    sid = getattr(win, "current_browse_sid", None) or ""
    return "" if is_local_sys_id(sid) else sid


def offer(win):
    """The desk can be opened: a manuscript is open, or one is named in the card's box."""
    button = getattr(win, "btn_b_desk", None)
    if button is not None:
        button.setEnabled(bool(_open_now(win) or win.browse_go_box.text().strip()))


def open_desk(win):
    typed = win.browse_go_box.text().strip()
    found = resolve(win, typed) if typed else None
    if typed and found is None:
        return
    sids = [(sid, shelfmark) for sid, shelfmark in ((_open_now(win), ""), found or ("", "")) if sid]
    fragments = [{"sys_id": sid, "shelfmark": shelfmark, "sequence_order": order}
                 for order, (sid, shelfmark) in enumerate(dict(sids).items())]
    win._browse_enter_reading_desk(fragments)
    if win.browse_reading_desk_active:
        win.browse_go_box.clear()


def resolve(win, text):
    """``(sys_id, shelfmark)`` of the manuscript *text* names (a shelfmark, a system number or an FL
    number, as the card's box takes them), asking which one when it names several. None when it names
    none, which is said, and when the question was cancelled."""
    kind, value = browse_bars.go_target(text, getattr(win, "_catalogue_has_shelfmark", None)) or ("", "")
    if kind == "sys_id":
        return value, ""
    if kind == "fl":
        page = win.searcher.get_browse_page_by_fl(value, None)
        if page and page.get("sys_id"):
            return page["sys_id"], ""
        _not_found(win, text)
        return None
    return win._browse_rd_resolve_shelfmark(text)


def _not_found(win, text):
    from PyQt6.QtWidgets import QMessageBox
    QMessageBox.warning(win, tr("Not Found"), tr("Shelfmark not found: {}").format(text))


# -- the bar --------------------------------------------------------------------------------------

def count_text(state):
    """"3 manuscripts", and the PGP document the desk was opened for."""
    count = len(state.entries)
    said = tr("1 manuscript") if count == 1 else f"{count} {tr('manuscripts')}"
    return f"{said} \u00b7 \u2066PGP {state.pgpid}\u2069" if state.pgpid else said


def desk_bar(win):
    """The bar, hidden until the desk opens (``show_desk``)."""
    sign = IconLabel("auto_stories")
    name = QLabel(tr("Reading Desk"))
    font = name.font()
    font.setBold(True)
    name.setFont(font)
    for label in (sign, name):
        theme.follow_text_size(label, browse_bars.NAME_OFFSET)
    win.browse_rd_count_label = QuietLabel(whole=True)

    box = win.browse_rd_shelf_input = QLineEdit()
    box.setPlaceholderText(tr("For example T-S 12.123"))
    box.setAccessibleName(tr("Add a manuscript"))
    box.setToolTip(f"{tr('Shelfmark')}, {tr('System ID')}, {tr('FL')}")
    grow_with_text(box, browse_bars.GO_WIDTH)
    box.returnPressed.connect(win._browse_rd_add_by_shelfmark)
    add = win.btn_rd_add = QPushButton(tr("Add"))
    set_icon(add, "library_add")
    theme.set_role(add, theme.PRIMARY_ROLE)
    add.clicked.connect(win._browse_rd_add_by_shelfmark)

    recent = win.btn_rd_recent = browse_bars.menu_button(
        "history", tr("Recently Viewed"), lambda menu: fill_recent_menu(win, menu), label=True)
    win.btn_rd_shelf = flat(ShelfPickButton(win, win._browse_rd_add_from_shelf, start=win._browse_rd_shelf_start,
                                            text=tr("Pick from the shelf"), on_several=win._browse_rd_pick_several))
    lists = win.btn_rd_lists = flat(QPushButton(tr("Add from List")), "tool:lists")
    lists.setCheckable(True)
    lists.clicked.connect(lambda on: win.browse_set_lists_panel_visible(on))
    _Follow(lists, win.browse_lists_panel)

    puzzle = win.btn_rd_puzzle = flat(QPushButton(tr("Puzzle")), "tool:puzzle", tip=tr("Open in Puzzle"))
    puzzle.clicked.connect(win._browse_rd_arrange_in_puzzle)
    back = win.btn_rd_back = flat(QPushButton(tr("Back to Page View")), "description")
    back.clicked.connect(win._browse_exit_reading_desk)

    row = win.browse_rd_row = line(
        flow_group(sign, name, win.browse_rd_count_label, spacing=6),
        flow_group(QLabel(f"{tr('Add a manuscript')}:"), box, add),
        Group(recent, win.btn_rd_shelf, lists),
        after=(Group(puzzle, back),))
    corner = QWidget()
    layout = QHBoxLayout(corner)
    layout.setContentsMargins(0, 0, 0, 0)
    layout.setSpacing(browse_bars.GROUP_GAP)
    layout.addWidget(row, 1)
    layout.addWidget(help_button(win, "reading-desk"), 0, Qt.AlignmentFlag.AlignTop)
    bar = win.browse_rd_bar = Panel(corner, card=True)
    chain_layouts(bar.layout())
    bar.setVisible(False)
    return bar


class _Follow(QObject):
    """*button* is on while *panel* is in sight, however it was opened or closed."""

    def __init__(self, button, panel):
        super().__init__(button)
        self._button, self._panel = button, panel
        panel.installEventFilter(self)
        button.clicked.connect(self._sync)      # not opened after all: the lists are not available

    def _sync(self):
        self._button.setChecked(not self._panel.isHidden())

    def eventFilter(self, _panel, event):  # noqa: N802 - Qt API
        if event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            self._sync()
        return False


def show_desk(win, shown):
    """The desk's bar in the place of the card and the page bar, or they again. Over the text only
    Find, the letters' size and "#" stay: the desk's texts are each chosen in their own line."""
    start = getattr(win, "browse_empty", None)      # Browse's page for when nothing is open
    if start is not None and shown:
        start.leave()
    for part in win.browse_page_parts:
        part.setVisible(not shown)
    win.browse_info.away(win.browse_info.DESK, shown)
    win.browse_rd_bar.setVisible(shown)
    win.browse_rd_shelf_input.clear()
    if start is not None and not shown:
        start.sync()


def ask_for_one(win):
    """"Add a manuscript" under the thumbnails: the cursor in the bar's box."""
    win.browse_rd_shelf_input.setFocus(Qt.FocusReason.OtherFocusReason)
    win.browse_rd_shelf_input.selectAll()


def name_entries(win):
    """Put a shelfmark on each manuscript of the desk that has none yet, and say whether one was put: in
    the first moments after the program opens the catalogue is not read, and its number stood for it."""
    named = False
    for entry in win.browse_reading_desk_state.entries:
        if entry.shelfmark == entry.sys_id:
            shelfmark, _title = win.meta_mgr.get_meta_for_id(entry.sys_id)
            if shelfmark and shelfmark not in ("Unknown", entry.sys_id):
                entry.shelfmark, named = shelfmark, True
    return named


# -- what was viewed lately -------------------------------------------------------------------------

def fill_recent_menu(win, menu):
    """The manuscripts opened last that are not on the desk, each added to it by a press, and the way
    to all of them: the lists' panel, open at what was viewed lately."""
    on_desk = {entry.sys_id for entry in win.browse_reading_desk_state.entries}
    entries = browse_bars.recent_entries(win, lambda sid: sid in on_desk or is_local_sys_id(sid))
    browse_bars.fill_with_recent(menu, entries, lambda sid, _item: win._browse_rd_add_resolved(sid, sid),
                                 lambda: _whole_list(win))


def _whole_list(win):
    win.browse_set_lists_panel_visible(True)
    tree = win.browse_lists_tree
    for index in range(tree.topLevelItemCount()):
        item = tree.topLevelItem(index)
        if item.data(0, Qt.ItemDataRole.UserRole) == "recent":
            tree.setCurrentItem(item)
            win.browse_on_list_selected(item, 0)


# -- what was added ---------------------------------------------------------------------------------

def tell(win, text):
    win.statusBar().showMessage(text, SAID_FOR)


def show_added(win, sys_id, shelfmark, new=True):
    """Say what was added, or that it was there already, and bring its images into sight: at the end of
    a long strip of thumbnails nothing seemed to have happened."""
    if win._browse_rd_image_scroll is not None:
        win._browse_rd_image_scroll.reveal(sys_id)
    tell(win, f"\u2066{shelfmark}\u2069 {tr('added to Reading Desk')}" if new else tr("Already in Reading Desk"))


# -- the text's links ---------------------------------------------------------------------------------

#: The property of a text pane's viewport while the pointer is on something there that a press opens and that is no link.
PRESSABLE = "pressable"


class LinkPointer(QObject):
    """A hand over the text's links (a manuscript's name, its version), as over any link: the text pane
    is an editor, whose pointer over them stayed a cursor."""

    def __init__(self, text):
        super().__init__(text)
        self._text = text
        text.viewport().setMouseTracking(True)
        text.viewport().installEventFilter(self)

    def eventFilter(self, viewport, event):  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.MouseMove and not event.buttons():
            hand = viewport.property(PRESSABLE) or self._text.anchorAt(event.position().toPoint()).startswith("genizah://")
            viewport.setCursor(Qt.CursorShape.PointingHandCursor if hand else Qt.CursorShape.IBeamCursor)
        return False
