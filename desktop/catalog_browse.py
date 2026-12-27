# -*- coding: utf-8 -*-
"""Browse by Identification: what narrows the list, what a manuscript is, and the list.

* **The card** on top (``_card``) narrows any list: the words of the catalogue's description and
  whether all, any or none of them are there; the library, PGP, the scholarly transcription, each a
  button that says its state and opens its choices; the manuscript features. Under them, only while
  something is on, a chip for each thing that is, and the way to clear them all (``show_filters``).
* **The column** (``_column``) is what a manuscript is: its domain, author and work, all three in
  sight, the borders between them the user's to move. A list has the names at one side and how many
  manuscripts each has at the other (``Counted``). The authors and works are those the other filters
  leave, each with the number of manuscripts it lists; a domain's number is the whole catalogue's.
* **The results** (``_results``): one line that says how many shelfmarks there are, which of them the
  page shows with the arrows to the pages beside it, how they are shown, and what is done with all of
  them, the box that ticks them all, on every page, among it; under it, only while some are ticked, what
  is done with those (``desktop/catalog_chosen.py``); then the manuscripts in one of three views (``desktop/catalog_list.py``). While nothing is chosen,
  the page where to begin is in their place (``desktop/catalog_start.py``).

Loading, an empty list and a catalogue that could not be read are said on that line
(``say_loading``, ``say_turning``, ``say_found``, ``say_failed``).

The functions take the main window, which keeps the filters (``_catalog_current_domain``,
``_catalog_text_all`` ...) and lists the manuscripts (``GenizahGUI._catalog_start_async_refresh``).
"""
from __future__ import annotations

import copy

from PyQt6.QtCore import QEvent, QObject, QSize, Qt, QTimer
from PyQt6.QtGui import QActionGroup, QPalette
from PyQt6.QtWidgets import (
    QButtonGroup, QCheckBox, QComboBox, QHBoxLayout, QHeaderView, QLabel, QLineEdit, QListWidget, QListWidgetItem, QMenu,
    QPushButton, QSplitter, QStackedWidget, QStyle, QStyledItemDelegate, QStyleOptionViewItem, QTableWidget,
    QTableWidgetItem, QTreeWidget, QVBoxLayout, QWidget,
)

from desktop import catalog_start, theme
from desktop.browse_bars import GROUP_GAP, LINE_GAP, Group, Panel, QuietLabel, flat, line
from desktop.catalog_chosen import ChosenBar
from desktop.catalog_excel import ExcelFile
from desktop.catalog_list import _FSI, _PDI, BUTTONS, COUNTED, TICK_MOST, VIEWS, Boxes, ManuscriptList
from desktop.help_button import help_button
from desktop.result_table import ACTION_BUTTON_SIZE
from desktop.search_chips import CHIP_GAP, chip, plain
from desktop.title_helpers import _truncate_title
from desktop.widgets import ActionsHoverWidget, ElidingButton, FittedLabel
from desktop.widgets.flow_layout import CappedScroll, FlowText, FlowWidget
from desktop.widgets.icons import icon, set_icon
from genizah_core import CURRENT_LANG, tr
from shared.browse_map_utils import get_library_display
from shared.fjms_service import unqualify_domain_name
from shared.shelfmark_tree_rows import SIZES
from shared.title_filter import ALL_WORDS, ANY_WORD, MODE_LABELS, PHRASE, WORD_MODES_HINT, title_terms

#: How the words of the catalogue's description are read, and the window's list of each.
WITHOUT = "not"
TEXT_MODES = tuple(MODE_LABELS.items()) + ((WITHOUT, "Without the words"),)      # Exact phrase first, as chosen
#: The states of a filter by what a manuscript has: its value, and how the button and the chip say it.
PGP_STATES = (("all", "PGP: all"), ("has_pgp", "PGP: with a record"), ("no_pgp", "PGP: without a record"))
EDITION_STATES = (("all", "Scholarly transcription: all"), ("has_edition", "Scholarly transcription: with one"),
                  ("no_edition", "Scholarly transcription: without one"))
#: The column and the results at first, and the column's three parts.
SIDES, PARTS = (300, 940), (310, 150, 150)
COLUMN_LEAST = 220
#: How many authors or works are listed; the box over them finds the others.
NAMES_MOST = 50
#: A word's or a name's letters on its chip; the tooltip has it whole. How many libraries a chip names.
CHIP_LETTERS, CHIP_LIBRARIES = 32, 3
#: How many of its filters the last list is named by.
LABEL_PARTS = 3
#: The side of an arrow to the page beside this one.
ARROW_SIDE = 16
SHELFMARK_WIDTH = 190
#: The buttons of a manuscript in the table.
TABLE_BUTTONS = ("view", "browse", "catalog", "bib")


# -- the parts --------------------------------------------------------------------------------

class Choice(ElidingButton):
    """A button that says what is chosen and opens the choices: "Library: all" and an arrow down,
    which stays where the label has to be shortened."""

    SUFFIX = "  \u25be"

    def __init__(self):
        super().__init__("")
        flat(self)

    def say(self, text):
        """What is chosen now; the arrow is no part of its name."""
        if text != self.accessibleName():
            self.setText(plain(text))
            self.setAccessibleName(text)


class Words(QLineEdit):
    """A box as wide as its example, whatever the language and the text size."""

    def sizeHint(self):  # noqa: N802 - Qt API
        hint, letters = super().sizeHint(), self.fontMetrics()
        example = letters.horizontalAdvance(self.placeholderText()) + 6
        return QSize(hint.width() + max(0, example - 17 * letters.horizontalAdvance("x")), hint.height())


class Counted(QStyledItemDelegate):
    """A list's "name  (n)" with the number at the far end, quiet, and the name shortened before it."""

    LEAST_ROW = 23

    def paint(self, painter, option, index):
        shown = QStyleOptionViewItem(option)
        self.initStyleOption(shown, index)
        name, _between, number = shown.text.rpartition("  (")
        if not name:
            name, number = shown.text, ""
        shown.text = ""
        style = shown.widget.style()
        style.drawControl(QStyle.ControlElement.CE_ItemViewItem, shown, painter, shown.widget)
        number = number.removesuffix(")")
        rtl = shown.direction == Qt.LayoutDirection.RightToLeft
        box = option.rect.adjusted(6, 0, -6, 0)
        taken = shown.fontMetrics.horizontalAdvance(number) + 10 if number else 0
        room = box.adjusted(taken, 0, 0, 0) if rtl else box.adjusted(0, 0, -taken, 0)
        fixed = Qt.AlignmentFlag.AlignVCenter | Qt.AlignmentFlag.AlignAbsolute
        near, far = Qt.AlignmentFlag.AlignLeft, Qt.AlignmentFlag.AlignRight
        if rtl:
            near, far = far, near
        chosen = bool(shown.state & QStyle.StateFlag.State_Selected)
        painter.save()
        painter.setFont(shown.font)
        painter.setPen(shown.palette.color(QPalette.ColorRole.HighlightedText if chosen else QPalette.ColorRole.Text))
        painter.drawText(room, int(near | fixed),
                         shown.fontMetrics.elidedText(name, Qt.TextElideMode.ElideRight, room.width()))
        if not chosen:
            painter.setPen(shown.palette.color(QPalette.ColorRole.PlaceholderText))
        painter.drawText(box, int(far | fixed), number)
        painter.restore()

    def sizeHint(self, option, index):  # noqa: N802 - Qt API
        size = super().sizeHint(option, index)
        return QSize(10, max(size.height(), self.LEAST_ROW))      # never wider than the list


class QuietCount(QStyledItemDelegate):
    """The domain tree's numbers: at the far end, quiet."""

    def initStyleOption(self, option, index):  # noqa: N802 - Qt API
        super().initStyleOption(option, index)
        option.displayAlignment = Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter
        option.palette.setColor(QPalette.ColorRole.Text, option.palette.color(QPalette.ColorRole.PlaceholderText))


class _DomainColumn(QObject):
    """Keeps the table's Domain column as wide as Identification, which takes what is left, until the
    user moves its border."""

    LEAST = 90

    def __init__(self, table, domain, identification):
        super().__init__(table)
        self._table, self._domain, self._ident = table, domain, identification
        self._pressed = self._by_hand = False
        self._header = table.horizontalHeader().viewport()
        table.horizontalHeader().sectionResized.connect(self._moved)
        table.viewport().installEventFilter(self)
        self._header.installEventFilter(self)

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if watched is self._header:
            if event.type() in (QEvent.Type.MouseButtonPress, QEvent.Type.MouseButtonDblClick):
                self._pressed = True
            elif event.type() == QEvent.Type.MouseButtonRelease:
                self._pressed = False
        elif event.type() == QEvent.Type.Resize:
            QTimer.singleShot(0, self.fit)            # the header is given its room first
        return super().eventFilter(watched, event)

    def _moved(self, column, _old, _new):
        """A column took another width: the user's where the mouse is down on the header, else its own."""
        if column == self._domain:
            self._by_hand = self._by_hand or self._pressed
        elif column != self._ident:
            self.fit()
        else:                                        # the room itself changed, a scroll bar perhaps
            QTimer.singleShot(0, self.fit)

    def fit(self):
        if self._by_hand:
            return
        header = self._table.horizontalHeader()
        others = sum(header.sectionSize(c) for c in range(header.count()) if c not in (self._domain, self._ident))
        self._table.setColumnWidth(self._domain, max(self.LEAST, (self._table.viewport().width() - others) // 2))


def _bold(label):
    font = label.font()
    font.setBold(True)
    label.setFont(font)
    return label


# -- the tab ----------------------------------------------------------------------------------

def build(window):
    """The tab. *window* has its filters set (``GenizahGUI.create_catalog_browse_tab``)."""
    panel = QWidget()
    column = QVBoxLayout(panel)
    column.setContentsMargins(11, 11, 11, 6)
    column.setSpacing(8)
    # Many chips at a large text size need more lines than there is room for: the card then scrolls.
    column.addWidget(CappedScroll(_card(window)))
    sides = QSplitter(Qt.Orientation.Horizontal)
    sides.setChildrenCollapsible(False)
    sides.addWidget(_column(window))
    sides.addWidget(_results(window))
    sides.setStretchFactor(0, 0)
    sides.setStretchFactor(1, 1)
    sides.setSizes(list(SIDES))
    column.addWidget(sides, 1)
    show_filters(window)
    return panel


def _card(window):
    w = window
    w._catalog_text_mode = modes = QComboBox()
    for value, name in TEXT_MODES:
        modes.addItem(tr(name), value)
    modes.setAccessibleName(tr("Catalog description"))
    w._catalog_text_input = words = Words()
    words.setPlaceholderText(tr("For example ketubba"))
    words.setAccessibleName(tr("Catalog description"))
    modes.currentIndexChanged.connect(
        lambda _row: words.setToolTip("" if modes.currentData() == PHRASE else tr(WORD_MODES_HINT)))
    words.returnPressed.connect(w._catalog_add_text_term)
    add = words.addAction(icon("search", words), QLineEdit.ActionPosition.TrailingPosition)
    add.setToolTip(f"{tr('Search')} (Enter)")
    add.triggered.connect(lambda _checked=False: w._catalog_add_text_term())

    w._catalog_library_filter_btn = Choice()
    w._catalog_library_filter_btn.clicked.connect(w._open_catalog_library_dialog)
    w._catalog_pgp_filter_btn = _states(w, "_catalog_pgp_filter", PGP_STATES)
    w._catalog_editions_filter_btn = _states(w, "_catalog_editions_filter", EDITION_STATES)
    w._catalog_criteria_btn = Choice()
    w._catalog_criteria_btn.clicked.connect(w._catalog_open_criteria_dialog)
    w._catalog_filters_line = first = line(
        Group(QLabel(f"{tr('Catalog description')}:"), modes, words, gap=4),
        Group(w._catalog_library_filter_btn, w._catalog_pgp_filter_btn, w._catalog_editions_filter_btn,
              w._catalog_criteria_btn, gap=6))
    corner = QWidget()                      # the "?" in the corner however the line wraps
    top = QHBoxLayout(corner)
    top.setContentsMargins(0, 0, 0, 0)
    top.setSpacing(GROUP_GAP)
    top.addWidget(first, 1)
    top.addWidget(help_button(w, "catalog-browse"), 0, Qt.AlignmentFlag.AlignTop)

    w._catalog_chips_widget = FlowWidget(margin=0, h_spacing=CHIP_GAP, v_spacing=LINE_GAP)
    w._catalog_chips_widget.said = None              # what the chips say (show_filters)
    w._catalog_chips_layout = w._catalog_chips_widget.flow
    w._catalog_clear_all_btn = flat(ElidingButton(tr("Clear the filters")), "close")
    w._catalog_clear_all_btn.clicked.connect(lambda _checked=False: w._catalog_remove_filter("all"))
    w._catalog_chips_layout.addWidget(w._catalog_clear_all_btn)
    return Panel(corner, w._catalog_chips_widget, card=True)


def _states(window, attribute, states):
    """A ``Choice`` whose menu sets the window's *attribute* to one of *states* and lists again."""
    button = Choice()
    menu = QMenu(button)

    def fill():
        menu.clear()
        group = QActionGroup(menu)
        for value, name in states:
            said = tr(name).partition(": ")[2]          # the button has said what of
            action = menu.addAction(said[:1].upper() + said[1:])
            action.setCheckable(True)
            action.setChecked(value == getattr(window, attribute))
            action.setActionGroup(group)
            action.triggered.connect(lambda _checked=False, v=value: choose(window, attribute, v))

    menu.aboutToShow.connect(fill)
    button.setMenu(menu)
    return button


def choose(window, attribute, value):
    """Set one of the window's filters and list the manuscripts it leaves."""
    if getattr(window, attribute) != value:
        setattr(window, attribute, value)
        window._catalog_list_again()


def _column(window):
    w = window
    w.catalog_domain_tree = tree = QTreeWidget()
    tree.setColumnCount(2)
    tree.setHeaderHidden(True)
    tree.setIndentation(16)
    tree.header().setStretchLastSection(False)
    tree.header().setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
    tree.header().setSectionResizeMode(1, QHeaderView.ResizeMode.ResizeToContents)
    tree.setItemDelegateForColumn(1, QuietCount(tree))
    tree.setAccessibleName(tr("Domain"))
    tree.itemClicked.connect(w._catalog_on_domain_select)
    _plain(tree)

    boxes = []
    for kind, hint, name, chosen in (
            ("author", tr("Find an author"), tr("Author"), w._catalog_on_author_select),
            ("work", tr("Find a work"), tr("Work / Title"), w._catalog_on_work_select)):
        box, names, wait = QLineEdit(), QListWidget(), QTimer()
        box.setPlaceholderText(hint)
        box.setAccessibleName(hint)
        wait.setSingleShot(True)
        wait.setInterval(300)
        wait.timeout.connect(lambda k=kind: fill_names(w, k))
        box.textChanged.connect(lambda _text, t=wait: t.start())
        names.setItemDelegate(Counted(names))
        names.setAccessibleName(name)
        names.itemClicked.connect(chosen)
        _plain(names)
        boxes.append((box, names, wait))
    (w.catalog_author_input, w.catalog_author_list, w._catalog_author_timer), \
        (w.catalog_work_input, w.catalog_work_list, w._catalog_work_timer) = boxes

    parts = QSplitter(Qt.Orientation.Vertical)
    parts.setChildrenCollapsible(False)
    for name, box, view in ((tr("Domain"), None, tree),
                            (tr("Author"), w.catalog_author_input, w.catalog_author_list),
                            (tr("Work / Title"), w.catalog_work_input, w.catalog_work_list)):
        parts.addWidget(_part(name, box, view))
    parts.setSizes(list(PARTS))
    parts.setMinimumWidth(COLUMN_LEAST)
    return parts


def _names(window, kind):
    """``(what a choice is asked by, name, the name in both languages, manuscripts)`` for each author
    or work the filters leave. A file from before the numbered names is asked by the name itself."""
    author = kind == "author"
    number, english, hebrew = (("person_id", "eng_desc", "heb_desc") if author
                               else ("title_id", "eng_title", "org_title"))
    for row in window._catalog_authors_cache if author else window._catalog_works_cache:
        eng, heb = row.get(english, ""), row.get(hebrew, "")
        key = (eng if author else heb) if row.get(number) is None else str(row[number])
        yield key, (heb or eng if CURRENT_LANG == "he" else eng or heb) or "?", (eng, heb), row["count"]


def fill_names(window, kind):
    """List the authors or the works whose name has what is typed over them, the chosen one marked:
    it has a place also where more than ``NAMES_MOST`` others have more manuscripts."""
    w, author = window, kind == "author"
    names, box = ((w.catalog_author_list, w.catalog_author_input) if author
                  else (w.catalog_work_list, w.catalog_work_input))
    chosen, typed = w._catalog_current_author if author else w._catalog_current_work, box.text().strip().lower()
    names.clear()
    rows = [(key, name, count) for key, name, both, count in _names(w, kind)
            if not typed or any(typed in one.lower() for one in both)]
    rows, more = rows[:NAMES_MOST], [row for row in rows[NAMES_MOST:] if chosen and row[0] == chosen]
    for key, name, count in rows[:NAMES_MOST - len(more)] + more:
        item = QListWidgetItem(f"{name}  ({count:,})")
        item.setData(Qt.ItemDataRole.UserRole, key)
        names.addItem(item)
        if chosen and key == chosen:
            names.setCurrentItem(item)


def name_of(window, kind, key):
    """The author's or the work's name, by what it is asked by."""
    return next((name for one, name, _both, _count in _names(window, kind) if one == key), key)


def _plain(view):
    """*view* never scrolls sideways (a long name is shortened) and keeps three rows in sight."""
    view.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
    view.setMinimumHeight(3 * Counted.LEAST_ROW + 6)


def _part(name, box, view):
    """*view* under its name, with the *box* that finds a name in it on the name's line."""
    part = QWidget()
    column = QVBoxLayout(part)
    column.setContentsMargins(1, 0, 1, 0)          # or the list's frame is cut at the splitter's edge
    column.setSpacing(4)
    head = QHBoxLayout()
    head.setSpacing(6)
    head.addWidget(_bold(FittedLabel(name)))
    if box is None:
        head.addStretch(1)
    else:
        head.addWidget(box, 1)
    column.addLayout(head)
    column.addWidget(view, 1)
    return part


def _results(window):
    w, he = window, CURRENT_LANG == "he"
    w._catalog_count_label = _bold(FlowText())
    w._catalog_count_label.setTextFormat(Qt.TextFormat.PlainText)
    back, on = ("chevron_right", "chevron_left") if he else ("chevron_left", "chevron_right")
    w._catalog_prev_btn = flat(QPushButton(), back, tip=tr("Previous page"), side=ARROW_SIDE)
    w._catalog_prev_btn.clicked.connect(w._catalog_prev_page)
    w._catalog_page_label = QuietLabel("", whole=True)
    w._catalog_next_btn = flat(QPushButton(), on, tip=tr("Next page"), side=ARROW_SIDE)
    w._catalog_next_btn.clicked.connect(w._catalog_next_page)
    w._catalog_pages = Group(w._catalog_prev_btn, w._catalog_page_label, w._catalog_next_btn)
    w._catalog_wait_label = QuietLabel(tr("Loading..."), whole=True)
    w._catalog_retry_btn = flat(QPushButton(tr("Retry")), "refresh")
    w._catalog_retry_btn.clicked.connect(lambda _checked=False: w._catalog_start_async_refresh())
    w._catalog_search_within_btn = flat(ElidingButton(tr("Search in these")), "search")
    w._catalog_search_within_btn.clicked.connect(w._catalog_search_in_results)
    w._catalog_parallels_within_btn = flat(ElidingButton(tr("Parallels in these")), "tool:parallels")
    w._catalog_parallels_within_btn.clicked.connect(w._catalog_parallels_in_results)
    table = _table(w)
    w._catalog_list = listed = ManuscriptList(w, table, w._CAT_COL_SHELF)
    w._catalog_every_box = every = _EveryBox(listed)
    listed.reading.connect(lambda: w._catalog_wait_label.setVisible(listed.reads_whole()))
    w._catalog_views = _views(listed)
    right = QWidget()
    column = QVBoxLayout(right)
    column.setContentsMargins(1, 0, 1, 0)
    column.setSpacing(4)
    column.addWidget(line(Group(every, w._catalog_count_label, gap=8), w._catalog_retry_btn, w._catalog_pages,
                          w._catalog_wait_label, w._catalog_views,
                          after=(Group(w._catalog_search_within_btn, w._catalog_parallels_within_btn),)))
    listed.excel = ExcelFile(listed)
    listed.bar = ChosenBar(listed)
    column.addWidget(listed.bar)
    column.addWidget(listed, 1)
    w._catalog_start = catalog_start.StartPage(w)
    w._catalog_place = place = QStackedWidget()
    place.addWidget(w._catalog_start)
    place.addWidget(right)
    _say(w, "")
    return place


class _EveryBox(QCheckBox):
    """Ticks every manuscript of the list, on all its pages, or none: it shows whether all, some or none
    are ticked, and a press leaves its state to them, not to Qt's cycle."""

    def __init__(self, listed):
        super().__init__()
        self._listed = listed
        self.setTristate(True)
        for signal in (listed.chosen.changed, listed.rows.modelReset, listed.reading):
            signal.connect(self.sync)
        self.sync()

    def nextCheckState(self):  # noqa: N802 - Qt API
        self._listed.tick_all()

    def sync(self):
        listed, total = self._listed, self._listed.main._catalog_total
        self.setCheckState(Qt.CheckState.Checked if listed.all_ticked() else
                           Qt.CheckState.PartiallyChecked if listed.ticked_here() else Qt.CheckState.Unchecked)
        self.setVisible(len(listed.rows.rows) > 0)
        self.setEnabled(total <= TICK_MOST and not listed.reads_whole())
        words = (tr("Select the whole list") if total <= TICK_MOST else
                 tr("This list has {total} shelfmarks. Up to {n} can be selected at once. Narrow the list first.").format(
                     total=f"{total:,}", n=f"{TICK_MOST:,}"))
        self.setToolTip(words)
        self.setAccessibleName(words)


def _views(listed):
    """How the manuscripts are shown: a button a view, and for the images how large."""
    one, buttons = QButtonGroup(listed), {}
    for key, drawing, name in VIEWS:
        button = buttons[key] = QPushButton(tr(name))
        button.setCheckable(True)
        set_icon(button, drawing, label=True)
        theme.set_role(button, theme.TOGGLE_ROLE)
        button.clicked.connect(lambda _checked=False, k=key: listed.choose_view(k))
        one.addButton(button)
    smaller = flat(QPushButton(), "zoom_out", tip=tr("Smaller images"), side=ARROW_SIDE)
    larger = flat(QPushButton(), "zoom_in", tip=tr("Larger images"), side=ARROW_SIDE)
    for button, by in ((smaller, -1), (larger, 1)):
        button.clicked.connect(lambda _checked=False, step=by: listed.step_size(step))

    def say():
        buttons[listed.view].setChecked(True)
        for button, end in ((smaller, SIZES[0]), (larger, SIZES[-1])):
            button.setVisible(listed.view == "gallery")
            button.setEnabled(listed.size_key != end)
    listed.turned.connect(say)
    say()
    return Group(*buttons.values(), smaller, larger, gap=4)


def _table(window):
    w = window
    w._CAT_COL_ACTIONS, w._CAT_COL_SHELF, w._CAT_COL_LIBRARY = 0, 1, 2
    w._CAT_COL_DOMAIN, w._CAT_COL_IDENT, w._CAT_COL_DATE = 3, 4, 5
    w.catalog_results_table = table = QTableWidget()
    table.setColumnCount(6)
    table.setHorizontalHeaderLabels(
        ["", tr("Shelfmark"), tr("Library"), tr("Domain"), tr("Identification"), tr("Date")])
    header, by = table.horizontalHeader(), QHeaderView.ResizeMode
    for column, mode in ((w._CAT_COL_ACTIONS, by.Fixed), (w._CAT_COL_SHELF, by.Interactive),
                         (w._CAT_COL_LIBRARY, by.ResizeToContents), (w._CAT_COL_DOMAIN, by.Interactive),
                         (w._CAT_COL_IDENT, by.Stretch), (w._CAT_COL_DATE, by.ResizeToContents)):
        header.setSectionResizeMode(column, mode)
    table.setColumnWidth(w._CAT_COL_ACTIONS, len(TABLE_BUTTONS) * (ACTION_BUTTON_SIZE[0] + 4) + 1)
    table.setColumnWidth(w._CAT_COL_SHELF, SHELFMARK_WIDTH)
    _DomainColumn(table, w._CAT_COL_DOMAIN, w._CAT_COL_IDENT)
    table.setItemDelegateForColumn(w._CAT_COL_SHELF, Boxes(table))
    table.setAlternatingRowColors(True)
    table.setStyleSheet("QTableWidget::item { padding: 3px; }")
    table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
    table.setSelectionMode(QTableWidget.SelectionMode.SingleSelection)
    table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
    table.verticalHeader().setVisible(False)
    table.setSortingEnabled(True)
    table.setAccessibleName(tr("Browse by Identification"))
    table.activated.connect(w._catalog_view_result)       # a double click, but not on the box; and Enter
    return table


def fill(window, listed, came=True):
    """The manuscripts of the page, *listed* (``get_browse_results``), in the three views. *came*: False
    empties them while the page is asked for."""
    w = window
    w._catalog_list.show_page(listed, came, read=not begins(w))
    table = w.catalog_results_table
    table.setSortingEnabled(False)
    table.setRowCount(len(listed))
    w._catalog_list.table_buttons = {}
    # the buttons keep to the shelfmark's side
    align = Qt.AlignmentFlag.AlignLeft if CURRENT_LANG == "he" else Qt.AlignmentFlag.AlignRight
    for i, row in enumerate(w._catalog_list.rows.rows):
        buttons = ActionsHoverWidget(alignment=align)
        buttons.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        made = {name: w._create_action_button(BUTTONS[name][0], tr(BUTTONS[name][1]), lambda _checked=False, do=name, r=row:
                                              w._catalog_list.act(do, r), parent=table) for name in TABLE_BUTTONS}
        for button in made.values():
            buttons.add_btn(button, always_visible=True)
        w._catalog_list.table_buttons[row["sys_id"]] = {name: made[name] for name in COUNTED}
        table.setCellWidget(i, w._CAT_COL_ACTIONS, buttons)
        shelfmark = QTableWidgetItem(row["shelfmark"])
        shelfmark.setData(Qt.ItemDataRole.UserRole, row["sys_id"])
        w._catalog_list.table_box(shelfmark, row["sys_id"])
        table.setItem(i, w._CAT_COL_SHELF, shelfmark)
        for column, text in ((w._CAT_COL_LIBRARY, row["library"]), (w._CAT_COL_DOMAIN, row["domain"]),
                             (w._CAT_COL_IDENT, row["identification"] if row["catalogued"] else tr("No catalogue record")),
                             (w._CAT_COL_DATE, row["date"])):
            table.setItem(i, column, QTableWidgetItem(text))
    w._catalog_list.say_counts()
    table.setSortingEnabled(True)


# -- what is said of the results ----------------------------------------------------------------

def _say(window, text, *, first=0, last=0, total=0, turning=False, failed=False):
    """*text*, and the page's place among *total* shelfmarks (nothing while the page has them all)."""
    w = window
    w._catalog_failed = failed
    w._catalog_count_label.setText(text)
    w._catalog_page_label.setText(f"\u2066{first:,}\u2013{last:,}\u2069")
    w._catalog_prev_btn.setEnabled(first > 1 and not turning)
    w._catalog_next_btn.setEnabled(last < total and not turning)
    w._catalog_pages.setVisible(last - first + 1 < total)
    w._catalog_wait_label.setVisible(turning or w._catalog_list.reads_whole())
    w._catalog_retry_btn.setVisible(failed)
    w._catalog_every_box.sync()


def say_loading(window):
    _say(window, tr("Loading..."))


def say_failed(window):
    _say(window, tr("The catalog could not be listed. Try again in a moment."), failed=True)


def say_found(window, first, last, total):
    """*total* shelfmarks, of which the page shows the ones from *first* to *last*."""
    window._catalog_total = total
    _say(window, _shelfmarks(total), first=first, last=last, total=total)
    if not filters_of(window):
        window._catalog_start.say_whole(total)
    elif total:
        catalog_start.remember(window)


def say_turning(window):
    """The page beside is asked for: the count stands, the arrows stay where they are and wait."""
    total, size = window._catalog_total, window._CATALOG_PAGE_SIZE
    first = window._catalog_current_page * size + 1
    _say(window, _shelfmarks(total), first=first, last=min(first + size - 1, total), total=total, turning=True)


def _shelfmarks(total):
    if not total:
        return tr("No results")
    return tr("1 shelfmark") if total == 1 else tr("{} shelfmarks").format(f"{total:,}")


# -- what is on ---------------------------------------------------------------------------------

def show_filters(window):
    """The buttons and the chips say the window's filters; the hand-offs are for a list they narrow.
    With none on, the page where to begin is shown, unless the whole list was asked for."""
    w = window
    for button, states, value in ((w._catalog_pgp_filter_btn, PGP_STATES, w._catalog_pgp_filter),
                                  (w._catalog_editions_filter_btn, EDITION_STATES, w._catalog_editions_filter)):
        button.say(tr(dict(states)[value]))
    codes = w._catalog_library_filter
    leaves_out = w._catalog_library_mode != "show_only"
    counted = tr("Library: {} left out") if leaves_out else tr("Library: only {}")
    w._catalog_library_filter_btn.say(counted.format(len(codes)) if codes else tr("Library: all"))
    n = len(w._catalog_criteria)
    w._catalog_criteria_btn.say(tr("Manuscript features") + (f" ({n})" if n else ""))

    on, holder = list(_on(w)), w._catalog_chips_widget
    said = [(text, tip, out) for text, _pressed, tip, out in on]
    if said != holder.said:                 # asked for twice at each listing: the same chips stay
        holder.said = said
        row, clear_all = w._catalog_chips_layout, w._catalog_clear_all_btn
        for i in reversed(range(row.count())):
            old = row.itemAt(i).widget()
            if old is not clear_all:
                row.takeAt(i)
                old.hide()
                old.deleteLater()
        for i, (text, pressed, tip, out) in enumerate(on):
            row.insertWidget(i, chip(text, pressed, tip=tip, leaves_out=out))
        holder.setVisible(bool(on))
    if begins(w):
        w._catalog_start.say_domains(domain_numbers(w))
    w._catalog_place.setCurrentIndex(0 if begins(w) else 1)

    carried = bool(w._catalog_build_browse_filters())
    why = tr("Choose a domain, author, work, words or manuscript features first. Search cannot use the other filters.")
    for button in (w._catalog_search_within_btn, w._catalog_parallels_within_btn):
        button.setEnabled(carried)
        button.setToolTip("" if carried else why)


def begins(window):
    """Whether the page where to begin is in the list's place."""
    return not filters_of(window) and not window._catalog_whole and not window._catalog_failed


#: The window's filters: their name in what is kept of a list, the attribute, and what it is when off.
_FILTERS = (("domain", "_catalog_current_domain", None), ("author", "_catalog_current_author", None),
            ("work", "_catalog_current_work", None), ("text_all", "_catalog_text_all", []),
            ("phrases", "_catalog_text_phrases", []), ("text_any", "_catalog_text_any", []),
            ("text_not", "_catalog_text_not", []), ("library", "_catalog_library_filter", []),
            ("library_mode", "_catalog_library_mode", "hide"), ("pgp", "_catalog_pgp_filter", "all"),
            ("editions", "_catalog_editions_filter", "all"), ("criteria", "_catalog_criteria", {}))


def filters_of(window):
    """What is on now, by name: plain values, equal for equal lists. Empty when nothing is."""
    out = {}
    for name, attribute, off in _FILTERS:
        value = getattr(window, attribute)
        value = sorted(value) if isinstance(value, set) else copy.deepcopy(value)
        if value != off and not (name == "library_mode" and not window._catalog_library_filter):
            out[name] = value
    if "text_all" not in out:
        out.pop("phrases", None)
    return out


def set_filters(window, filters):
    """Make *filters* (``filters_of``) what is on, and nothing else, and list what they leave."""
    w = window
    for name, attribute, off in _FILTERS:
        value = filters.get(name)
        value = copy.deepcopy(off if type(value) is not type(off) and off is not None else value)
        setattr(w, attribute, set(value) if name == "phrases" else value)
    for box in (w.catalog_author_input, w.catalog_work_input, w._catalog_text_input):
        box.clear()
    w.catalog_domain_tree.clearSelection()
    if w._catalog_current_domain:
        select_domain(w, w._catalog_current_domain)
    w._catalog_list_again()


def label_of(window):
    """What the list is of, in a few words: "Letters · CUL". What has a name of its own is said by it,
    the rest as their chips say them."""
    w, own = window, []
    if w._catalog_current_domain:
        own.append(domain_name(w, w._catalog_current_domain))
    for kind, key in (("author", w._catalog_current_author), ("work", w._catalog_current_work)):
        if key:
            own.append(name_of(w, kind, key))
    own += [*w._catalog_text_all, *w._catalog_text_any]
    if w._catalog_library_mode == "show_only":
        own += w._catalog_library_filter
    said = own or [text for text, _pressed, _tip, _out in _on(w)]
    shown = " · ".join(_truncate_title(one, CHIP_LETTERS)[0] for one in said[:LABEL_PARTS])
    return shown + (" …" if len(said) > LABEL_PARTS else "")


def title_of(window):
    """What the list is of, whole, each filter by its name: "Domain: Polemics, Library: Bodleian Library"."""
    w, parts = window, []

    def named(name, values, between=", "):
        if values:
            parts.append(f"{name}: {between.join(f'{_FSI}{one}{_PDI}' for one in values)}")
    domain, author, work = w._catalog_current_domain, w._catalog_current_author, w._catalog_current_work
    named(tr("Domain"), [domain_name(w, domain)] if domain else ())
    named(tr("Author"), [name_of(w, "author", author)] if author else ())
    named(tr("Work / Title"), [name_of(w, "work", work)] if work else ())
    codes, names = w._catalog_library_filter, [get_library_display(code, short=False) for code in w._catalog_library_filter]
    leaves_out = w._catalog_library_mode != "show_only"
    if len(codes) > CHIP_LIBRARIES:
        parts.append((tr("Library: {} left out") if leaves_out else tr("Library: only {}")).format(len(codes)))
    else:
        named(tr("Without the library") if leaves_out else tr("Library"), names)
    named(tr("Text filter"), w._catalog_text_all, " + ")
    named(tr("Any of the words"), w._catalog_text_any)
    named(tr("Without the words"), w._catalog_text_not)
    parts += [text for text, _pressed, _tip, _out in _what_it_has(w)]
    return ", ".join(parts) or tr("All the shelfmarks")


def _on(window):
    """``(text, pressed, tooltip, leaves out)`` for each filter that is on, in the order of the tab."""
    w = window

    def take(kind):
        return lambda: w._catalog_remove_filter(kind)

    def named(kind, name, value):
        shown, whole = _truncate_title(value, CHIP_LETTERS)
        return f"{name}: {shown}", take(kind), whole, False

    if w._catalog_current_domain:
        yield named("domain", tr("Domain"), domain_name(w, w._catalog_current_domain))
    if w._catalog_current_author:
        yield named("author", tr("Author"), name_of(w, "author", w._catalog_current_author))
    if w._catalog_current_work:
        yield named("work", tr("Work / Title"), name_of(w, "work", w._catalog_current_work))
    for mode, words in ((ALL_WORDS, w._catalog_text_all), (ANY_WORD, w._catalog_text_any),
                        (WITHOUT, w._catalog_text_not)):
        for word in words:
            shown, whole = _truncate_title(word, CHIP_LETTERS)
            name = PHRASE if mode == ALL_WORDS and word in w._catalog_text_phrases else mode
            yield (f"{tr(dict(TEXT_MODES)[name])}: {shown}",
                   lambda m=mode, term=word: w._catalog_remove_text_term(m, term), whole, mode == WITHOUT)
    codes = w._catalog_library_filter
    if codes:
        leaves_out = w._catalog_library_mode != "show_only"
        few = len(codes) <= CHIP_LIBRARIES
        counted = tr("Library: {} left out") if leaves_out else tr("Library: only {}")
        said = f"{tr('Library:')} {', '.join(codes)}" if few else counted.format(len(codes))
        yield said, take("library"), None if few else ", ".join(codes), leaves_out
    yield from _what_it_has(w)


def _what_it_has(window):
    """The part of ``_on`` that is of what a manuscript has: PGP, a transcription, its features."""
    w = window
    if w._catalog_pgp_filter != "all":
        yield (tr(dict(PGP_STATES)[w._catalog_pgp_filter]), lambda: w._catalog_remove_filter("pgp"), None,
               w._catalog_pgp_filter == "no_pgp")
    if w._catalog_editions_filter != "all":
        yield (tr(dict(EDITION_STATES)[w._catalog_editions_filter]), lambda: w._catalog_remove_filter("editions"), None,
               w._catalog_editions_filter == "no_edition")
    from desktop.dialogs_filter import criteria_chip_texts
    for key, text in criteria_chip_texts(w._catalog_criteria):
        yield text, lambda k=key: w._catalog_remove_criterion(k), None, False


def _domain_items(window):
    """The tree's domains, the upper ones first."""
    from PyQt6 import sip
    tree = getattr(window, "catalog_domain_tree", None)
    if tree is None or sip.isdeleted(tree):
        return
    waiting = [tree.topLevelItem(i) for i in range(tree.topLevelItemCount())]
    while waiting:
        item = waiting.pop(0)
        yield item
        waiting.extend(item.child(i) for i in range(item.childCount()))


def _domain_item(window, key):
    """The domain's item in the tree, or None."""
    return next((item for item in _domain_items(window) if item.data(0, Qt.ItemDataRole.UserRole) == key), None)


def has_domain(window, key):
    """Whether the tree has the domain: not before it is filled, nor without the catalogue."""
    return _domain_item(window, key) is not None


def domains_come(window):
    """Whether the tree is still being filled: it says so in an item that is no domain."""
    return any(item.data(0, Qt.ItemDataRole.UserRole) is None for item in _domain_items(window))


def domain_numbers(window):
    """``{domain: its number}`` as the tree says it."""
    return {item.data(0, Qt.ItemDataRole.UserRole): item.text(1) for item in reversed(list(_domain_items(window)))}


def domain_name(window, key):
    """The domain's name as the tree shows it, in the program's language; its key until the tree has it."""
    item = _domain_item(window, key)
    if item is None:
        return key
    # "Other" stands under several domains: said with its own
    return f"{item.text(0)} ({item.parent().text(0)})" if unqualify_domain_name(key)[1] else item.text(0)


def lower_numbers(window, less):
    """The tree's numbers without *less* ``{domain: manuscripts}``."""
    for key, number in less.items():
        if (item := _domain_item(window, key)) is not None:
            item.setText(1, f"{int(item.text(1).replace(',', '')) - number:,}")
    show_filters(window)                           # where to begin says them too


def focus_results(window):
    """The cursor in the view shown (Ctrl+R): that view, or None where there is no list."""
    listed = window._catalog_list
    if not listed.rows.rows:                       # nor on the page it begins with
        return None
    if listed.view == "table":
        return window._focus_results_view(listed.table)
    listed.shown().setFocus(Qt.FocusReason.ShortcutFocusReason)
    return listed.shown()


def select_domain(window, key):
    """Choose the domain in the tree, open down to it."""
    item = _domain_item(window, key)
    if item is None:
        return
    above = item.parent()
    while above is not None:
        above.setExpanded(True)
        above = above.parent()
    window.catalog_domain_tree.setCurrentItem(item)


def take_words(window):
    """Filter by the text in the box, read as the list beside it says and as the title filters read
    theirs (``shared/title_filter.py``): one phrase as typed; else each word, or what stands between
    commas where there are any. False when there is nothing in it.

    A phrase must be there like a word of All words, and is kept with them (``_catalog_text_all``);
    ``_catalog_text_phrases`` is which of them the chips call a phrase."""
    w, mode = window, window._catalog_text_mode.currentData()
    words = title_terms(w._catalog_text_input.text(), PHRASE if mode == PHRASE else ALL_WORDS)
    if not words:
        return False
    if mode == PHRASE:
        w._catalog_text_phrases.update(words)
    elif mode == ALL_WORDS:
        w._catalog_text_phrases.difference_update(words)
    target = w._catalog_text_terms(mode)
    target.extend(word for word in dict.fromkeys(words) if word not in target)
    w._catalog_text_input.clear()
    return True
