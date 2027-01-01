# -*- coding: utf-8 -*-
"""Browse's bars: four lines over the text, each beside what it acts on.

Browse had eight rows of framed buttons over a page (two of fields, two of record buttons, the page
row, the community row, the find row and the image's), all with the same weight, and its first line of
text 279 px down in a window 1,280 px wide. Now:

* **the manuscript's card** (``manuscript_card``): what is open -- its shelfmark between the arrows to
  the manuscripts beside it, its library, its number, its title and its place on the shelf -- and what
  is done with the whole manuscript. Before it, when Browse was opened from the Manuscript Viewer, the way
  back there (``desktop/back_to_viewer.py``). At its far end, the way to another one: one box that takes a
  shelfmark, a system number or an FL number, what was viewed lately, the shelf and the lists;
* **the page bar** (``page_bar``): which page, one, all or the Reading Desk, a citation of it; at the far end, what is
  known about it (catalogue records, bibliography, measurements, look-alikes) and its joins;
* **the text's head** (``text_head``), in the text's pane, one row, two in a narrow pane (``TextHead``):
  what the text shows ("#" over the line numbers it shows, the words' places, where the readings
  differ), its version, Edit and the comments; at the far end Find and the size of the letters;
* the image's own bar is the image viewer's (``desktop/viewers.py``); ``image_toggle`` puts Hide Image
  there.

With nothing open, the first line alone is shown, over a page that says how to start
(``desktop/browse_idle.py``).

While the Reading Desk is open its bar (``desktop/reading_desk_bar.py``) takes the place of the first
two, and the text's head keeps what the desk uses (``browse_page_parts``).

Every control is in sight, none in a "More" menu. A line with less room than its buttons' words ask
shows some as their icons alone, a few at a time (``bar_lines.Line``: *steps*); each says its name when
the pointer rests on it. Only then does it wrap whole groups (``Group``). A frame is left to the fields,
the lists, Go, what is on, and Joins when there are some; the other buttons are flat
(``theme.FLAT_ROLE``). A thin line parts the page's own controls from what is known about the
manuscript, and that from its joins.

The window keeps three hidden fields as Browse's address (``browse_sys_input``,
``browse_shelf_input``, ``browse_fl_input``): every way of opening a manuscript writes them and
``browse_load`` reads them. The box is only typed in (``go``); the card shows the system number and
``Copy`` lists all three (``fill_copy_menu``).

The functions take the main window, whose methods and buttons they place.
"""
from __future__ import annotations

import random

from PyQt6.QtCore import QEvent, QObject, QRect, QRectF, QSize, QTimer, Qt, pyqtSignal
from PyQt6.QtGui import QColor, QPainter, QPalette, QPen
from PyQt6.QtWidgets import (
    QApplication, QHBoxLayout, QLabel, QLineEdit, QMenu, QPushButton, QSizePolicy, QToolButton, QVBoxLayout, QWidget,
)

from desktop import edit_mode, shelfmark_lookup, theme
from desktop.back_to_viewer import BackToViewer
from desktop.bar_lines import (  # noqa: F401 - the other tabs' bars take them from here
    GROUP_GAP, LINE_GAP, About, Group, Line, Room, Words, Yielding, draw_rules, line, words,
)
from desktop.ui_widgets import ElidingLabel
from desktop.widgets import grow_with_text
from desktop.widgets.flow_layout import FlowText, FlowWidget, flow_group  # noqa: F401 - as above
from desktop.widgets.icons import icon as drawn_icon, set_icon
from desktop.widgets.list_switch import Switch
from desktop.widgets.tab_order import chain_layouts, chain_tab_order, widgets_in_layout_order
from genizah_core import CURRENT_LANG, tr
from shared.quick_open import quick_open_target
from shared.tool_drawings import RANDOM_FRAGMENT_ICON

#: How many manuscripts the clock's menu shows, as the website's.
RECENT_SHOWN = 8
#: And how many it chooses them from: those open now, or on the desk, are left out.
RECENT_READ = 60
#: The side of an arrow to the page or the manuscript beside the one that is open: the buttons pressed
#: most, larger than an icon beside a label.
ARROW_SIDE = 18
#: The box's width and the find box's, in pixels at the first level of the 9 pt base.
GO_WIDTH, FIND_WIDTH = 160, 120
#: The shelfmark in the card: points over the program's text.
NAME_OFFSET = 4
#: How often the first seconds' reading of the catalogue is looked at, in milliseconds.
CATALOGUE_LOOK_MS = 200
#: The fewest digits read as an FL number typed without its letters.
FL_DIGITS = 5


# -- the parts --------------------------------------------------------------------------------

def flat(button, icon=None, *, tip=None, name=None, side=None):
    """*button* with the flat look; returned, so it can be made where it is placed."""
    if icon:
        set_icon(button, icon, side=side)
    if tip:
        button.setToolTip(tip)
    if name or (tip and not button.text()):
        button.setAccessibleName(name or tip)
    theme.set_role(button, theme.FLAT_ROLE)
    return button


class Panel(QWidget):
    """A framed strip that paints its own ground, so nothing inside it is drawn through a stylesheet:
    *card* the pale green one of what is open, else the plain one."""

    def __init__(self, *lines, card=False, parent=None):
        super().__init__(parent)
        self._card = card
        column = QVBoxLayout(self)
        column.setContentsMargins(8, 4, 8, 4)
        column.setSpacing(LINE_GAP)
        for line in lines:
            column.addWidget(line)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        tones = theme.shades(theme.is_dark(self.palette()))
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setPen(QPen(QColor(tones.card_border if self._card else tones.disabled_border)))
        painter.setBrush(QColor(tones.card_bg) if self._card else self.palette().base())
        painter.drawRoundedRect(QRectF(self.rect()).adjusted(0.5, 0.5, -0.5, -0.5), theme.RADIUS, theme.RADIUS)
        painter.end()


def _tinted(widget):
    """*widget*'s text in the muted colour of the window's own scheme."""
    tone = QColor(theme.shades(theme.is_dark(QApplication.palette())).muted_text)
    palette = widget.palette()
    if palette.color(QPalette.ColorRole.WindowText) != tone:
        palette.setColor(QPalette.ColorRole.WindowText, tone)
        widget.setPalette(palette)


class ArrowKeysToTheWindow(QObject):
    """An empty box has no word to move over or select: Ctrl+arrow and Ctrl+Shift+arrow there go to
    the next page and the next manuscript, as everywhere else in Browse."""

    def eventFilter(self, box, event):  # noqa: N802 - Qt API
        if (event.type() == QEvent.Type.ShortcutOverride and not box.text()
                and event.key() in (Qt.Key.Key_Left, Qt.Key.Key_Right)
                and event.modifiers() & Qt.KeyboardModifier.ControlModifier):
            event.ignore()
            return True
        return False


class QuietLabel(ElidingLabel):
    """Something said beside the main thing, muted, in light and dark. *whole*: a few words that say
    what is beside them ("Open in:", "of 2 pages"), never cut."""

    def __init__(self, text="", whole=False):
        self._whole = whole
        super().__init__(text)
        self.setTextFormat(Qt.TextFormat.PlainText)
        _tinted(self)

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        return self.sizeHint() if self._whole else super().minimumSizeHint()

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.PaletteChange:
            _tinted(self)


class QuietText(FlowText):
    """Muted as a QuietLabel is, for what is longer than a few words and must be read whole (a credit): it wraps."""

    def __init__(self, text=""):
        super().__init__(text)
        self.setTextFormat(Qt.TextFormat.PlainText)
        _tinted(self)

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.PaletteChange:
            _tinted(self)


# -- the manuscript's card ----------------------------------------------------------------------

def manuscript_card(win):
    """The card. The window's own labels and buttons are placed; what only the card has is made here."""
    he = CURRENT_LANG == "he"
    for button, icon in ((win.btn_prev_ms, "skip_next" if he else "skip_previous"),
                         (win.btn_next_ms, "skip_previous" if he else "skip_next")):
        flat(button, icon, side=ARROW_SIDE)
    for button, icon in ((win.btn_browse_shelf, None), (win.btn_browse_by_list, "tool:lists"),
                         (win.btn_find_parallels, None), (win.btn_b_catalog, None),
                         (win.btn_b_pgp, None), (win.btn_b_open_web, "open_in_new"), (win.btn_b_external_link, None),
                         (win.btn_browse_add_to_list, None), (win.btn_b_save, "save"),
                         (win.btn_b_copy_web, "link"), (win.btn_b_translations, None), (win.local_filter_btn_parallels, None)):
        flat(button, icon)

    win.browse_name_lbl = ElidingLabel()
    win.browse_name_lbl.setTextFormat(Qt.TextFormat.PlainText)
    font = win.browse_name_lbl.font()
    font.setBold(True)
    win.browse_name_lbl.setFont(font)
    theme.follow_text_size(win.browse_name_lbl, NAME_OFFSET)
    win.browse_library_lbl, win.browse_sys_lbl = QuietLabel(), QuietLabel(whole=True)
    win.browse_sys_lbl.setAccessibleName(tr("System ID"))
    win.browse_sys_input.textChanged.connect(lambda number: _show_number(win, number))
    win.btn_b_copy_ids = menu_button("content_copy", tr("Copy"), lambda menu: fill_copy_menu(win, menu))

    # The way to another manuscript.
    box = win.browse_go_box
    box.installEventFilter(ArrowKeysToTheWindow(box))
    box.setPlaceholderText(tr("For example T-S 12.123"))
    box.setAccessibleName(tr("Go to"))
    box.setToolTip(f"{tr('Shelfmark')}, {tr('System ID')}, {tr('FL')}")
    grow_with_text(box, GO_WIDTH)
    box.returnPressed.connect(lambda: go(win))
    win.btn_browse_recent = menu_button("history", tr("Recently Viewed"), lambda menu: fill_recent_menu(win, menu))
    win.btn_browse_random = flat(QToolButton(), RANDOM_FRAGMENT_ICON, tip=tr("Open a random fragment"))
    win.btn_browse_random.clicked.connect(lambda: open_random_fragment(win))

    win.browse_name_row = flow_group(win.btn_prev_ms, win.browse_name_lbl, win.btn_next_ms)
    named = Yielding(win.browse_library_lbl, win.browse_sys_lbl, win.btn_b_copy_ids)
    win.browse_named = named
    # In Hebrew the box and its label read from the right, "?" in the corner however the line wraps.
    # Move "Go to" into the box before shortening either navigation button.
    # The system number remains available through Copy if its label has to go.
    way = QLabel(f"{tr('Go to')}:")
    win.browse_back = back = BackToViewer(win)
    win.browse_row1 = first = line(
        back.button, win.browse_name_row, named,
        after=(flow_group(way, box, win.btn_browse_go),
               Group(win.btn_browse_recent, win.btn_browse_random, win.btn_browse_shelf, win.btn_browse_by_list)),
        steps=((Room(way, lambda away: box.setPlaceholderText(tr("Go to...") if away else tr("For example T-S 12.123"))),),
               words(win.btn_browse_shelf), words(win.btn_browse_by_list), words(back.button),
               (Room(win.browse_sys_lbl),)))
    corner = QWidget()
    top = QHBoxLayout(corner)
    top.setContentsMargins(0, 0, 0, 0)
    top.setSpacing(GROUP_GAP)
    top.addWidget(first, 1)
    top.addWidget(win.browse_help_btn, 0, Qt.AlignmentFlag.AlignTop)

    sites = (win.btn_b_catalog, win.btn_b_pgp, win.btn_b_open_web, win.btn_b_external_link)
    # The sites keep their names: their icon is the same.
    open_in = QuietLabel(tr("Open in:"), whole=True)
    win.browse_row2 = second = line(
        About(win.browse_info_lbl, win.browse_shelf_place),
        after=(Group(win.btn_find_parallels, win.local_filter_btn_parallels, win.local_filter_inactive_lbl_parallels),
               Group(open_in, *sites, watch=sites),
               Group(win.btn_browse_add_to_list, win.btn_b_save, win.btn_b_copy_web, win.btn_b_translations, gap=0)),
        steps=(words(win.btn_b_translations), words(win.btn_find_parallels), (Room(open_in),)),
        always=words(win.btn_browse_add_to_list, win.btn_b_save, win.btn_b_copy_web))
    card = Panel(corner, second, win.browse_found_view, card=True)
    win.browse_name_row.setVisible(False)            # nothing is open yet
    named.setVisible(False)
    if he:
        win.browse_name_lbl.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
    chain_layouts(card.layout())
    return card


def leaf_place(folios, sys_id, otherwise=0):
    """The place of a record among the leaves of its Oxford part, *otherwise* where it is not there. A second
    record of a leaf (arch. O.d.8/23) is not listed: its place is that of the leaf itself (MS heb. d.32/23)."""
    from shared.same_manuscript import with_pages
    leaf = with_pages(sys_id)
    return folios.index(leaf) if leaf in folios else otherwise


def part_name(name, part_id, folio_range):
    """*name* with the Oxford part it is in: "MS heb. b. 10/79 (part 43: fols. 79\u201382)"."""
    number = part_id.split("/")[-1] if "/" in part_id else ""      # "MS. Heb. b. 10/43": 43
    if not number:
        return name
    folios = ""
    if len(folio_range) == 2:
        first, last = folio_range
        folios = f": fol. {first}" if first == last else f": fols. {first}\u2013{last}"
    return f"{name} (part {number}{folios})"


def credit_line(credit):
    """A manuscript's credit in one line. A IIIF manifest gives it as a string, as a list of them, or
    as a dict (or a list of dicts) with a language: ``{"@value": ..., "@language": ...}``."""
    parts = credit if isinstance(credit, (list, tuple)) else [credit]
    said = (part.get("@value") if isinstance(part, dict) else part for part in parts)
    return " ".join(str(part).strip() for part in said if part)


def show_record(win, name, about="", tip=""):
    """What is open: its *name* as the window writes it, "library | shelfmark" (an Oxford part's folios
    after it) or a file's name, and *about*, rich text: its title and what else is said of it. *tip*:
    the whole of a title that was cut."""
    library, _bar, name = name.rpartition(" | ")
    shown = f"\u2066{name}\u2069" if name else ""
    win.browse_name_lbl.setText(shown)
    win.browse_name_lbl.setToolTip(name)
    win.browse_library_lbl.setText(library)
    win.browse_library_lbl.setVisible(bool(library))
    win.browse_info_lbl.setText(about)
    win.browse_info_lbl.setToolTip(tip)
    win.browse_info_lbl.setVisible(bool(about))
    win.browse_name_row.setVisible(bool(name))
    win.browse_named.setVisible(bool(name))
    page = getattr(win, "browse_empty", None)       # what stood here while nothing was open
    if page is not None:
        page.leave()


def _show_number(win, number):
    """The system number of what is open. A My Library file's is the program's own, not shown."""
    from shared.local_sys_id import is_local_sys_id
    number = "" if not number or is_local_sys_id(number) else number
    win.browse_sys_lbl.setText(number)
    win.browse_sys_lbl.setVisible(bool(number))


def menu_button(icon, tip, fill, *, label=False):
    """A flat icon button whose menu *fill* writes each time it opens. *label*: *tip* beside its icon,
    or another text."""
    button = flat(QToolButton(), icon, tip=tip)
    if label:
        set_icon(button, icon, label=True)
        button.setText(tip if label is True else label)
        button.setToolButtonStyle(Qt.ToolButtonStyle.ToolButtonTextBesideIcon)
    menu = QMenu(button)
    menu.aboutToShow.connect(lambda: (menu.clear(), fill(menu)))
    button.setMenu(menu)
    button.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
    return button


def fill_copy_menu(win, menu):
    """The shelfmark, the system number and the FL number of the page on screen, each copied by a
    press: the one place the FL number is shown."""
    shelfmark = win.browse_shelf_input.text().strip()
    sid = win.browse_sys_input.text().strip()
    if win.meta_mgr and sid:
        catalogued, _title = win.meta_mgr.get_meta_for_id(sid)
        shelfmark = catalogued if catalogued and catalogued != "Unknown" else shelfmark
    for label, value in ((tr("Shelfmark:"), shelfmark), (tr("System ID:"), win.browse_sys_lbl.full_text),
                         (tr("FL:"), win.browse_fl_input.text().strip())):
        if value:
            action = menu.addAction(f"{label} \u2066{value}\u2069".replace("&", "&&"))
            action.triggered.connect(lambda _checked=False, text=value: _copy(win, text))


def _copy(win, text):
    QApplication.clipboard().setText(text)
    win.statusBar().showMessage(f"{tr('Copied')}: \u2066{text}\u2069", 5000)


def recent_entries(win, left_out):
    """``(label, sys_id, item_id)`` of the manuscripts opened last, but those *left_out* (``left_out(sys_id)``)."""
    entries = []
    for label, item_id in win._go_to_recent_items(limit=RECENT_READ):
        sid = (win.lists_mgr.get_item(item_id) or {}).get("sys_id")
        if sid and not left_out(sid):
            entries.append((label, sid, item_id))
    return entries[:RECENT_SHOWN]


def fill_with_recent(menu, entries, chosen, whole_list):
    """*entries* (``recent_entries``) in *menu*, a press giving ``chosen(sys_id, item_id)``, and the way to
    the whole list."""
    for label, sid, item_id in entries:
        action = menu.addAction(label.replace("&", "&&"))
        action.triggered.connect(lambda _checked=False, one=sid, item=item_id: chosen(one, item))
    if not entries:
        menu.addAction(tr("The manuscripts you open will be listed here.")).setEnabled(False)
        return
    menu.addSeparator()
    menu.addAction(tr("The whole list")).triggered.connect(lambda _checked=False: whole_list())


def fill_recent_menu(win, menu):
    """The manuscripts opened last, without the one that is open, and the way to the whole list: the
    website's clock."""
    open_now = getattr(win, "current_browse_sid", None)
    fill_with_recent(menu, recent_entries(win, lambda sid: sid == open_now),
                     lambda _sid, item: win._open_recent_item(item), lambda: _whole_list(win))


def _whole_list(win):
    win._set_active_tab(win.lists_tab)
    win._select_recent_list()


def go_target(text, has_shelfmark=None):
    """``(kind, value)`` of what was typed in the card's box, None for nothing: Go to's reading
    (``shared/quick_open.py``), but Browse has no text search, so what is not a number is a
    shelfmark, and digits alone that name no manuscript are an FL number."""
    target = quick_open_target(text, has_shelfmark)
    if target is None or target[0] != "search":
        return target
    typed = target[1]
    if typed.isascii() and typed.isdigit() and len(typed) >= FL_DIGITS:
        return "fl", f"FL{typed}"
    return "shelfmark", typed


def when_catalogue_read(win, then) -> bool:
    """*then*, called once libraries.csv has been read, while it is being read (the first seconds after
    the program starts); False, and no call, when it was read already or no reading is under way."""
    meta = getattr(win, "meta_mgr", None)
    read, pending = getattr(meta, "catalogue_loaded", None), getattr(meta, "catalogue_pending", None)
    if read is None or pending is None or read() or not pending():
        return False
    timer = QTimer(win.browse_go_box)

    def look():
        if read() or not pending():
            timer.stop()
            timer.deleteLater()
            then()
    timer.timeout.connect(look)
    timer.start(CATALOGUE_LOOK_MS)
    return True


def _wait_for_catalogue(win) -> bool:
    """A shelfmark typed before the catalogue is read opens when it is, if it is still in the box and
    Browse in front: looked for at once, it would not be found."""
    typed = win.browse_go_box.text()
    if getattr(win, "_browse_go_waits", None) == typed:
        return True

    def say(waits):
        win._browse_go_waits = waits
        page = getattr(win, "browse_empty", None)
        if page is not None and not page.isHidden():
            page.refresh()

    def again():
        say(None)
        if win.browse_go_box.text() == typed and win.browse_go_box.isVisible():
            go(win)
    if not when_catalogue_read(win, again):
        return False
    say(typed)
    return True


def open_random_fragment(win):
    """Pick from the same catalogue as the website, keeping the usual unsaved edit prompt."""
    if not win.searcher or not win.meta_mgr or not win.meta_mgr.csv_bank or not edit_mode.leave_browse(win):
        return
    win._browse_open_field("sys_id", random.choice(list(win.meta_mgr.csv_bank)))


def go(win):
    """Open what the box names. It is emptied once a manuscript opened, and keeps what was not found."""
    target = go_target(win.browse_go_box.text(), win._catalogue_has_shelfmark)
    if target is None:
        win.browse_go_box.setFocus(Qt.FocusReason.OtherFocusReason)
        return
    if target[0] == "shelfmark" and (
            _wait_for_catalogue(win) or shelfmark_lookup.ask(win, win.browse_go_box, lambda: go(win), target[1])):
        return
    # The question about an unsaved edit comes first: "Keep editing" leaves the page as it is.
    if not win.searcher or not edit_mode.leave_browse(win):
        return
    win._browse_open_field(*target)
    if getattr(win, "current_browse_sid", None):
        win.browse_go_box.clear()
        # Out of the box: there Ctrl+Shift+arrow, the next manuscript's key, selects a word.
        win.browse_text.setFocus(Qt.FocusReason.OtherFocusReason)
    else:
        win.browse_go_box.setFocus(Qt.FocusReason.OtherFocusReason)
        win.browse_go_box.selectAll()


# -- the page bar -------------------------------------------------------------------------------

class AllPagesButton(QPushButton):
    """"All pages", with ``page`` beside it for "Page": one of the two is on, both are enabled or
    neither. Its checked state is View All's, whoever sets it, with its signals on or off."""

    def __init__(self):
        super().__init__(tr("All pages"))
        self.page = QPushButton(tr("Page"))
        for button in (self, self.page):
            button.setCheckable(True)
            flat(button)
        self.page.setChecked(True)
        self.toggled.connect(lambda _on: self._sync())
        self.page.clicked.connect(self._page_pressed)

    def _sync(self):
        self.page.setChecked(not self.isChecked())

    def _page_pressed(self):
        if self.isChecked():
            self.click()
        self._sync()                        # it was on already, or an unsaved edit kept all the pages

    def checkStateSet(self):  # noqa: N802 - Qt API: also when set with the signals off
        super().checkStateSet()
        self._sync()

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.EnabledChange:
            self.page.setEnabled(self.isEnabled())


def page_bar(win):
    he = CURRENT_LANG == "he"
    for button, icon, tip in ((win.btn_b_prev, "chevron_right" if he else "chevron_left", tr("Previous image")),
                              (win.btn_b_next, "chevron_left" if he else "chevron_right", tr("Next image"))):
        flat(button, icon, tip=tip, name=tip, side=ARROW_SIDE)
    flat(win.btn_b_cite, "format_quote")
    win.btn_b_print = menu_button("print", tr("Print / Save as PDF"), lambda menu: _fill_print_menu(win, menu),
                                  label=tr("Print"))
    for button in (win.btn_b_lookalikes, win.btn_b_find_joins, win.btn_b_add_to_puzzle,
                   win.browse_open_file_btn, win.browse_open_file_location_btn,
                   win.btn_b_toggle_text, win.btn_b_ext_info, win.btn_b_toggle_img):
        flat(button)
    joins = Group(win.btn_b_joins, win.btn_b_find_joins, win.btn_b_lookalikes, win.btn_b_add_to_puzzle)
    show = QuietLabel(tr("Show:"), whole=True)
    win.browse_nav_row = row = line(
        flow_group(win.btn_b_prev, win.lbl_browse_folio, win.combo_browse_page, win.lbl_browse_page_count,
                   win.btn_b_next, spacing=2),
        win.combo_browse_volume,
        flow_group(show,
                   Switch(win.btn_b_toggle_text, win.btn_b_ext_info, win.btn_b_toggle_img)),
        Switch(win.btn_b_all.page, win.btn_b_all, win.btn_b_desk),
        Group(win.btn_b_cite, win.btn_b_print, gap=0),
        Group(win.browse_open_file_btn, win.browse_open_file_location_btn,
              watch=(win.browse_open_file_btn, win.browse_open_file_location_btn)),
        after=(joins,), ruled=(joins,),
        steps=(words(win.btn_b_joins, win.btn_b_find_joins, win.btn_b_lookalikes, win.btn_b_add_to_puzzle),
               words(win.btn_b_cite, win.btn_b_print),
               (Room(show), *words(win.btn_b_toggle_text, win.btn_b_ext_info, win.btn_b_toggle_img)),
               (Room(win.lbl_browse_page_count),)))        # the list of the pages shows them
    bar = Panel(row)
    chain_layouts(bar.layout())
    return bar


def _fill_print_menu(win, menu):
    from desktop import print_page          # it reads All pages, which is drawn with these bars' parts
    print_page.fill_menu(win, menu)


def show_local_file(win, shown):
    """A My Library file is open (*shown*), or a manuscript is again. A file has no folios, volumes or
    records: the page list and what was known of the last manuscript are hidden. A manuscript's own
    come back as they arrive."""
    win.combo_browse_page.setVisible(not shown)
    win.btn_b_ext_info.setVisible(not shown)
    win.browse_info.away(win.browse_info.FILE, shown)
    if shown:
        for widget in (win.lbl_browse_folio, win.combo_browse_volume, win.btn_b_pgp):
            widget.setVisible(False)
        show_joins(win.btn_b_joins)


def show_joins(button, count=0):
    """Joins: outlined, with their number, when the manuscript has *count* joined fragments (itself
    one of them); flat when it has none."""
    button.setText(f"{tr('Joins')} ({count})" if count else tr("Joins"))
    theme.set_marked(button, bool(count), flat=True)


# -- the text's head ----------------------------------------------------------------------------

class FindBox(QLineEdit):
    """The find box. It may be away behind its icon (``Finder``): asked for the keyboard (Ctrl+F), it comes first."""

    asked = pyqtSignal()

    def setFocus(self, *reason):  # noqa: N802 - Qt API
        self.asked.emit()
        super().setFocus(*reason)

    def sizeHint(self):  # noqa: N802 - Qt API
        hint = super().sizeHint()
        hint.setWidth(round(FIND_WIDTH * theme.text_grown()))
        return hint


class Finder(QWidget):
    """Find in the text: its icon, and once that is pressed its box, which stays while something is typed in it or it has
    the keyboard. *held* open, there is the box alone (a narrow pane's second row)."""

    #: How long the box waits before it goes, in milliseconds: a press beside it is over by then.
    WAITS = 300
    changed = pyqtSignal()                      # it opened or closed: the bar may now be one row, or two

    def __init__(self, box, nav):
        super().__init__()
        self.box, self.nav, self.open, self._held = box, nav, bool(box.text()), False
        self.button = flat(QPushButton(), "search", tip=f"{tr('Find in the text')} (Ctrl+F)", name=tr("Find in the text"))
        self.button.clicked.connect(lambda: box.setFocus(Qt.FocusReason.OtherFocusReason))
        box.setPlaceholderText(tr("Find"))
        self._glass = box.addAction(drawn_icon("search", box), QLineEdit.ActionPosition.LeadingPosition)
        for glass in box.findChildren(QToolButton):
            glass.setAccessibleName(tr("Find in the text"))
        box.asked.connect(lambda: self._set(True))
        box.textChanged.connect(lambda text: self._set(self.open or bool(text)))
        self._going = QTimer(self, singleShot=True)
        self._going.timeout.connect(self._leave)
        box.installEventFilter(self)
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(4)
        row.addWidget(self.button)
        row.addWidget(box, 1)
        row.addWidget(nav)
        self._show()

    def _set(self, is_open: bool) -> None:
        was, self.open = self.open, is_open
        self._show()
        if was != is_open:
            self.changed.emit()

    def hold(self, held: bool) -> None:
        if held != self._held:
            self._held = held
            self._show()

    def _show(self) -> None:
        shown = self.open or self._held
        for widget, seen in ((self.button, not shown), (self.box, shown), (self.nav, shown and bool(self.box.text()))):
            if widget.isHidden() == seen:
                widget.setVisible(seen)

    def width_of(self, is_open: bool) -> int:
        if not is_open:
            return self.button.sizeHint().width()
        return self.box.sizeHint().width() + (self.nav.sizeHint().width() + 4 if self.box.text() else 0)

    def _leave(self) -> None:
        if not self.box.text() and not self.box.hasFocus():
            self._set(False)

    def eventFilter(self, box, event):  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.FocusOut:
            self._going.start(self.WAITS)
        return False


class TextHead(QWidget):
    """The bar over the text. One row: what the text shows (*toggles*, over the line numbers), its version and edits
    (*lead*), and at the far end Find and the letters' size (*tail*). Where that is too narrow, two: the version and the
    edits, and under them the rest, the find box open."""

    _TOP, _UNDER = 2, 6                         # the text begins where the image does

    def __init__(self, numbers, lead, tail, finder):
        super().__init__()
        self.toggles, self.lead, self.tail, self.finder = QWidget(), lead, tail, finder
        self._numbers = numbers
        row = QHBoxLayout(self.toggles)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(2)
        row.addWidget(numbers)
        for part in (lead, tail, self.toggles):
            part.setParent(self)
        policy = QSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Preferred)
        policy.setHeightForWidth(True)
        self.setSizePolicy(policy)
        finder.changed.connect(self._again)
        self._rule = None                       # between the toggles and the version, on one row
        self._first = CURRENT_LANG == "he"      # the toggles: the line numbers are on the right in both languages
        self._chain()

    def add_toggle(self, button) -> None:
        """*button*, as its icon, on the inner side of "#", which stays over the line numbers it shows."""
        row = self.toggles.layout()
        at = row.indexOf(self._numbers)
        row.insertWidget(at + 1 if self._first else at, flat(button))
        Words(button).put(True)
        self._chain()

    def _chain(self) -> None:
        """Tab goes along the head as it is read: the toggles first in Hebrew, last in English."""
        parts = (self.toggles, self.lead, self.tail) if self._first else (self.lead, self.tail, self.toggles)
        chain_tab_order([widget for part in parts for widget in widgets_in_layout_order(part.layout())])

    def _tail_width(self, is_open: bool) -> int:
        return self.tail.wanted() - self.finder.sizeHint().width() + self.finder.width_of(is_open)

    def _one_row(self) -> int:
        """The width everything on one row asks for."""
        lead = self.lead.wanted()
        return self.toggles.sizeHint().width() + GROUP_GAP + (lead + GROUP_GAP if lead else 0) + self._tail_width(self.finder.open)

    def _plan(self, width: int):
        """Whether it is one row at *width*; where each part stands (left to right); and the height."""
        toggles, lead = self.toggles.sizeHint(), self.lead.wanted()
        one = not lead or self._one_row() <= width
        rest = max(0, width - toggles.width() - GROUP_GAP)
        far = min(rest, self._tail_width(self.finder.open)) if one else rest
        after = self.tail.sizeHint().height() if one and lead else self.tail.heightForWidth(far)
        near = max(0, rest - far - GROUP_GAP) if one else width
        over = self.lead.heightForWidth(near) if lead else 0
        top, high = self._TOP, max(toggles.height(), after, over if one else 0)
        places = []
        if not one:
            places.append((self.lead, QRect(0, top, width, over)))
            top += over + LINE_GAP
        elif lead:
            left = toggles.width() + GROUP_GAP if self._first else 0
            places.append((self.lead, QRect(left, top + (high - over) // 2, near, over)))
        at = 0 if self._first else width - toggles.width()
        wrapped = after >= 2 * toggles.height()                    # then level with its last row
        places.append((self.toggles, QRect(at, top + (high - toggles.height()) // (1 if wrapped else 2), toggles.width(),
                                           toggles.height())))
        at = width - far if self._first else width - toggles.width() - GROUP_GAP - far
        places.append((self.tail, QRect(at, top + (high - after) // 2, far, after)))
        return one, places, top + high + self._UNDER

    def _place(self) -> None:
        one, places, _height = self._plan(self.width())
        self.finder.hold(not one)
        for part, rect in places:
            part.setGeometry(rect.translated(self.width() - rect.left() - rect.right() - 1, 0) if self.isRightToLeft() else rect)
        self._rule = one and len(places) == 3
        self.update()

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._place()

    def event(self, event):
        done = super().event(event)
        if event.type() in (QEvent.Type.LayoutRequest, QEvent.Type.LayoutDirectionChange):
            self._again()
        return done

    def _again(self) -> None:
        self.updateGeometry()                   # its height follows its parts'
        self._place()

    def hasHeightForWidth(self):  # noqa: N802 - Qt API
        return True

    def heightForWidth(self, width):  # noqa: N802 - Qt API
        return self._plan(width)[2]

    def sizeHint(self):  # noqa: N802 - Qt API
        width = self._one_row()
        return QSize(width, self._plan(width)[2])

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        width = max(self.lead.minimumSizeHint().width(),
                    self.toggles.sizeHint().width() + GROUP_GAP + self.tail.minimumSizeHint().width())
        return QSize(width, self.toggles.sizeHint().height() + self._TOP + self._UNDER)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        if self._rule:
            box, before = self.toggles.geometry(), self._first == self.isRightToLeft()
            x = box.left() - GROUP_GAP // 2 if before else box.right() + GROUP_GAP // 2
            draw_rules(self, [(x, box.top() + 4, box.bottom() - 4)])


def head_over_text(numbers, version, edit, *, always, finder, size) -> TextHead:
    """The head of a text, Browse's and the Manuscript Viewer's: *numbers* ("#"), its *version*, what is done
    with it (*edit*, of which *always* are icons alone), *finder*, and what sets the letters' *size*."""
    size = Group(*size, gap=0)
    tail = Line(ruled=(size,))
    tail.flow.addWidget(finder, 1)
    tail.add_widget(size)
    return TextHead(numbers, line(version, edit, ruled=(edit,), always=always), tail, finder)


def text_head(win):
    for button in (win.btn_b_edit, win.btn_b_comment, win.btn_b_view_corrections, win.btn_b_line_numbers,
                   win.btn_b_text_smaller, win.btn_b_text_larger):
        flat(button)
    win.browse_version_combo.setAccessibleName(tr("Version"))
    version = Yielding(win.browse_version_combo, win.btn_b_marks_legend, whole=False)
    edit = Group(win.btn_b_edit, win.btn_b_comment, win.btn_b_view_corrections, win.btn_b_view_comments)
    win.browse_page_parts = [version, edit]         # one page's own: not in sight on the Reading Desk
    win._browse_desk_images = desk_images(win)
    # The count and the arrows between the matches come with something to find.
    win.browse_finder = finder = Finder(win.browse_find_input, win.browse_find_nav)
    win.browse_text_head = head_over_text(
        win.btn_b_line_numbers, version, edit, always=(
            Words(win.btn_b_edit, keep=lambda: getattr(win, "browse_edit_mode", False)),    # "Exit Edit" says so
            *words(win.btn_b_comment, win.btn_b_view_corrections)),
        finder=finder, size=(win.btn_b_text_smaller, win.btn_b_text_larger, win._browse_desk_images.show))
    return win.browse_text_head


def beside_line_numbers(win, button):
    """*button* beside Browse's "#" (``TextHead.add_toggle``)."""
    win.browse_text_head.add_toggle(button)


class desk_images(QObject):  # noqa: N801 - called as a function
    """The way back to the Reading Desk's images, in the text's head, while they are hidden: they have a Hide
    Image of their own, and the page bar, whose Image button shows and hides Browse's, is not in sight."""

    _pane = None                             # so once Python's collector has emptied it, before its widgets go

    def __init__(self, win):
        super().__init__(win.btn_b_toggle_img)
        self.show = flat(QPushButton(), "image", tip=tr("Show Image"))
        self.show.clicked.connect(win.btn_b_toggle_img.click)
        self.show.setVisible(False)

    def beside(self, pane=None):
        """*pane* is the desk's images; None: the desk is left."""
        self._pane = pane
        if pane is not None:
            pane.installEventFilter(self)
        self._sync()

    def _sync(self):
        self.show.setVisible(self._pane is not None and self._pane.isHidden())

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if watched is self._pane and event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            self._sync()
        return False
