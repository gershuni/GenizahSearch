# -*- coding: utf-8 -*-
"""Browse's bars: four lines over the text, each beside what it acts on.

Browse had eight rows of framed buttons over a page (two of fields, two of record buttons, the page
row, the community row, the find row and the image's), all with the same weight, and its first line of
text 279 px down in a window 1,280 px wide. Now:

* **the manuscript's card** (``manuscript_card``): what is open -- its shelfmark between the arrows to
  the manuscripts beside it, its library, its number, its title and its place on the shelf -- and what
  is done with the whole manuscript. At its far end, the way to another one: one box that takes a
  shelfmark, a system number or an FL number, what was viewed lately, the shelf and the lists;
* **the page bar** (``page_bar``): which page, one, all or the Reading Desk, a citation of it; at the far end, what is
  known about it (catalogue records, bibliography, measurements, look-alikes) and its joins;
* **the text's head** (``text_head``), in the text's pane: its version, Edit and the comments; at the
  far end Find and the size of the letters; "#" over the line numbers it shows;
* the image's own bar is the image viewer's (``desktop/viewers.py``); ``image_toggle`` puts Hide Image
  there.

With nothing open, the first line alone is shown, over a page that says how to start
(``desktop/browse_idle.py``).

While the Reading Desk is open its bar (``desktop/reading_desk_bar.py``) takes the place of the first
two, and the text's head keeps what the desk uses (``browse_page_parts``).

Every control is in sight, none in a "More" menu: a line that is too narrow wraps whole groups
(``Group``). A frame is left to the fields, the lists, Go, what is on, and Joins when there are some;
the other buttons are flat (``theme.FLAT_ROLE``). A thin line parts the page's own controls from what
is known about the manuscript, and that from its joins (``Line``).

The window keeps three hidden fields as Browse's address (``browse_sys_input``,
``browse_shelf_input``, ``browse_fl_input``): every way of opening a manuscript writes them and
``browse_load`` reads them. The box is only typed in (``go``); the card shows the system number and
``Copy`` lists all three (``fill_copy_menu``).

The functions take the main window, whose methods and buttons they place.
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QObject, QRectF, QTimer, Qt
from PyQt6.QtGui import QColor, QPainter, QPalette, QPen
from PyQt6.QtWidgets import (
    QApplication, QHBoxLayout, QLabel, QLineEdit, QMenu, QPushButton, QSizePolicy, QToolButton, QVBoxLayout, QWidget,
)

from desktop import edit_mode, theme
from desktop.ui_widgets import ElidingLabel
from desktop.widgets import FittedLabel, grow_with_text
from desktop.widgets.flow_layout import FlowWidget, flow_group
from desktop.widgets.icons import set_icon
from desktop.widgets.list_switch import Switch
from desktop.widgets.tab_order import chain_layouts
from genizah_core import CURRENT_LANG, tr
from shared.quick_open import quick_open_target

#: How many manuscripts the clock's menu shows, as the website's.
RECENT_SHOWN = 8
#: And how many it chooses them from: those open now, or on the desk, are left out.
RECENT_READ = 60
#: The room between two groups on a line, and between a line's lines.
GROUP_GAP, LINE_GAP = 12, 3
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


class Group(FlowWidget):
    """Controls that wrap together, onto the next line as one; in a line narrower than all of them,
    among themselves. Hidden while every one of its controls is (*watch*: every one of these), so it
    leaves no gap."""

    def __init__(self, *widgets, gap=2, watch=()):
        super().__init__(margin=0, h_spacing=gap, v_spacing=LINE_GAP)
        self._watched = ()
        for widget in widgets:
            self.add_widget(widget)
        self.watch(*watch)

    def watch(self, *widgets):
        """Hidden, from now on, while every one of *widgets* is."""
        self._watched = widgets
        for widget in widgets:
            widget.installEventFilter(self)
        if widgets and not self._any_shown():
            self.setVisible(False)          # told so: a new widget is only hidden until it is placed

    def _any_shown(self):
        return any(not widget.isHidden() for widget in self._watched)

    def _sync(self):
        shown = self._any_shown()
        if self.isHidden() == shown:
            self.setVisible(shown)

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            self._sync()
        return super().eventFilter(watched, event)


class About(FlowWidget):
    """What is said of the manuscript, beside its tools: it gives way to them down to some 40
    letters, then they take the next line."""

    LEAST = 40

    def __init__(self, *widgets):
        super().__init__(margin=0, h_spacing=GROUP_GAP, v_spacing=0)
        for widget in widgets:
            self.add_widget(widget)

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        least = super().minimumSizeHint()
        room = min(self.sizeHint().width(), self.LEAST * self.fontMetrics().averageCharWidth())
        least.setWidth(max(least.width(), room))
        return least


class Line(FlowWidget):
    """A line of groups, with a thin upright line before each of *ruled* that has a group before it on
    its line of the window."""

    def __init__(self, ruled=()):
        super().__init__(margin=0, h_spacing=GROUP_GAP, v_spacing=LINE_GAP)
        self._ruled = tuple(ruled)

    def rules(self):
        """Where the upright lines stand: (x, top, bottom) of each."""
        rtl, places = self.isRightToLeft(), []
        shown = [item.widget().geometry() for item in map(self.flow.itemAt, range(self.flow.count()))
                 if item.widget() is not None and not item.widget().isHidden()]
        for group in self._ruled:
            box = group.geometry()
            if group.isHidden() or not any(
                    other.top() <= box.bottom() and other.bottom() >= box.top()
                    and (other.left() > box.right() if rtl else other.right() < box.left()) for other in shown):
                continue
            x = box.right() + GROUP_GAP // 2 if rtl else box.left() - GROUP_GAP // 2
            places.append((x, box.top() + 4, box.bottom() - 4))
        return places

    def event(self, event):
        if event.type() == QEvent.Type.LayoutRequest:       # a group came, went or changed its width
            self.update()
        return super().event(event)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        painter = QPainter(self)
        painter.setPen(QPen(QColor(theme.shades(theme.is_dark(self.palette())).disabled_border)))
        for x, top, bottom in self.rules():
            painter.drawLine(x, top, x, bottom)
        painter.end()


def line(*before, after=(), ruled=()):
    """One line of groups, *after* at its far end; what does not fit goes to the next line. *ruled*:
    the groups with a thin line before them."""
    row = Line(ruled)
    for group in before:
        row.flow.addWidget(group, 1 if isinstance(group, About) else 0)
    if after:
        if not any(isinstance(group, About) for group in before):
            row.flow.addStretch()
        for group in after:
            row.add_widget(group)
    return row


def _tinted(widget):
    """*widget*'s text in the muted colour of the window's own scheme."""
    tone = QColor(theme.shades(theme.is_dark(QApplication.palette())).muted_text)
    palette = widget.palette()
    if palette.color(QPalette.ColorRole.WindowText) != tone:
        palette.setColor(QPalette.ColorRole.WindowText, tone)
        widget.setPalette(palette)


class _ArrowKeysToTheWindow(QObject):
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
        if event.type() == QEvent.Type.ApplicationPaletteChange:
            _tinted(self)


# -- the manuscript's card ----------------------------------------------------------------------

def manuscript_card(win):
    """The card. The window's own labels and buttons are placed; what only the card has is made here."""
    he = CURRENT_LANG == "he"
    for button, icon in ((win.btn_prev_ms, "skip_next" if he else "skip_previous"),
                         (win.btn_next_ms, "skip_previous" if he else "skip_next")):
        flat(button, icon, side=ARROW_SIDE)
    for button, icon in ((win.btn_browse_shelf, None), (win.btn_browse_by_list, "tool:lists"),
                         (win.btn_b_ext_info, None), (win.btn_find_parallels, None), (win.btn_b_catalog, None),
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
    box.installEventFilter(_ArrowKeysToTheWindow(box))
    box.setPlaceholderText(tr("For example T-S 12.123"))
    box.setAccessibleName(tr("Go to"))
    box.setToolTip(f"{tr('Shelfmark')}, {tr('System ID')}, {tr('FL')}")
    grow_with_text(box, GO_WIDTH)
    box.returnPressed.connect(lambda: go(win))
    win.btn_browse_recent = menu_button("history", tr("Recently Viewed"), lambda menu: fill_recent_menu(win, menu))

    win.browse_name_row = flow_group(win.btn_prev_ms, win.browse_name_lbl, win.btn_next_ms)
    named = flow_group(win.browse_library_lbl, win.browse_sys_lbl, win.btn_b_copy_ids, spacing=6)
    win.browse_named = named
    # In Hebrew the box and its label read from the right, "?" in the corner however the line wraps.
    win.browse_row1 = first = line(
        win.browse_name_row, named,
        after=(flow_group(QLabel(f"{tr('Go to')}:"), box, win.btn_browse_go),
               Group(win.btn_browse_recent, win.btn_browse_shelf, win.btn_browse_by_list)))
    corner = QWidget()
    top = QHBoxLayout(corner)
    top.setContentsMargins(0, 0, 0, 0)
    top.setSpacing(GROUP_GAP)
    top.addWidget(first, 1)
    top.addWidget(win.browse_help_btn, 0, Qt.AlignmentFlag.AlignTop)

    sites = (win.btn_b_catalog, win.btn_b_pgp, win.btn_b_open_web, win.btn_b_external_link)
    win.browse_row2 = second = line(
        About(win.browse_info_lbl, win.browse_shelf_place),
        after=(Group(win.btn_b_ext_info, win.btn_find_parallels, win.local_filter_btn_parallels,
                     win.local_filter_inactive_lbl_parallels),
               Group(QuietLabel(tr("Open in:"), whole=True), *sites, watch=sites),
               Group(win.btn_browse_add_to_list, win.btn_b_save, win.btn_b_copy_web, win.btn_b_translations, gap=0)))
    card = Panel(corner, second, win.browse_found_view, win.txt_b_extended_info, card=True)
    win.browse_name_row.setVisible(False)            # nothing is open yet
    named.setVisible(False)
    if he:
        win.browse_name_lbl.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
    chain_layouts(card.layout())
    return card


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


def go(win):
    """Open what the box names. It is emptied once a manuscript opened, and keeps what was not found."""
    target = go_target(win.browse_go_box.text(), win._catalogue_has_shelfmark)
    if target is None:
        win.browse_go_box.setFocus(Qt.FocusReason.OtherFocusReason)
        return
    if target[0] == "shelfmark" and _wait_for_catalogue(win):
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
    for button in (win.btn_b_catalog_records, win.btn_b_bibliography_fjms, win.btn_b_bibliography_nli,
                   win.btn_b_measurements, win.btn_b_lookalikes, win.btn_b_find_joins, win.btn_b_add_to_puzzle,
                   win.browse_open_file_btn, win.browse_open_file_location_btn):
        flat(button)
    bibliography = Group(QuietLabel(f"{tr('Bibliography')}:", whole=True), win.btn_b_bibliography_fjms, win.btn_b_bibliography_nli,
                         watch=(win.btn_b_bibliography_fjms, win.btn_b_bibliography_nli))
    known = Group(win.btn_b_catalog_records, bibliography, win.btn_b_measurements, win.btn_b_lookalikes,
                  watch=(win.btn_b_catalog_records, bibliography, win.btn_b_measurements, win.btn_b_lookalikes))
    joins = Group(win.btn_b_joins, win.btn_b_find_joins, win.btn_b_add_to_puzzle)
    win.browse_nav_row = row = line(
        flow_group(win.btn_b_prev, win.lbl_browse_folio, win.combo_browse_page, win.lbl_browse_page_count,
                   win.btn_b_next, spacing=2),
        win.combo_browse_volume,
        Switch(win.btn_b_all.page, win.btn_b_all, win.btn_b_desk),
        Group(win.btn_b_cite, win.btn_b_print, gap=0),
        Group(win.browse_open_file_btn, win.browse_open_file_location_btn,
              watch=(win.browse_open_file_btn, win.browse_open_file_location_btn)),
        after=(known, joins), ruled=(known, joins))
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
    if shown:
        for widget in (win.lbl_browse_folio, win.combo_browse_volume, win.btn_b_catalog_records,
                       win.btn_b_bibliography_fjms, win.btn_b_bibliography_nli, win.btn_b_measurements,
                       win.btn_b_ext_info, win.txt_b_extended_info, win.btn_b_pgp):
            widget.setVisible(False)
        show_joins(win.btn_b_joins)


def show_joins(button, count=0):
    """Joins: outlined, with their number, when the manuscript has *count* joined fragments (itself
    one of them); flat when it has none."""
    button.setText(f"{tr('Joins')} ({count})" if count else tr("Joins"))
    theme.set_marked(button, bool(count), flat=True)


# -- the text's head ----------------------------------------------------------------------------

class FindBox(QLineEdit):
    """The find box: as wide as its greatest width where its line has the room, narrower beside
    "Find:" where it has not (a narrow window at the largest text)."""

    def sizeHint(self):  # noqa: N802 - Qt API
        hint = super().sizeHint()
        if self.maximumWidth() < 16777215:              # QWIDGETSIZE_MAX: no greatest width
            hint.setWidth(self.maximumWidth())
        return hint


def text_head(win):
    for button in (win.btn_b_edit, win.btn_b_comment, win.btn_b_view_corrections, win.btn_b_line_numbers,
                   win.btn_b_text_smaller, win.btn_b_text_larger, win.btn_b_toggle_img):
        flat(button)
    grow_with_text(win.browse_find_input, FIND_WIDTH, greatest=True)
    # The count and the arrows between the matches come with something to find.
    win.browse_find_nav.setVisible(bool(win.browse_find_input.text()))
    win.browse_find_input.textChanged.connect(lambda text: win.browse_find_nav.setVisible(bool(text)))
    # In the narrowest pane at the largest text the label gives way, not the version's name.
    label = FittedLabel(tr("Version:"))
    label.setSizePolicy(QSizePolicy.Policy.Maximum, QSizePolicy.Policy.Preferred)
    version = flow_group(label, win.browse_version_combo, win.btn_b_marks_legend)
    edit = Group(win.btn_b_edit, win.btn_b_comment, win.btn_b_view_corrections, win.btn_b_view_comments)
    win.browse_page_parts = [version, edit]         # one page's own: not in sight on the Reading Desk
    win.browse_text_head = head = line(
        version, edit,
        after=(Group(flow_group(QLabel(tr("Find:")), win.browse_find_input), win.browse_find_nav,
                     Group(win.btn_b_text_smaller, win.btn_b_text_larger, win.btn_b_toggle_img, gap=0), gap=4),))
    # "#" over the line numbers it shows, which are on the right in both languages: outside the line
    # that wraps, level with its last row.
    bar = QWidget()
    row = QHBoxLayout(bar)
    row.setContentsMargins(0, 2, 0, 6)              # the text begins where the image does
    row.setSpacing(GROUP_GAP)
    row.addWidget(head, 1)
    row.insertWidget(0 if CURRENT_LANG == "he" else 1, win.btn_b_line_numbers, 0, Qt.AlignmentFlag.AlignBottom)
    chain_layouts(row)
    return bar


def beside_line_numbers(win, button):
    """*button* on the inner side of "#", which stays over the line numbers it shows."""
    row = win.btn_b_line_numbers.parentWidget().layout()
    at = row.indexOf(win.btn_b_line_numbers)
    row.insertWidget(at + 1 if CURRENT_LANG == "he" else at, flat(button), 0, Qt.AlignmentFlag.AlignBottom)
    chain_layouts(row)


class image_toggle(QObject):  # noqa: N801 - called as a function
    """Hide Image, in the image's own bar; the window's Show/Hide Image button, whose checked state is
    the image's, is shown in the text's head while there is no such bar: the image hidden, or All pages'
    images in its place. The Reading Desk's images have a Hide Image of their own (``stand_in``)."""

    def __init__(self, win, viewer):
        super().__init__(viewer)
        self.viewer, self.button, self._pane = viewer, win.btn_b_toggle_img, None
        self.hide = flat(QPushButton(), "visibility_off", tip=tr("Hide Image"))
        self.hide.clicked.connect(self.button.click)
        viewer.add_tool(self.hide)
        viewer.installEventFilter(self)
        self.button.installEventFilter(self)
        self.sync()

    def stand_in(self, pane=None):
        """*pane* is in the viewer's place, with a Hide Image of its own; None: the viewer again."""
        self._pane = pane
        if pane is not None:
            pane.installEventFilter(self)
        self.sync()

    def sync(self):
        self.hide.setEnabled(self.button.isEnabled())
        wanted = (self._pane or self.viewer).isHidden()
        if self.button.isHidden() == wanted:
            self.button.setVisible(wanted)

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent, QEvent.Type.EnabledChange):
            self.sync()
        return False
