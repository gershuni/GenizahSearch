# -*- coding: utf-8 -*-
"""The Manuscript Viewer's bars, of the same parts as Browse's (``desktop/browse_bars.py``).

The viewer had four rows of framed buttons and, for its small form, a fifth with a twin of most of them: four
ways out to a website, three to copy something, five windows of what is known about the manuscript. Now:

* **the card** (``card``): what is open, and what is done with the whole manuscript. Every website is in one
  menu, "Open in", and everything that can be copied in another;
* **the page bar** (``page_bar``): which image, which of the text, the info and the image are in sight, and the
  joins. Browse's has the same;
* **the text's head** (``text_head``), in the text's pane: Browse's (``browse_bars.TextHead``), one row, two in a
  narrow pane.

What is known about the manuscript is one pane between the text and the image (``desktop/info_pane.py``).

"Hide the toolbars" leaves one bar: the card's tools move to the page bar, which then says what is open
(``make_small``). So no button has a twin.

The functions take the dialog, whose methods they call.
"""
from __future__ import annotations

from typing import Any, Callable

from PyQt6.QtCore import QEvent, QObject, Qt, QUrl, pyqtSignal
from PyQt6.QtGui import QDesktopServices
from PyQt6.QtWidgets import QApplication, QHBoxLayout, QLabel, QMenu, QPushButton, QToolButton, QWidget

import genizah_core
from desktop import theme
from desktop.browse_bars import (
    ARROW_SIDE, GROUP_GAP, NAME_OFFSET, About, FindBox, Finder, Group, Panel, QuietLabel, Words, Yielding, flat,
    head_over_text, line, menu_button, show_joins, words,
)
from desktop.info_pane import PANE_LETTERS, InfoPane
from desktop.ui_widgets import ElidingLabel
from desktop.visual_similarity_button import label as lookalikes_label, lookalike_count
from desktop.widgets import FindNavigator, show_list_state
from desktop.widgets.flow_layout import FlowText, flow_group
from desktop.widgets.icons import set_icon
from desktop.widgets.list_switch import Switch
from desktop.widgets.tab_order import chain_layouts
from genizah_core import load_app_config, tr
from shared import codex_contents
from shared.local_sys_id import is_local_sys_id
from shared.synthetic_sys_id import is_synthetic_sys_id

#: Where it is kept whether the info was left open in the viewer.
INFO_KEY = "viewer_info_pane"
#: Beside a label whose button opens a menu.
OPENS = "\u00a0\u25be"


# -- the card -----------------------------------------------------------------------------------------

class ShownName(QWidget):
    """What is open: its shelfmark, and its library beside it. Written and read as one text,
    "library | shelfmark", as the rest of the viewer has it."""

    named = pyqtSignal(str)                  # the shelfmark, as shown

    def __init__(self) -> None:
        super().__init__()
        self._text = ""
        self.name, self.library = ElidingLabel(), QuietLabel()
        self.name.setTextFormat(Qt.TextFormat.PlainText)
        self.name.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        font = self.name.font()
        font.setBold(True)
        self.name.setFont(font)
        theme.follow_text_size(self.name, NAME_OFFSET)
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(GROUP_GAP)
        row.addWidget(self.name)
        row.addWidget(self.library)

    def text(self) -> str:
        return self._text

    def setText(self, text: str) -> None:  # noqa: N802 - Qt API
        self._text = text or ""
        library, _bar, name = self._text.rpartition(" | ")
        self.name.setText(f"\u2066{name}\u2069" if name else "")
        self.setToolTip(name)
        self.named.emit(self.name.full_text)
        self.library.setText(library)
        self.library.setVisible(bool(library))
        self.updateGeometry()

    def setToolTip(self, tip: str) -> None:  # noqa: N802 - Qt API
        self.name.setToolTip(tip)


def card(d: Any) -> QWidget:
    """What is open, and what is done with it."""
    d.lbl_shelf = ShownName()
    d.lbl_title, d.lbl_info, d.lbl_rd_printed, d.lbl_rd_compound = FlowText(), FlowText(), QLabel(), FlowText()
    d.lbl_info.setAccessibleName(tr("System ID"))
    d.lbl_rd_printed.setTextFormat(Qt.TextFormat.RichText)
    for label in (d.lbl_title, d.lbl_info):
        label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
    d.lbl_meta_loading = QuietLabel(tr("Loading..."), whole=True)
    for label in (d.lbl_meta_loading, d.lbl_rd_printed, d.lbl_rd_compound):
        label.setVisible(False)

    d.btn_search_parallels = flat(QPushButton(tr("Search for parallels")))
    set_icon(d.btn_search_parallels, "tool:parallels", emoji="\U0001F50D")
    d.btn_search_parallels.clicked.connect(d.search_for_parallels)
    d.btn_view_transcription = flat(QPushButton(tr("Open in Browse")), "auto_stories")
    d.btn_view_transcription.clicked.connect(d.open_full_transcription)
    d.btn_rd_open_in = _opens("open_in_new", tr("Open in..."), lambda menu: fill_open_menu(d, menu))
    d.btn_rd_open_in.setToolTip(tr("The manuscript on other websites"))
    d.btn_rd_copy = _opens("content_copy", tr("Copy"), lambda menu: fill_copy_menu(d, menu))
    d.btn_add_to_list = flat(QPushButton(), tip=tr("Add to List"))
    show_list_state(d.btn_add_to_list)
    d.btn_add_to_list.clicked.connect(d.add_current_to_list)
    d.btn_rd_translations = flat(QPushButton(tr("Translations")), "translate", tip=tr("Toggle translations"))
    d.btn_rd_translations.setCheckable(True)
    d.btn_rd_translations.setChecked(bool(load_app_config().get("show_translations", False)))
    d.btn_rd_translations.toggled.connect(d._rd_toggle_translations)
    # A My Library file's own two.
    d.btn_rd_open_file = flat(QPushButton(tr("Open file")), tip=tr("Open the source file in the default OS application"))
    d.btn_rd_open_file.clicked.connect(d._rd_open_local_file)
    d.btn_rd_open_file_location = flat(QPushButton(tr("Open file location")),
                                       tip=tr("Open the containing folder and select this file"))
    d.btn_rd_open_file_location.clicked.connect(d._rd_open_file_location)
    for button in (d.btn_rd_open_file, d.btn_rd_open_file_location):
        button.setVisible(False)

    d.rd_card_tools = Group(d.btn_view_transcription, d.btn_rd_open_in, d.btn_search_parallels, d.btn_rd_open_file,
                            d.btn_rd_open_file_location, d.btn_rd_copy, d.btn_add_to_list, d.btn_rd_translations)
    d.rd_card_name = flow_group(d.shelf_steps.box, d.lbl_shelf)      # the arrows along the shelf, and the name
    d.rd_card_line = line(d.rd_card_name, d.lbl_info, d.lbl_rd_printed, About(d.lbl_title, d.lbl_meta_loading),
                          after=(d.rd_card_tools,))
    made = Panel(d.rd_card_line, d.lbl_rd_compound, card=True)
    chain_layouts(made.layout())
    return made


def _opens(icon: str, name: str, fill: Callable[[QMenu], None]) -> QToolButton:
    """A button with a label that is all menu, and says so."""
    button = menu_button(icon, name, fill, label=name + OPENS)
    button.setAccessibleName(name)
    return button


def websites(d: Any) -> list:
    """[(label, what a press does)] of every website the manuscript is on, the program's own first; None is a
    line between two."""
    sid = d.current_sys_id
    out: list = [(tr("Dicta Genizah website"), d._rd_open_on_web), None]
    if sid and not is_synthetic_sys_id(sid):
        out += [(tr("Ktiv: the manuscript"), d.open_catalog), (tr("Ktiv: this image"), d.open_viewer)]
    record = d.rd_library_links
    links = record.links()
    if record.several:
        out += [(f"{record.name}: {label}", _to(url)) for label, url in links]
    else:
        out += [(tr("Library website: {name}").format(name=label), _to(url)) for label, url in links]
    if d._rd_pgp_url:
        out.append((tr("Princeton Geniza Project"), d.open_pgp_link))
    return out


def _to(url: str) -> Callable[[], None]:
    return lambda: QDesktopServices.openUrl(QUrl(url))


def _fill(menu: QMenu, entries: list) -> None:
    for entry in entries:
        if entry is None:
            menu.addSeparator()
            continue
        label, does = entry
        menu.addAction(label.replace("&", "&&")).triggered.connect(lambda _checked=False, press=does: press())


def ktiv_image(d: Any) -> str:
    """The FL number Ktiv knows the image on screen by: the one in its own list of the manuscript's images.
    (The number a page's text goes by is no longer Ktiv's, which has renumbered its images.) '' when not known."""
    sid, viewer = d.current_sys_id, d.ms_viewer
    images = (d.meta_mgr.nli_cache.get(sid) or {}).get("images_nli") or []
    at = (d.current_p_num or 1) - 1
    if viewer._ktiv_sys_id == sid and viewer.current_source == "nli" and not d.external_pane.isHidden():
        images, at = viewer.active_list or [], viewer.current_idx
    elif len(images) != d.current_total_pages:
        return ""
    return str(images[at].get("fl_id") or "") if 0 <= at < len(images) else ""


def fill_open_menu(d: Any, menu: QMenu) -> None:
    _fill(menu, websites(d))
    icon = QApplication.windowIcon()
    if not icon.isNull():
        menu.actions()[0].setIcon(icon)


def fill_copy_menu(d: Any, menu: QMenu) -> None:
    """A citation of the page, its address, and the numbers it goes by."""
    _fill(menu, [(tr("Cite this page"), d._rd_copy_page_citation), (tr("Link to this page"), d._rd_copy_web_link), None])
    file = str(d.current_fl_id or "")
    for label, value in ((tr("Shelfmark:"), d.lbl_shelf.text().rpartition(" | ")[2]), (tr("System ID:"), d.current_sys_id),
                         (tr("FL:"), f"FL{file}" if file.isdigit() else file)):
        if value:
            _fill(menu, [(f"{label} \u2066{value}\u2069", lambda text=value: QApplication.clipboard().setText(text))])


# -- the page bar -------------------------------------------------------------------------------------

def page_bar(d: Any) -> QWidget:
    he = genizah_core.CURRENT_LANG == "he"
    d.lbl_small_shelf = QuietLabel(whole=True)          # what is open, while the card is hidden
    d.rd_small_name = flow_group(d.lbl_small_shelf)
    d.rd_small_name.setVisible(False)
    d.lbl_shelf.named.connect(d.lbl_small_shelf.setText)
    d.btn_pg_prev = flat(QPushButton(), "chevron_right" if he else "chevron_left", tip=tr("Previous image"), side=ARROW_SIDE)
    d.btn_pg_prev.clicked.connect(lambda: d.load_page(offset=-1))
    d.btn_pg_next = flat(QPushButton(), "chevron_left" if he else "chevron_right", tip=tr("Next image"), side=ARROW_SIDE)
    d.btn_pg_next.clicked.connect(lambda: d.load_page(offset=1))
    d.lbl_total = QuietLabel("/ ?", whole=True)
    d.lbl_img_label = QuietLabel(whole=True)
    theme.follow_text_size(d.spin_page, 0, width=64)

    def shows(label: str, icon: str) -> QPushButton:
        button = flat(QPushButton(label), icon)
        button.setCheckable(True)
        return button
    d.btn_toggle_text, d.btn_ext_info, d.btn_toggle_image = (
        shows(tr("Text"), "description"), shows(tr("Info"), "info"), shows(tr("Image"), "image"))
    d.btn_ext_info.setToolTip(tr("What is known about the manuscript: catalogues, bibliography, measurements"))
    d.btn_toggle_text.setChecked(True)
    d.btn_toggle_image.setChecked(True)
    d.btn_toggle_image.setVisible(False)                # until there are images
    d.btn_ext_info.setChecked(bool(load_app_config().get(INFO_KEY, False)))
    d.btn_toggle_text.toggled.connect(lambda shown: d.panes.show_text(shown))
    d.btn_toggle_image.clicked.connect(d.toggle_external_viewer)
    d.btn_ext_info.toggled.connect(d.toggle_extended_info)

    d.btn_joins = QToolButton()
    set_icon(d.btn_joins, "link", label=True)
    show_known_joins(d)
    theme.follow_text_size(d.btn_joins, 0)
    d.btn_joins.setToolButtonStyle(Qt.ToolButtonStyle.ToolButtonTextBesideIcon)
    d.btn_joins.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
    d.rd_joins_menu = QMenu(d.btn_joins)
    d.rd_joins_menu.aboutToShow.connect(lambda: fill_joins_menu(d))
    d.btn_joins.setMenu(d.rd_joins_menu)
    d.rd_page_line = line(
        d.rd_small_name,
        flow_group(QuietLabel(tr("Image:"), whole=True), d.btn_pg_prev, d.spin_page, d.lbl_total, d.btn_pg_next,
                   d.lbl_img_label, spacing=2),
        flow_group(QuietLabel(tr("Show:"), whole=True), Switch(d.btn_toggle_text, d.btn_ext_info, d.btn_toggle_image)),
        after=(d.btn_joins,), ruled=(d.btn_joins,))
    made = Panel(d.rd_page_line)
    chain_layouts(made.layout())
    return made


def show_known_joins(d: Any, count: int = 0) -> None:
    """The Joins button, with the number of fragments joined to this one (itself one of them)."""
    show_joins(d.btn_joins, count)
    d.btn_joins.setAccessibleName(d.btn_joins.text())
    d.btn_joins.setText(d.btn_joins.text() + OPENS)


def fill_joins_menu(d: Any) -> None:
    """The joins that are known, and the ways to look for more."""
    d._rd_on_joins_menu_show()
    entries: list = [(f"{tr('Known joins')}\u2026", d._rd_view_joins), None, (tr("Find joins"), d._open_join_workbench)]
    alike = lookalike_count(d.current_sys_id)
    if alike:
        entries.append((lookalikes_label(alike), d._rd_search_visual_similarity))
    entries.append((tr("Add to Puzzle"), d._add_to_puzzle))
    _fill(d.rd_joins_menu, entries)


# -- the text's head ------------------------------------------------------------------------------------

def text_head(d: Any) -> QWidget:
    for button in (d.btn_rd_edit, d.btn_rd_save_draft, d.btn_rd_submit, d.btn_comment, d.btn_view_corrections,
                   d.btn_view_comments, d.btn_text_smaller, d.btn_text_larger, d.btn_rd_line_numbers):
        flat(button)
    d.find_ms_input = FindBox()
    d.find_ms_input.setAccessibleName(tr("Find in the text"))
    d.find_ms_nav = FindNavigator(d.find_ms_input)
    d.rd_version_combo.setAccessibleName(tr("Version"))
    d.rd_text_head = head_over_text(
        d.btn_rd_line_numbers, Yielding(d.rd_version_combo, d.btn_rd_marks_legend, whole=False),
        Group(d.btn_rd_edit, d.btn_rd_save_draft, d.btn_rd_submit, d.rd_edit_status, d.btn_comment,
              d.btn_view_corrections, d.btn_view_comments),
        always=(Words(d.btn_rd_edit, keep=lambda: getattr(d, "_rd_edit_mode", False)),      # "Exit Edit" says so
                *words(d.btn_comment, d.btn_view_corrections)),
        finder=Finder(d.find_ms_input, d.find_ms_nav), size=(d.btn_text_smaller, d.btn_text_larger))
    return d.rd_text_head


# -- what is in sight -------------------------------------------------------------------------------------

def offer(d: Any) -> None:
    """Another manuscript is shown: what is known about it, and the buttons that its kind has. A My Library
    file is on no website and in no catalogue."""
    sid = d.current_sys_id
    own = bool(sid) and is_local_sys_id(sid)
    d.info_pane.show_manuscript(None if own else sid)
    for button in (d.btn_rd_open_in, d.btn_rd_copy, d.btn_ext_info, d.btn_joins):
        button.setVisible(not own)
    d.lbl_info.setVisible(not own)
    d.panes.show_info(d.btn_ext_info.isChecked() and not own)


def make_small(d: Any, small: bool) -> None:
    """One bar in place of two: the card's tools, and the arrows along the shelf, in the page bar with the name of
    what is open."""
    d.header_widget.setVisible(not small)
    d.rd_small_name.setVisible(small)
    d.shelf_steps.stand_in(d.rd_small_name if small else d.rd_card_name)
    from_line, to_line = (d.rd_card_line, d.rd_page_line) if small else (d.rd_page_line, d.rd_card_line)
    if from_line.flow.indexOf(d.rd_card_tools) >= 0:
        from_line.flow.removeWidget(d.rd_card_tools)
        to_line.add_widget(d.rd_card_tools)
        d.rd_card_tools.show()


class Panes(QObject):
    """The viewer's text, info and image, side by side: one at least is in sight, the text if no other; and in a
    narrow window the info takes the image's place, until it is closed or the window is wide enough for both."""

    _d = None                                # so once Python's collector has emptied it, before its widgets go

    def __init__(self, d: Any) -> None:
        super().__init__(d.main_splitter)
        self._d, self._gave_way, self._shared = d, False, False
        for watched in (d.main_splitter, d.external_pane, d.info_pane):
            watched.installEventFilter(self)
        for at in range(3):
            d.main_splitter.setStretchFactor(at, 1)
            d.main_splitter.setCollapsible(at, False)
        if genizah_core.CURRENT_LANG == "he":       # from right to left Qt puts the text 1 px past the edge
            d.main_splitter.setContentsMargins(0, 0, 1, 0)

    def narrow(self) -> bool:
        splitter = self._d.main_splitter
        panes = 3 if self._d.btn_toggle_text.isChecked() else 2
        return splitter.width() < panes * PANE_LETTERS * splitter.fontMetrics().averageCharWidth()

    def show_text(self, shown: bool) -> None:
        d = self._d
        if not shown and d.external_pane.isHidden() and d.info_pane.isHidden():
            d.btn_toggle_text.setChecked(True)          # nothing else is in sight
            return
        if shown:
            self.fit()                                  # the image goes first: three panes would widen the window
        d.ms_widget.setVisible(shown)
        self.fit()

    def show_info(self, shown: bool) -> None:
        """The info came or went; its button says so already."""
        d = self._d
        if d.info_pane.isHidden() != shown:
            return
        d.info_pane.setVisible(shown)
        if shown:
            self.fit()
            if not self._shared:                         # later, as the reader has left the edges
                self._shared = True
                d.main_splitter.setSizes([360, 320, 320])
        elif self._gave_way:
            self._image_back()

    def fit(self) -> None:
        """The image gives its place to the info where there is no room for both, and has it back where there is."""
        d = self._d
        if d.info_pane.isHidden():
            return
        if self.narrow():
            if not d.external_pane.isHidden():
                self._gave_way = True
                d.btn_toggle_image.setChecked(False)
                d.external_pane.setVisible(False)
        elif self._gave_way:
            self._image_back()

    def _image_back(self) -> None:
        self._gave_way = False
        if not self._d.btn_toggle_image.isHidden():
            self._d.btn_toggle_image.setChecked(True)
            self._d.toggle_external_viewer(True)

    def image_asked(self) -> None:
        """The reader asked for the image: in a narrow window it takes its place back from the info."""
        if not self._d.info_pane.isHidden() and self.narrow():
            self._gave_way = False
            self._d.btn_ext_info.setChecked(False)

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        d = self._d
        if d is None:
            return False
        if watched is d.main_splitter:
            if event.type() == QEvent.Type.Resize and d.main_splitter.isVisible():
                self.fit()
        elif event.type() == QEvent.Type.HideToParent and d.external_pane.isHidden() and d.info_pane.isHidden():
            d.btn_toggle_text.setChecked(True)
        return super().eventFilter(watched, event)


def info_pane(d: Any) -> InfoPane:
    """The pane of what is known, whose links lead out of the viewer: it is closed first."""
    def follow(kind: str, value: str) -> None:
        app = d._app
        if app is None:
            return
        if not d.close():                       # an edit under way, which the reader stays with
            return
        if kind == "tag":
            app._search_by_pgp_tag(value)
        else:
            app._navigate_to_catalog_browse(**{kind: value})
    pane = InfoPane(follow=follow, compare=d._show_rd_catalog,
                    contents=lambda sys_id, record: codex_contents.ask(d.meta_mgr, sys_id, record))
    pane.setVisible(False)
    return pane

