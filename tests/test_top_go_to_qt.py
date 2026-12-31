# -*- coding: utf-8 -*-
"""Go to beside the tabs (desktop/top_go_to.py): the website's box at the top of every page.

* a field where the tab names and the row's buttons leave room for one, else a magnifying glass that opens Ctrl+G's
  window; the shelf's button beside either, and none of it cuts a tab's name;
* what is typed opens or is searched as in Ctrl+G's window, the unsaved edit and the catalogue's first seconds as in
  Browse's own box.
"""
from __future__ import annotations

import os
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import QEvent, QSize, Qt
from PyQt6.QtGui import QStandardItem, QStandardItemModel
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QHBoxLayout, QLineEdit, QPushButton, QTabBar, QTabWidget, QTextEdit, QVBoxLayout, QWidget

from desktop import theme
from desktop.widgets.overflow_row import ICON_ONLY, OverflowRow
from shared.genizah_translations import TRANSLATIONS

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
TABS = ("Search", "Parallels Search", "Browse by Shelfmark", "Browse by Identification", "Personal Lists", "Community", "My Library")


def _turns(n=4):
    for _ in range(n):
        _APP.processEvents()


class _Window(QWidget):
    """The main window's tab row, with what the box asks of the window."""

    def __init__(self, lang="en"):
        from genizah_app import GenizahGUI
        from desktop.top_go_to import TopGoTo
        super().__init__()
        cls = type(self)
        cls._CORNER_WIDTH_SHARE = .8         # these letters are twice as wide as a real font's, and so is the row
        cls._fit_corner_row = GenizahGUI._fit_corner_row
        self.opened, self.windows, self.shelves = [], [], []
        self.known, self.current_browse_sid, self.searcher, self.picked = set(), None, object(), None
        self.meta_mgr = None
        self.query_input, self.browse_text = QLineEdit(), QTextEdit()
        self.tabs = QTabWidget()
        self.tabs.setTabBar(QTabBar())
        for name in TABS:
            self.tabs.addTab(QWidget(), TRANSLATIONS[name] if lang == "he" else name)
        self.corner_menu_holder = QWidget()
        QHBoxLayout(self.corner_menu_holder).addWidget(QPushButton("\u2630"))
        self.tabs.setCornerWidget(self.corner_menu_holder, Qt.Corner.TopLeftCorner)
        self.corner_row = row = OverflowRow("More", spacing=4)
        row.setContentsMargins(5, 0, 5, 0)              # the window's
        self.top_go_to = TopGoTo(self, row)
        self.login = row.add(QPushButton("Login"), 2, short_text=None)
        self.site = QPushButton("GenizahSearch.com")
        self.site.setIcon(self.style().standardIcon(self.style().StandardPixmap.SP_ComputerIcon))
        row.add(self.site, 4, short_text=ICON_ONLY)
        self.extras = [QPushButton(symbol) for symbol in "abcd"]
        for button in self.extras:
            button.setFixedWidth(30)
            row.add(button, 3)
        row.add(QPushButton("\u2699"), -1)
        self.tabs.tabBar().setExpanding(True)
        self.tabs.tabBar().setElideMode(Qt.TextElideMode.ElideRight)
        self.tabs.setCornerWidget(row, Qt.Corner.TopRightCorner)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(0, 0, 0, 0)
        for widget in (self.tabs, self.query_input, self.browse_text):
            lay.addWidget(widget)
        if lang == "he":
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._fit_corner_row()

    def at(self, width):
        self.resize(width, 300)
        _turns()
        return self

    def names(self):
        bar = self.tabs.tabBar()
        return sum(bar.tabSizeHint(i).width() for i in range(bar.count()))

    def cut_names(self):
        bar = self.tabs.tabBar()
        return [bar.tabText(i) for i in range(bar.count()) if bar.tabRect(i).width() < bar.tabSizeHint(i).width()]

    def shown(self):
        """What the reader sees of the box: 'field', 'glass' and 'shelf', those in the row."""
        top, away = self.top_go_to, self.corner_row.overflowed()
        return [name for name in ("field", "glass", "shelf") if getattr(top, name).isVisible() and getattr(top, name) not in away]

    # what the window does with the text
    def _catalogue_has_shelfmark(self, text):
        return text in self.known

    def go_to(self, text):
        self.opened.append(text)
        self.current_browse_sid = "990001" if text in self.known else None

    def open_go_to(self):
        self.windows.append(True)

    def _browse_shelf_start(self):
        return "990009"

    def open_shelf_picker(self, start=None):
        self.shelves.append(start)
        return self.picked


@pytest.fixture
def made(monkeypatch):
    import genizah_core
    from desktop import edit_mode
    import desktop.widgets.shelfmark_tree_picker as shelf_picker
    state = SimpleNamespace(tree=object(), leaves=True, windows=[])
    monkeypatch.setattr(shelf_picker, "shelf_tree_service", lambda: state.tree)
    monkeypatch.setattr(edit_mode, "leave_browse", lambda _win: state.leaves)

    def make(lang="en"):
        monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
        win = _Window(lang)
        state.windows.append(win)
        win.at(3000).show()
        _turns()
        return win
    state.make = make
    theme.set_text_level(_APP, 0)
    yield state
    theme.set_text_level(_APP, 0)
    for win in state.windows:
        win.hide()
        win.deleteLater()
    _turns()


# ---- its place and its width ----

@pytest.mark.parametrize("lang", ["en", "he"])
def test_the_box_is_beside_the_tabs(made, lang):
    win = made.make(lang)
    top = win.top_go_to
    assert win.shown() == ["field", "shelf"]
    places = [widget.geometry().center().x() for widget in (top.field, top.shelf, win.login, win.site)]
    assert places == sorted(places, reverse=lang == "he")
    hint = "Search text or go to a shelfmark..."
    assert top.field.placeholderText() == (TRANSLATIONS[hint] if lang == "he" else hint)
    assert top.field.fontMetrics().horizontalAdvance(top.field.placeholderText()) < top.field.width() - 40     # whole


def test_the_field_gives_way_to_a_magnifying_glass_and_no_tab_name_is_cut(made):
    win = made.make()
    top, seen = win.top_go_to, []
    least = win.names() + win.corner_menu_holder.sizeHint().width() + win.corner_row.width_without(top.field, top.glass) + 34
    for width in range(least + 900, least, -7):
        win.at(width)
        seen.append((win.shown()[0], top.field.width() if top.field.isVisible() else 0, bool(win.site.text())))
        assert win.cut_names() == [] and win.corner_row.overflowed() == [], width
        assert win.shown()[-1] == "shelf"
    kinds = [kind for kind, _width, _site in seen]
    assert kinds == sorted(kinds) and set(kinds) == {"field", "glass"}                   # one change, and no going back
    fields = [width for kind, width, _site in seen if kind == "field"]
    assert fields == sorted(fields, reverse=True) and fields[0] > fields[-1] > 100       # it narrows before that
    # the website's name goes first, and is there again in a wide window (or where the glass took less room than the field)
    assert seen[0][2] and not any(site for kind, width, site in seen if kind == "field" and width < fields[0])


def test_what_is_beside_it_may_change_its_width(made):
    win = made.make()
    top = win.top_go_to
    win.at(win.names() + win.corner_menu_holder.sizeHint().width() + win.corner_row.width_without(top.field, top.glass) + 280)
    before = top.field.width()
    assert win.shown() == ["field", "shelf"]
    win.login.setText("a longer name \u25be")
    _turns()
    assert (not top.field.isVisible() or top.field.width() < before) and win.corner_row.overflowed() == [] and win.cut_names() == []
    win.login.setText("Login")
    _turns()
    assert top.field.isVisible() and top.field.width() == before


def test_a_larger_text_size_never_leaves_it_cut(made):
    win = made.make()
    for level in range(len(theme.TEXT_STEPS)):
        theme.set_text_level(_APP, level)
        _turns()
        for width in (3000, 1900, 1500):
            win.at(width)
            win._fit_corner_row()
            _turns()
            top = win.top_go_to
            if top.field.isVisible():
                assert top.field.width() >= top.field.fontMetrics().horizontalAdvance("T-S NS 298.123") + 40, (level, width)


def test_the_shelfs_button_comes_with_the_shelf(made):
    from desktop.widgets.shelf_pick_button import tree_state
    made.tree = None
    win = made.make()
    assert win.shown() == ["field"]
    made.tree = object()
    tree_state().changed.emit()
    _turns()
    assert win.shown() == ["field", "shelf"] and win.corner_row.overflowed() == []


# ---- what it does ----

def test_the_magnifying_glass_opens_the_window_of_ctrl_g(made):
    win = made.make()
    win.top_go_to.glass.click()
    assert win.windows == [True]


def test_a_shelfmark_opens_and_words_are_searched(made):
    win = made.make()
    field = win.top_go_to.field
    win.known = {"T-S 12.123"}
    QTest.keyClicks(field, "T-S 12.123")
    QTest.keyClick(field, Qt.Key.Key_Return)
    assert win.opened == ["T-S 12.123"] and field.text() == ""
    field.setText("אשר ברא")
    QTest.keyClick(field, Qt.Key.Key_Return)
    assert win.opened == ["T-S 12.123", "אשר ברא"] and field.text() == ""
    field.setText("   ")
    QTest.keyClick(field, Qt.Key.Key_Return)
    assert len(win.opened) == 2


def test_what_was_not_found_stays_in_the_field(made):
    win = made.make()
    field = win.top_go_to.field
    field.setText("990012345670205171")            # a system number that Browse does not open
    QTest.keyClick(field, Qt.Key.Key_Return)
    assert win.opened == ["990012345670205171"] and field.selectedText() == "990012345670205171"


def test_keep_editing_leaves_the_page_and_the_field_as_they_are(made):
    win = made.make()
    field = win.top_go_to.field
    win.known, made.leaves = {"T-S 12.123"}, False
    field.setText("T-S 12.123")
    QTest.keyClick(field, Qt.Key.Key_Return)
    assert win.opened == [] and field.text() == "T-S 12.123"
    field.setText("אשר ברא")                        # a search leaves Browse's page where it is
    QTest.keyClick(field, Qt.Key.Key_Return)
    assert win.opened == ["אשר ברא"]


def test_a_shelfmark_typed_before_the_catalogue_is_read_waits_for_it(made, monkeypatch):
    from desktop import browse_bars
    win, waiting, said, reading = made.make(), [], [], [True]
    win.statusBar = lambda: SimpleNamespace(showMessage=lambda text, _ms: said.append(text))
    monkeypatch.setattr(browse_bars, "when_catalogue_read", lambda _win, then: bool(reading) and (waiting.append(then) or True))
    field = win.top_go_to.field
    field.setText("MS Heb c 57")
    for _ in range(2):
        QTest.keyClick(field, Qt.Key.Key_Return)
    assert win.opened == [] and len(waiting) == 1 and field.text() == "MS Heb c 57"
    assert len(said) == 1 and "MS Heb c 57" in said[0]
    win.known = {"MS Heb c 57"}
    reading.clear()
    waiting[0]()
    assert win.opened == ["MS Heb c 57"] and field.text() == ""
    reading.append(True)
    field.setText("MS Heb d 60")                    # changed meanwhile: nothing opens by itself
    QTest.keyClick(field, Qt.Key.Key_Return)
    field.setText("MS")
    waiting[1]()
    assert win.opened == ["MS Heb c 57"]


def test_the_shelf_opens_at_what_is_typed_or_at_the_manuscript_shown(made):
    win = made.make()
    top = win.top_go_to
    top.shelf.click()
    top.field.setText("T-S 12")
    top.shelf.click()
    assert win.shelves == ["990009", "T-S 12"] and top.field.text() == "T-S 12"      # nothing was picked
    win.picked = {"sys_id": "990001"}
    top.shelf.click()
    assert top.field.text() == ""


def test_shelfmarks_are_offered_from_a_completer_of_its_own(made):
    from desktop.widgets import ShelfmarkCompleter
    win = made.make()
    model = QStandardItemModel()
    for shelfmark in ("T-S 12.123", "T-S 13.15"):
        item = QStandardItem(shelfmark)
        item.setData(ShelfmarkCompleter.normalize(shelfmark), Qt.ItemDataRole.UserRole)
        model.appendRow(item)
    shared = ShelfmarkCompleter(model, valid_keys={"ts12.123"})
    shared.setCompletionRole(Qt.ItemDataRole.UserRole)
    win.top_go_to.offer(shared)
    own = win.top_go_to.field.completer()
    assert isinstance(own, ShelfmarkCompleter) and own is not shared and own.model() is model


def test_an_empty_field_leaves_ctrl_arrow_to_the_window(made):
    from PyQt6.QtGui import QKeyEvent
    field = made.make().top_go_to.field
    for text, taken in (("", False), ("T-S", True)):
        field.setText(text)
        event = QKeyEvent(QEvent.Type.ShortcutOverride, Qt.Key.Key_Left, Qt.KeyboardModifier.ControlModifier)
        event.ignore()
        _APP.sendEvent(field, event)
        assert event.isAccepted() is taken


def test_the_window_has_the_box_and_the_completer_reaches_it():
    """What the stand-in above cannot say: the real window makes it first in its row, and gives it the shelfmarks."""
    import inspect
    import genizah_app
    init_ui = inspect.getsource(genizah_app.GenizahGUI.init_ui)
    assert init_ui.index("self.top_go_to = TopGoTo(self, corner_widget)") < init_ui.index("corner_widget.add(")
    offered = []
    genizah_app._offer_shelfmarks(SimpleNamespace(shelf_completer="all", top_go_to=SimpleNamespace(offer=offered.append)))
    assert offered == ["all"]
    genizah_app._offer_shelfmarks(SimpleNamespace(shelf_completer="all"))         # before the window is built


def test_its_icons_are_the_size_of_the_rows_others(made):
    top = made.make().top_go_to
    assert top.glass.iconSize() == top.shelf.iconSize() == QSize(18, 18) and top.glass.width() == top.shelf.width() == 30
