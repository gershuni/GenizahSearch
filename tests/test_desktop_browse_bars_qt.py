# -*- coding: utf-8 -*-
"""Browse's bars (``desktop/browse_bars.py``): what is open and where to go next in one card, one line
of page controls, one line over the text. Every control is in sight at any width: a line with too little
room shows some of its buttons as their icons, and only then wraps whole groups.

Built for real on a bare window (``create_browse_tab``), in both directions.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, Qt  # noqa: E402
from PyQt6.QtGui import QColor, QHelpEvent  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QMainWindow, QMenu, QPushButton, QToolTip, QWidget  # noqa: E402

from desktop import browse_bars, theme  # noqa: E402
from desktop.widgets.flow_layout import FlowText, FlowWidget  # noqa: E402
from desktop.widgets.list_switch import ListSwitch, Switch  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from genizah_core import tr  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_BOTH = [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft]
SID, LOCAL = "990000412990205171", "970000000000000123"


def _settle():
    for _ in range(5):
        QApplication.processEvents()


@pytest.fixture
def browse():
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = 'all'   # the one thing __init__ gives the tab first
    w.meta_mgr = w.lists_mgr = None
    tab = w.create_browse_tab()
    w.setCentralWidget(tab)
    w.show()
    browse_bars.show_record(w, "Cambridge University Library | T-S AS 110.20", "Liturgy and blessings")
    w.browse_sys_input.setText(SID)
    yield w, tab
    w.close()
    w.deleteLater()


def _at(w, width):
    w.resize(width, 700)
    _settle()


def _box(widget, panel):
    top_left = widget.mapTo(panel, QPoint(0, 0))
    return top_left.x(), top_left.y(), widget.width(), widget.height()


# -- the way back to the Manuscript Viewer ----------------------------------------------------------

class _Viewer:
    """What the button reads of a viewer, and what it does with the one it opens."""

    through = None

    def __init__(self, page=3, index=4):
        self.all_results, self.current_result_idx = [{"n": n} for n in range(9)], index
        self.current_sys_id, self.current_volume_ie, self.current_p_num = SID, None, page
        self.went = []

    def load_page(self, target):
        self.went.append(target)


def test_the_way_back_is_there_only_after_the_viewer_and_opens_the_same_result(browse):
    w, _tab = browse
    way, viewer, opened = w.browse_back, _Viewer(page=3), _Viewer(page=1)
    _at(w, 1800)
    asked = []
    w._show_result_dialog = lambda results, index, **known: (asked.append((results, index, known)), opened)[1]
    assert not way.button.isVisible()
    way.came_from(viewer)
    _settle()
    assert way.button.isVisible() and way.button.text() == tr("Back to the viewer")
    first, name = _box(way.button, w), _box(w.btn_prev_ms, w)
    assert abs((first[1] + first[3] / 2) - (name[1] + name[3] / 2)) <= 2          # on the line of the shelfmark
    way.button.click()
    assert asked == [(viewer.all_results, 4, {"filter_summary": None, "through": None})] and opened.went == [3]


def test_a_viewer_that_stayed_open_is_brought_to_the_front(browse):
    w, _tab = browse
    w._show_result_dialog = None
    w._result_dialog = QWidget()
    w._result_dialog.show()
    raised = []
    w._result_dialog.raise_ = lambda: raised.append(True)
    w.browse_back.came_from(_Viewer())
    w.browse_back.go()
    assert raised == [True]
    w._result_dialog.close()


def test_browse_opened_from_somewhere_else_has_no_way_back(browse):
    from PyQt6.QtWidgets import QTabWidget
    w, tab = browse
    w.tabs, elsewhere = QTabWidget(), QWidget()
    w.browse_tab = tab
    w.tabs.addTab(elsewhere, "Search")
    w.tabs.addTab(tab, "Browse")
    w.tabs.setCurrentWidget(tab)
    w.browse_back.came_from(_Viewer())
    w._set_active_tab(tab)                                 # from Browse itself: the next manuscript, "Go to"
    assert not w.browse_back.button.isHidden()
    w.tabs.setCurrentWidget(elsewhere)                     # the reader looked at another tab, and came back
    w.tabs.setCurrentWidget(tab)
    assert not w.browse_back.button.isHidden()
    w.tabs.setCurrentWidget(elsewhere)
    w._set_active_tab(tab)
    assert w.browse_back.button.isHidden()


# -- the lines ------------------------------------------------------------------------------------

@pytest.mark.parametrize('direction', _BOTH)
def test_groups_wrap_whole_and_no_control_is_cut(browse, direction):
    w, tab = browse
    tab.setLayoutDirection(direction)
    together = [(w.btn_prev_ms, w.browse_name_lbl, w.btn_next_ms), (w.browse_go_box, w.btn_browse_go),
                (w.btn_b_prev, w.combo_browse_page, w.btn_b_next), (w.btn_b_all.page, w.btn_b_all)]
    for width in (1400, 900, 640):
        _at(w, width)
        for group in together:
            middles = [_box(x, tab)[1] + _box(x, tab)[3] / 2 for x in group]   # centred on the line
            assert max(middles) - min(middles) <= 2, (width, [_box(x, tab) for x in group])
        for row in (w.browse_row1, w.browse_row2, w.browse_nav_row, w.browse_text_head, w.browse_viewer.image_toolbar):
            assert isinstance(row, (FlowWidget, browse_bars.TextHead))
            for button in row.findChildren(QPushButton):
                if button.isVisible():
                    x, y, bw, bh = _box(button, row)
                    assert x >= 0 and x + bw <= row.width() and y + bh <= row.height(), (width, button.text(), x, bw)


def _joined(w):
    """A manuscript with joins, look-alikes and a translation, its page one of two."""
    browse_bars.show_joins(w.btn_b_joins, 3)
    w.btn_b_lookalikes.setText(f"{tr('Visual Similarity')} (14)")
    w.btn_b_lookalikes.setVisible(True)
    w.combo_browse_page.addItems(["1r", "1v"])
    w.lbl_browse_page_count.setText("of 2")
    w.lbl_browse_page_count.setVisible(True)
    w.btn_browse_shelf.setVisible(True)


@pytest.mark.parametrize('direction', _BOTH)
def test_the_bars_stay_one_row_and_give_up_words_in_their_order(browse, direction):
    """The joins first, then the citation and Print, then Text, Info and Image; Page, All pages and Reading Desk keep
    theirs. With the room back, the words are back."""
    w, tab = browse
    tab.setLayoutDirection(direction)
    _joined(w)
    _at(w, 2600)
    steps = [(w.btn_b_joins, w.btn_b_find_joins, w.btn_b_lookalikes, w.btn_b_add_to_puzzle),
             (w.btn_b_cite, w.btn_b_print), (w.btn_b_toggle_text, w.btn_b_ext_info, w.btn_b_toggle_img)]
    whole = [[button.text() for button in step] for step in steps]
    short, one = [["3", "", "14", ""], ["", ""], ["", "", ""]], w.browse_nav_row.sizeHint().height()
    seen = []
    for width in [*range(2600, 780, -60), 2600]:
        _at(w, width)
        now = [[button.text() for button in step] for step in steps]
        away = [said != words for said, words in zip(now, whole, strict=True)]
        assert away == sorted(away, reverse=True), (width, now)             # none before the one it comes after
        assert all(said == (icons if gone else words) for said, words, icons, gone in zip(now, whole, short, away, strict=True))
        assert (w.btn_b_all.page.text(), w.btn_b_all.text(), w.btn_b_desk.text()) == (
            tr("Page"), tr("All pages"), tr("Reading Desk"))
        if not all(away):
            assert w.browse_nav_row.height() <= one + 4, (width, now)
        seen.append(sum(away))
    assert seen[0] == 0 and {0, 1, 2, 3} <= set(seen) and seen[-1] == 0


def test_the_card_is_two_rows_in_a_narrow_window(browse):
    """Its rows stay two until the words of the ways, "Go to:" and the system number have all given way. How wide the
    window is then depends on the system's letters."""
    w, _tab = browse
    _joined(w)
    _at(w, 2600)
    high = [w.browse_row1.height(), w.browse_row2.height()]
    assert w.btn_browse_shelf.text() and w.browse_go_box.placeholderText() == tr("For example T-S 12.123")
    for width in range(2600, 700, -25):
        _at(w, width)
        assert [w.browse_row1.height(), w.browse_row2.height()] == high, width
        if w.browse_sys_lbl.width() == 0:                 # the last of them
            break
    assert w.btn_browse_shelf.text() == "" and w.browse_go_box.placeholderText() == tr("Go to...")
    assert w.browse_sys_lbl.width() == 0 and w.browse_sys_lbl.full_text == SID          # Copy has it


def _tip(button):
    QApplication.sendEvent(button, QHelpEvent(QEvent.Type.ToolTip, QPoint(3, 3), button.mapToGlobal(QPoint(3, 3))))
    said = QToolTip.text()
    QToolTip.hideText()
    return said


def test_an_icon_alone_says_its_name(browse):
    w, _tab = browse
    _joined(w)
    _at(w, 800)
    for button, name in ((w.btn_b_joins, f"{tr('Joins')} (3)"), (w.btn_b_find_joins, tr("Find joins")),
                         (w.btn_b_cite, tr("Cite")), (w.btn_b_toggle_text, tr("Text")),
                         (w.btn_b_edit, tr("Edit")), (w.btn_b_comment, tr("Comment or ask")),
                         (w.btn_b_view_corrections, tr("Corrections"))):
        assert button.text() in ("", "3") and not button.icon().isNull()
        assert name.casefold() in _tip(button).casefold(), (name, _tip(button))
        assert button.accessibleName()


def test_words_written_while_they_are_away_come_back_with_the_room(browse):
    w, _tab = browse
    _joined(w)
    _at(w, 800)
    browse_bars.show_joins(w.btn_b_joins, 12)
    _settle()
    assert w.btn_b_joins.text() == "12"
    browse_bars.show_joins(w.btn_b_joins)
    _settle()
    assert w.btn_b_joins.text() == ""
    browse_bars.show_joins(w.btn_b_joins, 4)
    _at(w, 2600)
    assert w.btn_b_joins.text() == f"{tr('Joins')} (4)"


@pytest.mark.parametrize('direction', _BOTH)
def test_the_question_mark_stays_in_the_top_corner(browse, direction):
    w, tab = browse
    tab.setLayoutDirection(direction)
    for width in (1400, 700):
        _at(w, width)
        x, y, bw, _h = _box(w.browse_help_btn, tab)
        row_x, row_y, row_w, _rh = _box(w.browse_row1, tab)
        assert y <= row_y + 4, (width, y, row_y)
        if direction == Qt.LayoutDirection.RightToLeft:
            assert x + bw <= row_x, (width, x, row_x)
        else:
            assert x >= row_x + row_w, (width, x, row_x + row_w)


def _next_stop(widget):
    nxt = widget.nextInFocusChain()
    while nxt is not widget and not (nxt.focusPolicy() & Qt.FocusPolicy.TabFocus and nxt.isEnabled()
                                     and nxt.isVisible()):
        nxt = nxt.nextInFocusChain()
    return nxt


def test_tab_goes_along_the_lines(browse):
    w, _tab = browse
    _at(w, 1500)
    w.btn_browse_go.setEnabled(True)
    for button in (w.btn_prev_ms, w.btn_next_ms, w.btn_b_prev, w.btn_b_next, w.btn_b_all, w.btn_b_cite, w.btn_b_edit):
        button.setEnabled(True)
    for order in ([w.btn_prev_ms, w.btn_next_ms, w.btn_b_copy_ids, w.browse_go_box, w.btn_browse_go],
                  [w.btn_b_all.page, w.btn_b_all, w.btn_b_cite],
                  [w.btn_b_text_smaller, w.btn_b_text_larger]):
        for here, there in zip(order, order[1:]):
            stop = _next_stop(here)
            assert stop is there, (here.text(), type(stop).__name__, getattr(stop, "text", str)())


def test_only_what_is_on_and_go_and_the_fields_have_a_frame(browse):
    w, _tab = browse
    flat = [w.btn_b_ext_info, w.btn_find_parallels, w.btn_b_catalog, w.btn_b_open_web, w.btn_browse_add_to_list,
            w.btn_b_save, w.btn_b_translations, w.btn_b_all, w.btn_b_all.page, w.btn_b_cite, w.btn_b_find_joins,
            w.btn_b_edit, w.btn_b_comment, w.btn_b_line_numbers, w.btn_browse_shelf, w.btn_browse_by_list,
            w.browse_viewer.btn_adjust]
    assert {theme.role_of(button) for button in flat} == {theme.FLAT_ROLE}
    assert theme.role_of(w.btn_browse_go) is None


# -- the card -------------------------------------------------------------------------------------

def test_the_card_names_the_record_and_its_library_apart(browse):
    w, _tab = browse
    assert w.browse_name_lbl.full_text == "\u2066T-S AS 110.20\u2069"
    assert w.browse_library_lbl.full_text == "Cambridge University Library"
    assert w.browse_info_lbl.text() == "Liturgy and blessings"
    assert w.browse_sys_lbl.full_text == SID and w.browse_name_row.isVisible()
    browse_bars.show_record(w, "")
    assert not w.browse_name_row.isVisible() and not w.browse_named.isVisible()


def test_a_name_with_letters_that_look_like_html_is_shown_as_it_is(browse):
    w, _tab = browse
    browse_bars.show_record(w, "a<b>c & d.txt", tr("Local file"))
    assert w.browse_name_lbl.textFormat() == Qt.TextFormat.PlainText
    assert "a<b>c & d.txt" in w.browse_name_lbl.full_text


@pytest.mark.parametrize("part_id, folios, shown", [
    ("MS. Heb. b. 10/43", ["79", "82"], "X (part 43: fols. 79\u201382)"),
    ("MS. Heb. b. 10/43", ["14", "14"], "X (part 43: fol. 14)"),
    ("MS. Heb. b. 10/43", [], "X (part 43)"),
    ("MS. Heb. b. 10", ["1", "2"], "X"),
])
def test_an_oxford_part_is_named_after_its_shelfmark(part_id, folios, shown):
    assert browse_bars.part_name("X", part_id, folios) == shown


@pytest.mark.parametrize("typed, target", [
    ("", None),
    ("T-S 12.123", ("shelfmark", "T-S 12.123")),
    ("ENA 2559.6", ("shelfmark", "ENA 2559.6")),
    (SID, ("sys_id", SID)),
    ("FL12345678", ("fl", "FL12345678")),
    ("12345678", ("fl", "FL12345678")),
    ("577", ("shelfmark", "577")),                        # too few digits for an FL number
])
def test_the_box_reads_a_shelfmark_a_system_number_or_an_fl_number(typed, target):
    assert browse_bars.go_target(typed, lambda _text: False) == target


def test_digits_that_name_a_manuscript_are_a_shelfmark():
    assert browse_bars.go_target("12345678", lambda text: text == "12345678")[0] == "shelfmark"


def _going(monkeypatch, w, *, found=True, leave=True):
    asked = []
    w.searcher, w.current_browse_sid = object(), "990000000000000001"

    def opened(kind, value):
        asked.append((kind, value))
        w.current_browse_sid = SID if found else None
    monkeypatch.setattr(w, "_browse_open_field", opened, raising=False)
    monkeypatch.setattr(w, "_catalogue_has_shelfmark", lambda _t: False, raising=False)
    monkeypatch.setattr(browse_bars.edit_mode, "leave_browse", lambda _win: leave)
    return asked


@pytest.mark.parametrize("found, left", [(True, ""), (False, "T-S 12.123")])
def test_go_opens_what_was_typed_and_keeps_what_was_not_found(browse, monkeypatch, found, left):
    w, _tab = browse
    asked = _going(monkeypatch, w, found=found)
    w.browse_go_box.setText("T-S 12.123")
    w.browse_go_box.returnPressed.emit()
    assert asked == [("shelfmark", "T-S 12.123")] and w.browse_go_box.text() == left


def test_go_opens_nothing_when_the_reader_keeps_editing(browse, monkeypatch):
    w, _tab = browse
    asked = _going(monkeypatch, w, leave=False)
    w.browse_go_box.setText("T-S 12.123")
    browse_bars.go(w)
    assert asked == [] and w.browse_go_box.text() == "T-S 12.123"


def _labels(menu):
    return [action.text() for action in menu.actions() if not action.isSeparator()]


def test_copy_lists_the_shelfmark_the_system_number_and_the_fl_number(browse):
    w, _tab = browse
    w.browse_shelf_input.setText("T-S AS 110.20")
    w.browse_fl_input.setText("FL12345678")
    menu = QMenu()
    browse_bars.fill_copy_menu(w, menu)
    values = ["T-S AS 110.20", SID, "FL12345678"]
    assert [value in label for value, label in zip(values, _labels(menu), strict=True)] == [True] * 3
    for action, value in zip(menu.actions(), values):
        action.trigger()
        assert QApplication.clipboard().text() == value
    w.browse_fl_input.clear()                             # a page with no image has none
    menu.clear()
    browse_bars.fill_copy_menu(w, menu)
    assert len(menu.actions()) == 2


def _recent(w, monkeypatch, ids):
    opened = []
    monkeypatch.setattr(w, "_go_to_recent_items", lambda limit: [(f"T-S {i}", i) for i in ids][:limit], raising=False)
    monkeypatch.setattr(w, "_open_recent_item", opened.append, raising=False)
    w.lists_mgr = SimpleNamespace(get_item=lambda i: {"sys_id": f"sid{i}"})
    menu = QMenu()
    browse_bars.fill_recent_menu(w, menu)
    return menu, opened


def test_the_clock_lists_the_last_manuscripts_without_the_open_one(browse, monkeypatch):
    w, _tab = browse
    w.current_browse_sid = "sid3"
    menu, opened = _recent(w, monkeypatch, range(1, 20))
    assert _labels(menu) == [f"T-S {i}" for i in (1, 2, 4, 5, 6, 7, 8, 9)] + [tr("The whole list")]
    menu.actions()[1].trigger()
    assert opened == [2]


def test_the_clock_says_so_when_nothing_was_viewed(browse, monkeypatch):
    w, _tab = browse
    menu, _opened = _recent(w, monkeypatch, ())
    assert _labels(menu) == [tr("The manuscripts you open will be listed here.")]
    assert not menu.actions()[0].isEnabled()


def test_a_my_library_file_shows_no_number_folios_or_info(browse):
    w, _tab = browse
    w.lbl_browse_folio.setVisible(True)
    browse_bars.show_joins(w.btn_b_joins, 3)
    w._show_local_browse_controls(True)
    w.browse_sys_input.setText(LOCAL)
    assert w.browse_sys_lbl.isHidden() and w.browse_sys_lbl.full_text == ""
    for widget in (w.combo_browse_page, w.lbl_browse_folio, w.btn_b_ext_info):
        assert widget.isHidden()
    assert w.btn_b_joins.text() == tr("Joins")
    w._show_local_browse_controls(False)
    assert not w.combo_browse_page.isHidden() and not w.btn_b_ext_info.isHidden()


# -- the page bar ---------------------------------------------------------------------------------

def test_page_and_all_pages_are_one_switch():
    button, heard = browse_bars.AllPagesButton(), []
    button.clicked.connect(heard.append)
    assert button.page.isChecked() and not button.isChecked()
    button.blockSignals(True)                             # as the code that opens a page sets it
    button.setChecked(True)
    button.blockSignals(False)
    assert button.isChecked() and not button.page.isChecked() and heard == []
    button.page.click()
    assert heard == [False] and button.page.isChecked()
    button.page.click()                                   # it is on already
    assert heard == [False] and button.page.isChecked() and not button.isChecked()
    button.setEnabled(False)
    assert not button.page.isEnabled()


def test_joins_is_outlined_with_its_number_only_when_there_are_some(browse):
    w, _tab = browse
    browse_bars.show_joins(w.btn_b_joins, 3)
    assert w.btn_b_joins.text() == f"{tr('Joins')} (3)"
    assert theme.LIGHT.toggle_on_border in w.btn_b_joins.styleSheet() or theme.DARK.toggle_on_border in w.btn_b_joins.styleSheet()
    browse_bars.show_joins(w.btn_b_joins)
    assert w.btn_b_joins.text() == tr("Joins") and "solid transparent" in w.btn_b_joins.styleSheet()


def test_a_group_with_nothing_to_show_takes_no_room():
    parent = QWidget()
    first, second = QPushButton("a", parent), QPushButton("b", parent)
    first.setVisible(False)
    second.setVisible(False)
    group = browse_bars.Group(first, second, watch=(first, second))
    row = browse_bars.line(group, QPushButton("c"))
    row.show()
    _settle()
    assert group.isHidden()
    second.setVisible(True)
    _settle()
    assert group.isVisible() and second.isVisible()
    second.setVisible(False)
    assert group.isHidden()
    row.close()


# -- the heads ------------------------------------------------------------------------------------

def test_text_info_and_image_are_one_switch_in_the_page_bar_as_in_the_viewer(browse):
    w, _tab = browse
    switch = w.btn_b_ext_info.parentWidget()
    assert isinstance(switch, Switch) and w.browse_nav_row.isAncestorOf(switch)
    assert [switch.flow.itemAt(at).widget() for at in range(switch.flow.count())] == [
        w.btn_b_toggle_text, w.btn_b_ext_info, w.btn_b_toggle_img]
    w.btn_b_toggle_img.setEnabled(True)
    w.btn_b_toggle_img.click()
    assert w.browse_viewer.isHidden() and w.btn_b_toggle_img.isVisible() and not w.btn_b_toggle_img.isChecked()
    w.btn_b_toggle_img.click()
    assert w.browse_viewer.isVisible() and w.btn_b_toggle_img.isChecked()
    assert not w._browse_desk_images.show.isVisible()       # the Reading Desk's


@pytest.mark.parametrize("lang, direction", [("en", _BOTH[0]), ("he", _BOTH[1])])
def test_the_line_number_button_is_over_the_line_numbers(monkeypatch, lang, direction):
    """The numbers are on the right in both languages, and so is their button, right over the text
    however many lines the head takes."""
    import genizah_core
    from shared import genizah_translations  # noqa: F401
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    monkeypatch.setattr(browse_bars, "CURRENT_LANG", lang)
    monkeypatch.setattr("genizah_app.CURRENT_LANG", lang)
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels, w.meta_mgr, w.lists_mgr = "all", None, None
    tab = w.create_browse_tab()
    tab.setLayoutDirection(direction)
    w.setCentralWidget(tab)
    w.show()
    browse_bars.show_record(w, "Cambridge University Library | T-S AS 110.20", "")
    try:
        for width in (1400, 700):
            _at(w, width)
            x, y, bw, bh = _box(w.btn_b_line_numbers, tab)
            text_x, text_y, text_w, _h = _box(w.browse_text, tab)
            assert abs((x + bw) - (text_x + text_w)) <= 2, (width, x + bw, text_x + text_w)
            assert 0 <= text_y - (y + bh) <= 14, (width, text_y, y + bh)
            for widget in (w.btn_b_line_numbers, w.browse_text):        # its right border is not cut
                left, _y, wide, _h = _box(widget, w.browse_splitter)
                assert left + wide <= w.browse_splitter.width(), (width, left + wide)
    finally:
        w.close()
        w.deleteLater()


@pytest.mark.parametrize('direction', _BOTH)
def test_a_thin_line_parts_the_page_from_the_joins(browse, direction):
    """It stands in the gap before its group, only where a group is before it on the same line."""
    w, tab = browse
    tab.setLayoutDirection(direction)
    row = w.browse_nav_row
    _at(w, 2600)
    joins = w.btn_b_joins.parentWidget()
    box, ((x, top, bottom),) = joins.geometry(), row.rules()
    gap = x - box.right() if direction == Qt.LayoutDirection.RightToLeft else box.left() - x
    assert 0 < gap < browse_bars.GROUP_GAP and box.top() < top < bottom < box.bottom()
    w.setMinimumWidth(0)
    row.resize(300, 200)                            # narrower than its icons: the first of its line has none
    _settle()
    row.resize(300, 200)
    box = joins.geometry()
    first = box.left() <= 1 if direction == Qt.LayoutDirection.LeftToRight else box.right() >= row.width() - 2
    assert first and not row.rules(), (box, row.rules())


def test_the_arrows_are_large_enough_to_press_and_named(browse):
    w, _tab = browse
    _at(w, 1400)
    for button, name in ((w.btn_prev_ms, "skip_previous"), (w.btn_next_ms, "skip_next"),
                         (w.btn_b_prev, "chevron_left"), (w.btn_b_next, "chevron_right")):
        assert button.icon().name() == name and not button.text() and button.accessibleName()
        assert button.width() >= 28 and button.iconSize().height() >= browse_bars.ARROW_SIDE


def test_words_where_an_icon_alone_is_not_understood(browse):
    w, _tab = browse
    _at(w, 2600)
    assert (w.btn_b_desk.text(), w.btn_b_translations.text()) == (tr("Reading Desk"), tr("Translations"))
    sites = w.btn_b_catalog.parentWidget()
    assert sites is w.btn_b_open_web.parentWidget()
    assert tr("Open in:") in [label.full_text for label in sites.findChildren(browse_bars.QuietLabel)]
    _at(w, 800)
    assert (w.btn_b_catalog.text(), w.btn_b_open_web.text()) == (tr("Ktiv"), tr("Website"))     # one icon for all of them


def test_the_bar_over_the_text_is_one_row_and_two_in_a_narrow_pane(browse):
    w, tab = browse
    head, one = w.browse_text_head, w.btn_b_line_numbers.sizeHint().height()

    def middles(*widgets):
        found = [_box(x, tab)[1] + _box(x, tab)[3] / 2 for x in widgets]
        return max(found) - min(found) <= 3
    _at(w, 1800)
    assert w.browse_finder.button.isVisible() and not w.browse_find_input.isVisible()
    assert head.height() < 2 * one
    assert middles(w.browse_version_combo, w.btn_b_edit, w.browse_finder.button, w.btn_b_text_larger, w.btn_b_line_numbers)
    _at(w, 800)
    head.resize(330, head.heightForWidth(330))
    _settle()
    assert not head._plan(330)[0] and head.heightForWidth(330) < 3 * one
    head.resize(330, head.heightForWidth(330))
    assert w.browse_find_input.isVisible() and not w.browse_finder.button.isVisible()        # it has a row to stand in
    assert w.browse_find_input.placeholderText() == tr("Find")
    assert middles(w.browse_version_combo, w.btn_b_edit) and middles(w.browse_find_input, w.btn_b_text_larger, w.btn_b_line_numbers)
    assert _box(w.btn_b_line_numbers, tab)[1] > _box(w.btn_b_edit, tab)[1]


def test_find_opens_from_its_icon_and_goes_when_it_is_left_empty(browse, monkeypatch):
    w, _tab = browse
    monkeypatch.setattr(browse_bars.Finder, "WAITS", 0)
    _at(w, 1800)
    w.activateWindow()
    w.browse_finder.button.click()
    _settle()
    assert w.browse_find_input.isVisible() and w.browse_find_input.hasFocus() and not w.browse_finder.button.isVisible()
    QTest.keyClicks(w.browse_find_input, "a")
    w.browse_text.setFocus()
    QTest.qWait(20)
    assert w.browse_find_input.isVisible() and w.browse_find_nav.isVisible()                 # there is something in it
    w.browse_find_input.setFocus(Qt.FocusReason.ShortcutFocusReason)
    w.browse_find_input.clear()
    w.browse_text.setFocus()
    QTest.qWait(20)
    assert not w.browse_find_input.isVisible() and w.browse_finder.button.isVisible()
    w.browse_find_input.setFocus(Qt.FocusReason.ShortcutFocusReason)                         # Ctrl+F
    assert w.browse_find_input.isVisible() and w.browse_find_input.hasFocus()


def test_exit_edit_keeps_its_words(browse):
    w, _tab = browse
    _at(w, 1800)
    assert w.btn_b_edit.text() == ""
    w.browse_edit_mode = True
    w.btn_b_edit.setText(tr("Exit Edit"))
    _settle()
    assert w.btn_b_edit.text() == tr("Exit Edit")
    w.browse_edit_mode = False
    w.btn_b_edit.setText(tr("Edit"))
    _settle()
    assert w.btn_b_edit.text() == ""


def test_the_letters_size_stays_beside_find_in_a_narrow_window(browse):
    w, tab = browse
    w.browse_find_input.setText("a")                # the box, not its icon
    for width in (1400, 1000, 700):
        _at(w, width)
        middles = [_box(x, tab)[1] + _box(x, tab)[3] / 2
                   for x in (w.browse_find_input, w.btn_b_text_smaller, w.btn_b_text_larger)]
        assert max(middles) - min(middles) <= 2, (width, middles)


def test_the_matches_arrows_come_with_something_to_find(browse):
    w, _tab = browse
    assert w.browse_find_nav.isHidden()
    w.browse_find_input.setText("א")
    assert not w.browse_find_nav.isHidden()


def test_the_image_sources_are_side_by_side():
    switch, heard = ListSwitch(), []
    switch.currentIndexChanged.connect(heard.append)
    switch.addItem("Cambridge (12 pages)", "ext")
    switch.addItem("NLI (10 pages)", "nli")
    assert (switch.count(), switch.currentIndex(), switch.currentData(), heard) == (2, 0, "ext", [0])
    assert switch.currentText() == "Cambridge (12 pages)" and switch.findData("nli") == 1 and switch.findData("x") == -1
    buttons = switch.findChildren(QPushButton)
    assert [b.text() for b in buttons] == ["Cambridge", "NLI"] and buttons[0].toolTip() == "Cambridge (12 pages)"
    buttons[1].click()
    assert heard == [0, 1] and [b.isChecked() for b in buttons] == [False, True]
    buttons[1].click()                                    # pressing the one that is on
    assert heard == [0, 1] and buttons[1].isChecked()
    switch.blockSignals(True)
    switch.clear()
    switch.blockSignals(False)
    assert (switch.count(), switch.currentIndex(), switch.currentData(), heard) == (0, -1, None, [0, 1])


def _outlined(widget):
    """Whether a line runs all round *widget*, between its buttons and its edge."""
    widget.resize(widget.sizeHint())
    widget.show()
    _settle()
    image = widget.grab().toImage()
    far = image.devicePixelRatio()
    right, bottom = int(widget.width() * far) - 1, int(widget.height() * far) - 1
    room = image.pixelColor(right // 2, bottom // 2)
    line = QColor(theme.shades(theme.is_dark(widget.palette())).quiet_border)

    def near(color):
        return sum(abs(a - b) for a, b in zip(color.getRgb()[:3], line.getRgb()[:3], strict=True)) < 60
    assert not near(room), "the line is not told from the room inside it"
    return all(near(image.pixelColor(x, y)) for x, y in (
        (0, bottom // 2), (right, bottom // 2), (right // 2, 0), (right // 2, bottom)))


def test_the_buttons_of_one_choice_stand_in_one_outline(browse):
    w, _tab = browse
    switch = ListSwitch()
    switch.addItem("Cambridge", "ext")
    switch.addItem("NLI", "nli")
    views = w.btn_b_desk.parentWidget()
    assert isinstance(views, Switch) and views is w.btn_b_all.parentWidget() is w.btn_b_all.page.parentWidget()
    made = Switch(QPushButton("one"), QPushButton("two"))
    for button in made.findChildren(QPushButton):
        browse_bars.flat(button)
    for widget in (switch, made):
        assert _outlined(widget)
        widget.close()


def test_a_flow_text_takes_one_line_where_it_fits_and_wraps_where_it_does_not():
    text = "Liturgy and blessings; prayers for a fast day and for the ten days of repentance"
    label = FlowText(text)
    assert label.sizeHint().width() >= label.fontMetrics().horizontalAdvance(text)
    assert label.sizeHint().height() < 2 * label.fontMetrics().lineSpacing()
    assert QLabel(text).sizeHint().width() <= label.sizeHint().width() + 4
    row = FlowWidget(margin=0)
    row.flow.addWidget(label, 1)
    row.add_widget(QPushButton("Info"))
    row.resize(260, 200)
    row.show()
    _settle()
    assert label.height() >= 2 * label.fontMetrics().lineSpacing()
    assert label.height() >= label.heightForWidth(label.width())
    row.close()
