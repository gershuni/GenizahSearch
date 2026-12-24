# -*- coding: utf-8 -*-
"""The Reading Desk's bar (``desktop/reading_desk_bar.py``): the way in beside "All pages", one bar in
the place of the manuscript's card and the page bar, four ways to add a manuscript, and Browse as it
was once the desk is left.

Built on Browse's real tab (the window of ``test_edit_mode_page_change_qt``); no source, image list or
image is fetched.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from unittest.mock import MagicMock  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, QPointF, Qt, QUrl  # noqa: E402
from PyQt6.QtGui import QMouseEvent  # noqa: E402
from PyQt6.QtWidgets import QMenu, QPushButton, QTreeWidgetItem  # noqa: E402

import desktop.reading_desk_images as rdi  # noqa: E402
from desktop import reading_desk_bar  # noqa: E402
from desktop.widgets.flow_layout import FlowWidget  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_desktop_reading_desk_qt import FakeLoader  # noqa: E402
from tests.test_edit_mode_page_change_qt import _LOCAL, _SID, _page, _turns, answers, browse  # noqa: E402,F401
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: E402,F401  (fixture)

pytestmark = pytest.mark.gui

OTHER, THIRD = "990000000000002", "990000000000003"
NAMES = {_SID: "T-S 1", OTHER: "T-S 2", THIRD: "T-S 3"}


@pytest.fixture
def desk(browse, monkeypatch):  # noqa: F811
    """Browse with a manuscript open, whose desk methods reach no thread, network or sidecar."""
    import genizah_app
    monkeypatch.setattr(genizah_app, "ReadingDeskWorker", MagicMock())
    monkeypatch.setattr(genizah_app, "EnrichMetadataThread", MagicMock())
    monkeypatch.setattr(rdi, "ImageLoaderThread", FakeLoader)
    w = browse
    monkeypatch.setattr(w, "_browse_rd_document_desk", lambda: {}, raising=False)
    w.meta_mgr.get_meta_for_id = lambda sid: (NAMES.get(sid, "Unknown"), "")
    w.meta_mgr.resolve_system_by_shelfmark = lambda text: {
        "sys_id": next((sid for sid, name in NAMES.items() if name == text), None), "options": []}
    w.searcher.get_full_manuscript = lambda sid: [_page(n, f"{NAMES.get(sid)} page {n}", sid) for n in (1, 2)]
    w._catalogue_has_shelfmark = lambda text: text in NAMES.values()
    w.show()
    w.resize(1400, 800)
    reading_desk_bar.offer(w)
    _turns()
    yield w
    w._browse_exit_reading_desk()
    _turns()


def _on_desk(w):
    return [entry.sys_id for entry in w.browse_reading_desk_state.entries]


def _recent(w, monkeypatch, sids):
    items = dict(enumerate(sids))
    monkeypatch.setattr(w, "_go_to_recent_items",
                        lambda limit: [(NAMES.get(sid, sid), n) for n, sid in items.items()][:limit], raising=False)
    w.lists_mgr = MagicMock(get_item=lambda n: {"sys_id": items.get(n)})
    menu = QMenu()
    reading_desk_bar.fill_recent_menu(w, menu)
    return menu


# -- the way in ---------------------------------------------------------------------------------------

def test_the_way_in_is_beside_all_pages_and_needs_a_manuscript(desk):
    w = desk
    assert w.btn_b_desk.parentWidget() is w.btn_b_all.parentWidget()
    assert w.btn_b_desk.x() > w.btn_b_all.x() or w.isRightToLeft()
    w.current_browse_sid = _SID
    w._sync_browse_cite_button()
    assert w.btn_b_desk.isEnabled()
    for sid in (None, _LOCAL):                              # nothing open; a reader's own file
        w.current_browse_sid = sid
        w._sync_browse_cite_button()
        assert not w.btn_b_desk.isEnabled(), sid
        w.browse_go_box.setText("T-S 2")                    # a shelfmark typed is enough
        assert w.btn_b_desk.isEnabled(), sid
        w.browse_go_box.clear()
        assert not w.btn_b_desk.isEnabled(), sid


def test_it_opens_with_the_manuscript_on_show_and_the_one_typed(desk):
    w = desk
    w.btn_b_desk.click()
    assert _on_desk(w) == [_SID]
    w.btn_rd_back.click()
    w.browse_go_box.setText("T-S 2")
    w.btn_b_desk.click()
    assert _on_desk(w) == [_SID, OTHER] and w.browse_go_box.text() == ""
    w.btn_rd_back.click()
    w.browse_go_box.setText("T-S 1")                        # the one on show, typed: once
    w.btn_b_desk.click()
    assert _on_desk(w) == [_SID]


def test_a_shelfmark_that_names_none_opens_no_desk(desk, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    said = []
    monkeypatch.setattr(QMessageBox, "warning", lambda *a: said.append(a[-1]))
    desk.browse_go_box.setText("T-S 999")
    desk.btn_b_desk.click()
    assert len(said) == 1 and "T-S 999" in said[0]
    assert not desk.browse_reading_desk_active and desk.browse_go_box.text() == "T-S 999"


# -- the bar --------------------------------------------------------------------------------------------

def test_the_bar_takes_the_place_of_the_card_and_the_page_bar_until_the_desk_is_left(desk):
    w = desk
    parts = w.browse_page_parts
    for one in (w.browse_go_box, w.btn_b_next, w.browse_version_combo, w.btn_b_edit):
        assert any(part.isAncestorOf(one) for part in parts), one
    assert all(part.isVisible() for part in parts)
    assert not w.browse_rd_bar.isVisible()
    w.btn_b_desk.click()
    _turns()
    assert w.browse_rd_bar.isVisible() and not any(part.isVisible() for part in parts)
    # Find, the letters' size and the line numbers stay over the text
    assert w.browse_find_input.isVisible() and w.btn_b_text_larger.isVisible() and w.btn_b_line_numbers.isVisible()
    assert w.browse_rd_shelf_input.text() == ""             # nothing of the reader's is in the way
    w.btn_rd_back.click()
    _turns()
    assert not w.browse_rd_bar.isVisible() and all(part.isVisible() for part in parts)
    assert "page 1" in w.browse_text.toPlainText() and w._browse_rd_image_scroll is None


@pytest.mark.parametrize("direction", [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])
def test_no_button_of_the_bar_is_cut_at_any_width(desk, direction):
    w = desk
    w.btn_b_desk.click()
    w.browse_tab.setLayoutDirection(direction)
    heights = []
    for width in (1800, 1100, 700):
        w.resize(width, 800)
        _turns()
        row = w.browse_rd_row
        assert isinstance(row, FlowWidget)
        for button in row.findChildren(QPushButton):
            if button.isHidden():                           # the shelf, without its file
                continue
            at = button.mapTo(row, QPoint(0, 0))
            assert at.x() >= 0 and at.x() + button.width() <= row.width(), (width, button.text())
            assert at.y() + button.height() <= row.height() and button.width() >= button.sizeHint().width()
        heights.append(row.height())
    assert heights[0] < heights[2]


def test_the_keys_of_browse_do_not_turn_a_page_behind_the_desk(desk):
    from PyQt6.QtGui import QShortcut
    w = desk
    turned = []
    w.btn_next_ms.clicked.connect(lambda: turned.append(1))
    w.btn_next_ms.setEnabled(True)
    next_manuscript = [s for s in w.findChildren(QShortcut) if s.key().toString() in ("Ctrl+Shift+Right", "Ctrl+Shift+Left")]
    assert len(next_manuscript) == 2
    w.navigate_manuscript = lambda _step: None
    w.btn_b_desk.click()
    for shortcut in next_manuscript:
        shortcut.activated.emit()
    assert turned == []
    w.btn_rd_back.click()
    w.btn_next_ms.setEnabled(True)
    for shortcut in next_manuscript:
        shortcut.activated.emit()
    assert turned == [1]


# -- adding ----------------------------------------------------------------------------------------------

def test_the_box_adds_what_it_names_and_says_so(desk):
    w = desk
    w.btn_b_desk.click()
    w.browse_rd_shelf_input.setText("T-S 2")
    w.btn_rd_add.click()
    assert _on_desk(w) == [_SID, OTHER] and w.browse_rd_shelf_input.text() == ""
    assert "T-S 2" in w.statusBar().currentMessage() and tr("added to Reading Desk") in w.statusBar().currentMessage()
    assert w.browse_rd_count_label.text() == f"2 {tr('manuscripts')}"
    w.browse_rd_shelf_input.setText(THIRD)                  # a system number too
    w.browse_rd_shelf_input.returnPressed.emit()
    assert _on_desk(w) == [_SID, OTHER, THIRD] and w.browse_reading_desk_state.entries[2].shelfmark == "T-S 3"
    w.browse_rd_shelf_input.setText("T-S 2")                # there already
    w.btn_rd_add.click()
    assert len(_on_desk(w)) == 3 and w.statusBar().currentMessage() == tr("Already in Reading Desk")


def test_recently_viewed_offers_what_is_not_on_the_desk_and_adds_it(desk, monkeypatch):
    w = desk
    w.btn_b_desk.click()
    menu = _recent(w, monkeypatch, [_SID, OTHER, _LOCAL, THIRD])
    labels = [action.text() for action in menu.actions() if action.text()]
    assert labels == ["T-S 2", "T-S 3", tr("The whole list")]       # not the one on it, nor a reader's own file
    menu.actions()[1].trigger()
    assert _on_desk(w) == [_SID, THIRD] and "T-S 3" in w.statusBar().currentMessage()
    menu = _recent(w, monkeypatch, [_SID, OTHER, THIRD])
    assert [action.text() for action in menu.actions() if action.text()] == ["T-S 2", tr("The whole list")]


def test_a_manuscript_added_before_the_catalogue_is_read_gets_its_shelfmark(desk):
    w = desk
    w.btn_b_desk.click()
    known, NAMES[THIRD] = NAMES[THIRD], "Unknown"
    try:
        w._browse_rd_add_resolved(THIRD, THIRD)
    finally:
        NAMES[THIRD] = known
    assert w.browse_reading_desk_state.entries[1].shelfmark == THIRD
    w._browse_rd_on_sources_loaded([(THIRD, [], {})])
    assert w.browse_reading_desk_state.entries[1].shelfmark == "T-S 3"
    assert THIRD not in w.browse_text.toPlainText() and "T-S 3" in w.browse_text.toPlainText()


def test_the_whole_list_opens_the_lists_at_what_was_viewed_lately(desk, monkeypatch):
    w = desk
    chosen = []
    w.browse_refresh_lists_panel = lambda: None
    w.browse_on_list_selected = lambda item, _column: chosen.append(item.data(0, Qt.ItemDataRole.UserRole))
    w.btn_b_desk.click()
    menu = _recent(w, monkeypatch, [OTHER])
    w.browse_lists_tree.clear()
    for name in ("a list", "recent"):
        item = QTreeWidgetItem([name])
        item.setData(0, Qt.ItemDataRole.UserRole, name)
        w.browse_lists_tree.addTopLevelItem(item)
    menu.actions()[-1].trigger()
    _turns()
    assert w.browse_lists_panel.isVisible() and chosen == ["recent"]
    assert w.btn_rd_lists.isChecked()                       # its button follows the panel
    w.btn_close_browse_lists.click()
    assert not w.browse_lists_panel.isVisible() and not w.btn_rd_lists.isChecked()


def test_add_from_list_stays_off_when_the_lists_cannot_be_opened(desk, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    monkeypatch.setattr(QMessageBox, "information", lambda *a: None)
    desk.lists_mgr = None
    desk.btn_b_desk.click()
    desk.btn_rd_lists.click()
    assert not desk.browse_lists_panel.isVisible() and not desk.btn_rd_lists.isChecked()


def test_add_a_manuscript_under_the_thumbnails_goes_to_the_box(desk):
    w = desk
    w.btn_b_desk.click()
    w.activateWindow()
    _turns()
    w._browse_rd_image_scroll.add_button.click()
    assert w.browse_rd_shelf_input.hasFocus() or w.focusWidget() is w.browse_rd_shelf_input


# -- the image side and Browse's own ----------------------------------------------------------------------

def test_hiding_the_desks_images_leaves_the_way_to_show_them(desk):
    w = desk
    w.btn_b_desk.click()
    _turns()
    pane, show = w._browse_rd_image_scroll, w.btn_b_toggle_img
    assert pane.isVisible() and show.isHidden()             # Hide Image is in the images' own line
    pane.hide_button.click()
    _turns()
    assert not pane.isVisible() and show.isVisible() and not w.browse_viewer.isVisible()
    show.click()
    _turns()
    assert pane.isVisible() and show.isHidden()


@pytest.mark.parametrize("on_desk", [True, False])
def test_a_manuscript_that_arrives_late_is_not_drawn_over_the_desk(desk, on_desk):
    """Its record came after the desk was opened, and its one page took the place of the desk's texts."""
    w = desk
    if on_desk:
        w.btn_b_desk.click()
        w.browse_rd_shelf_input.setText("T-S 2")
        w.btn_rd_add.click()
    before = w.browse_text.toPlainText()
    w.on_browse_enriched_loaded(_SID, {"title": "a title", "marc": {}})
    _turns()
    after = w.browse_text.toPlainText()
    if not on_desk:
        assert "page 1" in after
        return
    assert after == before and "T-S 2 page 2" in after
    w.btn_rd_back.click()                                   # the page itself, once the desk is left
    assert w.browse_text.toPlainText().strip().endswith("page 1")


# -- the text's lines ---------------------------------------------------------------------------------------

def test_a_version_is_chosen_from_a_list_at_the_line(desk):
    w = desk
    w.btn_b_desk.click()
    w.browse_reading_desk_state.entries[0].sources = [
        {"id": 5, "doc_relation": "Edition", "source_scholar": "A. & B.", "content": "the edition"}]
    w._browse_rd_render()
    assert "the edition" in w.browse_text.toPlainText()
    w._on_browse_link_clicked(QUrl(f"genizah://rd-version/{_SID}"))
    menu = next(m for m in w.findChildren(QMenu) if m.isVisible())
    actions = menu.actions()
    assert [(a.text(), a.isChecked()) for a in actions] == [(f"{tr('Edition')}: A. && B.", True), ("V0.8 (HTR)", False)]
    actions[1].trigger()
    menu.close()
    assert "T-S 1 page 1" in w.browse_text.toPlainText() and "the edition" not in w.browse_text.toPlainText()


def test_the_pointer_is_a_hand_over_a_line_s_links(desk):
    w = desk
    w.btn_b_desk.click()
    _turns()
    viewport, text = w.browse_text.viewport(), w.browse_text

    def at(point):
        event = QMouseEvent(QEvent.Type.MouseMove, QPointF(point), QPointF(viewport.mapToGlobal(point)),
                            Qt.MouseButton.NoButton, Qt.MouseButton.NoButton, Qt.KeyboardModifier.NoModifier)
        from PyQt6.QtWidgets import QApplication
        QApplication.sendEvent(viewport, event)
        return viewport.cursor().shape()
    row = next(y for y in range(0, 60, 3) for x in range(0, viewport.width(), 5) if text.anchorAt(QPoint(x, y)))
    link = next(x for x in range(0, viewport.width(), 5) if text.anchorAt(QPoint(x, row)))
    assert at(QPoint(link, row)) == Qt.CursorShape.PointingHandCursor
    assert at(QPoint(viewport.width() // 2, viewport.height() - 5)) == Qt.CursorShape.IBeamCursor


def test_a_text_with_runs_of_spaces_has_its_line_numbers(desk):
    """Qt draws a run of spaces as one, so an edition's "[ 2      ]" matched no line of the text and the
    text had no numbers at all."""
    w = desk
    w.btn_b_desk.click()
    lines = ["[ 1      ] a", "  b  c", "d"]
    w.browse_reading_desk_state.entries[0].sources = [
        {"id": 5, "doc_relation": "Edition", "source_scholar": "A.", "content": "\n".join(lines)}]
    w._browse_rd_render()
    blocks, block = [], w.browse_text.document().firstBlock()
    while block.isValid():
        if block.userState() == 0:                          # of the first text: numbered in the gutter
            blocks.append(block.text())
        block = block.next()
    assert len(blocks) == 1 and blocks[0].split("\u2028")[0].strip().endswith("a") and "d" in blocks[0]


def test_a_words_place_on_browses_own_image_waits_for_browse(desk, monkeypatch):
    """The places are of Browse's page and its image: none on the desk, and they are back after it."""
    from PyQt6.QtGui import QPixmap

    from shared.word_positions import WORD, Mark
    from shared.word_positions_service import Overlay
    w, places = desk, desk.browse_word_places
    monkeypatch.setattr(places, "_provider", lambda: "nli")
    image = QPixmap(800, 400)
    image.fill(Qt.GlobalColor.white)
    w.browse_viewer.scroll_area.set_image(image)

    def found():
        box = ((0.1, 0.1), (0.4, 0.1), (0.4, 0.2), (0.1, 0.2))
        places._take(places._asked, [Overlay("nli", "kraken", 2.0, (Mark(0, 4, WORD, box),))])
        return bool(places._rows), not places.button.isHidden()
    assert found() == (True, True)
    w._browse_enter_reading_desk([{"sys_id": _SID, "shelfmark": "T-S 1", "sequence_order": 1}])
    assert found() == (False, False)
    w._browse_exit_reading_desk()
    assert found() == (True, True)
