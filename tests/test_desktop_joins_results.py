# -*- coding: utf-8 -*-
"""The desktop Joins Lab's results as they are shown (desktop/joins_results.py): the list, the pictures and the
table, the sizes of the pictures, the reader's marks, and what a result says of itself."""
from __future__ import annotations

import sys

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QImage, QMouseEvent  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QStyleOptionViewItem  # noqa: E402

from joins_lab_desktop import candidate, english, look_alike, make_pane, show, sid  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only


@pytest.fixture(autouse=True)
def in_english(monkeypatch):
    english(monkeypatch)
    monkeypatch.delenv("IMAGE_SCALE_ENABLED", raising=False)        # with it: test_desktop_joins_measures.py


@pytest.fixture
def pane(monkeypatch):
    return make_pane(monkeypatch)


def _on_screen(widget, width=900, height=640):
    """Laid out as in a window of that size, off the screen."""
    from desktop.joins_parts import lay_out_now
    widget.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    widget.resize(width, height)
    widget.show()
    QApplication.processEvents()
    lay_out_now()
    return widget


# -- the list and its pages -------------------------------------------------------------------------------

def test_a_page_of_results_is_drawn_in_parts_and_all_of_it(pane):
    from desktop.joins_results import FIRST, PER_PAGE, ResultRow
    show(pane, [])
    pane.results = [candidate(n) for n in range(1, 31)]
    pane.apply_filters()
    assert len(pane.cards) == FIRST                                 # the window answers before the rest are there
    for _ in range(50):
        QApplication.processEvents()
        if len(pane.cards) == PER_PAGE:
            break
    assert sorted(pane.cards) == list(range(PER_PAGE)) and all(isinstance(c, ResultRow) for c in pane.cards.values())
    order = [pane.view._rows_layout.itemAt(i).widget() for i in range(PER_PAGE)]
    assert [card.global_idx for card in order] == list(range(PER_PAGE))


def test_the_pages_of_the_list_turn(pane):
    show(pane, [candidate(n) for n in range(1, 31)])
    view = pane.view
    assert view.where.full_text.strip("\u2066\u2069") == "1–20" and not view.back.isEnabled()
    view.next.click()
    view.draw_all()
    assert [card.sid for card in pane.cards.values()] == [sid(n) for n in range(21, 31)]
    assert view.where.full_text.strip("\u2066\u2069") == "21–30" and not view.next.isEnabled()
    pane.filter_in.setText("T-S 7")
    pane.filters_changed()
    assert pane._page == 0 and view.pager.isHidden()                # one page: nothing to turn


def test_the_drawing_of_a_page_left_behind_stops(pane):
    show(pane, [candidate(n) for n in range(1, 31)])
    pane.render_results()                                           # the first part of the page
    pane.set_view("table")
    for _ in range(30):
        QApplication.processEvents()
    assert pane.cards == {} and not pane.view._drawing.isActive()


# -- a result ---------------------------------------------------------------------------------------------

def test_a_result_shows_the_words_found(pane):
    show(pane, [candidate(1, text="שורה ראשונה\nאמר רבי עקיבא\nשורה שלישית", highlight_pattern="רבי")])
    words = pane.cards[0].words.text()
    assert "רבי</span>" in words and words.count("<span") == 1 and "dir='rtl'" in words


def test_a_result_of_the_tear_says_how_many_places_fit(pane):
    show(pane, [candidate(1)])
    pane._runs["text"].fits = {pane.results[0].key: {"places": 2, "of": 3, "lines": [["אמר רבי", [[0, 3]]]]}}
    pane.render_results()
    assert "2 of 3 places" in [getattr(label, "full_text", label.text()) for label in pane.cards[0].findChildren(QLabel)]
    assert "אמר</span> רבי" in pane.cards[0].words.text()


def test_the_badges_say_how_a_result_was_found():
    from dataclasses import replace

    from desktop.joins_results import badge_of
    from genizah_core import tr
    plain = candidate(1)
    assert badge_of(plain) == (None, "")
    assert badge_of(look_alike(2)) == ("compare", tr("visual similarity"))
    icon, said = badge_of(replace(plain, via_other_side=True, via_vs=True))
    assert icon not in (None, "compare") and "other side" in said   # the other side is said before the likeness


def test_a_marks_second_press_takes_it_off_and_every_page_of_the_manuscript_follows(pane):
    show(pane, [candidate(1, page=1), candidate(1, page=2), candidate(2)])
    first, second, other = (pane.cards[i] for i in range(3))
    first.marks.buttons["yes"].click()
    assert pane.wb.triage == {sid(1): "yes"}
    assert first.marks.buttons["yes"].isChecked() and second.marks.buttons["yes"].isChecked()
    assert not other.marks.buttons["yes"].isChecked()
    second.marks.buttons["no"].click()
    assert pane.wb.triage == {sid(1): "no"} and not first.marks.buttons["yes"].isChecked()
    first.marks.buttons["no"].click()
    assert pane.wb.triage == {} and not second.marks.buttons["no"].isChecked()


def test_a_double_press_opens_compare_but_not_on_a_button_or_the_box(pane, monkeypatch):
    opened = []
    monkeypatch.setattr(pane, "open_compare", opened.append)
    show(pane, [candidate(1), candidate(2)])
    _on_screen(pane)
    card = pane.cards[1]

    def press_twice(at):
        event = QMouseEvent(QMouseEvent.Type.MouseButtonDblClick, QPointF(at), card.mapToGlobal(QPointF(at)),
                            Qt.MouseButton.LeftButton, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier)
        card.mouseDoubleClickEvent(event)
    press_twice(card.words.geometry().center())
    assert opened == [1]
    press_twice(card._sel_chk.geometry().center())
    assert opened == [1]
    card.compare_btn.click()
    card.img.pressed.emit()
    assert opened == [1, 1, 1]


def test_a_results_pages_turn_with_its_picture_and_its_text(pane):
    read = []
    pane.read_text = lambda sys_id, page, done, _volume: read.append((sys_id, page, done))
    show(pane, [candidate(1, page=2, text="הדף הראשון")])
    card, finders = pane.cards[0], pane.made["PictureFinder"]
    before = len(finders)
    card._folio_next_btn.click()
    assert (finders[-1].args[2], len(finders)) == ([(0, sid(1), 3, "")], before + 1)
    assert "הדף הראשון" not in card.words.text()                    # that is page 2's
    card._folio_next_btn.click()
    assert [(s, page) for s, page, _done in read] == [(sid(1), 3), (sid(1), 4)]
    read[1][2]("עמוד ארבע")
    read[0][2]("עמוד שלוש")                                         # late: the reader has turned on
    assert "עמוד ארבע" in card.words.text() and card._folio_lbl.full_text.strip("\u2066\u2069") == "4"


def test_a_result_of_a_later_volume_turns_within_it(pane, monkeypatch):
    from desktop import joins_workers
    monkeypatch.setattr(joins_workers, "get_volumes_for_sys_id", lambda _sid: ["two", "of them"])
    read = []
    pane.read_text = lambda *what: read.append(what[:2] + what[3:])
    show(pane, [candidate(1, page=2, uid="IE2_P000002_FL22")])
    assert pane.made["PictureFinder"][-1].args[2] == [(0, sid(1), 2, "IE2")]
    pane.cards[0]._folio_next_btn.click()
    assert pane.made["PictureFinder"][-1].args[2] == [(0, sid(1), 3, "IE2")] and read == [(sid(1), 3, "IE2")]


def test_a_look_alike_has_its_text_read_when_it_is_drawn_and_never_all_of_them(pane):
    read = []
    pane.read_text = lambda sys_id, page, done, _volume: read.append((sys_id, page, done))
    show(pane, [look_alike(n) for n in range(1, 41)])
    read.clear()
    pane.render_results()
    pane.view.draw_all()
    assert [s for s, _p, _d in read] == [sid(n) for n in range(1, 21)]
    read[0][2]("שורה א\nשורה ב")
    assert "שורה א" in pane.cards[0].words.text()


# -- the pictures --------------------------------------------------------------------------------------------

def _picture():
    image = QImage(60, 80, QImage.Format.Format_RGB32)
    image.fill(0xFF886644)
    return image


def test_a_picture_reaches_its_own_result_and_only_the_page_it_is_of(pane):
    show(pane, [candidate(1), candidate(2)])
    finder, loaders = pane.made["PictureFinder"][-1], pane.made["ImageLoaderThread"]
    finder.resolved.emit(0, 1, "https://h/1.jpg")
    finder.resolved.emit(1, 1, "")
    loaders[1].load_failed.emit()
    assert [loader.args[0] for loader in loaders] == ["https://h/1.jpg", ""]
    assert pane.cards[1].img.said() == "No image"
    late = loaders[0]
    pane.cards[0]._turn_to(2)
    late.image_loaded.emit(_picture())
    assert pane.cards[0].img.pixmap() is None                      # it is page 1's
    finder.resolved.emit(0, 2, "https://h/2.jpg")
    loaders[-1].image_loaded.emit(_picture())
    assert pane.cards[0].img.pixmap() is not None


def test_the_size_of_the_pictures_is_kept_and_only_where_there_are_any(pane, monkeypatch):
    from desktop import joins_pane
    kept = []
    monkeypatch.setattr(joins_pane.lab, "_save_card_size", kept.append)
    show(pane, [candidate(1)])
    view = pane.view
    sides = {pane.card_size: pane.cards[0].img.width()}
    view.larger.click()
    view.larger.click()
    sides[pane.card_size] = pane.cards[0].img.width()
    assert kept == ["l", "xl"] and not view.larger.isEnabled() and sides["xl"] > sides["m"]
    assert pane.made["PictureFinder"][-1].args[3] == 900            # asked for as large as it is shown
    pane.set_view("table")
    assert view.sizes.isHidden()
    pane.set_view("pictures")
    assert not view.sizes.isHidden()


@pytest.mark.parametrize("stored, size", [("l", "l"), ("huge", "m"), (None, "m"), (3, "m")])
def test_a_kept_size_that_cannot_be_read_is_the_middle_one(stored, size, monkeypatch):
    from desktop import join_workbench as lab
    monkeypatch.setattr(lab, "load_app_config", lambda: {lab.CARD_SIZE_CONFIG_KEY: stored})
    assert lab._load_card_size() == size


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("size", ["s", "m", "l", "xl"])
@pytest.mark.parametrize("view", ["rows", "pictures"])
def test_no_button_of_a_result_is_cut_or_lies_on_another(pane, monkeypatch, view, size, lang):
    english(monkeypatch, lang)
    pane = make_pane(monkeypatch)
    pane.card_size, pane.view_mode = size, view
    show(pane, [candidate(n) for n in range(1, 8)])
    _on_screen(pane, 760, 620)
    pane.view.draw_all()
    for card in pane.cards.values():
        buttons = [card.compare_btn, *card.marks.buttons.values(), *card.actions.values()]
        places = [button.rect().translated(button.mapTo(card, button.rect().topLeft())) for button in buttons]
        assert all(card.rect().contains(place) for place in places)
        assert not any(a.intersects(b) for i, a in enumerate(places) for b in places[i + 1:])
        assert all(b.width() >= b.minimumSizeHint().width() for b in buttons if b.text()), size


def test_the_pictures_stand_side_by_side_by_the_room(pane):
    pane.view_mode = "pictures"
    show(pane, [candidate(n) for n in range(1, 13)])
    _on_screen(pane, 800, 600)
    narrow = pane.view._across
    pane.resize(1500, 600)
    QApplication.processEvents()
    assert 1 < narrow < pane.view._across


@pytest.mark.parametrize("view", ["rows", "pictures"])
def test_a_card_says_the_material_too(pane, view):
    pane.view_mode = view
    found = candidate(1)
    show(pane, [found], {found.key: {"domain": "Bible", "width_cm": 13.2, "height_cm": 18.4, "material": "Parchment"}})
    about = pane.cards[0].about()
    assert about.index("Bible") < about.index("13.2×18.4") < about.index("Parchment")


# -- the table --------------------------------------------------------------------------------------------------

@pytest.fixture
def table(pane):
    pane.view_mode = "table"
    found = [candidate(1, page=3, text="אמר רבי עקיבא", highlight_pattern="רבי"), look_alike(2)]
    pane.wb.triage[sid(1)] = "yes"
    show(pane, found, {found[0].key: {"domain": "Bible", "width_cm": 13.2, "height_cm": 18.4, "material": "Paper"}})
    _on_screen(pane)
    return pane.view.table


def _row(table, at):
    return [table.item(at, place).text() if table.item(at, place) else None for place in range(table.columnCount())]


def test_the_table_has_every_result_on_one_line(table, pane):
    assert [table.horizontalHeaderItem(at).text() for at in range(table.columnCount())] == [
        "", "Shelfmark", "Library", "Domain", "Text", "Material", "Size", "Page", "Your marks"]
    said = _row(table, 0)
    assert said[1:4] == ["T-S 1", "CUL", "Bible"] and "13.2×18.4" in said[6] and said[7:] == ["3", "Fits"]
    assert "רבי</span>" in table.cellWidget(0, table.TEXT).text()
    # A look-alike's badge: at its cell's end, said by the pointer and to a screen reader, no word of its own
    cell = table.item(1, table.SHELF)
    assert cell.text() == "T-S 2" and not cell.icon().isNull() and cell.toolTip() == "visual similarity"
    assert cell.data(Qt.ItemDataRole.AccessibleTextRole) == "T-S 2: visual similarity"
    option = QStyleOptionViewItem()
    table.itemDelegateForColumn(table.SHELF).initStyleOption(option, table.model().index(1, table.SHELF))
    assert option.decorationPosition == QStyleOptionViewItem.Position.Right


def test_the_tables_boxes_are_the_lists(table, pane):
    table.item(1, table.TICK).setCheckState(Qt.CheckState.Checked)
    assert [c.sys_id for c in pane.ticked()] == [sid(2)] and pane.view.ticked.text() == "1 selected"
    table.horizontalHeader().sectionClicked.emit(table.TICK)
    assert len(pane.ticked()) == 2
    table.horizontalHeader().sectionClicked.emit(table.TICK)
    assert pane.ticked() == [] and table.item(1, table.TICK).checkState() == Qt.CheckState.Unchecked


def test_a_mark_changes_in_the_table(table, pane):
    pane.wb.mark(sid(1), "no")
    assert table.item(0, table.MARK).text() == "No"
    pane.wb.mark(sid(1), "no")
    assert table.item(0, table.MARK).text() == ""


def test_a_line_pressed_twice_opens_compare(table, pane, monkeypatch):
    opened = []
    monkeypatch.setattr(pane, "open_compare", opened.append)
    table.cellDoubleClicked.emit(1, table.SHELF)
    table.cellDoubleClicked.emit(1, table.TICK)                     # a box pressed twice is a box
    assert opened == [1]


# -- the right button's menu --------------------------------------------------------------------------------------

def test_the_menu_does_what_the_buttons_do(pane, monkeypatch):
    done = []
    monkeypatch.setattr(pane, "act", lambda key, c, button=None: done.append((key, c.sys_id)))
    monkeypatch.setattr(pane, "open_compare", lambda at: done.append(("compare", at)))
    show(pane, [candidate(1)])
    menu = pane.cards[0].context_menu()
    actions = [action for action in menu.actions() if not action.isSeparator()]
    for action in actions[:6]:
        action.trigger()
    assert done == [("compare", 0)] + [(key, sid(1)) for key in ("browse", "list", "puzzle", "join", "work")]
    actions[6].trigger()
    assert [action.text() for action in actions[6:]] == ["Fits", "Maybe", "No"] and pane.wb.triage == {sid(1): "yes"}
