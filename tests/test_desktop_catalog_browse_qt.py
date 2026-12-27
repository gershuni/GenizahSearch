# -*- coding: utf-8 -*-
"""The desktop's Browse by Identification (desktop/catalog_browse.py): what narrows the list on the
card over it, what a manuscript is in the column, what is said of the results over the table. The
real tab on a window made without __init__, over the small catalogue of tests/criteria_sidecar.py."""
import os
import sys
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QEvent, QObject, QPoint, QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QMouseEvent  # noqa: E402
from PyQt6.QtWidgets import QApplication, QComboBox, QHBoxLayout, QLineEdit, QMainWindow, QPushButton, QTabWidget, QWidget  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from criteria_sidecar import A, B, UNIVERSE, build_criteria_sidecar  # noqa: E402

import genizah_app  # noqa: E402
import genizah_core  # noqa: E402
from desktop import catalog_browse, theme  # noqa: E402
from desktop.search_scope import scope_of  # noqa: E402
from desktop.widgets import shelfmark_tree_picker  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from shared import fjms_service  # noqa: E402
from shared.fjms_service import FjmsService  # noqa: E402

_APP = QApplication.instance() or QApplication([])
ARROW = "  \u25be"


class _Meta:
    """The MetadataManager methods the tab uses."""

    def corpus_sys_ids(self, timeout=30.0):
        return UNIVERSE

    def get_library_for_id(self, sid):
        return "CUL"

    def get_meta_for_id(self, sid):
        return f"T-S {sid[-8:-6]}", ""


@pytest.fixture(autouse=True)
def svc(tmp_path, monkeypatch):
    path = build_criteria_sidecar(tmp_path / "c.db")
    monkeypatch.setenv("GENIZAH_FJMS_DB_PATH", path)
    service = FjmsService(db_path=path)
    monkeypatch.setattr(fjms_service, "_default_service", service)
    # The window's own event filter reads widgets of tabs that are not built here.
    monkeypatch.setattr(GenizahGUI, "eventFilter", lambda self, watched, event: False)
    # A question's window would wait for an answer that no test gives.
    monkeypatch.setattr(genizah_app.QMessageBox, "warning", staticmethod(lambda *a, **k: pytest.fail(f"warned: {a[1:]}")))
    for module in (genizah_core, genizah_app, catalog_browse):
        monkeypatch.setattr(module, "CURRENT_LANG", "en")
    # No picture is fetched.
    monkeypatch.setattr(shelfmark_tree_picker, "_thumbnail_image", lambda sid, meta, width=0: None)
    yield service
    service.close()


class _Refreshes(list):
    """What each refresh asked for; ``answer`` gives the last one its reply."""


@pytest.fixture
def asked(monkeypatch):
    made = _Refreshes()

    class _Worker(QObject):
        def __init__(self, parent, **kwargs):
            super().__init__()
            made.append(kwargs)
            self.done = SimpleNamespace(connect=lambda fn: setattr(made, "answer", fn))

        def start(self):
            pass

        def read(self):                                              # off the UI thread, where a list is read whole
            return made.whole()
    monkeypatch.setattr(genizah_app, "_CatalogRefreshWorker", _Worker)
    return made


def _turns():
    for _ in range(6):
        QApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete.value)
        QApplication.processEvents()


@pytest.fixture
def tab():
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w.meta_mgr, w.lists_mgr = _Meta(), None
    w.open_help_center = lambda anchor=None: None
    w._schedule_session_save = lambda: None
    w.pre_search_filters, w.pre_search_restrict_sys_ids = {}, None
    w.panel = w.create_catalog_browse_tab()
    w.panel.resize(1240, 760)
    w.panel.show()
    _turns()
    w.panel.resize(1240, 760)                                        # Windows can show a new window at half its size
    _turns()
    yield w
    w.panel.close()


def _rows(n, start=1):
    return [{"sys_id": f"99{i:07d}0205171", "copy_span": "1050"} for i in range(start, start + n)]


def _answer(asked, rows=(), total=0, **more):
    asked.answer({"data": {"results": list(rows), "total": total}, **more})
    _turns()


def _chips(w):
    """Each chip's words, without its mark, and whether it is the red one."""
    row = w._catalog_chips_layout
    chips = [row.itemAt(i).widget() for i in range(row.count())]
    assert chips[-1] is w._catalog_clear_all_btn                     # after the last of them
    return [(c._label.replace("&&", "&"), c.property("role") == theme.CHIP_NOT_ROLE) for c in chips[:-1]]


def _chip(w, text):
    row = w._catalog_chips_layout
    return next(c for c in (row.itemAt(i).widget() for i in range(row.count())) if text in c.text())


def _menu(button):
    menu = button.menu()
    menu.aboutToShow.emit()
    return {action.text(): action for action in menu.actions()}


# -- the card ---------------------------------------------------------------------------------

def test_what_narrows_the_list_is_on_the_card_and_what_a_manuscript_is_in_the_column(tab, asked):
    """The column held three lists, two boxes, two more filters, the library's button and a sentence
    of its own, in a scroll area with scrolling lists in it."""
    column = tab.catalog_domain_tree.parentWidget().parentWidget()
    assert column.count() == 3                                       # domain, author, work
    assert not column.findChildren(QComboBox) and len(column.findChildren(QLineEdit)) == 2
    top = tab.catalog_results_table.mapTo(tab.panel, QPoint(0, 0)).y()
    for widget in (tab._catalog_text_mode, tab._catalog_text_input, tab._catalog_library_filter_btn,
                   tab._catalog_pgp_filter_btn, tab._catalog_editions_filter_btn, tab._catalog_criteria_btn):
        assert widget.isVisible() and not column.isAncestorOf(widget)
        assert widget.mapTo(tab.panel, QPoint(0, 0)).y() < top
    assert not tab._catalog_chips_widget.isVisible()                 # nothing is on: no empty line


def test_a_filters_button_says_its_state_and_its_menu_sets_it(tab, asked):
    button = tab._catalog_pgp_filter_btn
    assert button.text() == "PGP: all" + ARROW and button.accessibleName() == "PGP: all"
    menu = _menu(button)
    assert list(menu) == ["All", "With a record", "Without a record"]
    assert [a.text() for a in menu.values() if a.isChecked()] == ["All"]
    menu["All"].trigger()
    assert not asked                                                 # what is on already: nothing to list
    tab._catalog_current_page = 3
    _menu(button)["Without a record"].trigger()
    assert (asked[-1]["pgp_filter"], asked[-1]["offset"]) == ("no_pgp", 0)      # from the first page
    assert button.text() == "PGP: without a record" + ARROW
    assert _chips(tab) == [("PGP: without a record", True)]          # said at once, not with the answer
    _menu(tab._catalog_editions_filter_btn)["With one"].trigger()
    assert asked[-1]["editions_filter"] == "has_edition"
    assert _chips(tab)[-1] == ("Scholarly transcription: with one", False)


def test_the_words_are_read_as_the_list_beside_the_box_says(tab, asked):
    """Two words typed under "All words" were one phrase; each is a word of its own, and what stands
    between commas stays together."""
    box = tab._catalog_text_input
    tab._catalog_text_mode.setCurrentIndex(tab._catalog_text_mode.findData("all"))
    assert "commas" in box.toolTip()
    box.setText("ketubba  Fustat")
    box.returnPressed.emit()
    assert asked[-1]["text_all"] == ["ketubba", "Fustat"] and box.text() == ""
    box.setText("ketubba, bill of sale")
    (add,) = box.actions()                                           # the button in the box does it too
    add.trigger()
    assert asked[-1]["text_all"] == ["ketubba", "Fustat", "bill of sale"]       # none twice
    tab._catalog_text_mode.setCurrentIndex(tab._catalog_text_mode.findData("not"))
    box.setText("letter")
    box.returnPressed.emit()
    assert asked[-1]["text_not"] == ["letter"]
    assert _chips(tab) == [("All words: ketubba", False), ("All words: Fustat", False),
                           ("All words: bill of sale", False), ("Without the words: letter", True)]
    before = len(asked)
    box.setText("  ")
    box.returnPressed.emit()
    assert len(asked) == before
    _chip(tab, "Fustat").click()
    assert asked[-1]["text_all"] == ["ketubba", "bill of sale"]


def _title(w):
    return catalog_browse.title_of(w).replace(chr(0x2068), "").replace(chr(0x2069), "")


def test_the_title_says_what_the_list_is_of(tab, asked, monkeypatch):
    """Over the Manuscript Viewer: each filter by its name, the libraries in full."""
    monkeypatch.setattr(catalog_browse, "domain_name", lambda _w, key: "Polemics")
    monkeypatch.setattr(catalog_browse, "name_of", lambda _w, kind, _key: {"author": "Saadia", "work": "Emunot"}[kind])
    assert _title(tab) == "All the shelfmarks"
    tab._catalog_current_domain = "d"
    tab._catalog_library_filter, tab._catalog_library_mode = ["RNL"], "show_only"
    tab._catalog_text_all = ["Karaites"]
    assert _title(tab) == "Domain: Polemics, Library: The National Library of Russia, Text filter: Karaites"
    tab._catalog_library_filter, tab._catalog_library_mode = ["CUL", "RNL"], "exclude"
    tab._catalog_text_all, tab._catalog_text_any, tab._catalog_text_not = ["a", "b c"], ["d", "e"], ["f"]
    tab._catalog_current_author, tab._catalog_current_work, tab._catalog_pgp_filter = "a", "w", "no_pgp"
    title = _title(tab)
    assert title.startswith("Domain: Polemics, Author: Saadia, Work / Title: Emunot, Without the library: ")
    assert title.endswith("The National Library of Russia, Text filter: a + b c, Any of the words: d, e, "
                          "Without the words: f, PGP: without a record")
    tab._catalog_library_filter = ["CUL", "RNL", "JTS", "BL"]
    assert "Library: 4 left out" in _title(tab)


def test_an_exact_phrase_is_the_first_choice_and_the_default(tab, asked):
    """As in the title filters: the text as typed, commas and all, is one phrase."""
    modes, box = tab._catalog_text_mode, tab._catalog_text_input
    assert [modes.itemText(i) for i in range(modes.count())] == [
        "Exact phrase", "All words", "Any of the words", "Without the words"]
    assert modes.currentText() == "Exact phrase" and not box.toolTip()
    for text in ("bill of sale", "Fustat, 1063"):
        box.setText(f" {text} ")
        box.returnPressed.emit()
    assert asked[-1]["text_all"] == ["bill of sale", "Fustat, 1063"] and box.text() == ""
    assert _chips(tab) == [("Exact phrase: bill of sale", False), ("Exact phrase: Fustat, 1063", False)]
    modes.setCurrentIndex(modes.findData("any"))
    box.setText("letter list")
    box.returnPressed.emit()
    assert asked[-1]["text_any"] == ["letter", "list"]
    modes.setCurrentIndex(modes.findData("all"))
    box.setText("ketubba, bill of sale")                             # the last choice names the chip
    box.returnPressed.emit()
    assert [text for text, _out in _chips(tab)] == [
        "All words: bill of sale", "Exact phrase: Fustat, 1063", "All words: ketubba",
        "Any of the words: letter", "Any of the words: list"]
    _chip(tab, "1063").click()
    assert asked[-1]["text_all"] == ["bill of sale", "ketubba"]


def test_the_box_shows_its_example_whole(tab):
    box = tab._catalog_text_input
    for level in (0, len(theme.TEXT_STEPS) - 1):
        theme.set_text_level(_APP, level)
        _turns()
        letters = box.fontMetrics().horizontalAdvance(box.placeholderText())
        assert box.width() - letters >= 20, (level, box.width(), letters)       # and its button beside it
    theme.set_text_level(_APP, 0)


def test_the_librarys_state_is_in_words_and_its_chip_says_which(tab, asked):
    button = tab._catalog_library_filter_btn
    assert button.text() == "Library: all" + ARROW
    tab._catalog_library_filter, tab._catalog_library_mode = ["CUL", "JTS"], "show_only"
    tab._catalog_update_chips()
    assert button.text() == "Library: only 2" + ARROW and _chips(tab) == [("Library: CUL, JTS", False)]
    tab._catalog_library_filter, tab._catalog_library_mode = ["CUL", "JTS", "BL", "AIU"], "hide"
    tab._catalog_update_chips()
    assert button.text() == "Library: 4 left out" + ARROW
    assert _chips(tab) == [("Library: 4 left out", True)]
    chip = _chip(tab, "left out")
    assert chip.toolTip() == "CUL, JTS, BL, AIU"
    chip.click()
    assert (tab._catalog_library_filter, asked[-1]["library_filter"]) == ([], [])


def test_the_chips_stay_while_the_list_is_read(tab, asked):
    """They are asked for when the list is and again with its answer: made anew each time, they
    would blink."""
    tab._catalog_text_all = ["ketubba", "Fustat"]
    tab._catalog_list_again()
    chip = _chip(tab, "Fustat")
    _answer(asked, _rows(3), 3)
    assert _chip(tab, "Fustat") is chip and chip.isVisible()
    _chip(tab, "ketubba").click()
    assert _chips(tab) == [("All words: Fustat", False)]


def test_clear_the_filters_clears_them_all(tab, asked):
    tab._catalog_current_domain, tab._catalog_text_any = "Liturgy", ["x"]
    tab._catalog_pgp_filter, tab._catalog_library_filter = "has_pgp", ["CUL"]
    tab._catalog_criteria = {"lines": {"source": "either", "min": 20, "max": 25}}
    tab._catalog_update_chips()
    assert len(_chips(tab)) == 5 and tab._catalog_criteria_btn.text() == "Manuscript features (1)" + ARROW
    tab._catalog_clear_all_btn.click()
    last = asked[-1]
    assert not any(last[k] for k in ("domain", "text_any", "library_filter", "criteria"))
    assert last["pgp_filter"] == "all" and last["refresh_authors"] and last["refresh_works"]
    assert _chips(tab) == [] and not tab._catalog_chips_widget.isVisible()
    assert tab._catalog_criteria_btn.text() == "Manuscript features" + ARROW


# -- the column -------------------------------------------------------------------------------

_TREE = {"Documentary": {"parent_domain_heb": "\u05de\u05e1\u05de\u05db\u05d9\u05dd", "count": 28276, "children": [
    {"domain": "Letters", "domain_heb": "\u05de\u05db\u05ea\u05d1\u05d9\u05dd", "count": 12562, "children": [
        {"domain": "Private", "domain_heb": "\u05e4\u05e8\u05d8\u05d9", "count": 7}]}]}}


def test_a_domains_chip_has_the_trees_name_for_it(tab, asked, monkeypatch):
    """The chip showed the English key in the Hebrew interface."""
    monkeypatch.setattr(genizah_app, "CURRENT_LANG", "he")
    tab._catalog_current_domain = "Private"
    tab._catalog_update_chips()
    assert _chips(tab) == [("Domain: Private", False)]                # the tree is not read yet
    tab._catalog_render_tree(_TREE, 5)
    assert _chips(tab) == [("Domain: \u05e4\u05e8\u05d8\u05d9", False)]
    tree = tab.catalog_domain_tree
    assert not tree.topLevelItem(0).isExpanded()                     # closed at first: the domains in sight
    tab._catalog_select_domain_in_tree("Private")
    assert tree.topLevelItem(0).isExpanded() and tree.topLevelItem(0).child(0).isExpanded()
    assert tree.currentItem().data(0, Qt.ItemDataRole.UserRole) == "Private"


def test_other_is_asked_for_and_named_with_the_domain_it_stands_under(tab, asked):
    """It stands under fifteen domains: a click on any of them listed all of them."""
    other = lambda n: {"domain": "Other", "domain_heb": "", "count": n}                 # noqa: E731
    tab._catalog_render_tree({
        "Kabbalah": {"parent_domain_heb": "", "count": 2540, "children": [other(10)]},
        "Rabbinic": {"parent_domain_heb": "", "count": 1857, "children": [
            {"domain": "Midrash", "domain_heb": "", "count": 1857, "children": [other(3)]}, other(5)]}}, 0)
    tree = tab.catalog_domain_tree
    rabbinic = tree.topLevelItem(1)
    for item, key in ((tree.topLevelItem(0).child(0), "Other (Kabbalah)"), (rabbinic.child(1), "Other (Rabbinic)"),
                      (rabbinic.child(0).child(0), "Other (Midrash)"), (rabbinic.child(0), "Midrash")):
        tab._catalog_on_domain_select(item)
        assert asked[-1]["domain"] == key and _chips(tab) == [(f"Domain: {key}", False)]
        assert item.text(0) in ("Other", "Midrash")


def test_the_trees_numbers_leave_out_what_no_list_shows(tab, asked):
    """The catalogue has a manuscript that the corpus has not."""
    tab._catalog_render_tree(_TREE, 5)
    tree = tab.catalog_domain_tree
    numbers = lambda: (tree.topLevelItem(0).text(1), tree.topLevelItem(0).child(0).text(1))    # noqa: E731
    assert numbers() == ("28,276", "12,562")
    tab._catalog_add_uncatalogued_entry(0, {"Documentary": 1, "Letters": 1000, "Not in the tree": 3})
    assert numbers() == ("28,275", "11,562") and tree.topLevelItemCount() == 2          # no entry for none
    tab._catalog_add_uncatalogued_entry(7)
    assert numbers() == ("28,275", "11,562") and tree.topLevelItem(2).text(1) == "7"


def test_the_numbers_of_the_domains_come_from_the_corpus_off_the_ui_thread(monkeypatch):
    class _Service:
        def catalogued_ids(self):
            return frozenset({"1", "2", "OUT"})

        def domain_numbers(self, sys_ids):
            return {"Letters": len(sys_ids)} if sys_ids == {"OUT"} else {}
    monkeypatch.setattr(fjms_service, "get_fjms_service", lambda thread_safe=False: _Service())
    said = []
    worker = genizah_app._CatalogUncataloguedWorker(
        SimpleNamespace(corpus_sys_ids=lambda: frozenset({"1", "2", "3", "4"})))
    worker.counted.connect(lambda *args: said.append(args))
    worker.run()
    assert said == [(2, {"Letters": 1})]


def test_browses_line_of_domains_leads_to_the_one_it_names(monkeypatch):
    service = SimpleNamespace(is_available=lambda: True, get_domains=lambda sys_id: [
        {"domain": "Other", "domain_heb": "", "parent_domain": "Kabbalah"},
        {"domain": "Letters", "domain_heb": "", "parent_domain": "Documentary"}])
    monkeypatch.setattr(fjms_service, "get_fjms_service", lambda thread_safe=False: service)
    html = GenizahGUI._build_fjms_domain_html(SimpleNamespace(), "990001", "black")
    assert "href='domain:Other (Kabbalah)'" in html and "href='domain:Letters'" in html


def test_a_number_that_is_no_domain_cannot_be_chosen(tab, asked):
    tab._catalog_render_tree(_TREE, 5)
    item = tab.catalog_domain_tree.topLevelItem(1)
    assert item.text(0) == "Unclassified" and not item.flags() & Qt.ItemFlag.ItemIsSelectable
    tab._catalog_on_domain_select(item)
    assert not asked


def _drawn(widget, rect=None):
    """As it is drawn, one pixel to each of its own at any scale of the screen."""
    rect = rect or widget.rect()
    return widget.grab(rect).toImage().scaled(rect.size())


def _painted(view, item):
    """The columns of *item*'s row that are not its background."""
    image = _drawn(view.viewport(), view.visualItemRect(item))
    ground = image.pixel(1, 1)
    return [x for x in range(image.width()) if any(image.pixel(x, y) != ground for y in range(image.height()))]


@pytest.mark.parametrize("rtl", [False, True])
def test_a_lists_names_are_at_one_side_and_its_numbers_at_the_other(tab, asked, rtl):
    """ "name  (n)" ran on: the numbers of a list stood each at its own place, and a long name
    pushed its number out of the list."""
    tab.panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
    names = tab.catalog_author_list
    names.addItems(["Saadia  (76)", "M" * 80 + "  (1,234)", "One (of two)  (3)", "No number"])
    _turns()
    width = names.viewport().width()
    assert names.horizontalScrollBar().maximum() == 0
    for row, letters in enumerate(("76", "1,234", "3", "")):
        drawn = _painted(names, names.item(row))
        if rtl:
            drawn = [width - 1 - x for x in reversed(drawn)]
        assert drawn[0] <= 12, row                                   # the name, from the near side
        if letters:
            assert drawn[-1] >= width - 14, row                      # the number, at the far one
            start = width - 6 - names.fontMetrics().horizontalAdvance(letters)
            assert not [x for x in drawn if start - 8 < x < start - 2], row     # and room between them
        else:
            assert drawn[-1] < width / 2


# -- the results ------------------------------------------------------------------------------

AUTHORS = [{"person_id": 10, "eng_desc": "Moses b. Maimon", "heb_desc": "משה בן מימון", "count": 6},
           {"person_id": 20, "eng_desc": "Saadiah Gaon", "heb_desc": "סעדיה גאון", "count": 4}]
WORKS = [{"title_id": 100, "eng_title": "Mishneh Torah", "org_title": "משנה תורה", "count": 5}]


def test_the_authors_and_the_works_are_those_the_filters_leave(tab, asked):
    """Every filter reads both lists again; a choice in one of them leaves what it was chosen from."""
    tab._catalog_list_again()
    _answer(asked, authors=AUTHORS, works=WORKS)
    lists = lambda: (asked[-1]["refresh_authors"], asked[-1]["refresh_works"])      # noqa: E731

    _menu(tab._catalog_pgp_filter_btn)["With a record"].trigger()
    assert lists() == (True, True)
    _answer(asked, authors=AUTHORS, works=WORKS)
    tab._catalog_text_input.setText("ketubba")
    tab._catalog_text_input.returnPressed.emit()
    assert lists() == (True, True)
    _answer(asked, authors=AUTHORS, works=WORKS)
    tab.catalog_author_list.itemClicked.emit(tab.catalog_author_list.item(1))
    assert asked[-1]["author"] == "20" and lists() == (False, True)
    _answer(asked, works=WORKS)
    tab.catalog_work_list.itemClicked.emit(tab.catalog_work_list.item(0))
    assert asked[-1]["work"] == "100" and lists() == (False, False)
    _answer(asked)
    tab._catalog_next_btn.setEnabled(True)
    tab._catalog_next_btn.click()
    assert lists() == (False, False)                                    # another page of the same list
    _answer(asked)
    _chip(tab, "ketubba").click()
    assert lists() == (True, True)


def test_the_chosen_author_keeps_a_name_and_its_mark_when_the_lists_change(tab, asked):
    tab._catalog_list_again()
    _answer(asked, authors=AUTHORS, works=WORKS)
    tab.catalog_author_list.itemClicked.emit(tab.catalog_author_list.item(1))
    _answer(asked, works=WORKS)
    tab._catalog_list_again()
    _answer(asked, authors=[AUTHORS[0], {**AUTHORS[1], "count": 0}], works=[])
    assert tab.catalog_author_list.currentItem().text() == "Saadiah Gaon  (0)"
    assert tab.catalog_author_list.count() == 2                         # once
    assert ("Author: Saadiah Gaon", False) in _chips(tab)
    _chip(tab, "Saadiah").click()
    _answer(asked, authors=AUTHORS, works=WORKS)
    assert tab.catalog_author_list.currentItem() is None and not tab.catalog_author_list.selectedItems()


@pytest.mark.parametrize("count", [0, 1])
def test_the_chosen_author_has_a_place_past_the_most_names_a_list_shows(tab, asked, count):
    most = catalog_browse.NAMES_MOST
    tab._catalog_list_again()
    _answer(asked, authors=AUTHORS, works=WORKS)
    tab.catalog_author_list.itemClicked.emit(tab.catalog_author_list.item(1))
    _answer(asked, works=WORKS)
    others = [{"person_id": 1000 + i, "eng_desc": f"Other {i}", "heb_desc": "", "count": 9} for i in range(most + 5)]
    tab._catalog_list_again()
    _answer(asked, authors=[*others, {**AUTHORS[1], "count": count}, AUTHORS[0]], works=[])
    names = tab.catalog_author_list
    _turns()
    assert names.count() == most and names.item(most - 2).text() == f"Other {most - 2}  (9)"
    assert names.currentItem() is names.item(most - 1) and names.currentItem().text() == f"Saadiah Gaon  ({count})"
    assert names.viewport().rect().contains(names.visualItemRect(names.currentItem()).center())
    tab.catalog_author_input.setText("other")
    tab._catalog_author_timer.timeout.emit()
    assert names.count() == most and names.currentItem() is None       # the box finds what is typed, no other name


def test_the_box_over_a_list_finds_a_name_in_either_language(tab, asked):
    tab._catalog_list_again()
    _answer(asked, authors=AUTHORS, works=WORKS)
    names = lambda view: [view.item(i).text() for i in range(view.count())]         # noqa: E731
    for typed, found in (("סעדיה", ["Saadiah Gaon  (4)"]), ("moses", ["Moses b. Maimon  (6)"]), ("rashi", [])):
        tab.catalog_author_input.setText(typed)
        tab._catalog_author_timer.timeout.emit()
        assert names(tab.catalog_author_list) == found
    tab.catalog_work_input.setText("משנה")
    tab._catalog_work_timer.timeout.emit()
    assert names(tab.catalog_work_list) == ["Mishneh Torah  (5)"]


def test_the_lists_and_the_table_are_asked_with_the_same_filters(monkeypatch):
    """The worker itself: one set of filters for the authors, the works and the manuscripts."""
    said, got = {}, []

    class _Service:
        def get_browse_authors(self, domain=None, chosen=None, **filters):
            said["authors"] = (domain, chosen, filters)
            return AUTHORS

        def get_browse_works(self, domain=None, author=None, chosen=None, **filters):
            said["works"] = (domain, author, chosen, filters)
            return WORKS

        def get_browse_results(self, domain, author, work, offset, limit, **filters):
            said["table"] = (domain, author, work, offset, limit, filters)
            return {"results": [], "total": 0}

    monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda **_k: _Service())
    monkeypatch.setattr("shared.fjms_service.resolve_library_sys_ids", lambda codes, _meta: {"L", *codes})
    monkeypatch.setattr(genizah_app, "_get_catalog_filter_sets", lambda: ({"P"}, {"E"}))
    monkeypatch.setattr(genizah_app, "_catalog_corpus_ids", lambda _meta: frozenset({"P", "E"}))
    worker = genizah_app._CatalogRefreshWorker(
        None, "Bible", "20", "100", 50, 50, text_all=["a"], text_any=["b"], text_not=["c"], pgp_filter="has_pgp",
        editions_filter="no_edition", library_filter=["CUL"], library_mode="hide", criteria={"material": ["Paper"]})
    worker.done.connect(got.append)
    worker.run()
    assert got == [{"authors": AUTHORS, "works": WORKS, "data": {"results": [], "total": 0}}]
    filters = said["table"][-1]
    assert filters == dict(text_all=["a"], text_any=["b"], text_not=["c"], pgp_filter="has_pgp", pgp_sys_ids={"P"},
                           editions_filter="no_edition", edition_sys_ids={"E"}, library_codes=["CUL"],
                           library_sys_ids={"L", "CUL"}, library_mode="hide", criteria={"material": ["Paper"]},
                           universe=frozenset({"P", "E"}))
    assert said["table"][:-1] == ("Bible", "20", "100", 50, 50)
    assert said["authors"] == ("Bible", "20", filters) and said["works"] == ("Bible", "20", "100", filters)


def _line(w):
    return w._catalog_count_label.text(), w._catalog_page_label.text().strip("\u2066\u2069")


def _table(tab):
    """The whole list, as a table."""
    tab._catalog_list.choose_view("table")
    tab._catalog_list_again(whole=True)


def test_one_line_says_how_many_there_are_and_which_are_shown(tab, asked):
    tab._catalog_list_again(whole=True)
    assert _line(tab)[0] == "Loading..." and not tab._catalog_pages.isVisible()
    _answer(asked, _rows(50), 1234)
    assert _line(tab) == ("1,234 shelfmarks", "1\u201350")
    assert tab._catalog_pages.isVisible()
    assert (tab._catalog_prev_btn.isEnabled(), tab._catalog_next_btn.isEnabled()) == (False, True)
    tab._catalog_next_btn.click()
    # The count stands and the arrows stay where they are while the page is read.
    assert asked[-1]["offset"] == 50 and _line(tab) == ("1,234 shelfmarks", "51\u2013100")
    assert tab._catalog_pages.isVisible() and tab._catalog_wait_label.isVisible()
    assert not tab._catalog_next_btn.isEnabled()
    _answer(asked, _rows(50, 51), 1234)
    assert not tab._catalog_wait_label.isVisible()
    assert tab._catalog_prev_btn.isEnabled() and tab._catalog_next_btn.isEnabled()
    tab._catalog_prev_btn.click()
    assert asked[-1]["offset"] == 0
    for rows, total, said in ((_rows(3), 3, "3 shelfmarks"), (_rows(1), 1, "1 shelfmark"), ([], 0, "No results")):
        tab._catalog_list_again(whole=True)
        _answer(asked, rows, total)
        assert _line(tab)[0] == said and not tab._catalog_pages.isVisible()     # all of them are shown


def test_a_catalogue_that_could_not_be_read_offers_to_try_again(tab, asked):
    tab._catalog_start_async_refresh()
    _answer(asked, _rows(50), 1234)
    assert not tab._catalog_retry_btn.isVisible()
    tab._catalog_next_btn.click()
    asked.answer({"data": {"error": "x"}})
    _turns()
    assert "could not be listed" in _line(tab)[0] and tab._catalog_retry_btn.isVisible()
    assert not tab._catalog_pages.isVisible() and not tab._catalog_wait_label.isVisible()
    tab._catalog_retry_btn.click()
    assert asked[-1]["offset"] == 50 and _line(tab)[0] == "Loading..."          # the page asked for
    assert not tab._catalog_retry_btn.isVisible()


def test_a_rows_buttons_are_in_sight_without_the_mouse_over_it(tab, asked):
    _table(tab)
    _answer(asked, _rows(3), 3)
    for row in range(3):
        cell = tab.catalog_results_table.cellWidget(row, tab._CAT_COL_ACTIONS)
        buttons = [b for b in cell.findChildren(QWidget) if b.isVisible() and hasattr(b, "clicked")]
        assert len(buttons) == 4 and all(b.x() + b.width() <= cell.width() for b in buttons), row


def _drag_border(table, column, by):
    header = table.horizontalHeader()
    x = header.sectionViewportPosition(column) + header.sectionSize(column) - 1
    y = header.height() // 2
    left, none = Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier
    for kind, at, button, held in ((QEvent.Type.MouseButtonPress, x, left, left),
                                   (QEvent.Type.MouseMove, x + by, Qt.MouseButton.NoButton, left),
                                   (QEvent.Type.MouseButtonRelease, x + by, left, Qt.MouseButton.NoButton)):
        where = QPointF(at, y)
        QApplication.sendEvent(header.viewport(), QMouseEvent(
            kind, where, header.viewport().mapToGlobal(where), button, held, none))
    _turns()


def test_domain_and_identification_share_the_room_until_a_border_is_moved(tab, asked):
    table, domain, ident = tab.catalog_results_table, tab._CAT_COL_DOMAIN, tab._CAT_COL_IDENT
    _table(tab)
    _answer(asked, _rows(3), 3)
    for rows, width in ((3, 1240), (50, 1240), (50, 1100), (3, 1500)):          # 50 rows: a scroll bar
        tab._catalog_start_async_refresh()
        _answer(asked, _rows(rows), rows)
        tab.panel.resize(width, 760)
        _turns()
        assert table.verticalScrollBar().isVisible() is (rows == 50)
        assert abs(table.columnWidth(domain) - table.columnWidth(ident)) <= 2, (rows, width)
    _drag_border(table, domain, -60)
    moved = table.columnWidth(domain)
    assert moved < table.columnWidth(ident) - 80
    tab.panel.resize(1300, 760)
    _turns()
    assert table.columnWidth(domain) == moved                        # the user's


# -- the tab's first opening ------------------------------------------------------------------

def test_the_tabs_first_opening_lists_the_manuscripts_once(tab, asked, monkeypatch):
    """It read the domains only: the list stayed on "Loading..." until a filter was chosen."""
    tab.tabs, tab.catalog_browse_tab, other = QTabWidget(), tab.panel, QWidget()
    tab.tabs.addTab(other, "a")
    tab.tabs.addTab(tab.panel, "b")
    monkeypatch.setattr(tab, "_telemetry_ready", lambda: False, raising=False)
    tab._on_tab_changed(1)
    assert len(asked) == 1 and asked[0]["refresh_authors"] and asked[0]["refresh_works"]
    tab._on_tab_changed(0)
    tab._on_tab_changed(1)
    assert len(asked) == 1
    tab.tabs.removeTab(1)
    tab.panel.setParent(None)


def test_the_domains_wait_for_the_start_up_thread_to_have_read_them(tab, asked, monkeypatch):
    """The tree waited for the thread's end, seconds after its own part was read, and was told of it
    by a signal it could miss, "Loading..." then staying for good."""
    waits, read = [], []
    monkeypatch.setattr(genizah_app.QTimer, "singleShot", staticmethod(lambda ms, fn: waits.append((ms, fn))))
    monkeypatch.setattr(tab, "_catalog_load_tree_from_cache", lambda: read.append(True), raising=False)
    tab._fjms_warmup_thread = SimpleNamespace(isRunning=lambda: True, tree_ready=False)
    tab._catalog_populate_tree()
    waits.pop()[1]()
    assert not read and waits                                        # still reading: asked again
    tab._fjms_warmup_thread.tree_ready = True                        # the labels are read after it
    waits.pop()[1]()
    assert read and not waits


# -- the hand-off -----------------------------------------------------------------------------

@pytest.fixture
def sync_handoff(monkeypatch):
    class _Sync(genizah_app._CatalogHandoffWorker):
        def start(self):
            self.run()
    monkeypatch.setattr(genizah_app, "_CatalogHandoffWorker", _Sync)


def test_the_hand_off_carries_the_words(tab, asked, sync_handoff):
    """The list was narrowed by a word and the search ran over manuscripts without it (GS-284)."""
    opened = []
    tab._update_filter_chip_bar = lambda: None
    tab._set_active_tab = opened.append
    tab._catalog_criteria = {"material": {"values": ["Vellum"], "mode": "only"}}
    tab._catalog_search_in_results()
    assert scope_of(tab, "search").restrict_sys_ids == {A, B}
    tab._catalog_text_all = ["10205171"]                             # in A's description alone
    tab._catalog_search_in_results()
    scope = scope_of(tab, "search")
    assert scope.restrict_sys_ids == {A} and scope.filters["text_all"] == ["10205171"]
    assert scope.filters["text_all"] is not tab._catalog_text_all    # its own: a chip's press takes words out
    assert opened == [0, 0]


@pytest.mark.parametrize("bar, index", (("filter_chip_bar", 0), ("comp_filter_chip_bar", 1)))
def test_a_press_of_a_hand_offs_chip_takes_its_filter_away(tab, asked, sync_handoff, monkeypatch, bar, index):
    """One subject, author or work is kept by another name than several are: its press did nothing. The
    chip says the author's name, not the number it is asked by."""
    for name in ("filter_chip_bar", "comp_filter_chip_bar"):
        setattr(tab, name, QWidget(tab))
        setattr(tab, f"{name}_layout", QHBoxLayout(getattr(tab, name)))
    monkeypatch.setattr(genizah_app, "FilterCountWorker", lambda *_a, **_k: SimpleNamespace(start=lambda: None))
    monkeypatch.setattr(tab, "_connect_filter_worker", lambda *_a: tab._update_filter_chip_bar(), raising=False)
    monkeypatch.setattr(tab, "_schedule_session_save", lambda: None, raising=False)
    monkeypatch.setattr(tab, "_set_active_tab", lambda _index: None, raising=False)
    tab._catalog_authors_cache = [{"person_id": 660, "eng_desc": "Maimonides", "heb_desc": "", "count": 3}]
    tab._catalog_works_cache = [{"title_id": 7267, "eng_title": "Mishneh Torah", "org_title": "", "count": 3}]
    tab._catalog_current_domain, tab._catalog_current_author, tab._catalog_current_work = "Letters", "660", "7267"
    tab._catalog_hand_off(index)

    def chips():
        return [chip for chip in getattr(tab, bar).findChildren(QPushButton) if not chip.isHidden()]
    said = [" ".join(chip.shown_label().split()) for chip in chips()]
    assert len(said) == 3 and "Maimonides" in said[1] and "Mishneh Torah" in said[2]
    tab.last_results = [{}]
    for left in (2, 1, 0):
        chips()[0].click()
        assert len(chips()) == left
    scope = scope_of(tab, ("search", "composition")[index])
    assert scope.filters == {} and scope.restrict_sys_ids is None
    assert ("next search" in tab.statusBar().currentMessage()) == (index == 0)


def test_the_hand_offs_wait_for_a_filter_they_carry_and_say_what_they_do_not(tab, asked, sync_handoff):
    tab._update_filter_chip_bar = lambda: None
    tab._set_active_tab = lambda index: None
    buttons = tab._catalog_search_within_btn, tab._catalog_parallels_within_btn
    tab._catalog_pgp_filter = "has_pgp"
    tab._catalog_update_chips()
    for button in buttons:
        assert not button.isEnabled() and "first" in button.toolTip()
    tab._catalog_text_all = ["ketubba"]
    tab._catalog_update_chips()
    assert all(button.isEnabled() and not button.toolTip() for button in buttons)
    tab._catalog_search_in_results()
    assert tab.statusBar().currentMessage() == "Not applied to Search or Parallels Search: PGP"
    tab._catalog_library_filter, tab._catalog_library_mode = ["CUL"], "hide"
    tab._catalog_search_in_results()
    assert tab.statusBar().currentMessage() == "Not applied to Search or Parallels Search: Library, PGP"
