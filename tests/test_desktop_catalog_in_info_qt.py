# -*- coding: utf-8 -*-
"""A Catalog search's result, opened in Browse or in the Manuscript Viewer: its words are marked in Info, and the
box has what Info does not show (``desktop/catalog_in_info.py``, ``InfoPane.look_for``).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import re  # noqa: E402
from collections import OrderedDict  # noqa: E402
from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtCore import QObject, QPoint, QPointF, Qt, QUrl, pyqtSignal  # noqa: E402
from PyQt6.QtGui import QWheelEvent  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QPushButton, QWidget  # noqa: E402

from desktop import catalog_in_info, catalog_search, info_pane  # noqa: E402
from desktop.catalog_in_info import CatalogInInfo  # noqa: E402
from desktop.info_html import LIGHT, Pages, State, key_of  # noqa: E402
from desktop.info_pane import BIBLIOGRAPHY, BRIEF, CATALOGUES, InfoPane  # noqa: E402
from shared.catalog_in_info import Placed, place  # noqa: E402
from shared.catalog_text_normalize import can_expand, match_spans, parse_query  # noqa: E402
from shared.catalog_text_service import CatalogMatch  # noqa: E402
from shared.manuscript_bibliography import MENTIONED, Publication  # noqa: E402
from shared.manuscript_info import Field, Info, Record, Source, Text  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
A, B = "990000412990205171", "990000412980205171"
DEED, NOTE = "Marriage contract from Fustat", "A note on the contract, which no catalogue page lists"


def _match(text, query, automatic=False):
    terms = parse_query(query)
    spans, _anchor = match_spans(text, terms, can_expand(terms))
    return CatalogMatch(record_id=1, source="fjms", field="RunningTitle", lang="en", automatic=automatic, text=text,
                        spans=tuple(spans), exact=True, near=False)


def _source(name, *lines):
    return Source(name, name, [Record(Text(line)) for line in lines])


def _row(sys_id=A, query="contract"):
    return {"display": {"id": sys_id, "title": "Deeds"}, "catalogue": {"searched": {"query": query}}}


def _info(sys_id, **known):
    """Two catalogues, the second of which was found; and Princeton's, once its record is known."""
    sources = [_source("Danzig Catalog", *(f"Tosefta, chapter {n}" for n in range(30))), _source("Goitein", "A letter", DEED)]
    if known.get("princeton"):
        sources.append(_source("Princeton Geniza Project", known["princeton"]["description"]))
    return Info(sys_id, facts=[Field("Content", (Text(known.get("title") or "Deeds"),))], sources=sources,
                publications=[Publication(author_en="Gil", title_en="Palestine", year="1983", pages={MENTIONED: ["37"]})])


def _settle(ms=0):
    if ms:
        QTest.qWait(ms)
    for _ in range(6):
        _APP.processEvents()


def _until(true):
    for _ in range(500):
        if true():
            break
        QTest.qWait(10)
    assert true()
    _settle()


def _said(pane):
    return re.sub("[\u2066-\u2069]", "", pane.text.toPlainText())


class Window(QWidget):
    """What Browse and the Viewer are to it: a pane, its button, and a box."""

    def __init__(self, read, answers):
        super().__init__()
        self.pane = InfoPane(self, read=read)
        self.pane.setGeometry(0, 40, 420, 300)
        self.pane.setVisible(False)
        self.button = QPushButton("Info", self)
        self.button.setCheckable(True)
        self.kept: list = []
        self.boxes: list = []
        self.button.toggled.connect(self._toggled)
        self.catalog = CatalogInInfo(self.pane, self.button, lambda answer: self.boxes.append(answer), self)
        self.resize(420, 340)
        for lookup, answer in answers.items():
            catalog_search.keep_found(lookup, answer)

    def _toggled(self, on):
        if not self.catalog.pressing:
            self.kept.append(on)
        self.pane.setVisible(on)

    @property
    def box(self):
        return [match.text for match in self.boxes[-1][0]] if self.boxes else []

    def open(self, sys_id, row=None):
        """A manuscript is opened, as both windows do it."""
        self.pane.show_manuscript(sys_id)
        self.catalog.show(row)


def _answer(*texts, query="contract", count=None):
    return [_match(text, query) for text in texts], count or len(texts)


@pytest.fixture
def make(monkeypatch):
    monkeypatch.setattr(info_pane, "load_app_config", lambda: {})
    monkeypatch.setattr(info_pane, "CURRENT_LANG", "en")
    monkeypatch.setattr(catalog_search, "_FOUND_CACHE", OrderedDict())
    monkeypatch.setattr(catalog_in_info, "BOX_WAITS_MS", 60)
    used: list = []
    monkeypatch.setattr(catalog_in_info.startup_tips, "mark_used", used.append)
    made: list = []

    def build(*texts, read=_info, answers=None):
        answers = answers or {catalog_search.found_lookup(_row()): _answer(*texts)}
        window = Window(read, answers)
        window.used = used
        window.show()
        made.append(window)
        return window
    yield build
    for window in made:
        window.catalog.stop()
        window.close()
        window.deleteLater()
    _settle()


# -- the words, in Info ------------------------------------------------------------------------------------

def test_a_result_opens_info_at_the_catalogue_that_has_its_words(make):
    w = make(DEED)
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    assert w.pane.tab() == CATALOGUES and w.button.isChecked()
    said = _said(w.pane)
    assert DEED in said and "Danzig Catalog (30)" in said and "chapter 5" not in said        # the other one is folded
    assert "contract</" in w.pane.text.toHtml()
    _settle(120)
    assert w.box == [] and w.used == ["catalog_found"]


def test_opened_by_a_result_it_closes_with_the_last_one_and_nothing_is_kept(make):
    w = make(answers={catalog_search.found_lookup(_row(sid)): _answer(DEED) for sid in (A, B)})
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    w.open(B, _row(B))
    assert w.pane.isVisible()                                  # from one result to the next it stays
    _until(lambda: w.pane.info is not None and w.pane.found is not None)
    assert w.pane.isVisible() and w.pane.tab() == CATALOGUES
    w.open(A)                                                  # not from the search
    assert not w.pane.isVisible() and not w.button.isChecked() and w.kept == []
    assert w.pane.tab() == BRIEF and w.pane.sought is None and w.pane.found is None


def test_info_that_the_reader_keeps_open_stays_and_goes_back_to_its_page(make):
    w = make(DEED)
    w.button.click()
    w.open(B)
    _until(lambda: w.pane.info is not None)
    w.pane.show_tab(BIBLIOGRAPHY)
    w.open(A, _row())
    _until(lambda: w.pane.tab() == CATALOGUES)
    w.open(B)
    _until(lambda: w.pane.info is not None)
    assert w.pane.isVisible() and w.pane.tab() == BIBLIOGRAPHY and w.kept == [True]


def test_a_page_that_the_reader_turned_to_is_left_alone(make):
    w = make(DEED)
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    w.pane.show_tab(BIBLIOGRAPHY)
    w.pane.add(A, princeton={"description": "Another contract"})
    _until(lambda: len(w.pane.info.sources) == 3)
    assert w.pane.tab() == BIBLIOGRAPHY
    w.open(B)
    assert w.pane.tab() == BIBLIOGRAPHY


def test_closed_by_the_reader_it_stays_closed_for_that_search_and_the_box_has_all(make):
    answers = {catalog_search.found_lookup(row): _answer(DEED, NOTE) for row in (_row(), _row(B), _row(B, "contract fustat"))}
    w = make(answers=answers)
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    w.button.click()
    _until(lambda: w.box == [DEED, NOTE])
    w.open(B, _row(B))
    _until(lambda: w.pane.found is not None and w.box == [DEED, NOTE])
    assert not w.pane.isVisible()
    w.button.click()                                           # asked for: at the words, and the box has the rest
    _until(lambda: w.box == [NOTE])
    assert w.pane.tab() == CATALOGUES
    w.button.click()
    w.open(B, _row(B, "contract fustat"))                      # another search
    _until(lambda: w.pane.isVisible())
    assert w.kept == [False, True, False]


def test_the_first_word_found_is_in_sight_until_the_reader_moves(make):
    def read(sys_id, **known):
        return Info(sys_id, sources=[_source("Goitein", *(f"Letter {n}" for n in range(60)), DEED)])
    w = make(DEED, read=read)
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    _settle(150)
    bar, place = w.pane.text.verticalScrollBar(), w.pane.text.document().find(DEED)
    assert 0 < w.pane.text.cursorRect(place).top() < w.pane.text.viewport().height() and bar.value() > 0
    view = w.pane.text.viewport()
    at = QPointF(view.rect().center())
    _APP.sendEvent(view, QWheelEvent(at, QPointF(view.mapToGlobal(at.toPoint())), QPoint(), QPoint(0, 360), Qt.MouseButton.NoButton,
                                     Qt.KeyboardModifier.NoModifier, Qt.ScrollPhase.NoScrollPhase, False))
    left = bar.value()
    w.pane.draw()
    assert bar.value() == left < w.pane.text.document().size().height()
    assert w.pane._to_mark is None


def test_a_folded_catalogue_can_be_opened_and_the_found_one_closed(make):
    w = make(DEED)
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    for key, is_open in (("source:Danzig Catalog", False), ("source:Goitein", True)):
        w.pane._pressed(QUrl(f"l:{w.pane._links.index(('open', key, is_open))}"))
    assert "chapter 29" in _said(w.pane) and DEED not in _said(w.pane)


def test_nothing_that_the_reader_did_before_hides_what_is_found_now(make):
    """The same manuscript, opened again from a Catalog search: the filter over its records, the catalogues that were
    folded and the texts turned back to how they were written are as in a manuscript newly opened."""
    letter = Text("שטר כתובה", stored="A marriage contract")

    def read(sys_id, **known):
        many = _source("Danzig Catalog", *(f"Tosefta, chapter {n}" for n in range(30)))
        return Info(sys_id, sources=[many, Source("g", "Goitein", [Record(letter)])])
    w = make("A marriage contract", read=read)
    w.button.click()
    w.open(A)
    _until(lambda: w.pane.info is not None)
    w.pane.set_translations(True)
    w.pane.show_tab(CATALOGUES)
    w.pane.state.closed.add("source:Goitein")
    w.pane.state.original.add(key_of(letter))
    w.pane.filter.setText("tosefta")
    w.catalog.show(_row())
    _until(lambda: w.pane.found is not None and not w.pane.filter.text())
    _settle(120)
    assert "A marriage contract" in _said(w.pane) and ">contract</" in w.pane.text.toHtml() and w.box == []
    assert "chapter 5" not in _said(w.pane)
    w.pane.filter.setText("tosefta")                           # and what the reader does now stays
    w.pane.add(A, title="Deeds")
    _settle(200)
    assert w.pane.filter.text() == "tosefta" and "A marriage contract" not in _said(w.pane)


def test_found_only_in_the_title_info_opens_in_brief(make):
    w = make("Deeds and more", read=lambda sys_id, **known: Info(sys_id, facts=[Field("Content", (Text("Deeds and more"),))]),
             answers={catalog_search.found_lookup(_row(query="deeds")): _answer("Deeds and more", query="deeds")})
    w.open(A, _row(query="deeds"))
    _until(lambda: w.pane.isVisible())
    _settle(120)
    assert w.pane.tab() == BRIEF and w.box == [] and "Deeds</" in w.pane.text.toHtml()


# -- the box ---------------------------------------------------------------------------------------------------

def test_the_box_has_what_info_does_not_show(make):
    w = make(DEED, NOTE)
    w.open(A, _row())
    _until(lambda: w.box == [NOTE])
    assert w.pane.isVisible() and w.boxes[-1][1] == 1            # one record, and that is all of them
    w.open(B)
    assert w.box == []


def test_the_box_says_how_many_more_there_are_of_those_that_info_does_not_show(make):
    w = make(answers={catalog_search.found_lookup(_row()): _answer(DEED, NOTE, count=9)})
    w.open(A, _row())
    _until(lambda: w.box == [NOTE])
    assert w.boxes[-1][1] == 8


def test_with_nothing_of_it_in_info_there_is_the_box_alone(make):
    w = make(NOTE)
    w.open(A, _row())
    _until(lambda: w.box == [NOTE])
    assert not w.pane.isVisible() and not w.button.isChecked()


def test_what_arrives_later_is_marked_and_leaves_the_box(make):
    said = "The contract was drawn up in 1121"
    w = make(DEED, said)
    w.open(A, _row())
    _until(lambda: w.box == [said])
    w.pane.add(A, princeton={"description": said})
    _until(lambda: w.box == [])
    assert said in _said(w.pane)


def test_the_box_does_not_appear_for_what_arrives_at_once(make):
    said = "The contract was drawn up in 1121"
    w = make(DEED, said)
    w.catalog._soon.setInterval(60_000)
    w.open(A, _row())
    _until(lambda: w.pane.isVisible())
    assert w.catalog._soon.isActive()
    w.pane.add(A, princeton={"description": said})
    _until(lambda: not w.catalog._soon.isActive())
    assert not any(matches for matches, _count in w.boxes)


def test_where_nothing_could_be_read_the_box_has_it_all(make):
    def broken(sys_id, **known):
        raise OSError("no such file")
    w = make(DEED, NOTE, read=broken)
    w.open(A, _row())
    _until(lambda: w.box == [DEED, NOTE])
    assert not w.pane.isVisible()


def test_a_closed_window_draws_nothing_more(make):
    w = make(DEED, NOTE)
    w.open(A, _row())
    w.catalog.stop()
    drawn = len(w.boxes)
    _until(lambda: w.pane.found is not None)
    _settle(120)
    assert len(w.boxes) == drawn and not w.pane.isVisible()


# -- how it is drawn ---------------------------------------------------------------------------------------------

def _pages(info, state, hebrew=False):
    return Pages(info, state, LIGHT, hebrew=hebrew, width=400, size=10.0, cut=lambda text, room: text[:int(room // 7)],
                 measure=lambda text: 7.0 * len(text), page=(0, 0))


def test_a_marked_word_stands_in_the_order_it_is_read():
    """In a line of English a Hebrew word has its own direction, quotation marks and all, and so has a marked one."""
    pages, text = _pages(Info(A), State()), 'by רס"ג on חליצה & more'
    at = text.index("חליצה")
    mark = f'<b style="color:{LIGHT.mark}">'
    assert pages.said(text) == '\u2066by \u2067רס&quot;ג\u2069 on \u2067חליצה\u2069 &amp; more\u2069'
    assert pages.said(text, [(at, at + 5)]) == (f'\u2066by \u2067רס&quot;ג\u2069 on \u2067{mark}חליצה</b>\u2069 &amp; more\u2069')
    two = "one\ntwo two"
    assert pages.said(two, [(4, 7), (8, 11)]) == f"\u2066one\u2069<br>\u2066{mark}two</b> {mark}two</b>\u2069"


def test_a_text_found_in_its_translation_is_shown_in_it_and_can_be_turned_back():
    text = Text("שטר כתובה", stored="A marriage contract")
    info = Info(A, sources=[Source("g", "Goitein", [Record(text)])])
    found = place(info, [_match("A marriage contract", "contract", automatic=True)])
    pane = SimpleNamespace(state=State(found=found), _settled=set())
    InfoPane._show_as_found(pane)
    page = _pages(info, pane.state)
    assert ">contract</b>" in page.catalogues() and "Original" in page.catalogues()
    pane.state.original.add(next(iter(pane.state.turned)))
    assert "שטר כתובה" in _pages(info, pane.state).catalogues()


def test_with_translations_on_a_text_found_as_it_was_written_is_shown_so():
    text = Text("Marriage contract", stored="שטר כתובה")
    info = Info(A, sources=[Source("g", "Goitein", [Record(text)])])
    pane = SimpleNamespace(state=State(translate=True, found=place(info, [_match(text.text, "contract")])), _settled=set())
    InfoPane._show_as_found(pane)
    assert ">contract</b>" in _pages(info, pane.state, hebrew=True).catalogues()
    pane.state.original.clear()                                # the reader turned it: more news leaves it so
    InfoPane._show_as_found(pane)
    assert "שטר כתובה" in _pages(info, pane.state, hebrew=True).catalogues()


def test_a_translation_that_arrives_later_does_not_take_the_place_of_the_words(make, monkeypatch):
    """With translations on, a text that has none in the database is sent for one."""
    title = "The marriage contract of a bride from Fustat"

    class Later(QObject):
        done = pyqtSignal(str, str)

        def ask(self, wanted):
            asked.extend(wanted)
    asked: list = []
    w = make(title, read=lambda sys_id, **known: Info(sys_id, sources=[
        Source("k", "Ktiv", [Record(Text(title, ask="eng_title"))])]))
    monkeypatch.setattr(info_pane, "CURRENT_LANG", "he")
    w.pane._translator = Later(w)
    w.pane.state.translate = True
    w.open(A, _row())
    _until(lambda: w.pane.isVisible() and asked)
    w.pane._translated(asked[0].ask, "כתובה של כלה מפוסטאט")
    _settle(200)
    assert title in _said(w.pane) and ">contract</" in w.pane.text.toHtml() and w.box == []
    w.pane._pressed(QUrl(f"l:{w.pane._links.index(('swap', 'eng_title'))}"))
    assert "כתובה של כלה מפוסטאט" in _said(w.pane)              # the reader asked for it


def test_a_long_title_with_a_marked_word_is_whole():
    title = "Deeds; " * 60 + "contract"
    info = Info(A, facts=[Field("Content", (Text(title),))])
    assert "contract" not in _pages(info, State()).brief()
    assert ">contract</b>" in _pages(info, State(found=place(info, [_match(title, "contract")]))).brief()
    assert isinstance(place(info, []), Placed)
