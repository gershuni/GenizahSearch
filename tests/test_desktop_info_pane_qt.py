# -*- coding: utf-8 -*-
"""The one place for what is known about a manuscript (``desktop/info_pane.py``, ``desktop/info_html.py``).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import re  # noqa: E402
import threading  # noqa: E402

import pytest  # noqa: E402
from PyQt6 import sip  # noqa: E402
from PyQt6.QtCore import QCoreApplication, QEvent, QUrl  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QWidget  # noqa: E402

from desktop import image_scale, info_pane  # noqa: E402
from desktop.info_html import LIGHT, Pages, State  # noqa: E402
from desktop.info_pane import BIBLIOGRAPHY, BRIEF, CATALOGUES, MEASUREMENTS, InfoPane  # noqa: E402
from shared.codex_contents import Contents  # noqa: E402
from shared.fragment_details import ktiv_url  # noqa: E402
from shared.manuscript_bibliography import DISCUSSION, MENTIONED, Publication  # noqa: E402
from shared.manuscript_info import CONTENTS, Field, Info, Measured, Record, Source, Text  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
SID, OTHER = "990000412990205171", "990000412980205171"
_IMAGES = [{"fgp_image_number_id": "1", "label": "1r"}, {"fgp_image_number_id": "2", "label": "1v"}]


def _publications(count):
    """*count* of them, two with a transcription, three discussions, the rest mentions."""
    out = []
    for n in range(count):
        kind = DISCUSSION if 2 <= n < 5 else MENTIONED
        out.append(Publication(author_en=f"Author {n}", title_en=f"Book {n}", year=str(1900 + n), pages={kind: [str(n + 1)]},
                               transcription="yes" if n < 2 else ""))
    return out


def _info(sys_id=SID, publications=0, records=0, measured=(), **more):
    sources = [Source("danzig", "Danzig Catalog", [Record(Text(f"Tosefta, chapter {n}")) for n in range(records)])] if records else []
    return Info(sys_id, sources=sources, publications=_publications(publications), measured=list(measured), **more)


def _pages(info, state=None, hebrew=False, width=400, page=(1, 2)):
    return Pages(info, state or State(), LIGHT, hebrew=hebrew, width=width, size=10.0,
                 cut=lambda text, room: text if len(text) * 7 <= room else text[:int(room // 7)] + "\u2026",
                 measure=lambda text: 7.0 * len(text), page=page)


def _until(true):
    for _ in range(500):
        if true():
            break
        QTest.qWait(10)
    assert true()
    for _ in range(4):
        _APP.processEvents()


@pytest.fixture
def make(monkeypatch):
    monkeypatch.setattr(info_pane, "load_app_config", lambda: {})
    monkeypatch.setattr(info_pane, "CURRENT_LANG", "en")
    made = []

    def build(read, **kw):
        pane = InfoPane(read=read, **kw)
        pane.resize(420, 600)
        pane.show()
        made.append(pane)
        return pane
    yield build
    for pane in made:
        pane.close()
        pane.deleteLater()
    _APP.processEvents()


def _said(pane):
    """What is on screen, without the marks that keep each text in its own direction."""
    return re.sub("[\u2066-\u2069]", "", pane.text.toPlainText())


def _press(pane, *does):
    pane._pressed(QUrl(f"l:{pane._links.index(does)}"))
    _APP.processEvents()


# -- a manuscript with much, and one with little ----------------------------------------------------

def test_two_volumes_of_a_book_are_told_apart_in_the_list():
    def volume(said, year="1983"):
        return Publication(author_en="Gil, Moshe", title_en="Palestine", year=year, volume=said, pages={MENTIONED: ["37"]})
    rows = [re.sub("<[^>]*>|[\u2066-\u2069]", "", _pages(Info(SID, publications=[volume(said)]))._row(0))
            for said in ("2", "3", "1983", "1984")]
    assert ["Palestine 2 (1983)" in rows[0], "Palestine 3 (1983)" in rows[1]] == [True, True]
    assert "Palestine (1983)" in rows[2] and "Palestine (1983)" in rows[3]         # a year beside the year says nothing


def test_in_brief_a_long_bibliography_is_five_and_the_way_to_all(make):
    pane = make(lambda sys_id, **known: _info(publications=60, records=48))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    said = _said(pane)
    assert [f"Author {n}," in said for n in range(6)] == [True] * 5 + [False]
    assert "All 60 publications" in said and said.count("chapter") == 1
    _press(pane, "tab", BIBLIOGRAPHY)
    assert pane.tab() == BIBLIOGRAPHY and pane.tabs[BIBLIOGRAPHY].isChecked()
    assert pane.tabs[BIBLIOGRAPHY].text() == "Bibliography (60)" and pane.tabs[CATALOGUES].text() == "Catalogues (48)"


def test_the_mere_mentions_of_a_long_list_start_closed_and_open_with_a_press(make):
    pane = make(lambda sys_id, **known: _info(publications=60))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(BIBLIOGRAPHY)
    assert "Author 4," in _said(pane) and "Author 30," not in _said(pane) and "(55)" in _said(pane)
    _press(pane, "open", f"kind:{MENTIONED}", False)
    assert "Author 30," in _said(pane)
    _press(pane, "open", f"kind:{MENTIONED}", True)
    assert "Author 30," not in _said(pane)


def test_a_short_list_is_open_and_has_no_box_to_filter_it(make):
    pane = make(lambda sys_id, **known: _info(publications=5))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(BIBLIOGRAPHY)
    assert "Author 4," in _said(pane) and pane.filter.isHidden() and not pane.copy.isHidden()


def test_what_is_typed_finds_in_what_is_closed_too_and_is_what_is_copied(make):
    pane = make(lambda sys_id, **known: _info(publications=60))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(BIBLIOGRAPHY)
    pane.filter.setText("author 1940")
    _until(lambda: "Author 40," in _said(pane))
    assert "Author 4," not in _said(pane)
    pane.copy.click()
    copied = QApplication.clipboard().text()
    assert "Author 40" in copied and len(copied.splitlines()) == 1
    pane.filter.setText("nobody")
    _until(lambda: "Nothing found" in _said(pane))
    pane.show_tab(BRIEF)
    pane.show_tab(BIBLIOGRAPHY)                      # another page: nothing is asked for there
    assert pane.filter.text() == "" and "Author 4," in _said(pane)


def test_a_page_with_nothing_has_no_button(make):
    pane = make(lambda sys_id, **known: _info())
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    assert [name for name, button in pane.tabs.items() if not button.isHidden()] == [BRIEF]
    assert "Nothing is recorded here." in _said(pane)


def test_the_page_that_was_open_stays_open_for_the_next_manuscript_where_it_has_one(make):
    pane = make(lambda sys_id, **known: _info(sys_id, publications=0 if sys_id == OTHER else 7))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(BIBLIOGRAPHY)
    pane.show_manuscript(OTHER)
    assert "Loading" in _said(pane)
    _until(lambda: pane.info is not None)
    assert pane.tab() == BRIEF
    pane.show_tab(BRIEF)
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(BIBLIOGRAPHY)
    pane.show_manuscript("990000412970205171")
    _until(lambda: pane.info is not None)
    assert pane.tab() == BIBLIOGRAPHY


# -- the works of a codex ----------------------------------------------------------------------------------

def _codex(count, linked=True):
    return Info(SID, contents=tuple(Text(f"Work {n}", note=f"pp. {n}", href=f"ktiv:9900006393{n:02}205171" if linked else "")
                                    for n in range(count)), ask_contents=not linked)


def test_the_works_of_a_codex_are_listed_and_each_leads_to_its_page_in_ktiv(make):
    pane = make(lambda sys_id, **known: _codex(12))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    assert "Table of contents" in _said(pane) and "Work 9" in _said(pane) and "Work 10" not in _said(pane)
    assert ("http", ktiv_url("990000639303205171")) in pane._links
    _press(pane, "open", "contents", False)
    assert "Work 11" in _said(pane) and "Show less" in _said(pane)


def test_a_work_opens_what_ktiv_says_of_it_and_closes_again(make):
    info = _codex(3)
    number = info.contents[1].href.removeprefix("ktiv:")
    info.works = {number: Record(Text("Its own name", href=f"ktiv:{number}"), [
        Field("Date", (Text("12th c."),)), Field("Links", (Text("Its text", href="web:https://example.org/a"),))], number)}
    pane = make(lambda sys_id, **known: info)
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    assert "Work 1" in _said(pane) and "12th c." not in _said(pane)
    assert ("http", ktiv_url(number)) in pane._links and not any(link[:2] == ("open", "ktiv:990000639300205171") for link in pane._links)
    _press(pane, "open", f"ktiv:{number}", False)
    assert all(said in _said(pane) for said in ("Its own name", "12th c.", "Its text")) and ("http", "https://example.org/a") in pane._links
    _press(pane, "open", f"ktiv:{number}", True)
    assert "12th c." not in _said(pane)


def test_a_copied_table_has_a_line_for_each_work_with_its_leaves():
    works = _codex(2).contents
    said = _pages(Info(SID, sources=[Source("ktiv", "Ktiv", [Record(None, [Field(CONTENTS, works, "\n")])])])).copied(CATALOGUES)
    assert re.sub("[\u2066-\u2069]", "", said).splitlines() == ["Ktiv", "Table of contents: ", "Work 0 (pp. 0)", "Work 1 (pp. 1)"]


def test_the_works_are_asked_for_once_when_the_pane_is_seen_and_a_failure_leaves_the_list(make):
    asked, given = [], []

    def ask(sys_id, record):
        asked.append((sys_id, record.get("contents"), threading.current_thread() is threading.main_thread()))
        if sys_id == OTHER:
            raise OSError("down")
        return Contents(("1) Work 0",), ({"sys_id": "1"},))

    def read(sys_id, contents=None, **known):
        given.append(contents)
        info = _codex(2, linked=contents is not None)
        info.sys_id, info.ask_contents = sys_id, contents is None and "meta" in known    # not before Ktiv's record is here
        return info
    pane = make(read, contents=ask)
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    QTest.qWait(40)
    assert asked == []
    pane.add(SID, meta={"marc": {"contents": ["1) Work 0"]}})
    _until(lambda: given[-1] is not None and pane.info is not None and not pane.info.ask_contents)
    assert asked == [(SID, ["1) Work 0"], False)] and len(given) == 3 and "Work 1" in _said(pane)
    pane.show_manuscript(OTHER)
    pane.add(OTHER, meta={"marc": {}})                                # a record kept before its contents were read
    _until(lambda: len(asked) == 2)
    QTest.qWait(40)
    assert asked[1] == (OTHER, None, False) and given[-1] is None and "Work 1" in _said(pane)
    pane.hide()
    pane.show()
    QTest.qWait(40)
    assert len(asked) == 2


# -- reading ---------------------------------------------------------------------------------------------

def test_a_hidden_pane_reads_nothing(make):
    asked = []
    pane = make(lambda sys_id, **known: asked.append(sys_id) or _info(sys_id))
    pane.hide()
    pane.show_manuscript(SID)
    pane.add(SID, meta={"marc": {}})
    QTest.qWait(60)
    assert asked == []
    pane.show()
    _until(lambda: pane.info is not None)
    assert asked == [SID]


def test_the_window_never_waits_and_a_late_answer_for_the_last_manuscript_is_dropped(make):
    go, threads = threading.Event(), []

    def read(sys_id, **known):
        threads.append(threading.current_thread())
        if sys_id == SID:
            go.wait(5)
        return _info(sys_id)
    pane = make(read)
    pane.show_manuscript(SID)
    _until(lambda: threads)
    pane.show_manuscript(OTHER)
    go.set()
    _until(lambda: pane.info is not None)
    assert pane.info.sys_id == OTHER and threading.main_thread() not in threads


def test_what_comes_later_is_read_with_the_rest_and_only_for_its_manuscript(make):
    asked = []
    pane = make(lambda sys_id, **known: asked.append((sys_id, sorted(known))) or _info(sys_id))
    pane.show_manuscript(SID, "a title")
    _until(lambda: pane.info is not None)
    pane.add(OTHER, meta={"marc": {}})                    # of the one before
    pane.add(SID, title="a title")                        # nothing new
    QTest.qWait(40)
    assert len(asked) == 1
    pane.add(SID, princeton={"pgpid": 7})
    _until(lambda: len(asked) == 2)
    assert asked[-1] == (SID, ["hebrew", "princeton", "title"])


def test_a_database_that_cannot_be_read_leaves_the_pane_empty_and_not_loading(make):
    def read(sys_id, **known):
        raise OSError("locked")
    pane = make(read)
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    assert "Nothing is recorded here." in _said(pane)


# -- the pages ----------------------------------------------------------------------------------------------

def test_a_text_is_never_read_as_marks():
    info = _info(facts=[Field("Content", (Text("<b>a</b> & <img src=x>"),))])
    out = _pages(info).brief()
    assert "&lt;b&gt;a&lt;/b&gt; &amp; &lt;img src=x&gt;" in out and "<img" not in out


def test_a_long_fact_is_cut_in_brief_and_opens_in_its_place():
    info = _info(facts=[Field("Content", (Text("word " * 200),))])
    state = State()
    pages = _pages(info, state)
    short = pages.brief()
    assert short.count("word") < 60 and ("open", "fact:Content", False) in pages.links
    state.opened.add("fact:Content")
    assert _pages(info, state).brief().count("word") == 200


def test_a_table_in_hebrew_has_its_label_last_for_qt_to_put_it_on_the_right():
    info = _info(facts=[Field("Material", (Text("Paper"),))])
    english, hebrew = _pages(info).brief(), _pages(info, hebrew=True).brief()
    assert english.index("Material") < english.index("Paper")
    label = hebrew.index("Material") if "Material" in hebrew else hebrew.index("\u05d7\u05d5\u05de\u05e8")
    assert label > hebrew.index("Paper")


def test_the_measurements_name_the_photograph_on_screen():
    sides = [Measured("C1", "recto", "1r", width=10.0, height=20.0, lines=18), Measured("C2", "verso", "1v", width=11.0, height=21.0, lines=19)]
    first, second = (_pages(_info(measured=sides, images=_IMAGES), page=(n, 2)).measurements() for n in (1, 2))
    assert first != second and "20" in first and "21" in second


def test_the_measurements_have_the_letters_height_and_the_density():
    sides = [Measured("C1", "recto", "1r", width=10.0, height=20.0, letters=3.4, density=36.8), Measured("C2", "verso", "1v", width=11.0)]
    shown = _pages(_info(measured=sides, images=_IMAGES), page=(1, 2)).measurements()
    every = _pages(_info(measured=sides)).measurements()
    assert "3.4 " in shown and "36.8 " in shown
    assert ">3.4</td>" in every and ">36.8</td>" in every


def test_the_page_on_screen_is_followed(make):
    sides = [Measured("C1", "recto", "1r", width=10.0, height=20.0, lines=18), Measured("C2", "verso", "1v", width=11.0, height=21.0, lines=19)]
    pane = make(lambda sys_id, **known: _info(measured=sides, images=_IMAGES))
    pane.show_manuscript(SID)
    pane.show_page(1, 2)
    _until(lambda: pane.info is not None)
    pane.show_tab(MEASUREMENTS)
    was = _said(pane)
    pane.show_page(2, 2)
    assert _said(pane) != was


def test_a_page_of_a_later_volume_has_no_measurements_of_its_own(make, monkeypatch):
    """The photographs that were measured are the manuscript's, and page 1 of volume 2 is not the first of them."""
    monkeypatch.setattr(image_scale, "get_volumes_for_sys_id", lambda _sid: [{"page_count": 2}, {"page_count": 2}])
    monkeypatch.setattr(image_scale, "resolve_volume_suffix", lambda _sid, volume: int(volume[-1]))
    pane = make(lambda sys_id, **known: _info(images=_IMAGES))
    pane.show_manuscript(SID)
    said = []
    for page, volume in ((1, "IE1"), (1, "IE2"), (2, None), (3, None)):
        pane.show_page(page, 2, volume)
        said.append(pane._page)
    assert said == [(1, 2), (0, 0), (2, 2), (0, 0)]


def test_what_arrives_while_the_reader_scrolls_leaves_them_where_they_are(make):
    pane = make(lambda sys_id, **known: _info(sys_id, records=80))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(CATALOGUES)
    bar = pane.text.verticalScrollBar()
    _until(lambda: bar.maximum() > 200)
    bar.setValue(150)                                     # the wheel
    first = pane.info
    pane.add(SID, title="its record has arrived")
    _until(lambda: pane.info is not first)
    assert bar.value() == 150
    pane.show_manuscript(OTHER)
    _until(lambda: pane.info is not None and pane.info.sys_id == OTHER)
    assert bar.value() == 0


# -- links -------------------------------------------------------------------------------------------------------

def test_a_press_leads_to_the_domain_the_author_or_the_tag_and_the_comparison(make):
    went = []
    facts = [Field("Domain", (Text("Tosefta", href="domain:Tosefta"),)), Field("Author", (Text("Saadya", href="author:Saadya"),)),
             Field("Tags", (Text("wine", href="tag:wine"),))]
    detail = {"records": [{}, {}]}
    pane = make(lambda sys_id, **known: _info(records=2, facts=facts, detail=detail),
                follow=lambda kind, value: went.append((kind, value)), compare=went.append)
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    for link in (("domain", "Tosefta"), ("author", "Saadya"), ("tag", "wine")):
        _press(pane, *link)
    pane.show_tab(CATALOGUES)
    _press(pane, "compare")
    assert went == [("domain", "Tosefta"), ("author", "Saadya"), ("tag", "wine"), detail]


def test_translations_are_shown_with_the_way_back_to_the_original(make, monkeypatch):
    monkeypatch.setattr(info_pane, "_translate", lambda text: "a letter about wine")
    record = Record(Text("\u05de\u05db\u05ea\u05d1 \u05e2\u05dc \u05d9\u05d9\u05df \u05dc\u05d1\u05df \u05d8\u05d5\u05d1", ask="record:1"))
    pane = make(lambda sys_id, **known: Info(sys_id, sources=[Source("x", "Danzig Catalog", [record])]))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    pane.show_tab(CATALOGUES)
    assert "wine" not in _said(pane)
    pane.set_translations(True)
    _until(lambda: "a letter about wine" in _said(pane))
    swap = next(link for link in pane._links if link[0] == "swap")
    _press(pane, *swap)
    assert "\u05de\u05db\u05ea\u05d1" in _said(pane) and "wine" not in _said(pane)
    pane.set_translations(False)
    assert "\u05de\u05db\u05ea\u05d1" in _said(pane)


def test_every_button_has_a_name(make):
    pane = make(lambda sys_id, **known: _info(publications=9))
    pane.show_manuscript(SID)
    _until(lambda: pane.info is not None)
    from PyQt6.QtWidgets import QAbstractButton
    assert all(button.accessibleName() or button.text() for button in pane.findChildren(QAbstractButton))
    assert pane.text.accessibleName()


def test_a_translation_that_comes_after_the_window_closed_is_left(monkeypatch):
    """The signal was looked up before the wait for the translator, and used when its object was gone."""
    asked, go, failed = threading.Event(), threading.Event(), []

    def slow(_text):
        asked.set()
        go.wait(10)
        return "a letter"
    monkeypatch.setattr(info_pane, "_translate", slow)
    monkeypatch.setattr(threading, "excepthook", lambda args: failed.append(args.exc_value))
    owner = QWidget()
    translator = info_pane._Translator(owner)
    translator.ask([Text("מכתב", ask="1")])
    work = next(one for one in threading.enumerate() if one.name == "info-translations")
    assert asked.wait(10)
    owner.deleteLater()
    QTest.qWait(20)
    QCoreApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete)
    assert sip.isdeleted(translator)
    go.set()
    work.join(10)
    assert not work.is_alive() and not failed, failed
