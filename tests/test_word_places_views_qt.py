# -*- coding: utf-8 -*-
"""A word's place on the image where the pane has several texts and images (``desktop/word_places.py``
with ``desktop/word_places_views.py``): Browse's All pages and the Reading Desk.

Built on Browse's real tab, as the tests of those two views are. The service places a word of a text
only on a page that has it, as the position file does; no image is fetched.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os
import re

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QFocusEvent, QImage, QMouseEvent, QPixmap  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop import all_pages, reading_desk_bar, word_places, word_places_views  # noqa: E402
from desktop.word_places import PaneText, find_places  # noqa: E402
from shared.word_positions import WORD, Mark  # noqa: E402
from shared.word_positions_service import FGP, Overlay  # noqa: E402
from tests.test_desktop_all_pages_qt import _images_to, opened  # noqa: E402,F401
from tests.test_desktop_reading_desk_bar_qt import NAMES, OTHER, desk  # noqa: E402,F401
from tests.test_edit_mode_page_change_qt import _SID, _page, _turns, answers, browse  # noqa: E402,F401
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: E402,F401  (fixture)

pytestmark = pytest.mark.gui


class _Service:
    """Pages known by their words; a text is placed on a page that has a fifth of its words."""

    def __init__(self, pages, origin="kraken", least=0.2):
        self.pages, self.origin, self.least, self.asked = pages, origin, least, []

    def overlays(self, sys_id, _volume, p_num, text):
        self.asked.append((sys_id, p_num, text))
        own = {w: k for k, w in enumerate(self.pages.get((sys_id, p_num), "").split())}
        words = list(re.finditer(r"\S+", text))
        marks = []
        for w in words:
            if w.group() in own:
                y = 0.02 + 0.9 * own[w.group()] / len(own)
                marks.append(Mark(w.start(), w.end(), WORD, ((0.4, y), (0.6, y), (0.6, y + 0.03), (0.4, y + 0.03))))
        if not marks or len(marks) < self.least * len(words):
            return []
        return [Overlay("nli", self.origin, 2.0, tuple(marks))]


@pytest.fixture(autouse=True)
def _on(monkeypatch):
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.setattr(word_places, "file_is_here", lambda: True)


def _serve(monkeypatch, pages, least=0.2):
    service = _Service(pages, least=least)
    monkeypatch.setattr(word_places, "get_word_positions_service", lambda: service)
    return service


def _image(width=800, height=400):
    image = QImage(width, height, QImage.Format.Format_RGB32)
    image.fill(Qt.GlobalColor.white)
    return image


def _event(widget, kind, pos, button=Qt.MouseButton.NoButton):
    held = button if kind == QEvent.Type.MouseButtonPress else Qt.MouseButton.NoButton
    QApplication.sendEvent(widget, QMouseEvent(kind, QPointF(pos), QPointF(widget.mapToGlobal(pos)), button, held,
                                               Qt.KeyboardModifier.NoModifier))


def _click(widget, pos):
    for kind in (QEvent.Type.MouseButtonPress, QEvent.Type.MouseButtonRelease):
        _event(widget, kind, pos, Qt.MouseButton.LeftButton)


def _row_of(places, word):
    """The place whose word in the pane is *word*."""
    return next(i for i, row in enumerate(places._rows) if places._text_cursor(*row[:3]).selectedText() == word)


def _words(places):
    return [places._text_cursor(*row[:3]).selectedText() for row in places._rows]


def _over(places, i):
    row, start, end, _ = places._rows[i]
    a, b = (places._edit.cursorRect(places._text_cursor(row, at, at)) for at in (start, end))
    return QPoint((a.left() + b.left()) // 2, a.center().y())


def _marked(places):
    return [s.cursor.selectedText() for s in places._edit.extraSelections()
            if s.format.hasProperty(word_places._OURS)]


# -- which page a text is on --------------------------------------------------------------------------

RECTO, VERSO = "alpha beta gamma delta\nepsilon zeta eta theta", "iota kappa lamda sigma\nomicron rho tau upsilon"
P1, P2 = ("m1", None, 1), ("m1", None, 2)


def test_a_part_is_on_the_page_that_has_its_words():
    service = _Service({("m1", 1): RECTO, ("m1", 2): VERSO})
    whole = f"Recto\n{RECTO}\n\nVerso\n{VERSO}"
    # The edition's own count is the wrong way round here.
    found = find_places(service, PaneText(whole, [P1, P2], [(RECTO, P2), (VERSO, P1)]))
    assert [(one.page, one.text) for one in found] == [(P1, RECTO), (P2, VERSO)]
    assert [list(one.lines) for one in found] == [[1, 2], [5, 6]]


def test_a_formula_both_sides_have_is_no_page():
    shared = "alpha beta"
    service = _Service({("m1", 1): f"{shared} gamma", ("m1", 2): f"{shared} delta"})
    text = f"{shared} one two three four"
    assert find_places(service, PaneText(text, [P1, P2], [(text, None)])) == []
    # On the page its edition puts it on, what the matching accepts is enough: Browse shows it there.
    found = find_places(service, PaneText(text, [P1, P2], [(text, P2)]))
    assert [one.page for one in found] == [P2]


def test_the_page_with_most_of_the_words_has_it():
    service = _Service({("m1", 1): "alpha beta", ("m1", 2): RECTO})
    found = find_places(service, PaneText(RECTO, [P1, P2], [(RECTO, P1)]))
    assert [one.page for one in found] == [P2], "its own page has two of its eight words"


def test_an_editions_own_places_name_its_page():
    service = _Service({("m1", 2): "alpha"}, origin=FGP, least=0)
    text = "alpha one two three four five six"
    assert [one.page for one in find_places(service, PaneText(text, [P1, P2], [(text, None)]))] == [P2]


def test_a_lookup_nobody_waits_for_ends():
    service = _Service({("m1", 1): RECTO})
    assert find_places(service, PaneText(RECTO, [P1, P2], [(RECTO, P1)]), lambda: False) == []
    assert service.asked == []


def _source(content, sections=None, provider="pgp", relation="Digital Edition"):
    return {"content": content, "sections": sections, "provider": provider, "doc_relation": relation, "id": 1}


def test_an_edition_is_cut_where_it_says_its_pages_begin():
    parts, pages = word_places_views.edition_parts, [P1, P2]
    cut = [{"canvas_num": 1, "text": f"[Recto]\n{RECTO}"}, {"canvas_num": 2, "text": VERSO}, {"canvas_num": 3, "text": ""}]
    assert parts(_source(f"{RECTO}\n{VERSO}", cut), pages) == [(f"[Recto]\n{RECTO}", P1), (VERSO, P2)]
    assert parts(_source(f"{RECTO}\n{VERSO}", cut)) == [(f"[Recto]\n{RECTO}", None), (VERSO, None)], "of a document"
    # Sections of another edition of the same document: this one's own headings, else the whole of it.
    other = "word one\nword two"
    assert parts(_source(f"Recto\n{other}\nVerso\nword three", cut), pages) == [(other, P1), ("word three", P2)]
    assert parts(_source(other, cut), pages) == [(other, None)]
    assert parts(_source(other), [P1]) == [(other, P1)]


def test_an_fgp_text_starts_at_its_own_folio():
    """It is looked for on the nearest pages only, and may be late in a long manuscript."""
    pages = [("m1", None, n) for n in range(1, 201)]
    for side, page in (("81r", 161), ("81v", 162)):
        text = {**_source(RECTO), "is_fgp": True, "folio_num": 81, "image_side": side}
        assert word_places_views.edition_parts(text, pages) == [(RECTO, pages[page - 1])]
        service = _Service({("m1", page): RECTO}, origin=FGP)
        found = find_places(service, PaneText(RECTO, pages, word_places_views.edition_parts(text, pages)))
        assert [one.page[2] for one in found] == [page] and len(service.asked) == 1
    unnumbered = {**_source(RECTO), "is_fgp": True, "folio_num": None, "image_side": None}
    assert word_places_views.edition_parts(unnumbered, pages) == [(RECTO, None)]


def test_a_translation_is_not_looked_for():
    assert word_places_views.edition_parts(_source(RECTO, relation="Digital Translation"), [P1]) == []


# -- All pages ---------------------------------------------------------------------------------------

def _arrive(w, index):
    """Page *index*'s image is here."""
    block = all_pages.view(w).pane.blocks[index]
    block._show(block.loader, _image())
    QTest.qWait(60)
    _turns()


@pytest.fixture
def pages(browse, monkeypatch):     # noqa: F811
    """Twelve pages, each with words of its own and one that all have."""
    service = _serve(monkeypatch, {(_SID, n): f"word{n} other{n} shared" for n in range(1, 13)}, least=0)
    listed = [{"url": f"https://nli/{n}.jpg", "fl_id": str(100 + n), "label": ""} for n in range(1, 13)]
    browse.meta_mgr.nli_cache[_SID] = {"sys_id": _SID, "images_nli": listed}
    browse.meta_mgr.nli_images_of = lambda sid, _suffix: listed if sid == _SID else []
    monkeypatch.setattr(browse, "_browse_image_choice", lambda _sid, meta, _shelf, page, _ie: (meta, page - 1, None),
                        raising=False)
    from tests import test_desktop_all_pages_qt as ap
    monkeypatch.setattr(ap, "_row", lambda n, sid=_SID: {
        **_page(n, "\n".join([f"word{n} other{n}", "shared", *ap.LINES.split("\n")]), sid),
        "fl_id": f"FL{100 + n}", "full_header": f"IE7_P{n}_FL{100 + n}"})
    return service


def test_each_page_has_its_words_on_its_own_image(pages, opened):  # noqa: F811
    w, places = opened, opened.browse_word_places
    service = pages
    service.asked.clear()
    assert places.button.isHidden() and not places._rows
    _arrive(w, 0)
    assert _words(places) == ["word1", "other1", "shared"] and not places.button.isHidden()
    assert {p for _s, p, _t in service.asked} == {1}, "a page is asked about when it has its image"
    _arrive(w, 1)
    assert _words(places) == ["word1", "other1", "shared", "word2", "other2", "shared"]
    first, second = (all_pages.view(w).pane.blocks[n].viewer for n in (0, 1))
    _event(w.browse_text.viewport(), QEvent.Type.MouseMove, _over(places, 0))
    assert _marked(places) == ["word1"] and [item.scene() for item in places._shown.places] == [first.scene]
    # From the image: the same words, on the second page.
    middle = second.mapFromScene(second._pixmap_item.mapToScene(QPointF(0.5 * 800, 0.035 * 400)))
    _event(second.viewport(), QEvent.Type.MouseMove, middle)
    assert _marked(places) == ["word2"] and [item.scene() for item in places._shown.places] == [second.scene]


def test_an_image_let_go_takes_its_places_and_brings_them_back(pages, opened):  # noqa: F811
    w, places = opened, opened.browse_word_places
    _arrive(w, 0)
    _event(w.browse_text.viewport(), QEvent.Type.MouseMove, _over(places, 0))
    _images_to(w, 8)
    assert all_pages.view(w).pane.blocks[0].viewer is None
    assert not places._rows and not _marked(places) and not places.button.isHidden(), "the switch does not come and go"
    _images_to(w, 0)
    _arrive(w, 0)
    assert _words(places) == ["word1", "other1", "shared"]
    assert sum(p == 1 for _s, p, _t in pages.asked) == 1, "asked once"


def test_a_word_keeps_its_mark_when_another_pages_image_arrives(pages, opened):  # noqa: F811
    w, places = opened, opened.browse_word_places
    _arrive(w, 0)
    edit = w.browse_text
    edit.activateWindow()
    QApplication.sendEvent(edit, QFocusEvent(QEvent.Type.FocusIn, Qt.FocusReason.TabFocusReason))
    QTest.keyClick(edit, Qt.Key.Key_Left)
    QTest.keyClick(edit, Qt.Key.Key_Left)
    assert _marked(places) == ["other1"]
    _arrive(w, 1)
    assert _marked(places) == ["other1"] and places._cursor == 1
    for _n in range(2):
        QTest.keyClick(edit, Qt.Key.Key_Left)
    assert _marked(places) == ["word2"], "and the arrows go on into the next page"


def test_a_click_brings_the_other_side_and_the_pane_it_was_on_stays(pages, opened):  # noqa: F811
    w, places, view = opened, opened.browse_word_places, all_pages.view(opened)
    _arrive(w, 0)
    _arrive(w, 1)
    text, images = w.browse_text.verticalScrollBar(), view.pane.verticalScrollBar()
    i = _row_of(places, "word2")
    view.still(lambda: text.setValue(text.value() + w.browse_text.cursorRect(
        places._text_cursor(*places._rows[i][:3])).top() - w.browse_text.viewport().height() // 8))
    view.still(lambda: images.setValue(0))
    before = text.value()
    assert (view.text_page(), view.pane.current()) == (1, 0), "the two sides are on different pages"
    _click(w.browse_text.viewport(), _over(places, _row_of(places, "word2")))
    block = view.pane.blocks[1]
    assert text.value() == before, "the word is still under the pointer"
    assert 0 < images.value() and block.y() + 30 < images.value() + view.pane.viewport().height()
    assert view.pane.current() == 0, "scrolled only as far as the place, so the text would have followed"


def test_an_image_in_the_place_of_another_has_no_places(pages, opened):  # noqa: F811
    w, places = opened, opened.browse_word_places
    _arrive(w, 0)
    assert places._rows
    block = all_pages.view(w).pane.blocks[0]
    block.url = "https://nli/another.jpg"          # the library's did not load, and NLI's stands in
    places._look()
    assert not places._rows


def test_browse_has_its_own_page_again_after_all_pages(pages, opened):  # noqa: F811
    w, places = opened, opened.browse_word_places
    _arrive(w, 0)
    w.btn_b_all.click()
    _turns()
    assert places._alone and [text.pages for text in places._texts] == [[w._browse_page_key()]]


# -- the Reading Desk --------------------------------------------------------------------------------

def _nli(sid, count=2):
    return {"sys_id": sid, "images_nli": [{"url": f"https://nli/{sid}/{n}.jpg", "fl_id": str(n), "label": ""}
                                          for n in range(1, count + 1)]}


@pytest.fixture
def two(desk, monkeypatch):  # noqa: F811
    """A desk of two manuscripts of two pages, their images here."""
    w = desk
    service = _serve(monkeypatch, {(sid, n): f"{NAMES[sid].split()[-1]}w{n} page{n}" for sid in (_SID, OTHER) for n in (1, 2)})
    w.searcher.get_full_manuscript = lambda sid: [_page(n, f"{NAMES[sid].split()[-1]}w{n} page{n}", sid) for n in (1, 2)]
    for sid in (_SID, OTHER):
        w.meta_mgr.nli_cache[sid] = _nli(sid)
    w._browse_enter_reading_desk([{"sys_id": sid, "shelfmark": NAMES[sid], "sequence_order": n}
                                  for n, sid in enumerate((_SID, OTHER), 1)])
    _turns()
    _load(w)
    return w, w.browse_word_places, service


def _load(w):
    pane = w._browse_rd_image_scroll
    for viewer in [*pane._stack_viewers.values(), pane.main_viewer]:
        if viewer is not None:
            viewer.set_image(QPixmap.fromImage(_image()))
    QTest.qWait(80)
    _turns()


def test_the_desks_words_are_on_their_own_manuscripts_images(two):
    w, places, _service = two
    assert _words(places) == ["1w1", "page1", "1w2", "page2", "2w1", "page1", "2w2", "page2"]
    assert not places.button.isHidden()
    _event(w.browse_text.viewport(), QEvent.Type.MouseMove, _over(places, 4))
    viewer = w._browse_rd_image_scroll.viewer_of(f"{OTHER}#0") or w._browse_rd_image_scroll._stack_viewers[
        next(k for k in w._browse_rd_image_scroll._stack_viewers if k.startswith(OTHER))]
    assert _marked(places) == ["2w1"] and [item.scene() for item in places._shown.places] == [viewer.scene]


def test_the_desk_drawn_again_asks_nothing_again(two):
    w, places, service = two
    before = len(service.asked)
    w._browse_rd_render_text()
    QTest.qWait(60)
    _turns()
    assert len(places._rows) == 8 and len(service.asked) == before


def test_one_image_at_a_time_has_its_own_pages_places(two):
    from shared.reading_desk_views import VIEW_ONE
    w, places, _service = two
    w._browse_rd_image_scroll.view_buttons[VIEW_ONE].click()
    _turns()
    _load(w)
    assert _words(places) == ["1w1", "page1"]
    pane = w._browse_rd_image_scroll
    pane._choose_image(next(image for image in _images(w) if image["sys_id"] == OTHER and image["index"] == 1))
    _turns()
    _load(w)
    assert _words(places) == ["2w2", "page2"]


def _images(w):
    from desktop.reading_desk_images import desk_images
    return desk_images(w.browse_reading_desk_state.entries, w._browse_rd_image_lists())


def test_the_puzzle_images_have_none(two):
    from shared.reading_desk_views import VIEW_JOIN
    w, places, _service = two
    w.browse_reading_desk_state.image_view = VIEW_JOIN
    pane = w._browse_rd_image_scroll
    pane._stack_viewers, pane.main_viewer = {}, None
    pane.images_changed.emit()
    assert not places._rows and places.button.isHidden()


def test_an_editions_two_sides_are_on_the_two_images(two):
    w, places, service = two
    text = "Recto\n1w1 page1\nVerso\n1w2 page2"
    entry = w.browse_reading_desk_state.entries[0]
    entry.sources = [_source(text)]
    w._browse_rd_render()
    _turns()
    _load(w)
    assert _words(places)[:4] == ["1w1", "page1", "1w2", "page2"]
    pane = w._browse_rd_image_scroll
    views = [pane._stack_viewers[image["key"]] for image in _images(w) if image["sys_id"] == _SID]
    assert places._on[:4] == [views[0], views[0], views[1], views[1]]


def test_a_documents_one_text_is_on_the_images_of_all_its_fragments(two, monkeypatch):
    from shared.reading_desk_views import VIEW_ALL
    w, places, _service = two
    source = {**_source("1w1 page1\n2w2 page2", [{"canvas_num": 1, "text": "1w1 page1"}, {"canvas_num": 9, "text": "2w2 page2"}]),
              "source_scholar": "A", "pgpid": 5}
    document = {"known": True, "whole": True, "editions": [source], "translations": [],
                "fragments_on_desk": 2, "fragments_total": 2}
    monkeypatch.setattr(w, "_browse_rd_document_desk", lambda: document, raising=False)
    w.browse_reading_desk_state.pgpid, w.browse_reading_desk_state.image_view = 5, VIEW_ALL
    w._browse_rd_render()
    _turns()
    _load(w)
    pane = w._browse_rd_image_scroll
    views = {image["key"]: pane._stack_viewers.get(image["key"]) for image in _images(w)}
    of = {(image["sys_id"], image["index"]): views[image["key"]] for image in _images(w)}
    assert _words(places) == ["1w1", "page1", "2w2", "page2"]
    assert places._on == [of[_SID, 0]] * 2 + [of[OTHER, 1]] * 2


def test_a_manuscript_of_several_volumes_has_none_on_the_desk(two, monkeypatch):
    w, places, _service = two
    monkeypatch.setattr(word_places_views, "get_volumes_for_sys_id",
                        lambda sid: [{"ie_id": "IE1"}, {"ie_id": "IE2"}] if sid == _SID else [])
    w._browse_rd_render()
    _turns()
    _load(w)
    assert set(_words(places)) == {"2w1", "page1", "2w2", "page2"}


def test_browse_has_its_places_again_after_the_desk(two):
    w, places, _service = two
    w._browse_exit_reading_desk()
    _turns()
    assert places._alone and not places._rows


def test_the_switch_beside_the_line_numbers_serves_the_desk(two):
    w, places, _service = two
    reading_desk_bar.offer(w)
    assert places.button.isVisible()
    places.options.menu().actions()[0].trigger()
    _event(w.browse_text.viewport(), QEvent.Type.MouseMove, _over(places, 0))
    assert not _marked(places)
