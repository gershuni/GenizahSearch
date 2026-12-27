# -*- coding: utf-8 -*-
"""A fragment's page in the desktop Joins Lab (desktop/joins_page_pane.py): its image over its text. A late answer
of an earlier page never replaces the page on show."""
from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtWidgets import QApplication  # noqa: E402

from joins_lab_desktop import english, picture, sid, stub_readers  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

IMAGES = {"images": [{"url": f"https://h/p{n}.jpg"} for n in (1, 2, 3)]}


@pytest.fixture
def made(monkeypatch):
    english(monkeypatch)
    return stub_readers(monkeypatch)


@pytest.fixture
def pane(made):
    from desktop.joins_page_pane import PagePane
    out = PagePane(SimpleNamespace(searcher="the searcher", meta_mgr="the catalogue"),
                   lambda text, _page: [(0, 3)] if text.startswith("אבג") else [])
    out.shown, out.turns = [], []
    out.text_shown.connect(lambda *what: out.shown.append(what))
    out.turned.connect(out.turns.append)
    return out


def _text(reader, text, pages=3):
    reader.text_ready.emit({"text": text, "total_pages": pages})



def test_a_page_opens_with_its_text_then_its_image(pane, made):
    pane.open(sid(1), 2)
    [reader] = made["PageReader"]
    assert reader.args == ("the searcher", "the catalogue", sid(1), 2, True, "") and reader.started
    _text(reader, "אבגד\nשורה")
    assert pane.shown == [(2, 3, "אבגד\nשורה", "MiDRASH-v0.8")] and pane.browser.toPlainText() == "אבגד\nשורה"
    assert pane.where.full_text.strip("\u2066\u2069") == "2/3"
    assert made["ImageLoaderThread"] == []                          # its images are not known yet
    reader.images_ready.emit(IMAGES)
    [loader] = made["ImageLoaderThread"]
    assert "p2.jpg" in loader.args[0]
    loader.image_loaded.emit(picture())
    assert pane._full is not None and pane._full.width() == 60


def test_the_words_found_are_marked_in_the_text(pane, made):
    pane.open(sid(1), 1)
    _text(made["PageReader"][0], "אבגד")
    html = pane.browser.toHtml()
    assert "background-color" in html and "אבג" in html


def test_the_last_pages_text_does_not_stand_for_the_page_being_read(pane, made):
    pane.open(sid(1), 1)
    _text(made["PageReader"][0], "אבגד")
    pane.step(1)
    assert pane.where.full_text.strip("\u2066\u2069") == "2/3" and pane.browser.toPlainText() == "" == pane.text
    _text(made["PageReader"][1], "הוזח")
    pane.open(sid(2), 1)
    assert pane.browser.toPlainText() == ""
    assert [page for page, _pages, _lines, _version in pane.shown] == [1, 2]    # nothing is told until it is read


def test_a_late_answer_of_an_earlier_page_is_dropped(pane, made):
    pane.open(sid(1), 1)
    first = made["PageReader"][0]
    _text(first, "ראשון")
    first.images_ready.emit(IMAGES)
    late_image = made["ImageLoaderThread"][0].image_loaded.slots[0]
    late_text = first.text_ready.slots[0]
    pane.next.click()
    second = made["PageReader"][1]
    assert first.cancelled and made["ImageLoaderThread"][0].cancelled and pane.turns == [2]
    assert second.args[4] is False                                  # the fragment's images are known
    _text(second, "שני")
    late_text({"text": "ראשון", "total_pages": 3})
    late_image(picture(99))
    assert pane.text == "שני" and pane._full is None
    made["ImageLoaderThread"][1].image_loaded.emit(picture(44))
    assert pane._full.width() == 44


def test_an_image_that_does_not_load_leaves_no_earlier_one(pane, made):
    pane.open(sid(1), 1)
    reader = made["PageReader"][0]
    reader.images_ready.emit(IMAGES)
    made["ImageLoaderThread"][0].image_loaded.emit(picture())
    pane.next.click()
    assert pane._full is None                                       # the last page's does not stand under this one's number
    made["ImageLoaderThread"][1].load_failed.emit()
    assert pane._full is None and pane.browser is not None
    pane.open_fullscreen()                                          # no image: nothing opens
    assert pane._fullscreen is None


def test_the_full_screen_never_keeps_another_pages_image(pane, made):
    pane.open(sid(1), 1)
    reader = made["PageReader"][0]
    _text(reader, "\u05d0")
    reader.images_ready.emit(IMAGES)
    made["ImageLoaderThread"][0].image_loaded.emit(picture())
    pane.open_fullscreen()
    window = pane._fullscreen
    window.hide()
    assert window._lbl_page.text() == "1 / 3" and window._scroll_area._pixmap_item.isVisible()
    window.page_changed.emit(1)
    made["ImageLoaderThread"][1].load_failed.emit()
    assert window._lbl_page.text() == "2 / 3" and not window._scroll_area._pixmap_item.isVisible()
    window.page_changed.emit(1)                                     # and the next one that loads is shown
    made["ImageLoaderThread"][2].image_loaded.emit(picture())
    assert window._lbl_page.text() == "3 / 3" and window._scroll_area._pixmap_item.isVisible()
    window.close()


def test_a_fragment_with_no_images_still_has_its_text(pane, made):
    pane.open(sid(1), 1)
    reader = made["PageReader"][0]
    _text(reader, "טקסט", pages=1)
    reader.images_ready.emit({})
    [loader] = made["ImageLoaderThread"]
    assert loader.args[0] == "" and pane.text == "טקסט"             # its library may have one of its own
    loader.load_failed.emit()
    assert pane.scroll_area._msg_item.text() == "No image"
    assert not pane.back.isEnabled() and not pane.next.isEnabled()


@pytest.mark.parametrize("shown, whose, at", [("images_nli", "nli", 1), ("images_ext", "cambridge", 0)])
def test_the_images_are_those_of_the_list_on_show(pane, made, monkeypatch, shown, whose, at):
    """A library's images that do not match the pages give way to NLI's, and stay beside them: the places of the
    words are then NLI's too."""
    from shared import nli_crossref_service as crossref
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda _sid, _page, _images: {"canvas_index": 0})
    meta = {"images_nli": [{"url": f"https://nli/p{n}.jpg"} for n in (1, 2)], "external_provider": "cambridge",
            "images_ext": [{"url": f"https://cudl/c{n}.jpg"} for n in (1, 2, 3)]}
    pane.open(sid(1), 2)
    made["PageReader"][0].images_ready.emit({**meta, "images": meta[shown]})
    [loader] = made["ImageLoaderThread"]
    assert meta[shown][at]["url"].rsplit("/", 1)[1] in loader.args[0]
    loader.image_loaded.emit(picture())
    assert pane._image_of(pane._key()) == (pane.scroll_area, whose)


def test_the_pages_end_where_the_fragment_does(pane, made):
    pane.open(sid(1), 3)
    _text(made["PageReader"][0], "ג")
    assert not pane.next.isEnabled() and pane.back.isEnabled()
    pane.step(1)
    assert pane.page == 3 and len(made["PageReader"]) == 1
    pane.step(-1)
    assert pane.page == 2


def test_another_fragment_and_none(pane, made):
    pane.open(sid(1), 2)
    _text(made["PageReader"][0], "א")
    pane.open(sid(2), 1)
    assert pane.pages == 0 and pane.images == [] and made["PageReader"][1].args[4] is True
    pane.close_page()
    assert made["PageReader"][1].cancelled and pane.sys_id == "" and pane.browser.toPlainText() == ""
    assert not pane.next.isEnabled() and pane.where.full_text == ""


def test_the_size_of_the_letters_is_one_for_every_pane(pane, made, monkeypatch):
    from desktop import joins_page_pane as module
    kept = {}
    monkeypatch.setattr(module, "load_app_config", lambda: dict(kept))
    monkeypatch.setattr(module, "save_app_config", kept.update)
    other = module.PagePane(SimpleNamespace(searcher=None, meta_mgr=None))
    before = pane.browser.font().pointSize()
    pane.larger.click()
    assert pane.browser.font().pointSize() == other.browser.font().pointSize() == before + 1
    kept[module.TEXT_PT_KEY] = module.LEAST_PT
    pane.smaller.click()
    assert kept[module.TEXT_PT_KEY] == module.LEAST_PT and not other.smaller.isEnabled()
    kept[module.TEXT_PT_KEY] = "large"                              # a setting that cannot be read
    assert module.text_size().value() == module.TEXT_PT


def test_the_text_gives_its_room_to_the_image_and_the_list_of_versions_stays(pane):
    """The form of the missing words has the lines of the version chosen there."""
    pane.show()
    pane.set_text_visible(False)
    assert not pane.browser.isVisible() and pane.versions.combo.isVisible()
    assert not pane.numbers.isVisible() and not pane.smaller.isVisible()
    pane.set_text_visible(True)
    assert pane.browser.isVisible() and pane.versions.combo.isVisible() and pane.numbers.isVisible()
    assert pane.head.parentWidget() is pane.lower and pane.head.y() < pane.browser.y()
    pane.hide()


def test_closing_stops_what_is_read(pane, made):
    pane.open(sid(1), 1)
    pane.stop()
    assert made["PageReader"][0].cancelled and pane._reader is None


# -- the reader itself ---------------------------------------------------------------------------------------

def _run(searcher, catalogue, images_too=True, cancel=False, volume=""):
    from desktop.joins_page_pane import PageReader
    reader = PageReader(searcher, catalogue, sid(1), 2, images_too, volume)
    got = []
    reader.text_ready.connect(lambda there: got.append(("text", there)))
    reader.images_ready.connect(lambda meta: got.append(("images", meta)))
    if cancel:
        reader.cancel()
    reader.run()                                                    # on this thread
    return got


@pytest.fixture
def two_volumes(monkeypatch):
    """The first manuscript has two, and each numbers its pages from 1: the second one's name."""
    from desktop import joins_workers
    volumes = [{"ie_id": "IE1", "suffix": 1}, {"ie_id": "IE2", "suffix": 2}]
    monkeypatch.setattr("genizah_core.get_volumes_for_sys_id", lambda _sid: volumes)
    monkeypatch.setattr(joins_workers, "get_volumes_for_sys_id", lambda s: volumes if s == sid(1) else [])
    return joins_workers.volume_of(sid(1), "IE2_P000001_FL21")


def test_a_page_of_a_later_volume_is_read_there(two_volumes, monkeypatch):
    from desktop.joins_workers import library_picture, page_picture_url, volume_of
    assert (two_volumes, volume_of(sid(3), "IE2_P000001_FL21"), volume_of(sid(1), f"{sid(1)}|vs")) == ("IE2", "", "")
    of = {None: "FL11", "IE1": "FL11", "IE2": "FL21"}
    searcher = SimpleNamespace(get_browse_page=lambda _sid, page, volume_ie=None: {"p_num": page, "full_header": of[volume_ie]})
    catalogue = SimpleNamespace(enrich_metadata=lambda _sid, suffix=1: {"suffix": suffix}, parse_full_id_components=lambda h: {"fl_id": h},
                                _resolve_thumbnail=lambda ids: f"https://iiif.nli.org.il/IIIFv21/{ids[0]}/full/400,/0/default.jpg")
    assert _run(searcher, catalogue, volume="IE2") == [("text", {"p_num": 2, "full_header": "FL21"}), ("images", {"suffix": 2})]
    assert "FL21" in page_picture_url(searcher, catalogue, sid(1), 1, 400, "IE2")
    monkeypatch.setattr("shared.library_images.library_page_image", lambda *_a: "the library's first page")
    assert library_picture(catalogue, sid(1), 1, 400, "IE1")() == "the library's first page"
    assert library_picture(catalogue, sid(1), 1, 400, "IE2")() == ""        # its own are counted from the first


def test_the_pages_of_a_later_volume_have_its_images(pane, made, two_volumes):
    pane.open(sid(1), 1, two_volumes)
    assert made["PageReader"][-1].args[-1] == "IE2"
    library = [{"url": "https://library/1.jpg"}, {"url": "https://library/2.jpg"}]
    made["PageReader"][-1].images_ready.emit({"images": library, "images_ext": library, "external_provider": "manchester",
                                              "images_nli": [{"url": "https://h/second-1.jpg"}]})
    assert "second-1.jpg" in made["ImageLoaderThread"][-1].args[0]
    pane.pages = 2
    pane.step(1)
    assert made["PageReader"][-1].args[-1] == "IE2"
    pane.open(sid(1), 1)                                            # the same number, of the first
    assert made["PageReader"][-1].args[-2:] == (True, "")


def test_the_reader_reads_the_text_first_and_survives_what_fails():
    def broken(*_a):
        raise OSError("gone")
    searcher = SimpleNamespace(get_browse_page=lambda _sid, page: {"text": f"page {page}"})
    catalogue = SimpleNamespace(enrich_metadata=lambda _sid: IMAGES)
    assert _run(searcher, catalogue) == [("text", {"text": "page 2"}), ("images", IMAGES)]
    assert _run(searcher, catalogue, images_too=False) == [("text", {"text": "page 2"})]
    assert _run(SimpleNamespace(get_browse_page=broken), SimpleNamespace(enrich_metadata=broken)) == [("text", {}), ("images", {})]
    assert _run(searcher, catalogue, cancel=True) == []


def _neighbours(_sid, page):
    """The search engine's answer: a page it has no text of gets the one before it."""
    return {"text": "the first page", "p_num": 1, "total_pages": 1, "full_header": "FL111"} if page in (1, 2) else {}


def test_a_page_with_no_transcription_never_has_its_neighbours(monkeypatch):
    """Not its text, in the page's own place or beside the tear, and not its picture."""
    import time

    from desktop.joins_workers import PageTexts, page_picture_url
    from shared import shelfmark_tree_details as pictures
    searcher = SimpleNamespace(get_browse_page=_neighbours)
    assert _run(searcher, None, images_too=False) == [("text", {"total_pages": 1})]
    texts, got = PageTexts(searcher), []
    for page in (1, 2):
        texts.read(sid(1), page, got.append)
    until = time.monotonic() + 5
    while len(got) < 2 and time.monotonic() < until:
        _app.processEvents()
    assert got == ["the first page", ""]
    monkeypatch.setattr(pictures, "sized_image_url", lambda url, _width: url)
    monkeypatch.setattr(pictures, "page_image_urls", lambda *_a: ["one", "two"])
    catalogue = SimpleNamespace(parse_full_id_components=lambda header: {"fl_id": header}, _resolve_thumbnail=lambda ids: ids[0])
    assert [page_picture_url(searcher, catalogue, sid(1), page) for page in (1, 2)] == ["FL111", "two"]
