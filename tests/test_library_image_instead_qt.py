# -*- coding: utf-8 -*-
"""The library's own image where the National Library's does not load (desktop/image_loader.py: ``instead``), as
the Joins Lab shows it, and what it says where no server answers."""
from __future__ import annotations

import sys
import threading
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
import requests  # noqa: E402
from PyQt6.QtCore import QBuffer, QIODevice  # noqa: E402
from PyQt6.QtGui import QImage, QPixmap  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop import image_loader  # noqa: E402
from desktop.image_loader import ImageLoaderThread  # noqa: E402
from shared import nli_circuit_breaker as breaker  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

NLI = "https://iiif.nli.org.il/IIIFv21/FL4242/full/400,/0/default.jpg"
OWN = "https://images.lib.cam.ac.uk/iiif/MS-1.jp2/full/400,/0/default.jpg"
NOT_ANSWERING = "The library's image server is not answering."


def _jpeg(width=400, height=560):
    image = QImage(width, height, QImage.Format.Format_RGB32)
    image.fill(0xFF886644)
    buffer = QBuffer()
    buffer.open(QIODevice.OpenModeFlag.WriteOnly)
    image.save(buffer, "JPG")
    return bytes(buffer.data())


class _Answer:
    def __init__(self, content=b"", status=200):
        self.content, self.status_code, self.headers = content, status, {"Content-Type": "image/jpeg"}

    def close(self):
        pass


@pytest.fixture
def servers(tmp_path, monkeypatch):
    """What each server answers, by a part of its address; the addresses asked, in order."""
    from shared import host_circuit_breaker
    monkeypatch.setattr(image_loader.Config, "IMAGE_CACHE_DIR", str(tmp_path))
    image_loader.clear_memory()
    breaker._reset_for_tests()
    host_circuit_breaker._reset_for_tests()
    answers, asked = {}, []

    def get(url, **_kwargs):
        asked.append(url)
        answer = next((a for part, a in answers.items() if part in url), _Answer(status=404))
        if isinstance(answer, Exception):
            raise answer
        return answer
    monkeypatch.setattr(image_loader, "nli_image_get", get)
    yield SimpleNamespace(answers=answers, asked=asked)
    breaker._reset_for_tests()
    host_circuit_breaker._reset_for_tests()
    image_loader.clear_memory()


def _run(url, instead=None):
    """(the loader, run on this thread; its picture or None)."""
    got = []
    loader = ImageLoaderThread(url, instead)
    loader.image_loaded.connect(got.append)
    loader.load_failed.connect(lambda: got.append(None))
    loader.run()
    assert len(got) == 1
    return loader, got[0]


def test_the_librarys_image_comes_when_the_national_librarys_does_not(servers):
    servers.answers.update({"nli.org.il": requests.exceptions.ReadTimeout("slow"), "lib.cam": _Answer(_jpeg())})
    loader, picture = _run(NLI, lambda: OWN)
    assert picture is not None and loader.used_instead and servers.asked == [NLI, OWN]    # not its large copies first


def test_the_library_is_not_asked_while_the_national_librarys_image_loads(servers):
    servers.answers["nli.org.il"] = _Answer(_jpeg())
    loader, picture = _run(NLI, lambda: pytest.fail("asked for nothing"))
    assert picture is not None and not loader.used_instead and servers.asked == [NLI]


def test_the_national_librarys_other_copies_are_the_last_resort(servers):
    servers.answers["thumbnail"] = _Answer(_jpeg(300, 420) + b"\0" * 5000)
    loader, picture = _run(NLI, lambda: "")
    assert picture is not None and not loader.used_instead
    assert servers.asked[0] == NLI and "rosetta" in servers.asked[1] and servers.asked.count(NLI) == 1


def test_a_server_that_is_down_is_told_from_an_image_there_is_not(servers):
    assert not _run(NLI, lambda: "")[0].not_answering                       # 404 of each
    servers.answers["nli.org.il"] = requests.exceptions.ConnectionError("down")
    assert _run(NLI, lambda: "")[0].not_answering
    servers.answers["nli.org.il"] = _Answer(status=503)
    assert _run(NLI)[0].not_answering


def test_after_a_few_failures_the_next_images_wait_for_nothing(servers):
    servers.answers.update({"nli.org.il": requests.exceptions.ReadTimeout("slow"), "lib.cam": _Answer(_jpeg())})
    for n in range(breaker.NLI_CIRCUIT_THRESHOLD):
        _run(NLI.replace("4242", str(n)), lambda: OWN)
    servers.asked.clear()
    image_loader.clear_memory()
    loader, picture = _run(NLI, lambda: OWN.replace("MS-1", "MS-2"))
    assert picture is not None and not any("nli.org.il" in url for url in servers.asked)
    assert _run(NLI.replace("4242", "77"), lambda: "")[0].not_answering


def test_the_libraries_are_asked_for_a_few_at_a_time(servers):
    servers.answers["lib.cam"] = _Answer(_jpeg())
    inside, most, free, lock = [0], [0], threading.Event(), threading.Lock()

    def instead():
        with lock:
            inside[0] += 1
            most[0] = max(most[0], inside[0])
        free.wait(0.15)
        with lock:
            inside[0] -= 1
        return ""
    loaders = [ImageLoaderThread("", instead) for _ in range(12)]
    threads = [threading.Thread(target=loader.load_now) for loader in loaders]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
    assert 2 <= most[0] <= image_loader.SESSION_POOL_SIZE


def test_an_image_no_longer_wanted_asks_no_library(servers):
    loader = ImageLoaderThread(NLI, lambda: pytest.fail("asked for nothing"))
    loader.cancel()
    assert loader.load_now() is None


# -- in the lab ---------------------------------------------------------------------------------------------------

def _picture_of(loader):
    """The address the lab's loader would ask for in place of its own."""
    return loader.args[1]()


@pytest.fixture
def own_images(monkeypatch):
    """The library's own images; what was asked: (sys_id, page, width)."""
    from shared import library_images
    asked = []

    def address(_meta, sys_id, page, width=400):
        asked.append((sys_id, page, width))
        return f"https://own/{page}.jpg"
    monkeypatch.setattr(library_images, "library_page_image", address)
    return asked


def test_a_results_picture_is_its_librarys_when_the_national_librarys_fails(monkeypatch, own_images):
    from joins_lab_desktop import candidate, english, make_pane, picture, show, sid
    english(monkeypatch)
    pane = make_pane(monkeypatch)
    show(pane, [candidate(1), candidate(2), candidate(3)])
    finder, loaders = pane.made["PictureFinder"][-1], pane.made["ImageLoaderThread"]
    finder.resolved.emit(0, 1, "https://nli/1.jpg", False)
    finder.resolved.emit(1, 1, "", False)               # the National Library knows of none
    finder.resolved.emit(2, 1, "", True)                # it was asked, and did not answer
    assert [_picture_of(loader) for loader in loaders] == ["https://own/1.jpg"] * 3
    assert [(s, p) for s, p, _w in own_images] == [(sid(1), 1), (sid(2), 1), (sid(3), 1)]
    loaders[0].image_loaded.emit(picture())
    loaders[1].load_failed.emit()
    loaders[2].load_failed.emit()
    cards = pane.cards
    assert cards[0].img.pixmap() is not None
    assert (cards[1].img.said(), cards[2].img.said()) == ("No image", NOT_ANSWERING)
    assert cards[2].img.toolTip() == NOT_ANSWERING and not cards[1].img.toolTip()
    assert loaders[0].args[0] == "https://nli/1.jpg"


def test_a_small_picture_says_no_image_where_the_longer_words_would_be_cut(monkeypatch):
    from joins_lab_desktop import english
    from desktop.joins_parts import Picture
    english(monkeypatch)
    drawn = []

    def written(side):
        import desktop.joins_parts as parts
        picture = Picture(side)
        picture.set_pixmap(None, True)
        real = parts.QPainter.drawText
        with monkeypatch.context() as patch:
            patch.setattr(parts.QPainter, "drawText", lambda self, *args: (drawn.append(args[-1]), real(self, *args))[1])
            picture.grab()
        return drawn[-1]
    assert written(40) == "No image"
    assert written(260) == NOT_ANSWERING


def test_the_known_joins_pictures_too(monkeypatch, own_images):
    from desktop import join_workbench as lab
    from joins_lab_desktop import picture, sid
    made = []

    class _Loader:
        def __init__(self, url, instead):
            self.url, self.instead, self.not_answering = url, instead, True
            made.append(self)

        def load_now(self):
            return picture() if len(made) == 1 and self.instead() else None
    monkeypatch.setattr(lab, "ImageLoaderThread", _Loader)

    def down(_sid, size=0):
        raise OSError("no server")
    worker = lab.ThumbBatchWorker(SimpleNamespace(meta_mgr=SimpleNamespace(get_thumbnail=down)), 7, [sid(1), "", sid(2)])
    got = []
    worker.resolved.connect(lambda *what: got.append(what))
    worker.run()
    assert [(gen, at, image is not None, no_answer) for gen, at, image, no_answer in got] == [
        (7, 0, True, False), (7, 1, False, False), (7, 2, False, True)]


@pytest.fixture
def pages(monkeypatch):
    """A fragment's pages and the loaders they made."""
    from desktop.joins_page_pane import PagePane
    from joins_lab_desktop import english, sid, stub_readers
    english(monkeypatch)
    made = stub_readers(monkeypatch)
    pane = PagePane(SimpleNamespace(searcher=None, meta_mgr="the catalogue"), lambda _text, _page: [])

    def opened(page, meta):
        pane.open(sid(1), page)
        reader = made["PageReader"][-1]
        reader.text_ready.emit({"text": "שורה", "total_pages": 2})
        reader.images_ready.emit(meta)
        return made["ImageLoaderThread"][-1]
    pane.opened = opened
    return pane


def test_each_of_a_pages_two_images_stands_in_for_the_other(pages, own_images, monkeypatch):
    from joins_lab_desktop import picture, sid
    from shared import nli_crossref_service as crossref
    nli = [{"url": "https://nli/1.jpg"}, {"url": "https://nli/2.jpg"}]
    loader = pages.opened(2, {"images_nli": nli, "images": nli})
    assert loader.args[0] == "https://nli/2.jpg" and _picture_of(loader) == "https://own/2.jpg"
    assert own_images == [(sid(1), 2, 2000)]
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda _sid, at, _images: {"canvas_index": at})
    ext = [{"url": "https://images.lib.cam.ac.uk/iiif/a"}, {"url": "https://images.lib.cam.ac.uk/iiif/b"}]
    loader = pages.opened(2, {"images_nli": nli, "images_ext": ext, "images": ext, "external_link": "https://cudl.lib.cam.ac.uk/view/MS-1"})
    assert "iiif/b" in loader.args[0] and _picture_of(loader) == "https://nli/2.jpg"
    loader.used_instead = True
    loader.image_loaded.emit(picture())
    assert pages._shown_whose == "nli"                   # the words' places are then of the National Library's image


def test_a_page_says_when_the_server_does_not_answer(pages):
    nli = [{"url": "https://nli/1.jpg"}]
    loader = pages.opened(1, {"images_nli": nli, "images": nli})
    loader.not_answering = True
    loader.load_failed.emit()
    assert pages.scroll_area._msg_item.text() == NOT_ANSWERING
    loader = pages.opened(1, {"images_nli": nli, "images": nli})
    loader.load_failed.emit()
    assert pages.scroll_area._msg_item.text() == "No image"


def test_an_oxford_leafs_page_is_not_the_first_image_of_its_part(pages, monkeypatch):
    """The Bodleian's list is of the whole part."""
    from desktop import joins_page_pane
    monkeypatch.setattr(joins_page_pane, "oxford_page_image", lambda _meta, _sid, page: f"https://bod/leaf16-{page}.jpg")
    monkeypatch.setattr(joins_page_pane, "detect_external_provider", lambda _meta: "oxford")
    monkeypatch.setattr(joins_page_pane, "page_count", lambda _sid, _images, whose: 2 if whose == "oxford" else 20)
    part = [{"url": f"https://bod/leaf{leaf}-{side}.jpg"} for leaf in range(1, 11) for side in (1, 2)]
    loader = pages.opened(2, {"images_nli": [], "images_ext": part, "images": part})
    assert loader.args[0] == "https://bod/leaf16-2.jpg"
    assert pages.pages == 2                              # and the arrows end with the leaf, not with its part


def test_a_start_picture_is_its_librarys_too(monkeypatch, own_images):
    from joins_lab_desktop import english, make_lab, picture
    english(monkeypatch)
    lab = make_lab(monkeypatch)
    lab.show()
    finder = lab.made["lab.PictureFinder"][-1]
    finder.resolved.emit(0, 1, "", True)
    finder.resolved.emit(1, 1, "https://nli/1.jpg", False)
    first, second = lab.made["lab.ImageLoaderThread"][-2:]
    assert _picture_of(first) == "https://own/1.jpg" and own_images[0][2] == 600
    first.load_failed.emit()
    second.image_loaded.emit(picture())
    tiles = lab._start.tiles()
    assert tiles[0].picture.said() == NOT_ANSWERING and tiles[1].picture.pixmap() is not None
    lab.close()


assert QPixmap       # a QPixmap needs the application made above
