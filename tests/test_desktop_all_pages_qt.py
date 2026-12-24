# -*- coding: utf-8 -*-
"""Browse's All pages (``desktop/all_pages.py``): every page's image beside its text, the two panes in
step, and Browse as it was once the view is left. And Print (``desktop/print_page.py``).

Built on Browse's real tab (the window of ``test_edit_mode_page_change_qt``), with a manuscript of
twelve pages and image loaders that fetch nothing.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import html
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QMarginsF, Qt, QThread, QUrl, pyqtSignal  # noqa: E402
from PyQt6.QtGui import QFont, QFontMetricsF, QImage, QKeyEvent, QPageLayout, QPixmap  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMenu, QWidget  # noqa: E402

from desktop import all_pages, print_page  # noqa: E402
from genizah_core import Config, tr  # noqa: E402
from shared.metadata_manager import OXFORD_IMAGE_CREDIT_EN  # noqa: E402
from tests.test_edit_mode_page_change_qt import _LOCAL, _SID, _page, _turns, answers, browse  # noqa: E402,F401
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: E402,F401  (fixture)

pytestmark = pytest.mark.gui

LINES = "\n".join(f"\u05e9\u05d5\u05e8\u05d4 {n}" for n in range(30))
PAGES = 12


class _Loader(QThread):
    """An image asked for, and not fetched: the test answers."""
    image_loaded = pyqtSignal(QImage)
    load_failed = pyqtSignal()
    asked = []

    def __init__(self, url):
        super().__init__()
        self.url = url

    def start(self, *_a):
        _Loader.asked.append(self)


def _row(n, sid=_SID, text=LINES):
    return {**_page(n, f"{n}\n{text}", sid), "fl_id": f"FL{100 + n}", "full_header": f"IE7_P{n}_FL{100 + n}"}


@pytest.fixture
def opened(browse, monkeypatch):  # noqa: F811
    """The view open on the twelve pages, from page 1."""
    monkeypatch.setattr(all_pages, "ImageLoaderThread", _Loader)
    monkeypatch.setattr(all_pages, "STILL", 0)
    _Loader.asked = []
    browse.searcher.get_full_manuscript.return_value = [_row(n) for n in range(1, PAGES + 1)]
    browse.show()
    _turns()
    browse.btn_b_all.setEnabled(True)
    browse.btn_b_all.click()
    _turns()
    return browse


def _view(w):
    return all_pages.view(w)


def _held(w):
    return [n for n, block in enumerate(_view(w).pane.blocks) if block.viewer is not None]


def _images_to(w, index):
    pane = _view(w).pane
    pane.verticalScrollBar().setValue(pane.blocks[0].height() * index)
    pane.fetch()


# -- the view ---------------------------------------------------------------------------------------

def test_every_page_has_its_text_and_its_image(opened):
    w = opened
    view = _view(w)
    assert len(view.pages) == len(view.pane.blocks) == len(view._headings) == PAGES
    text = w.browse_text.toPlainText()
    for n in range(1, PAGES + 1):
        assert f"{tr('Page')} {n}" in text and f"FL{100 + n}" in text
        assert view.pane.blocks[n - 1].name.text() == f"{tr('Page')} {n}"
    assert w.browse_splitter.count() == 4 and view.pane.isVisible() and w.browse_viewer.isHidden()
    assert w.browse_splitter.sizes()[3] >= 220
    height = view.pane.blocks[0].height()
    assert height == max(all_pages.LEAST_HEIGHT, view.pane.viewport().height())


def test_only_the_images_near_the_page_in_sight_are_held(opened):
    w = opened
    _view(w).pane.fetch()
    assert _held(w) == [0, 1]
    _images_to(w, 6)
    assert _held(w) == [5, 6, 7]                    # page 1's was let go
    asked = len(_Loader.asked)
    _images_to(w, 7)
    assert _held(w) == [5, 6, 7, 8] and len(_Loader.asked) == asked + 1     # none fetched twice


def test_each_pane_goes_to_the_page_the_other_is_on(opened):
    w = opened
    view, text = _view(w), w.browse_text.verticalScrollBar()
    for index in (4, 9, 2, 0):
        _images_to(w, index)
        assert (view.pane.current(), view.text_page()) == (index, index)
    seen = []
    for value in range(0, text.maximum() + 1, 15):
        text.setValue(value)
        assert text.value() == value                # the images did not send the text back
        assert view.pane.current() == view.text_page()
        seen.append(view.text_page())
    text.setValue(text.maximum())
    seen.append(view.text_page())
    assert seen == sorted(seen) and set(seen) == set(range(PAGES))
    assert view.pane.current() == PAGES - 1


def test_the_images_stay_where_they_were_scrolled_to_over_the_last_short_pages(opened):
    """The text has no room to bring a short page near its end to the top; the images do not follow it."""
    w = opened
    w.btn_b_all.click()
    w.searcher.get_full_manuscript.return_value = [_row(n, text=LINES if n < 9 else "") for n in range(1, PAGES + 1)]
    w.btn_b_all.click()
    _turns()
    for index in (8, 9, 10, 11, 9):
        _images_to(w, index)
        assert _view(w).pane.current() == index


def test_the_view_opens_at_the_page_browse_was_on(browse, monkeypatch):  # noqa: F811
    monkeypatch.setattr(all_pages, "ImageLoaderThread", _Loader)
    browse.searcher.get_full_manuscript.return_value = [_row(n) for n in range(1, 4)]
    browse.show()
    browse.browse_navigate(1)
    browse.btn_b_all.click()
    _turns()
    assert (_view(browse).pane.current(), _view(browse).text_page()) == (1, 1)


def _to_page(w):
    w.btn_b_all.page.click()


def _to_folio(w):
    w.current_browse_part_id = "a Part"
    w._on_browse_link_clicked(QUrl("genizah://load/990000000000002"))


def _to_desk(w):
    w._browse_enter_reading_desk([{"sys_id": "990000000000002", "shelfmark": "T-S 2", "sequence_order": 1}])


@pytest.mark.parametrize("leave", [_to_page, _to_folio, _to_desk, lambda w: w._open_local_browse(_LOCAL, {}),
                                   lambda w: w.browse_render_page(_page(3))],
                         ids=["page", "folio", "desk", "file", "page drawn"])
def test_every_way_out_puts_browse_back(opened, leave):
    w = opened
    _view(w).pane.fetch()
    leave(w)
    _turns()
    assert _view(w).pane is None and not w.btn_b_all.isChecked()
    panes = [w.browse_splitter.widget(n) for n in range(w.browse_splitter.count())]
    assert not any(isinstance(pane, all_pages.ImagePane) for pane in panes)
    assert w.browse_splitter.count() == (4 if leave is _to_desk else 3)     # the desk's own images
    if leave is _to_page:
        assert w.browse_viewer.isVisible() and w.browse_splitter.sizes()[2] >= 220
        assert w.btn_b_edit.isEnabled() and w.browse_text.toPlainText() == "page 1"
    w.browse_text.verticalScrollBar().setValue(1)           # nothing listens any more


def test_the_image_button_hides_the_images_and_brings_them_to_the_texts_page(opened):
    w = opened
    view = _view(w)
    w.btn_b_toggle_img.setEnabled(True)
    w.btn_b_toggle_img.click()
    _turns()
    assert view.pane.isHidden() and w.browse_viewer.isHidden()
    view._text_to(5)
    assert view.pane.current() == 0                 # hidden, they stay
    w.btn_b_toggle_img.click()
    _turns()
    assert view.pane.isVisible() and w.browse_viewer.isHidden() and view.pane.current() == view.text_page() == 5


def test_one_pages_version_and_edit_wait(opened):
    """The view has each page's automatic transcription: an edition of page 1, arriving late, does not
    take its place."""
    w = opened
    before = w.browse_text.toPlainText()
    assert not w.browse_version_combo.isEnabled() and not w.btn_b_edit.isEnabled()
    w._on_browse_pgp_loaded(_SID, [{"doc_relation": "Edition", "content": "AN EDITION", "id": 5,
                                    "source_scholar": "A", "pgpid": 1}], {})
    w.on_browse_enriched_loaded(_SID, {"title": "a title", "marc": {}})     # nor does the record
    _turns()
    assert w.browse_text.toPlainText() == before and w.browse_viewer.isHidden()
    assert not w.browse_version_combo.isEnabled() and not w.btn_b_edit.isEnabled()


def test_a_community_version_that_is_the_default_waits_too(opened):
    w = opened
    before, mine = w.browse_text.toPlainText(), {"id": 9, "source": "user", "user_name": "A", "is_current_default": True}
    w.corrections_client.get_page_versions.return_value = {"all_versions": [mine], "current_default": mine}
    w.corrections_client.get_version_content.return_value = {"content": "A VERSION OF ONE PAGE"}
    w.on_browse_enriched_loaded(_SID, {"title": "a title", "marc": {}})
    _turns()
    assert w.browse_text.toPlainText() == before and w.browse_version_combo.findText(f"{tr('by')} A", Qt.MatchFlag.MatchStartsWith) > 0
    w.btn_b_all.click()
    assert w.browse_text.toPlainText() == "page 1" and w.browse_version_combo.currentText() == "V0.8"


def test_a_words_place_is_on_browses_own_image(opened, monkeypatch):
    """The places are one page's, and so is their button: none here, and they are back after it."""
    from shared.word_positions import WORD, Mark
    from shared.word_positions_service import Overlay
    w, places = opened, opened.browse_word_places
    box = ((0.1, 0.1), (0.4, 0.1), (0.4, 0.2), (0.1, 0.2))
    monkeypatch.setattr(places, "_provider", lambda: "nli")
    image = QPixmap(800, 400)
    image.fill(Qt.GlobalColor.white)
    w.browse_viewer.scroll_area.set_image(image)

    def found():
        places._take(places._asked, [Overlay("nli", "kraken", 2.0, (Mark(0, 4, WORD, box),))])
        return bool(places._rows), not places.button.isHidden()
    assert found() == (False, False)
    w.btn_b_all.click()
    assert found() == (True, True)
    w.btn_b_all.click()
    assert (bool(places._rows), not places.button.isHidden()) == (False, False)


# -- a page's image -----------------------------------------------------------------------------------

def _window(meta, sid=_SID, images=(), volume=None, choice=None):
    return SimpleNamespace(
        meta_mgr=SimpleNamespace(nli_cache={sid: meta}, get_part_images=lambda _p: list(images),
                                 get_meta_for_id=lambda s: (f"MS heb. e.76/{s[-1]}", "")),
        current_browse_sid=sid, current_browse_volume_ie=volume,
        _browse_image_choice=choice or (lambda _sid, meta, _shelf, page, _ie: (meta, page - 1, None)))


def _asked(n=1, fl="101", image=None, ie="IE7", sid=_SID):
    return {"sid": sid, "p_num": n, "text": "", "fl_id": fl, "ie": ie, "label": "", "shelf": "T-S 1", "image": image}


NLI = Config.NLI_IIIF_BASE


def test_an_nli_page_has_its_own_photograph_else_the_one_in_its_place():
    listed = [{"url": f"{NLI}/FL9", "fl_id": "9"}, {"url": f"{NLI}/FL102", "fl_id": "102"}]
    win = _window({"images_nli": listed})
    assert all_pages.page_image(win, _asked(1, "102"))[0] == f"{NLI}/FL102/full/2000,/0/default.jpg"
    assert all_pages.page_image(win, _asked(1, "101"))[0] == f"{NLI}/FL9/full/2000,/0/default.jpg"
    assert all_pages.page_image(win, _asked(5, "101"))[0] == f"{NLI}/FL101/full/2000,/0/default.jpg"
    # Another volume's page: its place in the open volume's list says nothing.
    win = _window({"images_nli": listed}, volume="IE8")
    assert all_pages.page_image(win, _asked(1, "101"))[0] == f"{NLI}/FL101/full/2000,/0/default.jpg"
    assert all_pages.page_image(_window({}), _asked(1, "")) == ("", "")


def test_a_librarys_own_image_is_shown_where_browse_shows_it(monkeypatch):
    own = [{"url": "https://lib/1.jpg"}, {"url": "https://lib/2.jpg"}]
    win = _window({"images_ext": own, "images_nli": [], "external_provider": "cambridge"})
    url, credit = all_pages.page_image(win, _asked(2))
    assert url == "https://lib/2.jpg" and credit
    # Katz's images carry the FL number of the page they are of.
    scans = [{"url": "https://lib/b.jpg", "fl_id": "102"}, {"url": "https://lib/a.jpg", "fl_id": "101"}]
    win = _window({"images_ext": scans, "external_provider": "katz"})
    assert all_pages.page_image(win, _asked(1, "101"))[0] == "https://lib/a.jpg"


def test_an_oxford_parts_pages_have_their_leafs_two_sides():
    """By the leaf, not by the place: leaf 5 has no text here, and leaf 6 still has its own images."""
    images = [{"label": f"{leaf}{side}", "folio_num": leaf, "full_url": f"https://ox/{leaf}{side}.jpg"}
              for leaf in (4, 5, 6) for side in "ab"]
    win = _window({}, sid="990000000000004", images=images)
    win.current_browse_part_id, win.current_browse_part_folios = "p", [f"99000000000000{n}" for n in (4, 5, 6)]
    win.searcher = SimpleNamespace(get_full_manuscript=lambda sid: [] if sid.endswith("5") else [
        {"p_num": n, "text": "t", "fl_id": f"FL{n}", "full_header": ""} for n in (1, 2)])
    pages = all_pages.gather(win)
    assert [page["label"] for page in pages] == ["4a", "4b", "6a", "6b"]
    assert [all_pages.page_image(win, page)[0] for page in pages] == [f"https://ox/{x}.jpg" for x in ("4a", "4b", "6a", "6b")]
    assert {all_pages.page_image(win, page)[1] for page in pages} == {tr(OXFORD_IMAGE_CREDIT_EN)}
    assert f"genizah://load/{pages[2]['sid']}" in all_pages.text_html(pages, part=True)


def test_a_verso_whose_recto_has_no_text_has_its_own_scan():
    images = [{"label": f"4{side}", "folio_num": 4, "full_url": f"https://ox/4{side}.jpg"} for side in "ab"]
    win = _window({}, sid="990000000000004", images=images)
    win.current_browse_part_id, win.current_browse_part_folios = "p", ["990000000000004"]
    win.searcher = SimpleNamespace(get_full_manuscript=lambda _sid: [
        {"p_num": 2, "text": "t", "fl_id": "FL2", "full_header": ""}])
    (page,) = all_pages.gather(win)
    assert page["label"] == "4b" and all_pages.page_image(win, page)[0] == "https://ox/4b.jpg"


def test_an_image_that_does_not_load_is_tried_at_the_national_library(opened):
    block = _view(opened).pane.blocks[0]
    block.empty()
    _Loader.asked = []
    block.fill(lambda: ("https://lib/1.jpg", "The library"))
    _Loader.asked[-1].load_failed.emit()
    assert [loader.url for loader in _Loader.asked] == ["https://lib/1.jpg", all_pages.nli_url("101")]
    image = QImage(60, 40, QImage.Format.Format_RGB32)
    image.fill(0x336699)
    _Loader.asked[0].image_loaded.emit(image)               # the first one, late: not shown
    assert block.viewer._pixmap is None or block.viewer._pixmap.isNull()
    _Loader.asked[1].image_loaded.emit(image)
    assert block.viewer._pixmap.width() == 60
    assert block.said.full_text == tr("From the collections of the National Library of Israel")
    block.empty()
    block.fill(lambda: (all_pages.nli_url("101"), "x"))
    _Loader.asked[-1].load_failed.emit()
    assert block.viewer._msg_item.text() == tr("No Image") and not block.said.full_text


# -- print ------------------------------------------------------------------------------------------

def _menu(w):
    menu = QMenu()
    print_page.fill_menu(w, menu)
    return {action.text(): action.isEnabled() for action in menu.actions()}


BOTH, IMAGE, TEXT, ALL = (tr("Print this page image and text"), tr("Print this page image"), tr("Print this page text"),
                          tr("Print all manuscript pages"))


def _picture():
    picture = QPixmap(300, 500)
    picture.fill(Qt.GlobalColor.darkCyan)
    return picture


def test_print_offers_what_is_on_screen(browse):  # noqa: F811
    w = browse
    assert _menu(w) == {BOTH: False, IMAGE: False, TEXT: True, ALL: True}           # no image yet
    w.browse_viewer.scroll_area.set_image(_picture())
    assert _menu(w) == {BOTH: True, IMAGE: True, TEXT: True, ALL: True}
    w._browse_toggle_edit_mode()
    assert not any(_menu(w).values())
    w._browse_toggle_edit_mode()
    w.browse_reading_desk_active = True             # several manuscripts' texts, and the old image behind them
    assert not any(_menu(w).values())
    w.browse_reading_desk_active = False
    w.btn_b_all.setChecked(True)
    assert _menu(w) == {BOTH: False, IMAGE: False, TEXT: False, ALL: True}


def _pdf(tmp_path, body, *args, **kwargs):
    fitz = pytest.importorskip("fitz")
    from PyQt6.QtPrintSupport import QPrinter
    printer = QPrinter(QPrinter.PrinterMode.HighResolution)
    printer.setOutputFormat(QPrinter.OutputFormat.PdfFormat)
    printer.setPageMargins(QMarginsF(15, 15, 15, 15), QPageLayout.Unit.Millimeter)
    out = tmp_path / "sheet.pdf"
    printer.setOutputFileName(str(out))
    print_page.draw(printer, body, *args, **kwargs)
    with fitz.open(str(out)) as sheets:
        return [(sheet.rect, [sheet.get_image_bbox(image) for image in sheet.get_images(full=True)])
                for sheet in sheets]


def test_a_sheet_says_what_it_is_and_holds_the_image_and_the_text(browse, tmp_path):  # noqa: F811
    from desktop import browse_bars
    w = browse
    browse_bars.show_record(w, "A library | T-S 1", "")
    w.tabs.currentWidget.return_value = w.browse_tab
    w.browse_viewer.lbl_attribution.setText("A library <images>")
    body = print_page.page_html(w)
    citation = w._browse_page_citation().text
    assert w.meta_mgr.get_meta_for_id(_SID)[1] == "a title" and "a title" not in body   # the catalogue's
    for said in ("A library, T-S 1", "page 1", "{image}", html.escape(citation)):
        assert said in body, said
    sheets = _pdf(tmp_path, body, _picture())
    assert len(sheets) == 1
    paper, (image,) = sheets[0]
    assert paper.contains(image) and image.height <= print_page.IMAGE_SHARE * paper.height
    assert image.width / image.height == pytest.approx(300 / 500, abs=0.02)
    alone = _pdf(tmp_path, print_page.page_html(w, text=False), _picture(), alone=True)
    assert len(alone) == 1 and alone[0][1][0].height > image.height
    assert "{image}" not in print_page.page_html(w, image=False)


def test_an_image_has_its_librarys_credit_and_alone_no_other(browse):  # noqa: F811
    w = browse
    w.tabs.currentWidget.return_value = w.browse_tab
    w.browse_viewer.lbl_attribution.setText("A library <images>")
    citation = html.escape(w._browse_page_citation().text)
    assert "MiDRASH" in citation
    alone, text = print_page.page_html(w, text=False), print_page.page_html(w, image=False)
    assert "A library &lt;images&gt;" in alone.split("{image}")[1]
    assert citation not in alone and "MiDRASH" not in alone and "Dicta" not in alone
    assert citation in text and "A library &lt;images&gt;" not in text
    both = print_page.page_html(w)
    assert citation in both and "A library &lt;images&gt;" in both.split("{image}")[1]


def test_a_gap_in_the_text_is_as_wide_on_paper(browse):  # noqa: F811
    from PyQt6.QtGui import QTextDocument
    w = browse
    gap, sheet = "\u05d0\u05d1 [\u00a0\u00a0\u00a0\u00a0\u00a0\u00a0]\u05d2\u05d3", QTextDocument()     # the no-break spaces of an edition
    w.browse_text.setPlainText(gap)
    sheet.setHtml(print_page.page_html(w, image=False))
    assert "[" + 6 * " " + "]" in sheet.toPlainText()
    sheet.setHtml(print_page._text("a      b\nc"))
    assert sheet.toPlainText() == "a      b\nc"


def test_every_page_is_printed_with_the_automatic_transcriptions_credit(browse, tmp_path):  # noqa: F811
    w = browse
    w.searcher.get_full_manuscript.return_value = [_row(n) for n in range(1, 6)]
    body = print_page.all_html(w, all_pages.gather(w))
    assert all(f"<b>{tr('Page')} {n}</b>" in body for n in range(1, 6)) and "MiDRASH" in body
    assert len(_pdf(tmp_path, body)) > 1


def _previewed(text):
    """What the print preview shows of *text* in a window whose text is white."""
    from PyQt6.QtPrintSupport import QPrinter, QPrintPreviewWidget
    printer = QPrinter(QPrinter.PrinterMode.HighResolution)
    preview = QPrintPreviewWidget(printer)
    preview.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
    dark = preview.palette()
    for role in (dark.ColorRole.WindowText, dark.ColorRole.Text):
        dark.setColor(role, Qt.GlobalColor.white)
    for part in (preview, *preview.findChildren(QWidget)):
        part.setPalette(dark)
    preview.resize(600, 800)
    body = f"<div dir='rtl' style='font-size:60pt'>{text}</div>"
    preview.paintRequested.connect(lambda target: print_page.draw(target, body))
    preview.show()
    preview.updatePreview()
    preview.fitInView()
    _turns()
    shown = preview.grab().toImage()
    preview.hide()
    middle, dark_columns = shown.width() // 2, []
    for x in range(middle, shown.width()):
        column = [y for y in range(shown.height() // 2) if shown.pixelColor(x, y).lightness() < 60]
        dark_columns.append(len(column) if len(column) < shown.height() // 4 else -1)       # -1: the sheet's shadow
    return dark_columns[:dark_columns.index(-1)] if -1 in dark_columns else dark_columns


def test_the_preview_shows_the_text_as_it_prints(browse):  # noqa: F811
    """Qt's preview laid each run of letters out again, left to right (the comma jumped to the word's
    right), in the window's own colour: white on the white sheet in the dark theme."""
    word, with_comma = _previewed("\u05d0\u05d1\u05d2"), _previewed("\u05d0\u05d1\u05d2, 1")
    assert any(word)
    assert with_comma[-60:] == word[-60:] and any(word[-60:])


# -- the keys, and what the record's arrival writes -----------------------------------------------------

def _claims(box, key):
    """Whether *box* keeps Ctrl+Shift+*key* for itself, as Qt asks it before a window's shortcut."""
    event = QKeyEvent(QEvent.Type.ShortcutOverride, key,
                      Qt.KeyboardModifier.ControlModifier | Qt.KeyboardModifier.ShiftModifier)
    event.ignore()
    QApplication.sendEvent(box, event)
    return event.isAccepted()


def test_an_empty_go_to_box_leaves_the_arrows_to_the_next_manuscript(browse):  # noqa: F811
    box = browse.browse_go_box
    for key in (Qt.Key.Key_Left, Qt.Key.Key_Right):
        box.clear()
        assert not _claims(box, key)
        box.setText("T-S 12")
        assert _claims(box, key)                    # there it selects a word
    assert all(key.context() == Qt.ShortcutContext.WindowShortcut for key in browse._browse_keys)


def test_the_cursor_leaves_the_go_to_box_once_a_manuscript_is_open(browse, monkeypatch):  # noqa: F811
    from desktop import browse_bars
    monkeypatch.setattr(type(browse), "_browse_open_field", lambda *_a, **_k: None, raising=False)
    monkeypatch.setattr(browse_bars, "go_target", lambda *_a: ("sys", _SID))
    browse.show()
    browse.browse_go_box.setText(_SID)
    browse.browse_go_box.setFocus()
    browse_bars.go(browse)
    assert browse.focusWidget() is browse.browse_text and not browse.browse_go_box.text()


@pytest.mark.parametrize("credit", [["A library", "Ktiv"], [{"@value": "A library", "@language": "en"}, "Ktiv"],
                                    "A library Ktiv"], ids=["list", "dicts", "text"])
def test_a_credit_in_any_of_iiifs_forms_does_not_stop_the_record(browse, credit, monkeypatch):  # noqa: F811
    """NLI's manifest gives a list for some manuscripts, and all that came after the line it is
    written on was lost: the images, the versions, the Reading Desk and Find joins."""
    from desktop import browse_bars
    from desktop.browse_bars import credit_line, show_record
    said = []
    monkeypatch.setattr(browse_bars, "show_record", lambda *a: (said.append(a[2]), show_record(*a)))
    assert credit_line(credit) == "A library Ktiv" and credit_line(None) == ""
    w = browse
    w.btn_b_find_joins.setEnabled(False)
    w.on_browse_enriched_loaded(_SID, {"title": "a title", "physical_desc": credit, "marc": {}})
    _turns()
    assert said[0] == "a title | A library Ktiv"
    assert w.btn_b_find_joins.isEnabled() and w.btn_b_desk.isEnabled()


def test_a_label_has_room_for_the_whole_of_its_text():
    """On a screen at 125% to 300% the letters' widths are fractions of a pixel: rounded down, the
    label's last word was cut."""
    from desktop.ui_widgets import ElidingLabel
    label, fractions = ElidingLabel(""), 0
    for size in range(8, 24):
        font = QFont("Arial", size)
        font.setLetterSpacing(QFont.SpacingType.AbsoluteSpacing, 0.017 * size)      # fractions here too
        label.setFont(font)
        for text in ("Cambridge University Library", "\u05de\u05ea\u05d5\u05da 2 \u05e2\u05de\u05d5\u05d3\u05d9\u05dd", "Open in:"):
            needs = QFontMetricsF(font).horizontalAdvance(text)
            fractions += 0 < needs % 1 < 0.5
            label.setText(text)
            assert label.sizeHint().width() >= needs, (size, text)
    assert fractions
