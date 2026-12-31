# -*- coding: utf-8 -*-
"""Browse's All pages: every page's image beside that page's text, as on the website
(``web/pages/browse_all_pages.py``).

``gather`` reads the manuscript's pages (an Oxford part's, over its folios) and ``text_html`` writes
them for the text pane, each under its heading. ``AllPages``, one for the window, holds the view:

* ``open`` puts a pane of images (``ImagePane``) in the place of the page's own image, and binds the
  two panes: a page is the one being read once its heading is in the upper 40% of its pane, and the
  other pane then goes to it. ``close`` puts Browse back as it was. The view has the automatic
  transcription of each page, so the page's version chooser and Edit wait until it is left.
* Each block of the pane is as high as the pane. A block's image is fetched when it is near the part
  in sight and let go when it is far from it: a long manuscript never holds more than a few images.

A page's image is the one the page alone would show (``page_image``); one that does not load is
tried at the National Library of Israel, whose credit it then takes.
"""
from __future__ import annotations

import html
import re
from bisect import bisect_right

from PyQt6 import sip
from PyQt6.QtCore import QObject, QSize, Qt, QTimer, pyqtSignal
from PyQt6.QtGui import QPixmap
from PyQt6.QtWidgets import QApplication, QHBoxLayout, QLabel, QScrollArea, QVBoxLayout, QWidget

from desktop import edit_mode, theme, word_places_views
from desktop.browse_bars import QuietLabel, credit_line
from desktop.gui_threads import VolumeManifestThread, _retire_worker
from desktop.image_loader import ImageLoaderThread
from desktop.reading_desk_images import bounded_image, full_image_url, image_tools
from desktop.viewers import ZoomableScrollArea, default_source, detect_external_provider, with_oxford_folio
from desktop.widgets import folio_of_page, text_lines_to_html
from desktop.word_places import page_index
from genizah_core import CURRENT_LANG, Config, get_logger, get_volumes_for_sys_id, resolve_volume_suffix, tr
from shared.new_readings import page_note

logger = get_logger(__name__)

#: A page is being read once its heading is in this upper part of its pane (the website's).
BAND = 0.4
#: The least height of a page's block.
LEAST_HEIGHT = 320
#: Blocks this many from the one in sight have their image; those past the second number let it go.
NEAR, FAR = 1, 3
#: How long the pane is still before its images are fetched, in ms: a dragged scroll bar passes over
#: pages nobody asked to see.
STILL = 90


# -- the manuscript's pages -------------------------------------------------------------------------

def gather(win):
    """Every page of what Browse has open, in order: dicts with ``sid``, ``p_num``, ``text``,
    ``fl_id``, ``ie`` (its volume), ``label`` (its folio, "1r"), ``shelf`` and, in an Oxford part, the
    part's own ``image``. A page without text is not among them."""
    from shared.browse_map_utils import _extract_ie_from_header
    part = getattr(win, "current_browse_part_id", None)
    folios = getattr(win, "current_browse_part_folios", None) if part else None
    scans = (win.meta_mgr.get_part_images(part) or []) if folios else []
    pages = []
    for sid in folios or [win.current_browse_sid]:
        shelf = win.meta_mgr.get_meta_for_id(sid)[0]
        shelf = shelf if shelf and shelf != "Unknown" else sid
        labels = (win.meta_mgr.nli_cache.get(sid) or {}).get("canvas_map") or {}
        for page in win.searcher.get_full_manuscript(sid) or []:
            ie = _extract_ie_from_header(page.get("full_header") or "")
            # A leaf's two scans, its recto first: its odd pages have the one, its even pages the other.
            folio = folio_of_page(sid, shelf, ie) if scans else None
            sides = [scan for scan in scans if folio is not None and scan.get("folio_num") == folio]
            # By its number: a page without text is missing here, and would move the ones after it.
            image = sides[min((int(page["p_num"]) - 1) % 2, len(sides) - 1)] if sides else None
            digits = re.sub(r"\D", "", str(page.get("fl_id") or ""))
            pages.append({
                "sid": sid, "p_num": page["p_num"], "text": page.get("text") or "", "fl_id": digits, "note": page_note(page, tr),
                "ie": ie, "shelf": shelf, "image": image,
                "label": ((image or {}).get("label") or "") if folios else labels.get(digits, "")})
    return pages


def page_name(page):
    """"Page 3 · 2r"."""
    label = f" \u00b7 \u2066{page['label']}\u2069" if page["label"] else ""
    return f"{tr('Page')} {page['p_num']}{label}{page.get('note', '')}"


def text_html(pages, part=False):
    """The pages' text, each under its heading, the anchor of page *n* being ``page_<n>``. In an
    Oxford *part* the heading opens the folio it names."""
    tones = theme.shades(theme.is_dark(QApplication.palette()))
    side = "rtl" if CURRENT_LANG == "he" else "ltr"
    written = []
    for index, page in enumerate(pages):
        name, note = html.escape(page_name(page)), f"FL{page['fl_id']}" if page["fl_id"] else ""
        if part:
            name = f"<a href='genizah://load/{page['sid']}'>{name}</a>"
            note = html.escape(page["shelf"])
        written.append(
            f"<p dir='{side}' style='margin-top:{18 if index else 2}px; margin-bottom:4px;'>"
            f"<a name='page_{index}'></a><b>{name}</b>"
            f"&nbsp;&nbsp;<span style='color:{tones.muted_text};'>\u2066{note}\u2069</span></p>"
            f"<div dir='rtl'>{text_lines_to_html(page['text'])}</div>")
    return "".join(written)


# -- a page's image ----------------------------------------------------------------------------------

def nli_url(fl_id):
    return f"{Config.NLI_IIIF_BASE}/FL{fl_id}/full/2000,/0/default.jpg" if fl_id else ""


def page_image(win, page):
    """``(address, credit)`` of the image Browse shows for *page* alone (``chosen_image``)."""
    return chosen_image(win, page)[:2]


def chosen_image(win, page):
    """``(address, credit, whose)`` of the image Browse shows for *page* alone: the library's own where
    Browse shows that, else NLI's, by the page's own FL number where NLI still lists it. ('', '', None)
    for none. *whose* list it is in ("nli" or a library), for the words' places (desktop/word_places.py):
    None where it is not known to be this page's."""
    meta = win.meta_mgr.nli_cache.get(page["sid"]) or {}
    fl_id, at = page["fl_id"], max(0, int(page["p_num"] or 1) - 1)
    # Of the page's own volume: its place in another's list is another page's image. "listed": the list just asked
    # for (``_fetch_lists``), which is not kept in memory where NLI did not answer and an old copy did.
    listed = win.meta_mgr.nli_images_of(page["sid"], resolve_volume_suffix(page["sid"], page["ie"])) or page.get("listed") or []
    known = next((image for image in listed if fl_id and image.get("fl_id") == fl_id), None)
    if page["image"] and page["image"].get("full_url"):
        from shared.metadata_manager import OXFORD_IMAGE_CREDIT_EN
        return full_image_url(page["image"]["full_url"]), tr(OXFORD_IMAGE_CREDIT_EN), None
    if meta.get("external_provider") == "katz":
        scans = meta.get("images_ext") or []
        shown = next((scan for scan in scans if fl_id and scan.get("fl_id") == fl_id), None)
        shown = shown or (scans[at] if at < len(scans) else None)
        if shown:
            return full_image_url(shown.get("url")), library_credit(meta), "katz"
    elif meta:
        shown, index, folio = win._browse_image_choice(page["sid"], {**meta, "images_nli": listed}, page["shelf"], page["p_num"], page["ie"])
        ext, index = with_oxford_folio(shown, list(shown.get("images_ext") or []), folio, index, side=at % 2)
        nli, provider = shown.get("images_nli") or [], detect_external_provider(shown)
        if default_source(shown, ext, nli, provider) == "ext":
            if index is not None and 0 <= index < len(ext):
                own = not ext[index].get("is_nli_fallback")
                whose = provider if page_index(page["sid"], at + 1, ext, provider) == index else None
                # A later volume's pages are counted from the first volume's images there.
                whose = whose if resolve_volume_suffix(page["sid"], page["ie"]) <= 1 else None
                return (full_image_url(ext[index].get("url")),
                        library_credit(shown) if own else nli_credit(meta), whose)
        elif known is None and at < len(nli):
            known = nli[at]
    in_place = known is not None and at < len(listed) and listed[at] is known
    url = full_image_url(known.get("url")) if known else nli_url(fl_id)
    return url, nli_credit(meta) if url else "", "nli" if in_place else None


def library_credit(meta, provider=""):
    from shared.metadata_manager import own_server_image_credit
    return (own_server_image_credit(meta, provider=provider or detect_external_provider(meta) or "", lang=CURRENT_LANG)
            or credit_line(meta.get("attribution")))


def nli_credit(meta):
    from shared.metadata_manager import nli_image_credit
    return nli_image_credit(meta) or tr("From the collections of the National Library of Israel")


# -- the images' pane ---------------------------------------------------------------------------------

class PageBlock(QWidget):
    """One page: its name and its image's controls, the image, and the credit under it. ``fill``
    fetches the image, ``empty`` lets it go."""

    image_changed = pyqtSignal()

    def __init__(self, page):
        super().__init__()
        self.page = page
        self.viewer = self.loader = self._tools = None
        self.url = self.credit = ""
        column = QVBoxLayout(self)
        column.setContentsMargins(4, 0, 4, 6)
        column.setSpacing(2)
        head = QWidget()
        self._head = QHBoxLayout(head)
        self._head.setContentsMargins(0, 2, 0, 2)
        self._head.setSpacing(2)
        self.name = QLabel(page_name(page))
        font = self.name.font()
        font.setBold(True)
        self.name.setFont(font)
        self._head.addWidget(self.name)
        self._head.addStretch(1)
        column.addWidget(head)
        column.addStretch(1)
        self.said = QuietLabel()
        self.said.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.said.setVisible(False)
        column.addWidget(self.said)

    def fill(self, found):
        """*found*: the page's ``(address, credit)``, asked for now."""
        if self.viewer is not None:
            return
        self.url, self.credit = found()
        self.viewer = viewer = ZoomableScrollArea()
        viewer.image_changed.connect(self.image_changed)
        self.layout().insertWidget(1, viewer, 1000)
        self._tools = image_tools(viewer)
        self._head.addWidget(self._tools)
        self._ask(self.url)

    def _ask(self, url):
        if not url:
            self._none()
            return
        self.viewer.set_status_message(tr("Loading..."))
        self.loader = loader = ImageLoaderThread(url)
        loader.image_loaded.connect(lambda image: self._show(loader, image))
        loader.load_failed.connect(lambda: self._failed(loader))
        loader.start()

    def _show(self, loader, image):
        if loader is self.loader and self.viewer is not None:
            self.viewer.set_image(QPixmap.fromImage(bounded_image(image)))
            self._say(self.credit)

    def _failed(self, loader):
        if loader is not self.loader or self.viewer is None:
            return
        self._let_go()
        stand_in = nli_url(self.page["fl_id"])
        if stand_in and stand_in != self.url:
            self.url, self.credit = stand_in, tr("From the collections of the National Library of Israel")
            self._ask(stand_in)
        else:
            self._none()

    def _none(self):
        self.viewer.set_status_message(tr("No Image"))
        self._say("")

    def _say(self, credit):
        self.said.setText(credit)
        self.said.setToolTip(credit)
        self.said.setVisible(bool(credit))

    def _let_go(self):
        if self.loader is not None:
            _retire_worker(self.loader, "image_loaded", "load_failed")
            self.loader = None

    def empty(self):
        self._let_go()
        for widget in (self.viewer, self._tools):
            if widget is not None and not sip.isdeleted(widget):
                widget.setParent(None)
                widget.deleteLater()
        self.viewer = self._tools = None
        self._say("")
        self.image_changed.emit()


class ImagePane(QScrollArea):
    """The pages' images one under another, each as high as the pane."""

    images_changed = pyqtSignal()       # an image arrived, or was let go

    def __init__(self, pages, found):
        """*found*: ``found(page)``, a page's ``(address, credit)``."""
        super().__init__()
        self.setObjectName("browse-all-pages")
        self.setWidgetResizable(True)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setAccessibleName(tr("All images"))
        self._found = found
        holder = QWidget()
        column = QVBoxLayout(holder)
        column.setContentsMargins(0, 0, 0, 0)
        column.setSpacing(0)
        self.blocks = [PageBlock(page) for page in pages]
        for block in self.blocks:
            block.image_changed.connect(self.images_changed)
            column.addWidget(block)
        self.setWidget(holder)
        self._still = QTimer(self)
        self._still.setSingleShot(True)
        self._still.setInterval(STILL)
        self._still.timeout.connect(self.fetch)
        self.verticalScrollBar().valueChanged.connect(lambda _value: self._still.start())
        self._size_blocks()

    def sizeHint(self):  # noqa: N802 - Qt API
        return QSize(420, 600)

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        return QSize(220, 120)

    def _height(self):
        return max(LEAST_HEIGHT, self.viewport().height())

    def _size_blocks(self):
        for block in self.blocks:
            block.setFixedHeight(self._height())

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        at = self.current()
        super().resizeEvent(event)
        if self.blocks and self.blocks[0].height() != self._height():
            self._size_blocks()
            self.go(at)
        self._still.start()

    def showEvent(self, event):  # noqa: N802 - Qt API
        super().showEvent(event)
        self._still.start()

    def current(self):
        """The index of the page being read."""
        if not self.blocks:
            return 0
        height = self.blocks[0].height()
        return min(len(self.blocks) - 1, int((self.verticalScrollBar().value() + BAND * self.viewport().height()) // height))

    def go(self, index):
        """Page *index* to the top. The blocks are of one height, so its place is known before they are
        laid out; the bar's range is not, and is set first."""
        if not self.blocks:
            return
        height, bar = self.blocks[0].height(), self.verticalScrollBar()
        self.widget().resize(self.viewport().width(), height * len(self.blocks))
        bar.setRange(0, max(0, height * len(self.blocks) - self.viewport().height()))
        bar.setValue(height * index)

    def fetch(self):
        """The images near the page in sight; those far from it let go."""
        if self.isHidden():
            return
        at = self.current()
        for index, block in enumerate(self.blocks):
            if abs(index - at) <= NEAR:
                block.fill(lambda page=block.page: self._found(page))
            elif abs(index - at) > FAR and block.viewer is not None:
                block.empty()

    def refresh(self):
        """The manuscript's image lists have arrived: a page whose image is another one now has it."""
        for block in self.blocks:
            if block.viewer is not None and self._found(block.page)[0] != block.url:
                block.empty()
        self._still.start()

    def shutdown(self):
        self._still.stop()
        for block in self.blocks:
            block.empty()


# -- the view -------------------------------------------------------------------------------------------

class AllPages(QObject):
    """All pages in *win*'s Browse: open or closed (``pane`` is None)."""

    def __init__(self, win):
        super().__init__(win)
        self.win, self.pages, self.pane = win, [], None
        self._headings, self._moving = [], False
        self._lists, self._lister = set(), None         # the volumes whose image lists were asked for here

    def open(self, pages, at=0):
        """The images of *pages* beside their text, which the text pane has already; page *at* on top."""
        self.close()
        win, self.pages = self.win, pages
        self.pane = pane = ImagePane(pages, lambda page: page_image(win, page))
        splitter = win.browse_splitter
        lists, text, image = splitter.sizes()
        room = image or (lists + text + image) * 42 // 100
        win.browse_viewer.setVisible(False)
        splitter.addWidget(pane)
        splitter.setStretchFactor(splitter.indexOf(pane), 1)
        splitter.setSizes([lists, text if image else text - room, 0, room])
        pane.setVisible(win.btn_b_toggle_img.isChecked())
        self._read_headings()
        win.browse_text.verticalScrollBar().valueChanged.connect(self._text_moved)
        pane.verticalScrollBar().valueChanged.connect(self._images_moved)
        edit_mode.choose(win.browse_version_combo)
        win.browse_version_combo.hold(True)
        self._offer_edit()
        word_places_views.show_all_pages(win, self)
        self.go(at)
        QTimer.singleShot(0, lambda: self.pane is pane and self.go(at))     # once the panes are laid out
        self._fetch_lists()

    def _fetch_lists(self):
        """NLI's lists of the volumes on show that are not known yet, one at a time: the record brings the
        list of the one volume Browse was on."""
        manager = self.win.meta_mgr
        for sid, ie in dict.fromkeys((page["sid"], page["ie"]) for page in self.pages if not page["image"]):
            if self._lister is not None or (sid, ie) in self._lists or "marc" not in (manager.nli_cache.get(sid) or {}):
                continue
            suffix = resolve_volume_suffix(sid, ie)
            if len(get_volumes_for_sys_id(sid)) < 2 or manager.nli_images_of(sid, suffix):
                continue
            self._lists.add((sid, ie))
            self._lister = lister = VolumeManifestThread(manager, sid, ie, suffix)
            lister.finished_signal.connect(lambda sid, ie, answer: self._list_came(lister, sid, ie, answer))
            lister.start()

    def _list_came(self, lister, sid, ie, answer):
        if lister is self._lister:
            self._let_lister_go()
            for page in self.pages:
                if (page["sid"], page["ie"]) == (sid, ie):
                    page["listed"] = (answer or {}).get("images_nli")
            self.refresh()

    def _let_lister_go(self):
        if self._lister is not None:
            _retire_worker(self._lister, "finished_signal")
            self._lister = None

    def close(self):
        """Browse's own image back in its place. Nothing when the view is not open."""
        pane, self.pane, self.pages, self._headings = self.pane, None, [], []
        self._lists = set()
        self._let_lister_go()
        if pane is None:
            return
        win = self.win
        win.browse_text.verticalScrollBar().valueChanged.disconnect(self._text_moved)
        sizes = win.browse_splitter.sizes()
        pane.shutdown()
        pane.setParent(None)
        pane.deleteLater()
        win.browse_viewer.setVisible(win.btn_b_toggle_img.isChecked())
        if sizes[3]:
            win.browse_splitter.setSizes([sizes[0], sizes[1], sizes[3]])
        win.browse_version_combo.hold(False)
        self._offer_edit()

    def _offer_edit(self):
        """Edit is one page's: off in this view (``_browse_offer_edit``), and as it was after it."""
        self.win._browse_offer_edit(*getattr(self.win, "_browse_edit_offer", (False, True)))

    def refresh(self):
        """The manuscript's record has arrived, and with it the libraries' lists of its images."""
        if self.pane is not None:
            self.pane.refresh()
            self.pane.images_changed.emit()     # and whose each image is
            self._fetch_lists()

    def show_images(self, shown):
        """The image toggle. Shown again, the images are at the page the text is on."""
        if self.pane is None:
            return False
        self.win.browse_viewer.setVisible(False)
        self.pane.setVisible(shown)
        if shown:
            self._follow(self.pane.go, self.text_page())
        return True

    # the two panes in step

    def _read_headings(self):
        """The text's block each page's heading is in."""
        found, block = {}, self.win.browse_text.document().begin()
        while block.isValid():
            run = block.begin()
            while not run.atEnd():
                for name in run.fragment().charFormat().anchorNames():
                    if name.startswith("page_"):
                        found.setdefault(int(name[5:]), block)
                run += 1
            block = block.next()
        self._headings = [found[index] for index in range(len(self.pages)) if index in found]

    def _tops(self):
        layout = self.win.browse_text.document().documentLayout()
        return [layout.blockBoundingRect(block).top() for block in self._headings]

    def text_page(self):
        """The index of the page being read in the text: the first at its start, the last at its end."""
        bar, tops = self.win.browse_text.verticalScrollBar(), self._tops()
        if not tops or not bar.value():
            return 0
        if bar.value() == bar.maximum():
            return len(tops) - 1
        return max(0, bisect_right(tops, bar.value() + BAND * self.win.browse_text.viewport().height()) - 1)

    def _text_to(self, index):
        tops = self._tops()
        if index < len(tops):
            self.win.browse_text.verticalScrollBar().setValue(int(tops[index]) if index else 0)

    def still(self, move):
        """*move* one pane, the other staying where it is."""
        self._moving = True
        try:
            move()
        finally:
            self._moving = False

    def _follow(self, move, index):
        self.still(lambda: move(index))

    def go(self, index):
        """Page *index* on top in both panes."""
        self._follow(self._text_to, index)
        self._follow(self.pane.go, index)

    def _text_moved(self, _value):
        if self.pane is None or self._moving or self.pane.isHidden():
            return
        index = self.text_page()
        if index != self.pane.current():
            self._follow(self.pane.go, index)

    def _images_moved(self, _value):
        if self.pane is None or self._moving:
            return
        index = self.pane.current()
        if index != self.text_page():
            self._follow(self._text_to, index)


def view(win):
    """*win*'s All pages view, made when first asked for."""
    held = getattr(win, "_browse_all_pages", None)
    if held is None:
        held = win._browse_all_pages = AllPages(win)
    return held


def is_open(win):
    held = getattr(win, "_browse_all_pages", None)
    return held is not None and held.pane is not None


def close(win):
    held = getattr(win, "_browse_all_pages", None)
    if held is not None:
        held.close()


def start_index(win, pages):
    """The index in *pages* of the page Browse is on."""
    volume = getattr(win, "current_browse_volume_ie", None)
    on = [index for index, page in enumerate(pages)
          if page["sid"] == win.current_browse_sid and page["p_num"] == win.current_browse_p]
    return next((index for index in on if volume and pages[index]["ie"] == volume), on[0] if on else 0)
