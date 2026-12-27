# -*- coding: utf-8 -*-
"""Print from Browse, as on the website: this page's image and text, its image, its text, or every
page's text. Opens a print preview, whose printers include Windows' "Microsoft Print to PDF".

A sheet begins with what it is -- the library and shelfmark, the page; not the catalogue's title, which
is not the text's -- and how to cite it (``shared/transcription_credits.py``, as Cite does): a printed
page leaves the program, and must still say whose text it is. An image has under it the credit it has
on screen, its library's, and alone it has no other: there is no transcription to cite. The text is
the version on screen; every page's is the automatic transcription, as All pages shows it. A My
Library file has a name and no citation.
"""
from __future__ import annotations

import html

from PyQt6.QtCore import QCoreApplication, QMarginsF, QSize, Qt, QUrl
from PyQt6.QtGui import (
    QAction, QPageLayout, QPageSize, QPaintEngine, QPen, QTextCharFormat, QTextCursor, QTextDocument,
)
from PyQt6.QtWidgets import QMessageBox

from desktop import all_pages, edit_mode
from desktop.widgets import text_lines_to_html
from genizah_core import CURRENT_LANG, tr

IMAGE = "genizah-print-image"
#: Pixels to the inch in a QTextDocument's lengths.
PPI = 96
#: The most of a sheet's height its image takes: beside the text the heading fits over it, alone it
#: has the rest of the page.
IMAGE_SHARE, IMAGE_ALONE_SHARE = 0.68, 0.76
MARGIN_MM = 15


def fill_menu(win, menu):
    """The website's four entries. While all the pages are shown, or a page is edited, one page cannot
    be printed: what is on screen is then not a page's text. The Reading Desk holds several manuscripts,
    and a sheet names one: none is offered there."""
    closed = win.browse_edit_mode or win.browse_reading_desk_active
    single = not win.btn_b_all.isChecked() and not closed
    local = win._is_browsing_local()
    image = single and not local and page_picture(win) is not None
    text = single and bool(win.browse_text.toPlainText().strip())
    opened = bool(getattr(win, "current_browse_sid", None)) or local
    for label, enabled, what in (
            (tr("Print this page image and text"), image and text, lambda: print_page(win)),
            (tr("Print this page image"), image, lambda: print_page(win, text=False)),
            (tr("Print this page text"), text, lambda: print_page(win, image=False)),
            (tr("Print all manuscript pages"), opened and not local and not closed,
             lambda: print_all(win))):
        action = menu.addAction(label)
        action.setEnabled(bool(enabled))
        action.triggered.connect(lambda _checked=False, run=what: run())


def page_picture(win):
    """The image on screen as the reader turned and adjusted it, or None."""
    viewer = win.browse_viewer.scroll_area
    return viewer._get_rotated_pixmap() if viewer._pixmap_item.isVisible() else None


def _heading(win, page=""):
    library, name = win.browse_library_lbl.full_text, win.browse_name_lbl.full_text.strip("\u2066\u2069")
    lines = [f"<p style='font-size:13pt; margin:0;'><b>{html.escape(', '.join(filter(None, (library, name))))}</b></p>"]
    if page:
        lines.append(f"<p style='font-size:10pt; margin:2px 0 0 0;'>{html.escape(page)}</p>")
    return "".join(lines)


def _credit(citation):
    return (f"<p style='font-size:8pt; margin:6px 0 0 0;'>{html.escape(citation)}</p>" if citation else "") + "<hr/>"


def _image_credit(win):
    credit = win.browse_viewer.lbl_attribution.text()
    side = "rtl" if any("\u05d0" <= letter <= "\u05ea" for letter in credit) else "ltr"
    return f"<p dir='{side}' align='center' style='font-size:8pt; margin:2px 0 8px 0;'>{html.escape(credit)}</p>" if credit else ""


def _text(text, rtl=True):
    # An editor's gap, [      ], as wide as on screen: HTML makes a run of spaces one.
    side = "rtl" if rtl else "ltr"
    return f"<div dir='{side}' style='font-size:13pt; white-space:pre-wrap;'>{text_lines_to_html(text)}</div>"


def page_html(win, image=True, text=True):
    """The sheet of the page on screen; where its image goes is ``{image}``."""
    citation = win._browse_page_citation() if text and not win._is_browsing_local() else None
    page = " ".join(filter(None, (win.lbl_browse_folio.text(), win.combo_browse_page.currentText(),
                                  win.lbl_browse_page_count.full_text))) if not win._is_browsing_local() else \
        win.lbl_browse_page_count.full_text
    rtl = win.browse_text.layoutDirection() == Qt.LayoutDirection.RightToLeft
    return (_heading(win, page) + _credit(citation.text if citation else "")
            + ("{image}" + _image_credit(win) if image else "") + (_text(win.browse_text.toPlainText(), rtl) if text else ""))


def all_html(win, pages):
    """Every page's text under its number. The citation is the manuscript's, and the text's credit the
    automatic transcription's, whatever version the page on screen has."""
    from shared.transcription_credits import page_citation
    code = win.meta_mgr.get_library_for_id(win.current_browse_sid)
    citation = page_citation(None, lang=win._citation_lang(), library=win.browse_library_lbl.full_text or code or None,
                             shelfmark=win.browse_name_lbl.full_text.strip("\u2066\u2069") or None,
                             software=win._software_clause())
    body = "".join(f"<p style='font-size:10pt; margin:14px 0 4px 0;'><b>{html.escape(all_pages.page_name(page))}</b></p>"
                   + _text(page["text"]) for page in pages)
    return _heading(win, f"{len(pages)} {tr('pages')}") + _credit(citation.text) + body


def draw(printer, body, picture=None, alone=False):
    """*body* on *printer*'s pages, *picture* as large as the sheet has room for."""
    document = QTextDocument()
    option = document.defaultTextOption()
    option.setTextDirection(Qt.LayoutDirection.RightToLeft if CURRENT_LANG == "he" else Qt.LayoutDirection.LeftToRight)
    document.setDefaultTextOption(option)
    document.setDocumentMargin(0)
    paper = printer.pageRect(printer.Unit.Inch)
    drawn = ""
    if picture is not None:
        room = QSize(int(paper.width() * PPI), int(paper.height() * PPI * (IMAGE_ALONE_SHARE if alone else IMAGE_SHARE)))
        size = picture.size().scaled(room, Qt.AspectRatioMode.KeepAspectRatio)
        document.addResource(QTextDocument.ResourceType.ImageResource.value, QUrl(IMAGE), picture.toImage())
        drawn = f"<p align='center' style='margin:6px 0;'><img src='{IMAGE}' width='{size.width()}' height='{size.height()}'></p>"
    document.documentLayout().setPaintDevice(printer)
    document.setHtml(f"<body style='font-family:\"SBL Hebrew\",\"Times New Roman\";'>{body.replace('{image}', drawn, 1)}</body>")
    document.setPageSize(printer.pageRect(printer.Unit.DevicePixel).size())
    if printer.paintEngine().type() == QPaintEngine.Type.Picture:
        _as_shapes(document)
    document.print(printer)


def _as_shapes(document):
    """For the preview, which records the text and lays it out again as it shows it: left to right,
    so the spaces and points round a Hebrew word changed sides, and in the window's own colour, white
    on the white sheet in the dark theme. Letters with an outline, here an invisible one, are
    recorded as the shapes the printer gets."""
    shapes = QTextCharFormat()
    shapes.setTextOutline(QPen(Qt.GlobalColor.transparent))
    everything = QTextCursor(document)
    everything.select(QTextCursor.SelectionType.Document)
    everything.mergeCharFormat(shapes)


def _preview(win, body, picture=None, alone=False):
    from PyQt6.QtPrintSupport import QPrinter, QPrintPreviewDialog
    printer = QPrinter(QPrinter.PrinterMode.HighResolution)
    if not printer.pageLayout().pageSize().isValid():
        printer.setPageSize(QPageSize(QPageSize.PageSizeId.A4))
    printer.setPageMargins(QMarginsF(MARGIN_MM, MARGIN_MM, MARGIN_MM, MARGIN_MM), QPageLayout.Unit.Millimeter)
    printer.setDocName(win.browse_name_lbl.full_text.strip("\u2066\u2069") or "Genizah")
    dialog = QPrintPreviewDialog(printer, win)
    dialog.setWindowTitle(tr("Print / Save as PDF"))
    if dialog.isRightToLeft():
        _from_the_right(dialog)
    dialog.resize(min(1100, win.width()), min(900, win.height()))
    dialog.paintRequested.connect(lambda target: draw(target, body, picture, alone))
    dialog.exec()
    dialog.deleteLater()        # with its sheets, some MB each


def _from_the_right(dialog):
    """Qt's preview in Hebrew. Its buttons run from the right, so the next page is at the left, but its arrows are drawn as
    in English: the two of each pair change places. Of its Hebrew texts one was left half in English. And Windows lays a
    window's title out from the left, which puts a Latin word at its end before its beginning: marked, it runs whole."""
    buttons = {action.text(): action for action in dialog.findChildren(QAction)}

    def button(text):
        return buttons.get(QCoreApplication.translate("QPrintPreviewDialog", text))
    for pair in (("Next page", "Previous page"), ("First page", "Last page")):
        one, other = map(button, pair)
        if one is not None and other is not None:
            icons = one.icon(), other.icon()
            one.setIcon(icons[1])
            other.setIcon(icons[0])
    facing = button("Show facing pages")
    if facing is not None:
        facing.setText(tr("Show facing pages"))
    dialog.setWindowTitle(f"\u202b{dialog.windowTitle()}\u202c")


def print_page(win, image=True, text=True):
    _preview(win, page_html(win, image, text), page_picture(win) if image else None, alone=not text)


def print_all(win):
    if not edit_mode.leave_browse(win):
        return
    pages = all_pages.view(win).pages or all_pages.gather(win)
    if not pages:
        QMessageBox.warning(win, tr("Error"), tr("Could not load full text."))
        return
    _preview(win, all_html(win, pages))
