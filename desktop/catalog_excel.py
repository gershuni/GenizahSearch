# -*- coding: utf-8 -*-
"""Browse by Identification: the Excel file of the manuscripts ticked.

A line a manuscript, with what is known of it, the beginning of its text, whose text that is
(``shared/best_text.py``), the list it was ticked in, and a link to it on the website; the lists and the
credits are on a sheet of their own. ``ExcelFile``
reads the manuscripts and builds it off the UI thread, and says how far it is: a whole domain takes a
minute, and can be stopped. ``suggested_name`` is the name it is saved under unless the user gives another.
"""
from __future__ import annotations

import io

from PyQt6.QtCore import QObject, QThread, pyqtSignal
from PyQt6.QtWidgets import QMessageBox

from desktop.catalog_list import _FSI, _PDI, describe, reader
from desktop.widgets import shelfmark_tree_picker as shelf
from genizah_core import tr

#: The columns: the key of a row, its header, its width, and whether it reads from the left ('ltr'),
#: from the right ('rtl') or as the window does ('').
COLUMNS = (("shelfmark", "Shelfmark", 24, "ltr"), ("library", "Library", 34, ""), ("domain", "Domain", 36, ""),
           ("identification", "Identification", 40, ""), ("date", "Date", 14, "ltr"), ("about", "Description", 70, ""),
           ("text", "Text", 80, "rtl"), ("source", "Source", 44, ""), ("pages", "Pages", 8, "ltr"), ("printed", "Printed", 9, ""), ("pgp", "PGP", 7, ""),
           ("edition", "Scholarly transcription", 14, ""), ("catalog", "Catalog Records", 12, "ltr"),
           ("bib", "Bibliography", 12, "ltr"), ("of", "Selected in", 40, ""), ("link", "Link", 50, "ltr"),
           ("sys_id", "System ID", 22, "ltr"))
#: How much of each text it has, in letters.
TEXT_CHARS = 1_000
#: How many manuscripts are read, or written, between two reports of how far it is.
STEP = 200
#: The share of the work that is the reading, in percent; the rest is the writing.
READING = 50
#: How many lists the file's name says.
NAMED_LISTS = 3


class _Stopped(Exception):
    """The user, or the program's end, stopped it."""


def of_text(of: tuple) -> str:
    """What a list is of, whole; the marks that keep its words apart on the screen are left out."""
    return (of[0] or tr("Browse by Identification")).replace(_FSI, "").replace(_PDI, "")


def suggested_name(chosen) -> str:
    """What the lists were of and how many are ticked: "Polemics RNL 12 shelfmarks"; one alone: its
    shelfmark."""
    if len(chosen) == 1:
        return next(iter(chosen.rows.values()))["shelfmark"]
    here = tr("Browse by Identification")
    names = list(dict.fromkeys(here if of[1] in ("", tr("All the shelfmarks")) else of[1] for of in chosen.lists()))
    if len(names) > NAMED_LISTS:
        names = [here]
    return " ".join([*names, tr("{} shelfmarks").format(len(chosen))])


class ExcelFile(QObject):
    """See the module docstring. ``at``: how far it is, in percent; None while none is built."""

    moved = pyqtSignal()
    _went = pyqtSignal(int)                        # from the thread that builds it

    def __init__(self, listed):
        super().__init__(listed)
        self._listed, self.at, self._stop, self._path = listed, None, False, None
        self._loads = shelf._Loads(self._built, self)
        self._went.connect(self._say)

    def _say(self, at) -> None:
        if self.at is not None:                    # a report that comes after the end
            self.at = at
            self.moved.emit()

    def stop(self) -> None:
        self._stop = True

    def save(self, path: str, chosen) -> None:
        """Build the file of the manuscripts *chosen* (``catalog_list.Chosen``) and write it to *path*."""
        listed, yes = self._listed, tr("Yes")
        rows = [{**row, "of": of_text(chosen.of[sid])} for sid, row in chosen.rows.items()]
        lang, read, headers = listed.lang, reader(listed.main, listed.lang, TEXT_CHARS), [tr(name) for _key, name, _width, _reads in COLUMNS]
        title = tr("Shelfmarks")
        about = [f"{tr('Selected in')}: {of_text(of)} ({len(ticked):,})" for of, ticked in chosen.lists().items()]

        def went(share: float) -> None:
            if self._stop or QThread.currentThread().isInterruptionRequested():
                raise _Stopped
            self._went.emit(round(share))

        def build():
            try:
                for i in range(0, len(rows), STEP):
                    went(READING * i / len(rows))
                    some = rows[i:i + STEP]
                    describe(some, read([row["sys_id"] for row in some]), lang)
                return workbook(rows, headers, title, lang, about, yes, lambda share: went(READING + share * (100 - READING)))
            except _Stopped:
                return None
        self._path, self._stop, self.at = path, False, 0
        self.moved.emit()
        self._loads.request(0, build)

    def _built(self, _gen: int, content) -> None:
        from desktop.export_save import save_export, write_bytes
        self.at = None
        self.moved.emit()
        if content is None or self._stop:          # stopped, it may be while the last of it was made
            return
        main, path = self._listed.main, self._path
        try:
            if isinstance(content, Exception):
                raise content
            path = save_export(main, path, lambda p: write_bytes(p, content))
        except Exception as exc:  # noqa: BLE001 -- said, whatever it was
            QMessageBox.critical(main, tr("Error"), f"{tr('Excel')}:\n{exc}")
            return
        if path:
            main._save_last_folder(path)
            main._show_export_saved_dialog(path)


def workbook(rows: list, headers: list, title: str, lang: str, about: list, yes: str, went=lambda _share: None) -> bytes:
    """The manuscripts, a line each, and on another sheet *about*, what they are, with the credits. *yes*:
    the word where a manuscript is printed, in PGP or transcribed. *went* is told the share that is written.

    A line is written once and let go (openpyxl's write-only book): finding a line again in the other kind
    goes over every cell, so thousands of lines took minutes."""
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Alignment, Font
    from openpyxl.utils import get_column_letter
    from shared.browse_map_utils import get_library_display
    from shared.best_text import credit_lines
    from shared.export_dossier import LINK_LOOK, sheet_titles
    from shared.export_utils import DESKTOP_APP_NAME, sanitize_text_for_excel
    book, he = Workbook(write_only=True), lang == "he"
    sheet, credits = book.create_sheet(title), book.create_sheet(sheet_titles(lang)["credits_info"])
    for i, (_key, _name, width, _reads) in enumerate(COLUMNS, 1):
        sheet.column_dimensions[get_column_letter(i)].width = width
    credits.column_dimensions["A"].width = 120
    sheet.freeze_panes = "A2"
    for one in (sheet, credits):
        one.sheet_view.rightToLeft = he

    def cell(value, like):
        made = WriteOnlyCell(sheet, value)
        made._style = like._style                  # one look for a column: set anew on each cell it took most of the time
        return made
    head = WriteOnlyCell(sheet)
    head.font = Font(bold=True)
    sheet.append([cell(name, head) for name in headers])
    looks, link = [WriteOnlyCell(sheet) for _column in COLUMNS], [key for key, *_rest in COLUMNS].index("link")
    for look, (*_rest, reads) in zip(looks, COLUMNS):
        right = he if not reads else reads == "rtl"
        look.alignment = Alignment(horizontal="right" if right else "left", vertical="top", wrap_text=True,
                                   readingOrder=2 if right else 1)
    looks[link].font = Font(**LINK_LOOK)
    for n, row in enumerate(rows):
        if n % STEP == 0:
            went(0.9 * n / len(rows))              # the last part is the file itself
        said = {**row, "link": f"https://genizahsearch.com/browse?sys_id={row['sys_id']}",
                "source": row["credit"].in_words(tr) if row["credit"] else "",
                "library": get_library_display(row["library"], short=False, lang=lang) if row["library"] else ""}
        values = [(yes if value else "") if isinstance(value, bool) else (value or None) if isinstance(value, int)
                  else sanitize_text_for_excel(value) for value in (said[key] for key, *_rest in COLUMNS)]
        cells = [cell(value, look) for value, look in zip(values, looks)]
        cells[link].hyperlink = values[link]
        cells[link].hyperlink.ref = f"{get_column_letter(link + 1)}{n + 2}"      # a cell not in its line yet has no place
        sheet.append(cells)
    for text in [*about, "", *credit_lines((row["credit"] for row in rows), lang, tr, DESKTOP_APP_NAME)]:
        credits.append([sanitize_text_for_excel(text)])
    went(0.9)
    out = io.BytesIO()
    book.save(out)
    return out.getvalue()
