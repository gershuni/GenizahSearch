# -*- coding: utf-8 -*-
"""The Lists tab's export: plain text (file, clipboard or e-mail), JSON, Excel and Word.

Moved out of ``genizah_app.py`` (2026-12-05). ``GenizahGUI``'s methods of these names
are these functions (``_export_list_format = list_export.export_list_format``), the
window first.

Every file is written through ``desktop/export_save.py::save_export``, so a file still
open in Excel or Word asks Retry / Save under another name / Cancel instead of failing
silently, and any other error -- building the file or writing it -- is shown in a
message box: the app's ``sys.excepthook`` only logs, so an uncaught error used to leave
the user clicking Export with nothing happening. A list name may hold any character
(``shared/lists_manager.py::create_list`` does not check it): the sheet title and the
default file name are made safe here.
"""
from __future__ import annotations

import json
import logging
import os
import re
import urllib.parse
from datetime import datetime

from PyQt6.QtCore import QUrl
from PyQt6.QtGui import QCursor, QDesktopServices
from PyQt6.QtWidgets import QApplication, QFileDialog, QMenu, QMessageBox

from desktop.export_save import safe_file_stem, save_export, write_text
from desktop.search_results_line import tell
from genizah_core import Config, get_library_display, tr
from shared_export_utils import sanitize_text_for_excel as sanitize_excel

logger = logging.getLogger("genizah." + __name__)

SHEET_TITLE_LIMIT = 31          # Excel's limit
_SHEET_FORBIDDEN = re.compile(r'[\[\]:*?/\\\x00-\x1f]')


def excel_sheet_title(name: str, fallback: str = 'List') -> str:
    """A worksheet title Excel and openpyxl accept: none of ``[ ] : * ? / \\``, not
    starting or ending with an apostrophe, at most 31 characters, never empty and
    never ``History`` (reserved by Excel)."""
    title = _SHEET_FORBIDDEN.sub('_', name or '').strip()
    title = title.strip("'")[:SHEET_TITLE_LIMIT].strip("'").strip()
    if not title.strip('_'):
        title = fallback
    if title.lower() == 'history':
        title = title + '_'
    return title


def _default_path(list_name: str, ext: str) -> str:
    return os.path.join(Config.REPORTS_DIR, f"{safe_file_stem(list_name, 'list')}.{ext}")


def _show_error(w, exc: Exception) -> None:
    logger.exception("List export failed")
    QMessageBox.warning(w, tr("Export Error"),
                        tr("The list could not be exported:\n{detail}").format(detail=exc))


def _save(w, path: str, write) -> None:
    """Write through save_export; a success shows in the status line, a failure in a box."""
    try:
        written = save_export(w, path, write)
    except Exception as e:
        _show_error(w, e)
        return
    if written:
        tell(w, tr("List exported successfully."))


def export_list_format(w, list_id, format_type):
    """Export a specific list in the given format."""
    if not w.lists_mgr:
        return

    lst = w.lists_mgr.data['lists'].get(list_id)
    if not lst:
        return

    list_name = lst.get('name', 'list')
    items = w.lists_mgr.get_items_sorted(list_id, sort_by='shelfmark')

    if not items:
        QMessageBox.information(w, tr("Export List"), tr("List is empty."))
        return

    exporters = {'text': w._export_as_text, 'json': w._export_as_json,
                 'excel': w._export_as_excel, 'word': w._export_as_word}
    if format_type in exporters:
        try:
            exporters[format_type](list_id, list_name, items)
        except Exception as e:     # building the file failed: say so, never nothing
            _show_error(w, e)
        return
    # Show format selection menu
    menu = QMenu(w)
    menu.addAction(tr("Text (plain)")).triggered.connect(lambda: w._export_list_format(list_id, 'text'))
    menu.addAction(tr("JSON")).triggered.connect(lambda: w._export_list_format(list_id, 'json'))
    menu.addSeparator()
    menu.addAction(tr("Excel (.xlsx)")).triggered.connect(lambda: w._export_list_format(list_id, 'excel'))
    menu.addAction(tr("Word (.docx)")).triggered.connect(lambda: w._export_list_format(list_id, 'word'))
    menu.exec(QCursor.pos())


def format_item_text(w, item, include_notes=True):
    """Format a single item for text export."""
    sys_id = item.get('sys_id', 'Unknown')
    shelfmark = item.get('shelfmark', '')
    title = item.get('title', '')
    source = item.get('source', '')
    notes = item.get('notes', '')
    tags = item.get('tags', [])
    img = item.get('img')

    lines = []
    if shelfmark:
        lines.append(shelfmark)
    if img not in (None, ""):
        lines.append(f"  {tr('Image')}: {w._format_image_display(img)}")
    if title:
        lines.append(f"  {title}")
    lines.append(f"  ID: {sys_id}")
    if source:
        lines.append(f"  {tr('Source')}: {source}")
    if tags:
        lines.append(f"  {tr('Tags')}: {', '.join(tags)}")
    if include_notes and notes:
        lines.append(f"  {tr('Notes')}: {notes}")

    return '\n'.join(lines)


def export_as_text(w, list_id, list_name, items):
    """Export list as plain text: to a file, the clipboard or an e-mail."""
    lines = [f"=== {list_name} ===", f"{tr('Total items')}: {len(items)}", ""]

    for i, item in enumerate(items, 1):
        lines.append(f"{i}. {w._format_item_text(item)}")
        lines.append("")

    text = '\n'.join(lines)

    # Ask destination
    menu = QMenu(w)
    menu.addAction(tr("Save to File")).triggered.connect(lambda: w._save_text_to_file(text, list_name))
    menu.addAction(tr("Copy to Clipboard")).triggered.connect(lambda: w._copy_to_clipboard(text))
    menu.addAction(tr("Send by Email")).triggered.connect(lambda: w._send_by_email(text, list_name))
    menu.exec(QCursor.pos())


def export_as_json(w, list_id, list_name, items):
    """Export list as JSON."""
    export_data = {
        'list_name': list_name,
        'exported': datetime.now().isoformat(),
        'items': items
    }
    json_text = json.dumps(export_data, ensure_ascii=False, indent=2)

    path, _ = QFileDialog.getSaveFileName(
        w, tr("Export List"), _default_path(list_name, 'json'),
        tr("JSON Files") + " (*.json)"
    )
    if path:
        _save(w, path, lambda p: write_text(p, json_text))


def _library_name(w, sys_id):
    library_code = w.meta_mgr.get_library_for_id(sys_id) if sys_id else ''
    return get_library_display(library_code, short=False) if library_code else ''


def export_as_excel(w, list_id, list_name, items):
    """Export list as Excel file."""
    try:
        import openpyxl
    except ImportError:
        QMessageBox.warning(w, tr("Export Error"),
                            tr("Excel export requires the 'openpyxl' package. Install it with: pip install openpyxl"))
        return

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = excel_sheet_title(list_name)

    # Headers
    headers = [tr('Shelfmark'), tr('Library'), tr('Image'), tr('Title'), 'ID', tr('Source'), tr('Tags'), tr('Notes')]
    for col, header in enumerate(headers, 1):
        ws.cell(row=1, column=col, value=header)

    # Data - sanitized against formula injection and control characters
    for row, item in enumerate(items, 2):
        sys_id = item.get('sys_id', '')
        ws.cell(row=row, column=1, value=sanitize_excel(item.get('shelfmark', '')))
        ws.cell(row=row, column=2, value=sanitize_excel(_library_name(w, sys_id)))
        ws.cell(row=row, column=3, value=sanitize_excel(w._format_image_display(item.get('img'))))
        ws.cell(row=row, column=4, value=sanitize_excel(item.get('title', '')))
        ws.cell(row=row, column=5, value=sanitize_excel(sys_id))
        ws.cell(row=row, column=6, value=sanitize_excel(item.get('source', '')))
        ws.cell(row=row, column=7, value=sanitize_excel(', '.join(item.get('tags', []))))
        ws.cell(row=row, column=8, value=sanitize_excel(item.get('notes', '')))

    path, _ = QFileDialog.getSaveFileName(
        w, tr("Export List"), _default_path(list_name, 'xlsx'),
        tr("Excel Files") + " (*.xlsx)"
    )
    if path:
        _save(w, path, lambda p: wb.save(p))


def export_as_word(w, list_id, list_name, items):
    """Export list as Word document."""
    try:
        from docx import Document
    except ImportError:
        QMessageBox.warning(w, tr("Export Error"),
                            tr("Word export requires the 'python-docx' package. Install it with: pip install python-docx"))
        return

    doc = Document()
    doc.add_heading(list_name, 0)
    doc.add_paragraph(f"{tr('Total items')}: {len(items)}")

    for i, item in enumerate(items, 1):
        shelfmark = item.get('shelfmark', 'Unknown')
        title = item.get('title', '')
        sys_id = item.get('sys_id', '')
        img = item.get('img')
        source = item.get('source', '')
        tags = item.get('tags', [])
        notes = item.get('notes', '')
        library_name = _library_name(w, sys_id)

        doc.add_heading(f"{i}. {shelfmark}", level=2)
        if library_name:
            doc.add_paragraph(f"{tr('Library')}: {library_name}")
        if img not in (None, ""):
            doc.add_paragraph(f"{tr('Image')}: {w._format_image_display(img)}")
        if title:
            doc.add_paragraph(title)
        doc.add_paragraph(f"ID: {sys_id}")
        if source:
            doc.add_paragraph(f"{tr('Source')}: {source}")
        if tags:
            doc.add_paragraph(f"{tr('Tags')}: {', '.join(tags)}")
        if notes:
            doc.add_paragraph(f"{tr('Notes')}: {notes}")

    path, _ = QFileDialog.getSaveFileName(
        w, tr("Export List"), _default_path(list_name, 'docx'),
        tr("Word Files") + " (*.docx)"
    )
    if path:
        _save(w, path, lambda p: doc.save(p))


def save_text_to_file(w, text, list_name):
    """Save the text export to a file."""
    path, _ = QFileDialog.getSaveFileName(
        w, tr("Export List"), _default_path(list_name, 'txt'),
        tr("Text Files") + " (*.txt)"
    )
    if path:
        _save(w, path, lambda p: write_text(p, text))


def copy_to_clipboard(w, text):
    """Copy text to clipboard."""
    QApplication.clipboard().setText(text)
    tell(w, tr("Copied to clipboard."))


def send_by_email(w, text, subject):
    """Copy the text to the clipboard and open an empty e-mail draft: a mailto body
    fails with Hebrew or long text."""
    QApplication.clipboard().setText(text)
    QMessageBox.information(
        w,
        tr("Email"),
        tr("The items have been copied to your clipboard.\n\n"
           "Your email client will now open.\n"
           "Please paste (Ctrl+V) the text into the message body.")
    )
    subject_encoded = urllib.parse.quote(f"GenizahSearch - {subject}")
    QDesktopServices.openUrl(QUrl(f"mailto:?subject={subject_encoded}"))
