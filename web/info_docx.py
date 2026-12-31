# -*- coding: utf-8 -*-
"""What Browse's Info says of a manuscript, as a Word document: every record, publication and measurement, not
only what is open in the pane (web/components/info_pane.py, whose words and names it has)."""
from __future__ import annotations

from typing import Iterable

from docx import Document

from shared.docx_export import _add_link, set_document_rtl
from shared.manuscript_bibliography import DISCUSSION, INDEX, KINDS, MENTIONED, TEXT, citation
from shared.manuscript_info import CONTENTS
from web.components.info_pane import Pane, is_hebrew
from web.export_service import save_document_to_bytes, set_run_rtl_font
from web.translations import tr


def _size(width: float, height: float) -> str:
    return f'{width:.1f} \u00d7 {height:.1f}' if width and height else ''


def info_docx(pane: Pane, *, heading: str, title: str, foot: Iterable[tuple] = (), address: str = '') -> bytes:
    """*heading*: the library and the shelfmark; *foot*: (label, value), the system's numbers; *address*: the page's."""
    info, doc, tables = pane.info, Document(), []

    def write(paragraph, text: str, bold: bool = False):
        run = paragraph.add_run(text)
        run.bold = bold
        if is_hebrew(text):
            set_run_rtl_font(run)
        return paragraph

    def head(text: str, level: int) -> None:
        write(doc.add_heading(level=level), text, True)

    def pairs(rows: Iterable[tuple]) -> None:
        for label, value in rows:
            if value:
                write(write(doc.add_paragraph(), f'{label}: ', True), str(value))

    def said(field) -> str:
        texts = field.between.join(pane._plain(one) + (f' ({tr(one.note)})' if one.note else '') for one in field.texts)
        return f'\n{texts}' if field.label == CONTENTS else texts         # each work on a line of its own, the first too

    head(heading, 1)
    if title and all(one.text != title for fact in info.facts for one in fact.texts):
        write(doc.add_paragraph(), title)
    pairs((tr(one.label), said(one)) for one in info.facts)
    if info.empty():
        write(doc.add_paragraph(), tr('Nothing is recorded here.'))

    if info.sources:
        head(tr('Catalogues'), 2)
        for source in info.sources:
            head(tr(source.name), 3)
            for record in source.records:
                if record.line:
                    write(doc.add_paragraph(), pane._plain(record.line))
                pairs((tr(one.label), said(one)) for one in record.fields)
            if source.href.startswith(('https://', 'http://')):
                _add_link(doc.add_paragraph(), source.href)

    if info.publications:
        head(tr('Bibliography'), 2)
        names = {TEXT: tr('With a transcription'), DISCUSSION: tr('Discussion'), INDEX: tr('Index'), MENTIONED: tr('Mentioned')}
        for kind in KINDS:
            found = [one for one in info.publications if one.kind == kind]
            if found:
                head(f'{names[kind]} ({len(found)})', 3)
            for one in found:
                write(doc.add_paragraph(), citation(one, pane.hebrew, tr('p.')))

    if info.measured or info.sizes:
        head(tr('Measurements'), 2)
    if info.measured:
        table = doc.add_table(rows=1, cols=7)
        table.style = 'Table Grid'
        tables.append(table)
        rows = [[tr(name) for name in ('Image', 'Page Size', 'Written Area', 'Lines', 'Line spacing',
                                  'Letter height', 'Text Density')]]
        rows += [[pane._photo(one), _size(one.width, one.height), _size(one.written_width, one.written_height),
                  str(one.lines or ''), *(f'{number:.1f}' if number else '' for number in (one.spacing, one.letters, one.density))] for one in info.measured]
        for at, row in enumerate(rows):
            cells = table.rows[0].cells if at == 0 else table.add_row().cells
            for cell, text in zip(cells, row):
                write(cell.paragraphs[0], text, at == 0)
        write(doc.add_paragraph(), tr('Sizes in cm, width by height; line spacing and letter height in mm; text density per 10 cm.'))
    for width, height, inner_width, inner_height in info.sizes:
        pairs(((f'{tr("Page Size")} ({tr("by the catalogue")})', _size(width, height)),
               (f'{tr("Written Area")} ({tr("by the catalogue")})', _size(inner_width, inner_height))))

    doc.add_paragraph()
    pairs(foot)
    if address:
        _add_link(doc.add_paragraph(), address)
    if pane.hebrew:
        set_document_rtl(doc, tables)
    return save_document_to_bytes(doc)
