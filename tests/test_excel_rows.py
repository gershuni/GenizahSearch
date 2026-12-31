"""A text longer than one Excel cell holds is written over several rows, whole and as text."""

import io

import openpyxl

from shared.export_utils import append_excel_text


def _saved(*rows):
    wb = openpyxl.Workbook()
    for label, text in rows:
        append_excel_text(wb.active, label, text)
    out = io.BytesIO()
    wb.save(out)
    return openpyxl.load_workbook(io.BytesIO(out.getvalue())).active


def test_a_long_text_reaches_the_file_whole():
    text = ''.join(chr(0x05D0 + i % 22) for i in range(100_000))
    ws = _saved(('Version 1', text), ('Mode', 'Exact'))
    assert ''.join(c.value for c in ws['B'][:-1]) == text
    assert [c.value or '' for c in ws['A']] == ['Version 1', '', '', '', 'Mode']


def test_no_part_of_a_text_becomes_a_formula():
    ws = _saved(('Text', chr(0x05D0) * 32_000 + '=1+1'), ('Text', '=2'))
    assert [c.data_type for c in ws['B']] == ['s', 's', 's']
    assert [c.value for c in ws['B']][1:] == ['=1+1', '=2']


def test_an_empty_text_keeps_its_label():
    assert [c.value for c in _saved(('Mode', ''), ('More', None))['A']] == ['Mode', 'More']
