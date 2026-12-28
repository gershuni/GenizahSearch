# -*- coding: utf-8 -*-
"""Browse by Identification: which manuscripts are selected and in which list, what a tab keeps of it,
"Search in them", and the Excel file (web/pages/catalog_selection.py, catalog_chosen.py,
web/export_service.py::manuscripts_excel)."""
from __future__ import annotations

import io
from types import SimpleNamespace

import openpyxl
import pytest

from shared.best_text import DICTA, V08, TextCredit
from web import export_service
from web.pages import catalog_chosen, catalog_selection
from web.pages.catalog_selection import Action, Chosen, keep, kept_for, narrow_search, panel_html


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.setattr(catalog_selection, 'tr', lambda s: s)
    catalog_selection._kept.clear()
    yield
    catalog_selection._kept.clear()


def _of(*ids, name='Letters', **more):
    chosen = Chosen()
    chosen.add(ids, name, **more)
    return chosen


def test_each_is_selected_once_in_the_list_it_was_first_in():
    chosen = _of('1', '2', '2', name='Domain: Letters', short='Letters')
    chosen.add(['2', '3'], 'Domain: Polemics, Library: CUL', 'Polemics, CUL')
    assert list(chosen) == ['1', '2', '3'] and len(chosen) == 3 and '2' in chosen and '4' not in chosen
    assert {name: list(ids) for name, ids in chosen.lists.items()} == {
        'Domain: Letters': ['1', '2'], 'Domain: Polemics, Library: CUL': ['3']}
    assert chosen.name() == 'Letters + Polemics, CUL'
    chosen.drop(['3', 'not here'])
    assert list(chosen.lists) == ['Domain: Letters'] and chosen.name() == 'Letters'
    chosen.drop_list('Domain: Letters')
    assert not len(chosen) and not chosen.lists and chosen.name() == ''


def test_a_name_of_many_lists_is_cut():
    chosen = Chosen()
    for n in range(5):
        chosen.add([str(n)], f'list {n}')
    assert chosen.name() == 'list 0 + list 1 + list 2 + …'


def test_a_list_is_whole_until_one_of_it_is_unselected():
    chosen = _of('1', '2', '3', whole='?domain=Letters')
    assert chosen.is_whole('?domain=Letters') and not chosen.is_whole('?domain=Bible') and not chosen.is_whole('')
    chosen.drop(['2'])
    assert not chosen.is_whole('?domain=Letters')
    chosen.add(['2'], 'Letters')
    assert chosen.is_whole('?domain=Letters')
    chosen.add(['9'], 'Bible')
    assert chosen.is_whole('?domain=Letters')            # another list's is no matter
    chosen.clear()
    assert not chosen.is_whole('?domain=Letters')


def test_a_tab_keeps_its_own_for_its_own_browser(monkeypatch):
    chosen = _of('1')
    keep('tab', 'me', chosen)
    assert kept_for('tab', 'me') is chosen
    assert kept_for('tab', 'other') is None and kept_for('tab 2', 'me') is None and kept_for(None, 'me') is None
    keep(None, 'me', chosen)
    keep('tab 2', None, chosen)
    assert list(catalog_selection._kept) == ['tab']
    chosen.clear()
    keep('tab', 'me', chosen)
    assert kept_for('tab', 'me') is None


def test_what_is_kept_is_bounded_in_tabs_ids_and_age(monkeypatch):
    monkeypatch.setattr(catalog_selection, 'MAX_KEPT', 2)
    for tab in 'abc':
        keep(tab, 'me', _of('1'))
    assert list(catalog_selection._kept) == ['b', 'c']
    monkeypatch.setattr(catalog_selection, 'MAX_KEPT_IDS', 3)
    keep('d', 'me', _of('1', '2', '3', '4'))             # alone it is kept, whatever its size
    assert list(catalog_selection._kept) == ['d']
    clock = [catalog_selection.time.monotonic() + catalog_selection.KEEP_SECONDS + 1]
    monkeypatch.setattr(catalog_selection.time, 'monotonic', lambda: clock[0])
    keep('e', 'me', _of('1'))
    assert list(catalog_selection._kept) == ['e']


def test_a_search_in_them_takes_only_this_browsers_selection(monkeypatch):
    said = []
    monkeypatch.setattr(catalog_selection, 'ui', SimpleNamespace(notify=lambda text, **_k: said.append(text)))
    monkeypatch.setattr(catalog_selection, 'get_persisted_session_uuid', lambda: 'me')
    mine, theirs = _of('1', '2'), _of('3')
    keep('a', 'me', mine)
    keep('b', 'other', theirs)

    def asked(code):
        state = SimpleNamespace(vs_restrict_sys_ids=None, vs_restrict_label='')
        narrow_search(state, code)
        return state.vs_restrict_sys_ids, state.vs_restrict_label
    assert asked(mine.code) == ({'1', '2'}, 'Searching only in the shelfmarks you selected') and not said
    assert asked(None) == (None, '') and not said
    assert asked(theirs.code) == (None, '') and asked('no such') == (None, '')
    assert said == ['This selection is no longer kept. Select the shelfmarks again.'] * 2


def test_an_action_is_offered_for_as_many_as_it_is_for():
    one = Action('browse', 'Browse', 'Browse', 'menu_book', print, most=1)
    several = Action('desk', 'Desk', 'Desk', 'auto_stories', print, least=2)
    assert [one.fits(n) for n in (0, 1, 2)] == [False, True, False]
    assert [several.fits(n) for n in (0, 1, 2, 900)] == [False, False, True, True]


def test_the_panel_names_each_list_escaped_and_so_many_of_it(monkeypatch):
    monkeypatch.setattr(catalog_selection, 'NAMES_SHOWN', 2)
    chosen = _of('1', '2', '3', name='<b>Letters</b>')
    chosen.add(['4"'], 'Bible')
    drawn = panel_html(chosen, lambda sid: '<i>T-S</i>' if sid == '1' else '', {'1': 'A "letter" <u>', '2': 'Two'})
    assert '&lt;b&gt;Letters&lt;/b&gt;' in drawn and '<b>Letters' not in drawn and '<i>T-S' not in drawn
    assert 'data-value="4&quot;"' in drawn and 'and 1 more' in drawn and 'data-value="3"' not in drawn
    assert drawn.count('<section>') == 2 and drawn.count('data-act="drop-list"') == 2
    # what each is, beside its shelfmark; nothing for one not read yet
    assert '<span dir="auto">A &quot;letter&quot; &lt;u&gt;</span>' in drawn and '<span dir="auto">Two</span>' in drawn
    assert drawn.count('<span dir="auto"></span>') == 1
    assert catalog_selection.names_shown(chosen) == ['1', '2', '4"']


# ── The Excel file ──────────────────────────────────────────────────

@pytest.mark.parametrize('text,expected', [
    ('Genizah - Letters · CUL', 'Genizah - Letters · CUL'),
    ('T-S 8/9: "a" <b>?', 'T-S 8 9 a b'),
    ('Domain: \u2068פולמוס\u2069', 'Domain פולמוס'),
    ('a' * 500, 'a' * 120),
    (' .. ', 'Genizah'), ('', 'Genizah'), (None, 'Genizah')])
def test_a_files_name_is_one_windows_takes(text, expected):
    assert catalog_chosen.file_name(text) == expected


ROW = {'sys_id': '991', 'shelfmark': 'T-S 1', 'library': 'CUL', 'domain': 'Letters', 'identification': '', 'date': '1100',
       'about': '=HYPERLINK("x")', 'text': 'שלום', 'printed': True, 'pgp': False, 'edition': True, 'pages': 2, 'catalog': 3, 'bib': 0}


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_file_has_what_is_known_of_each_and_where_it_was_selected(monkeypatch, lang):
    entries = {'991': [['991', 'T-S 1', 'An author', 'A paper', '', '1990', '7', '']]}
    monkeypatch.setattr('shared.export_dossier.build_bibliography_rows', lambda sid, _meta, _lang: entries.get(sid, []))
    rows = [ROW, {**ROW, 'sys_id': '992', 'shelfmark': 'T-S 2', 'bib': 1, 'library': ''}]

    def sheets(rows, **more):
        made = export_service.manuscripts_excel(rows, lambda s: s, lang=lang, lists=[('Domain: \u2068Letters\u2069', 2)], **more)
        return openpyxl.load_workbook(io.BytesIO(made))
    book = sheets(rows)
    assert len(book.sheetnames) == 2
    head, first, second = book.worksheets[0].iter_rows(values_only=True)
    line = dict(zip(head, first))
    assert line['Shelfmark'] == 'T-S 1' and line['Text'] == 'שלום' and line['Pages'] == 2
    assert (line['Printed'], line['PGP'], line['Scholarly transcription'], line['Bibliography']) == ('Yes', None, 'Yes', None)
    assert line['Link'] == 'https://genizahsearch.com/browse?sys_id=991' and line['System ID'] == '991'
    link = book.worksheets[0].cell(2, head.index('Link') + 1)
    assert link.hyperlink.target == line['Link'] and link.font.underline == 'single'         # it opens
    assert line['Library'] not in (None, 'CUL') and dict(zip(head, second))['Library'] is None
    assert not str(line['Description']).startswith('=')                 # no formula
    assert next(book.worksheets[1].iter_rows(values_only=True))[:3] == ('Selected in', 'Domain: Letters', 2)
    assert bool(book.worksheets[0].sheet_view.rightToLeft) == (lang == 'he')
    entries['992'] = [['992', 'T-S 2', 'Another', 'A book', '', '1931', '', '']]
    book = sheets(rows, bibliography=True)
    assert len(book.sheetnames) == 3
    assert [row[0] for row in book.worksheets[1].iter_rows(values_only=True)][1:] == ['992']   # 991 has none counted
    assert len(sheets([ROW], bibliography=True).sheetnames) == 2


def test_the_file_says_whose_each_text_is_and_credits_those_alone():
    def read(*credits, lang='en'):
        rows = [{**ROW, 'text': 'א' if credit else '', 'credit': credit} for credit in credits]
        words = export_service.MANUSCRIPTS_EXCEL_WORDS
        made = export_service.manuscripts_excel(rows, {word: word for word in words}.get, lang=lang)
        book = openpyxl.load_workbook(io.BytesIO(made))
        head, *lines = book.worksheets[0].iter_rows(values_only=True)
        at = head.index('Source')
        assert head[at - 1] == 'Text'
        return [line[at] for line in lines], [row[0] for row in book.worksheets[-1].iter_rows(values_only=True) if row[0]]

    goitein, automatic = TextCredit('pgp', who='S. D. Goitein'), TextCredit(V08)
    sources, last = read(goitein, automatic, None)
    assert sources == ['PGP edition (S. D. Goitein)', 'Automatic transcription (MiDRASH-v0.8)', None]
    assert 'Credits' in last and any('Princeton Geniza Project (1)' in line for line in last)
    assert any(line.startswith('Citation') for line in last)                        # MiDRASH's
    _sources, last = read(goitein, TextCredit('fgp', who='An editor'))
    assert any('Friedberg Genizah Project (1)' in line for line in last)
    assert not any(line.startswith(('Citation', 'Data Source')) for line in last)   # no text of MiDRASH's
    assert any('Dicta' in line and '2026' in line for line in read(TextCredit(DICTA, added='2026-11'))[1])
    assert 'קרדיט' in read(automatic, lang='he')[1]


def test_the_page_translates_every_word_the_file_asks_for():
    from shared.genizah_translations import TRANSLATIONS
    assert [word for word in export_service.MANUSCRIPTS_EXCEL_WORDS if word not in TRANSLATIONS and word != 'PGP'] == []


def test_an_address_opens_and_other_words_do_not():
    sheet = openpyxl.Workbook().active
    for at, text in enumerate(('https://genizahsearch.com/browse?sys_id=1', 'http://a.b', '', '/browse?sys_id=1', 'none'), 1):
        export_service.link_cell(sheet.cell(at, 1), text)
    assert [bool(sheet.cell(at, 1).hyperlink) for at in range(1, 6)] == [True, True, False, False, False]


def test_the_links_of_the_other_files_open_too(monkeypatch):
    from web import discovery_export_service as findings
    from web.pages import joins_lab
    monkeypatch.setattr(joins_lab, 'is_rtl', lambda: False)
    book = openpyxl.load_workbook(io.BytesIO(joins_lab._candidates_xlsx(['Shelfmark', 'Image'], [['T-S 1', 'https://a.b/1'], ['T-S 2', '']])))
    sheet = book.worksheets[0]
    assert sheet['B2'].hyperlink.target == 'https://a.b/1' and sheet['B3'].hyperlink is None and sheet['A2'].hyperlink is None

    at = [key for key, _ in findings._COLUMNS].index('link') + 1
    monkeypatch.setattr(findings, '_row_values', lambda item, *_a, **_k: {
        **dict.fromkeys((key for key, _ in findings._COLUMNS), ''), 'link': item['link']})
    made = findings.build_findings_workbook(
        {'status': 'ok', 'items': [{'link': 'https://a.b/2'}, {'link': 'https://a.b/3'}]}, page_url='https://a.b/page')
    first, about = openpyxl.load_workbook(io.BytesIO(made)).worksheets
    assert [first.cell(row, at).hyperlink.target for row in (2, 3)] == ['https://a.b/2', 'https://a.b/3']
    assert [cell.hyperlink.target for row in about.iter_rows() for cell in row if cell.hyperlink] == ['https://a.b/page']
