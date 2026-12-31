# -*- coding: utf-8 -*-
"""What Browse's Info pane says of a manuscript (web/components/info_pane.py), and what it is read from."""
import io
import re
from html import escape as html_escape

import pytest
from docx import Document

from shared.fragment_details import ktiv_url
from shared.manuscript_info import CONTENTS, Field, Info, Measured, Record, Source, Text
from web.components.info_pane import Pane, switch_html
from web.info_docx import info_docx
from web.pages import browse_info
from web.translations import using_language

NASTY = '<img src=x onerror="alert(1)">'


def _info(**more):
    line = Text('A letter ' + NASTY, stored='\u05de\u05db\u05ea\u05d1')
    return Info('990000000000000001', facts=[Field('Material', (Text('Paper ' + NASTY),))],
                sources=[Source('goitein', 'Catalogue ' + NASTY, [Record(line, [Field('Notes', (Text('a note'),))])])], **more)


def test_nothing_read_from_a_catalogue_becomes_markup():
    with using_language('en'):
        html = Pane(_info(), page=(1, 2)).html([('System ID', NASTY), ('FL ID', '')])
    assert '<img' not in html and html.count('&lt;img') >= 4
    assert 'FL ID' not in html                     # nothing to say: no row


def test_a_link_leads_only_where_the_site_makes_it():
    info = Info('990000000000000001', facts=[Field('Material', (Text('x', href='javascript:alert(1)'),))])
    with using_language('en'):
        assert 'javascript:' not in Pane(info).html()


def test_a_translated_text_keeps_the_original_and_the_reader_chooses_which_is_first():
    with using_language('he'):
        written, translated = Pane(_info()), Pane(_info(), translate=True)
        first, second = written.html(), translated.html()
    assert re.search('data-way="translated" hidden', first) and not re.search('data-way="written" hidden', first)
    assert re.search('data-way="written" hidden', second) and not re.search('data-way="translated" hidden', second)
    assert written.translations[0] == ('A letter ' + NASTY, '\u05de\u05db\u05ea\u05d1')     # what the flag reports


def test_the_switch_names_the_three_panes_in_order():
    with using_language('en'):
        assert re.findall('data-pane="([a-z]+)"', switch_html()) == ['image', 'info', 'text']


def test_princetons_languages_original_date_and_reason_are_kept():
    info = Info('1', sources=[Source('princeton', 'PGP', [Record(None, [Field('Date', (Text('1056-11-06'),))])])])
    browse_info._princeton_more(info, {'languages_primary': 'Judaeo-Arabic', 'languages_secondary': 'Hebrew',
                                       'doc_date_original': '25 Kislev', 'inferred_date_rationale': 'by the hand'})
    said = {field.label: [text.text for text in field.texts] for field in info.sources[0].records[0].fields}
    assert said == {'Date': ['1056-11-06', '(25 Kislev)'], 'Language': ['Judaeo-Arabic', 'Hebrew'], 'Notes': ['by the hand']}


def test_the_measurements_have_the_letters_height_and_the_density_here_and_for_every_image():
    sides = [Measured('7', '1r', width=17.7, height=19.2, letters=3.4, density=36.8), Measured('8', '1v', width=17.7, height=19.2)]
    with using_language('en'):
        pane = Pane(_info(measured=sides))
        assert '<td>3.4</td><td>36.8</td>' in pane.measurements() and '<td></td><td></td></tr>' in pane.measurements()
        pane.photos = sides[:1]
        here = pane.measurements().split('gi-images')[0]
    assert all(one in here for one in ('Letter height', '3.4 mm', 'Text Density', '36.8 per 10cm'))


def _codex(count, linked=True):
    works = tuple(Text(f'Work {n} {NASTY}' if n == 1 else f'Work {n}', note=f'pp. {n}-{n + 1}',
                       href=f'ktiv:99000063934020517{n % 10}' if linked else '') for n in range(1, count + 1))
    return Info('990000639330205171', contents=works,
                sources=[Source('ktiv', 'Ktiv', [Record(None, [Field(CONTENTS, works, '\n')])])])


@pytest.mark.parametrize('lang, head', [('en', 'Table of contents'), ('he', '\u05ea\u05d5\u05db\u05df \u05d4\u05e2\u05e0\u05d9\u05d9\u05e0\u05d9\u05dd')])
def test_the_works_of_a_codex_are_listed_each_with_its_own_page_in_ktiv(lang, head):
    with using_language(lang):
        html, plain = Pane(_codex(6)).html(), Pane(_codex(6, linked=False)).html()
    assert head in html and '<img' not in html and 'pp. 2-3' in html
    for n in range(1, 7):
        assert html.count(f'href="{html_escape(ktiv_url(f"99000063934020517{n}"))}"') == 2, n    # in brief, and in the record
    assert 'gi-works' not in html and 'gi-works' not in plain
    assert 'PNX_MANUSCRIPTS' not in plain.replace(html_escape(ktiv_url('990000639330205171')), '') and 'Work 6' in plain


def _full(number, **more):
    return Record(Text('Its own name', href=f'ktiv:{number}'),
                  [Field('Date', (Text('12th c. ' + NASTY),)), Field('Links', (Text('Its text', href='web:https://example.org/a?b=1&c=2', **more),))], number)


def test_a_work_opens_what_ktiv_says_of_it_and_a_line_without_a_record_has_nothing_to_open():
    info = _codex(3)
    number = info.contents[1].href.removeprefix('ktiv:')
    info.works = {number: _full(number)}
    with using_language('en'):
        html = Pane(info).brief()
    [opened] = re.findall('(?s)<details class="gi-work".*?</details>', html)
    summary, inside = opened.split('</summary>')
    assert f'data-key="ktiv:{number}"' in summary and 'Work 2' in summary and summary.count('<a ') == 1
    assert html_escape(ktiv_url(number)) in summary and 'Its own name' in inside and '12th c. &lt;img' in inside and '<img' not in html
    assert 'href="https://example.org/a?b=1&amp;c=2" target="_blank" rel="noopener"' in inside


def test_a_link_of_a_work_that_is_not_of_the_web_is_words_only():
    with using_language('en'):
        assert Pane(_info()).text(Text('x', href='web:javascript:alert(1)')) == Pane(_info()).text(Text('x'))


def test_a_hebrew_name_and_its_leaves_are_read_as_one_in_an_english_pane():
    work = Text('\u05de\u05d3\u05e8\u05e9', note='\u05d3\u05e3 1', href='ktiv:990000639340205171')
    with using_language('en'):
        shown, plain = Pane(_info()).text(work), Pane(_info()).text(Text('4', note='by the catalogues'))
    assert shown.startswith('<bdi dir="rtl"><a ') and shown.endswith('1</span></bdi>') and 'dir="rtl"' not in plain


def test_a_long_table_shows_its_first_ten_and_the_way_to_the_rest():
    with using_language('en'):
        html = Pane(_codex(36)).html()
    assert html.count('gi-rest') == 26 and 'data-key="contents"' in html and 'Show more' in html


def test_the_word_file_has_a_line_for_each_work():
    with using_language('en'):
        made = Document(io.BytesIO(info_docx(Pane(_codex(3)), heading='x', title='', foot=[], address='https://genizahsearch.com/')))
    said = '\n'.join(one.text for one in made.paragraphs)
    assert f'Table of contents: \nWork 1 {NASTY} (pp. 1-2)\nWork 2 (pp. 2-3)\nWork 3 (pp. 3-4)' in said


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_word_file_holds_what_info_says_and_not_the_pages_text(lang):
    info = _info(measured=[Measured('7', '1r', width=17.7, height=19.2, lines=12, letters=3.4, density=36.8)])
    with using_language(lang):
        made = Document(io.BytesIO(info_docx(Pane(info), heading='Cambridge, T-S 8J20.2', title='Letters',
                                             foot=[('System ID', '99'), ('FL ID', '')], address='https://genizahsearch.com/browse?x=1')))
    said = '\n'.join(one.text for one in made.paragraphs)
    for words in ('Cambridge, T-S 8J20.2', 'Letters', 'Paper ' + NASTY, 'Catalogue ' + NASTY, 'A letter ' + NASTY, 'a note',
                  'System ID: 99', 'https://genizahsearch.com/browse?x=1'):
        assert words in said, words
    assert 'FL ID' not in said
    assert [cell.text for cell in made.tables[0].rows[1].cells] == ['1r', '17.7 \u00d7 19.2', '', '12', '', '3.4', '36.8']
