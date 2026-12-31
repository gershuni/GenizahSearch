# -*- coding: utf-8 -*-
"""web/browse_head.py: what a /browse address may put in the page's head.

The page-level check, over the served HTML, is
tests/render_smoke/test_browse_head_escaping.py.
"""
from __future__ import annotations

import html
import json
import re
from urllib.parse import parse_qs, urlsplit

import pytest

from web.browse_head import (
    RECORD_PATH,
    alternate_link,
    breadcrumb_data,
    json_ld_script,
    manuscript_data,
    noscript_block,
    plain_page_path,
    record_may_exist,
    record_path,
    row_record,
    head_shelfmark,
    tag_sys_id,
)

SID = '990053927650205171'
OPEN, CLOSE = '<script type="application/ld+json">\n', '\n</script>'

HOSTILE = [
    '</script><script>alert(1)</script>',
    '<!-- <script>',
    'a & b < c > d',
    'quote " backslash ' + chr(92) + ' newline \n tab \t',
    'L-G Bib.VI.26',
    'כתב יד "מקרא" <תפילה>',
    'line' + chr(0x2028) + 'separator',
]


def _body(block: str) -> str:
    assert block.startswith(OPEN) and block.endswith(CLOSE), block
    return block[len(OPEN):-len(CLOSE)]


@pytest.mark.parametrize('value', [SID, '99' + '1' * 8, '990000000001000000'])
def test_a_whole_corpus_system_number_is_accepted(value):
    assert tag_sys_id(value) == value


@pytest.mark.parametrize('value', [
    None, '', 0, 990053927650205171,
    '97' + '1' * 16,                      # "My Library": never on the website
    '99', '9912345',                      # too short
    ' ' + SID, SID + ' ', SID + '\n',     # the whole value, nothing around it
    SID + '"><i id=x>', SID + '</script>', 'x' + SID, SID + 'a',
    '99"><i id=x>', '99</script><i id=x>',
    'L-G Bib.VI.26',
])
def test_anything_else_is_refused(value):
    assert tag_sys_id(value) is None


@pytest.mark.parametrize('value', HOSTILE)
def test_no_value_can_close_or_leave_a_json_ld_block(value):
    data = {'name': value, 'nested': {'list': [value, value]}}
    body = _body(json_ld_script(data))
    assert not set(body) & set('<>&'), body
    assert json.loads(body) == data


def test_the_angle_bracket_becomes_its_json_escape():
    # The escape is built from the character code: typed out, it can be decoded on its
    # way into a file, which is how the page's earlier guard came to replace '<' with '<'.
    escape = chr(92) + 'u003c'
    assert len(escape) == 6
    assert escape in _body(json_ld_script({'name': '<'}))


def test_the_breadcrumb_names_the_manuscript_and_its_address():
    data = breadcrumb_data('L-G Bib.VI.26', SID, 'https://example.org')
    last = data['itemListElement'][-1]
    assert data['@type'] == 'BreadcrumbList'
    assert [item['position'] for item in data['itemListElement']] == [1, 2, 3]
    assert last['name'] == 'L-G Bib.VI.26'
    assert last['item'] == f'https://example.org/browse?sys_id={SID}'


def test_the_manuscript_names_its_library_only_when_it_is_known():
    known = manuscript_data('L-G Bib.VI.26', SID, 'https://example.org', 'Cambridge University Library')
    unknown = manuscript_data('L-G Bib.VI.26', SID, 'https://example.org')
    assert known['@type'] == 'Manuscript' and known['identifier'] == SID
    assert known['url'] == f'https://example.org/browse?sys_id={SID}'
    assert known['holdingArchive'] == {'@type': 'ArchiveOrganization', 'name': 'Cambridge University Library'}
    assert 'holdingArchive' not in unknown


# ---------------------------------------------------------------- the plain page (AI traffic PR 3a, second part)

SITE = 'https://example.org'
PROBE = '<i id=probe>'
ROW = {'shelfmark': 'L-G Bib.VI.26', 'title': 'Bible: Psalms 44', 'library_code': 'CUL',
       'oxford_part_id': '', 'call_numbers_raw': ['L-G Bib.VI.26', 'Ms. Bib. VI 26', 'L-G Bib. VI 26']}


def test_the_paths_are_the_record_pages_own():
    from web import record_page
    assert RECORD_PATH == record_page.RECORD_PATH
    assert record_path(SID) == record_page._record_href(SID) == f'/manuscript/{SID}'


@pytest.mark.parametrize('sys_id,shelfmark', [(SID, None), (SID, ''), (SID, 'L-G Bib.VI.26'),
                                              (SID, 'X</script>' + PROBE)])
def test_a_system_number_has_its_record(sys_id, shelfmark):
    assert plain_page_path(sys_id, shelfmark) == f'/manuscript/{SID}'


@pytest.mark.parametrize('shelfmark', ['L-G Bib.VI.26', '  T-S 12.123 ', 'X</script>' + PROBE + '"',
                                       '"><i id=probe>', "a'b&c=d?e#f/g+h%20", 'כתב יד 7'])
def test_a_shelfmark_alone_is_looked_up_by_the_record_page_not_here(shelfmark):
    for sys_id in (None, '', '99"><i id=probe>'):   # none, or one that is not a system number
        path = plain_page_path(sys_id, shelfmark)
        parts = urlsplit(path)
        assert parts.path == RECORD_PATH
        assert parse_qs(parts.query) == {'shelfmark': [shelfmark.strip()]}
        assert not set(path) & set('<>"\' &#+'), path


def test_a_shelfmark_that_is_a_system_number_has_its_record():
    # /browse opens such a shelfmark as the system number it is (browse_page_route)
    assert plain_page_path(None, ' ' + SID + ' ') == f'/manuscript/{SID}'


@pytest.mark.parametrize('sys_id,shelfmark', [(None, None), ('', ''), (None, '   '), ('99"><i id=probe>', None),
                                              ('L-G Bib.VI.26', None), (None, 7)])
def test_no_manuscript_named_no_plain_page(sys_id, shelfmark):
    assert plain_page_path(sys_id, shelfmark) is None


@pytest.mark.parametrize('row, address, named', [
    ({'shelfmark': 'T-S 1.1'}, 'Ms. T-S 1.1', 'Ms. T-S 1.1'),           # as the address writes it
    ({'shelfmark': 'T-S 1.1'}, None, 'T-S 1.1'),
    ({'shelfmark': 'T-S 1.1'}, f' {SID} ', 'T-S 1.1'),                  # the system number is no shelfmark
    ({'shelfmark': 'Ms. 9690', 'former_shelfmark': 'Ms. 222'}, 'Ms. 222', 'Ms. 9690'),   # an address of before
    ({'shelfmark': 'Gaster', 'heading_shelfmark': 'Ms. 7'}, 'Gaster', 'Ms. 7'),
    (None, 'T-S 1.1', 'T-S 1.1'), (None, None, SID), ({}, '', SID),
])
def test_the_shelfmark_the_head_names(row, address, named):
    assert head_shelfmark(SID, row, address) == named


def test_a_row_gives_its_facts_and_no_row_none():
    record = row_record(SID, ROW)
    assert (record.shelfmark, record.title, record.library_code) == ('L-G Bib.VI.26', 'Bible: Psalms 44', 'CUL')
    assert record.other_call_numbers == ['Ms. Bib. VI 26', 'L-G Bib. VI 26']
    assert row_record(SID, None) is None
    assert row_record(SID, 'not a row') is None


def test_the_manuscript_names_its_plain_record_its_title_and_its_other_call_numbers():
    data = manuscript_data('L-G Bib.VI.26', SID, SITE, 'Cambridge University Library', row_record(SID, ROW),
                           plain_page=record_path(SID))
    assert data['subjectOf'] == {'@type': 'WebPage', 'name': "This manuscript's record as a plain page",
                                 'url': f'{SITE}/manuscript/{SID}'}
    assert data['headline'] == 'Bible: Psalms 44'
    assert data['alternateName'] == ['Ms. Bib. VI 26', 'L-G Bib. VI 26']
    assert data['name'] == 'L-G Bib.VI.26' and data['url'] == f'{SITE}/browse?sys_id={SID}'


def test_a_name_from_the_address_keeps_the_catalogues_shelfmark_among_the_others():
    data = manuscript_data('Ms. Bib. VI 26', SID, SITE, '', row_record(SID, ROW))
    assert data['alternateName'] == ['L-G Bib.VI.26', 'L-G Bib. VI 26']


def test_without_a_row_the_manuscript_has_its_plain_record_and_no_facts():
    data = manuscript_data(SID, SID, SITE, plain_page=record_path(SID))
    assert data['subjectOf']['url'] == f'{SITE}/manuscript/{SID}'
    assert 'headline' not in data and 'alternateName' not in data and 'holdingArchive' not in data
    bare = manuscript_data('ENA 1', SID, SITE, '', row_record(SID, {'shelfmark': 'ENA 1'}))
    assert 'headline' not in bare and 'alternateName' not in bare


def test_without_a_plain_page_the_manuscript_names_none():
    # the catalogue, read to the end, has no such manuscript: its record page would answer 404
    assert 'subjectOf' not in manuscript_data(SID, SID, SITE)
    assert 'subjectOf' not in manuscript_data(SID, SID, SITE, '', row_record(SID, ROW), plain_page=None)


class _Catalogue:
    def __init__(self, bank, loaded):
        self.csv_bank, self._loaded = bank, loaded

    def catalogue_loaded(self):
        if isinstance(self._loaded, Exception):
            raise self._loaded
        return self._loaded


@pytest.mark.parametrize('meta_mgr,expected', [
    (None, True),                                          # no catalogue object yet
    (object(), True),                                      # one that cannot say whether it is loaded
    (_Catalogue({}, False), True),                         # still loading: a missing row proves nothing
    (_Catalogue({SID: ROW}, True), True),
    (_Catalogue({}, True), False),                         # read to the end without it
    (_Catalogue({}, RuntimeError('locked')), True),        # a catalogue that cannot be asked
], ids=['none', 'no-accessor', 'loading', 'has-row', 'loaded-without', 'raises'])
def test_a_record_may_exist_unless_the_whole_catalogue_lacks_it(meta_mgr, expected):
    assert record_may_exist(meta_mgr, SID) is expected


def _noscript(block):
    assert block.startswith('<noscript>') and block.endswith('</noscript>'), block
    assert block.count('<noscript') == 1 and block.count('</noscript') == 1, block
    return block[len('<noscript>'):-len('</noscript>')]


def _facts(inner):
    """The block's facts, label -> text."""
    pairs = re.findall(r'<dt>(.*?)</dt><dd>(.*?)</dd>', inner, re.DOTALL)
    return {html.unescape(dt): html.unescape(dd) for dt, dd in pairs}


def _hrefs(inner):
    return [html.unescape(h) for h in re.findall(r'<a href="([^"]*)"', inner)]


def test_the_block_holds_the_core_facts_and_the_link():
    inner = _noscript(noscript_block(record_path(SID), row_record(SID, ROW), 'Cambridge University Library'))
    assert _facts(inner) == {'Shelfmark': 'L-G Bib.VI.26', 'Title': 'Bible: Psalms 44',
                             'Library': 'Cambridge University Library'}
    assert _hrefs(inner) == [f'/manuscript/{SID}']
    assert "This manuscript's record as a plain page" in html.unescape(inner)


def test_with_the_row_missing_the_block_holds_the_link_alone():
    inner = _noscript(noscript_block(record_path(SID), None, 'Cambridge University Library'))
    assert _facts(inner) == {} and '<dl' not in inner
    for label in ('Shelfmark', 'Title', 'Library', 'Cambridge'):
        assert label not in inner
    assert _hrefs(inner) == [f'/manuscript/{SID}']


def test_a_lookup_block_says_it_looks_the_shelfmark_up():
    path = plain_page_path(None, 'L-G Bib.VI.26')
    inner = _noscript(noscript_block(path))
    assert _facts(inner) == {}
    assert _hrefs(inner) == [path]
    assert 'Look this shelfmark up on a plain page' in inner


def test_an_empty_fact_is_left_out():
    inner = _noscript(noscript_block(record_path(SID), row_record(SID, {'shelfmark': 'ENA 1'}), ''))
    assert _facts(inner) == {'Shelfmark': 'ENA 1'}


@pytest.mark.parametrize('value', HOSTILE + ['</noscript>' + PROBE, '"><i id=probe>'])
def test_no_catalogue_value_can_leave_the_block(value):
    row = {'shelfmark': value, 'title': value, 'library_code': 'CUL', 'call_numbers_raw': [value]}
    block = noscript_block(record_path(SID), row_record(SID, row), value)
    inner = _noscript(block)
    assert PROBE not in block and '<script' not in block and '<!--' not in block
    assert _facts(inner) == {'Shelfmark': value.strip(), 'Title': value.strip(), 'Library': value}


def test_the_tags_escape_whatever_path_they_are_given():
    # The paths /browse builds hold no markup (they are quoted); the tags do not rely on it.
    path = '/manuscript/1"><i id=probe>&x'
    tag = alternate_link(path, SITE)
    assert PROBE not in tag
    assert [html.unescape(h) for h in re.findall(r'href="([^"]*)"', tag)] == [SITE + path]
    block = noscript_block(path)
    assert PROBE not in block
    assert _hrefs(_noscript(block)) == [path]


def test_the_alternate_link_is_the_plain_page_and_escaped():
    for path in (record_path(SID), plain_page_path(None, 'X"><i id=probe>&y')):
        tag = alternate_link(path, SITE)
        [href] = re.findall(r'^<link rel="alternate" type="text/html" href="([^"]*)">$', tag)
        assert html.unescape(href) == SITE + path
        assert PROBE not in tag
