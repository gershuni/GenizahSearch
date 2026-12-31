# -*- coding: utf-8 -*-
"""What was improved in the texts, the list of a release's main item (shared/whats_new_gains.py): its numbers are
counted in the data, what the data does not have is left out, and each example is one that can be opened."""
from __future__ import annotations

import re
import sqlite3
from types import SimpleNamespace

import pytest

from shared import new_pages, new_readings, text_corrections, whats_new_gains as gains, whats_new_stops
from shared.whats_new_tour import Gain, Look, look_open
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

[MAIN] = [stop.main for stop in whats_new_stops.WEB if stop.main]
LOOKS = [(gain, look) for gain in MAIN.gains for look in gain.looks]


@pytest.fixture
def data(monkeypatch):
    """All of it is there; a test takes some away."""
    counts = {key: (lambda: 40_000) for key in gains.COUNTS}
    monkeypatch.setattr(gains, 'COUNTS', counts)
    monkeypatch.setattr(gains, 'HAS_PAGE', {key: (lambda uid: True) for key in gains.HAS_PAGE})
    return counts


def test_the_list_is_whole_in_both_languages():
    assert len({gain.key for gain in MAIN.gains}) == len(MAIN.gains) and all(MAIN.gained)
    for gain in MAIN.gains:
        assert all(title.count('{count}') == 1 and not title.endswith('.') for title in gain.title), gain.key
        assert all(text.endswith('.') and '\u2014' not in text for text in gain.text), gain.key
        assert re.findall(r'\d[\d,.]*\d|\d', gain.text[0]) == re.findall(r'\d[\d,.]*\d|\d', gain.text[1]), gain.key
        assert gain.key in gains.COUNTS, gain.key
        for app in (whats_new_stops.WEB, whats_new_stops.DESKTOP):
            [release] = [stop.version for stop in app if stop.main]
            assert not gain.stop or any(stop.key == gain.stop and stop.version == release for stop in app), gain.key


def test_each_example_can_be_opened_and_says_what_is_there():
    assert len({look.key for _gain, look in LOOKS}) == len(LOOKS)
    for gain, look in LOOKS:
        assert re.fullmatch('[a-z0-9-]+', look.key) and all(look.label), look.key
        assert bool(look.words) != bool(look.sys_id), look.key
        assert not look.sys_id or CORPUS_SYS_ID_RE.fullmatch(look.sys_id), look.key
        assert not look.words or all(look.words in label for label in look.label), look.key
        assert not look.volume or look.uid.startswith(look.volume + '_'), look.key
        assert not look.uid or (gain.key in gains.HAS_PAGE and re.fullmatch(r'IE\d+_P\d{6}_FL\d+', look.uid)), look.key
        assert not (look.uid and look.sys_id) or f'_P{look.page:06d}_' in look.uid, look.key
        assert any(look.text) == all(look.text) and all(len(text) <= 190 and '\u2014' not in text for text in look.text)
    # One is the stop's own place, and the tour says it is open there.
    [own] = [look for _gain, look in LOOKS if not any(look.text)]
    assert all(own.sys_id in stop.show for stop in whats_new_stops.WEB if stop.main)
    looks = [look for _gain, look in LOOKS]
    assert look_open(looks, None) is own and look_open(looks, looks[-1]) is looks[-1] and look_open([], None) is None


def test_the_desktop_opens_the_stops_own_manuscript():
    from desktop.tour_examples import MANUSCRIPT
    [own] = [look for _gain, look in LOOKS if not any(look.text)]
    assert own.sys_id == MANUSCRIPT


def test_the_numbers_are_the_datas(data):
    data['midrash-dicta'] = lambda: 528_273
    first = gains.shown(MAIN)[0]
    assert first.title('en') == '528,273 improved transcriptions' and '528,273' in first.title('he')
    assert [one.gain for one in gains.shown(MAIN)] == list(MAIN.gains)
    assert gains.looks(MAIN) == [look for _gain, look in LOOKS]


def test_what_the_data_does_not_have_is_left_out(data):
    data['new-pages'] = lambda: 0
    data['pgp'] = lambda: 37_029                # the data before this release's: what is said of the new is not true of it
    data['word-places'] = lambda: 1 // 0        # and one that cannot be read takes none with it
    assert [one.gain.key for one in gains.shown(MAIN)] == ['midrash-dicta', 'other-manuscripts', 'printed-books']
    assert gains.shown(None) == [] and gains.looks(None) == []


def test_an_example_goes_with_its_page(data, monkeypatch):
    monkeypatch.setitem(gains.HAS_PAGE, 'midrash-dicta', lambda uid: False)
    shown = {one.gain.key: one.looks for one in gains.shown(MAIN)}
    assert shown['midrash-dicta'] == () and shown['new-pages'] and shown['pgp']


def test_with_no_data_there_is_only_what_the_program_itself_does(monkeypatch, tmp_path):
    monkeypatch.setattr(new_readings, 'open_readings', lambda: None)
    monkeypatch.setattr(text_corrections, 'current', lambda: None)
    monkeypatch.setattr('shared.document_service.get_pgp_service', lambda: SimpleNamespace(count_documents=lambda: 0))
    monkeypatch.setattr('shared.word_positions_service.get_word_positions_service', lambda: SimpleNamespace(is_available=lambda: False))
    assert [one.gain.key for one in gains.shown(MAIN)] == ['printed-books']


def test_each_number_is_read_where_it_is(monkeypatch):
    pages = SimpleNamespace(placed=lambda: frozenset({'a', 'b'}))
    readings = SimpleNamespace(count=7, new_pages=pages, get=lambda uid: {'text': 'x'} if uid == 'r' else None)
    monkeypatch.setattr(new_readings, 'open_readings', lambda: readings)
    monkeypatch.setattr(text_corrections, 'current', lambda: SimpleNamespace(by_uid={'c': [1], 'd': [1, 2], 'e': [1]}))
    monkeypatch.setattr('shared.document_service.get_pgp_service', lambda: SimpleNamespace(count_documents=lambda: 5))
    monkeypatch.setattr('shared.word_positions_service.get_word_positions_service',
                        lambda: SimpleNamespace(is_available=lambda: True, meta={'rows_page': '11'}.get))
    counted = {key: count() for key, count in gains.COUNTS.items()}
    assert counted.pop('printed-books') > 0
    assert counted == {'midrash-dicta': 7, 'new-pages': 2, 'other-manuscripts': 3, 'pgp': 5, 'word-places': 11}
    for key, there in (('midrash-dicta', 'r'), ('new-pages', 'a'), ('other-manuscripts', 'c')):
        assert gains.HAS_PAGE[key](there) and not gains.HAS_PAGE[key]('none'), key


def test_a_page_the_older_transcriptions_have_counts_among_the_new_pages(tmp_path):
    """The index of a copy that has them places it already, and its reading is shown there too."""
    pages = new_pages.NewPages.__new__(new_pages.NewPages)
    pages._known, pages._placed = frozenset('abc'), None
    assert pages.placed() == frozenset('abc')
    pages._placed = ({}, {}, frozenset('a'), frozenset('b'))
    assert pages.placed() == frozenset('ab') and pages.uids() == frozenset('a')


def test_the_princeton_file_counts_its_documents(tmp_path):
    from shared.document_service import PgpService
    service = PgpService.__new__(PgpService)
    service._conn = None
    assert service.count_documents() == 0
    service._conn = sqlite3.connect(':memory:')
    service._conn.execute('CREATE TABLE documents (pgpid INTEGER)')
    service._conn.executemany('INSERT INTO documents VALUES (?)', [(1,), (2,)])
    assert service.count_documents() == 2


def test_an_address_names_only_what_it_needs():
    from web.whats_new import look_address
    assert look_address(Look('a', ('A', 'א'), ('', ''), sys_id='99')) == '/browse?sys_id=99'
    assert look_address(Look('a', ('A', 'א'), ('', ''), sys_id='99', page=4, volume='IE1')) == (
        '/browse?sys_id=99&volume_ie=IE1&page=4')
    assert look_address(Look('a', ('A', 'א'), ('', ''), words='x y')).startswith('/search?q=x')
    assert Gain('g', ('{count}', '{count}'), ('', '')).looks == ()
