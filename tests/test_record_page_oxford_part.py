# -*- coding: utf-8 -*-
"""The record page says what an Oxford leaf belongs to, and gives every record's numbers in
the printed catalogues (2026-11-29).

At the Bodleian each leaf of a volume has its own shelfmark, and the catalogue describes a
text that runs over several leaves once, as a part of the volume. A leaf's record named
neither its part nor its Neubauer - Cowley number; its only hint was the link to the volume.
The checks, over a small Oxford catalogue loaded by the real ``CodicologicalManager``:

- a leaf names its volume, its leaf number, its part with the catalogue's description, the
  part's address, its Neubauer - Cowley number, and the part's other leaves, linked;
- a shelfmark's last number is the leaf, never the part: leaf 54 is in part 5, leaf 5 in part 1;
- a leaf the catalogue assigns to no part says so; parts still loading are unread, never "none";
- a record of another library has no such section;
- the catalogue references are listed for every record, and their failure is said.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from tests.test_record_page import UNREAD, _client, visible
from web.state import state

BODLEIAN = 'https://hebrew.bodleian.ox.ac.uk/'
VOLUME = BODLEIAN + 'catalog/volume_114'
LEAF_1, LEAF_2, LEAF_5, LEAF_54, LEAF_99, CODEX_LEAF = (f'9900000004{n}0205171' for n in range(1, 7))
OXFORD_ROWS = {
    LEAF_1: ('MS heb. e.25/1', 'Oxford', '', ['MS heb. e.25/1']),
    LEAF_2: ('MS heb. e.25/2', 'Oxford', '', ['MS heb. e.25/2']),
    LEAF_5: ('MS heb. e.25/5', 'Oxford', '', ['MS heb. e.25/5']),
    LEAF_54: ('MS heb. e.25/54', 'Oxford', '', ['MS heb. e.25/54']),
    LEAF_99: ('MS heb. e.25/99', 'Oxford', '', ['MS heb. e.25/99']),
    CODEX_LEAF: ('MS heb. g.2/27', 'Oxford', '', ['MS heb. g.2/27']),
}
OXFORD_PARTS = {
    'MS. Heb. e. 25': {
        'MS. Heb. e. 25/1': {
            'volume_url': VOLUME, 'direct_link': VOLUME + '#MS_Heb_e_25-part1', 'folio_range': [0, 40],
            'metadata': {'title': "Fragment of Seadiah Gaon's Siddur", 'languages': 'Hebrew',
                         'contents': 'On the lessons from the Pentateuch ' + fx.HOSTILE,
                         'provenance': 'Bought through the Rev. G. J. Chester, 1890.'},
            'images': []},
        'MS. Heb. e. 25/5': {
            'volume_url': VOLUME, 'direct_link': VOLUME + '#MS_Heb_e_25-part5', 'folio_range': [54, 55],
            'metadata': {'title': 'For Shemini Atseret'}, 'images': []},
    },
    # A codex the catalogue does not divide: its part id has no part number.
    'MS. Heb. g. 2': {'MS. Heb. g. 2': {'volume_url': BODLEIAN + 'catalog/volume_300',
                                         'folio_range': [1, 80], 'metadata': {'title': 'A prayer book'},
                                         'images': []}},
}
SECTION = 'Its part in the Bodleian catalogue'
NO_PART = 'The catalogue data here assigns this leaf to no part.'
NO_NUMBER = 'No number in a printed catalogue is recorded.'


@pytest.fixture(autouse=True)
def _no_bridge(monkeypatch):
    import shared.shelfmark_bridge as bridge
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)


@pytest.fixture
def catalogue(monkeypatch, tmp_path):
    from shared.codicological import CodicologicalManager
    from shared.config import Config
    path = tmp_path / 'oxford.json'
    path.write_text(json.dumps(OXFORD_PARTS), encoding='utf-8')
    monkeypatch.setattr(Config, 'OXFORD_DB', str(path))
    mm = fx.manager({**fx.CATALOGUE, **OXFORD_ROWS})
    mm.codico_mgr = CodicologicalManager()
    assert mm.codico_mgr.load(csv_bank=mm.csv_bank)
    monkeypatch.setattr(state, 'meta_mgr', mm)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    return mm


@pytest.fixture
def pool():
    from web.record_page import RecordPool
    p = RecordPool(places=12)
    yield p
    p.shutdown()


def _refs(tmp_path, *rows):
    conn = sqlite3.connect(tmp_path / 'fjms.db')
    conn.executemany('INSERT INTO catalog_refs VALUES (?,?,?,?,?,?)', rows)
    conn.commit()
    conn.close()


def _get(pool, sys_id):
    with _client(pool) as client:
        return client.get(f'/manuscript/{sys_id}')


def _section(html, section_id):
    start = html.index(f'<section id="{section_id}">')
    return html[start:html.index('</section>', start)]


NC = ('Neubauer - Cowley', 'Neubauer, Adolf, Cowley, Arthur Ernest',
      'Catalogue of the Hebrew Manuscripts in the Bodleian Library, Vol. II', '2701.1', None)


def test_a_leaf_names_its_part_its_catalogue_number_and_the_parts_leaves(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    # Another catalogue's number is a catalogue reference, never the Neubauer - Cowley number.
    _refs(tmp_path, (LEAF_5, *NC), (LEAF_5, 'Cowley (typewritten handlist)', 'Cowley, Arthur Ernest',
                                    'Photocopy of Unpublished Typescript Catalogue', '77', None))
    response = _get(pool, LEAF_5)
    assert response.status_code == 200
    part = _section(response.text, 'oxford-part')
    text = visible(part)
    for line in (SECTION, 'MS heb. e.25/5 is leaf 5 of the volume MS. Heb. e. 25 . It belongs to this part:',
                 'Part MS. Heb. e. 25, part 1', "Title of the part Fragment of Seadiah Gaon's Siddur",
                 'Contents of the part On the lessons from the Pentateuch ' + fx.HOSTILE,
                 'Languages Hebrew', 'Provenance Bought through the Rev. G. J. Chester, 1890.',
                 'Number in the Neubauer - Cowley catalogue 2701.1 The part in the Bodleian catalogue',
                 'The part in the Bodleian catalogue ' + VOLUME + '#MS_Heb_e_25-part1',
                 'The part has 3 leaves with a record here, in leaf order: MS heb. e.25/1 , MS heb. e.25/2 , '
                 'MS heb. e.25/5 (this manuscript).'):
        assert line in text, line
    assert f'<a href="/manuscript/{LEAF_1}">MS heb. e.25/1</a>' in part
    assert f'<a href="/manuscript/{LEAF_2}">MS heb. e.25/2</a>' in part
    assert f'/manuscript/{LEAF_5}"' not in part              # itself: named, not linked
    assert fx.PROBE not in response.text
    assert 'Cowley (typewritten handlist) 77' in visible(_section(response.text, 'catalogue-references'))
    # Its place: after the identification, before the leaf's own records.
    html = response.text
    assert (html.index('<section id="identification">') < html.index('<section id="oxford-part">')
            < html.index('<section id="domains">'))
    assert UNREAD not in visible(html)


def test_a_shelfmarks_last_number_is_the_leaf_never_the_part(monkeypatch, tmp_path, catalogue, pool):
    """MS heb. e.25/54 is leaf 54, which the catalogue puts in part 5 (MS. Heb. e. 25/5): the
    part's id looks like leaf 5's shelfmark, and the page tells them apart in words."""
    fx.install_sidecars(monkeypatch, tmp_path)
    text = visible(_section(_get(pool, LEAF_54).text, 'oxford-part'))
    assert 'MS heb. e.25/54 is leaf 54 of the volume MS. Heb. e. 25 .' in text
    assert 'Part MS. Heb. e. 25, part 5' in text and 'Title of the part For Shemini Atseret' in text
    assert 'This is the only leaf of the part with a record here.' in text
    assert 'Neubauer - Cowley' not in text                   # no number recorded: no empty row


def test_a_codex_the_catalogue_does_not_divide_is_named_as_it_is(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    text = visible(_section(_get(pool, CODEX_LEAF).text, 'oxford-part'))
    assert 'MS heb. g.2/27 is leaf 27 of the volume MS. Heb. g. 2 .' in text
    assert 'Part MS. Heb. g. 2 Title of the part A prayer book' in text and ', part' not in text


def test_a_leaf_in_no_part_says_so(monkeypatch, tmp_path, catalogue, pool, ):
    fx.install_sidecars(monkeypatch, tmp_path)
    response = _get(pool, LEAF_99)
    text = visible(_section(response.text, 'oxford-part'))
    assert NO_PART in text and 'Title of the part' not in text
    assert UNREAD not in visible(response.text)


def test_parts_still_loading_are_unread_never_no_part(monkeypatch, tmp_path, catalogue, pool):
    captured = CapturedEvents()
    monkeypatch.setattr('web.api_hardening._event_queue', captured)
    monkeypatch.setattr('web.api_hardening._should_sample', lambda: True)
    fx.install_sidecars(monkeypatch, tmp_path)
    monkeypatch.setattr(catalogue.codico_mgr, '_loaded', False)
    response = _get(pool, LEAF_5)
    text = visible(_section(response.text, 'oxford-part'))
    assert UNREAD in text and NO_PART not in text and 'part 1' not in text
    assert captured.drain()[0]['properties']['record_complete'] is False


def test_a_record_of_another_library_has_no_such_section(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    response = _get(pool, fx.SYS)
    assert 'id="oxford-part"' not in response.text and SECTION not in visible(response.text)
    from shared import manuscript_record
    assert manuscript_record.OXFORD_PART not in manuscript_record.readers(fx.SYS, None, catalogue)
    assert manuscript_record.OXFORD_PART in manuscript_record.readers(LEAF_5, None, catalogue)


# ---------------------------------------------------------------- the catalogue references

def test_every_record_lists_its_numbers_in_the_printed_catalogues(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    _refs(tmp_path, (fx.SYS, 'Davis II', 'Davis, M. C.', 'Hebrew Bible Manuscripts ' + fx.HOSTILE, '123', None),
          (fx.SYS, 'Davis II', 'Davis, M. C.', 'Hebrew Bible Manuscripts ' + fx.HOSTILE, '123', None),
          (fx.SYS, 'Reif (Bibl.)', None, 'Published Material', None, None))
    response = _get(pool, fx.SYS)
    refs = _section(response.text, 'catalogue-references')
    text = visible(refs)
    assert "From the Friedberg Genizah Project's catalogue database." in text
    assert 'Davis II 123: Davis, M. C., Hebrew Bible Manuscripts ' + fx.HOSTILE in text
    assert 'Reif (Bibl.) : Published Material' in text
    assert refs.count('<li>') == 2                      # the same reference twice is listed once
    assert fx.PROBE not in response.text
    html = response.text
    assert (html.index('<section id="catalogue">') < html.index('<section id="catalogue-references">')
            < html.index('<section id="bibliography">'))


def test_a_record_with_no_catalogue_number_says_so(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    assert NO_NUMBER in visible(_section(_get(pool, fx.SYS).text, 'catalogue-references'))


def test_unread_catalogue_references_say_so(monkeypatch, tmp_path, catalogue, pool):
    """With the references unread the Oxford part is still shown, without a number it cannot
    know: never "no number"."""
    fx.install_sidecars(monkeypatch, tmp_path, fjms_drop=('catalog_refs',))
    response = _get(pool, LEAF_5)
    refs = visible(_section(response.text, 'catalogue-references'))
    assert UNREAD in refs and NO_NUMBER not in refs
    part = visible(_section(response.text, 'oxford-part'))
    assert 'Part MS. Heb. e. 25, part 1' in part and 'Neubauer - Cowley' not in part
