# -*- coding: utf-8 -*-
"""The holding library's own links for one manuscript (shared/library_manifests.py).

Each address must be THIS manuscript's: Cambridge by the app's record-level decision
(MetadataManager.resolve_cambridge), JTS by an exact shelfmark of the record's own images,
Manchester by each image's own file name, Penn by shared/katz_images.csv, Oxford by Browse's
own Bodleian rule. The cases below include the lookups a looser rule would get wrong: a leaf
suffix stripped, a label of another fragment under the same normalized key, a name of
another library's record, the next leaf in a Bodleian part.

The sidecar is a small real SQLite file read by the real NliCrossrefService, so a failed
query is made inside the database, as in production; the Oxford parts are loaded by the
real CodicologicalManager from a small JSON file.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from shared import cudl_identity
from shared.manuscript_record import SourceUnavailable
from tests import record_page_fixture as fx

CUL = '990000000110205171'
CUL_OTHER_LEAF = '990000000120205171'
CUL_SEVERAL = '990000000130205171'
CUL_WITH_OTHER_NAME = '990000000140205171'
MOSSERI = '990000000150205171'
JTS = '990000000160205171'
JTS_BOX_ONLY = '990000000170205171'
JTS_PARTS = '990000000180205171'
MANCHESTER = '990000000190205171'
OXFORD_CUDL_NAME = '990000000200205171'
OXFORD = '990000000210205171'
OXFORD_VOLUME_ONLY = '990000000220205171'
OXFORD_UNKNOWN = '990000000230205171'
KATZ = '990001664240205171'          # in shared/katz_images.csv: one Penn item
KATZ_PARTS = '990001935630205171'    # in shared/katz_images.csv: two named Penn items

LABELS = (
    'MS-TS-00012-00123',            # T-S 12.123
    'MS-TS-NS-00318-00004-00001',   # T-S NS 318.4.1: the same normalized key as T-S NS 318.41
    'MS-TS-AS-00001-00001',         # T-S AS 1.1
    'MS-TS-AS-00001-00002',         # T-S AS 1.2
    'MS-TS-00016-00001',            # T-S 16.1
    'MS-TS-00016-00002',            # T-S 16.2
    'MS-MOSSERI-I-00001-00002',     # Mosseri I 1.2
)

CATALOGUE = {
    CUL: ('T-S 12.123', 'CUL', '', ['T-S 12.123', 'Cambridge University Library Ms. T-S 12.123']),
    CUL_OTHER_LEAF: ('T-S NS 318.41', 'CUL', '', ['T-S NS 318.41']),
    # The main name names nothing; the other two name two items, both parts of this record.
    CUL_SEVERAL: ('T-S AS 1.1-2', 'CUL', '', ['T-S AS 1.1-2', 'T-S AS 1.1', 'T-S AS 1.2']),
    # The main name names one item; another name names another: only the main one is linked.
    CUL_WITH_OTHER_NAME: ('T-S 16.1', 'CUL', '', ['T-S 16.1', 'T-S 16.2']),
    MOSSERI: ('Ms. I 1.2', 'Mosseri', '', ['Moss. I,1.2', 'Mosseri, Jacques Ms. I 1.2', 'Ms. I 1.2']),
    JTS: ('ENA 2554.1', 'JTS', '', ['ENA 2554.1']),
    JTS_BOX_ONLY: ('ENA 2555.1', 'JTS', '', ['ENA 2555.1']),
    JTS_PARTS: ('ENA NS 79.380', 'JTS', '', ['ENA NS 79.380']),
    MANCHESTER: ('A 7', 'Manchester', '', ['A 7']),
    # A shelfmark CUDL has, on another library's record: never Cambridge's.
    OXFORD_CUDL_NAME: ('T-S 12.123', 'Oxford', '', ['T-S 12.123']),
    OXFORD: ('MS heb. d.46/64', 'Oxford', '', ['MS heb. d.46/64']),
    OXFORD_VOLUME_ONLY: ('MS heb. d.46/90', 'Oxford', '', ['MS heb. d.46/90']),
    OXFORD_UNKNOWN: ('MS heb. z.9/1', 'Oxford', '', ['MS heb. z.9/1']),
    KATZ: ('Ms. Genizah 331', 'Katz', '', ['Ms. Genizah 331']),
    KATZ_PARTS: ('Ms. Genizah 138-143', 'Katz', '', ['Ms. Genizah 138-143']),
}

IMAGES = [
    # (NLI_AlmaId, ImageName, ImageSourceName, Shelfmark)
    (JTS, 'ENA_2554_1__L1F0B0S1', 'ena2554_1r', 'ENA 2554.1'),
    (JTS, 'ENA_2554_1__L1F0B0S2', 'ena2554_1v', 'ENA 2554.1'),
    (JTS_BOX_ONLY, 'ENA_2555_1__L1F0B0S1', 'ena2555_1r', 'ENA 2555.1'),
    (JTS_PARTS, 'ENA_NS_79_380_1__L1F0B0S1', 'a', 'ENA NS 79.380.1'),
    (JTS_PARTS, 'ENA_NS_79_380_2__L1F0B0S1', 'b', 'ENA NS 79.380.2'),
    (JTS_PARTS, 'ENA_NS_79_380_2__L1F0B0S2', 'c', 'ENA NS 79.380.2'),
    # Out of page order on purpose, the file names in capitals as the cross-reference has some.
    (MANCHESTER, 'A_7__L1F0B0S2', 'JRL0708075DC', 'A 7'),
    (MANCHESTER, 'A_7__L1F0B0S1', 'JRL0708074DC', 'A 7'),
    (MANCHESTER, 'A_7__L2F0B0S1', 'jrl0708076dc', 'A 7'),   # LUNA does not have this one
]

JTS_ROWS = [
    ('ENA 2554.1', 'aa', 'https://figgy.princeton.edu/concern/scanned_resources/aaaa/manifest'),
    ('ENA 2555', 'bb', 'https://figgy.princeton.edu/concern/scanned_resources/bbbb/manifest'),
    ('ENA NS 79.380.1', 'cc', 'https://figgy.princeton.edu/concern/scanned_resources/cccc/manifest'),
    ('ENA NS 79.380.2', 'dd', 'https://figgy.princeton.edu/concern/scanned_resources/dddd/manifest'),
]

LUNA_ROWS = [
    ('jrl0708074dc', 'ManchesterDev~95~2~322~106792'),
    ('jrl0708075dc', 'ManchesterDev~95~2~326~106793'),
]

BODLEIAN = 'https://hebrew.bodleian.ox.ac.uk/'
FULL = BODLEIAN + 'fragments/full/'
OXFORD_PARTS = {
    'MS. Heb. d. 46': {
        'MS. Heb. d. 46/30': {
            'volume_url': BODLEIAN + 'catalog/volume_71', 'direct_link': BODLEIAN + 'catalog/volume_71',
            'metadata': {'title': 'MS. Heb. d. 46/30'}, 'folio_range': [60, 70],
            # Out of order and with the next leaf, as the harvested lists are.
            'images': [{'label': '65a', 'full_url': FULL + 'MS_HEB_d_46_65a.jpg'},
                       {'label': '64b', 'full_url': FULL + 'MS_HEB_d_46_64b.jpg'},
                       {'label': '64a', 'full_url': FULL + 'MS_HEB_d_46_64a.jpg'}],
        },
    },
}


def make_db(path, *, drop=()):
    conn = sqlite3.connect(path)
    if 'nli_images' not in drop:
        conn.execute("CREATE TABLE nli_images (NLI_AlmaId TEXT, FGPImageNumberId TEXT, FGPNumber TEXT, "
                     "ImageName TEXT, ImageSourceName TEXT, Shelfmark TEXT)")
        conn.executemany("INSERT INTO nli_images VALUES (?,'','',?,?,?)", IMAGES)
    if 'cambridge_manifests' not in drop:
        conn.execute("CREATE TABLE cambridge_manifests (label TEXT NOT NULL, manifest_url TEXT NOT NULL, "
                     "normalized_shelfmark TEXT)")
        conn.executemany("INSERT INTO cambridge_manifests VALUES (?,?,?)", [
            (label, 'http://cudl.lib.cam.ac.uk/iiif/' + label,
             cudl_identity.candidate_key(cudl_identity.label_signature(label))) for label in LABELS])
    if 'jts_dpul' not in drop:
        conn.execute("CREATE TABLE jts_dpul (shelfmark TEXT PRIMARY KEY, ark_suffix TEXT NOT NULL, "
                     "manifest_url TEXT, dpul_url TEXT NOT NULL, thumbnail_url TEXT)")
        conn.executemany("INSERT INTO jts_dpul VALUES (?,?,?,'https://dpul.princeton.edu/x',NULL)", JTS_ROWS)
    if 'manchester_luna' not in drop:
        conn.execute("CREATE TABLE manchester_luna (image_source_name TEXT PRIMARY KEY, "
                     "luna_id TEXT NOT NULL, url_size0 TEXT)")
        conn.executemany("INSERT INTO manchester_luna VALUES (?,?,NULL)", LUNA_ROWS)
    conn.commit()
    conn.close()
    return str(path)


def no_sidecar(monkeypatch):
    import shared.nli_crossref_service as nli_mod
    monkeypatch.setattr(nli_mod, '_default_service', nli_mod.NliCrossrefService(db_path='Z:/no/such.db'))


@pytest.fixture
def sidecar(monkeypatch, tmp_path):
    """The NLI cross-reference singleton, pointed at the fixture database."""
    import shared.nli_crossref_service as nli_mod

    def install(drop=()):
        folder = tmp_path / ('db-' + '-'.join(drop) if drop else 'db')
        folder.mkdir(exist_ok=True)
        service = nli_mod.NliCrossrefService(db_path=make_db(folder / 'nli.db', drop=drop), thread_safe=True)
        monkeypatch.setattr(nli_mod, '_default_service', service)
        return service

    install()
    return install


@pytest.fixture
def meta(monkeypatch, tmp_path):
    """A MetadataManager over CATALOGUE, its Oxford parts loaded from OXFORD_PARTS."""
    from shared.codicological import CodicologicalManager
    from shared.config import Config
    path = tmp_path / 'oxford.json'
    path.write_text(json.dumps(OXFORD_PARTS), encoding='utf-8')
    monkeypatch.setattr(Config, 'OXFORD_DB', str(path))
    mm = fx.manager(CATALOGUE)
    mm.codico_mgr = CodicologicalManager()
    assert mm.codico_mgr.load(csv_bank=mm.csv_bank)
    return mm


@pytest.fixture
def links(sidecar, meta):
    from shared.library_manifests import read_library_links
    return lambda sys_id: read_library_links(sys_id, meta)


def urls(found):
    return [f['url'] for f in found]


# ---------------------------------------------------------------- Cambridge

def test_cambridge_gives_the_decided_items_manifest_and_its_tei_record(links):
    assert links(CUL) == [
        {'library': 'Cambridge Digital Library', 'kind': 'manifest', 'part': '', 'format': '',
         'url': 'https://cudl.lib.cam.ac.uk/iiif/MS-TS-00012-00123'},
        {'library': 'Cambridge Digital Library', 'kind': 'record', 'part': '', 'format': 'TEI XML',
         'url': 'https://services.cudl.lib.cam.ac.uk/v1/metadata/tei/MS-TS-00012-00123'},
    ]


def test_cambridge_never_links_a_label_that_only_shares_the_normalized_key(links, sidecar):
    """T-S NS 318.41 and MS-TS-NS-00318-00004-00001 (T-S NS 318.4.1) share a key: a naive
    lookup of the key would name the other fragment's manifest."""
    import shared.nli_crossref_service as nli_mod
    key = cudl_identity.candidate_key(cudl_identity.name_signature('T-S NS 318.41', 'CUL'))
    assert nli_mod._default_service.get_cambridge_manifest(key)   # the naive lookup finds one
    assert links(CUL_OTHER_LEAF) == []


def test_a_record_of_several_cudl_items_links_each_of_them(links):
    found = links(CUL_SEVERAL)
    assert urls(found) == [
        'https://cudl.lib.cam.ac.uk/iiif/MS-TS-AS-00001-00001',
        'https://services.cudl.lib.cam.ac.uk/v1/metadata/tei/MS-TS-AS-00001-00001',
        'https://cudl.lib.cam.ac.uk/iiif/MS-TS-AS-00001-00002',
        'https://services.cudl.lib.cam.ac.uk/v1/metadata/tei/MS-TS-AS-00001-00002',
    ]
    assert [f['part'] for f in found] == ['T-S AS 1.1'] * 2 + ['T-S AS 1.2'] * 2


def test_another_name_of_the_record_never_adds_its_item(links):
    assert urls(links(CUL_WITH_OTHER_NAME)) == [
        'https://cudl.lib.cam.ac.uk/iiif/MS-TS-00016-00001',
        'https://services.cudl.lib.cam.ac.uk/v1/metadata/tei/MS-TS-00016-00001',
    ]


def test_mosseri_records_are_cambridges(links):
    assert urls(links(MOSSERI))[0] == 'https://cudl.lib.cam.ac.uk/iiif/MS-MOSSERI-I-00001-00002'


def test_another_librarys_record_never_gets_a_cudl_item(links):
    assert links(OXFORD_CUDL_NAME) == []


# ---------------------------------------------------------------- JTS (Princeton)

def test_jts_links_the_manifest_of_its_images_exact_shelfmark(links):
    assert links(JTS) == [
        {'library': 'Princeton Digital Library', 'kind': 'manifest', 'part': '', 'format': '',
         'url': 'https://figgy.princeton.edu/concern/scanned_resources/aaaa/manifest'},
    ]


def test_jts_never_strips_a_leaf_suffix(links, sidecar):
    """ENA 2555 is the box; the record is ENA 2555.1. The app's variant lookup would find it."""
    import shared.nli_crossref_service as nli_mod
    assert nli_mod._default_service.get_jts_manifest_url('ENA 2555.1')   # the loose lookup does
    assert links(JTS_BOX_ONLY) == []


def test_jts_names_each_part_when_the_images_have_several_shelfmarks(links):
    assert [(f['part'], f['url']) for f in links(JTS_PARTS)] == [
        ('ENA NS 79.380.1', 'https://figgy.princeton.edu/concern/scanned_resources/cccc/manifest'),
        ('ENA NS 79.380.2', 'https://figgy.princeton.edu/concern/scanned_resources/dddd/manifest'),
    ]


# ---------------------------------------------------------------- Manchester

def test_manchester_links_each_images_manifest_in_page_order(links):
    assert links(MANCHESTER) == [
        {'library': 'University of Manchester Library', 'kind': 'manifest', 'part': 'image 1r',
         'format': '', 'url': 'https://luna.manchester.ac.uk/luna/servlet/iiif/m/ManchesterDev~95~2~322~106792/manifest'},
        {'library': 'University of Manchester Library', 'kind': 'manifest', 'part': 'image 1v',
         'format': '', 'url': 'https://luna.manchester.ac.uk/luna/servlet/iiif/m/ManchesterDev~95~2~326~106793/manifest'},
    ]


# ---------------------------------------------------------------- Penn (Katz)

def test_a_katz_record_links_its_penn_items_manifest_only(links):
    """Penn's per-item XML records answered empty (measured 2026-11-28): never linked."""
    assert links(KATZ) == [
        {'library': 'Penn Libraries', 'kind': 'manifest', 'part': '', 'format': '',
         'url': 'https://digitalrepository.library.upenn.edu/iiif/items/cc12404a-b4b2-4c70-9a2b-310aacb92d46/manifest'},
    ]


def test_a_katz_record_of_several_penn_items_names_each(links):
    found = links(KATZ_PARTS)
    assert [(f['part'], f['kind']) for f in found] == [('Halper 138', 'manifest'), ('Halper 143', 'manifest')]
    assert found[0]['url'] == ('https://digitalrepository.library.upenn.edu/iiif/items/'
                               '0da359d6-4f2a-4e2f-bbe4-d43beacf1960/manifest')


def test_katz_needs_no_sidecar(monkeypatch, links):
    no_sidecar(monkeypatch)
    assert len(links(KATZ)) == 1


def test_an_unreadable_katz_file_is_no_answer(monkeypatch, links):
    import shared.nli_crossref_service as nli_mod
    monkeypatch.setattr(nli_mod, '_katz_references', lambda: ({}, {}, None))
    with pytest.raises(OSError):
        links(KATZ)


# ---------------------------------------------------------------- Oxford (Bodleian)

def test_oxford_links_the_leafs_images_and_the_volume_as_browse_does(links):
    assert links(OXFORD) == [
        {'library': 'Bodleian Libraries', 'kind': 'image', 'part': 'leaf 64, recto', 'format': '',
         'url': FULL + 'MS_HEB_d_46_64a.jpg'},
        {'library': 'Bodleian Libraries', 'kind': 'image', 'part': 'leaf 64, verso', 'format': '',
         'url': FULL + 'MS_HEB_d_46_64b.jpg'},
        {'library': 'Bodleian Libraries', 'kind': 'volume', 'part': '', 'format': '',
         'url': BODLEIAN + 'catalog/volume_71'},
    ]


def test_an_oxford_leaf_outside_every_part_gets_its_volume_only(links):
    assert [(f['kind'], f['url']) for f in links(OXFORD_VOLUME_ONLY)] == [('volume', BODLEIAN + 'catalog/volume_71')]


def test_an_oxford_shelfmark_the_catalogue_does_not_know_gets_nothing(links):
    assert links(OXFORD_UNKNOWN) == []


def test_oxford_parts_not_loaded_yet_are_no_answer(monkeypatch, links, meta):
    monkeypatch.setattr(meta.codico_mgr, '_loaded', False)
    with pytest.raises(SourceUnavailable):
        links(OXFORD)


def test_oxford_needs_no_sidecar(monkeypatch, links):
    no_sidecar(monkeypatch)
    assert len(links(OXFORD)) == 3


def test_the_bodleian_is_the_library_that_checks_the_browser():
    from shared import library_manifests
    assert library_manifests.BROWSER_CHECK == {library_manifests.BODLEIAN}


# ---------------------------------------------------------------- what is never linked, and failures

def test_a_library_with_no_known_links_answers_empty_without_the_sidecar(monkeypatch, meta):
    from shared.library_manifests import read_library_links
    no_sidecar(monkeypatch)
    meta.csv_bank['990000000990205171'] = {'shelfmark': 'Or 10110.1', 'library_code': 'BL', 'title': '',
                                           'oxford_part_id': '', 'call_numbers_raw': ['Or 10110.1']}
    assert read_library_links('990000000990205171', meta) == []


@pytest.mark.parametrize('sys_id', [CUL, JTS, MANCHESTER])
def test_a_sidecar_that_is_not_open_is_no_answer(monkeypatch, links, sys_id):
    no_sidecar(monkeypatch)
    with pytest.raises(SourceUnavailable):
        links(sys_id)


@pytest.mark.parametrize('sys_id, table', [
    (CUL, 'cambridge_manifests'),
    (JTS, 'nli_images'),
    (JTS, 'jts_dpul'),
    (MANCHESTER, 'nli_images'),
    (MANCHESTER, 'manchester_luna'),
])
def test_a_failed_read_raises_and_never_answers_none(sidecar, links, sys_id, table):
    """A table that cannot be read is a failure (logged as one), not a closed source."""
    sidecar(drop=(table,))
    # The Cambridge resolver catches the database error and says 'unavailable': raised again.
    expected = RuntimeError if table == 'cambridge_manifests' else sqlite3.OperationalError
    with pytest.raises(expected) as caught:
        links(sys_id)
    assert not isinstance(caught.value, SourceUnavailable)


def test_a_record_the_catalogue_has_not_reached_is_no_answer(links):
    with pytest.raises(SourceUnavailable):
        links('990000000980205171')


def test_every_address_is_https_and_every_kind_known(links):
    from shared.library_manifests import KINDS
    for sys_id in CATALOGUE:
        for found in links(sys_id):
            assert found['url'].startswith('https://') and found['kind'] in KINDS, found
