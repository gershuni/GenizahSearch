# -*- coding: utf-8 -*-
"""Small sidecars and a small catalogue for the plain record page's tests.

The databases are real SQLite files read through the real services
(``FjmsService``, ``PgpService``, ``NliCrossrefService``), so a failure made in a
database (a missing table) reaches the page the way a production failure would.
FGP has no fixture database: its service is replaced by ``FgpStub``, since no test
here is about FGP's own reading.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from types import SimpleNamespace

SYS = '990000000010205171'        # the full record
SYS_DATED = '990000000020205171'  # a catalogue record with a real date and place
SYS_BARE = '990000000030205171'   # in the catalogue, in no sidecar
SYS_PLACEHOLDER = '990000000040205171'  # CopyDate -99 only

# PR 3-0's markers (tests/render_smoke/test_browse_head_escaping.py): inert, never script.
PROBE = '<i id=probe>'
HOSTILE = '</script><i id=probe>"'

CATALOGUE = {
    SYS: ('L-G Bib.VI.26', 'CUL', 'Bible [Text]', ['L-G Bib.VI.26', 'Ms. Bib. VI 26']),
    SYS_DATED: ('T-S 12.123', 'CUL', 'A dated letter', ['T-S 12.123']),
    SYS_BARE: ('ENA 2554.1', 'JTS', '', ['ENA 2554.1']),
    SYS_PLACEHOLDER: ('T-S 16.1', 'CUL', '', ['T-S 16.1']),
    # Two records that share one shelfmark, and a lone one for the suggestion case.
    '990000000050205171': ('T-S AS 99.1', 'CUL', 'First of two', ['T-S AS 99.1']),
    '990000000060205171': ('T-S AS 99.1', 'CUL', 'Second of two', ['T-S AS 99.1']),
    '990000000070205171': ('ZZ 12.34', 'CUL', 'The only ZZ', ['ZZ 12.34']),
    # A catalogue form (zero-padded, library named) resolves to this one.
    '990000000080205171': ('T-S K8.26', 'CUL', 'Catalogue form target',
                           ['Cambridge University Library Ms. T-S K 8.26', 'Ms. T-S K 8.26', 'T-S K8.26']),
    '990000000090205171': ('T-S 12.124', 'CUL', '', ['Cambridge University Library Ms. T-S 12.124', 'T-S 12.124']),
    '990000000100205171': ('T-S 12.125', 'CUL', '', ['Cambridge University Library Ms. T-S 12.125', 'T-S 12.125']),
}


def bank(rows=CATALOGUE):
    return {sid: {'shelfmark': shelf, 'title': title, 'library_code': code,
                  'oxford_part_id': '', 'call_numbers_raw': list(calls)}
            for sid, (shelf, code, title, calls) in rows.items()}


def manager(rows=CATALOGUE, loaded=True):
    """A MetadataManager over *rows*, as tests/test_catalog_shelfmark.py builds one."""
    from shared.metadata_manager import MetadataManager
    mm = MetadataManager.__new__(MetadataManager)
    mm.csv_bank = bank(rows)
    mm._csv_bank_loaded = loaded
    mm._csv_bank_done = threading.Event()
    mm.nli_cache = {}
    mm._shelfmark_index = None
    mm._shelfmark_search_index = None
    mm._nli_shelfmark_forms = {}
    return mm


PAGES = {
    SYS: [
        {'p_num': 1, 'uid': 'IE168653005_P000001_FL168653008',
         'full_header': f'{SYS}_IE168653005_P000001_FL168653008', 'ie_id': 'IE168653005'},
        {'p_num': 2, 'uid': 'IE168653005_P000002_FL168653009',
         'full_header': f'{SYS}_IE168653005_P000002_FL168653009', 'ie_id': 'IE168653005'},
        # A page whose locator holds no library image id: it gets no image address.
        {'p_num': 3, 'uid': 'X_PAGE_3', 'full_header': f'{SYS}_X_PAGE_3', 'ie_id': 'IE168653005'},
    ],
}


def searcher(pages=PAGES):
    return SimpleNamespace(_load_browse_map=lambda: pages)


def make_fjms(path, *, drop=()):
    """The FJMS sidecar; *drop* names tables to leave out, so their queries raise
    sqlite3.OperationalError ("no such table") inside the database call."""
    conn = sqlite3.connect(path)
    tables = {
        'domains': "CREATE TABLE domains (AlmaId TEXT, Domain TEXT, DomainHeb TEXT, "
                   "ParentDomain TEXT, ParentDomainHeb TEXT)",
        'catalog': "CREATE TABLE catalog (AlmaId TEXT, UnitCatalogRecId INTEGER, Title TEXT, "
                   "TitleHeb TEXT, AuthorText TEXT, CopyDate TEXT, CopyPlace TEXT, "
                   "TextualFrameHeb TEXT, TextualFrameEng TEXT, SourceName TEXT, SourceNameHeb TEXT, "
                   "NumFolio REAL, NumBifolio REAL, NumColumn TEXT, NumRow TEXT, "
                   "GenizahTitleOrgTitle TEXT, GenizahTitleEngTitle TEXT)",
        'catalog_running_titles': "CREATE TABLE catalog_running_titles (AlmaId TEXT, "
                                  "UnitCatalogRecId INTEGER, RunningTitle TEXT, Comment TEXT)",
        'catalog_sizes': "CREATE TABLE catalog_sizes (AlmaId TEXT, UnitCatalogRecId INTEGER, "
                         "SizeX_cm REAL, SizeY_cm REAL, InnerSizeX_cm REAL, InnerSizeY_cm REAL)",
        'catalog_fields': "CREATE TABLE catalog_fields (AlmaId TEXT, UnitCatalogRecId INTEGER, "
                          "FieldCategory TEXT, FieldValue TEXT, FieldValueHeb TEXT)",
        'catalog_free_desc': "CREATE TABLE catalog_free_desc (AlmaId TEXT, SignatureId INTEGER, "
                             "FreeDesc TEXT, SourceName TEXT, SourceNameHeb TEXT)",
        'catalog_full_texts': "CREATE TABLE catalog_full_texts (AlmaId TEXT, SignatureId INTEGER, "
                              "FullText TEXT)",
        'catalog_textual_frames': "CREATE TABLE catalog_textual_frames (AlmaId TEXT, "
                                  "UnitCatalogRecId INTEGER, TextualFrameHeb TEXT, TextualFrameEng TEXT)",
        'catalog_mentions': "CREATE TABLE catalog_mentions (AlmaId TEXT, UnitCatalogRecId INTEGER, "
                            "MentionType TEXT, Mention TEXT, MentionDesc TEXT)",
        'bibliography': "CREATE TABLE bibliography (AlmaId TEXT, RunningTitle TEXT, TitleYear TEXT, "
                        "TitleAcronym TEXT, MentionPage TEXT, FromPage TEXT, ToPage TEXT, Volume TEXT, "
                        "MentionType TEXT, TranscriptionType TEXT, TranslationType TEXT, ArticleName TEXT, "
                        "ArticleAuthorEng TEXT, ArticleAuthorHeb TEXT, CatalogAcronym TEXT)",
        'catalog_refs': "CREATE TABLE catalog_refs (AlmaId TEXT, CatAcronym TEXT, CatalogAuthor TEXT, "
                        "CatalogTitle TEXT, CatalogEntry TEXT, IsSource TEXT)",
        'meta': "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    }
    for name, ddl in tables.items():
        if name not in drop:
            conn.execute(ddl)
    rows = {
        'domains': [(SYS, 'Bible: Texts', 'מקרא', 'Bible: Texts and Translations', None)],
        'catalog': [
            (SYS, 682374, None, None, None, '-99', None, None, None,
             'CUL Genizah Research Unit (10/2015) Catalog', None, 1.0, None, None, '31', None, None),
            (SYS, 5818202, None, None, None, None, None, None, ' [$Bible$]: Psalms 44:5 - 47:7',
             'Davis II Catalog', None, 1.0, None, '1', '31', 'מקרא [טקסט]', 'Bible [Text]'),
            (SYS_DATED, 700, 'A letter', None, None, '1150', 'Fustat', None, None,
             'Dated Catalog', None, 1.0, None, None, None, None, None),
            (SYS_PLACEHOLDER, 800, 'Placeholder date', None, None, '-99', None, None, None,
             'Some Catalog', None, None, None, None, None, None, None),
        ],
        'catalog_running_titles': [(SYS, 5818202, 'Psalms 44:5-47:7', None)],
        'catalog_sizes': [(SYS, 5818202, 23.3, 17.3, None, None)],
        'catalog_fields': [
            (SYS, 5818202, 'FragmentMaterial', 'Vellum', 'קלף'),
            (SYS, 5818202, 'TypeOfVocalization', 'Babylonian', 'בבלי'),
            (SYS, 5818202, 'TypeOfScript', 'Hebrew', 'עברי'),
            (SYS, 5818202, 'GenizahLanguages', 'Hebrew', 'עברית'),
            (SYS, 5818202, 'FragmentStatus', 'Rubbed', None),
            (SYS, 5818202, 'FragmentMaterial', HOSTILE, None),
        ],
        'catalog_free_desc': [(SYS, 1, 'Simple Babylonian vocalisation.',
                               'CUL Genizah Research Unit (10/2015) Catalog', None)],
        'catalog_full_texts': [(SYS, 2, 'Vellum; 23.3cm. x 17.3cm.; 1 column; 31 lines.')],
        'catalog_textual_frames': [(SYS, 5818202, None, '[Bible]: Psalms 44:5 - 47:7')],
        'bibliography': [(SYS, 'Zeitschrift fur die alttestamentliche Wissenschaft', None, 'ZAW',
                          'plate 69', '113-137', None, '1928, 46', 'Discussion', None, None,
                          'Die hebraischen Bibelhandschriften aus Babylonien', 'Kahle, Paul', None, None)],
        'meta': [('version', '5.0.0')],
    }
    for name, values in rows.items():
        if name in drop:
            continue
        marks = ','.join('?' * len(values[0]))
        conn.executemany(f'INSERT INTO {name} VALUES ({marks})', values)
    conn.commit()
    conn.close()
    return str(path)


def make_pgp(path, *, drop=()):
    conn = sqlite3.connect(path)
    if 'documents' not in drop:
        conn.execute("CREATE TABLE documents (pgpid INTEGER PRIMARY KEY, shelfmark_combined TEXT, "
                     "document_type TEXT, tags TEXT, doc_date_original TEXT, doc_date_standard TEXT, "
                     "inferred_date_display TEXT, description TEXT, transcription TEXT, "
                     "transcription_source TEXT, pgp_url TEXT, doc_relation TEXT)")
        conn.execute("INSERT INTO documents VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                     (4321, 'T-S 12.123', 'Letter', json.dumps(['trade']), '5 Elul 1150',
                      '1150-08-01', None, 'A merchant writes about pepper.', 'THE TRANSCRIPTION TEXT',
                      'PGP', 'https://geniza.princeton.edu/en/documents/4321/', 'Digital Edition'))
    if 'document_fragments' not in drop:
        conn.execute("CREATE TABLE document_fragments (id INTEGER PRIMARY KEY, document_id INTEGER, "
                     "sys_id TEXT, shelfmark TEXT, sequence_order INTEGER, page_info TEXT)")
        conn.execute("INSERT INTO document_fragments VALUES (1, 4321, ?, 'T-S 12.123', 1, NULL)",
                     (SYS_DATED,))
    if 'document_sources' not in drop:
        conn.execute("CREATE TABLE document_sources (id INTEGER PRIMARY KEY, pgpid INTEGER, "
                     "source_scholar TEXT, doc_relation TEXT, language TEXT, content TEXT, "
                     "source_url TEXT, sequence_order INTEGER, sections TEXT)")
        conn.execute("INSERT INTO document_sources VALUES (1, 4321, 'S. D. Goitein', 'Digital Edition', "
                     "'Hebrew', 'EDITION TEXT', 'https://example.org/goitein', 1, NULL)")
        conn.execute("INSERT INTO document_sources VALUES (2, 4321, 'A. Translator', 'Digital Translation', "
                     "'English', 'TRANSLATION TEXT', NULL, 2, NULL)")
    conn.commit()
    conn.close()
    return str(path)


def make_nli(path, *, drop=()):
    conn = sqlite3.connect(path)
    if 'nli_images' not in drop:
        conn.execute("CREATE TABLE nli_images (NLI_AlmaId TEXT, FGPImageNumberId TEXT, FGPNumber TEXT, "
                     "ImageName TEXT, ImageSourceName TEXT, Shelfmark TEXT)")
        conn.executemany("INSERT INTO nli_images VALUES (?,?,?,?,?,?)", [
            (SYS, '490066', 'C90066', 'West_Coll_BIB_VI_26__L1F0B0S1', 'WJ_1', 'L-G Bib.VI.26'),
            (SYS, '490067', 'C90067', 'West_Coll_BIB_VI_26__L1F0B0S2', 'WJ_2', 'L-G Bib.VI.26'),
        ])
    # The other libraries' tables (shared/library_manifests.py): CUDL has the dated record.
    if 'cambridge_manifests' not in drop:
        conn.execute("CREATE TABLE cambridge_manifests (label TEXT NOT NULL, manifest_url TEXT NOT NULL, "
                     "normalized_shelfmark TEXT)")
        conn.execute("INSERT INTO cambridge_manifests VALUES ('MS-TS-00012-00123', "
                     "'http://cudl.lib.cam.ac.uk/iiif/MS-TS-00012-00123', 'ts12.123')")
    if 'jts_dpul' not in drop:
        conn.execute("CREATE TABLE jts_dpul (shelfmark TEXT PRIMARY KEY, ark_suffix TEXT NOT NULL, "
                     "manifest_url TEXT, dpul_url TEXT NOT NULL, thumbnail_url TEXT)")
    if 'manchester_luna' not in drop:
        conn.execute("CREATE TABLE manchester_luna (image_source_name TEXT PRIMARY KEY, "
                     "luna_id TEXT NOT NULL, url_size0 TEXT)")
    conn.commit()
    conn.close()
    return str(path)


# FGP's chooser rows for the dated record: an edition and a translation, each with its
# per-language credit (shared/fgp_service.py::pick_fgp_credit). They carry the provider's
# marks as the real rows do (shared/fgp_service.py::_row_to_fgp_source).
FGP_ROWS = {
    SYS_DATED: [
        {'id': 7, 'uid': 'fgp:7', 'source': 'fgp', 'is_fgp': True,
         'doc_relation': 'Edition', 'language': 'Judeo-Arabic', 'folio_label': '1r',
         'source_credit_en': 'Edited by FGP editor E.', 'source_credit_he': 'בעריכת העורך', 'content': 'FGP TEXT'},
        {'id': 8, 'uid': 'fgp:8', 'source': 'fgp', 'is_fgp': True,
         'doc_relation': 'Translation', 'language': 'Hebrew',
         'source_credit_en': 'Translated by FGP translator T.', 'content': 'FGP TRANSLATION TEXT'},
    ],
}


class FgpStub:
    """FGP's service, available, with the chooser rows of FGP_ROWS (no FGP database here)."""

    def is_available(self):
        return True

    def get_fgp_sources_for_fragment(self, sys_id, *, strict=False):
        return [dict(row) for row in FGP_ROWS.get(sys_id, [])]


# ---------------------------------------------------------------- the transcription pages (PR 3e)

SYS_VOLUMES = '990000000120205171'   # two volumes, each with its own page 1


def index_page(sys_id, volume, p_num, fl_number):
    """One browse-map entry as the index writes it: its locator is IE{n}_P{m}_FL{k}, as every
    one of the real map's 1,043,211 locators is (2026-11-27)."""
    uid = f'{volume}_P{p_num:06d}_FL{fl_number}'
    return {'p_num': p_num, 'uid': uid, 'full_header': f'{sys_id}_{uid}', 'ie_id': volume}


P1, P2 = PAGES[SYS][0]['uid'], PAGES[SYS][1]['uid']
D1 = 'IE700_P000001_FL701'
A1, A2, B1 = 'IE801_P000001_FL811', 'IE801_P000002_FL812', 'IE802_P000001_FL821'

PAGE_MAP = {
    SYS: PAGES[SYS],
    SYS_DATED: [index_page(SYS_DATED, 'IE700', 1, 701)],
    SYS_VOLUMES: [index_page(SYS_VOLUMES, 'IE801', 1, 811), index_page(SYS_VOLUMES, 'IE801', 2, 812),
                  index_page(SYS_VOLUMES, 'IE802', 1, 821)],
}
PAGE_CATALOGUE = {**CATALOGUE, SYS_VOLUMES: ('T-S NS 300.1', 'CUL', 'Two volumes', ['T-S NS 300.1'])}

# Shin, dagesh, shin dot, qamats: an order NFC would change. The page keeps it as it is.
UNNORMALIZED = 'שָּׁ'
LONG_TEXT = ' '.join(['מלה'] * 3000)   # 11,999 characters, past the plain pages' cut of 10,000
TEXTS = {
    P1: f'ויהיו בני\n{UNNORMALIZED} line two\n{HOSTILE} &amp; 1 < 2',
    P2: '',                                   # in the index, with no text
    D1: 'THE AUTOMATIC TEXT OF THE DATED LETTER',
    A1: 'VOLUME A, PAGE 1',
    A2: LONG_TEXT,
    B1: 'VOLUME B, PAGE 1',
}


def engine(pages=PAGE_MAP, texts=TEXTS):
    """The search engine's real page selection (``SearchEngine.get_browse_page_by_fl``) over
    *pages*, with *texts* as the index's texts. Install it with ``install_pages``."""
    from shared.search_engine import SearchEngine
    searcher = SearchEngine.__new__(SearchEngine)
    searcher._browse_map_cache = pages
    searcher._fl_id_index = None
    searcher.get_full_text_by_id = lambda uid: texts.get(uid, '')
    return searcher


def install_pages(monkeypatch, *, pages=PAGE_MAP, texts=TEXTS, loaded=True):
    """web.state with PAGE_CATALOGUE and ``engine``: the real web/services.py and search engine
    choose the page. The engine's class-wide map (another test may have loaded the real one)
    is set aside, so this one's is read."""
    from shared.search_engine import SearchEngine
    from web.state import state
    monkeypatch.setattr(SearchEngine, '_shared_browse_map', None)
    searcher = engine(pages, texts)
    monkeypatch.setattr(state, 'meta_mgr', manager(PAGE_CATALOGUE, loaded=loaded))
    monkeypatch.setattr(state, 'searcher', searcher)
    return searcher


def install_sidecars(monkeypatch, tmp_path, *, fjms_drop=(), pgp_drop=(), nli_drop=()):
    """Point the four sidecar singletons at fixture databases for one test."""
    import shared.document_service as pgp_mod
    import shared.fgp_service as fgp_mod
    import shared.fjms_service as fjms_mod
    import shared.nli_crossref_service as nli_mod
    fjms = fjms_mod.FjmsService(db_path=make_fjms(tmp_path / 'fjms.db', drop=fjms_drop), thread_safe=True)
    pgp = pgp_mod.PgpService(db_path=make_pgp(tmp_path / 'pgp.db', drop=pgp_drop), thread_safe=True)
    nli = nli_mod.NliCrossrefService(db_path=make_nli(tmp_path / 'nli.db', drop=nli_drop), thread_safe=True)
    monkeypatch.setattr(fjms_mod, '_default_service', fjms)
    monkeypatch.setattr(pgp_mod, '_default_service', pgp)
    monkeypatch.setattr(nli_mod, '_default_service', nli)
    monkeypatch.setattr(fgp_mod, '_default_service', FgpStub())
    monkeypatch.setenv('FGP_TRANSCRIPTIONS_ENABLED', '1')
    return SimpleNamespace(fjms=fjms, pgp=pgp, nli=nli)
