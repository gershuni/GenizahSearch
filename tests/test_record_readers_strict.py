# -*- coding: utf-8 -*-
"""The readers the plain record page uses have a strict form (AI traffic PR 3a, second Codex F1).

Each one caught every error and answered empty, so an empty answer could not be told from a
failed read, and "no date" would have been read into a failure. ``strict=True`` raises
instead; the default stays as it was for every other caller. The failure is made inside the
database call: the table is missing, so the query raises sqlite3.OperationalError.
"""
from __future__ import annotations

import sqlite3

import pytest

from tests import record_page_fixture as fx

FJMS_CHILDREN = ('catalog_running_titles', 'catalog_sizes', 'catalog_fields', 'catalog_free_desc',
                 'catalog_full_texts', 'catalog_textual_frames', 'catalog_mentions')


def _fjms(tmp_path, drop=()):
    from shared.fjms_service import FjmsService
    return FjmsService(db_path=fx.make_fjms(tmp_path / 'fjms.db', drop=drop), thread_safe=False)


@pytest.mark.parametrize('method, table', [
    ('get_domains', 'domains'),
    ('get_catalog_records', 'catalog'),
    ('get_bibliography', 'bibliography'),
    ('get_catalog_refs', 'catalog_refs'),
])
def test_fjms_list_readers(tmp_path, method, table):
    service = _fjms(tmp_path, drop=(table,))
    assert getattr(service, method)(fx.SYS) == []                 # the default, unchanged
    with pytest.raises(sqlite3.OperationalError):
        getattr(service, method)(fx.SYS, strict=True)
    (tmp_path / 'whole').mkdir()
    whole = _fjms(tmp_path / 'whole')
    assert getattr(whole, method)(fx.SYS, strict=True) == getattr(whole, method)(fx.SYS)


def test_the_catalogue_detail_raises_when_its_records_cannot_be_read(tmp_path):
    service = _fjms(tmp_path, drop=('catalog',))
    assert service.get_catalog_detail(fx.SYS)['records'] == []
    with pytest.raises(sqlite3.OperationalError):
        service.get_catalog_detail(fx.SYS, strict=True)


@pytest.mark.parametrize('table', ('catalog',) + FJMS_CHILDREN)
def test_the_catalogue_detail_raises_on_any_failed_read(tmp_path, table):
    """The read is refused inside the database (SQLite's authorizer denies the table)."""
    service = _fjms(tmp_path)
    service._conn.set_authorizer(
        lambda action, arg1, arg2, db, source: sqlite3.SQLITE_DENY if arg1 == table else sqlite3.SQLITE_OK)
    lenient = service.get_catalog_detail(fx.SYS)
    assert isinstance(lenient, dict) and set(lenient) >= {'records', 'fields', 'sizes'}
    with pytest.raises(sqlite3.DatabaseError):
        service.get_catalog_detail(fx.SYS, strict=True)


@pytest.mark.parametrize('table', FJMS_CHILDREN)
def test_a_child_table_the_sidecar_does_not_have_is_its_schema_not_a_failure(tmp_path, table):
    service = _fjms(tmp_path, drop=(table,))
    assert service.get_catalog_detail(fx.SYS, strict=True) == service.get_catalog_detail(fx.SYS)
    assert service.get_catalog_detail(fx.SYS, strict=True)['records']


def test_the_production_sizes_table_has_no_record_ids_and_is_not_a_failure(tmp_path):
    """fjms_enrichment.db 5.1.0 keys catalog_sizes by shelfmark (measured 2026-11-27), so the
    detail's sizes query has no UnitCatalogRecId to read; the record must still be read."""
    path = fx.make_fjms(tmp_path / 'prod.db', drop=('catalog_sizes',))
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE catalog_sizes (AlmaId TEXT, Shelfmark TEXT, SizeX_cm REAL, SizeY_cm REAL, "
                 "InnerSizeX_cm REAL, InnerSizeY_cm REAL, SizeUnit TEXT, Measurement_Scope TEXT, "
                 "Flag_WH_Swap TEXT, Flag_Unit_Error TEXT)")
    conn.execute("INSERT INTO catalog_sizes VALUES (?, 'L-G Bib.VII.37', 22.7, 28.5, NULL, NULL, 'cm', NULL, NULL, NULL)",
                 (fx.SYS,))
    conn.commit()
    conn.close()
    from shared.fjms_service import FjmsService
    detail = FjmsService(db_path=path, thread_safe=False).get_catalog_detail(fx.SYS, strict=True)
    assert detail['sizes'] == {} and detail['records']


def test_the_catalogue_detail_keeps_its_fallback_for_an_older_free_description_table(tmp_path):
    """An older sidecar has no SourceName columns there: that is the fallback query's case,
    not a failure, so the strict form still reads the descriptions."""
    path = fx.make_fjms(tmp_path / 'old.db', drop=('catalog_free_desc',))
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE catalog_free_desc (AlmaId TEXT, SignatureId INTEGER, FreeDesc TEXT)")
    conn.execute("INSERT INTO catalog_free_desc VALUES (?, 1, 'An older description.')", (fx.SYS,))
    conn.commit()
    conn.close()
    from shared.fjms_service import FjmsService
    detail = FjmsService(db_path=path, thread_safe=False).get_catalog_detail(fx.SYS, strict=True)
    assert [d['text'] for d in detail['free_descriptions']] == ['An older description.']


def test_a_failed_read_of_the_description_sources_is_not_taken_for_an_older_sidecar(tmp_path):
    """Only a schema gap sends the descriptions to the older query, which has no source
    names: any other failure of the first query raises under strict, or the page would show
    the descriptions with their sources erased (fourth review on PR #164)."""
    service = _fjms(tmp_path)
    service._conn.set_authorizer(
        lambda action, table, column, db, source: sqlite3.SQLITE_DENY
        if (table, column) == ('catalog_free_desc', 'SourceName') else sqlite3.SQLITE_OK)
    lenient = service.get_catalog_detail(fx.SYS)
    assert lenient['free_descriptions'] and lenient['free_descriptions'][0]['source_name'] is None
    with pytest.raises(sqlite3.DatabaseError):
        service.get_catalog_detail(fx.SYS, strict=True)


def test_the_strict_detail_answers_as_the_default_when_nothing_fails(tmp_path):
    service = _fjms(tmp_path)
    assert service.get_catalog_detail(fx.SYS, strict=True) == service.get_catalog_detail(fx.SYS)


@pytest.mark.parametrize('table', ['document_fragments', 'documents'])
def test_the_pgp_document_reader(tmp_path, table):
    from shared.document_service import PgpService
    service = PgpService(db_path=fx.make_pgp(tmp_path / 'pgp.db', drop=(table,)), thread_safe=False)
    assert service.get_document_for_fragment(fx.SYS_DATED) is None
    with pytest.raises(sqlite3.OperationalError):
        service.get_document_for_fragment(fx.SYS_DATED, strict=True)
    whole = PgpService(db_path=fx.make_pgp(tmp_path / 'whole.db'), thread_safe=False)
    assert whole.get_document_for_fragment(fx.SYS_DATED, strict=True)['pgpid'] == 4321
    assert whole.get_document_for_fragment(fx.SYS, strict=True) is None   # none: not a failure


def test_the_pgp_address_lookup(tmp_path):
    from shared.document_service import PgpService
    service = PgpService(db_path=fx.make_pgp(tmp_path / 'pgp.db', drop=('documents',)), thread_safe=False)
    assert service.get_pgp_urls_for_pgpids([4321]) == {}
    with pytest.raises(sqlite3.OperationalError):
        service.get_pgp_urls_for_pgpids([4321], strict=True)
    whole = PgpService(db_path=fx.make_pgp(tmp_path / 'whole.db'), thread_safe=False)
    assert whole.get_pgp_urls_for_pgpids([4321], strict=True) == {
        4321: 'https://geniza.princeton.edu/en/documents/4321/'}


@pytest.mark.parametrize('method', ['get_images', 'get_folio_images'])
def test_the_image_list_readers(tmp_path, method):
    from shared.nli_crossref_service import NliCrossrefService
    service = NliCrossrefService(db_path=fx.make_nli(tmp_path / 'nli.db', drop=('nli_images',)))
    assert getattr(service, method)(fx.SYS) == []
    with pytest.raises(sqlite3.OperationalError):
        getattr(service, method)(fx.SYS, strict=True)
    whole = NliCrossrefService(db_path=fx.make_nli(tmp_path / 'whole.db'))
    assert len(getattr(whole, method)(fx.SYS, strict=True)) == 2


@pytest.mark.parametrize('section, table', [
    ('fjms_catalog', 'catalog'),
    ('fjms_bibliography', 'bibliography'),
    ('fjms_catalog_refs', 'catalog_refs'),
])
def test_load_section_passes_strict_on_to_fjms(monkeypatch, tmp_path, section, table):
    from shared.manuscript_details import load_section
    fx.install_sidecars(monkeypatch, tmp_path, fjms_drop=(table,))
    rows, availability = load_section(fx.SYS, section)
    assert availability == 'local_records'
    with pytest.raises(sqlite3.OperationalError):
        load_section(fx.SYS, section, strict=True)


def test_load_section_passes_strict_on_to_the_edition_sources(monkeypatch, tmp_path):
    import shared.fgp_service as fgp_mod
    from shared.manuscript_details import load_section
    fx.install_sidecars(monkeypatch, tmp_path, pgp_drop=('document_sources',))
    assert load_section(fx.SYS_DATED, 'pgp_sources') == ([], 'local_records')
    with pytest.raises(sqlite3.OperationalError):
        load_section(fx.SYS_DATED, 'pgp_sources', strict=True)
    asked = []

    class Fgp(fx.FgpStub):
        def get_fgp_sources_for_fragment(self, sys_id, *, strict=False):
            asked.append(strict)
            return []

    monkeypatch.setattr(fgp_mod, '_default_service', Fgp())
    load_section(fx.SYS, 'fgp_sources', strict=True)
    load_section(fx.SYS, 'fgp_sources')
    assert asked == [True, False]
