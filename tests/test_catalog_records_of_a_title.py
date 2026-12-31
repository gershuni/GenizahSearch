# -*- coding: utf-8 -*-
"""The website's catalogue records of a manuscript whose record has only a title, or only a script.

Its button counted such a record and the window it opens said that there was no catalogue data; the plain record page
gave its title without whose it is. Both read ``FjmsService.get_catalog_detail`` (tests/test_fjms_service.py).
"""
from __future__ import annotations

import asyncio
import sqlite3
from types import SimpleNamespace

import pytest
from nicegui import Client, core, ui
from nicegui.testing.general import prepare_simulation

from shared.fjms_service import FjmsService
from tests.test_fjms_service import test_db  # noqa: F401 - the fixture
from web import record_page
from web.components import catalog_dialog

SYS = "990777"


@pytest.fixture
def fjms(test_db):  # noqa: F811 - the fixture
    conn = sqlite3.connect(str(test_db))
    conn.executemany("INSERT INTO catalog (AlmaId, UnitCatalogRecId, SourceName) VALUES (?, ?, ?)",
                     [(SYS, 900, "Brody Catalog"), (SYS, 901, "Goitein Catalog"), (SYS, 903, "Danzig Catalog"), ("990778", 902, "Nothing Said")])
    conn.execute("INSERT INTO catalog_running_titles VALUES (?, 900, 'Letter to a judge', NULL)", (SYS,))
    conn.execute("INSERT INTO catalog_fields VALUES (?, 901, 'TypeOfScript', 'Square', 'מרובע')", (SYS,))
    conn.execute("INSERT INTO catalog_mentions VALUES (?, 903, 'Personalities', 'Saadia Gaon', NULL)", (SYS,))
    conn.execute("INSERT INTO catalog_textual_frames VALUES (?, 901, 'שטר עדות', NULL)", (SYS,))
    conn.commit()
    conn.close()
    service = FjmsService(str(test_db))
    yield service
    service.close()


def _window(service, sys_id):
    """The texts of the window, as they are drawn."""
    prepare_simulation()
    said: list = []

    async def run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f"/_catalog_records_{sys_id}")) as client:
            catalog_dialog.show_catalog_dialog(sys_id, "T-S 1.1", service)
        said.extend(one.text for one in client.elements.values() if isinstance(one, ui.label))
    asyncio.run(run())
    return said


def test_the_window_shows_what_its_button_counted(fjms, monkeypatch):
    monkeypatch.setattr(catalog_dialog, "get_language", lambda: "en")
    monkeypatch.setattr(catalog_dialog, "tr", lambda text: text)
    both = {"he2en": {"שטר עדות": ("Bill of Testimony", "he2en")}, None: {"שטר עדות": ("into Hebrew", "en2he")}}
    monkeypatch.setattr("shared.translation_service.TranslationService", lambda **_kw: SimpleNamespace(
        fjms_available=lambda: True, close=lambda: None, get_fjms_translations_batch=lambda *_a, **_k: {},
        get_fjms_translations_by_text=lambda _name, ids, direction=None: {ids[0]: both[direction]}))
    assert len(fjms.get_source_names(SYS)) == fjms.get_catalog_source_counts([SYS])[SYS] == 3
    said = _window(fjms, SYS)
    for text in ("Brody Catalog", "Letter to a judge", "Goitein Catalog", "Square", "Danzig Catalog", "Saadia Gaon", "Bill of Testimony"):
        assert text in said, (text, said)
    assert "No catalog data available" not in said
    assert "No catalog data available" in _window(fjms, "990778")        # a record that says nothing at all


def test_the_plain_page_says_whose_the_title_is(fjms):
    page = record_page._catalogue_html(SimpleNamespace(read=True, value=fjms.get_catalog_detail(SYS)))
    assert "Record from: Brody Catalog" in page and "Letter to a judge" in page
    assert "Record from: Danzig Catalog" in page and "Saadia Gaon" in page
    assert "its source is not named" not in page and "No details in this record" not in page and "Square" in page
