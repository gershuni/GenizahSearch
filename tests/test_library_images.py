# -*- coding: utf-8 -*-
"""The holding library's own image of a page (shared/library_images.py), for where the National Library's does not
load: the right library, the right page, and none at all where the page cannot be told."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from shared import library_images as lib
from shared import nli_crossref_service as crossref

SID = "990000000010205171"


def _canvases(*names):
    return [{"url": f"https://h/{name}"} for name in names]


class _Crossref:
    def __init__(self, pages=2, manchester=(), jts=None):
        self.pages, self.manchester, self.jts = pages, list(manchester), jts

    def is_available(self):
        return True

    def get_images(self, _sid):
        return [{}] * self.pages

    def get_folio_images(self, _sid):
        return [{"folio_label": side, "image_source_name": f"MS_HEB_c_27_16{letter}.jpg"}
                for side, letter in (("1r", "a"), ("1v", "b"))]

    def get_manchester_canvases(self, _sid):
        return self.manchester

    def get_jts_urls_for_sys_id(self, _sid):
        return self.jts


@pytest.fixture
def catalogue(monkeypatch):
    """A record of no library that has images; a test gives it one."""
    asked = []
    meta = SimpleNamespace(
        asked=asked, nli_cache={}, csv_bank={SID: {"library_code": "CUL", "shelfmark": "T-S 1.1"}}, iiif=[],
        resolve_cambridge=lambda _sid, crossref_svc=None: {"status": "none"})

    def fetch(url):
        asked.append(url)
        return {"canvases": meta.iiif}
    meta.fetch_external_iiif_data = fetch

    def has(**what):
        monkeypatch.setattr(crossref, "get_nli_crossref_service", lambda **_k: _Crossref(**what))
    meta.has = has
    has()
    return meta


def test_cambridges_image_is_the_one_of_the_pages_leaf_and_side(catalogue, monkeypatch):
    catalogue.resolve_cambridge = lambda _sid, **_k: {"status": "match", "viewer_url": "https://cudl/MS-1"}
    catalogue.iiif = _canvases("cover", "1r", "1v")
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page",
                        lambda _sid, at, images: {"canvas_index": at + 1} if at + 1 < len(images) else {})
    assert lib.library_page_image(catalogue, SID, 2) == "https://h/1v/full/400,/0/default.jpg"
    assert lib.library_page_image(catalogue, SID, 1, 2000) == "https://h/1r/full/2000,/0/default.jpg"
    assert lib.library_page_image(catalogue, SID, 3) == ""
    assert catalogue.asked[0] == "https://cudl/MS-1"


def test_what_was_decided_with_the_records_details_is_what_counts(catalogue, monkeypatch):
    """It was decided with the National Library's own link, which is not known here."""
    from shared.cudl_identity import RESOLVER_REVISION
    catalogue.iiif = _canvases("1r")
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda _sid, at, _images: {"canvas_index": at})
    decided = {"status": "match", "viewer_url": "https://cudl/MS-2", "revision": RESOLVER_REVISION}
    catalogue.nli_cache = {SID: {"cambridge_resolution": decided}}
    assert lib.library_page_image(catalogue, SID, 1) and catalogue.asked == ["https://cudl/MS-2"]
    catalogue.nli_cache = {SID: {"cambridge_resolution": {**decided, "revision": RESOLVER_REVISION - 1}}}
    assert lib.library_page_image(catalogue, SID, 1) == ""          # an older decision: decided again


def test_a_cambridge_record_with_no_leaves_goes_by_the_pages_number(catalogue, monkeypatch):
    catalogue.resolve_cambridge = lambda _sid, **_k: {"status": "match", "viewer_url": "https://cudl/MS-1"}
    catalogue.iiif = _canvases("a", "b")
    monkeypatch.setattr(crossref, "resolve_cambridge_canvas_for_page", lambda *_a: {"canvas_index": None, "degraded": True})
    assert lib.library_page_image(catalogue, SID, 2).startswith("https://h/b/")
    assert lib.library_page_image(catalogue, SID, 3) == ""


@pytest.mark.parametrize("library", ["manchester", "jts"])
def test_a_list_with_an_image_missing_gives_none(catalogue, library):
    """There a page's place in it is another page's."""
    def of(*names):
        catalogue.iiif = _canvases(*names)
        catalogue.has(pages=2, **({"manchester": _canvases(*names)} if library == "manchester"
                                  else {"jts": {"manifest_url": "https://jts/m"}}))
    of("a", "b")
    assert lib.library_page_image(catalogue, SID, 2).startswith("https://h/b/")
    of("b")
    assert lib.library_page_image(catalogue, SID, 1) == ""


def test_oxfords_is_the_leaf_of_the_shelfmark_and_never_of_its_part(catalogue, monkeypatch):
    """The Bodleian's list is of the whole part: its first image is not this leaf's."""
    site = "https://hebrew.bodleian.ox.ac.uk/fragments"
    catalogue.csv_bank[SID] = {"library_code": "Oxford", "shelfmark": "Ms. heb. c. 27.16"}
    catalogue.codico_mgr = SimpleNamespace(get_part_for_folio=lambda _sid: "part", get_part_metadata=lambda _part: {"images": [
        {"label": f"{leaf}{side}", "full_url": f"{site}/full/MS_HEB_c_27_{leaf}{side}.jpg"} for leaf in (1, 16) for side in "ab"]})
    assert lib.library_page_image(catalogue, SID, 2) == f"{site}/thumbs/MS_HEB_c_27_16b.jpg"
    assert lib.library_page_image(catalogue, SID, 1, 2000) == f"{site}/full/MS_HEB_c_27_16a.jpg"
    assert catalogue.asked == []


def test_a_records_pages_are_its_own(monkeypatch):
    """A two-page leaf of a part of twenty images had twenty pages, and one with a cover had a third."""
    monkeypatch.setattr(lib, "_crossref", lambda: SimpleNamespace(get_folio_images=lambda _sid: [{}, {}]))
    images = [{}] * 3
    assert [lib.page_count(SID, images, whose) for whose in ("oxford", "cambridge", "jts", "nli", None)] == [2, 2, 3, 3, 3]
    for unknown in (SimpleNamespace(get_folio_images=lambda _sid: []), None):
        monkeypatch.setattr(lib, "_crossref", lambda service=unknown: service)
        assert [lib.page_count(SID, images, whose) for whose in ("oxford", "cambridge")] == [1, 3]


def test_a_record_of_a_library_without_images_and_a_failure_give_none(catalogue):
    assert lib.library_page_image(catalogue, SID, 1) == ""
    assert lib.library_page_image(None, SID, 1) == "" and lib.library_page_image(catalogue, "", 1) == ""

    def fails(*_a, **_k):
        raise OSError("no network")
    catalogue.resolve_cambridge = fails
    assert lib.library_page_image(catalogue, SID, 1) == ""
