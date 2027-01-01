# -*- coding: utf-8 -*-
"""On the website, a page of a later volume has its own volume's image: on the Reading Desk (web/pages/browse_desk_images.py)
and in Quick View (web/pages/search_results.py). Each volume's pages are numbered from 1, and each has its own list."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from shared import browse_map_utils
from web.pages import browse_desk_images as di
from web.pages import search_results as sr
from web.pages.search_results import quick_view_img_html

SID = "990000905200205171"
VOLUMES = [{"ie_id": "IE1", "suffix": 1}, {"ie_id": "IE2", "suffix": 2}]


@pytest.fixture(autouse=True)
def _volumes(monkeypatch):
    monkeypatch.setattr(browse_map_utils._load_ie_volume_map, "_cache", {SID: {"volumes": VOLUMES}}, raising=False)


def _page(volume, n):
    return SimpleNamespace(p_num=n, full_header=f"{SID}_IE{volume}_P00000{n}_FL{volume}{n}", text="")


def test_the_desk_asks_for_each_page_by_its_volume():
    pages = [_page(1, 1), _page(1, 2), _page(2, 1)]
    images = di.desk_images([{"sys_id": SID, "shelfmark": "Ms. 1", "pages": pages}])
    base = f"/api/nli_image_by_sysid/{SID}?page="
    assert [i["url"] for i in images] == [f"{base}0", f"{base}1", f"{base}0&suffix=2"]
    assert len({i["key"] for i in images}) == 3 and [i["page_at"] for i in images] == [0, 1, 2]
    shown = di.shown_image(images, {di.KEY_IMAGE_SHOWN: images[2]["key"]})
    assert shown["page_at"] == 2 and di.thumbnail_url(shown) == f"{base}0&suffix=2&width=240"


def test_a_manuscript_of_one_volume_is_asked_for_as_before(monkeypatch):
    monkeypatch.setattr(browse_map_utils._load_ie_volume_map, "_cache", {}, raising=False)
    images = di.desk_images([{"sys_id": SID, "shelfmark": "Ms. 1", "pages": [_page(2, 1), _page(2, 3)]},
                             {"sys_id": "990000000000000171", "shelfmark": "Ms. 2", "pages": []}])
    assert [i["url"].split("?")[1] for i in images] == ["page=0", "page=2", "page=0", "page=1"]
    assert images[1]["key"] == f"{SID}:2" and images[1]["page_at"] == 1


def test_one_page_of_a_later_volume_is_asked_for_by_its_volume():
    [image] = di.desk_images([{"sys_id": SID, "shelfmark": "Ms. 1", "pages": [_page(2, 1)]}])
    assert image["url"].endswith("?page=0&suffix=2")


def test_an_oxford_page_of_a_later_volume_is_a_later_leaf():
    images = di.desk_images([{"sys_id": SID, "shelfmark": "MS. Heb. d.50/19", "pages": [_page(1, 1), _page(1, 2), _page(2, 1)]},
                             {"sys_id": SID, "shelfmark": "Bodl. MS. Heb. d.50/19", "pages": [_page(2, 2)]}], lambda _sid: "Oxford")
    assert [i["url"].rsplit("_", 1)[1].split(".")[0] for i in images] == ["19a", "19b", "20a", "20b"]


@pytest.mark.parametrize("header, page, suffix, ie", [
    ("IE1", ("IE2", 2), 2, "IE2"), (None, ("IE2", 2), 2, "IE2"), ("IE2", None, 2, "IE2"), ("IE2", (None, 1), 2, "IE2"), (None, None, 1, None)])
def test_quick_view_goes_by_the_pages_volume_and_without_it_by_the_results(monkeypatch, header, page, suffix, ie):
    """A result of the catalogue names no volume, and its pages go on from one to the next."""
    monkeypatch.setattr(sr, "state", SimpleNamespace(meta_mgr=SimpleNamespace(
        parse_full_id_components=lambda _header: {"ie_id": header, "fl_id": None})))
    result = {"display": {"id": SID, "shelfmark": "Ms. 1"}, **({"raw_header": header} if header else {})}
    page = page and SimpleNamespace(volume_ie=page[0], volume_suffix=page[1], is_oxford=False, fl_id=None)
    _index, asked, volume = sr._quick_view_image_inputs(result, page, 1)
    assert (asked["volume_suffix"], volume) == (suffix, ie)


def test_the_result_names_the_volume_where_its_page_could_not_be_read():
    html = quick_view_img_html("/api/x", SID, 0, is_oxford=False, page=None, volume_suffix=2)
    assert 'data-volume-suffix="2"' in html and html.count("data-volume-suffix") == 1


def test_unplaced_image_can_be_measured_by_hand_without_guessing_its_size(monkeypatch):
    from web.components import image_scale

    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    html = quick_view_img_html("/api/x", SID, 0, is_oxford=False, page=None, volume_suffix=2)
    assert 'data-scale-page="unplaced"' in html
    assert image_scale.payload(None, None) == {'page': 'unplaced', 'size': None}


@pytest.mark.parametrize("volume", [1, 2, None])
def test_quick_views_image_says_its_volume(volume):
    page = SimpleNamespace(volume_suffix=volume, is_oxford=False)
    html = quick_view_img_html("/api/x", SID, 0, is_oxford=False, page=page)
    assert f'data-volume-suffix="{volume or 1}"' in html and html.count("data-volume-suffix") == 1
