# -*- coding: utf-8 -*-
"""How many pages the volume lists of Browse say a volume has: as many as there are to go through.

The volume map counts the pages that had a transcription when it was made. MiDRASH-v0.8 ends at the 253rd
image of a volume, so a volume of 490 images whose further pages have another text said 253."""
from types import SimpleNamespace

import pytest

SID = "990000628290205171"
VOLUMES = [{"ie_id": "IE1", "suffix": 1, "page_count": 5, "transcription_pages": 3},
           {"ie_id": "IE2", "suffix": 2, "page_count": 4, "transcription_pages": 4},
           {"ie_id": "IE3", "suffix": 3, "page_count": 2}]


def _pages(ie, n):
    return [{"uid": f"{ie}_P{i:06d}_FL{ie[2:]}{i}", "p_num": i, "ie_id": ie,
             "full_header": f"{SID}_{ie}_P{i:06d}_FL{ie[2:]}{i}"} for i in range(1, n + 1)]


def _engine(page_map):
    from shared.search_engine import SearchEngine
    engine = SearchEngine.__new__(SearchEngine)
    engine._load_browse_map = lambda: page_map
    return engine


def test_a_volumes_pages_are_counted_from_the_page_map():
    engine = _engine({SID: _pages("IE1", 5) + _pages("IE2", 4)})
    assert engine.volume_page_counts(SID) == {"IE1": 5, "IE2": 4}
    assert engine.volume_page_counts("990000000000000000") == {} == _engine(None).volume_page_counts(SID)


def test_the_desktops_volume_list_says_as_many_as_the_page_list_has():
    pytest.importorskip("PyQt6.QtWidgets")
    from desktop import browse_toolbar
    from genizah_core import tr
    rows = []
    combo = SimpleNamespace(blockSignals=lambda _on: None, clear=rows.clear, setCurrentIndex=lambda _i: None,
                            setVisible=lambda _on: None, _fit=lambda: None,
                            add_volume=lambda name, detail, data: rows.append((detail, data)))
    gui = SimpleNamespace(combo_browse_volume=combo, btn_b_all=SimpleNamespace(isChecked=lambda: False),
                          current_browse_sid=SID, current_browse_volume_ie="IE1",
                          searcher=_engine({SID: _pages("IE1", 5) + _pages("IE2", 4)}))
    browse_toolbar.show_volumes(gui, VOLUMES)
    assert rows == [(f"5 {tr('pages')}", "IE1"), (f"4 {tr('pages')}", "IE2"), (f"2 {tr('pages')}", "IE3")]


@pytest.mark.parametrize("by", ["page", "fl"])
def test_the_websites_page_carries_them(monkeypatch, by):
    import genizah_core
    from web import services
    page = {**_pages("IE1", 5)[3], "text": "", "sys_id": SID, "total_pages": 5, "current_idx": 4, "volume_ie": "IE1"}
    engine = _engine({SID: _pages("IE1", 5) + _pages("IE2", 4)})
    engine.get_browse_page = lambda *_a, **_k: page
    engine.get_browse_page_by_fl = lambda *_a, **_k: page
    meta = SimpleNamespace(get_meta_for_id=lambda _sid: ("Ms. EVR II B 17", ""), get_library_for_id=lambda _sid: "RNL",
                           parse_full_id_components=lambda _header: {"fl_id": "FL14"})
    monkeypatch.setattr(services, "state", SimpleNamespace(searcher=engine, meta_mgr=meta, is_ready=lambda: True))
    monkeypatch.setattr(genizah_core, "get_volumes_for_sys_id", lambda _sid: VOLUMES)
    service = services.GenizahService()
    shown = service.get_browse_page(SID, p_num=4) if by == "page" else service.get_browse_page_by_fl("FL14")
    assert shown.volume_pages == {"IE1": 5, "IE2": 4} and shown.volume_count == 3
