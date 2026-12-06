# -*- coding: utf-8 -*-
"""Desktop lists: adding an item that is already in another list keeps its note and tags.

A desktop item's note and tags belong to the item, shared by every list it is in
(``ListsManager.data['items'][item_id]``; the cloud sync compares them per row with what it
last agreed with the account, so a change here is sent like any ``update_item``). ``add_item``
took only the new list, ``fl_id`` and ``img`` when the item already existed, so importing a list
file (``import_list``), or adding with a note to a second list, dropped the note and tags of every
manuscript already in some other list -- while the tags still went into ``all_tags``, and the
tag filter offered tags no item carried.

Now an existing note is never replaced: the incoming one is kept only where the item has none.
Tags are merged as a union, and ``all_tags`` gains only tags some item carries.
"""
from __future__ import annotations

import os

import pytest

from shared import lists_manager as lm_mod


@pytest.fixture
def mgr(tmp_path, monkeypatch):
    class _Mgr(lm_mod.ListsManager):
        LISTS_FILE = os.path.join(str(tmp_path), "lists.pkl")

    m = _Mgr(None)
    monkeypatch.setattr(m, "save", lambda *a, **k: True)
    return m


def _second_list(m, name="Second"):
    return m.create_list(name)


def test_a_note_and_tags_reach_an_item_already_in_another_list(mgr):
    assert mgr.add_item("990001", list_id="default")
    second = _second_list(mgr)
    assert mgr.add_item("990001", list_id=second, note="a join with T-S 12.1", tags=["join"])
    item = mgr.data["items"]["990001"]
    assert set(item["lists"]) == {"default", second}
    assert item["note"] == "a join with T-S 12.1"
    assert item["tags"] == ["join"]


def test_an_existing_note_is_never_replaced(mgr):
    mgr.add_item("990001", list_id="default", note="mine")
    mgr.add_item("990001", list_id=_second_list(mgr), note="theirs")
    assert mgr.data["items"]["990001"]["note"] == "mine"


def test_tags_are_merged_as_a_union_in_order(mgr):
    mgr.add_item("990001", list_id="default", tags=["a", "b"])
    mgr.add_item("990001", list_id=_second_list(mgr), tags=["b", "c", "c"])
    assert mgr.data["items"]["990001"]["tags"] == ["a", "b", "c"]


def test_every_tag_offered_is_one_an_item_carries(mgr):
    mgr.add_item("990001", list_id="default")
    mgr.add_item("990001", list_id=_second_list(mgr), tags=["join"])
    carried = {t for it in mgr.data["items"].values() for t in it.get("tags", [])}
    assert set(mgr.get_all_tags()) <= carried
    assert "join" in mgr.get_all_tags()


def test_import_keeps_the_notes_and_tags_of_items_already_listed(mgr):
    mgr.add_item("990001", list_id="default")
    mgr.add_item("990002", list_id="default", note="kept", tags=["x"])
    data = {"list_name": "Imported", "items": [
        {"sys_id": "990001", "note": "from the file", "tags": ["t1"]},
        {"sys_id": "990002", "note": "other", "tags": ["t2"]},
        {"sys_id": "990003", "note": "new", "tags": ["t3"]},
    ]}
    list_id, imported, _ = mgr.import_list(data)
    assert imported == 3
    items = mgr.data["items"]
    assert (items["990001"]["note"], items["990001"]["tags"]) == ("from the file", ["t1"])
    assert (items["990002"]["note"], items["990002"]["tags"]) == ("kept", ["x", "t2"])
    assert (items["990003"]["note"], items["990003"]["tags"]) == ("new", ["t3"])
    assert all(list_id in items[s]["lists"] for s in ("990001", "990002", "990003"))


def test_adding_to_a_list_it_is_already_in_changes_nothing(mgr):
    mgr.add_item("990001", list_id="default", note="n", tags=["a"])
    before = dict(mgr.data["items"]["990001"])
    assert mgr.add_item("990001", list_id="default", note="other", tags=["b"]) is False
    assert mgr.data["items"]["990001"] == before
    assert "b" not in mgr.get_all_tags()
