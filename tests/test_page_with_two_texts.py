"""A page the index holds twice, once from each automatic transcription (V0.7 and V0.8): the page's text is
the newer one's, whichever the index gives first. The texts here are made up."""
from unittest.mock import patch

import pytest

from shared import search_engine
from tests.composition_phrase_fixture import build_engine, page

UID = "IE1_P1_FL1"
OLD = page(UID, "אבג דהו זחט", source="V0.7")
NEW = page(UID, "אבג דהו זחי", source="V0.8")
OTHER = page("IE1_P2_FL2", "יכל מנס עפצ", source="V0.8")


@pytest.mark.parametrize("docs", [[OLD, NEW, OTHER], [NEW, OLD, OTHER], [OTHER, OLD, OLD, NEW]])
def test_the_newer_text_is_the_pages_whichever_comes_first(tmp_path, docs):
    engine = build_engine(tmp_path, docs)
    assert engine.get_full_text_by_id(UID) == NEW["text"]
    assert set(_texts(engine)) == {OLD["text"], NEW["text"]}           # the index does hold both


def _texts(engine):
    return [doc["content"][0] for doc in (engine.searcher.doc(address) for _score, address in engine.searcher.search(
        engine.index.parse_query(f'unique_id:"{UID}"', ["unique_id"]), 8).hits)]


def test_the_older_text_stands_in_where_it_is_the_only_one(tmp_path):
    engine = build_engine(tmp_path, [OLD, OTHER])
    assert engine.get_full_text_by_id(UID) == OLD["text"]
    assert engine.get_full_text_by_id("IE9_P9_FL9") is None


def test_a_misbound_text_is_passed_over(tmp_path):
    engine = build_engine(tmp_path, [NEW, OLD])
    with patch.object(search_engine, "misbound_document", lambda doc: doc["source"][0] == "V0.8"):
        assert engine.get_full_text_by_id(UID) == OLD["text"]
    with patch.object(search_engine, "misbound_document", lambda doc: True):
        assert engine.get_full_text_by_id(UID) is None
