"""A parallel's Browse links open the page that matched, not page 1 of the manuscript.

Reported by a user: a parallel in a 17-page manuscript opened at page 1, with nothing saying
which page held the text. The result carries its page in ``raw_header``; the Search cards already
used it (``web/pages/search_results.py::page_browse_url``), the Parallels cards did not.
"""
from __future__ import annotations

import ast
import os
from urllib.parse import parse_qs, urlparse

import pytest

os.environ.setdefault("GENIZAH_STORAGE_SECRET", "x" * 40)

from shared.metadata_manager import MetadataManager  # noqa: E402
from web.pages import parallels  # noqa: E402
from web.pages.search_results import page_browse_url  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SYS_ID = "990051620920205171"
HEADER = f"{SYS_ID}_IE7_P12_FL345"


@pytest.fixture
def meta_mgr():
    # parse_full_id_components reads only its argument; no catalogue needs loading.
    return MetadataManager.__new__(MetadataManager)


def _query(url):
    parsed = urlparse(url)
    assert parsed.path == "/browse"
    return {k: v[0] for k, v in parse_qs(parsed.query).items()}


def test_page_browse_url_carries_the_page_and_the_matched_words(meta_mgr):
    item = {"raw_header": HEADER, "text": "כי סליק *רבי אלעזר* אשכחיה"}
    q = _query(page_browse_url(SYS_ID, item, meta_mgr, item["text"]))
    assert q["sys_id"] == SYS_ID
    assert q["fl_id"] == "345"
    assert q["volume_ie"] == "IE7"
    assert q["page"] == "12"
    assert q["highlight"] == "רבי אלעזר"


def test_without_a_page_it_is_the_bare_manuscript(meta_mgr):
    assert page_browse_url(SYS_ID, {}, meta_mgr) == f"/browse?sys_id={SYS_ID}"


def test_parallels_match_url_uses_the_items_page(meta_mgr, monkeypatch):
    monkeypatch.setattr(parallels.state, "meta_mgr", meta_mgr, raising=False)
    q = _query(parallels._match_url({"raw_header": HEADER, "text": "*x*"}, SYS_ID))
    assert q["page"] == "12" and q["fl_id"] == "345"


def test_no_parallels_result_link_is_a_bare_sys_id():
    """Every Browse link built for a parallel result goes through ``_match_url``. The witness
    list (the user's own source manuscripts, not results) may still open the whole manuscript."""
    path = os.path.join(REPO, "web", "pages", "parallels.py")
    with open(path, encoding="utf-8") as fh:
        source = fh.read()
    bare = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.JoinedStr):
            text = ast.unparse(node)
            if "/browse?sys_id=" in text and "entry[" not in text:
                bare.append((node.lineno, text))
    assert not bare, f"bare /browse?sys_id= links in parallels.py: {bare}"
