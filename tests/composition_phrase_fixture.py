"""A tiny main index (and My Library index) for the chunk method of Composition Search,
written document by document so each test decides what ranks where. Not a test module;
the tests import it.

``build_engine(root, docs, local_docs=())`` writes the documents in the order given (among
equal scores Tantivy returns the earlier first), with one writer thread, so every run sees
the same ranking. A document is a dict: ``uid``, ``text``, and optionally ``sid``,
``source`` (V0.8), ``scope`` (page) and ``boundaries``. ``aggregate(...)`` builds a
whole-manuscript or part document from pages, with the boundaries the real indexer writes.
"""
import hashlib
import json
import os
from unittest.mock import patch

import tantivy

from shared.config import Config
from shared.indexer import Indexer
from shared.local_indexer import build_local_schema
from shared.search_engine import SearchEngine
from shared.search_tokenizer import register_search_tokenizers
from shared.text_normalize import strip_search_diacritics
from shared.variants import VariantManager


def _schema():
    b = tantivy.SchemaBuilder()
    b.add_text_field("unique_id", stored=True)
    b.add_text_field("content", stored=True, tokenizer_name="hebword")
    for f in ("content_head", "content_tail", "line_starts", "line_ends"):
        b.add_text_field(f, stored=False, tokenizer_name="whitespace")
    b.add_text_field("content_search", stored=False, tokenizer_name="hebword")
    for f in ("source", "full_header", "shelfmark", "scope", "boundaries"):
        b.add_text_field(f, stored=True)
    return b.build()


class Meta:
    def get_display_data(self, header, source):
        return {"shelfmark": header, "title": "", "img": "1", "source": source,
                "id": header.split()[-1], "library_code": ""}

    def parse_full_id_components(self, header):
        return {"sys_id": None, "ie_id": None, "p_num": None, "fl_id": None}


def page(uid, text, sid="99000001", source="V0.8"):
    return {"uid": uid, "text": text, "sid": sid, "source": source}


def aggregate(uid, scope, pages, sid="99000001", source="V0.8"):
    """A whole-manuscript (``scope`` system) or part document of ``pages`` ((uid, text)
    pairs), joined by line breaks, its boundaries as the indexer writes them."""
    parts, bounds, cursor = [], [], 0
    for n, (puid, text) in enumerate(pages):
        start = cursor
        parts.append(text)
        cursor += len(text)
        if n != len(pages) - 1:
            parts.append("\n")
            cursor += 1
        bounds.append({"uid": puid, "p_num": str(n + 1), "full_header": f"IE_{puid} {sid}",
                       "source": source, "sys_id": sid, "start": start, "end": cursor})
    return {"uid": uid, "text": "".join(parts), "sid": sid, "source": source, "scope": scope,
            "boundaries": json.dumps(bounds, ensure_ascii=False)}


def _write(index, docs, local=False):
    register_search_tokenizers(index)
    w = index.writer(heap_size=50_000_000, num_threads=1)
    for d in docs:
        text = d["text"]
        fields = dict(unique_id=d["uid"], content=text, content_search=strip_search_diacritics(text),
                      source=d.get("source", "V0.8"),
                      full_header=d.get("header") or f"IE_{d['uid']} {d.get('sid', '99000001')}",
                      shelfmark=d["uid"], scope=d.get("scope", "page"), boundaries=d.get("boundaries", ""),
                      **Indexer._extract_position_fields(text))
        if local:
            fields.update(scan_run_id="run", chunk_locator="")
        w.add_document(tantivy.Document(**fields))
    w.commit()
    w.wait_merging_threads()


def build_engine(root, docs, local_docs=(), browse=None):
    """A SearchEngine over ``docs`` (the main index under ``root``) and, when given,
    ``local_docs`` as its My Library index. ``browse``: {sys_id: [page uids]} for a
    search within manuscripts."""
    db = os.path.join(str(root), "tantivy_db")
    os.makedirs(db)
    _write(tantivy.Index(_schema(), path=db), docs)
    with patch.object(Config, "INDEX_DIR", str(root)):
        eng = SearchEngine(Meta(), VariantManager(), worker_mode=True, open_local=False)
    browse = browse or {}
    browse_map = {sid: [{"uid": u} for u in uids] for sid, uids in browse.items()}
    eng._load_browse_map = lambda: browse_map       # never the class-level real map
    if local_docs:
        ldb = os.path.join(str(root), "local_db")
        os.makedirs(ldb)
        lidx = tantivy.Index(build_local_schema(), path=ldb)
        _write(lidx, local_docs, local=True)
        lidx = tantivy.Index.open(ldb)
        register_search_tokenizers(lidx)
        eng.local_index = lidx
        eng.local_searcher = lidx.searcher()
        eng._local_has_content_search = True
    return eng


def normalised(result):
    """A composition result as canonical JSON text (sets sorted, tuples as lists). A row's
    highlight pattern, which runs to megabytes at the maximum variant level, is kept as the
    SHA-256 of its characters in sorted order: its alternatives (the chunks' patterns, and a
    word's spellings within one) come from sets, in an order that changes with the
    interpreter's hash seed, while the characters do not."""
    def default(o):
        if isinstance(o, (set, frozenset)):
            return sorted(o, key=str)
        raise TypeError(type(o))
    rows = []
    for key in ("main", "filtered"):
        for row in result.get(key) or []:
            if isinstance(row.get("highlight_pattern"), str):
                rows.append(row)
    saved = [(row, row["highlight_pattern"]) for row in rows]
    try:
        for row, pattern in saved:
            row["highlight_pattern"] = hashlib.sha256("".join(sorted(pattern)).encode("utf-8")).hexdigest()
        return json.dumps(result, ensure_ascii=False, sort_keys=True, default=default)
    finally:
        for row, pattern in saved:
            row["highlight_pattern"] = pattern


# --- The corpus the switch-off golden file was recorded on -------------------------

TEXT_LONG = "אמר רבי שמעון בן יוחאי ברוך אתה יי אלהינו מלך העולם"
TEXT_PAIR = "אהרן כהן גדול בישראל"
TEXTS = {"long": TEXT_LONG, "pair": TEXT_PAIR}
RESTRICT_SID = "99000077"


def golden_docs():
    docs = []
    # Pages holding the words often but never in order: they outrank the phrase pages.
    for n in range(55):
        docs.append(page(f"dec{n}", "ברוך ברוך זה אתה אתה הוא מלך מלך יי יי העולם העולם רבי רבי "
                                    "שמעון שמעון אמר אמר כהן כהן אהרן אהרן גדול בישראל",
                         sid=f"9910{n:04d}"))
    docs += [
        page("ph1", "פתח ברוך אתה יי אלהינו מלך העולם סוף", sid="99000011"),
        page("var1", "ואמר אמר רבי שמעאן בן יוחאי", sid="99000012"),
        page("brk1", "אהרן [ ] [ ] כהן גדול בישראל", sid="99000013"),
        page("fz1", "ארירן כהן גדול בישראל", sid="99000014"),
        page("cp1", "אמר רבי שמעון בן יוחאי", sid="99000015"),
        page("cp1", "אמר רבי שמעון בן יוחאי", sid="99000015", source="V0.7"),
        page("rs1", "אמר רבי שמעון בן יוחאי", sid=RESTRICT_SID),
        page("pa", "תחלת הדף אמר רבי", sid="99000016"),
        page("pb", "שמעון בן יוחאי סוף", sid="99000016"),
        aggregate("sys:99000016", "system", [("pa", "תחלת הדף אמר רבי"), ("pb", "שמעון בן יוחאי סוף")],
                  sid="99000016"),
        aggregate("part:1", "part", [("pa", "תחלת הדף אמר רבי"), ("pb", "שמעון בן יוחאי סוף")],
                  sid="99000016"),
    ]
    return docs


def golden_local_docs():
    return [
        page("loc1", "פתח אמר רבי שמעון בן יוחאי ברוך אתה", sid="97000001"),
        page("loc2", "אהרן הוא כהן ולא גדול", sid="97000002"),
    ]


GOLDEN_BROWSE = {RESTRICT_SID: ["rs1"], "99000011": ["ph1"]}
