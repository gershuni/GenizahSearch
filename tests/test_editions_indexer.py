# -*- coding: utf-8 -*-
"""The editions index builder (shared/editions_indexer.py) and its gate
(scripts/verify_editions_index.py), on small sidecars built here -- never the real ones."""
import json
import os
import pickle
import re
import sqlite3
import sys

import pytest

tantivy = pytest.importorskip("tantivy")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from shared.editions_indexer import (  # noqa: E402
    BROWSE_MAP_FILENAME, DB_DIRNAME, META_FILENAME, build_generation, read_generation)
from shared.index_format import read_index_format  # noqa: E402

GENUZOT = "FGP Transcriptions Team - Genuzos"
MS_A = "990000000010205171"   # two pages, two NLI images: FGP per-image rows
MS_B = "990000000020205171"   # no pages: an FGP whole-document row
MS_C = "990000000030205171"   # PGP join, first fragment
MS_D = "990000000040205171"   # PGP join, second fragment
MS_E = "990000000050205171"   # two pages: a PGP text linked as verso
MS_F = "990000000060205171"   # one page: a PGP text with no side
MS_G = "990000000070205171"   # PGP join whose links both say recto: first fragment, two pages
MS_H = "990000000080205171"   # ... second fragment, two pages
PAGES = {
    MS_A: ["IE100_P000001_FL101", "IE100_P000002_FL102"],
    MS_C: ["IE300_P000001_FL301"],
    MS_D: ["IE400_P000001_FL401", "IE400_P000002_FL402"],
    MS_E: ["IE500_P000001_FL501", "IE500_P000002_FL502"],
    MS_F: ["IE600_P000001_FL601"],
    MS_G: ["IE700_P000001_FL701", "IE700_P000002_FL702"],
    MS_H: ["IE800_P000001_FL801", "IE800_P000002_FL802"],
}
MANIFEST_G = "https://cudl.lib.cam.ac.uk/iiif/MS-TS-00001"
MANIFEST_H = "https://cudl.lib.cam.ac.uk/iiif/MS-TS-00002"
#: PGP 1609's shape: a translation of a join, a heading and a section per fragment. The content
#: keeps a no-break space at a line end where its section does not, and the second section
#: names its manifest as http://.
JOIN_TRANSLATION = ("T-S 1 1r\nWhat does our master say \nabout a slave\n"
                    "T-S 2 1r\nsome dirhams or gold from each other")
JOIN_SECTIONS = json.dumps([
    {"canvas_num": 1, "canvas_url": MANIFEST_G + "/canvas/1", "label": "T-S 1 1r",
     "text": "What does our master say\nabout a slave"},
    {"canvas_num": 1, "canvas_url": MANIFEST_H.replace("https:", "http:") + "/canvas/1", "label": "T-S 2 1r",
     "text": "some dirhams or gold from each other"},
])
IMAGES = {MS_A: [{"fgp_image_number_id": "11", "folio_label": "1r"},
                 {"fgp_image_number_id": "12", "folio_label": "1v"}]}

FGP_ROWS = [
    # id, sys_id, c_number, doc_relation, content, credit_en, image_side, page_info
    (1, MS_A, "C11", "Digital Edition", "01 שָׁלוֹם לכל אחינו\n02 הזקנים הישרים הכשרים\n03 אשר בסורא", GENUZOT, "1r", "recto"),
    (2, MS_A, "C12", "Digital Edition", "קדשך שבעו(עו) עמים יראו\nחיל אחז ישבי בלשת", GENUZOT, "1v", "verso"),
    (3, MS_A, "C12", "Digital Edition", "קדשך שבעו", GENUZOT, "1v", "verso"),        # shorter scan of 2
    (4, MS_A, None, "Digital Edition", "כל הטקסט של כתב היד כולו", GENUZOT, None, None),  # whole-doc: dropped
    (5, MS_A, "C13", "Digital Edition", "01 שָׁלוֹם לכל אחינו\n02 הזקנים הישרים הכשרים\n03 אשר בסורא", GENUZOT, "2r", None),
    (6, MS_A, "C11", "Digital Translation", "The Dowry of the bride\nand the widow's share", GENUZOT, "1r", "recto"),
    (7, MS_B, None, "Digital Edition", "Cambridge, University Library\nT-S 1\nכותר\n\nאדם אחזמר^ע^ת נבאו כל", "Other team", None, None),
    # A translation whose text is an edition's (2's, its marks cleaned): still a document of its own.
    (8, MS_A, "C12", "Digital Translation", "קדשך שבעו עמים יראו\nחיל אחז ישבי בלשת", GENUZOT, "1v", "verso"),
    # A translation by the team whose transcriptions carry marks: its parentheses are text.
    (9, MS_A, "C13", "Digital Translation", "תרגום(ום) עברי של הכתובה", GENUZOT, "2r", None),
]
#: The translations' languages, as the sidecar's own field names them.
FGP_LANGUAGES = {6: "English", 8: "Hebrew", 9: "Hebrew"}
PGP_SOURCES = [
    # id, pgpid, doc_relation, content, sections
    (101, 1, "Digital Edition", "בתאריך תאמן ועשרין אב\nשידך ואירס מר משה", None),
    (102, 2, "Digital Edition", "ואלשרוט בינהם אן יכון\nאלמקדם כמסה עשר דינאר", None),
    (103, 2, "Digital Translation", "a widow claims her ketubba", None),
    (104, 2, "Edition ; Translation", "אלמאוחר סתין דינאר\nכתובה וקנין", None),
    (105, 3, "Digital Edition", "פי דלך ואן לזם אל\nבית דין ואמא", None),
    (116, 14, "Digital Translation", JOIN_TRANSLATION, JOIN_SECTIONS),
    (117, 14, "Digital Edition", "נוסח בלי חלוקה\nלקטעים", None),       # a join's text without sections
]
PGP_FRAGMENTS = [
    # document_id, sys_id, page_info, iiif_url
    (1, MS_C, None, None), (1, MS_D, None, None),
    (2, MS_E, "verso", None),
    (3, MS_F, None, None),
    (14, MS_G, "recto", MANIFEST_G), (14, MS_H, "recto", MANIFEST_H),
]


def make_fgp(path):
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE fgp_transcriptions (id INTEGER PRIMARY KEY, sys_id TEXT, c_number TEXT, "
                "doc_relation TEXT, language TEXT, content TEXT, sections TEXT, page_info TEXT, "
                "image_side TEXT, folio_num INTEGER, source_credit TEXT, source_credit_he TEXT, "
                "source_credit_en TEXT, text_source TEXT, image_id TEXT)")
    for rid, sid, cnum, rel, content, credit, side, page_info in FGP_ROWS:
        con.execute("INSERT INTO fgp_transcriptions (id, sys_id, c_number, doc_relation, content, "
                    "source_credit_en, image_side, page_info, text_source, folio_num) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (rid, sid, cnum, rel, content, credit, side, page_info, "gate3:docx",
                     int(side[0]) if side else None))
    for rid, language in FGP_LANGUAGES.items():
        con.execute("UPDATE fgp_transcriptions SET language = ? WHERE id = ?", (language, rid))
    con.execute("CREATE TABLE fgp_meta (key TEXT, value TEXT)")
    con.executemany("INSERT INTO fgp_meta VALUES (?,?)",
                    [("version", "9.9.9"), ("built_at", "2026-11-15"), ("rows", "7")])
    con.commit()
    con.close()


def make_pgp(path, iiif=True):
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE document_sources (id INTEGER PRIMARY KEY, pgpid INTEGER, source_scholar TEXT, "
                "doc_relation TEXT, language TEXT, content TEXT, content_length INTEGER, source_url TEXT, "
                "notes TEXT, sequence_order INTEGER, sections TEXT)")
    con.execute("CREATE TABLE document_fragments (id INTEGER PRIMARY KEY, document_id INTEGER, sys_id TEXT, "
                "shelfmark TEXT, sequence_order INTEGER, page_info TEXT"
                + (", iiif_url TEXT" if iiif else "") + ")")
    for sid, pgpid, rel, content, sections in PGP_SOURCES:
        con.execute("INSERT INTO document_sources (id, pgpid, doc_relation, content, sections, language) "
                    "VALUES (?,?,?,?,?,?)",
                    (sid, pgpid, rel, content, sections, "English" if "Translation" in rel else None))
    for doc, sid, page_info, iiif_url in PGP_FRAGMENTS:
        if iiif:
            con.execute("INSERT INTO document_fragments (document_id, sys_id, page_info, iiif_url) VALUES (?,?,?,?)",
                        (doc, sid, page_info, iiif_url))
        else:
            con.execute("INSERT INTO document_fragments (document_id, sys_id, page_info) VALUES (?,?,?)",
                        (doc, sid, page_info))
    con.execute("CREATE TABLE meta (key TEXT, value TEXT)")
    con.executemany("INSERT INTO meta VALUES (?,?)", [("version", "1.1.0"), ("upstream_commit", "abc")])
    con.commit()
    con.close()


@pytest.fixture(scope="module")
def inputs(tmp_path_factory):
    d = tmp_path_factory.mktemp("editions-inputs")
    fgp, pgp, bm = str(d / "fgp.db"), str(d / "pgp.db"), str(d / "browse_map.pkl")
    make_fgp(fgp)
    make_pgp(pgp)
    browse_map = {sid: [{"uid": u, "p_num": i + 1, "full_header": f"{sid}_{u}", "ie_id": u.split("_")[0]}
                        for i, u in enumerate(uids)] for sid, uids in PAGES.items()}
    with open(bm, "wb") as f:
        pickle.dump(browse_map, f)
    # Stands in for the NLI crossref as an input file (its images come from IMAGES).
    nli = d / "nli_crossref.db"
    nli.write_bytes(b"fixture")
    return {"fgp_db": fgp, "pgp_db": pgp, "browse_map": bm, "nli_db": str(nli)}


@pytest.fixture(scope="module")
def generation(inputs, tmp_path_factory):
    out = str(tmp_path_factory.mktemp("editions-out") / "Editions.new")
    meta = build_generation(out, fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                            browse_map_path=inputs["browse_map"], nli_db=inputs["nli_db"],
                            folio_images_for=lambda sid: [dict(i) for i in IMAGES.get(sid, [])],
                            progress=lambda m: None)
    index = tantivy.Index.open(os.path.join(out, DB_DIRNAME))
    from shared.search_tokenizer import register_search_tokenizers
    register_search_tokenizers(index)
    index.reload()
    docs = {}
    searcher = index.searcher()
    for _s, addr in searcher.search(tantivy.Query.all_query(), limit=100).hits:
        d = searcher.doc(addr)
        docs[d["unique_id"][0]] = d
    return {"dir": out, "meta": meta, "index": index, "docs": docs}


def test_the_build_counts_every_document_it_writes(inputs, tmp_path, monkeypatch):
    """A commit Windows refused is tried again, then checked against the documents written
    (shared/tantivy_commit.py): the build gives its true count, so the retried commit goes
    through, every edition recorded."""
    from shared import editions_indexer, tantivy_commit
    from tests.test_tantivy_commit import _refused_once, quiet_program_logs
    monkeypatch.setattr(tantivy_commit, "_on_windows", lambda: True)
    quiet_program_logs(monkeypatch)
    seen = []
    monkeypatch.setattr(editions_indexer, "commit_index", _refused_once(seen))
    meta = build_generation(str(tmp_path / "Editions.new"), fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                            browse_map_path=inputs["browse_map"], nli_db=inputs["nli_db"],
                            folio_images_for=lambda sid: [dict(i) for i in IMAGES.get(sid, [])],
                            progress=lambda m: None)
    assert seen == [sum(meta["counts"]["documents_by_source"].values())] == [16]


def test_a_build_short_of_documents_is_never_used(inputs, tmp_path, monkeypatch):
    """A retried commit that came out short (a writer thread's documents lost) has saved the
    generation's index, but the build stops before its meta and format marker: the generation
    check refuses the folder, so it is never installed or searched."""
    from shared import editions_indexer, tantivy_commit
    from shared.editions_search import check_generation
    from shared.tantivy_commit import IncompleteCommit
    from tests.test_tantivy_commit import _short_after_a_retry, quiet_program_logs
    monkeypatch.setattr(tantivy_commit, "_on_windows", lambda: True)
    quiet_program_logs(monkeypatch)
    short, opened = _short_after_a_retry()
    monkeypatch.setattr(editions_indexer, "commit_index", short)
    out = str(tmp_path / "Editions.new")
    with pytest.raises(IncompleteCommit):
        build_generation(out, fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                         browse_map_path=inputs["browse_map"], nli_db=inputs["nli_db"],
                         folio_images_for=lambda sid: [dict(i) for i in IMAGES.get(sid, [])],
                         progress=lambda m: None)
    assert opened == [True]                  # the short index was saved, and opened
    ready, reason, _meta, _payload = check_generation(out)
    assert (ready, reason) == (False, "no editions meta")
    assert read_index_format(os.path.join(out, DB_DIRNAME)) is None


def test_stop_pressed_while_the_commit_is_refused_stops_the_build(inputs, tmp_path, monkeypatch):
    """The commit waits out a held ``meta.json``; the desktop's Stop (at exit) pressed meanwhile
    ends the build as stopped, not with the refusal."""
    import threading

    from shared import editions_indexer, tantivy_commit
    from shared.editions_indexer import BuildCancelled
    from tests.test_tantivy_commit import _refused_throughout, quiet_program_logs
    monkeypatch.setattr(tantivy_commit, "_on_windows", lambda: True)
    quiet_program_logs(monkeypatch)
    pressed = threading.Event()
    monkeypatch.setattr(editions_indexer, "commit_index", _refused_throughout(pressed))
    with pytest.raises(BuildCancelled):
        build_generation(str(tmp_path / "Editions.new"), fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                         browse_map_path=inputs["browse_map"], nli_db=inputs["nli_db"],
                         folio_images_for=lambda sid: [dict(i) for i in IMAGES.get(sid, [])],
                         progress=lambda m: None, should_stop=pressed.is_set)
    assert pressed.is_set()


def test_canonical_set(generation):
    assert set(generation["docs"]) == {
        "ED:fgp:1", "ED:fgp:2", "ED:fgp:7",               # 3: shorter scan; 4: whole-doc; 5: twin of 1
        "ED:fgp:6", "ED:fgp:8", "ED:fgp:9",                # translations (8: the text of 2)
        "ED:pgp:101:" + MS_C, "ED:pgp:101:" + MS_D,        # a join: once per fragment
        "ED:pgp:102:" + MS_E, "ED:pgp:104:" + MS_E,        # "Edition ; Translation" is an edition
        "ED:pgp:103:" + MS_E,                              # a translation
        "ED:pgp:105:" + MS_F,
        "ED:pgp:116:" + MS_G, "ED:pgp:116:" + MS_H,        # a join whose links both say recto
        "ED:pgp:117:" + MS_G, "ED:pgp:117:" + MS_H,
    }
    _meta, payload = read_generation(generation["dir"])
    entry = next(e for e in payload["map"][MS_A] if e["uid"] == "ED:fgp:1")
    assert entry["also_ids"] == [5]
    assert generation["meta"]["counts"]["documents_by_source"] == {"fgp": 6, "pgp": 10}


def test_translations_are_marked(generation):
    """Each document says whether it is an edition or a translation -- in the index, where a
    search keeps or leaves them out, and in the browse map with a translation's language."""
    from shared.editions_indexer import translation_count
    docs = generation["docs"]
    translations = {"ED:fgp:6", "ED:fgp:8", "ED:fgp:9", "ED:pgp:103:" + MS_E,
                    "ED:pgp:116:" + MS_G, "ED:pgp:116:" + MS_H}
    for uid, d in docs.items():
        assert d["relation"] == ["translation" if uid in translations else "edition"], uid
    index = generation["index"]
    q = index.parse_query("relation:translation", ["relation"])
    found = {index.searcher().doc(a)["unique_id"][0] for _s, a in index.searcher().search(q, 20).hits}
    assert found == translations
    _meta, payload = read_generation(generation["dir"])
    entries = {e["uid"]: e for es in payload["map"].values() for e in es}
    assert (entries["ED:fgp:6"]["relation"], entries["ED:fgp:6"]["language"]) == ("translation", "English")
    assert (entries["ED:fgp:8"]["relation"], entries["ED:fgp:8"]["language"]) == ("translation", "Hebrew")
    assert entries["ED:pgp:103:" + MS_E]["language"] == "English"
    assert entries["ED:pgp:104:" + MS_E]["relation"] == "edition"
    assert "language" not in entries["ED:pgp:104:" + MS_E]
    assert entries["ED:fgp:2"]["also_ids"] == [] and entries["ED:fgp:8"]["also_ids"] == []
    assert generation["meta"]["counts"]["relations"] == {
        "fgp": {"edition": 3, "translation": 3}, "pgp": {"edition": 7, "translation": 3}}
    assert translation_count(generation["meta"]) == 6
    # A translation is cleaned without the marks rule: the marks are the transcription team's.
    from shared.edition_search_text import SOURCE_FGP, search_text
    raw = next(r[4] for r in FGP_ROWS if r[0] == 9)
    assert docs["ED:fgp:9"]["content"][0] == search_text(raw, SOURCE_FGP, genuzot_marks=False).text
    assert docs["ED:fgp:9"]["content"][0] != search_text(raw, SOURCE_FGP, genuzot_marks=True).text
    assert translation_count({"counts": {"documents": 8}}) == 0     # a builder-2 meta


def test_content_search_is_case_folded(generation):
    """An English word is found in any case on the folded field; the stored text keeps its own."""
    index = generation["index"]
    searcher = index.searcher()
    for typed in ("dowry", "Dowry", "DOWRY"):
        hits = searcher.search(index.parse_query(f'content_search:"{typed}"', ["content_search"]), 5).hits
        assert [searcher.doc(a)["unique_id"][0] for _s, a in hits] == ["ED:fgp:6"], typed
    assert generation["docs"]["ED:fgp:6"]["content"][0].startswith("The Dowry")
    # The content field keeps its case: only the folded field is lower-cased.
    hits = searcher.search(index.parse_query('content:"dowry"', ["content"]), 5).hits
    assert hits == []


def test_located_headers_copy_the_page_uid(generation):
    docs = generation["docs"]
    assert docs["ED:fgp:1"]["full_header"][0] == f"{MS_A}_ED_fgp_1_IE100_P000001_FL101"
    assert docs["ED:fgp:2"]["full_header"][0] == f"{MS_A}_ED_fgp_2_IE100_P000002_FL102"
    assert docs["ED:pgp:102:" + MS_E]["full_header"][0].endswith("_IE500_P000002_FL502")


def test_unlocated_is_never_page_zero(generation):
    docs = generation["docs"]
    for uid in ("ED:fgp:7", "ED:pgp:101:" + MS_D):
        header = docs[uid]["full_header"][0]
        assert re.search(r"_P\d+_", header) is None, header
        bounds = json.loads(docs[uid]["boundaries"][0])
        assert [b["uid"] for b in bounds] == [None]
    # A joined text is not placed even on a one-page fragment: it spans fragments.
    bounds = json.loads(docs["ED:pgp:101:" + MS_C]["boundaries"][0])
    assert [b["uid"] for b in bounds] == [None]


def _part_at(doc, phrase, key="uid"):
    """The page uid (or *key*) of the boundary part holding *phrase* in *doc*'s indexed text."""
    text = doc["content"][0]
    at = text.find(phrase)
    assert at >= 0, phrase
    return next(b.get(key) for b in json.loads(doc["boundaries"][0]) if b["start"] <= at < b["end"])


def test_a_joined_text_is_placed_by_its_sections_canvases(generation):
    """PGP 1609 (2026-11-30): both fragment links said recto, so the whole translation was placed
    on page 1 of each fragment, and a search for a phrase on T-S 10K8.13 named T-S 6J2.15's page
    as identified. Each fragment now holds only the sections whose canvas is in its manifest."""
    docs = generation["docs"]
    on_g, on_h = docs["ED:pgp:116:" + MS_G], docs["ED:pgp:116:" + MS_H]
    assert _part_at(on_g, "What does our master say") == "IE700_P000001_FL701"
    assert _part_at(on_g, "some dirhams or gold") is None          # on the other fragment
    assert _part_at(on_h, "some dirhams or gold") == "IE800_P000001_FL801"   # http:// manifest
    assert _part_at(on_h, "What does our master say") is None
    # The section ends where its no-break space did not: found, the whole section placed.
    assert _part_at(on_g, "about a slave") == "IE700_P000001_FL701"
    # GS-323: a part on the other fragment names it, and only that part does.
    assert _part_at(on_g, "some dirhams or gold", "elsewhere") == MS_H
    assert _part_at(on_h, "What does our master say", "elsewhere") == MS_G
    assert _part_at(on_g, "What does our master say", "elsewhere") is None
    assert _part_at(on_h, "some dirhams or gold", "elsewhere") is None
    # The headings between the sections are in no section: unlocated, on no other fragment.
    assert _part_at(on_h, "T-S 1 1r", "elsewhere") is None
    for d in (on_g, on_h):                                           # never a page of its own
        assert re.search(r"_P\d+_", d["full_header"][0]) is None
    # A joined text without sections is placed on neither fragment, whatever the links say.
    for sid in (MS_G, MS_H):
        assert [b["uid"] for b in json.loads(docs["ED:pgp:117:" + sid]["boundaries"][0])] == [None]


def test_a_joined_text_without_manifests_is_unlocated(tmp_path):
    """A sidecar without ``iiif_url``: a joined text's sections name no fragment, so none is placed."""
    from shared.editions_indexer import PageLocator, pgp_documents
    pgp = str(tmp_path / "pgp.db")
    make_pgp(pgp, iiif=False)
    browse_map = {sid: [{"uid": u, "p_num": i + 1, "ie_id": u.split("_")[0]} for i, u in enumerate(uids)]
                  for sid, uids in PAGES.items()}
    docs = {d.uid: d for d in pgp_documents(pgp, PageLocator(browse_map))}
    for sid in (MS_G, MS_H):
        assert [b["uid"] for b in docs["ED:pgp:116:" + sid].boundaries] == [None]
    # A one-fragment text's side still places it.
    assert docs["ED:pgp:102:" + MS_E].page_uid == "IE500_P000002_FL502"


# --- placement rules on small sidecars of their own ---------------------------------------------

def _placed(tmp_path, sources, fragments, pages):
    """Build a sidecar of *sources* ``(id, pgpid, content, sections)`` and *fragments*
    ``(pgpid, sys_id, page_info, iiif_url)``; *pages*: sys_id -> its pages' numbers. Returns
    uid -> (phrase -> the page number it is placed on, None when unlocated)."""
    from shared.editions_indexer import PageLocator, pgp_documents
    path = str(tmp_path / "pgp.db")
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE document_sources (id INTEGER PRIMARY KEY, pgpid INTEGER, source_scholar TEXT, "
                "doc_relation TEXT, language TEXT, content TEXT, sections TEXT)")
    con.execute("CREATE TABLE document_fragments (id INTEGER PRIMARY KEY, document_id INTEGER, sys_id TEXT, "
                "shelfmark TEXT, page_info TEXT, iiif_url TEXT)")
    for sid, pgpid, content, sections in sources:
        con.execute("INSERT INTO document_sources (id, pgpid, doc_relation, content, sections) VALUES (?,?,?,?,?)",
                    (sid, pgpid, "Digital Edition", content, json.dumps(sections) if sections else None))
    con.executemany("INSERT INTO document_fragments (document_id, sys_id, page_info, iiif_url) VALUES (?,?,?,?)",
                    fragments)
    con.commit()
    con.close()
    browse_map = {sid: [{"uid": f"IE9{sid[-3:]}_P{n:06d}_FL{n}", "p_num": n, "ie_id": f"IE9{sid[-3:]}"}
                        for n in numbers] for sid, numbers in pages.items()}
    out = {}
    for d in pgp_documents(path, PageLocator(browse_map)):
        def page_of(phrase, d=d):
            at = d.search.text.find(phrase)
            assert at >= 0, phrase
            uid = next(b["uid"] for b in d.boundaries if b["start"] <= at < b["end"])
            return int(re.search(r"_P(\d+)_", uid).group(1)) if uid else None
        out[d.uid] = page_of
    return out


CUL = "https://cudl.lib.cam.ac.uk/iiif/MS-TS-00009"


def _sec(canvas, text, label=None):
    return {"canvas_url": canvas, "canvas_num": 1, "label": label, "text": text}


def test_a_canvas_number_is_read_only_from_the_fragments_own_manifest(tmp_path):
    """A canvas addressed by an identifier gets ``canvas_num`` by its section's order across the
    whole edition (two sources of PGP 764 put one canvas on p.1 and p.2); PGP's own textblock
    canvases and other libraries' do not number this fragment's images (PGP 1395). Only
    ``<manifest>/canvas/N`` is read, as page N."""
    figgy = "https://figgy.princeton.edu/concern/scanned_resources/abc/manifest"
    content = "first part here\nsecond part here"
    placed = _placed(tmp_path, [
        (1, 1, content, [_sec(figgy + "/canvas/9f2e", "first part here"),
                         _sec(figgy + "/canvas/77aa", "second part here")]),
        (2, 2, content, [_sec("https://geniza.princeton.edu/documents/2/iiif/textblock/5/canvas/2/",
                              "first part here")]),
        (3, 3, content, [_sec(CUL.replace("https:", "http:") + "/canvas/2", "first part here"),
                         _sec(CUL + "/canvas/1", "second part here")]),
    ], [(1, "990000000100205171", None, figgy), (1, "990000000110205171", None, None),
        (2, "990000000120205171", None, CUL), (3, "990000000130205171", None, CUL)],
        {"990000000100205171": [1, 2], "990000000120205171": [1, 2], "990000000130205171": [1, 2]})
    assert placed["ED:pgp:1:990000000100205171"]("first part") is None
    assert placed["ED:pgp:2:990000000120205171"]("first part") is None
    assert placed["ED:pgp:3:990000000130205171"]("first part") == 2
    assert placed["ED:pgp:3:990000000130205171"]("second part") == 1


def _parts(tmp_path, sources, fragments, pages):
    """uid -> [(the text of each boundary part, its page number or None, its ``elsewhere``)]
    for a sidecar built as ``_placed`` builds it; a part of spacing alone is left out."""
    from shared.editions_indexer import PageLocator, pgp_documents
    _placed(tmp_path, sources, fragments, pages)          # writes the sidecar
    browse_map = {sid: [{"uid": f"IE9{sid[-3:]}_P{n:06d}_FL{n}", "p_num": n, "ie_id": f"IE9{sid[-3:]}"}
                        for n in numbers] for sid, numbers in pages.items()}
    out = {}
    for d in pgp_documents(str(tmp_path / "pgp.db"), PageLocator(browse_map)):
        out[d.uid] = [(d.search.text[b["start"]:b["end"]].strip(),
                       int(re.search(r"_P(\d+)_", b["uid"]).group(1)) if b["uid"] else None,
                       b.get("elsewhere")) for b in d.boundaries
                      if d.search.text[b["start"]:b["end"]].strip()]       # not the spacing between
    return out


def test_a_joined_texts_part_on_another_fragment_names_it(tmp_path):
    """GS-323 (PGP 30838: its one section on T-S 12.821 canvas 2, the document also linked to
    ENA 3682.5): the copy on a fragment that does not hold a section marks that section's part
    with the fragment it is on, which the search reads as never this copy's. The canvas decides
    the fragment, numbered or not (Princeton's identifier canvases); nothing else does."""
    x, y, z = "990000000200205171", "990000000210205171", "990000000220205171"
    figgy = "https://figgy.princeton.edu/concern/scanned_resources/abc/manifest"
    content = "first part here\nsecond part here"
    parts = _parts(tmp_path, [
        # PGP 30838's shape: one section, on y's canvas 2; x holds none of it.
        (1, 1, "only section words", [_sec(CUL + "/canvas/2", "only section words")]),
        # x's identifier canvas: on x, though no page is named; the other on y.
        (2, 2, content, [_sec(figgy + "/canvas/9f2e", "first part here"), _sec(CUL + "/canvas/1", "second part here")]),
        # One manifest for two fragments, a nested canvas form, PGP's own canvas: on no fragment.
        (3, 3, content, [_sec(CUL + "/canvas/1", "first part here"),
                         _sec("https://geniza.princeton.edu/documents/3/iiif/textblock/5/canvas/2/", "second part here")]),
        (4, 4, content, [_sec(figgy + "/canvas/MS-1/2.json", "first part here")]),
    ], [(1, x, None, None), (1, y, None, CUL),
        (2, x, None, figgy), (2, y, None, CUL),
        (3, x, None, CUL), (3, y, None, CUL), (3, z, None, figgy),
        (4, x, None, figgy), (4, y, None, CUL)],
        {x: [1, 2], y: [1, 2]})
    assert parts[f"ED:pgp:1:{y}"] == [("only section words", 2, None)]
    assert parts[f"ED:pgp:1:{x}"] == [("only section words", None, y)]      # x has no manifest
    assert parts[f"ED:pgp:2:{x}"] == [("first part here", None, None), ("second part here", None, y)]
    assert parts[f"ED:pgp:2:{y}"] == [("first part here", None, x), ("second part here", 1, None)]
    for sid in (x, y, z):
        assert all(e is None for _t, _p, e in parts[f"ED:pgp:3:{sid}"]), sid
    assert all(e is None for _t, _p, e in parts[f"ED:pgp:4:{y}"])
    # A one-fragment text has no other fragment.
    (tmp_path / "one").mkdir()
    one = _parts(tmp_path / "one", [(5, 5, "only section words", [_sec(CUL + "/canvas/2", "only section words")])],
                 [(5, x, None, figgy)], {x: [1, 2]})
    assert one[f"ED:pgp:5:{x}"] == [("only section words", None, None)]


def test_a_page_is_named_by_its_own_number():
    """T-S Misc.28.79 has no page 18: canvas 21 is page 21, not the twenty-first in the list."""
    from shared.editions_indexer import PageLocator
    pages = [{"uid": f"IE1_P{n:06d}_FL{n}", "p_num": n, "ie_id": "IE1"} for n in (*range(1, 18), *range(19, 27))]
    loc = PageLocator({"990": pages})
    assert loc.page_at("990", 21)["uid"] == "IE1_P000021_FL21"
    assert loc.page_at("990", "21")["uid"] == "IE1_P000021_FL21"
    assert loc.page_at("990", 18) is None
    assert loc.page_at("990", True) is None and loc.page_at("990", 2.7) is None


def test_manifests_are_compared_exactly():
    from shared.editions_indexer import _canvas_numbers
    sec = {"canvas_url": "https://x.org/iiif/M/child/canvas/3"}
    # A canvas of a nested manifest is that manifest's, never the outer one's.
    assert _canvas_numbers({"A": "x.org/iiif/M", "B": "x.org/iiif/M/child"}, "A")(sec) is None
    assert _canvas_numbers({"A": "x.org/iiif/M", "B": "x.org/iiif/M/child"}, "B")(sec) == 3
    # Two fragments on one manifest: neither owns a canvas.
    assert _canvas_numbers({"A": "x.org/iiif/M/child", "B": "x.org/iiif/M/child"}, "A")(sec) is None
    # http, a doubled slash and a closing slash name the same manifest; the path keeps its case.
    from shared.editions_indexer import _manifest_key
    assert _manifest_key("http://CUDL.lib.cam.ac.uk//iiif/MS-TS-1/") == "cudl.lib.cam.ac.uk/iiif/MS-TS-1"
    assert _canvas_numbers({"A": _manifest_key("https://x.org/iiif/m")}, "A")(sec) is None


def test_a_section_is_found_only_where_its_words_are_unambiguous():
    """The reviews' counterexamples: a section whose words (spacing folded) occur twice is not
    placed, whichever occurrence is spelled exactly; two sections whose spans overlap are
    neither placed; a section found once is placed across a no-break space."""
    from shared.editions_indexer import _section_spans

    def spans(original, *texts):
        return _section_spans(original, [{"text": t} for t in texts])

    nbsp, nl = chr(0xA0), chr(10)
    assert spans(f"a{nl}b --- a b", "a b") == [None]
    assert spans(f"a{nbsp}{nl}b and more", "a b") == [(0, 4)]
    assert spans(f"alpha{nl}beta{nl}alpha beta gamma", "alpha beta", "alpha beta gamma") == [None, (11, 27)]
    assert spans(f"alpha{nbsp}{nl}beta", f"alpha{nl}beta", "beta") == [None, None]
    assert spans(f"first{nl}second", "second", "first") == [(6, 12), (0, 5)]      # any order


def test_a_one_fragment_text_follows_its_canvases_before_its_side(tmp_path):
    """PGP 8043: the link says recto, the sections are on the library's canvases 1 and 2."""
    content = "Recto:\nthe letter\nVerso:\nthe address"
    placed = _placed(tmp_path, [(1, 1, content, [_sec(CUL + "/canvas/1", "the letter", "Recto:"),
                                                 _sec(CUL + "/canvas/2", "the address", "Verso:")])],
                     [(1, "990000000200205171", "recto", CUL)], {"990000000200205171": [1, 2]})
    assert placed["ED:pgp:1:990000000200205171"]("the letter") == 1
    assert placed["ED:pgp:1:990000000200205171"]("the address") == 2


def test_a_whole_text_rule_yields_to_evidence_against_it(tmp_path):
    """The side and only-page rules place a whole text only where nothing in it disagrees."""
    sid = [f"9900000003{i}0205171" for i in range(6)]
    placed = _placed(tmp_path, [
        # T-S 32.7: one page indexed, but the text has both sides: not all on page 1.
        (1, 1, "Recto\nthe letter\nVerso\nthe address", None),
        # One page, a section on canvas 2 whose words are not this text's.
        (2, 2, "a text on its own", [_sec(CUL + "/canvas/2", "words of another source")]),
        # The link says verso, the heading is the document's recto, the canvas is 2: page 2.
        (3, 3, "Recto\na deed of sale", [_sec(CUL + "/canvas/2", "words of another source")]),
        # The link says recto, the library's canvas says 2: neither is taken.
        (4, 4, "a deed of sale", [_sec(CUL + "/canvas/2", "words of another source")]),
        # Hebrew headings for both sides in a one-page manuscript.
        (5, 5, "צד א:\nשורה\nצד ב:\nשורה אחרת", None),
        # Nothing against it: the side places the whole text.
        (6, 6, "a plain text", None),
    ], [(1, sid[0], None, CUL), (2, sid[1], None, CUL), (3, sid[2], "verso", CUL), (4, sid[3], "recto", CUL),
        (5, sid[4], None, None), (6, sid[5], "verso", None)],
        {sid[0]: [1], sid[1]: [1], sid[2]: [1, 2], sid[3]: [1, 2], sid[4]: [1], sid[5]: [1, 2]})
    assert placed[f"ED:pgp:1:{sid[0]}"]("the address") is None
    assert placed[f"ED:pgp:2:{sid[1]}"]("a text") is None
    assert placed[f"ED:pgp:3:{sid[2]}"]("a deed") == 2
    assert placed[f"ED:pgp:4:{sid[3]}"]("a deed") is None
    assert placed[f"ED:pgp:5:{sid[4]}"]("שורה אחרת") is None
    assert placed[f"ED:pgp:6:{sid[5]}"]("a plain") == 2


def test_labels_and_identifier_canvases_place_nothing_against_the_evidence(tmp_path):
    """PGP 3430's section is on canvas 4 and labelled verso, in a manuscript whose
    map has pages 1 and 2: the label once put it on page 2. PGP 7231's two sections are on two
    identifier canvases and its link says recto: the side rule once put the whole text on page 1."""
    sid = ["990000000400205171", "990000000410205171", "990000000420205171"]
    figgy = "https://figgy.princeton.edu/concern/scanned_resources/f1/manifest"
    placed = _placed(tmp_path, [
        (1, 1, "a deed of sale", [_sec(CUL + "/canvas/4", "words of another source", "verso")]),
        (2, 2, "one side\nthe other side", [_sec(figgy + "/canvas/aa", "one side"),
                                             _sec(figgy + "/canvas/bb", "the other side")]),
        # A label alone is the document's heading: the link's side decides, as for a heading.
        (3, 3, "Verso\na letter", [_sec(figgy + "/canvas/cc", "a letter", "Verso")]),
    ], [(1, sid[0], "verso", CUL), (2, sid[1], "recto", figgy), (3, sid[2], "recto", figgy)],
        {sid[0]: [1, 2], sid[1]: [1, 2], sid[2]: [1, 2]})
    assert placed[f"ED:pgp:1:{sid[0]}"]("a deed") is None
    assert placed[f"ED:pgp:2:{sid[1]}"]("one side") is None
    assert placed[f"ED:pgp:3:{sid[2]}"]("a letter") == 1


def _fgp_placed(tmp_path, rows, pages, images):
    """FGP rows ``(id, sys_id, c_number, content, sections)`` -> uid -> boundaries' page uids."""
    from shared.editions_indexer import PageLocator, fgp_documents
    path = str(tmp_path / "fgp.db")
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE fgp_transcriptions (id INTEGER PRIMARY KEY, sys_id TEXT, c_number TEXT, "
                "doc_relation TEXT, language TEXT, content TEXT, sections TEXT, page_info TEXT, "
                "image_side TEXT, folio_num INTEGER, source_credit TEXT, source_credit_he TEXT, "
                "source_credit_en TEXT, text_source TEXT, image_id TEXT)")
    for rid, sys_id, cnum, content, sections in rows:
        con.execute("INSERT INTO fgp_transcriptions (id, sys_id, c_number, doc_relation, content, sections, "
                    "source_credit_en, text_source) VALUES (?,?,?,?,?,?,?,?)",
                    (rid, sys_id, cnum, "Digital Edition", content, json.dumps(sections) if sections else None,
                     "Other team", "gate3:docx"))
    con.execute("CREATE TABLE fgp_meta (key TEXT, value TEXT)")
    con.commit()
    con.close()
    browse_map = {s: [{"uid": f"IE7_P{n:06d}_FL{n}", "p_num": n, "ie_id": "IE7"} for n in ns]
                  for s, ns in pages.items()}
    locator = PageLocator(browse_map, folio_images_for=lambda s: [dict(i) for i in images.get(s, [])])
    return {d.uid: ([b["uid"] for b in d.boundaries], d.also_ids) for d in fgp_documents(path, locator)}


def test_fgp_pdf_pages_and_twins_on_two_pages_name_no_page(tmp_path):
    """FGP 5057's first PDF section is on the fragment's second image, so a
    whole-document row's sections name no page. Two image rows with one text on two pages:
    neither page is the text's."""
    ms, twin_ms = "990000000500205171", "990000000510205171"
    out = _fgp_placed(tmp_path, [
        (1, ms, None, "first pdf page\nsecond pdf page",
         [{"page_num": 1, "text": "first pdf page"}, {"page_num": 2, "text": "second pdf page"}]),
        (2, twin_ms, "C21", "the same text", None),
        (3, twin_ms, "C22", "the same text", None),
    ], {ms: [1, 2], twin_ms: [1, 2]},
        {twin_ms: [{"fgp_image_number_id": "21", "folio_label": "1r"},
                   {"fgp_image_number_id": "22", "folio_label": "1v"}]})
    assert out["ED:fgp:1"][0] == [None]
    # One document (the other id in also_ids), placed on neither row's image.
    assert "ED:fgp:3" not in out and out["ED:fgp:2"] == ([None], [3])


@pytest.mark.parametrize("text, several", [
    ('the letter\n[ע"ב]\nthe address', True),      # FGP 4332: a second side headed after text
    ("1r\nline\n1v\nline", True),                  # FGP 15546
    ('ע"א\nx\nע"ב\ny', True),                      # PGP 4863's one section
    ("צד א:\nx\nצד ב:\ny", True),
    ("Recto:\nx\nVerso:\ny", True),
    ("Recto\na deed", False),                      # one side, the document's own heading
    ("Verso\na letter", False),
    ("a title\nRecto\ntext", False),
    ("T-S 10K8.13 1r\ntext", False),               # a shelfmark line is not a heading
    ("1 very good\n2 rather", False),
    ("r\nfront\nv\nback", True),                   # standalone side letters
    ("1a\nfront\n1b\nback", True),                 # a and b for recto and verso
    ("Recto - right margin\nx\nVerso\ny", True),   # a side header with a qualifier
    ("earlier content\nverso text written later", False),   # prose, not a heading line
])
def test_a_text_heading_more_than_one_page(text, several):
    from shared.editions_indexer import _names_both_sides
    assert _names_both_sides(text) is several


def test_one_indexed_page_is_not_the_only_image_when_nli_lists_more():
    """FGP 4332: the index has page 1, the NLI image list has the recto and the verso."""
    from shared.editions_indexer import PageLocator
    pages = {"990": [{"uid": "IE1_P000001_FL1", "p_num": 1, "ie_id": "IE1"}]}
    two = PageLocator(pages, folio_images_for=lambda s: [{"fgp_image_number_id": "1"}, {"fgp_image_number_id": "2"}])
    one = PageLocator(pages, folio_images_for=lambda s: [{"fgp_image_number_id": "1"}])
    assert two.only_page("990") is None
    assert one.only_page("990")["uid"] == "IE1_P000001_FL1"
    assert PageLocator(pages).only_page("990")["uid"] == "IE1_P000001_FL1"


def test_a_section_on_its_own_canvas_heading_both_sides_is_not_placed(tmp_path):
    """PGP 4863: one section on the fragment's own canvas 1 holds ע"א and ע"ב, the verso's
    address among them."""
    sid = "990000000600205171"
    content = 'ע"א\nthe letter\nע"ב\nthe address'
    placed = _placed(tmp_path, [(1, 1, content, [_sec(CUL + "/canvas/1", content)])],
                     [(1, sid, "recto and verso", CUL)], {sid: [1, 2]})
    assert placed[f"ED:pgp:1:{sid}"]("the address") is None


def test_a_section_heading_both_sides_is_not_placed():
    """FGP 16620: one PDF page's section holds צד א and צד ב; its page number is not a side."""
    from shared.edition_search_text import SOURCE_FGP, search_text
    from shared.editions_indexer import _section_parts
    content = "צד א:\nשורה ראשונה\nצד ב:\nשורה שנייה\nעמוד שני"
    st = search_text(content, SOURCE_FGP)
    sections = [{"page_num": 1, "text": "צד א:\nשורה ראשונה\nצד ב:\nשורה שנייה"},
                {"page_num": 2, "text": "עמוד שני"}]
    parts = _section_parts(st, sections, lambda sec: {"uid": f"P{sec['page_num']}"})
    assert [p[2]["uid"] for p in parts] == ["P2"]


def test_a_one_page_manuscript_places_a_plain_text(generation):
    bounds = json.loads(generation["docs"]["ED:pgp:105:" + MS_F]["boundaries"][0])
    assert [b["uid"] for b in bounds] == ["IE600_P000001_FL601"]


def test_boundaries_cover_the_text(generation):
    for uid, d in generation["docs"].items():
        bounds = json.loads(d["boundaries"][0])
        text = d["content"][0]
        assert bounds[0]["start"] == 0 and bounds[-1]["end"] == len(text), uid
        for a, b in zip(bounds, bounds[1:]):
            assert a["end"] == b["start"], uid


def test_search_text_is_indexed(generation):
    docs = generation["docs"]
    assert docs["ED:fgp:2"]["content"][0] == "קדשך שבעו עמים יראו\nחיל אחז ישבי בלשת"
    assert docs["ED:fgp:7"]["content"][0] == "אדם אחזמרעת נבאו כל"   # catalogue block and ^ gone
    index = generation["index"]
    hits = index.searcher().search(index.parse_query('content:"שבעו עמים יראו"', ["content"]), 5).hits
    # 8: a translation holding the edition's text.
    assert sorted(index.searcher().doc(a)["unique_id"][0] for _s, a in hits) == ["ED:fgp:2", "ED:fgp:8"]


def test_position_fields_are_folded(generation):
    index = generation["index"]
    # Line 1 of ED:fgp:1 starts with a pointed word, its line number stripped.
    q = index.parse_query('line_starts:"L1:שלום"', ["line_starts"])
    hits = index.searcher().search(q, 5).hits
    assert [index.searcher().doc(a)["unique_id"][0] for _s, a in hits] == ["ED:fgp:1"]
    q = index.parse_query('line_ends:"L2:הכשרים"', ["line_ends"])
    assert len(index.searcher().search(q, 5).hits) == 1


def test_generation_files_share_one_build(generation):
    out = generation["dir"]
    marker = read_index_format(os.path.join(out, DB_DIRNAME))
    meta, payload = read_generation(out)
    assert marker["reversed_field"] and not marker.get("seams")
    assert marker["build_id"] == meta["build_id"] == payload["build_id"]
    assert os.path.isfile(os.path.join(out, BROWSE_MAP_FILENAME))
    assert os.path.isfile(os.path.join(out, META_FILENAME))
    assert meta["inputs"]["fgp"]["version"] == "9.9.9" and meta["inputs"]["browse_map"]["sha256"]


def test_build_refuses_to_overwrite(inputs, generation):
    with pytest.raises(FileExistsError):
        build_generation(generation["dir"], fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                         browse_map_path=inputs["browse_map"], folio_images_for=lambda s: [])


def test_the_meta_records_the_inputs_as_they_were_before_the_build_read_them(tmp_path):
    """A sidecar replaced while the build reads (the desktop's sidecar update) must leave the
    generation stale against the new file, never stamped with it."""
    from shared.editions_indexer import file_fingerprint
    fgp, pgp, bm = str(tmp_path / "fgp.db"), str(tmp_path / "pgp.db"), str(tmp_path / "bm.pkl")
    make_fgp(fgp)
    make_pgp(pgp)
    with open(bm, "wb") as f:
        pickle.dump({}, f)
    before = file_fingerprint(fgp)

    def progress(msg):
        if msg == "reading PGP editions":      # the FGP editions are read: the file changes
            con = sqlite3.connect(fgp)
            con.execute("UPDATE fgp_transcriptions SET content = content || ' עוד' WHERE id = 1")
            con.commit()
            con.close()
    meta = build_generation(str(tmp_path / "Editions.new"), fgp_db=fgp, pgp_db=pgp, browse_map_path=bm,
                            folio_images_for=lambda s: [dict(i) for i in IMAGES.get(s, [])], progress=progress)
    assert file_fingerprint(fgp) != before
    assert meta["inputs"]["fgp"]["file"] == before


def test_build_script_requires_the_nli_crossref(inputs, tmp_path):
    import build_editions_index
    code = build_editions_index.main([
        "--out", str(tmp_path / "gen"), "--fgp-db", inputs["fgp_db"], "--pgp-db", inputs["pgp_db"],
        "--browse-map", inputs["browse_map"], "--nli-db", str(tmp_path / "absent.db")])
    assert code == 2 and not (tmp_path / "gen").exists()


def test_build_refuses_a_wrong_nli_crossref(inputs, tmp_path):
    import build_editions_index
    from shared.editions_indexer import check_nli_crossref
    not_sqlite = inputs["nli_db"]                      # a non-empty file that is no database
    no_table = str(tmp_path / "no_table.db")
    con = sqlite3.connect(no_table)
    con.execute("CREATE TABLE other (x)")
    con.commit()
    con.close()
    empty_table = str(tmp_path / "empty_table.db")
    con = sqlite3.connect(empty_table)
    con.execute("CREATE TABLE nli_images (NLI_AlmaId, FGPImageNumberId, FGPNumber, ImageName, "
                "ImageSourceName, Shelfmark)")
    con.commit()
    con.close()
    for bad in (not_sqlite, no_table, empty_table):
        with pytest.raises(ValueError):
            check_nli_crossref(bad)
        out = tmp_path / ("gen-" + os.path.basename(bad))
        code = build_editions_index.main([
            "--out", str(out), "--fgp-db", inputs["fgp_db"], "--pgp-db", inputs["pgp_db"],
            "--browse-map", inputs["browse_map"], "--nli-db", bad])
        assert code == 2 and not out.exists()
    with pytest.raises(ValueError):
        build_generation(str(tmp_path / "lib"), fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                         browse_map_path=inputs["browse_map"], nli_db=None)


def test_gate_placement_floor(generation):
    import verify_editions_index as gate
    assert not gate.check_placement(generation["meta"]).ok     # the fixture places a handful
    ok = {"counts": {"located": {s: {"all": n, "part": 0} for s, n in gate.PLACED_CENSUS.items()}}}
    assert gate.check_placement(ok).ok


def test_gate_fails_without_the_nli_crossref(inputs, generation):
    import verify_editions_index as gate
    from shared.editions_indexer import input_stamp
    expected = dict(gate.expected_fgp(inputs["fgp_db"]))
    expected.update(gate.expected_pgp(inputs["pgp_db"]))
    stamp = input_stamp(inputs["fgp_db"], inputs["pgp_db"], inputs["browse_map"], None)
    membership = gate.run_checks(generation["dir"], expected, stamp, checks=("membership",))[0]
    assert not membership.ok and any("NLI crossref" in f for f in membership.failures)


def test_gate_passes_and_can_fail(inputs, generation, tmp_path):
    import verify_editions_index as gate
    from shared.editions_indexer import input_stamp
    expected = dict(gate.expected_fgp(inputs["fgp_db"]))
    expected.update(gate.expected_pgp(inputs["pgp_db"]))
    stamp = input_stamp(inputs["fgp_db"], inputs["pgp_db"], inputs["browse_map"], inputs["nli_db"])
    results = {r.name.split(" ")[0]: r for r in gate.run_checks(generation["dir"], expected, stamp,
                                                                  checks=("membership", "content", "readiness"))}
    assert all(r.ok for r in results.values()), [r.line() for r in results.values()]

    broken = str(tmp_path / "broken")
    docs = gate._docs_from_expected(expected, inputs["fgp_db"], inputs["pgp_db"],
                                    drop=lambda r: r["uid"] == "ED:fgp:7")
    build_generation(broken, fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                     browse_map_path=inputs["browse_map"], documents=docs, folio_images_for=lambda s: [])
    membership = gate.run_checks(broken, expected, None, checks=("membership",))[0]
    assert not membership.ok and any("ED:fgp:7" in f for f in membership.failures)

    # A translation indexed as an edition is not the canonical set either.
    mislabelled = str(tmp_path / "mislabelled")
    docs = gate._docs_from_expected(expected, inputs["fgp_db"], inputs["pgp_db"], relation_of=lambda r: "edition")
    build_generation(mislabelled, fgp_db=inputs["fgp_db"], pgp_db=inputs["pgp_db"],
                     browse_map_path=inputs["browse_map"], documents=docs, folio_images_for=lambda s: [])
    membership = gate.run_checks(mislabelled, expected, None, checks=("membership",))[0]
    assert not membership.ok and any("ED:fgp:6" in f for f in membership.failures)
