# -*- coding: utf-8 -*-
"""The main index's build record: what built it, from what, and whether it fits this build.

``Indexer._build`` writes ``tantivy_db/index_provenance.json`` as it finishes (after the main and
seam commits and the browse map, just before the completion marker ``index_format.json``, which
names this file's SHA-256 and shares its ``build_id``)::

    {"provenance_format": 1, "build_id": "...", "created": "<UTC>", "app_version": "11.7.0",
     "builder_version": 1, "analyzer_hash": "...", "tantivy_version": "0.25.1",
     "index_format": 2, "schema_hash": "...",
     "corpus": [{"name": "Transcriptions.txt", "bytes": N, "sha256": "..."}, ...],
     "libraries_csv": {"bytes": N, "sha256": "..."},
     "num_docs": N, "page_docs": N, "seams": {"count": N, "words_each_side": 30} | null,
     "reversed_field": true}

The record is made by the code that built the index, so a prebuilt index carries the facts of its
own build, never those of the machine that packages it. ``scripts/build_index_package.py`` checks
it against the index (``check_against_index``) and against the corpus and catalogue it is given,
and carries it unchanged; the app compares it with its own constants (``compat_problems``) before
it swaps a downloaded index in. An index built before this record existed still searches as
before; it cannot be packaged until it is rebuilt.

* ``analyzer_hash``: the tokenizers' names and patterns AND the tokens they and the search
  folding produce for a fixed sample (Hebrew with marks, punctuation, brackets, mixed-case
  Latin), so a change in the code or in tantivy's behaviour shows.
* ``schema_hash``: SHA-256 of the canonical ``schema`` array of the index's ``meta.json``;
  ``expected_schema_hash()`` is the same for an empty index made from this build's schema.
* ``builder_version``: ``shared/indexer.py::INDEX_BUILDER_VERSION``, raised whenever the code
  that writes the documents changes (``tests/test_index_provenance.py`` pins its source).
"""
from __future__ import annotations

import datetime
import hashlib
import json
import os
import shutil
import tempfile
from typing import Iterable, List, Optional

PROVENANCE_FILE = 'index_provenance.json'
PROVENANCE_FORMAT = 1
#: Fields the app requires to equal its own before a downloaded index is used.
MUST_MATCH = ('builder_version', 'analyzer_hash', 'tantivy_version', 'index_format')

GOLDEN_SAMPLE = ("בְּרֵאשִׁית בָּרָא, אלהים [את] השמים. צ̇מאן צ'מאן ״ספר״ ⟦מחוק⟧ ‏(נוסח) "
                 "Genizah T-S 12.123 Recto; MiDRASH L3:word wa-qāla")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def tantivy_version() -> str:
    from importlib.metadata import PackageNotFoundError, version
    try:
        return version('tantivy')
    except PackageNotFoundError:
        import tantivy
        return str(getattr(tantivy, '__version__', 'unknown'))


def analyzer_hash() -> str:
    """The analyzers' identity: their definitions and what they make of the golden sample."""
    import tantivy

    from shared.index_seams import hebword_analyzer
    from shared.search_tokenizer import (HEBWORD_LOWER_TOKENIZER_NAME, HEBWORD_TOKENIZER_NAME,
                                         HEBWORD_TOKENIZER_PATTERN, hebword_lower_analyzer)
    from shared.text_normalize import strip_search_diacritics
    whitespace = tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.whitespace()).build()
    folded = strip_search_diacritics(GOLDEN_SAMPLE)
    payload = {
        'names': [HEBWORD_TOKENIZER_NAME, HEBWORD_LOWER_TOKENIZER_NAME],
        'pattern': HEBWORD_TOKENIZER_PATTERN,
        'hebword': hebword_analyzer().analyze(GOLDEN_SAMPLE),
        'hebword_folded': hebword_analyzer().analyze(folded),
        'hebword_lower': hebword_lower_analyzer().analyze(GOLDEN_SAMPLE),
        'whitespace': whitespace.analyze(GOLDEN_SAMPLE),
        'folded': folded,
    }
    return sha256_bytes(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode('utf-8'))


def schema_hash_of(db_path: str) -> Optional[str]:
    """SHA-256 of the canonical ``schema`` of the index at ``db_path`` (None: unreadable)."""
    try:
        with open(os.path.join(db_path, 'meta.json'), encoding='utf-8') as f:
            schema = json.load(f).get('schema')
    except (OSError, ValueError, AttributeError):
        return None
    if not isinstance(schema, list):
        return None
    return sha256_bytes(json.dumps(schema, sort_keys=True, separators=(',', ':')).encode('utf-8'))


def expected_schema_hash(reversed_words: bool = True) -> str:
    """The schema hash of an empty index made from this build's main schema."""
    import tantivy

    from shared.indexer import build_main_schema
    folder = tempfile.mkdtemp(prefix='gs-schema-')
    try:
        index = tantivy.Index(build_main_schema() if reversed_words else build_main_schema(reversed_words=False),
                              path=folder)
        del index
        return schema_hash_of(folder)
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def num_docs_of(db_path: str) -> int:
    """The document count of the index at ``db_path``, opened read-only and released."""
    import gc

    import tantivy

    from shared.search_tokenizer import register_search_tokenizers
    index = tantivy.Index.open(db_path)
    register_search_tokenizers(index)
    try:
        index.reload()
        return int(index.searcher().num_docs)
    finally:
        del index
        gc.collect()


def input_files(corpus_paths: Iterable[str], libraries_csv: Optional[str]) -> dict:
    """The corpus files (those present, in reading order) and the catalogue, hashed."""
    corpus = [{'name': os.path.basename(p), 'bytes': os.path.getsize(p), 'sha256': sha256_file(p)}
              for p in corpus_paths if p and os.path.isfile(p)]
    libs = None
    if libraries_csv and os.path.isfile(libraries_csv):
        libs = {'bytes': os.path.getsize(libraries_csv), 'sha256': sha256_file(libraries_csv)}
    return {'corpus': corpus, 'libraries_csv': libs}


def write_provenance(db_path: str, *, build_id: str, inputs: dict, page_docs: int, seams: Optional[dict],
                     reversed_field: bool, index_format: int) -> str:
    """Write the record into the finished index (before its completion marker). Returns the
    SHA-256 of the bytes written, which the marker names."""
    from shared.indexer import INDEX_BUILDER_VERSION
    try:
        from version import APP_VERSION
    except ImportError:                                  # a checkout without version.py
        APP_VERSION = 'unknown'
    record = {
        'provenance_format': PROVENANCE_FORMAT,
        'build_id': build_id,
        'created': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
        'app_version': APP_VERSION,
        'builder_version': INDEX_BUILDER_VERSION,
        'analyzer_hash': analyzer_hash(),
        'tantivy_version': tantivy_version(),
        'index_format': index_format,
        'schema_hash': schema_hash_of(db_path),
        'corpus': inputs.get('corpus') or [],
        'libraries_csv': inputs.get('libraries_csv'),
        'num_docs': num_docs_of(db_path),
        'page_docs': page_docs,
        'seams': ({'count': seams.get('count'), 'words_each_side': seams.get('words_each_side')}
                  if seams else None),
        'reversed_field': bool(reversed_field),
    }
    data = (json.dumps(record, indent=1, sort_keys=True, ensure_ascii=False) + '\n').encode('utf-8')
    tmp = os.path.join(db_path, PROVENANCE_FILE + '.tmp')
    with open(tmp, 'wb') as f:
        f.write(data)
    os.replace(tmp, os.path.join(db_path, PROVENANCE_FILE))
    return sha256_bytes(data)


def read_provenance(db_path: str):
    """``(record, raw bytes)`` or ``(None, None)``."""
    try:
        with open(os.path.join(db_path, PROVENANCE_FILE), 'rb') as f:
            raw = f.read()
        record = json.loads(raw.decode('utf-8'))
    except (OSError, ValueError, UnicodeDecodeError):
        return None, None
    return (record, raw) if isinstance(record, dict) else (None, None)


def check_against_index(db_path: str) -> List[str]:
    """What the record says that the index itself contradicts (empty: they agree)."""
    from shared.index_format import INDEX_FORMAT_FILE, SEAM_FORMAT_FILE, _read_json
    from shared.index_seams import SEAMS_SUBDIR
    record, raw = read_provenance(db_path)
    if record is None:
        return ["this index has no build provenance; rebuild it with this version"]
    problems = []
    marker = _read_json(os.path.join(db_path, INDEX_FORMAT_FILE))
    if marker is None:
        problems.append("the index has no completion marker (index_format.json)")
    else:
        if marker.get('build_id') != record.get('build_id'):
            problems.append("build_id differs between the provenance and index_format.json")
        if marker.get('provenance_sha256') != sha256_bytes(raw):
            problems.append("index_format.json names another provenance file (provenance_sha256)")
        if marker.get('seams'):
            seam = _read_json(os.path.join(db_path, SEAMS_SUBDIR, SEAM_FORMAT_FILE))
            if not seam or seam.get('build_id') != record.get('build_id'):
                problems.append("build_id differs between the provenance and seams/seam_format.json")
    if schema_hash_of(db_path) != record.get('schema_hash'):
        problems.append("schema_hash differs from the index's meta.json")
    try:
        docs = num_docs_of(db_path)
    except Exception as e:                                            # noqa: BLE001
        problems.append(f"the index does not open: {e}")
    else:
        if docs != record.get('num_docs'):
            problems.append(f"num_docs: the provenance says {record.get('num_docs')}, the index holds {docs}")
    return problems


def check_inputs(record: dict, corpus_paths: Iterable[str], libraries_csv: str) -> List[str]:
    """The corpus files and catalogue given against those the build read."""
    problems = []
    given = input_files(corpus_paths, None)['corpus']
    if [(c['name'], c['bytes'], c['sha256']) for c in given] != \
            [(c.get('name'), c.get('bytes'), c.get('sha256')) for c in record.get('corpus') or []]:
        problems.append("the corpus files given are not the ones the index was built from")
    libs = input_files([], libraries_csv)['libraries_csv']
    if libs is None or libs != record.get('libraries_csv'):
        problems.append("the libraries.csv given is not the one the index was built from")
    return problems


def compat_problems(record: dict) -> List[str]:
    """Where the record does not fit this build (empty: it fits)."""
    from shared.index_seams import INDEX_FORMAT_VERSION
    from shared.indexer import INDEX_BUILDER_VERSION
    mine = {'builder_version': INDEX_BUILDER_VERSION, 'analyzer_hash': analyzer_hash(),
            'tantivy_version': tantivy_version(), 'index_format': INDEX_FORMAT_VERSION}
    problems = [f"{k}: the index has {record.get(k)!r}, this build {mine[k]!r}"
                for k in MUST_MATCH if record.get(k) != mine[k]]
    if record.get('schema_hash') != expected_schema_hash():
        problems.append("schema_hash: the index's schema is not this build's")
    return problems
