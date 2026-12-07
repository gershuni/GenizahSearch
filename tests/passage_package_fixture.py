# -*- coding: utf-8 -*-
"""A tiny letter-level index, built by the real builder from a synthetic transcriptions file,
and its package (``shared/passage_package.py``). Shared by the package, download, Data Manager
and offline pack tests."""
import os

from shared import passage_package as pp
from shared.passage_builder import build_index as build_passage
from shared.passage_corpus import iter_records, source_manifest

ALEF = 0x05D0


def _letters(seq) -> str:
    return ''.join(chr(ALEF + (v % 22)) for v in seq)


def write_corpus(path, n_records: int = 20, base_len: int = 200) -> str:
    """A transcriptions file in the format ``shared/passage_corpus.py::iter_records`` reads."""
    with open(path, 'w', encoding='utf-8') as fh:
        for r in range(n_records):
            fh.write(f'==> rec{r:04d} <==\n{_letters((r + 1) * (i + 1) for i in range(base_len))}\n')
    return str(path)


def build(base, name: str = 'Transcriptions.txt') -> tuple:
    """``(index folder, corpus path)``: the index as a local build leaves it in ``current/``."""
    os.makedirs(base, exist_ok=True)
    corpus = write_corpus(os.path.join(base, name))
    index_dir = os.path.join(base, 'current')
    build_passage(iter_records(corpus), index_dir, partitions=2, source_manifest=source_manifest([corpus]),
                  corpus_label='test')
    return index_dir, corpus


def package(base, version: str = '2026.12.7', limit: int = 4000) -> dict:
    """The index packed into several parts: ``{'entry', 'parts', 'files', 'index_dir', 'corpus'}``
    (``files``: each part's asset name and bytes, as a release or a pack holds them)."""
    index_dir, corpus = build(os.path.join(base, 'built'))
    out = os.path.join(base, 'out')
    entry = pp.pack(index_dir, out, corpus=[corpus], version=version, tag=f'index-{version}', level=3,
                    limit=limit, log=lambda *a: None)
    parts = [os.path.join(out, p['url'].rsplit('/', 1)[1]) for p in entry['parts']]
    files = {os.path.basename(p): open(p, 'rb').read() for p in parts}
    return {'entry': entry, 'parts': parts, 'files': files, 'index_dir': index_dir, 'corpus': corpus}
