# -*- coding: utf-8 -*-
"""A tiny main index built by the real Indexer, with its corpus and catalogue, for the
provenance and package tests. Not a test module."""
import os
from unittest.mock import patch

from shared.config import Config
from shared.indexer import Indexer
from tests.test_index_format import FakeMeta, write_corpus


def build_index(root, libraries_text="system_number,x\n990000000110205171,a\n", **kwargs):
    """``(index_dir, [corpus files], libraries_csv)``: the index and browse map under ``root``."""
    root = str(root)
    os.makedirs(root, exist_ok=True)
    v8, v7 = write_corpus(root)
    libs = os.path.join(root, "libraries.csv")
    with open(libs, "w", encoding="utf-8") as f:
        f.write(libraries_text)
    with patch.object(Config, "INDEX_DIR", root), \
            patch.object(Config, "BROWSE_MAP", os.path.join(root, "browse_map.pkl")), \
            patch.object(Config, "FILE_V8", v8), patch.object(Config, "FILE_V7", v7), \
            patch.object(Config, "LIBRARIES_CSV", libs):
        Indexer(FakeMeta()).create_index(**kwargs)
    return root, [v8, v7], libs
