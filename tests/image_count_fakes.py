# -*- coding: utf-8 -*-
"""A manuscript's pages in the index and its images in the library's list, for the tests of the count of
images (``shared.shelfmark_tree_details.image_count``) and of the pages that use it.

The index answers with the real ``SearchEngine.get_browse_page`` over a browse map of a few pages; only the
library's list is made up. Nothing here reaches the network or a database.
"""
from __future__ import annotations

import threading
from types import MethodType, SimpleNamespace

from shared.search_engine import SearchEngine

SYS = '990000040205171'
VOLUMES = [{'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}, {'ie_id': 'IE30', 'suffix': 3}]


def index_of(pages: dict, meta) -> SimpleNamespace:
    """The index: *pages* is ``{volume: page numbers}`` of ``SYS``; {} where it has no transcription. The
    volumes' pages are in one run by number, as in the browse map."""
    rows = sorted(({'uid': f'{ie}_{n}', 'p_num': n, 'full_header': f'{SYS}_{ie}_P{n}', 'ie_id': ie}
                   for ie, numbers in pages.items() for n in numbers), key=lambda row: row['p_num'])
    engine = SimpleNamespace(_load_browse_map=lambda: {SYS: rows, 'another': [{'uid': 'x', 'p_num': 1}]},
                             get_full_text_by_id=lambda _uid: '', meta_mgr=meta, index=object())
    engine._get_metadata_only_browse_page = MethodType(SearchEngine._get_metadata_only_browse_page, engine)
    engine.get_browse_page = MethodType(SearchEngine.get_browse_page, engine)
    return engine


class Library:
    """The metadata manager: ``images`` is how many each volume has in the library's list. ``down``: how many
    times it does not answer before it does. ``asked``: each volume asked for; ``threads``: where."""

    def __init__(self, images: dict, down: int = 0) -> None:
        self.images, self.down = images, down
        self.csv_bank: dict = {}
        self.asked: list = []
        self.threads: set = set()

    def fetch_volume_manifest(self, sys_id: str, suffix: int) -> dict:
        assert sys_id == SYS
        self.asked.append(suffix)
        self.threads.add(threading.current_thread())
        if self.down:
            self.down -= 1
            raise TimeoutError('the library did not answer')
        return {'images_nli': [{'url': f'https://example.org/FL{n}'} for n in range(self.images.get(suffix, 0))]}

    def get_meta_for_id(self, _sys_id: str) -> tuple:
        return 'T-S AS 9.9', ''

    def get_library_for_id(self, _sys_id: str) -> str:
        return 'CUL'

    def parse_full_id_components(self, _header: str) -> dict:
        return {}
