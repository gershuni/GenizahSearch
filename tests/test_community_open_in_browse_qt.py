# -*- coding: utf-8 -*-
"""Open in Browse on the Community tab, for a manuscript without a transcription.

Such a manuscript's pages have no header, which names an image's file for Browse, so the image shown in the
tab was forgotten and Browse opened on the first one. The Browse tab is the real one, the engine's own answer for
such a manuscript too; the index and the server are stand-ins.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from desktop import browse_hit
from desktop.community_tab import open_in_browse
from shared.community import Place
from shared.search_engine import SearchEngine
from tests.test_edit_mode_page_change_qt import (  # noqa: F401  (fixtures)
    _edit_browse, _go, _page, _personal_state_in_tmp, _turns, answers, browse)

pytestmark = pytest.mark.gui

PLAIN = '990000000000009'          # no transcription, five images


@pytest.fixture
def window(browse):  # noqa: F811
    engine = SimpleNamespace(meta_mgr=SimpleNamespace(get_meta_for_id=lambda _sid: ('T-S 9', '')))
    indexed = browse.searcher.get_browse_page

    def get_browse_page(sid, p_num=None, next_prev=0, absolute_index=None, **more):
        if sid == PLAIN:
            return SearchEngine._get_metadata_only_browse_page(engine, sid, p_num, absolute_index, next_prev)
        return indexed(sid, p_num=p_num, next_prev=next_prev, absolute_index=absolute_index, **more)
    browse.searcher.get_browse_page = get_browse_page
    return browse


def _images_come(window):
    """What the end of the enrichment does: the images are known, and the page is drawn again."""
    window.meta_mgr.nli_cache[PLAIN] = {'images_ext': [{'url': f'https://example.org/{n}'} for n in range(1, 6)]}
    window.browse_load_page()
    _turns()


def test_browse_opens_on_the_image_that_was_shown(window):
    open_in_browse(window, Place(PLAIN, 'T-S 9', 3))
    assert (window.current_browse_sid, window.current_browse_p) == (PLAIN, 3)
    _images_come(window)
    assert window.current_browse_p == 3 and window.combo_browse_page.currentText() == '3'


def test_the_image_is_of_that_opening_alone(window):
    open_in_browse(window, Place(PLAIN, 'T-S 9', 3))
    _go(window)                                             # another manuscript, typed in Browse
    assert (window.current_browse_sid, window.current_browse_p) == ('990000000000002', 1)
    open_in_browse(window, Place(PLAIN, 'T-S 9'))           # no image named
    assert (window.current_browse_sid, window.current_browse_p) == (PLAIN, 1)


def test_a_reader_who_stays_with_an_edit_is_not_moved_then_or_later(window, answers):  # noqa: F811
    _edit_browse(window)
    answers.leave = False
    open_in_browse(window, Place(PLAIN, 'T-S 9', 3))
    assert window.current_browse_sid != PLAIN and window.browse_edit_mode
    answers.leave = True
    _go(window)
    assert window.current_browse_p == 1


def test_an_open_reading_desk_takes_the_manuscript_and_no_image():
    window = SimpleNamespace(browse_reading_desk_active=True)
    with browse_hit.opening_at(window, 3):
        assert browse_hit.image_to_open(window) is None
        window.browse_reading_desk_active = False
        assert browse_hit.image_to_open(window) == 3
    assert browse_hit.image_to_open(window) is None
