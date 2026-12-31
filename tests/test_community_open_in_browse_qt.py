# -*- coding: utf-8 -*-
"""Open in Browse on the Community tab, for a manuscript or an image without a transcription.

Such a manuscript's pages have no header, which names an image's file for Browse, so the image shown in the
tab was forgotten and Browse opened on the first one. The Browse tab is the real one, the engine's own answer for
such a manuscript too; the index and the server are stand-ins.

Of a manuscript that has a transcription, an image without one opens the page before it, as it does from the
Joins Lab and from a list: the window says which image is shown and why.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from desktop import browse_hit
from desktop.community_tab import open_in_browse
from desktop.join_workbench import JoinWorkbenchWindow
from shared.community import Place
from shared.search_engine import SearchEngine
from tests.test_edit_mode_page_change_qt import (  # noqa: F401  (fixtures)
    _edit_browse, _go, _page, _personal_state_in_tmp, _turns, answers, browse)

pytestmark = pytest.mark.gui

PLAIN = '990000000000009'          # no transcription, five images
PARTLY = '990000000000003'         # of its five images only 2, 3 and 4 have a transcription
SHOWN_INSTEAD = 'Image {} has no transcription; image {} is shown.'


@pytest.fixture
def window(browse, monkeypatch):  # noqa: F811
    engine = SimpleNamespace(meta_mgr=SimpleNamespace(get_meta_for_id=lambda _sid: ('T-S 9', '')))
    indexed = browse.searcher.get_browse_page

    def get_browse_page(sid, p_num=None, next_prev=0, absolute_index=None, **more):
        if sid == PLAIN:
            return SearchEngine._get_metadata_only_browse_page(engine, sid, p_num, absolute_index, next_prev)
        if sid == PARTLY:
            shown = min(4, max(2, (p_num or 1) + next_prev))
            return dict(_page(shown, sid=PARTLY), full_header=f'{PARTLY}_FL{shown}')
        return indexed(sid, p_num=p_num, next_prev=next_prev, absolute_index=absolute_index, **more)
    browse.searcher.get_browse_page = get_browse_page
    browse.searcher.get_browse_page_by_fl = lambda fl, sid: get_browse_page(sid, p_num=int(fl[2:]))
    monkeypatch.setattr(browse, '_extract_fl_id', lambda res: str(res.get('raw_header') or '').partition('_FL')[2] or None)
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


def _from_the_lab(window, page):
    lab = SimpleNamespace(_app=window, searcher=window.searcher)
    JoinWorkbenchWindow._in_browse(lab, {'display': {'id': PARTLY}}, PARTLY, page, '')


@pytest.mark.parametrize('opened', [lambda window, n: open_in_browse(window, Place(PARTLY, 'T-S 3', n)), _from_the_lab],
                         ids=['community', 'joins lab'])
@pytest.mark.parametrize('named, shown', [(5, 4), (1, 2), (3, 3)])
def test_an_image_without_a_transcription_is_said_when_another_is_shown(window, opened, named, shown):
    opened(window, named)
    _turns()
    assert (window.current_browse_sid, window.current_browse_p) == (PARTLY, shown)
    assert window.statusBar().currentMessage() == ('' if named == shown else SHOWN_INSTEAD.format(named, shown))


def test_nothing_is_said_where_no_image_was_named_or_none_has_a_transcription(window):
    open_in_browse(window, Place(PARTLY, 'T-S 3'))
    assert window.current_browse_sid == PARTLY and window.statusBar().currentMessage() == ''
    open_in_browse(window, Place(PLAIN, 'T-S 9', 3))
    assert window.current_browse_p == 3 and window.statusBar().currentMessage() == ''


def test_a_reader_who_stays_with_an_edit_is_told_nothing_of_the_image(window, answers):  # noqa: F811
    _edit_browse(window)
    answers.leave = False
    open_in_browse(window, Place(PARTLY, 'T-S 3', 5))
    assert window.browse_edit_mode and window.statusBar().currentMessage() == ''


@pytest.mark.parametrize('image, said', [(5, SHOWN_INSTEAD.format(5, 4)), ('5', SHOWN_INSTEAD.format(5, 4)), (3, ''), ('', '')])
def test_a_list_entry_of_such_an_image_is_said_in_the_viewer(window, monkeypatch, image, said):
    class Line:
        shown = 'Sys: 3'

        def text(self):
            return self.shown

        def setText(self, text):  # noqa: N802 - Qt API
            self.shown = text
    viewer = SimpleNamespace(lbl_info=Line())
    monkeypatch.setattr(window, '_show_result_dialog', lambda _results, _index: viewer)
    window.lists_mgr = SimpleNamespace(get_item=lambda _id: {'sys_id': PARTLY, 'img': image})
    window.lists_quick_view_by_id('an entry')
    assert viewer.lbl_info.text() == ' | '.join(filter(None, ['Sys: 3', said]))
    monkeypatch.setattr(window, '_show_result_dialog', lambda _results, _index: None)    # the reader kept an edit
    window.lists_quick_view_by_id('an entry')


def test_an_open_reading_desk_takes_the_manuscript_and_no_image():
    window = SimpleNamespace(browse_reading_desk_active=True)
    with browse_hit.opening_at(window, 3):
        assert browse_hit.image_to_open(window) is None
        window.browse_reading_desk_active = False
        assert browse_hit.image_to_open(window) == 3
    assert browse_hit.image_to_open(window) is None
