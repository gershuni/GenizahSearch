# -*- coding: utf-8 -*-
"""The scale bar where Browse shows several images: All pages and the Reading Desk (desktop/image_scale.py::Bars)."""
from __future__ import annotations

import pytest

from shared.image_scale import PhotoSize
from tests.test_desktop_all_pages_qt import opened  # noqa: F401  (fixtures)
from tests.test_desktop_reading_desk_bar_qt import OTHER, desk  # noqa: F401
from tests.test_edit_mode_page_change_qt import _SID, answers, browse  # noqa: F401
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: F401
from tests.test_word_places_views_qt import _arrive, _images_to, _load, pages, two  # noqa: F401

from desktop import all_pages, image_scale, word_places
from PyQt6.QtTest import QTest

pytestmark = pytest.mark.gui


@pytest.fixture(autouse=True)
def sizes(monkeypatch):
    """What each (manuscript, page) covers; the images of these tests are two to one."""
    known: dict = {}
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.setattr(word_places, "file_is_here", lambda: True)
    monkeypatch.setattr(image_scale, "_by_hand", None)
    monkeypatch.setattr(image_scale, "get_volumes_for_sys_id", lambda _sid: [])
    monkeypatch.setattr(image_scale, "page_photo_size",
                        lambda sys_id, p_num, _total, **_k: PhotoSize(known[sys_id, p_num], known[sys_id, p_num] / 2)
                        if (sys_id, p_num) in known else None)
    return known


def _scale(viewer):
    return viewer.findChild(image_scale.ImageScale) if viewer is not None else None


def _drawn(scale):
    scale.view.repaint()
    scale.over.repaint()
    return scale.over.bar if not scale.over.isHidden() else None


def test_each_page_of_all_pages_has_its_own_bar(sizes, pages, opened):  # noqa: F811
    sizes.update({(_SID, 1): 200.0, (_SID, 2): 90.0})
    for n in range(2):
        _arrive(opened, n)
    pane = all_pages.view(opened).pane
    first, second = (_scale(block.viewer) for block in pane.blocks[:2])
    assert (first.mm, second.mm) == (200.0, 90.0) and _drawn(first) and not first.tools
    assert first.over.bar[1].width() == pytest.approx(first.over.bar[0] * first.pixels() / 200.0)
    pane.blocks[0].url = "https://nli/another.jpg"          # another image stands in for the page's
    pane.images_changed.emit()
    QTest.qWait(40)
    assert first.mm == 0 and _drawn(first) is None and second.mm == 90.0


def test_an_image_let_go_and_fetched_again_has_its_bar(sizes, pages, opened):  # noqa: F811
    sizes[_SID, 1] = 200.0
    _arrive(opened, 0)
    _images_to(opened, 8)
    _images_to(opened, 0)
    _arrive(opened, 0)
    scale = _scale(all_pages.view(opened).pane.blocks[0].viewer)
    assert scale.mm == 200.0 and len(scale.view.findChildren(image_scale.ImageScale)) == 1


def test_the_desks_images_have_the_bar_of_their_own_manuscript(sizes, two):  # noqa: F811
    w, _places, _service = two
    sizes.update({(sid, n): mm for sid, mm in ((_SID, 200.0), (OTHER, 120.0)) for n in (1, 2)})
    w.browse_viewer.image_scale.reader._read.clear()        # asked before the sizes were there
    _load(w)
    found = {}
    pane = w._browse_rd_image_scroll
    for key, viewer in pane._stack_viewers.items():
        if _scale(viewer) is not None and viewer._pixmap:
            found.setdefault(key.split(":")[0], set()).add(_scale(viewer).mm)
    assert found == {_SID: {200.0}, OTHER: {120.0}}


def test_switched_off_the_views_have_nothing(monkeypatch, sizes, pages, opened):  # noqa: F811
    _arrive(opened, 0)
    viewer = all_pages.view(opened).pane.blocks[0].viewer
    assert _scale(viewer) is not None
    opened.btn_b_all.click()
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    opened.btn_b_all.click()
    _arrive(opened, 0)
    assert _scale(all_pages.view(opened).pane.blocks[0].viewer) is None
