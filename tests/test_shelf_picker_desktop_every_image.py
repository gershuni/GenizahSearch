# -*- coding: utf-8 -*-
"""The desktop shelf picker's thumbnails with every image of each manuscript: a tile an image, side by
side, at most eight and then "+42 more"; the pane on the image clicked; the choice kept.

The real dialog on the fixture tree, as tests/test_shelf_picker_desktop_round5.py.
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtGui import QPixmap
from PyQt6.QtTest import QTest

import genizah_core
import desktop.widgets.shelfmark_tree_picker as picker
from tests.shelfmark_tree_fixture import SYS
from tests.test_shelf_picker_desktop_round4 import _close, _open, _switch_picker, _wait
from tests.test_shelf_picker_desktop_round5 import _fresh_thumbnails, _image, _isolated_profile, svc  # noqa: F401

pytestmark = pytest.mark.gui

FIRST, SECOND, THIRD = SYS["as2"][:3]
COUNTS = {FIRST: 2, SECOND: 50, THIRD: 1}


def _url(sid, n):
    return f"https://iiif.nli.org.il/IIIFv21/FL{sid[-6:]}{n:03d}/full/400,/0/default.jpg"


@pytest.fixture
def asked(monkeypatch):
    """The pictures' addresses asked for; the image lists and pictures without the network."""
    asked = []
    monkeypatch.setattr(picker, "_page_pictures", picker.OrderedDict())
    monkeypatch.setattr(picker, "THUMBS_DELAY_MS", 0)
    monkeypatch.setattr(picker, "catalogue", object())
    monkeypatch.setattr(picker, "page_count_of", lambda sid: COUNTS.get(sid, 1))
    monkeypatch.setattr(picker, "_thumbnail_image", lambda sid, _m, width=400: asked.append(sid) or _image(width))
    monkeypatch.setattr(picker, "_load_image", lambda url: (asked.append(url) or _image(400), True))
    monkeypatch.setattr(picker, "_image_list", lambda sid, _m: (
        [_url(sid, n) for n in range(COUNTS.get(sid, 1))], _url(sid, 0), 0))
    genizah_core.save_app_config({picker.STORAGE_KEY: {"view": "gallery", "size": "s"}})
    return asked


def _tiles(dialog, sid):
    return [t for t in _items(dialog) if t.data(picker._ROW).sys_id == sid]


def _items(dialog):
    gallery = dialog.leaf_panel.gallery
    return [gallery.item(i) for i in range(gallery.count())]


def _every(dialog):
    box = dialog.leaf_panel.images_box
    box.setCurrentIndex(1)
    box.activated.emit(1)
    assert _wait(lambda: len(_tiles(dialog, FIRST)) == 2 and _tiles(dialog, FIRST)[1].data(picker._NTH_ROLE))
    assert _wait(lambda: SECOND in dialog._image_lists)


def test_one_image_each_is_the_default_and_every_image_is_side_by_side(svc, asked):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        assert _wait(lambda: _items(dialog))
        assert len(_tiles(dialog, FIRST)) == len(_tiles(dialog, SECOND)) == 1
        assert dialog.leaf_panel.images_box.isVisibleTo(dialog)
        _every(dialog)
        assert [t.data(picker._NTH_ROLE)[1] for t in _tiles(dialog, FIRST)] == ["1/2", "2/2"]
        many = _tiles(dialog, SECOND)
        assert len(many) == 9 and many[-1].data(picker._MORE_ROLE) == "+42 more"
        assert many[7].data(picker._NTH_ROLE)[1] == "8/50"
        assert len(_tiles(dialog, THIRD)) == 1 and not _tiles(dialog, THIRD)[0].data(picker._NTH_ROLE)
        order = [t.data(picker._ROW).sys_id for t in _items(dialog)]
        assert order[:12] == [FIRST] * 2 + [SECOND] * 9 + [THIRD]        # beside each other, in the shelf's order
        assert _wait(lambda: isinstance(_tiles(dialog, FIRST)[1].data(picker._THUMB_ROLE), QPixmap))
        assert _url(FIRST, 1) in asked and _url(SECOND, 8) not in asked
    finally:
        _close(dialog)
    assert genizah_core.load_app_config()[picker.STORAGE_KEY] == {"view": "gallery", "size": "s", "images": "all"}
    dialog = _open(svc, start="vol:100")
    try:                                                                   # kept for the next picker
        assert _wait(lambda: len(_tiles(dialog, FIRST)) == 2)
    finally:
        _close(dialog)


def test_a_click_on_an_image_chooses_its_shelfmark_and_the_pane_opens_there(svc, asked):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        gallery = dialog.leaf_panel.gallery
        verso = _tiles(dialog, FIRST)[1]
        gallery.setCurrentItem(verso)
        gallery.itemClicked.emit(verso)
        pane = dialog.details
        assert _wait(lambda: pane.text is not None and pane.pages)
        assert dialog._chosen_leaf.sys_id == FIRST and pane.page == 1
        assert gallery.currentItem() is verso
        assert all(dialog.leaf_panel.is_current(t.data(picker._ROW)) for t in _tiles(dialog, FIRST))
        assert not dialog.leaf_panel.is_current(_tiles(dialog, THIRD)[0].data(picker._ROW))
        gallery.setCurrentItem(_tiles(dialog, FIRST)[0])
        gallery.itemClicked.emit(_tiles(dialog, FIRST)[0])
        assert _wait(lambda: pane.pages and pane.page == 0)
    finally:
        _close(dialog)


def test_a_microfilm_s_images_are_all_there_in_order_from_the_first(svc, asked, monkeypatch):  # noqa: F811
    """Its one thumbnail is its middle image; every image began there, and the ones before it were missed."""
    monkeypatch.setattr(picker, "_image_list", lambda sid, _m: (
        [_url(sid, n) for n in range(COUNTS.get(sid, 1))], _url(sid, COUNTS.get(sid, 1) // 2), COUNTS.get(sid, 1) // 2))
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        gallery, own = dialog.leaf_panel.gallery, _tiles(dialog, SECOND)[0]
        assert _numbers(dialog, SECOND) == [f"{n}/50" for n in range(1, 9)] + [""]
        assert _tiles(dialog, SECOND)[-1].data(picker._MORE_ROLE) == "+42 more"
        gallery.scrollToItem(own)
        assert _wait(lambda: _url(SECOND, 0) in asked and isinstance(own.data(picker._THUMB_ROLE), QPixmap))
        gallery.itemClicked.emit(own)                       # the tile says 1/50: the pane opens on it
        assert _wait(lambda: dialog.details.pages) and dialog.details.page == 0
        gallery.itemClicked.emit(_tiles(dialog, SECOND)[-1])
        assert _numbers(dialog, SECOND) == [f"{n}/50" for n in range(1, 51)]
        # one image each again: its middle one, the picture asked for by its number, and the pane opens there
        dialog.leaf_panel.set_every(False)
        [one] = _tiles(dialog, SECOND)
        gallery.scrollToItem(one)
        assert _wait(lambda: isinstance(one.data(picker._THUMB_ROLE), QPixmap)) and SECOND in asked
        assert one.data(picker._IMAGE_ROLE) is None and _numbers(dialog, SECOND) == [""]
        dialog._clicked_leaf(_tiles(dialog, FIRST)[0])
        dialog._clicked_leaf(one)
        assert _wait(lambda: len(dialog.details.pages) == 50) and dialog.details.page == 25
    finally:
        _close(dialog)


def _numbers(dialog, sid):
    return [(t.data(picker._NTH_ROLE) or ("", ""))[1] for t in _tiles(dialog, sid)]


def test_the_rest_come_in_place_and_stay_while_the_picker_is_open(svc, asked):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        gallery, all_fifty = dialog.leaf_panel.gallery, [f"{n}/50" for n in range(1, 51)]
        more = _tiles(dialog, SECOND)[-1]
        gallery.scrollToItem(more)
        where = gallery.visualItemRect(more)
        QTest.mouseClick(gallery.viewport(), Qt.MouseButton.LeftButton, pos=where.center())
        assert _numbers(dialog, SECOND) == all_fifty and not dialog.look.isVisible()
        ninth = _tiles(dialog, SECOND)[8]
        assert gallery.visualItemRect(ninth) == where, "the ninth image is where the reader clicked"
        assert _numbers(dialog, FIRST) == ["1/2", "2/2"] and len(_tiles(dialog, THIRD)) == 1
        # and it is a click on that image: its shelfmark is chosen, the pane on it
        assert gallery.currentItem() is ninth and dialog._chosen_leaf.sys_id == SECOND
        assert _wait(lambda: dialog.details.pages and dialog.details.page == 8)
        assert _wait(lambda: isinstance(_tiles(dialog, SECOND)[8].data(picker._THUMB_ROLE), QPixmap))
        dialog.leaf_panel.set_size("m")
        assert _numbers(dialog, SECOND) == all_fifty
        dialog.leaf_panel.set_every(False)
        dialog.leaf_panel.set_every(True)
        assert _numbers(dialog, SECOND) == all_fifty
    finally:
        _close(dialog)


def test_a_double_click_on_the_rest_opens_no_manuscript(svc, asked, monkeypatch):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        picked = []
        monkeypatch.setattr(dialog, "_pick", picked.append)
        gallery = dialog.leaf_panel.gallery
        more = _tiles(dialog, SECOND)[-1]
        gallery.scrollToItem(more)
        at = gallery.visualItemRect(more).center()
        QTest.mouseClick(gallery.viewport(), Qt.MouseButton.LeftButton, pos=at)
        QTest.mouseDClick(gallery.viewport(), Qt.MouseButton.LeftButton, pos=at)
        assert len(_tiles(dialog, SECOND)) == 50 and not picked
        dialog.leaf_panel.opened_at -= 5                                       # later: an image as any other
        QTest.mouseDClick(gallery.viewport(), Qt.MouseButton.LeftButton, pos=at)
        assert [leaf.sys_id for leaf in picked] == [SECOND]
    finally:
        _close(dialog)


def test_several_at_once_every_tile_of_a_ticked_shelfmark_is_ticked(svc, asked):  # noqa: F811
    dialog = _switch_picker(svc)
    try:
        dialog.switch.setChecked(True)
        assert _wait(lambda: _items(dialog))
        _every(dialog)
        dialog.leaf_panel.gallery.itemClicked.emit(_tiles(dialog, SECOND)[-1])          # the rest: nothing ticked
        assert len(_tiles(dialog, SECOND)) == 50
        dialog.leaf_panel.gallery.itemClicked.emit(_tiles(dialog, FIRST)[1])
        assert _wait(lambda: [t.checkState() for t in _tiles(dialog, FIRST)] == [Qt.CheckState.Checked] * 2)
        assert _wait(lambda: dialog.details.pages and dialog.details.page == 1)
        assert _tiles(dialog, THIRD)[0].checkState() == Qt.CheckState.Unchecked
        assert {t.checkState() for t in _tiles(dialog, SECOND)} == {Qt.CheckState.Unchecked}
    finally:
        _close(dialog)


def test_a_list_that_does_not_come_leaves_the_manuscript_its_own_tile(svc, asked, monkeypatch):  # noqa: F811
    monkeypatch.setattr(picker, "_image_list", lambda sid, _m: ([], "", 0))
    genizah_core.save_app_config({picker.STORAGE_KEY: {"view": "gallery", "size": "s", "images": "all"}})
    dialog = _open(svc, start="vol:100")
    try:
        assert _wait(lambda: ("list", SECOND) in dialog._thumb_tries)
        assert len(_tiles(dialog, SECOND)) == 1
        assert not dialog.thumb_sharp(("list", SECOND)) or dialog._retry_timer.isActive()      # asked for again
        assert _wait(lambda: isinstance(_tiles(dialog, SECOND)[0].data(picker._THUMB_ROLE), QPixmap))
    finally:
        _close(dialog)


def test_a_reader_who_stops_below_a_manuscript_s_own_tile_gets_its_images(svc, asked, monkeypatch):  # noqa: F811
    """A grey place in sight asks for its manuscript's list itself: the own tile, far above, never did."""
    lists = []
    monkeypatch.setattr(picker, "page_count_of", lambda sid: 9)
    monkeypatch.setattr(picker, "_image_list", lambda sid, _m: (
        lists.append(sid) or [_url(sid, n) for n in range(9)], _url(sid, 0), 0))
    genizah_core.save_app_config({picker.STORAGE_KEY: {"view": "gallery", "size": "xl", "images": "all"}})
    dialog = _open(svc, start="vol:100")
    try:
        sid = SYS["as2"][5]
        assert _wait(lambda: len(_tiles(dialog, sid)) == 9 and lists)
        assert sid not in lists and _tiles(dialog, sid)[5].data(picker._NTH_ROLE) is None
        gallery = dialog.leaf_panel.gallery
        gallery.scrollToItem(_tiles(dialog, sid)[5], picker.QAbstractItemView.ScrollHint.PositionAtTop)
        assert gallery.visualItemRect(_tiles(dialog, sid)[0]).bottom() < -100, "its own tile is out of sight"
        assert _wait(lambda: sid in dialog._image_lists)
        assert _wait(lambda: isinstance(_tiles(dialog, sid)[5].data(picker._THUMB_ROLE), QPixmap))
        assert _tiles(dialog, sid)[5].data(picker._NTH_ROLE)[1] == "6/9" and lists.count(sid) == 1
        assert gallery.visualItemRect(_tiles(dialog, sid)[5]).intersects(gallery.viewport().rect()), "it stayed there"
    finally:
        _close(dialog)


def test_the_signs_go_on_each_manuscript_s_own_tile(svc, asked, monkeypatch):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        monkeypatch.setattr(picker, "_signs_of", lambda sid: ("pgp",) if sid == THIRD else ())
        dialog.leaf_panel.show_signs()
        signed = [t.data(picker._ROW).sys_id for t in _items(dialog) if t.data(picker._SIGNS_ROLE)]
        assert signed == [THIRD]
    finally:
        _close(dialog)


@pytest.mark.parametrize("view", ["list", "table"])
def test_an_image_that_comes_after_the_tiles_are_gone_is_kept_and_nothing_breaks(svc, asked, view):  # noqa: F811
    dialog = _open(svc, start="vol:100")
    try:
        assert _wait(lambda: _items(dialog))
        _every(dialog)
        url = _url(FIRST, 1)
        assert url in dialog.leaf_panel.pictures
        dialog.leaf_panel.set_view(view)
        assert _wait(lambda: not _items(dialog))
        dialog._gallery_got(("page", url), _image(400), 400)       # its download was under way
        assert picker.cached_page(url)[0] is not None
    finally:
        _close(dialog)


# -- the text and the act buttons follow the image chosen --------------------------------------------------------------

class _Best:
    """The texts: every image of a manuscript has its own, but the third."""

    def manuscript(self, _sid, _lang):
        return None

    def of_image(self, sid, image, _lang):
        return [] if image == 3 else [{"page": image, "text": f"text of {image} of {sid[-4:]}", "credit": None}]


def _box(dialog):
    return dialog.details.textbox.toPlainText()


def test_the_text_and_what_is_handed_on_follow_the_image(svc, asked, monkeypatch):  # noqa: F811
    monkeypatch.setattr(picker, "best_texts", _Best())
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        pane, tile = dialog.details, _tiles(dialog, SECOND)[4]
        assert dialog._handed_on(tile.data(picker._ROW)).get("image") is None
        dialog.leaf_panel.gallery.itemClicked.emit(tile)                       # the fifth image
        assert _wait(lambda: f"text of 5 of {SECOND[-4:]}" in _box(dialog))
        assert dialog._handed_on(dialog._chosen_leaf)["image"] == 5
        pane.step_page(-1)
        assert _wait(lambda: "text of 4" in _box(dialog)) and "text of 5" not in _box(dialog)
        pane.step_page(-1)                                                     # an image without a transcription
        assert _wait(lambda: "No text for this page" in _box(dialog)) and "text of" not in _box(dialog)
        assert dialog._handed_on(dialog._chosen_leaf)["image"] == 3
        dialog._pick(dialog._chosen_leaf)
        assert dialog._selection["image"] == 3 and dialog._selection["sys_id"] == SECOND
    finally:
        _close(dialog)


def test_the_quick_look_hands_on_the_image_it_was_stepped_to(svc, asked, monkeypatch):  # noqa: F811
    monkeypatch.setattr(picker, "best_texts", _Best())
    dialog = _open(svc, start="vol:100")
    try:
        _every(dialog)
        dialog.leaf_panel.gallery.itemClicked.emit(_tiles(dialog, SECOND)[1])
        assert _wait(lambda: len(dialog.details.pages) == 50)
        dialog.quick_look(dialog._chosen_leaf, dialog.details)
        assert dialog.look.page == dialog.look.chosen == 1
        dialog.look.step_page(1)
        dialog.look.step_page(1)
        dialog.look.open_it()
        assert dialog._selection["image"] == 4
    finally:
        _close(dialog)


def test_a_microfilm_opened_on_its_middle_image_shows_its_text_and_is_no_choice(svc, asked, monkeypatch):  # noqa: F811
    middle = {SECOND: 25, FIRST: 1}
    monkeypatch.setattr(picker, "best_texts", _Best())
    monkeypatch.setattr(picker, "_image_list", lambda sid, _m: (
        [_url(sid, n) for n in range(COUNTS.get(sid, 1))], _url(sid, middle.get(sid, 0)), middle.get(sid, 0)))
    dialog = _open(svc, start="vol:100")
    try:
        assert _wait(lambda: len(_tiles(dialog, SECOND)) == 1)
        dialog._clicked_leaf(_tiles(dialog, SECOND)[0])
        assert _wait(lambda: "text of 26" in _box(dialog)) and dialog.details.page == 25
        assert "image" not in dialog._handed_on(dialog._chosen_leaf)           # opens in Browse at the first
        dialog.details.step_page(1)
        assert dialog._handed_on(dialog._chosen_leaf)["image"] == 27
    finally:
        _close(dialog)
