# -*- coding: utf-8 -*-
"""In the desktop's windows an image is the page's: of its volume and its manuscript, also while the next is on its way.

Each volume of a manuscript has its own pages from 1 and its own list of images at NLI; a library's own list has every
volume's in turn. Browse is the window's own tab (tests/test_edit_mode_page_change_qt.py); nothing touches the network.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from PyQt6.QtCore import QObject, pyqtSignal
from PyQt6.QtTest import QTest

import genizah_app as app
import genizah_core
from desktop import all_pages, reading_desk_images, result_dialog
from desktop.reading_desk_text import desk_text_html
from desktop.viewers import LIST_RETRIES, with_oxford_folio
from genizah_core import tr
from shared import browse_map_utils
from shared.reading_desk_model import ReadingDeskEntry, ReadingDeskState
from tests.test_edit_mode_page_change_qt import _SID, _next_manuscript, _page, _turns, answers, browse  # noqa: F401
from tests.test_exclusion_surfaces import _personal_state_in_tmp  # noqa: F401  (fixture)

pytestmark = pytest.mark.gui

VOLUMES = [{"ie_id": "IE1", "suffix": 1, "transcription_pages": 3}, {"ie_id": "IE2", "suffix": 2, "transcription_pages": 2}]
GET_VOLUMES = genizah_core.get_volumes_for_sys_id           # the fixture below replaces it
NOT_ANSWERING = "The library's image server is not answering."


def _nli(*fls):
    return [{"fl_id": str(fl), "url": f"https://iiif.nli.org.il/IIIFv21/FL{fl}", "label": f"p{fl}"} for fl in fls]


def _own(count):
    return [{"url": f"https://figgy.princeton.edu/{n}", "label": str(n)} for n in range(1, count + 1)]


def _entry(images, volume=1, **more):
    return {"sys_id": _SID, "marc": {}, "shelfmark": "T-S 1", "images_nli": images, "images_nli_volume": volume,
            "nli_images_unanswered": False, **more}


@pytest.fixture
def w(browse, monkeypatch):  # noqa: F811
    """Browse on page 1 of a manuscript of two volumes, its image pane open."""
    monkeypatch.setattr(browse_map_utils._load_ie_volume_map, "_cache", {_SID: {"volumes": VOLUMES}}, raising=False)
    monkeypatch.setattr(genizah_core, "get_volumes_for_sys_id", GET_VOLUMES)
    viewer = browse.browse_viewer
    monkeypatch.setattr(viewer, "_show_from_memory", lambda _at: False)
    monkeypatch.setattr(viewer, "_execute_set_page", lambda: None)
    browse.asked, browse.manifests = [], []
    browse._browse_enrich_gen = 0
    browse._start_browse_enrichment = lambda sid, is_part=False: browse.asked.append((sid, browse.current_browse_volume_ie))
    browse._refresh_browse_images_for_volume = browse.manifests.append
    browse.btn_b_toggle_img.setEnabled(True)
    browse.btn_b_toggle_img.setChecked(True)
    viewer.setVisible(True)
    browse.show()
    _turns()
    return browse


def _shown(window):
    viewer = window.browse_viewer
    return viewer.active_list[viewer.current_idx]["url"].rsplit("/", 1)[-1] if viewer._wanted_page_url else None


def _says(window):
    return window.browse_viewer.scroll_area._msg_item.text()


def _open(window, entry):
    window.meta_mgr.nli_cache[_SID] = entry
    window._browse_show_images(_SID, entry, "T-S 1")


# -- opening a page of a later volume -------------------------------------------------------------------

def test_a_page_of_a_later_volume_opened_by_its_number_asks_for_that_volumes_images(w):
    w.searcher.get_browse_page_by_fl = lambda _fl, _sid: {**_page(1), "volume_ie": "IE2", "fl_id": "FL8"}
    w.browse_sys_input.setText(_SID)
    w.browse_fl_input.setText("FL8")
    w._set_last_browse_field("fl")
    w.browse_load()
    assert w.asked == [(_SID, "IE2")] and w.current_browse_volume_ie == "IE2"


def test_the_volume_of_a_page_is_told_only_where_there_are_several(w):
    of = app.GenizahGUI._browse_volume_of
    assert of(_SID, {"ie_id": "IE2"}) == "IE2" and of("990000000000002", {"ie_id": "IE2"}) is None
    assert of(_SID, None) is None and of(_SID, {}) is None


def test_images_of_another_volume_are_fetched_again_and_not_shown(w):
    w.current_browse_volume_ie = "IE2"
    _open(w, _entry(_nli(1, 2, 3)))
    assert w.manifests == ["IE2"] and _shown(w) is None
    _open(w, _entry(_nli(8, 9), volume=2))
    assert w.manifests == ["IE2"] and _shown(w) == "FL8"


# -- between two manuscripts, or volumes ---------------------------------------------------------------

@pytest.mark.parametrize("record, asked, manifests", [({"marc": {}}, [], ["IE2"]), ({}, [(_SID, "IE2")], [])],
                         ids=["the record is here", "the record is on its way"])
def test_the_images_go_when_another_volume_is_chosen(w, record, asked, manifests):
    w.current_browse_volume_ie = "IE1"
    _open(w, _entry(_nli(1, 2, 3)))
    assert _shown(w) == "FL1"
    w.meta_mgr.nli_cache[_SID] = record
    w.combo_browse_volume.blockSignals(True)
    w.combo_browse_volume.clear()
    for volume in VOLUMES:
        w.combo_browse_volume.addItem(volume["ie_id"], volume["ie_id"])
    w.combo_browse_volume.blockSignals(False)
    w._on_browse_volume_changed(1)
    assert _shown(w) is None and w.browse_viewer.active_list == [] and _says(w) == tr("Loading...")
    assert w.asked == asked and w.manifests == manifests


def test_the_images_go_when_the_reader_turns_into_the_next_manuscript(w):
    _open(w, _entry(_nli(1, 2, 3)))
    w.current_browse_p, w.current_browse_internal_idx = 3, 2
    w._browse_cross = lambda *_a: _page(1, sid="990000000000002")
    seen = []
    render = w.browse_render_page
    w.browse_render_page = lambda page: (seen.append(list(w.browse_viewer.active_list)), render(page))
    w.browse_navigate(1)
    assert seen == [[]] and w.current_browse_sid == "990000000000002" and w.asked[-1][0] == "990000000000002"


def test_a_record_that_did_not_come_leaves_no_loading_on_the_image(w):
    w.browse_viewer.let_go()
    assert _says(w) == tr("Loading...")
    w.on_browse_enriched_loaded(_SID, {}, gen=7)            # an older request's
    assert _says(w) == tr("Loading...")
    w.on_browse_enriched_loaded(_SID, {}, gen=0)
    assert _says(w) == tr("No images available")


def test_a_volumes_list_that_came_while_the_desk_is_open_is_drawn_when_it_is_left(w):
    w.meta_mgr.nli_cache[_SID] = _entry(_nli(1, 2, 3))
    w.current_browse_volume_ie, w.browse_reading_desk_active, w._browse_viewer_owed = "IE2", True, None
    w._on_volume_manifest_loaded(_SID, "IE2", {"images_nli": _nli(8, 9), "suffix": 2}, 0, "IE2")
    w.browse_reading_desk_active = False
    assert w._browse_viewer_owed == _SID and _shown(w) is None
    del w.meta_mgr.nli_cache[_SID]                          # let go of meanwhile
    w._on_volume_manifest_loaded(_SID, "IE2", {"images_nli": _nli(8, 9), "suffix": 2}, 0, "IE2")
    assert w.asked == [(_SID, "IE2")]


# -- the image pane closed and opened -------------------------------------------------------------------

def test_an_image_pane_opened_again_shows_the_page_on_show(w):
    _open(w, _entry(_nli(1, 2, 3)))
    w.btn_b_toggle_img.click()
    w.browse_render_page(_page(2))
    assert w.browse_viewer.isHidden()
    w.btn_b_toggle_img.click()
    assert _shown(w) == "FL2"
    w.browse_render_page(_page(3))
    generation = w.browse_viewer._load_generation
    w.btn_b_toggle_img.click()
    w.btn_b_toggle_img.click()                              # nothing missed: nothing drawn again
    assert w.browse_viewer._load_generation == generation


# -- a library that photographed fewer pages, or another volume --------------------------------------------

def test_a_library_that_ends_before_the_page_gives_it_no_image(w):
    entry = _entry([], images_ext=_own(2), external_provider="jts", nli_images_unanswered=True)
    monkey = w.browse_viewer
    _open(w, entry)
    assert _shown(w) == "1" and not monkey._list_timer.isActive()
    for _ in range(2):                                      # as often as the reader comes to it
        w.browse_render_page(_page(3))
        assert _shown(w) is None and tr(NOT_ANSWERING) in _says(w) and monkey._list_timer.isActive()
        assert monkey.current_idx == 2                      # nothing of the list is the page's
        w.browse_render_page(_page(2))
        assert _shown(w) == "2"
    w.current_browse_p = 3
    entry["nli_images_unanswered"] = False                  # NLI has no list
    _open(w, entry)
    assert _shown(w) is None and _says(w) == tr("No images available") and not monkey._list_timer.isActive()


def test_the_asking_goes_on_while_nli_is_silent_and_stops(w):
    entry = _entry([], images_ext=_own(2), external_provider="jts", nli_images_unanswered=True)
    w.browse_viewer.text_page = w.current_browse_p = 3
    for _ in range(LIST_RETRIES):
        _open(w, entry)
        assert w.browse_viewer._list_timer.isActive()
        w.browse_viewer._list_timer.stop()
        w.browse_viewer._ask_for_the_list()
    _open(w, entry)
    assert not w.browse_viewer._list_timer.isActive() and tr(NOT_ANSWERING) in _says(w)
    _open(w, {**entry, "images_nli_volume": 2})             # another volume's list is another list
    assert w.browse_viewer._list_timer.isActive()


def test_from_a_page_the_library_has_no_image_of_the_other_list_opens_at_the_page(w):
    entry = _entry(_nli(1, 2, 3), images_ext=_own(2), external_provider="cambridge",
                   cambridge_alignment={"verdict": "aligned"})
    w.browse_viewer.text_page = 3
    w.browse_viewer.load_images(entry, None)
    combo = w.browse_viewer.combo_source
    assert _shown(w) is None and w.browse_viewer.current_source == "ext"
    combo.setCurrentIndex(combo.findData("nli"))
    assert _shown(w) == "FL3"


def test_a_librarys_list_is_cut_to_the_volume_and_never_whole(monkeypatch):
    monkeypatch.setattr(genizah_core, "get_volumes_for_sys_id", lambda _sid: VOLUMES)
    cut = app.GenizahGUI._library_images_of
    assert cut(_SID, "IE1", _own(5)) == _own(5)[:3] and cut(_SID, "IE2", _own(5)) == _own(5)[3:]
    assert cut(_SID, "IE2", _own(4)) == _own(4)[3:] and cut(_SID, "IE2", _own(3)) == []
    monkeypatch.setattr(genizah_core, "get_volumes_for_sys_id", lambda _sid: [])
    assert cut(_SID, "IE2", _own(5)) == _own(5)


def test_nlis_image_beside_a_cambridge_list_is_the_pages_own_volumes_and_fetches_nothing():
    window = SimpleNamespace(current_browse_volume_ie="IE1", meta_mgr=None)
    url = app.GenizahGUI._build_nli_iiif_url_for_page
    assert "/FL9/" in url(window, _SID, 1, listed=_nli(8, 9)) and url(window, _SID, 2, listed=_nli(8, 9)) is None
    assert url(window, _SID, 0, listed=[]) is None


def test_the_puzzle_takes_no_image_for_a_page_that_has_none(w):
    _open(w, _entry(_nli(1, 2)))
    taken = []
    w.add_to_puzzle = lambda *what: taken.append(what[2:])
    w._browse_add_to_puzzle()
    w.browse_render_page(_page(3))
    w._browse_add_to_puzzle()
    assert taken == [("p1", "1"), ("1r", None)]


# -- the Manuscript Viewer -----------------------------------------------------------------------------

def test_a_page_whose_images_are_known_drops_the_answer_still_on_its_way(monkeypatch):
    dropped = []
    dialog = SimpleNamespace(enrich_worker=SimpleNamespace(finished_signal=SimpleNamespace(disconnect=dropped.append)),
                             on_enriched_data_loaded="slot")
    result_dialog.ResultDialog._drop_enrichment(dialog)
    assert dropped == ["slot"]
    # It is dropped where the known images are shown, not only where others are asked for.
    order = []
    monkeypatch.setattr(result_dialog, "_cached_meta_needs_enrichment", lambda *_a: False)
    host = MagicMock(current_sys_id=_SID, ext_data=None)
    host._drop_enrichment = lambda: order.append("dropped")
    host.on_enriched_data_loaded = lambda *_a: order.append("shown")
    result_dialog.ResultDialog._rd_start_metadata(host)
    assert order == ["dropped", "shown"]


def test_the_verso_of_a_folio_and_the_page_of_a_volume(w):
    dialog = SimpleNamespace(ms_viewer=SimpleNamespace(text_page=0), _app=w, current_sys_id=_SID, current_p_num=2,
                             current_internal_idx=1, _images_volume=lambda: "IE2")
    page = result_dialog.ResultDialog._images_of_the_page
    entry = _entry(_nli(8, 9), volume=2, images_ext=_own(5), external_provider="jts")
    images, index, folio = page(dialog, entry, "Ms. 1")
    assert images["images_ext"] == _own(5)[3:] and index == 1 and folio is None and dialog.ms_viewer.text_page == 2
    sides = [{"url": f"{n}{s}", "label": f"{n}{s}", "folio_num": n} for n in (26, 27) for s in "ab"]
    dialog._images_volume = lambda: None
    _images, index, folio = page(dialog, {"images_ext": sides, "external_provider": "oxford"}, "MS. Heb. d. 29/27")
    assert (folio, sides[index]["label"]) == (27, "27b")


# -- the Reading Desk ----------------------------------------------------------------------------------

def _desk_page(volume, n):
    return {"p_num": n, "text": f"volume {volume} page {n}", "full_header": f"{_SID}_IE{volume}_P00000{n}_FL{volume}{n}",
            "fl_id": f"{volume}{n}"}


@pytest.mark.parametrize("entry, index, text", [
    (_entry(_nli(91, 92), volume=2), 1, "volume 2 page 2"),
    (_entry(_nli(91, 92, 93)), 1, "volume 1 page 2"),
    (_entry([], images_ext=_own(5)), 4, "volume 2 page 2"),
    (_entry([], images_ext=_own(6)), 5, None),
], ids=["the second volume's", "the first volume's", "the library's", "past the library's"])
def test_the_desk_shows_an_image_beside_its_own_volumes_page(w, entry, index, text):
    pages = [_desk_page(1, 1), _desk_page(1, 2), _desk_page(1, 3), _desk_page(2, 1), _desk_page(2, 2)]
    w.browse_reading_desk_state = state = ReadingDeskState()
    state.entries.append(ReadingDeskEntry(sys_id=_SID, shelfmark="T-S 1", pages=pages))
    state.image_view, state.image_shown = "one", f"{_SID}:{index}"
    w.meta_mgr.nli_cache[_SID] = entry
    w._browse_rd_is_document = lambda: False
    shown = w._browse_rd_shown_image()
    html = desk_text_html(state, shown=shown, document={}, tr=tr, theme_of=w)[1]
    assert html == ([text] if text else [])


def test_the_desk_says_why_a_fragment_has_no_image_and_takes_none_of_another_volumes():
    assert reading_desk_images.fragment_image_list({"fl_ids": ["FL5"], "images_nli_volume": 1})
    assert reading_desk_images.fragment_image_list({"fl_ids": ["FL5"], "images_nli_volume": 2}) == []
    pane = reading_desk_images.ReadingDeskImagePane(puzzle_options=None)
    pane.set_desk(ReadingDeskState(), {}, pending=["1"], silent=["1", "2"])
    assert [pane._why_none([sid]) for sid in "123"] == [
        tr("Loading..."), tr(NOT_ANSWERING), tr("No images available")]
    pane.deleteLater()


def test_the_desk_asks_again_for_a_list_that_did_not_come(w, monkeypatch):
    started = []

    class _Thread:
        def __init__(self, _manager, sid, suffix=1):
            self.asked, self.slots = (sid, suffix), []
            self.finished_signal = SimpleNamespace(connect=self.slots.append)
            self.finished = SimpleNamespace(connect=lambda _f: None)
            started.append(self)

        def start(self):
            pass

        def isRunning(self):
            return False

        def isFinished(self):
            return True

        def deleteLater(self):
            pass
    monkeypatch.setattr(app, "EnrichMetadataThread", _Thread)
    monkeypatch.setattr("desktop.viewers.LIST_RETRY_MS", 1)
    w.browse_reading_desk_active, w._browse_rd_enrich_threads, w._browse_rd_asked = True, {}, {}
    w._browse_rd_render_images = lambda *_a: None
    w.browse_reading_desk_state = ReadingDeskState()
    w.browse_reading_desk_state.entries.append(ReadingDeskEntry(sys_id=_SID, shelfmark="T-S 1"))
    w.meta_mgr.nli_cache[_SID] = silent = _entry([], volume=2, nli_images_unanswered=True)
    w._browse_rd_enrich_entry(_SID, volume_ie="IE2")

    def answered(entry=silent):
        for slot in started[-1].slots:
            slot(_SID, entry)
        QTest.qWait(30)
    for _ in range(LIST_RETRIES + 2):
        answered()
    assert [thread.asked for thread in started] == [(_SID, 2)] * (LIST_RETRIES + 1)
    w._browse_rd_ask_again(_SID, "IE1")                     # another volume's list is another list
    QTest.qWait(30)
    assert started[-1].asked == (_SID, 1) and len(started) == LIST_RETRIES + 2
    answered(_entry(_nli(1)))                               # it came: a later silence is waited for anew
    assert w._browse_rd_asked == {(_SID, "IE2"): LIST_RETRIES}
    w._browse_rd_ask_again(_SID, "IE1")
    w.browse_reading_desk_state = ReadingDeskState()        # left meanwhile, and the manuscript is on another desk
    w.browse_reading_desk_state.entries.append(ReadingDeskEntry(sys_id=_SID, shelfmark="T-S 1"))
    QTest.qWait(30)
    assert len(started) == LIST_RETRIES + 2
    w._browse_rd_asked.clear()
    w._browse_rd_ask_again(_SID, "IE1")                     # so for one taken off the desk and put on it again
    w.browse_reading_desk_state.entries[:] = [ReadingDeskEntry(sys_id=_SID, shelfmark="T-S 1")]
    QTest.qWait(30)
    assert len(started) == LIST_RETRIES + 2


def test_an_entry_that_does_not_say_its_volume_gives_the_desk_no_image(w):
    w.browse_reading_desk_state = ReadingDeskState()
    w.browse_reading_desk_state.entries.append(ReadingDeskEntry(sys_id=_SID, shelfmark="T-S 1"))
    w.meta_mgr.nli_cache[_SID] = entry = _entry(_nli(1, 2, 3))
    assert len(w._browse_rd_image_lists()[_SID]) == 3
    del entry["images_nli_volume"]                          # an earlier version's
    assert w._browse_rd_image_lists() == {_SID: []}


# -- an Oxford folio: its list is the whole part's ----------------------------------------------------------

def _sides(*folios):
    return [{"url": f"{n}{s}", "label": f"{n}{s}", "folio_num": n} for n in folios for s in "ab"]


@pytest.mark.parametrize("volume, page, label", [("IE1", 1, "19a"), ("IE1", 2, "19b"), ("IE2", 1, "20a"), ("IE2", 2, "20b")])
def test_an_oxford_page_is_found_in_its_part_by_its_folio_and_its_side(w, volume, page, label):
    entry = _entry([], images_ext=_sides(18, 19, 20), external_provider="oxford")
    shown, index, folio = w._browse_image_choice(_SID, entry, "MS heb. d.50/19", page, volume)
    assert (shown["images_ext"][index]["label"], folio) == (label, int(label[:2]))
    assert len(shown["images_ext"]) == 6                    # nothing is cut off by the volume


def test_nlis_list_beside_an_oxford_volume_is_that_volumes(w):
    """The reader may choose it, and the viewer goes over to it where the Bodleian does not answer."""
    known = {1: _nli(1, 2)}
    w.meta_mgr.nli_images_of = lambda _sid, suffix: known.get(suffix, [])
    w.meta_mgr.get_meta_for_id = lambda _sid: ("MS heb. d.50/19", "")
    w.meta_mgr.nli_cache[_SID] = _entry(_nli(1, 2), images_ext=_sides(18, 19, 20), external_provider="oxford", oxford_part_id="p",
                                        oxford_part_metadata={"folio_range": [18, 20]})
    w.current_browse_volume_ie = "IE1"
    w.browse_render_page(_page(1))
    assert _label(w) == "19a" and len(w.browse_viewer.images_nli) == 2
    w.current_browse_volume_ie = "IE2"
    for listed in ([], _nli(8, 9)):
        known[2] = listed
        w.browse_viewer.let_go()
        w.browse_render_page(_page(1))
        assert _label(w) == "20a" and w.browse_viewer.images_nli == listed


def test_a_folio_the_parts_list_lacks_is_added_and_opens_at_its_side(monkeypatch):
    monkeypatch.setattr("desktop.viewers._generate_oxford_dynamic_url", lambda _part, folio, side: f"{folio}{side}")
    meta = {"oxford_part_id": "p", "oxford_part_metadata": {"folio_range": [1, 9]}}
    for side, label in enumerate(("7a", "7b")):
        images, index = with_oxford_folio(meta, _sides(1), 7, 0, side=side)
        assert images[index]["label"] == label


def test_a_fragment_number_of_another_library_is_no_folio(w):
    entry = _entry([], images_ext=_own(2), external_provider="manchester")
    _meta, index, folio = w._browse_image_choice("990053787600205171", entry, "Ms. heb. 2110b.13", 2, None)
    assert (index, folio) == (1, None)


# -- a side Cambridge did not photograph ------------------------------------------------------------------

@pytest.fixture
def cambridge(w, monkeypatch):
    """Pages 1r, 1v, 2r of which Cambridge has 1r and 2r."""
    places = {0: {"canvas_index": 0}, 2: {"canvas_index": 1}}
    monkeypatch.setattr("shared.nli_crossref_service.resolve_cambridge_canvas_for_page",
                        lambda _sid, page, _images, svc=None: places.get(page))
    w._nli_crossref_service = object()
    images = [{"url": f"https://images.lib.cam.ac.uk/iiif/{n}.jp2", "label": n} for n in ("1r", "2r")]
    return lambda *fls, **more: _entry(_nli(*fls), images_ext=images, external_provider="cambridge", **more)


def _label(window):
    viewer = window.browse_viewer
    return viewer.active_list[viewer.current_idx]["label"] if viewer._wanted_page_url else None


@pytest.mark.parametrize("more", [{}, {"cambridge_alignment": {"verdict": "misaligned"}}], ids=["no verdict", "misaligned"])
def test_a_side_cambridge_did_not_photograph_has_no_image_of_another_side(w, cambridge, more):
    entry = cambridge(nli_images_unanswered=True, **more)
    for page, label in ((1, "1r"), (2, None), (3, "2r"), (2, None), (1, "1r")):
        w.current_browse_p = page
        _open(w, entry)
        assert _label(w) == label, page


def test_turning_the_pages_of_a_cambridge_list_goes_by_the_side(w, cambridge):
    _open(w, cambridge(nli_images_unanswered=True))
    for page, label in ((2, None), (3, "2r"), (2, None), (1, "1r")):
        w.browse_render_page(_page(page))
        assert _label(w) == label, page
    assert len(w.browse_viewer.images_ext) == 2


def test_nlis_image_stands_in_for_the_side_cambridge_lacks(w, cambridge):
    aligned = {"cambridge_alignment": {"verdict": "aligned"}}
    _open(w, cambridge(1, 2, 3, **aligned))
    for page, label in ((2, "p2"), (3, "2r"), (2, "p2"), (1, "1r"), (4, None), (3, "2r")):
        w.browse_render_page(_page(page))
        assert _label(w) == label, page


def test_so_where_the_reader_chose_cambridges_list_over_nlis(w, cambridge):
    _open(w, cambridge(1, 2, 3, 4, cambridge_alignment={"verdict": "misaligned"}))
    viewer = w.browse_viewer
    assert _label(w) == "p1"
    viewer.combo_source.setCurrentIndex(viewer.combo_source.findData("ext"))
    for page, label, source in ((2, "p2", "nli"), (3, "2r", "ext"), (2, "p2", "nli"), (4, "p4", "nli"), (1, "1r", "ext"),
                                (5, None, "ext"), (1, "1r", "ext")):
        w.browse_render_page(_page(page))
        assert (_label(w), viewer.current_source) == (label, source), page


def _choose(viewer, source):
    viewer.combo_source.setCurrentIndex(viewer.combo_source.findData(source))


def test_the_other_list_chosen_shows_the_side_the_text_is_of(w, cambridge):
    """Of 1r, 1v, 2r, 2v Cambridge has the rectos: a place scaled from two images to four is another side's."""
    _open(w, cambridge(1, 2, 3, 4, cambridge_alignment={"verdict": "misaligned"}))
    viewer = w.browse_viewer
    _choose(viewer, "ext")
    for page, own, nlis in ((3, "2r", "p3"), (1, "1r", "p1"), (3, "2r", "p3")):
        w.browse_render_page(_page(page))
        assert _label(w) == own, page
        _choose(viewer, "nli")
        assert (_label(w), viewer.current_source) == (nlis, "nli"), page
        _choose(viewer, "ext")
        assert (_label(w), viewer.current_source) == (own, "ext"), page
    _choose(viewer, "nli")
    w.browse_render_page(_page(2))
    assert _label(w) == "p2"
    _choose(viewer, "ext")                                  # Cambridge did not photograph 1v
    assert _label(w) is None and _says(w) == tr("No images available")
    _choose(viewer, "nli")
    assert _label(w) == "p2"


def test_where_cambridges_sides_are_not_known_the_lists_go_by_the_place(w, cambridge, monkeypatch):
    monkeypatch.setattr("shared.nli_crossref_service.resolve_cambridge_canvas_for_page",
                        lambda _sid, page, _images, svc=None: {"degraded": True})
    _open(w, cambridge(1, 2, 3, 4, cambridge_alignment={"verdict": "misaligned"}))
    for page, own in ((2, "2r"), (4, None)):
        w.browse_render_page(_page(page))
        _choose(w.browse_viewer, "ext")
        assert _label(w) == own, page
        _choose(w.browse_viewer, "nli")
        assert _label(w) == f"p{page}"


def test_back_from_nlis_list_the_page_is_found_by_its_side(w, cambridge, monkeypatch):
    """Pages 1r, 1v, 2r, 2v of which Cambridge has all but the first; the last's side is not known."""
    entry = cambridge(1, 2, 3, 4, cambridge_alignment={"verdict": "aligned"})
    entry["images_ext"] = [{"url": f"https://images.lib.cam.ac.uk/iiif/{n}.jp2", "label": n} for n in ("1v", "2r", "2v")]
    places = {1: {"canvas_index": 0}, 2: {"canvas_index": 1}, 3: {"degraded": True}}
    monkeypatch.setattr("shared.nli_crossref_service.resolve_cambridge_canvas_for_page",
                        lambda _sid, page, _images, svc=None: places.get(page))
    w.current_browse_p = 1
    _open(w, entry)
    assert _label(w) == "NLI" and len(w.browse_viewer.images_ext) == 4      # NLI's image, put after Cambridge's
    for page, label in ((2, "1v"), (1, "p1"), (2, "1v"), (3, "2r"), (4, "p4")):
        w.browse_render_page(_page(page))
        assert _label(w) == label, page


# -- the result window between two manuscripts -------------------------------------------------------------

def _dialog(entry):
    calls = []
    host = MagicMock(current_sys_id=_SID, ext_data=None, calls=calls, _app=SimpleNamespace())
    host.meta_mgr.nli_cache = {_SID: entry} if entry else {}
    host.meta_mgr.fetch_nli_data = lambda _sid: {}
    host.ms_viewer = SimpleNamespace(let_go=lambda: calls.append("let go"), active_list=[],
                                     load_images=lambda meta, index: calls.append(("shown", meta, index)))
    host._enrich = lambda: calls.append("asked")
    host.on_enriched_data_loaded = lambda _sid, _meta: calls.append("known shown")
    return host


def test_the_image_of_the_page_before_goes_while_the_next_is_fetched(monkeypatch):
    start = result_dialog.ResultDialog._rd_start_metadata
    monkeypatch.setattr(result_dialog, "_cached_meta_needs_enrichment", lambda _m, _s, meta, _v: not meta)
    for entry, calls in ((None, ["let go", "asked"]), (_entry(_nli(1)), ["known shown"]),
                         (_entry([], images_ext=_own(1), nli_images_unanswered=True), ["known shown", "asked"])):
        host = _dialog(entry)
        start(host)
        assert host.calls == calls


def test_a_record_that_does_not_come_leaves_no_loading_in_the_result_window():
    came = result_dialog.ResultDialog.on_enriched_data_loaded
    host = _dialog(None)
    came(host, "another", {})
    assert host.calls == []
    came(host, _SID, {})
    assert host.calls == [("shown", {}, None)]
    host.calls.clear()
    host.ms_viewer.active_list = _own(1)                    # its images are known, and stay
    came(host, _SID, {})
    assert host.calls == []


# -- All pages: every volume's list -------------------------------------------------------------------------

@pytest.mark.parametrize("answered", ["now", "an old copy", "no"])
def test_all_pages_asks_for_the_lists_of_the_volumes_not_known(w, monkeypatch, answered):
    started = []

    class _Lister(QObject):
        finished_signal = pyqtSignal(str, str, dict)

        def __init__(self, _manager, sid, ie, suffix):
            super().__init__()
            self.asked = (sid, ie, suffix)
            started.append(self)

        def start(self):
            pass
    retired = []
    monkeypatch.setattr(all_pages, "VolumeManifestThread", _Lister)
    monkeypatch.setattr(all_pages, "_retire_worker", lambda worker, *_signals: retired.append(worker))
    known = {1: _nli(1, 2, 3)}
    w.meta_mgr.nli_images_of = lambda _sid, suffix: known.get(suffix, [])
    w.meta_mgr.nli_cache[_SID] = _entry(_nli(1, 2, 3))
    w.searcher.get_full_manuscript.return_value = [_desk_page(1, 1), _desk_page(1, 2), _desk_page(2, 1), _desk_page(2, 2)]
    w.btn_b_all.setEnabled(True)
    w.btn_b_all.click()
    _turns()
    [lister] = started
    assert lister.asked == (_SID, "IE2", 2)
    view = all_pages.view(w)
    assert all_pages.page_image(w, view.pages[2])[0].count("FL21")      # by its own number meanwhile
    drawn = []
    view.pane.images_changed.connect(lambda: drawn.append(True))
    if answered == "now":
        known[2] = _nli(8, 9)
    lister.finished_signal.emit(_SID, "IE2", {"images_nli": _nli(8, 9)} if answered == "an old copy" else {})
    assert ("FL21" if answered == "no" else "FL8") in all_pages.page_image(w, view.pages[2])[0]
    assert drawn and retired == [lister]                                # the pages take their images
    view.refresh()
    assert len(started) == 1                                            # asked for once, answered or not
