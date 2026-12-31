# -*- coding: utf-8 -*-
"""A page in the desktop app has its own image or none, never another page's.

- NLI's images are the pages' in the order of its own list; by their numbers the order is another one in some
  manuscripts, and each page had another's image.
- A list that did not come because NLI is not answering: the one kept from before, else a sentence that says so, and
  the list is asked for again. The one image the catalogue record names (often the binding) stood on every page.
- Where NLI has no list, that image is the first page's of the first volume. A page past the list has none.
- A later volume whose list did not come does not keep the first one's images; the Manuscript Viewer and All pages
  ask by the page's volume.
Nothing touches the network.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
import requests
from PyQt6.QtTest import QTest

import shared.nli_circuit_breaker as br
import shared.nli_metadata_store as store
from desktop import all_pages, gui_threads, result_dialog, viewers
from desktop.reading_desk_images import fragment_image_list
from desktop.viewers import LIST_RETRIES, ManuscriptViewerWidget
from genizah_core import tr
from shared import browse_map_utils, metadata_manager as mm_mod
from shared.metadata_manager import MetadataManager

pytestmark = pytest.mark.gui

SID = "990012345670205171"
VOLUMES = [{"ie_id": "IE1", "suffix": 1, "transcription_pages": 3}, {"ie_id": "IE2", "suffix": 2, "transcription_pages": 2}]
NOT_ANSWERING = "The library's image server is not answering."


def _manifest(*fls):
    return {"attribution": "NLI", "sequences": [{"canvases": [
        {"label": f"p{n}", "images": [{"resource": {"service": {"@id": f"https://iiif.nli.org.il/IIIFv21/FL{fl}"}}}]}
        for n, fl in enumerate(fls, 1)]}]}


class _Answer:
    def __init__(self, status, body=None):
        self.status_code, self._body, self.text, self.content = status, body, "", b""

    def json(self):
        return self._body


@pytest.fixture
def nli(monkeypatch):
    """A metadata manager whose NLI is ``nli.answers``: volume -> what its manifest's request gives (raised if an error)."""
    manager = MetadataManager.__new__(MetadataManager)
    for cache in (manager._iiif_manifest_cache, manager._iiif_manifest_fail_cache, manager._iiif_manifest_silent):
        cache.clear()
    store._reset_for_tests()
    br._reset_for_tests()
    manager.csv_bank = {SID: {"shelfmark": "Ms. 1", "title": "", "library_code": "JTS"}}
    manager.nli_cache, manager.answers, manager.asked = {}, {}, []
    monkeypatch.setattr(browse_map_utils._load_ie_volume_map, "_cache", {}, raising=False)
    monkeypatch.setattr(manager, "_make_session", lambda: None)
    monkeypatch.setattr(manager, "fetch_marc_data", lambda _sid: {"english_title": "t"})
    monkeypatch.setattr(manager, "get_part_for_folio", lambda _sid: None)
    monkeypatch.setattr(mm_mod, "_get_crossref_service", lambda: None)
    monkeypatch.setattr(mm_mod, "_get_fjms_service", lambda: None)

    def get(_session, url, **_kw):
        volume = int(url.split("/manifest")[0].rsplit("-", 1)[1])
        manager.asked.append(volume)
        answer = manager.answers[volume]
        if isinstance(answer, Exception):
            raise answer
        return answer
    monkeypatch.setattr(manager, "_library_get", get)
    yield manager
    br._reset_for_tests()


def _two_volumes(monkeypatch):
    monkeypatch.setattr(browse_map_utils._load_ie_volume_map, "_cache", {SID: {"volumes": VOLUMES}}, raising=False)


def _fls(images):
    return [image["fl_id"] for image in images]


SILENT = [_Answer(503), _Answer(429), requests.exceptions.ReadTimeout("5 s"), requests.exceptions.ConnectionError("down")]


# -- the list itself -----------------------------------------------------------------------------------

def test_the_images_are_in_the_order_of_nlis_own_list(nli):
    nli.answers = {1: _Answer(200, _manifest("908", "901", "909", "902"))}
    assert _fls(nli.enrich_metadata(SID)["images_nli"]) == ["908", "901", "909", "902"]
    assert _fls(nli.fetch_volume_manifest(SID, 1)["images_nli"]) == ["908", "901", "909", "902"]
    from genizah_app import GenizahGUI
    window = SimpleNamespace(current_browse_volume_ie="IE1", meta_mgr=nli)
    assert "/FL908/" in GenizahGUI._build_nli_iiif_url_for_page(window, SID, 0)


def test_a_list_kept_by_number_by_an_earlier_version_is_put_in_order():
    def image(fl):
        return {"fl_id": fl, "url": fl}
    by_number = [image(fl) for fl in ("901", "902", "908")]
    entry = {"canvas_map": {"908": "a", "901": "b", "902": "c"}, "images_nli": by_number, "images": list(by_number)}
    entry["images_ext"] = list(by_number)                                   # Penn's, matched to NLI's
    fixed = mm_mod._in_manifest_order(entry)
    assert _fls(fixed["images_nli"]) == _fls(fixed["images"]) == _fls(fixed["images_ext"]) == ["908", "901", "902"]
    # Another volume's labels, a library's own images, and what is no entry stay as they are.
    other = {"canvas_map": {"7": "a"}, "images_nli": list(by_number), "images": [{"url": "x"}]}
    assert mm_mod._in_manifest_order(dict(other)) == other and mm_mod._in_manifest_order("?") == "?"


@pytest.mark.parametrize("silence", SILENT, ids=["503", "429", "time out", "no connection"])
def test_no_list_while_nli_is_not_answering_is_told_from_no_list(nli, silence):
    nli.answers = {1: silence}
    first, again = nli.enrich_metadata(SID), nli.enrich_metadata(SID)      # the second from the remembered failure
    assert first["images_nli"] == [] and first["nli_images_unanswered"] and again["nli_images_unanswered"]
    assert nli.fetch_volume_manifest(SID, 1)["unanswered"] and not nli.enriched_recently(SID)


def test_the_silence_is_told_by_the_answer_itself(nli, monkeypatch):
    """Another request may end the silence before this one's reader looks."""
    nli.answers = {1: SILENT[0]}
    fetch = nli.fetch_iiif_manifest

    def then_it_ended(*args, **kwargs):
        answer = fetch(*args, **kwargs)
        monkeypatch.setattr(nli, "_image_list_unanswered", lambda *_a: False)
        return answer
    asks = nli._image_list_unanswered
    monkeypatch.setattr(nli, "fetch_iiif_manifest", then_it_ended)
    assert nli.fetch_volume_manifest(SID, 1)["unanswered"]
    monkeypatch.setattr(nli, "_image_list_unanswered", asks)
    assert nli.enrich_metadata(SID)["nli_images_unanswered"]


@pytest.mark.parametrize("silence", SILENT, ids=["503", "429", "time out", "no connection"])
def test_two_requests_for_one_list_at_once_tell_each_its_own_answer(nli, monkeypatch, silence):
    keep, told = nli._timestamp_cache_set, {}

    def then_the_other(cache, key, at):
        keep(cache, key, at)
        if cache is nli._iiif_manifest_fail_cache:
            told[key] = at
            if nli.answers[1] is silence:                                   # "there is none", said to the other
                nli._iiif_manifest_silent.clear()
            else:                                                           # the other's was not answered
                nli._iiif_manifest_silent[key] = at
    monkeypatch.setattr(nli, "_timestamp_cache_set", then_the_other)
    nli.answers = {1: silence}
    assert nli.fetch_volume_manifest(SID, 1)["unanswered"]
    for none in (_Answer(404), _Answer(200, {}), _Answer(200, {"sequences": 5})):
        nli._iiif_manifest_fail_cache.clear()
        nli.answers = {1: none}
        assert not nli.fetch_volume_manifest(SID, 1)["unanswered"] and told


def test_a_manuscript_nli_has_no_list_for_is_not_waited_for(nli):
    nli.answers = {1: _Answer(404)}
    assert not nli.enrich_metadata(SID)["nli_images_unanswered"]
    assert not nli.fetch_volume_manifest(SID, 1)["unanswered"]


def test_nlis_silence_is_known_for_each_volume_and_ends_when_it_answers(nli, monkeypatch):
    _two_volumes(monkeypatch)
    nli.answers = {1: _Answer(404), 2: SILENT[2]}
    assert not nli.fetch_volume_manifest(SID, 1)["unanswered"] and nli.fetch_volume_manifest(SID, 2)["unanswered"]
    # NLI is left alone for a while: the first volume is known to have no list, the second is not.
    monkeypatch.setattr(mm_mod, "_nli_circuit_is_open", lambda: True)
    assert not nli.fetch_volume_manifest(SID, 1)["unanswered"] and nli.fetch_volume_manifest(SID, 2)["unanswered"]
    nli._iiif_manifest_fail_cache.clear()                                   # a minute later nothing is known of either
    nli._iiif_manifest_silent.clear()
    assert nli.fetch_volume_manifest(SID, 1)["unanswered"] and nli.asked == [1, 2]
    monkeypatch.setattr(mm_mod, "_nli_circuit_is_open", lambda: False)
    nli._iiif_manifest_fail_cache.clear()
    assert not nli.fetch_volume_manifest(SID, 1)["unanswered"] and nli.asked == [1, 2, 1]


def test_the_list_of_before_stays_while_nli_is_not_answering_but_not_beside_another_volume(nli, monkeypatch):
    _two_volumes(monkeypatch)
    monkeypatch.setattr(store, "metadata_store_get", lambda *a, **k: None)
    nli.answers = {1: _Answer(200, _manifest("2", "1")), 2: SILENT[2]}
    nli.enrich_metadata(SID)
    nli._iiif_manifest_cache.clear()
    nli.answers[1] = SILENT[2]
    kept = nli.enrich_metadata(SID)
    assert _fls(kept["images_nli"]) == ["2", "1"] and not kept["nli_images_unanswered"]
    assert not nli.enriched_recently(SID)                                   # asked for again at the next visit
    again = nli.fetch_volume_manifest(SID, 1)
    assert _fls(again["images_nli"]) == ["2", "1"] and not again["unanswered"]
    second = nli.enrich_metadata(SID, suffix=2)
    assert second["images_nli"] == [] and second["nli_images_unanswered"] and second["images_nli_volume"] == 2


def test_the_images_known_of_a_volume_are_its_own(nli, monkeypatch):
    _two_volumes(monkeypatch)
    nli.answers = {1: _Answer(200, _manifest("1", "2", "3")), 2: _Answer(200, _manifest("8", "9"))}
    nli.enrich_metadata(SID)
    assert _fls(nli.nli_images_of(SID, 1)) == ["1", "2", "3"] and nli.nli_images_of(SID, 2) == []
    nli.fetch_volume_manifest(SID, 2)                                       # what choosing the volume does
    assert _fls(nli.nli_images_of(SID, 2)) == ["8", "9"]
    nli.nli_cache[SID].pop("images_nli_volume")                             # an earlier version's entry does not say
    nli._iiif_manifest_cache.clear()
    assert nli.nli_images_of(SID, 1) == []


# -- the viewer ----------------------------------------------------------------------------------------

@pytest.fixture
def viewer(monkeypatch):
    widget = ManuscriptViewerWidget()
    asked = []
    monkeypatch.setattr(widget, "_show_from_memory", lambda _at: False)
    monkeypatch.setattr(widget, "_execute_set_page", lambda: None)
    widget.images_wanted.connect(asked.append)
    widget.asked = asked
    yield widget
    widget.stop_threads()
    widget.close()


def _says(widget):
    area = widget.scroll_area
    return area._msg_item._text if hasattr(area._msg_item, "_text") else area._msg_item.text()


def _shown(widget):
    """The FL number of the image on its way, None when the page has none."""
    return widget.active_list[widget.current_idx]["fl_id"] if widget._wanted_page_url else None


LISTED = [{"fl_id": fl, "url": f"https://iiif.nli.org.il/IIIFv21/FL{fl}", "label": ""} for fl in ("908", "901")]


def test_no_image_stands_in_while_nli_is_not_answering_and_the_list_is_asked_for_again(viewer):
    entry = {"sys_id": SID, "images_nli": [], "fl_ids": ["FL150"], "nli_images_unanswered": True}
    viewer.text_page = 1
    viewer.load_images(entry)
    assert _shown(viewer) is None and viewer.active_list == []
    assert tr(NOT_ANSWERING) in _says(viewer) and tr("Trying again within a minute.") in _says(viewer)
    assert viewer._list_timer.interval() == viewers.LIST_RETRY_MS
    viewer._list_timer.stop()
    viewer._list_timer.setInterval(0)                                       # the timer itself asks, each time
    viewer.images_wanted.connect(lambda _sid: viewer.load_images(entry))
    viewer._list_timer.start()
    for _ in range(4 * LIST_RETRIES):
        QTest.qWait(5)
    assert viewer.asked == [SID] * LIST_RETRIES and not viewer._list_timer.isActive()
    assert tr(NOT_ANSWERING) in _says(viewer) and tr("Trying again within a minute.") not in _says(viewer)
    viewer.load_images({"sys_id": SID, "images_nli": LISTED})               # it came
    assert _shown(viewer) == "908" and not viewer._list_timer.isActive() and viewer._list_retries == 0


def test_the_catalogue_records_image_is_the_first_pages_alone(viewer):
    entry = {"sys_id": SID, "images_nli": [], "fl_ids": ["FL150", "FL161"], "images_nli_volume": 1}
    viewer.text_page = 1
    viewer.load_images(entry)
    assert _shown(viewer) == "150"
    generation = viewer._load_generation
    viewer.text_page = 2
    viewer.set_page(0)                          # Browse asks for the last image of the list, of one
    assert _shown(viewer) is None and _says(viewer) == tr("No images available")
    assert viewer._load_generation > generation and not viewer._nav_debounce_timer.isActive()   # its download is dropped
    viewer.text_page = 1
    viewer.set_page(0)
    assert _shown(viewer) == "150"
    viewer.load_images({**entry, "images_nli_volume": 2})
    assert _shown(viewer) is None


def test_a_page_past_nlis_list_has_no_image_and_a_librarys_own_list_is_as_before(viewer):
    viewer.text_page = 3
    viewer.load_images({"sys_id": SID, "images_nli": LISTED}, 2)
    assert _shown(viewer) is None and _says(viewer) == tr("No images available")
    viewer.text_page = 0                        # a host that does not say the page
    viewer.set_page(2)
    assert _shown(viewer) == "901"
    own = [{"fl_id": "", "url": "https://lib/1", "label": ""}]
    viewer.text_page = 2                        # one photograph of both sides
    viewer.load_images({"sys_id": SID, "images_ext": own, "images_nli": []}, 1)
    assert viewer._wanted_page_url == "https://lib/1"


# -- Browse --------------------------------------------------------------------------------------------

def _browse(entry, page=2, volume="IE2"):
    from genizah_app import GenizahGUI
    loaded = []
    window = SimpleNamespace(
        _browse_enrich_gen=1, current_browse_sid=SID, current_browse_volume_ie=volume, current_browse_p=page,
        browse_reading_desk_active=False, _browse_display_shelf=lambda _s, _m: "Ms. 1",
        meta_mgr=SimpleNamespace(nli_cache={SID: entry}, get_meta_for_id=lambda _s: ("Ms. 1", "")),
        _browse_release_image=lambda: None, _library_images_of=GenizahGUI._library_images_of,
        browse_viewer=SimpleNamespace(load_images=lambda meta, at, target_folio=None: loaded.append(meta),
                                      flush_pending_page=lambda: None))
    for name in ("_browse_show_images", "_browse_image_choice", "_past_the_library_images", "_is_cambridge_display"):
        setattr(window, name, getattr(GenizahGUI, name).__get__(window))
    return GenizahGUI, window, loaded


@pytest.mark.parametrize("answer", [{"images_nli": [], "suffix": 2, "unanswered": True}, {}], ids=["no answer", "failed"])
def test_a_volume_whose_list_did_not_come_does_not_keep_the_first_ones_images(answer, monkeypatch):
    _two_volumes(monkeypatch)
    entry = {"sys_id": SID, "images_nli": LISTED, "images_nli_volume": 1, "fl_ids": ["FL150"]}
    gui, window, loaded = _browse(entry)
    gui._on_volume_manifest_loaded(window, SID, "IE2", answer, 1, "IE2")
    assert loaded[0]["images_nli"] == [] and loaded[0]["nli_images_unanswered"] and entry["images_nli"] == LISTED


def test_browse_asks_again_for_the_manuscript_on_show_alone():
    gui, window, _loaded = _browse({})
    started, window.current_browse_part_id = [], None
    window._start_browse_enrichment = lambda sid, is_part: started.append((sid, is_part))
    gui._browse_images_wanted(window, "990000000000000171")
    gui._browse_images_wanted(window, SID)
    window.browse_reading_desk_active = True
    gui._browse_images_wanted(window, SID)
    assert started == [(SID, False)] and window._browse_viewer_owed == SID      # leaving the desk draws it


def test_all_pages_shows_each_volumes_own_images(nli, monkeypatch):
    _two_volumes(monkeypatch)
    nli.answers = {1: _Answer(200, _manifest("1", "2", "3")), 2: _Answer(200, _manifest("8", "9"))}
    nli.enrich_metadata(SID)
    nli.fetch_volume_manifest(SID, 2)
    window = SimpleNamespace(meta_mgr=nli, current_browse_sid=SID, current_browse_volume_ie="IE2",
                             _browse_image_choice=lambda _s, meta, _h, page, _v: (meta, page - 1, None))

    def shown(volume, page):
        return all_pages.chosen_image(window, {"sid": SID, "p_num": page, "text": "", "fl_id": "77", "ie": volume,
                                               "label": "", "shelf": "Ms. 1", "image": None})[0]
    assert "/FL9/" in shown("IE2", 2) and "/FL2/" in shown("IE1", 2)


# -- the other windows ---------------------------------------------------------------------------------

def test_the_manuscript_viewer_asks_for_the_volume_of_its_page(monkeypatch):
    _two_volumes(monkeypatch)
    asked = []

    class _Thread:
        finished_signal = SimpleNamespace(connect=lambda _f: None)

        def __init__(self, _manager, sid, suffix=1):
            asked.append((sid, suffix))

        def start(self):
            pass
    monkeypatch.setattr(result_dialog, "EnrichMetadataThread", _Thread)
    viewer = SimpleNamespace(text_page=0)
    chosen = lambda sid, meta, shelf, page, volume: ((sid, meta, shelf, page, volume), page - 1, None)
    dialog = SimpleNamespace(meta_mgr=None, current_sys_id=SID, current_p_num=2, enrich_worker=None, ms_viewer=viewer,
                             on_enriched_data_loaded=None, _images_volume=lambda: "IE2", _drop_enrichment=lambda: None,
                             _app=SimpleNamespace(_browse_image_choice=chosen), current_internal_idx=1)
    result_dialog.ResultDialog._enrich(dialog)
    assert asked == [(SID, 2)]
    # The image is the one Browse has for that page of that volume.
    assert result_dialog.ResultDialog._images_of_the_page(dialog, {}, "Ms. 1") == ((SID, {}, "Ms. 1", 2, "IE2"), 1, None)
    assert viewer.text_page == 2


def test_an_entry_of_another_volume_or_without_its_list_is_fetched_again(monkeypatch):
    _two_volumes(monkeypatch)
    for module, name in (("shared.cudl_identity", "entry_decision_stale"),
                         ("shared.nli_crossref_service", "katz_cache_needs_refresh"),
                         ("shared.nli_crossref_service", "manchester_cache_needs_refresh")):
        monkeypatch.setattr(f"{module}.{name}", lambda *_a: False)
    monkeypatch.setattr(result_dialog, "bodleian_cache_needs_refresh", lambda *_a: False)

    def needs(entry, volume=None):
        entry = {"marc": {}, "nli_images_unanswered": False, **entry}
        return bool(result_dialog._cached_meta_needs_enrichment(None, SID, entry, volume))
    assert not needs({}) and not needs({"images_nli_volume": 2}, "IE2")
    assert needs({"images_nli_volume": 1}, "IE2") and needs({"images_nli_volume": 2}, "IE1") and needs({}, "IE1")
    assert not needs({"nli_images_unanswered": True})                       # shown, and NLI asked again behind it
    # An earlier version kept an entry without images where NLI had not answered, and did not say so.
    assert result_dialog._cached_meta_needs_enrichment(None, SID, {"marc": {}, "images_nli": []})
    assert not result_dialog._cached_meta_needs_enrichment(None, SID, {"marc": {}, "images_nli": LISTED})


def test_the_reading_desk_does_not_take_another_volumes_images_for_its_own(monkeypatch):
    from genizah_app import GenizahGUI
    for module, name in (("shared.cudl_identity", "entry_decision_stale"),
                         ("shared.nli_crossref_service", "katz_cache_needs_refresh"),
                         ("shared.nli_crossref_service", "manchester_cache_needs_refresh"),
                         ("shared.codicological", "bodleian_cache_needs_refresh")):
        monkeypatch.setattr(f"{module}.{name}", lambda *_a: False)
    entry = {"images_nli": LISTED, "images_nli_volume": 2}
    window = SimpleNamespace(meta_mgr=SimpleNamespace(nli_cache={SID: entry}))
    known = GenizahGUI._browse_rd_images_known
    assert known(window, SID, 2) and not known(window, SID)
    del entry["images_nli_volume"]                                          # an earlier version's entry
    assert known(window, SID)
    _two_volumes(monkeypatch)                                               # does not say which volume's it has
    assert not known(window, SID) and not known(window, SID, 2)


def test_the_reading_desk_and_the_puzzle_take_no_image_in_the_lists_place(nli):
    entry = {"images_nli": [], "fl_ids": ["FL150"]}
    assert len(fragment_image_list(entry)) == 1
    assert fragment_image_list({**entry, "nli_images_unanswered": True}) == []

    nli.answers = {1: SILENT[0]}
    nli.nli_cache[SID] = {"shelfmark": "Ms. 1", "fl_ids": ["150"]}
    nli.get_library_for_id = lambda _sid: "JTS"

    def looked_up():
        thread, came, failed = gui_threads.PuzzleMetaLoaderThread(nli, SID, "Ms. 1"), [], []
        thread.meta_ready.connect(lambda _s, _h, images: came.append(_fls(images)))
        thread.meta_failed.connect(lambda _s, why: failed.append(why))
        thread.run()
        return came, failed
    assert looked_up() == ([], [tr(NOT_ANSWERING)])
    nli._iiif_manifest_silent.clear()
    nli._iiif_manifest_fail_cache.clear()
    br._reset_for_tests()
    nli.answers = {1: _Answer(404)}
    assert looked_up() == ([["150"]], [])
