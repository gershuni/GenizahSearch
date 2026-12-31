# -*- coding: utf-8 -*-
"""The real main window, for tests/test_whats_new_stops_qt.py: a process of its own, with settings
in a temporary folder and no data, that prints what it found as one line of JSON.

    python tests/whats_new_window_probe.py en|he tabs|side
"""
import json
import os
import pickle
import shutil
import sys
import tempfile
import traceback
from collections import OrderedDict
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main(lang: str, menu: str, folder: str) -> dict:
    for name, value in (("config.pkl", {"nav_layout": menu, "telemetry_never_ask": True, "tips_off": True}),
                        ("lang.pkl", lang)):
        with open(os.path.join(folder, name), "wb") as out:
            pickle.dump(value, out)
    os.environ["GENIZAH_INDEX_DIR"] = folder
    os.environ["IMAGE_SCALE_ENABLED"] = os.environ["GAP_TOOL_ENABLED"] = "1"        # their controls are not made otherwise

    import genizah_app
    from PyQt6 import sip
    from PyQt6.QtCore import QPoint, QRect, Qt
    from PyQt6.QtTest import QTest
    from PyQt6.QtWidgets import QApplication, QComboBox, QLabel, QPushButton

    from desktop import show_me, whats_new_tour
    from desktop.qthread_exit import destroy_windows
    from shared.config import Config
    from shared.whats_new_stops import DESKTOP

    assert os.path.samefile(Config.INDEX_DIR, folder), "never the settings of whoever runs this"
    app = QApplication.instance() or QApplication([])
    app.setStyle("Fusion")
    genizah_app.GenizahGUI.start_background_init = lambda self: None       # no index, no network
    genizah_app.GenizahGUI._catalog_start_async_refresh = lambda self, *_a, **_kw: None     # there is no catalogue: a list that failed
    window = genizah_app.GenizahGUI()
    window.set_results_loading(False)           # what the end of the loading does
    window._catalog_tree_loaded = True          # no catalogue: no subjects are on their way
    window._emit_feature_opened = lambda **_kw: None
    window.resize(1280, 720)
    window.show()
    window.activateWindow()
    QTest.qWait(200)

    texts = {w.text() for kind in (QLabel, QPushButton) for w in window.findChildren(kind)}
    texts |= {box.itemText(i) for box in window.findChildren(QComboBox) for i in range(box.count())}
    texts |= {w.accessibleName() for w in window.findChildren(QPushButton)}

    def around(control):
        return QRect(control.mapTo(window, QPoint(0, 0)), control.size())

    def look():
        """The ring looks again, however busy the computer is."""
        QTest.qWait(show_me.FOLLOW_MS + 30)
        ring._look()

    found = OrderedDict()
    news, ring = window.whats_new, show_me.ring_of(window)
    begun_on = window.tabs.currentIndex()
    window._comp_method = lambda: "passage"
    with open(os.path.join(folder, "config.pkl"), "rb") as kept:
        before = pickle.load(kept)
    news._begin(list(DESKTOP))
    for stop in DESKTOP:
        look()
        place = news._place
        control = place.control() if place else None
        # its row's More button, while the row has no room for it (as with this platform's wide fonts)
        box = around(show_me._more_button(control)) if control else QRect()
        found[stop.key] = {
            "there": control is not None,
            "ringed": ring.isVisible(),
            "around": ring.isVisible() and ring.geometry().center() in box.adjusted(-2, -2, 2, 2),
            "way_there": next((name for name in show_me.WAY_THERE.values() if ring.isVisible()
                               and getattr(window, name).isVisible() and around(getattr(window, name)).contains(ring.geometry().center())), ""),
            "right_tab": place is not None and place.on_its_tab(),
            "said": news.strip.lbl_msg.text(),
            "focus_in_strip": news.strip.isAncestorOf(QApplication.focusWidget() or window),
        }
        news.strip.btn_next.click()
    with open(os.path.join(folder, "config.pkl"), "rb") as kept:
        after = pickle.load(kept)
    result = {"stops": found, "written": sorted(key for key in after if after[key] != before.get(key)), "texts": sorted(filter(None, texts)),
              "ended": news.strip.isHidden() and not ring.isVisible(),
              "back": window.tabs.currentIndex() == begun_on,
              # PyQt on Linux lets the program measure the names of such a tab bar only
              "own_tab_bar": sip.ispycreated(window.tabs.tabBar())}

    # The user does what the strip asks for, with the keyboard in the field it is done in
    result["done"] = {}
    window.meta_mgr = genizah_app.MetadataManager()

    def search():
        """The results come. A search that runs has ended only once they are on the screen (``reset_ui``)."""
        window.on_search_finished([{
            "display": {"id": "990000000000000001", "shelfmark": "T-S 1.1", "title": "", "img": "1",
                        "source": "V0.8"},
            "uid": "u1", "snippet": "a *word*", "full_text": "a word", "raw_header": "", "highlight_pattern": "word"}])
        window.matched_in_combo.show()              # as for results in several texts: there is no data here

    def open_manuscript():
        window.current_browse_sid = "990000000000000001"
        window._sync_browse_cite_button()
        window.browse_render_page({"p_num": 1, "total_pages": 2, "current_idx": 1, "text": "a word",
                                   "full_header": "990000000000000001_IE1_P1_FL1", "fl_id": "1",
                                   "uid": "u1", "internal_idx": 0})
        window.btn_b_lookalikes.show()              # and the look-alikes' file
        window.browse_word_places.button.show()     # as for a page whose words have places: there is no data here
        window.browse_reading_differences._asked += 1       # its answer, that there is no data, is not waited for
        window.btn_b_reading_differences.show()     # and for one that was read more than once
        window.browse_version_combo.setEnabled(True)    # and one with a second version

    def choose_a_subject():
        window._catalog_place.setCurrentIndex(1)    # what a list that came does

    for state, act in (("results", search), ("page", open_manuscript), ("list", choose_a_subject)):
        stops = [stop for stop in DESKTOP if stop.state == state]
        news._begin(stops)
        look()
        field = getattr(window, show_me.WAY_THERE[state])
        field.setFocus()
        told = news.strip.lbl_msg.text()
        act()
        QTest.qWait(3 * show_me.FOLLOW_MS)
        look()
        kept = field.hasFocus() or state == "list"        # there the press is what leaves the page
        result["done"][state] = {"told": told, "kept_focus": kept, "strip": news.strip.isVisible(), "stops": {}}
        for stop in stops:
            control = news._place.control()
            result["done"][state]["stops"][stop.key] = {
                "ringed": ring.isVisible() and around(control).adjusted(-2, -2, 2, 2).contains(ring.geometry().center()),
                "said": news.strip.lbl_msg.text()}
            news.strip.btn_next.click()
            look()
        news.finish()
    window.last_results, window.current_browse_sid = [], None

    # What the tour opens by itself, now that there is something to open it from
    from desktop import tour_examples
    theirs, stop_of = "990000000000000001", {stop.key: stop for stop in DESKTOP}
    recent, seen = [], {}
    window.searcher = SimpleNamespace(get_browse_page=lambda sid, p_num=1, **_kw: {
        "p_num": p_num or 1, "total_pages": 3, "current_idx": p_num or 1, "text": "a word", "sys_id": sid, "uid": f"u{p_num}",
        "full_header": f"{sid}_IE1_P{p_num}_FL{p_num}", "fl_id": str(p_num), "internal_idx": 0})
    window.lists_mgr = SimpleNamespace(add_to_recent=lambda sid, **_kw: recent.append(sid), get_item=lambda _item: None,
                                       get_lists_for_item=lambda *_a, **_kw: [], is_in_any_list=lambda *_a, **_kw: False)
    window._start_browse_enrichment = lambda *_a, **_kw: None       # no network
    window._update_browse_add_to_list_button = lambda *_a, **_kw: None
    window.set_results_loading(True)                                # the program is still loading
    news._begin([stop_of["browse-all-pages"]])
    seen["loading"] = [news.strip.lbl_msg.text(), window.current_browse_sid]
    window.set_results_loading(False)
    QTest.qWait(3 * tour_examples.LOOK_MS)
    look()
    seen["loaded"] = [ring.isVisible(), news.strip.lbl_msg.text(), window.current_browse_sid, list(recent)]
    news.finish()
    seen["stays"] = window.current_browse_sid                       # nothing was open before it
    window.current_browse_sid = None

    window._browse_open_field("sys_id", theirs)                     # the user's own, on its second page
    window.current_browse_p = 2
    window.browse_version_combo.setEnabled(False)                   # with one version only
    window._set_active_tab(window.lists_tab)
    news._begin([stop_of["browse-all-pages"], stop_of["improved-transcriptions"]])
    seen["kept"] = window.current_browse_sid                        # it has the first control
    news.strip.btn_next.click()
    seen["replaced"] = window.current_browse_sid
    news.finish()
    seen["put_back"] = [window.current_browse_sid, window.current_browse_p, window.tabs.currentWidget() is window.lists_tab, list(recent)]
    window._browse_open_field("sys_id", theirs)                     # and on the first page of its second volume
    window.current_browse_volume_ie = "IE22"
    window.browse_version_combo.setEnabled(False)
    news._begin([stop_of["improved-transcriptions"]])
    seen["other_volume"] = [window.current_browse_sid, window.current_browse_volume_ie]
    news.finish()
    seen["other_volume"] += [window.current_browse_sid, window.current_browse_volume_ie]
    new, seen["after_show_me"] = stop_of["improved-transcriptions"], []
    for first, begun_on in ((new, theirs), (None, "990000000000000002")):   # "Show me", and later a tour
        window._browse_open_field("sys_id", begun_on)
        window.browse_version_combo.setEnabled(False)
        news._begin([new], first=first)
        news.finish()
        seen["after_show_me"].append(window.current_browse_sid)
    window._browse_open_field("sys_id", theirs)
    window.current_browse_p = 2
    walk = [stop_of["improved-transcriptions"], stop_of["gap"], stop_of["browse-all-pages"]]
    window.browse_version_combo.setEnabled(False)
    news._begin(walk)                                               # a control with an example of its own
    seen["walk"] = [window.current_browse_sid]
    for _ in walk[1:]:
        news.strip.btn_next.click()
        seen["walk"].append(window.current_browse_sid)
    news.finish()
    seen["walk"] += [window.current_browse_sid, window.current_browse_p]
    news._begin([stop_of["gap"]])                                  # which theirs has too, but not the hole
    seen["gap"] = [window.current_browse_sid]
    news.finish()
    seen["gap"].append(window.current_browse_sid)
    window.browse_version_combo.setEnabled(False)
    window.browse_edit_mode = True                                  # an edit is not left
    news._begin([stop_of["improved-transcriptions"]])
    seen["edited"] = window.current_browse_sid
    news.finish()
    window.browse_edit_mode, window.current_browse_sid, window.lists_mgr = False, None, None

    ran, saved, window._restoring_session = [], [], False

    def begin_search():
        ran.append(window.query_input.text())
        window.is_searching, window._current_search_run = True, {"emitted": False}
    window.start_search, kept_start = begin_search, window.start_search
    from shared import session_persistence
    session_persistence.add_history_entry = lambda _kind, entry, **_kw: saved.append(entry["query"])
    window.query_input.setText("typed")
    news._begin([stop_of["new-results"]])
    seen["typed"] = [list(ran), window.query_input.text(), news.strip.lbl_msg.text()]
    news.finish()
    window.query_input.clear()
    regex = 4
    window.mode_combo.setCurrentIndex(regex)                        # a mode that would not find these words
    news._begin([stop_of["new-results"]])
    seen["searching"] = [list(ran), news.strip.lbl_msg.text(), window._current_search_run["emitted"]]
    seen["modes"] = [window.mode_combo.currentIndex()]
    search()
    QTest.qWait(3 * tour_examples.LOOK_MS)
    look()
    seen["found"] = [ring.isVisible(), news.strip.lbl_msg.text(), news.strip.isAncestorOf(QApplication.focusWidget() or window), list(saved)]
    # The scholarly transcriptions' index is built again after an update: the search ends without them, and is run
    # once more when they are ready.
    window._editions_index = SimpleNamespace(preparing=lambda: True)
    has_them = []
    window.searcher.editions_ready = lambda: bool(has_them)
    window.matched_in_combo.hide()
    del ran[:]
    news._begin([stop_of["new-results"]])
    QTest.qWait(3 * tour_examples.LOOK_MS)
    seen["not_ready"] = [list(ran), ring.isVisible(), news.strip.lbl_msg.text()]
    seen["whole"] = [news.strip.lbl_msg.height(), news.strip.lbl_msg.heightForWidth(news.strip.lbl_msg.width()), news.strip.lbl_msg.fontMetrics().height()]
    has_them.append(True)
    QTest.qWait(3 * tour_examples.LOOK_MS)
    look()
    seen["ready"] = [list(ran), news.strip.lbl_msg.text()]
    search()
    QTest.qWait(3 * tour_examples.LOOK_MS)
    look()
    seen["with_them"] = [ring.isVisible(), news.strip.lbl_msg.text()]
    window.matched_in_combo.hide()                                  # and never over and over
    news._begin([stop_of["new-results"]])
    for _ in range(4):
        window.is_searching = False
        QTest.qWait(2 * tour_examples.LOOK_MS)
    seen["at_most"] = len(ran)
    window.is_searching, window._editions_index, window._tour_search = False, None, None
    window._add_regular_search_to_history()                         # the same words, searched by the user
    seen["again"] = list(saved)
    news.finish()
    seen["modes"].append(window.mode_combo.currentIndex())
    window.mode_combo.setCurrentIndex(0)
    window.query_input.clear()
    # One of the main item's examples, pressed: a page of a volume, then a search, in place of the user's own
    from shared.whats_new_tour import Look
    page, words = (Look("page", ("P", "P"), ("On it.", "On it."), sys_id="990000000000000003", page=2, volume="IE33"),
                   Look("words", ("W", "W"), ("Found.", "Found."), words="abc"))
    own_looks, whats_new_tour.whats_new_gains.looks = whats_new_tour.whats_new_gains.looks, lambda main: [page, words] if main else []
    window.lists_mgr = SimpleNamespace(add_to_recent=lambda sid, **_kw: recent.append(sid), get_item=lambda _item: None,
                                       get_lists_for_item=lambda *_a, **_kw: [], is_in_any_list=lambda *_a, **_kw: False,
                                       _build_item_id=lambda sid, **_kw: sid)
    window._browse_open_field("sys_id", theirs)
    window.query_input.setText("typed")
    window.mode_combo.setCurrentIndex(regex)
    del ran[:], recent[:]
    news._begin([stop_of["improved-transcriptions"], stop_of["browse-all-pages"]], first=stop_of["improved-transcriptions"], look=page)
    seen["example_page"] = [window.current_browse_sid, window.current_browse_p, window.current_browse_volume_ie, "On it." in news.strip.lbl_msg.text()]
    window.is_searching = True                                      # the user's own search goes on: it is let finish
    news.strip.lbl_msg.linkActivated.emit("words")
    seen["example_waits"] = [list(ran), news.strip.lbl_msg.text()]
    window.is_searching = False
    QTest.qWait(3 * tour_examples.LOOK_MS)
    seen["example_words"] = [list(ran), window.query_input.text(), window.mode_combo.currentIndex()]
    search()
    QTest.qWait(3 * tour_examples.LOOK_MS)
    look()
    seen["example_found"] = [ring.isVisible(), "Found." in news.strip.lbl_msg.text(), window.tabs.currentWidget() is window.search_tab]
    news.strip.btn_next.click()
    seen["example_next"] = [window.tabs.currentWidget() is window.browse_tab, window.current_browse_sid]
    news.finish()
    seen["example_back"] = [window.current_browse_sid, window.current_browse_volume_ie, window.mode_combo.currentIndex(), list(recent)]
    window.mode_combo.setCurrentIndex(0)
    window.query_input.clear()
    window.current_browse_sid = window.lists_mgr = None
    whats_new_tour.whats_new_gains.looks = own_looks

    window.start_search, window.last_results, window.searcher = kept_start, [], None

    # A list of Browse by Identification, once the subjects have come; the next stop's is the page to choose in
    from desktop import catalog_browse
    from PyQt6.QtWidgets import QTreeWidgetItem
    listings, tree = [], window.catalog_domain_tree

    def say_list(*_a, **_kw):                                       # a list that came
        catalog_browse.show_filters(window)
        catalog_browse.say_found(window, 1, 2, 2)
        listings.append(catalog_browse.filters_of(window))
    window._catalog_start_async_refresh, window.searcher = say_list, SimpleNamespace()
    kept_last, last = [], {"filters": {"library": ["CUL"]}, "label": "CUL", "lang": lang}
    from desktop import catalog_start
    catalog_start.genizah_core.save_app_config, kept_save = (lambda new: kept_last.append(new)), catalog_start.genizah_core.save_app_config
    tree.clear()
    window._catalog_failed = window._catalog_whole = False
    catalog_browse.set_filters(window, {})
    del listings[:]
    news._begin([stop_of["identification-list"], stop_of["identification-start"]])
    seen["no_catalogue"] = [list(listings), news.strip.lbl_msg.text()]
    news.finish()
    tree.addTopLevelItem(QTreeWidgetItem(["Loading...", ""]))
    news._begin([stop_of["identification-list"], stop_of["identification-start"]])
    seen["subjects_come"] = [list(listings), news.strip.lbl_msg.text()]
    tree.clear()
    letters = QTreeWidgetItem(["Letters", "3"])
    letters.setData(0, Qt.ItemDataRole.UserRole, "Letters")
    tree.addTopLevelItem(letters)
    QTest.qWait(3 * tour_examples.LOOK_MS)
    look()
    seen["listed"] = [ring.isVisible(), news.strip.lbl_msg.text(), list(listings), list(kept_last)]
    news.strip.btn_next.click()
    look()
    seen["start_again"] = [ring.isVisible(), catalog_browse.filters_of(window)]
    news.finish()
    news._begin([stop_of["identification-list"]], first=stop_of["identification-list"])     # "Show me"
    news.finish()
    news._begin([stop_of["icons"]])                                 # a later tour leaves the list it opened
    news.finish()
    seen["list_kept"] = catalog_browse.filters_of(window)
    catalog_browse.set_filters(window, last["filters"])             # the user's own is not touched
    seen["own_kept"] = [one["catalog_last_list"]["filters"] for one in kept_last if "catalog_last_list" in one]
    news._begin([stop_of["identification-list"]])
    news.finish()
    seen["own_list"] = catalog_browse.filters_of(window)
    catalog_start.genizah_core.save_app_config = kept_save
    catalog_browse.set_filters(window, {})
    window.searcher = None
    del window._catalog_start_async_refresh
    result["examples"] = seen

    # The five notices, all asked for at once, the last first
    bars = {"tour": news.strip, "update": window.update_bar, "news": news.bar,
            "question": window.telemetry_consent_bar, "tip": window.tip_strip}
    result["order"] = []
    for bar in reversed(bars.values()):
        bar.show()
    for _ in bars:
        QTest.qWait(30)
        up = [name for name, bar in bars.items() if bar.isVisible()]
        result["order"].append(up)
        bars[up[0]].hide()

    # A double-click on the X of the first of two: what the mouse hits, not what the test names
    news._begin(list(DESKTOP))
    window.update_bar.show()
    QTest.qWait(app.doubleClickInterval() + 100)
    at = news.strip.btn_close.mapTo(window, news.strip.btn_close.rect().center())
    for _ in range(2):
        QTest.mouseClick(window.windowHandle(), Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, at)
    result["double_click"] = {"closed": news.strip.isHidden(), "next_is_up": window.update_bar.isVisible(),
                              "dialog": app.activeModalWidget() is not None}
    window.update_bar.hide()

    # The Reading Desk is open
    window.searcher = SimpleNamespace(get_full_manuscript=lambda _sid: [
        {"p_num": 1, "text": "a word", "full_header": "990000000000000001_IE1_P1_FL1", "fl_id": "1"}])
    window._browse_rd_enrich_entry = lambda *_a, **_kw: None
    window._browse_enter_reading_desk([{"sys_id": "990000000000000001", "shelfmark": "T-S 1.1", "sequence_order": 0}])
    result["desk"] = {}
    for stop in DESKTOP:
        if stop.state == "page":
            news._begin([stop])
            result["desk"][stop.key] = [ring.isVisible(), news.strip.lbl_msg.text()]
            news.finish()
    window._browse_exit_reading_desk()
    window.searcher = None

    # Esc, on the two tabs where it stops a search
    stopped = []
    window.stop_search = lambda: stopped.append("search")
    window.cancel_composition = lambda: stopped.append("parallels")
    window.is_searching = window.is_comp_running = True
    result["esc"] = {}
    for name, key, field in (("search", "saved-searches", "query_input"),
                             ("parallels", "filter-texts", "comp_text_area")):
        stop = next(stop for stop in DESKTOP if stop.key == key)
        news._begin([stop, stop])
        getattr(window, field).setFocus()
        QTest.keyClick(getattr(window, field), Qt.Key.Key_Escape)
        elsewhere = (list(stopped), news.strip.isVisible())
        stopped.clear()
        news.strip.btn_next.setFocus()
        QTest.keyClick(news.strip.btn_next, Qt.Key.Key_Escape)
        result["esc"][name] = {"elsewhere": elsewhere, "in_strip": (list(stopped), news.strip.isVisible())}
        stopped.clear()

    # closed in the middle of a tour
    window.is_searching = window.is_comp_running = False
    window._set_active_tab(window.search_tab)
    news._begin([stop for stop in DESKTOP if stop.show.startswith("browse:")])
    away = window.tabs.currentIndex() != window.tabs.indexOf(window.search_tab)
    window.close()
    result["closed_on_its_tab"] = away and window.tabs.currentWidget() is window.search_tab
    # As the program ends: left to Python, the window's parts go in no order, and Qt may crash on one.
    genizah_app.settle_running_threads()
    destroy_windows()
    return result


if __name__ == "__main__":
    made, code = tempfile.mkdtemp(prefix="whats-new-"), 0
    try:
        print("\nPROBE " + json.dumps(main(sys.argv[1], sys.argv[2], made)), flush=True)
    except Exception:
        traceback.print_exc()
        code = 1
    shutil.rmtree(made, ignore_errors=True)
    sys.stderr.flush()
    os._exit(code)              # the window's threads are not waited for
