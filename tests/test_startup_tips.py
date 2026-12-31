"""Startup tips (desktop/startup_tips.py).

Pinned here: the 71 tips, each with its Hebrew, in the chosen
order (the newest features first, then the strongest five); a tip names what is on the screen; a tip is shown once a round, and not when its
feature is already in use, and a new round starts when all have been, or with a version that has new tips; Previous tip; no tip on the first start, beside another notice bar, or once
turned off; five closes in a row turn the tips off; a tip that needs the
letter-level index or an account invites to it; every Show me names a control
or action the window has; and the strip's direction marks.
"""

import ast
import os
import re

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from pathlib import Path

import pytest
from PyQt6.QtWidgets import QApplication, QWidget

import genizah_app
from desktop import new_controls, show_me, startup_tips, whats_new
from desktop.notice_order import OneAtATime
from desktop.startup_tips import TIPS, TIPS_BY_KEY, TipStrip, next_tip, tip_html
from genizah_app import GenizahGUI
from shared.genizah_translations import TRANSLATIONS
from shared.whats_new_stops import DESKTOP

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
NEW = TIPS[:11]                 # what came with the newest version
OLD = tuple(t.key for t in TIPS[11:])
_SRC = (Path(__file__).resolve().parent.parent / "genizah_app.py").read_text(encoding="utf-8")
_SHOW_SRC = Path(show_me.__file__).read_text(encoding="utf-8")
_CATALOG_SRC = (Path(__file__).resolve().parent.parent / "desktop" / "catalog_browse.py").read_text(encoding="utf-8")


@pytest.fixture
def cfg(monkeypatch):
    """config.pkl as a dict, for startup_tips and the window alike, and every tool a tip tells of there."""
    store = {startup_tips.TIPS_KNOWN_KEY: list(TIPS_BY_KEY)}        # a version already started before
    monkeypatch.setattr(whats_new, "is_ready", lambda window, gate: gate not in window.waits)
    for module in (startup_tips, genizah_app):
        monkeypatch.setattr(module, "load_app_config", lambda: dict(store))
        monkeypatch.setattr(module, "save_app_config", store.update)
    monkeypatch.setattr(startup_tips, "_used_cache", None)
    return store


def test_the_tips_in_the_chosen_order():
    assert len(TIPS) == 71
    assert len(TIPS_BY_KEY) == 71                     # keys are unique
    # the newest tools first
    assert [(t.key, t.requires) for t in NEW] == [
        ("new_results", "readings"), ("word_places", "word_positions"), ("measure", "image_scale word_positions"),
        ("gap", "gap_tool"), ("joins_fill", ""), ("joins_compare", ""), ("joins_scale", "image_scale word_positions"),
        ("joins_spacing", "image_scale"), ("puzzle_scale", "image_scale word_positions"), ("identification_list", ""),
        ("print_page", "")]
    after = TIPS[len(NEW):]
    assert [t.key for t in after[:5]] == ["go_to", "saved_searches", "letter_level", "witnesses", "responsa_star"]
    assert [t.key for t in after[5:8]] == ["catalog_search", "catalog_found", "title_fuzzy"]
    assert [t.requires for t in after[5:8]] == ["catalogue", "catalogue", ""]
    assert [t.key for t in after[8:11]] == ["features_search", "features_browse", "features_joins"]
    assert {t.used for t in after[8:11]} == {"features"}
    for tip in TIPS:
        assert TRANSLATIONS.get(tip.text), tip.key     # every tip has its Hebrew
        assert tip.text.count("**") % 2 == 0, tip.key
        assert TRANSLATIONS[tip.text].count("**") % 2 == 0, tip.key
        assert tip.needs in (None, "letter_index", "account"), tip.key
        assert set(tip.requires.split()) <= set(whats_new.GATES), tip.key


def _on_screen():
    """Every text of the program's own modules, in both languages; a number in its end is left out."""
    root, said = Path(__file__).resolve().parent.parent, set()
    for path in [root / "genizah_app.py", *(root / "desktop").rglob("*.py"), *(root / "shared").glob("*.py")]:
        if path.name in ("startup_tips.py", "genizah_translations.py") or path.name.startswith("whats_new"):
            continue
        said |= {node.value for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
                 if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    ends = re.compile(r"( \(\{n\}\)|\.\.\.| \(must NOT contain the text\))$")
    return ({ends.sub("", text).strip() for text in said},
            {ends.sub("", TRANSLATIONS.get(text, text)).strip() for text in said})


def test_a_name_in_bold_is_on_the_screen():
    english, hebrew = _on_screen()
    joined = {"Matched in / What's new", "מקורות ההתאמה / מה חדש"}        # desktop/result_filters.py puts them together
    for tip in TIPS:
        assert [n for n in re.findall(r"\*\*(.+?)\*\*", tip.text) if n not in english | joined] == [], tip.key
    new = [*NEW] + [TIPS_BY_KEY[key] for key in (
        "browse_identification", "joins_lab", "community", "ktiv", "other_side")]
    for tip in new:                     # the older Hebrew ones name some things by their own words
        assert [n for n in re.findall(r"\*\*(.+?)\*\*", TRANSLATIONS[tip.text]) if n not in hebrew | joined] == [], tip.key


def test_bold_escaping_and_direction():
    tip = startup_tips.Tip("t", "Use **A & B** <now>")
    assert tip_html(tip, lang="en") == "‎Use <b>A &amp; B</b> &lt;now&gt;"
    he = tip_html(TIPS_BY_KEY["go_to"], lang="he")
    assert he.startswith("‏Ctrl+G")          # a key first, still read right to left


def test_next_tip_skips_what_was_shown_or_is_in_use():
    assert next_tip([], []) is TIPS[0]
    assert next_tip([], [], TIPS[11:]).key == "go_to"
    assert next_tip(["go_to"], ["saved_search"], TIPS[11:]).key == "letter_level"
    assert next_tip([t.key for t in TIPS], []) is None
    # a tip with no feature to watch is skipped only once shown
    assert next_tip([t.key for t in TIPS if t.key != "result_keys"], ["anything"]).key == "result_keys"


def test_state_in_config(cfg):
    assert startup_tips.record_start() == 1 and startup_tips.record_start() == 2
    startup_tips.mark_seen(TIPS[0])
    startup_tips.mark_seen(TIPS[0])
    assert cfg[startup_tips.TIPS_SEEN_KEY] == [TIPS[0].key]
    startup_tips.mark_used("cite")
    writes = dict(cfg)
    startup_tips.mark_used("cite")                     # once per feature
    assert cfg == writes and startup_tips.features_used() == {"cite"}
    for _ in range(startup_tips.CLOSES_BEFORE_OFF - 1):
        assert not startup_tips.note_closed()
    startup_tips.note_engaged()                        # Show me / Next tip: the count starts again
    assert cfg[startup_tips.TIPS_CLOSED_KEY] == 0
    for _ in range(startup_tips.CLOSES_BEFORE_OFF - 1):
        startup_tips.note_closed()
    assert startup_tips.note_closed() and startup_tips.tips_off()


def test_the_strip():
    strip = TipStrip()
    got = []
    strip.show_me.connect(got.append)
    strip.previous_requested.connect(lambda: got.append("previous"))
    strip.next_requested.connect(lambda: got.append("next"))
    strip.closed.connect(lambda: got.append("close"))
    strip.turned_off.connect(lambda: got.append("off"))
    strip.set_tip(TIPS[0], "Show me", has_next=True, has_previous=True)
    assert not strip.isHidden() and strip.btn_show.text() == "Show me"
    for b in (strip.btn_show, strip.btn_previous, strip.btn_next, strip.btn_close, strip.btn_off):
        b.click()
    assert got == [TIPS[0], "previous", "next", "close", "off"]
    strip.set_tip(TIPS[0], "Show me", has_next=True)            # the first: Previous is there, off, as in the tour
    assert not strip.btn_previous.isHidden() and not strip.btn_previous.isEnabled()
    strip.set_tip(TIPS_BY_KEY["result_keys"], None, has_next=False)
    assert strip.btn_show.isHidden() and strip.btn_next.isHidden() and strip.btn_previous.isHidden()


class _Host:
    """The parts of GenizahGUI the tips use, with the real methods."""

    _maybe_show_startup_tip = GenizahGUI._maybe_show_startup_tip
    _show_next_tip = GenizahGUI._show_next_tip
    _offer_startup_tip = GenizahGUI._offer_startup_tip
    _show_all_tips = GenizahGUI._show_all_tips
    _tip_invitation = GenizahGUI._tip_invitation
    _tip_action_label = GenizahGUI._tip_action_label
    _tip_show_me = GenizahGUI._tip_show_me
    _tip_next = GenizahGUI._tip_next
    _tip_closed = GenizahGUI._tip_closed
    _tip_features_in_use = GenizahGUI._tip_features_in_use
    _tip_derived_features = GenizahGUI._tip_derived_features
    _tips_offered = GenizahGUI._tips_offered
    _catalog_features_in = staticmethod(GenizahGUI._catalog_features_in)
    _catalog_offered = True
    _tip_due = GenizahGUI._tip_due
    waits = ()                      # the checks of What's New that are not met here
    _MODE_INDEX_RESPONSA = GenizahGUI._MODE_INDEX_RESPONSA
    _MODE_INDEX_TITLE = GenizahGUI._MODE_INDEX_TITLE
    _MODE_INDEX_PGP_TAGS = GenizahGUI._MODE_INDEX_PGP_TAGS
    RESULTS_TEXT_KEY = GenizahGUI.RESULTS_TEXT_KEY

    def __init__(self):
        self.tip_strip = TipStrip()
        self.tip_strip.next_requested.connect(self._tip_next)           # as in the window
        self.tip_strip.previous_requested.connect(lambda: self._tip_next(back=True))
        self.whats_new_bar = QWidget()
        self.whats_new_bar.hide()
        self.notices = OneAtATime(None, self.whats_new_bar, self.tip_strip)
        self.actions = []
        self.whats_new = type("N", (), {"finish": lambda _self: self.actions.append("tour ended")})()

    def _run_tip_action(self, action):
        self.actions.append(action)

    def _maybe_offer_passage_build(self, explicit=False):
        self.actions.append(("build", explicit))

    def _corner_login_clicked(self):
        self.actions.append("login")


def test_no_tip_on_the_first_start_beside_whats_new_or_when_off(cfg, monkeypatch):
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    host = _Host()
    assert host._maybe_show_startup_tip() is None                  # the first start
    host.whats_new_bar.show()
    assert host._offer_startup_tip() is None                       # closing What's New does not bring one then
    assert host._maybe_show_startup_tip() is None                  # What's New is up
    assert not cfg.get(startup_tips.TIPS_SEEN_KEY)                 # so nothing counts as shown
    host.whats_new_bar.hide()
    assert host._offer_startup_tip() is TIPS[0]                    # it was closed (WhatsNew._dismissed)
    assert not host.tip_strip.isHidden()
    host.tip_strip.hide()
    assert host._offer_startup_tip() is None                       # one tip at a start
    assert host._maybe_show_startup_tip() is TIPS[1]
    cfg[startup_tips.TIPS_OFF_KEY] = True
    assert host._maybe_show_startup_tip() is None


def test_a_new_round_when_every_tip_was_shown_or_is_in_use(cfg, monkeypatch):
    """A case: 42 starts, every tip shown or its feature
    in use, so no tip at start, and Next tip closed the strip. A new round now
    starts; Next on a round's last tip goes on to another tip, never the same."""
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    # every feature in use but go_to's: go_to and the tips nothing retires are left
    cfg[startup_tips.FEATURES_USED_KEY] = sorted({t.used for t in TIPS if t.used and t.key != "go_to"})
    cfg[startup_tips.TIPS_SEEN_KEY] = [t.key for t in TIPS]
    cfg[startup_tips.TIPS_STARTS_KEY] = 41
    eligible = [t.key for t in TIPS if not t.used or t.key == "go_to"]
    assert eligible[:5] == ["joins_fill", "joins_compare", "joins_spacing", "print_page", "go_to"]
    host = _Host()
    assert host._maybe_show_startup_tip().key == "joins_fill"       # a new round, from the top
    assert cfg[startup_tips.TIPS_SEEN_KEY] == ["joins_fill"]
    assert not host.tip_strip.btn_next.isHidden()
    for key in eligible[1:]:
        host._tip_next()
        assert host.tip_strip.tip.key == key and not host.tip_strip.isHidden()
    host._tip_next()                                                 # the round's end: on, not closed
    assert host.tip_strip.tip.key == "joins_fill" and not host.tip_strip.isHidden()
    assert cfg[startup_tips.TIPS_SEEN_KEY] == ["joins_fill"]
    # the strip's tip is shown last in the new round, not again at once
    assert startup_tips.pick_tip([t.key for t in TIPS], [], TIPS[0].key) == (TIPS[1], True)
    # nothing left at all: no tip, and Next is not offered for a tip alone
    only = TIPS_BY_KEY["go_to"]
    assert startup_tips.pick_tip([], [], None, tips=(only,)) == (only, False)
    assert startup_tips.pick_tip(["go_to"], ["go_to"], "go_to", tips=(only,)) == (None, False)
    assert not startup_tips.has_other_tip(only, [], tips=(only,))


def test_a_version_with_new_tips_starts_them_again_from_the_new_ones(cfg, monkeypatch):
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    # as the release before left it: every tip shown, four closes in a row, and nothing said of which tips there were
    del cfg[startup_tips.TIPS_KNOWN_KEY]
    cfg.update({startup_tips.TIPS_STARTS_KEY: 41, startup_tips.TIPS_SEEN_KEY: [*OLD, "browse_results"],
                startup_tips.TIPS_CLOSED_KEY: 4, startup_tips.FEATURES_USED_KEY: ["go_to"]})
    host = _Host()
    assert host._maybe_show_startup_tip() is TIPS[0]
    assert cfg[startup_tips.TIPS_SEEN_KEY] == [TIPS[0].key]
    assert not host.tip_strip.btn_previous.isEnabled()
    host._tip_closed()
    assert not startup_tips.tips_off()                              # the closes begin again too
    # once only: the next start goes on, through the new ones to the old, without what is in use
    host = _Host()
    assert host._maybe_show_startup_tip() is TIPS[1]
    for tip in TIPS[2:11]:
        host.tip_strip.btn_next.click()
        assert host.tip_strip.tip is tip
    host.tip_strip.btn_next.click()
    assert host.tip_strip.tip.key == "saved_searches"
    # one more tip in a later version is enough
    cfg[startup_tips.TIPS_KNOWN_KEY] = [t.key for t in TIPS[1:]]
    assert _Host()._maybe_show_startup_tip() is TIPS[0]
    # turned off stays off
    del cfg[startup_tips.TIPS_KNOWN_KEY]
    cfg[startup_tips.TIPS_OFF_KEY] = True
    assert _Host()._maybe_show_startup_tip() is None and startup_tips.tips_off()


def test_previous_tip_goes_back_and_next_comes_forward_again(cfg, monkeypatch):
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    a, b, c, d, e = TIPS[:5]
    # two were shown in earlier starts, and one of those is not offered here any more
    cfg.update({startup_tips.TIPS_STARTS_KEY: 5, startup_tips.TIPS_SEEN_KEY: [a.key, "browse_results", b.key]})
    host = _Host()
    strip = host.tip_strip
    assert host._maybe_show_startup_tip() is c and strip.btn_previous.isEnabled()
    strip.btn_next.click()
    assert strip.tip is d
    startup_tips.mark_used(c.used)                      # used since: still there to come back to
    cfg[startup_tips.TIPS_CLOSED_KEY] = 3
    for tip, more in ((c, True), (b, True), (a, False)):
        strip.btn_previous.click()
        assert strip.tip is tip and strip.btn_previous.isEnabled() is more
        assert not strip.btn_next.isHidden() and not strip.isHidden()
    assert cfg[startup_tips.TIPS_CLOSED_KEY] == 0       # as Next tip: the closes in a row begin again
    assert host._show_next_tip(back=True) is a          # nothing before it
    for tip in (b, c, d, e):                            # forward the same way, then one not shown yet
        strip.btn_next.click()
        assert strip.tip is tip
    assert [k for k in cfg[startup_tips.TIPS_SEEN_KEY] if k in TIPS_BY_KEY] == [t.key for t in (a, b, c, d, e)]


def test_show_all_tips_again_includes_the_features_in_use_for_one_round(cfg, monkeypatch):
    """Settings > Show all tips again: every tip from the
    first, those for features in use too, the tips on, the first on the strip at
    once; the round after it skips the features in use again."""
    from PyQt6.QtWidgets import QCheckBox

    from desktop import settings_dialogs
    from desktop.settings_dialogs import SettingsDialog

    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    monkeypatch.setattr(genizah_app.passage_lifecycle, "passage_available", lambda: False)
    for name in ("load_app_config", "save_app_config"):
        monkeypatch.setattr(settings_dialogs, name, getattr(genizah_app, name))
    cfg[startup_tips.FEATURES_USED_KEY] = sorted({t.used for t in TIPS if t.used})
    cfg[startup_tips.TIPS_SEEN_KEY] = [t.key for t in TIPS]
    cfg[startup_tips.TIPS_OFF_KEY] = True
    host = _Host()
    dialog = type("D", (), {"chk_startup_tips": QCheckBox(), "main_win": host,
                            "_CANCEL_DEFAULTS": SettingsDialog._CANCEL_DEFAULTS, "reject": lambda self: None})()
    # Cancel in Settings undoes the button, though the round flag was never saved before
    SettingsDialog.refresh_config_snapshot(dialog)
    SettingsDialog._show_all_tips_again(dialog)
    assert startup_tips.all_round()
    SettingsDialog._on_cancel(dialog)
    assert not startup_tips.all_round() and startup_tips.tips_off()
    host.tip_strip.tip = None
    host.whats_new_bar.show()                           # What's New is over the tabs: the tip comes before it
    SettingsDialog._show_all_tips_again(dialog)
    assert host.whats_new_bar.isHidden() and host.actions == ["tour ended"] * 2
    assert dialog.chk_startup_tips.isChecked() and not startup_tips.tips_off()
    assert host.tip_strip.tip is TIPS[0] and not host.tip_strip.isHidden()       # in use, shown anyway
    for tip in TIPS[1:]:
        host._tip_next()
        assert host.tip_strip.tip.key == tip.key
    host._tip_next()                                   # the round is over: features in use skipped again
    assert host.tip_strip.tip.key == "joins_fill" and not host.tip_strip.isHidden()
    assert cfg[startup_tips.TIPS_ALL_KEY] is False and cfg[startup_tips.TIPS_SEEN_KEY] == ["joins_fill"]
    host.tip_strip.hide()                              # closed: What's New comes back
    assert not host.whats_new_bar.isHidden()


def test_invitations_and_show_me(cfg, monkeypatch):
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    monkeypatch.setattr(genizah_app.passage_lifecycle, "passage_available", lambda: False)
    host = _Host()
    host.corrections_client = type("C", (), {"current_user": None})()
    letter = TIPS_BY_KEY["letter_level"]
    assert host._tip_action_label(letter) == genizah_app.tr("Build the index")
    host._tip_show_me(letter)
    assert host.actions == [("build", True)]
    host._tip_show_me(TIPS_BY_KEY["community"])
    assert host.actions[-1] == "login"
    host.corrections_client.current_user = object()
    host._tip_show_me(TIPS_BY_KEY["community"])
    assert host.actions[-1] == "tab:community_tab"
    assert host._tip_action_label(TIPS_BY_KEY["section_keys"]) is None   # nothing to point at


def test_features_in_use_are_read_from_what_is_kept(cfg, monkeypatch):
    history = {"regular": [
        {"query": "#שלום# [2] (א/ב)", "search_params": {"mode_index": 2}, "pinned": True},
        {"query": "x", "search_params": {"mode_index": 0, "text_position": 2},
         "pre_search_filters": {"include_mode": True, "domains": ["Bible"],
                                "criteria": {"region": {"values": ["x"]}}}}],
        "composition": [{"query": "t", "search_params": {"comp_method": "passage"}}]}
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: history)
    cfg["nav_layout"] = "side"
    host = _Host()
    host.lists_mgr = type("L", (), {"data": {"items": {"a": {"lists": ["default"]}}},
                                     "get_projects": lambda self: [], "get_all_tags": lambda self: ["x"]})()
    found = host._tip_derived_features()
    assert {"responsa_search", "responsa_affixes", "responsa_or_gap", "saved_search", "position",
            "filters", "features", "letter_level", "side_menu", "list_items", "projects"} <= found
    # and they retire their tips
    assert next_tip([], host._tip_features_in_use(), TIPS[11:]).key == "go_to"
    assert next_tip(["go_to"], found, TIPS[11:]).key == "witnesses"     # saved searches and letter-level are in use


def test_every_show_me_and_wire_names_what_the_window_has():
    kinds = {"query", "responsa", "help", "history", "go_to", "pgp_tags", "witness_dialog", "joins_lab",
             "settings", "search_settings", "menu", "recent_list", "tab", "search", "composition", "browse",
             "catalog", "catalog_mode", "title_fuzzy", "window"}
    # Put on the window by the modules that build them, and pointed at by What's New too (tests/test_show_me_qt.py).
    in_bars = ("btn_b_print", "browse_finder")
    elsewhere = {stop.show for stop in DESKTOP} | {f"browse:{name}" for name in in_bars}
    bars = (Path(show_me.__file__).parent / "browse_bars.py").read_text(encoding="utf-8")
    assert all(f"win.{name} = " in bars for name in in_bars)
    for tip in TIPS:
        if not tip.show:
            continue
        kind, _, target = tip.show.partition(":")
        assert kind in kinds, tip.key
        if tip.show in elsewhere:
            continue
        if kind == "catalog":
            assert f"w.{target} = " in _CATALOG_SRC, (tip.key, target)
        elif target and kind in ("tab", "search", "responsa", "composition", "browse"):
            assert f"self.{target} = " in _SRC, (tip.key, target)
        assert f"elif kind == '{kind}'" in _SHOW_SRC or kind in show_me.TABS, kind
    for name, _signal, _feature, _cond in GenizahGUI._TIP_WIRES:
        assert f"self.{name} = " in _SRC, name


def test_main_window_wiring():
    assert "main_layout.addWidget(self.tip_strip)" in _SRC
    # asked for with the other bars of a start, last (tests/test_notice_order_qt.py)
    assert "notice_order.begin(self)" in _SRC
    assert "self._wire_tip_signals()" in _SRC
    settings = (Path(__file__).resolve().parent.parent / "desktop" / "settings_dialogs.py").read_text(encoding="utf-8")
    assert 'tr("Show a tip when the program starts")' in settings


def test_the_catalogue_tips_only_where_the_catalogue_is_offered(cfg, monkeypatch):
    """The catalogue search's two tips need its file (desktop/catalog_search.py::catalog_offered);
    Title's Fuzzy search has none to need."""
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    cfg[startup_tips.TIPS_STARTS_KEY] = 1
    before = [t.key for t in TIPS[:16]]
    cfg[startup_tips.TIPS_SEEN_KEY] = list(before)
    host = _Host()
    assert host._maybe_show_startup_tip().key == "catalog_search"
    host.waits = ("catalogue",)
    host.tip_strip.hide()                       # the next start
    assert [t.key for t in host._tips_offered()] == [
        t.key for t in TIPS if t.key not in ("catalog_search", "catalog_found")]
    cfg[startup_tips.TIPS_SEEN_KEY] = list(before)
    assert host._maybe_show_startup_tip().key == "title_fuzzy"


def test_a_tools_tip_only_where_the_tool_is_and_until_it_is_used(cfg, monkeypatch):
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: {"regular": [], "composition": []})
    host = _Host()
    assert host._tips_offered() == TIPS
    host.waits = ("image_scale", "gap_tool", "readings")
    assert [t.key for t in host._tips_offered()][:4] == ["word_places", "joins_fill", "joins_compare", "identification_list"]
    host.waits = ("word_positions",)            # no lines of writing: no "press a line", no "Extend the lines"
    assert [t.key for t in host._tips_offered()][:6] == [
        "new_results", "gap", "joins_fill", "joins_compare", "joins_spacing", "identification_list"]
    host.waits = ()
    # What was used while its dot was on it (desktop/new_controls.py) needs no tip.
    cfg[new_controls.USED_KEY] = ["matched_in_combo", "btn_b_word_places"]
    assert host._show_next_tip().key == "measure"
    marks = {name for stop in DESKTOP for name in stop.mark}
    assert {t.used for t in NEW} - {None} <= marks


def test_a_catalogue_or_title_fuzzy_search_in_the_history_retires_its_tip(cfg, monkeypatch):
    from desktop.catalog_search import MODE_INDEX_CATALOG
    history = {"regular": [
        {"query": "x", "search_params": {"mode_index": MODE_INDEX_CATALOG}},
        {"query": "y", "search_params": {"mode_index": 5, "catalog_options": {"near_spellings": True}}},
        {"query": "z", "search_params": {"mode_index": 5, "catalog_options": None}}],
        "composition": []}
    monkeypatch.setattr("shared.session_persistence.get_history", lambda *a: history)
    assert {"catalog_search", "title_fuzzy"} <= _Host()._tip_derived_features()
    assert GenizahGUI._catalog_features_in({"regular": history["regular"][2:]}) == set()
