# -*- coding: utf-8 -*-
"""The non-gui lane: the desktop letter-level gate and the
persistence validators.

Deliberately Qt-FREE. Every function under test is a method on GenizahGUI
that touches only attributes and widget-shaped objects, so it is exercised by
binding the UNBOUND method to a stub -- no QApplication, no event loop, and
therefore none of the segfault risk that puts a test in the gui lane. The gui
lane is for tests that genuinely need a window; these do not.
"""
from __future__ import annotations

import ast
import inspect
import textwrap
import io
import os
import re
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import desktop.passage_lifecycle as pl        # noqa: E402
import desktop.passage_local as pll  # noqa: E402
import desktop.passage_local_question as plq  # noqa: E402
import genizah_app                            # noqa: E402
from tests.passing_messages import StatusBar  # noqa: E402

APP = genizah_app.GenizahGUI
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ---------------------------------------------------------------------------
# Widget-shaped stubs. Only the surface the code under test actually uses.
# ---------------------------------------------------------------------------

class _Combo:
    def __init__(self, pairs, index=0):
        self._pairs = list(pairs)          # [(data, label), ...]
        self._index = index
        self.enabled = True
        self.visible = True
        self.tooltip = ''
        self.style = ''

    def count(self):
        return len(self._pairs)

    def itemData(self, i):
        return self._pairs[i][0]

    def itemText(self, i):
        return self._pairs[i][1]

    def currentData(self):
        if 0 <= self._index < len(self._pairs):
            return self._pairs[self._index][0]
        return None

    def currentIndex(self):
        return self._index

    def findData(self, value):
        for i, (data, _) in enumerate(self._pairs):
            if data == value:
                return i
        return -1

    def setCurrentIndex(self, i):
        self._index = i

    def blockSignals(self, _b):
        return False

    def setEnabled(self, b):
        self.enabled = bool(b)

    def setVisible(self, b):
        self.visible = bool(b)

    def setToolTip(self, s):
        self.tooltip = s

    def setStyleSheet(self, s):
        self.style = s


class _Label:
    def __init__(self):
        self.text = ''
        self.visible = False

    def setText(self, s):
        self.text = s

    def setVisible(self, b):
        self.visible = bool(b)

    def setStyleSheet(self, _s):
        pass

    def setWordWrap(self, _b):
        pass


class _Toggle:
    def __init__(self, checked=False):
        self._checked = checked

    def isChecked(self):
        return self._checked


class _Engine:
    """Stands in for SearchEngine. `index`/`searcher` are the attributes the
    gate must read -- `close_index` nulls them ON the engine while the window
    keeps holding the engine object."""

    def __init__(self, ready=True, local_ready=True):
        self.index = object() if ready else None
        self.searcher = object() if ready else None
        # The My Library side-index, which letter-level rows from the My
        # Library index read their text from.
        self.local_index = object() if local_ready else None
        self.local_searcher = object() if local_ready else None


class _Win:
    """Borrows the real methods rather than re-implementing them. The
    functions under test call back into `self`, so a bare stub object would
    only prove that an AttributeError is raised."""
    _passage_disabled_reason_now = APP._passage_disabled_reason_now
    _restored_provenance_is_valid = APP._restored_provenance_is_valid
    _passage_reason_text = APP._passage_reason_text
    _comp_passage_axis = APP._comp_passage_axis
    _comp_axis_label = APP._comp_axis_label
    _comp_export_settings_lines = APP._comp_export_settings_lines
    # Composition Search conditions: none set in these stubs.
    _comp_export_condition_lines = APP._comp_export_condition_lines
    _clear_compound_results = APP._clear_compound_results
    _comp_chunk_preference = APP._comp_chunk_preference
    _PASSAGE_FORCED_CONTROLS = APP._PASSAGE_FORCED_CONTROLS
    _passage_scan_in_flight = APP._passage_scan_in_flight
    _passage_batch_in_flight = APP._passage_batch_in_flight
    _witness_notify = APP._witness_notify
    _refresh_witness_panel = APP._refresh_witness_panel
    _comp_witness_state = APP._comp_witness_state
    _witness_dialog_is_open = APP._witness_dialog_is_open
    _reset_composition = APP._reset_composition
    _refuse_stop_during_passage_scan = APP._refuse_stop_during_passage_scan
    # Borrowed, not stubbed: Reset clears the auto-expand state before it
    # defers, and a stand-in would let that call vanish silently.
    _stop_auto_expand = APP._stop_auto_expand
    # New and a restore clear the chunk-size notice line.
    _clear_comp_chunk_notice = APP._clear_comp_chunk_notice

    def _emit_comp_search_telemetry(self, action, result_count=None):
        # A recorder, not the real one: New reports a batch it discards as
        # cancelled, and the telemetry module is not what this file tests.
        self.telemetry_actions = getattr(self, 'telemetry_actions', []) + [action]

    _on_pause_clicked = APP._on_pause_clicked
    _on_passage_build_finished = APP._on_passage_build_finished
    _passage_snapshot_must_wait = APP._passage_snapshot_must_wait
    # Borrowed: both index loads hand a held-back snapshot to it.
    _judge_deferred_comp_snapshot = APP._judge_deferred_comp_snapshot
    _display_restored_comp_snapshot = APP._display_restored_comp_snapshot
    _comp_method = APP._comp_method
    _restore_comp_passage_preferences = APP._restore_comp_passage_preferences
    _update_witness_affordance = APP._update_witness_affordance
    _witness_button_accent = APP._witness_button_accent
    _accent_amber_pair = APP._accent_amber_pair
    _text_position_accent = APP._text_position_accent
    _composition_tab_is_current = APP._composition_tab_is_current
    _honour_deferred_comp_method = APP._honour_deferred_comp_method
    # Borrowed: the demotion is where a NOT_BUILT deferral is recorded,
    # and a stand-in would let that recording vanish.
    _revert_comp_method_to_chunk = APP._revert_comp_method_to_chunk
    _announcement_allowed = APP._announcement_allowed
    _mark_announcement_seen = APP._mark_announcement_seen
    _retire_announcement = APP._retire_announcement
    _ANNOUNCE_WITNESSES = APP._ANNOUNCE_WITNESSES
    # Borrowed, not stubbed: the letter-level default is applied from two
    # handlers this file already drives, and a stand-in would let either call
    # vanish without a test noticing.
    _apply_default_comp_method = APP._apply_default_comp_method
    # The persistent-preference path also restores the Search tab's standing
    # exclusions and relabels them.
    _EXCLUSION_ATTRS = APP._EXCLUSION_ATTRS
    _EXCLUSION_LABELS = APP._EXCLUSION_LABELS
    _excl_get = APP._excl_get
    _update_exclusion_display = APP._update_exclusion_display


def _unannounced(w):
    """Cut a stub window off from the real `config.pkl`.

    The one-shot announcements live in the user's own app config, so a test
    that let them read it would pass or fail by whether the user had ever
    seen the badge -- green here, red on a fresh machine, and neither result
    about the code. Both caches are pre-seeded: allowed, and already
    written, so nothing reaches the disk in either direction.
    """
    w._announcements_allowed = {APP._ANNOUNCE_WITNESSES: True}
    w._announcements_written = {APP._ANNOUNCE_WITNESSES}
    return w


def _window(scope='genizah', lab=False, engine_ready=True, building=False):
    w = _unannounced(_Win())
    w.searcher = _Engine(engine_ready)
    w.comp_corpus_scope_combo = _Combo(
        [('genizah', 'G'), ('local', 'L'), ('all', 'A')],
        index={'genizah': 0, 'local': 1, 'all': 2}[scope])
    w.btn_lab_mode_toggle_comp = _Toggle(lab)
    w._passage_build_in_flight = building
    w._comp_corpus_scope = scope
    return w


# ---------------------------------------------------------------------------
# The readiness gate.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('ready,scope,lab,building,engine_ok,expected', [
    (True,  'genizah', False, False, True,  None),
    (False, 'genizah', False, False, True,  pl.REASON_NOT_BUILT),
    (True,  'genizah', True,  False, True,  pl.REASON_LAB_ACTIVE),
    (True,  'genizah', False, True,  True,  pl.REASON_BUILD_IN_FLIGHT),
    (True,  'genizah', False, False, False, pl.REASON_MAIN_INDEX_MISSING),
])
def test_the_gate_truth_table(monkeypatch, ready, scope, lab, building,
                              engine_ok, expected):
    monkeypatch.setattr(pl, 'passage_available', lambda: ready)
    w = _window(scope=scope, lab=lab, engine_ready=engine_ok, building=building)
    assert APP._passage_disabled_reason_now(w) == expected


@pytest.mark.parametrize(
    'g_ready,l_ready,scope,lab,g_build,l_build,engine_ok,local_ok,expected', [
        # My Library needs only its own index and the LOCAL side-index.
        (True,  True,  'local', False, False, False, True,  True,  None),
        (False, True,  'local', False, False, False, False, True,  None),
        (True,  False, 'local', False, False, False, True,  True,
         pll.REASON_LOCAL_NOT_BUILT),
        (True,  True,  'local', False, False, False, True,  False,
         pll.REASON_LOCAL_INDEX_MISSING),
        # Lab Mode and a My Library build refuse it; a Genizah build does not.
        (True,  True,  'local', True,  False, False, True,  True,
         pl.REASON_LAB_ACTIVE),
        (True,  True,  'local', False, False, True,  True,  True,
         pl.REASON_BUILD_IN_FLIGHT),
        (True,  True,  'local', False, True,  False, True,  True,  None),
        # All needs both indexes; the Genizah reasons come first.
        (True,  True,  'all',   False, False, False, True,  True,  None),
        (False, True,  'all',   False, False, False, True,  True,
         pl.REASON_NOT_BUILT),
        (True,  False, 'all',   False, False, False, True,  True,
         pll.REASON_LOCAL_NOT_BUILT),
        (True,  True,  'all',   False, True,  False, True,  True,
         pl.REASON_BUILD_IN_FLIGHT),
        (True,  True,  'all',   False, False, False, False, True,
         pl.REASON_MAIN_INDEX_MISSING),
        # A My Library build does not touch a Genizah-only search.
        (True,  False, 'genizah', False, False, True, True,  True,  None),
    ])
def test_the_gate_truth_table_my_library(monkeypatch, g_ready, l_ready, scope,
                                         lab, g_build, l_build, engine_ok,
                                         local_ok, expected):
    monkeypatch.setattr(pl, 'passage_available', lambda: g_ready)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: l_ready)
    # A library with pages: what every row above is about. An empty one is
    # the next test's.
    monkeypatch.setattr(pll, 'library_empty', lambda: False)
    w = _window(scope=scope, lab=lab, engine_ready=engine_ok,
                building=g_build)
    w.searcher = _Engine(engine_ok, local_ok)
    w._local_passage_build_in_flight = l_build
    assert APP._passage_disabled_reason_now(w) == expected


@pytest.mark.parametrize('g_ready,l_ready,scope,local_ok,expected', [
    # Genizah and My Library with nothing in My Library: the Genizah alone.
    # It asked to build an index of a library its user did not have.
    (True,  False, 'all',   True,  None),
    (True,  False, 'all',   False, None),     # no LOCAL side-index either
    # ... so a missing Genizah index is the Genizah's question, not My Library's.
    (False, False, 'all',   True,  pl.REASON_NOT_BUILT),
    # My Library alone, with nothing in it: told so, no build offered.
    (True,  False, 'local', True,  pll.REASON_LOCAL_EMPTY),
    # An installed My Library index is searched as before, whatever the library holds now.
    (True,  True,  'all',   True,  None),
    (True,  True,  'local', True,  None),
])
def test_the_gate_with_an_empty_my_library(monkeypatch, g_ready, l_ready,
                                           scope, local_ok, expected):
    monkeypatch.setattr(pl, 'passage_available', lambda: g_ready)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: l_ready)
    monkeypatch.setattr(pll, 'library_empty', lambda: True)
    w = _window(scope=scope)
    w.searcher = _Engine(True, local_ok)
    w._local_passage_build_in_flight = False
    assert APP._passage_disabled_reason_now(w) == expected


def test_the_gate_reads_my_library_once_for_both(monkeypatch):
    """Genizah and My Library reads My Library once, in `passage_scope`. A
    second reading could find it emptied since and refuse the scope as empty,
    the answer for My Library alone."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: False)
    reads = iter([False, True])
    monkeypatch.setattr(pll, 'library_empty', lambda: next(reads))
    w = _window(scope='all')
    w.searcher = _Engine(True, True)
    w._local_passage_build_in_flight = False
    assert APP._passage_disabled_reason_now(w) == pll.REASON_LOCAL_NOT_BUILT


def test_an_empty_my_library_never_offers_its_build(monkeypatch):
    """Choosing letter-level with Genizah and My Library, and no My Library,
    goes straight to letter-level search: no question about a My Library
    index (the user who reported it had never used My Library)."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: False)
    monkeypatch.setattr(pll, 'library_empty', lambda: True)
    monkeypatch.setattr(genizah_app, 'QMessageBox', _NoDialog)
    w = _window(scope='all')
    w._maybe_offer_local_passage_build = _NoDialog
    w.comp_method_combo = _Combo([('chunk', 'C'), ('passage', 'P')], index=1)
    w._apply_passage_mode_ui = lambda on: setattr(w, 'passage_ui', on)
    w._show_passage_reason = lambda key: setattr(w, 'reason_shown', key)
    w._save_session = lambda: None
    APP._on_comp_method_changed(w, 1)
    assert w.comp_method_combo.currentData() == 'passage'
    assert w.passage_ui is True and w.reason_shown is None


class _Box:
    """QMessageBox as the My Library question uses it: its buttons by text;
    `pick` is the text of the one clicked."""
    pick = None
    last = None

    class Icon:
        Question = 0

    class ButtonRole:
        AcceptRole, ActionRole, RejectRole = 0, 1, 2

    def __init__(self, *_a):
        self.buttons = {}
        _Box.last = self

    def addButton(self, text, _role):
        self.buttons[text] = object()
        return self.buttons[text]

    def clickedButton(self):
        return self.buttons.get(_Box.pick)

    def setWindowTitle(self, _t):
        pass

    setIcon = setText = setDefaultButton = setWindowTitle

    def exec(self):
        pass


GENIZAH_ONLY = plq.GENIZAH_ONLY


@pytest.mark.parametrize('scope, offered', [('all', True), ('local', False)])
def test_the_my_library_question_offers_the_genizah_alone_with_both(
        monkeypatch, scope, offered):
    """With Genizah and My Library, the question about My Library's index
    also offers what the person most likely wants now: letter-level search
    on the Genizah alone. With My Library alone, that would be another
    search than the one asked for."""
    monkeypatch.setattr(plq, 'QMessageBox', _Box)
    _Box.pick = None
    w = _window(scope=scope)
    APP._maybe_offer_local_passage_build(w, scope=scope)
    assert (genizah_app.tr(GENIZAH_ONLY) in _Box.last.buttons) is offered


def test_the_genizah_alone_button_runs_the_switch(monkeypatch):
    monkeypatch.setattr(plq, 'QMessageBox', _Box)
    _Box.pick = genizah_app.tr(GENIZAH_ONLY)
    w = _window(scope='all')
    calls = []
    monkeypatch.setattr(plq, 'search_genizah_only', lambda win: calls.append('genizah only'))
    w.run_local_passage_index_build = lambda: calls.append('build')
    APP._maybe_offer_local_passage_build(w, scope='all')
    assert calls == ['genizah only']


class _SignallingCombo(_Combo):
    """A combo whose change reaches its handler, as a person's choice does."""

    def __init__(self, pairs, index, on_change):
        super().__init__(pairs, index)
        self._on_change = on_change

    def setCurrentIndex(self, i):
        changed = i != self._index
        super().setCurrentIndex(i)
        if changed:
            self._on_change(i)


def test_search_the_genizah_only_switches_the_scope_and_the_method(
        monkeypatch):
    """The person chose letter-level with Genizah and My Library, My Library
    has pages but no letter-level index, and they answered "Search the
    Genizah only": the scope is the Genizah, letter-level search is on (the
    intent the question held back), and both are saved."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: False)
    monkeypatch.setattr(pll, 'library_empty', lambda: False)
    w = _window(scope='all')
    w.comp_corpus_scope_combo = _SignallingCombo(
        [('genizah', 'G'), ('local', 'L'), ('all', 'A')], 2,
        lambda i: APP._on_comp_corpus_scope_changed(w, i))
    w.comp_method_combo = _Combo([('chunk', 'C'), ('passage', 'P')], index=0)
    w._comp_method_deferred = 'passage'      # set when the question was asked
    w._revalidate_comp_method = lambda: APP._revalidate_comp_method(w)
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_comp_conditions_available = lambda: None
    w._apply_passage_mode_ui = lambda on: setattr(w, 'passage_ui', on)
    w._show_passage_reason = lambda key: setattr(w, 'reason_shown', key)
    saves = []
    w._save_session = lambda: saves.append(w.comp_method_combo.currentData())
    w._maybe_offer_passage_build = _NoDialog
    assert APP._passage_disabled_reason_now(w) == pll.REASON_LOCAL_NOT_BUILT
    plq.search_genizah_only(w)
    assert w._comp_corpus_scope == 'genizah'
    assert w.comp_method_combo.currentData() == 'passage'
    assert w._comp_method_deferred is None
    assert w.passage_ui is True and w.reason_shown is None
    assert saves[-1] == 'passage', 'the letter-level choice is saved'


def test_search_the_genizah_only_asks_for_a_missing_genizah_index(
        monkeypatch):
    monkeypatch.setattr(pl, 'passage_available', lambda: False)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: False)
    monkeypatch.setattr(pll, 'library_empty', lambda: False)
    w = _window(scope='all')
    w.comp_corpus_scope_combo = _SignallingCombo(
        [('genizah', 'G'), ('local', 'L'), ('all', 'A')], 2,
        lambda i: APP._on_comp_corpus_scope_changed(w, i))
    w.comp_method_combo = _Combo([('chunk', 'C'), ('passage', 'P')], index=0)
    w._comp_method_deferred = 'passage'
    w._revalidate_comp_method = lambda: APP._revalidate_comp_method(w)
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_comp_conditions_available = lambda: None
    w._save_session = lambda: None
    asked = []
    w._maybe_offer_passage_build = lambda explicit=False: asked.append(explicit)
    plq.search_genizah_only(w)
    assert w.comp_method_combo.currentData() == 'chunk'
    assert w._comp_method_deferred == 'passage', 'kept for a build or a load'
    assert asked == [True]
    # While the Genizah index is still loading, its load applies the choice: no question.
    asked.clear()
    w._passage_load_in_flight = True
    plq.search_genizah_only(w)
    assert asked == []


def _dispatch_src():
    return textwrap.dedent(inspect.getsource(APP.run_composition))


def test_dispatch_searches_the_scope_the_gate_judged():
    """Genizah and My Library with nothing in My Library passes the gate as
    the Genizah alone; the run must then search the Genizah alone too, not
    ask for a My Library index the gate let it past. My Library is read ONCE:
    a scan that commits its first file between two readings would have the
    gate pass the Genizah and the run search both. Resolved before the pins
    and the workers read the scope."""
    src = _dispatch_src()
    assert src.count('passage_local.passage_scope(') == 1
    assert re.search(r'_passage_scope = passage_local\.passage_scope\(_comp_scope\)\s+'
                     r'_passage_reason = self\._passage_disabled_reason_now\(\s*'
                     r'scope=_passage_scope, resolve_scope=False\)', src)
    at = src.index('_comp_scope = _passage_scope')
    assert at < src.index('**passage_local.scope_pins(_comp_scope)')


def test_dispatch_judges_the_method_before_reading_its_settings():
    """Letter-level search forces the chunk controls (`_PASSAGE_FORCED_CONTROLS`), and falling
    back to chunk at dispatch gives them back. Read before the fall back, a chunk search ran
    with the forced five-word Exact settings while the controls showed the user's own (the
    library gets its first file after letter-level was chosen with nothing in it)."""
    src = _dispatch_src()
    judged = src.index('self._revert_comp_method_to_chunk(_passage_reason)')
    for name, _kind, _forced in APP._PASSAGE_FORCED_CONTROLS:
        reads = [m.start() for m in re.finditer(r'self\.%s\.(value|currentIndex|currentData)\(\)'
                                                % name, src)]
        assert reads, name
        assert all(judged < at for at in reads), name


def test_conditions_are_judged_on_the_scope_chosen():
    """The conditions strip freezes conditions for any scope but Genizah
    (`_refresh_comp_conditions_available` reads the combo). The run must refuse
    them the same way, not apply them because Genizah and My Library, with
    nothing in My Library, searched the Genizah alone."""
    src = _dispatch_src()
    call = src[src.index('self._comp_compound_gate('):]
    call = call[:call.index(')')]
    assert '_comp_chosen_scope' in call and '_comp_scope,' not in call


def test_the_gate_reads_the_engines_attributes_not_the_engine_object(
        monkeypatch):
    """`SearchEngine.close_index` sets `index = None; searcher = None` ON the
    engine; the window's own reference stays non-None for the whole re-index.
    A gate written as `self.searcher is not None` reads READY across that
    entire window, and every passage row's text fetch then returns None."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    w = _window()
    assert APP._passage_disabled_reason_now(w) is None
    w.searcher.index = None        # exactly what close_index does
    w.searcher.searcher = None
    assert w.searcher is not None, 'the engine OBJECT is still held'
    assert APP._passage_disabled_reason_now(w) == pl.REASON_MAIN_INDEX_MISSING


def test_every_reason_key_has_translated_text(monkeypatch):
    """A reason with no text shows an empty label, which reads as a silent
    refusal -- the selection snaps back and nothing says why. And each has
    its Hebrew."""
    from shared.genizah_translations import TRANSLATIONS
    w = _Win()
    for key in (pl.REASON_SCOPE, pl.REASON_NOT_BUILT, pl.REASON_LAB_ACTIVE,
                pl.REASON_BUILD_IN_FLIGHT, pl.REASON_MAIN_INDEX_MISSING,
                pll.REASON_LOCAL_NOT_BUILT, pll.REASON_LOCAL_INDEX_MISSING,
                pll.REASON_LOCAL_EMPTY, 'opening'):
        text = APP._passage_reason_text(w, key)
        assert text and text.strip(), ('no text for reason key', key)
    asked = []
    monkeypatch.setattr(genizah_app, 'tr', lambda s: asked.append(s) or s)
    APP._passage_reason_text(w, pll.REASON_LOCAL_EMPTY)
    # The eight gate reasons, and 'opening': what NOT_BUILT shows while the index loads.
    assert len(asked) == 9
    for s in asked:
        assert s in TRANSLATIONS, 'no Hebrew for %r' % s[:70]


# ---------------------------------------------------------------------------
# Provenance: which saved snapshots may still be shown.
# ---------------------------------------------------------------------------

def test_a_pre_v9_snapshot_without_provenance_is_never_discarded(monkeypatch):
    """MIGRATION. Sessions written before this phase carry no provenance at
    all; they are chunk by definition. Discarding them would delete a user's
    restored results for lacking fields that did not exist when they were
    written."""
    monkeypatch.setattr(pl, 'passage_available', lambda: False)
    w = _window(scope='local')          # the least favourable live state
    assert APP._restored_provenance_is_valid(w, {'results': [1, 2, 3]}) is True


def test_a_chunk_snapshot_survives_a_state_that_forbids_passage(monkeypatch):
    monkeypatch.setattr(pl, 'passage_available', lambda: False)
    w = _window(scope='local', lab=True)
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'chunk'}) is True


def test_a_passage_snapshot_stamped_local_is_discarded(monkeypatch):
    """Not merely stale -- impossible. Re-displaying it would attribute rows
    to a search the app would refuse to run."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    w = _window(scope='genizah')        # the LIVE scope is fine...
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'passage',
            'last_result_scope': 'local'}) is False, (
        'the stamped scope is what describes these rows, not the live combo')


def test_a_passage_snapshot_stamped_all_is_judged_as_stamped(monkeypatch):
    """A letter-level result stamped 'all' searched My Library through its index (a run that
    fell back to the Genizah alone stamps 'genizah'). With that index gone and the library
    emptied since, its My Library rows describe a search the app would refuse: discarded, not
    passed as the Genizah alone."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: False)
    monkeypatch.setattr(pll, 'library_empty', lambda: True)
    w = _window(scope='all')
    w.searcher = _Engine(True, True)
    w._local_passage_build_in_flight = False
    assert APP._passage_disabled_reason_now(w) is None, 'a new search may run, on the Genizah'
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'passage', 'last_result_scope': 'all'}) is False
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'passage', 'last_result_scope': 'genizah'}) is True


def test_a_passage_snapshot_is_kept_when_it_could_still_run(monkeypatch):
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    w = _window(scope='local')          # live scope has since changed...
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'passage',
            'last_result_scope': 'genizah'}) is True, (
        'a genizah-stamped snapshot must survive the user changing scope')


def test_a_passage_snapshot_is_discarded_when_the_index_is_gone(monkeypatch):
    monkeypatch.setattr(pl, 'passage_available', lambda: False)
    w = _window(scope='genizah')
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'passage',
            'last_result_scope': 'genizah'}) is False


def test_a_garbage_method_stamp_is_refused(monkeypatch):
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    w = _window()
    assert APP._restored_provenance_is_valid(
        w, {'last_result_method': 'sideways'}) is False


# ---------------------------------------------------------------------------
# Policy axes: each validated on its own.
# ---------------------------------------------------------------------------

def _axis_window():
    w = _unannounced(_Win())
    w.comp_passage_width_combo = _Combo(
        [('standard-40', ''), ('wide-40', ''), ('wider-40', ''),
         ('widest-40', ''), ('max-40', '')], index=3)
    w.comp_passage_length_combo = _Combo([('normal', ''), ('short', '')])
    w.comp_passage_depth_combo = _Combo(
        [('normal', ''), ('deep', ''), ('deepest', '')])
    return w


def test_the_axis_defaults_match_the_web_surface():
    w = _axis_window()
    assert APP._comp_passage_axis(w, 'width') == 'widest-40'
    assert APP._comp_passage_axis(w, 'length') == 'normal'
    assert APP._comp_passage_axis(w, 'depth') == 'normal'


def test_an_unaddressable_axis_degrades_to_its_own_default():
    """`compose` RAISES on an unknown preset, so an axis that cannot name a
    value must be caught here -- and it must cost only its OWN axis.

    Note what this does NOT test: putting a bogus string into the combo's
    own item list makes that string a valid option by construction, so the
    membership check could never reject it. The reachable failure is an
    index that addresses no item, which is what a partially-built or
    cleared combo looks like."""
    w = _axis_window()
    w.comp_passage_width_combo._index = 99
    assert APP._comp_passage_axis(w, 'width') == 'widest-40'
    assert APP._comp_passage_axis(w, 'length') == 'normal', (
        'a bad width axis took the length axis down with it')


def test_a_persisted_axis_value_that_is_not_an_option_is_ignored():
    """Where the real independent validation lives: a stale or hand-edited
    persisted value has no matching option, so the axis keeps its current
    value instead of being set to something `compose` would raise on."""
    w = _axis_window()
    w.comp_method_combo = _Combo([('chunk', ''), ('passage', '')])
    w._apply_passage_mode_ui = lambda _on: None
    w._show_passage_reason = lambda _k: None
    w._refresh_comp_method_enabled = lambda: None
    APP._restore_comp_passage_preferences(w, {
        'comp_method': 'chunk',
        'comp_passage_width': 'nonsense-99',
        'comp_passage_depth': 'deepest',
    })
    assert APP._comp_passage_axis(w, 'width') == 'widest-40', (
        'an unknown persisted width was written into the widget anyway')
    assert APP._comp_passage_axis(w, 'depth') == 'deepest', (
        'a good axis was discarded along with the bad one')


def test_a_missing_axis_widget_still_yields_its_default():
    w = _Win()
    for axis in ('width', 'length', 'depth'):
        assert APP._comp_passage_axis(w, axis) in (
            'widest-40', 'normal')


# ---------------------------------------------------------------------------
# Source-anchored: the choke point is actually used at every site that needs it.
# These are the checks that catch a caller quietly growing its own
# copy of the predicate.
# ---------------------------------------------------------------------------

# genizah_app.py is 1.48 MB / 183,794 AST nodes -- 0.25 s to parse, 0.10 s to
# walk. These helpers are called 46 times in this file, and re-read, re-parsed
# and re-walked it every single time. The file cannot change mid-run, so the
# read, the parse and the name->segment index are built once here.
#
# This caches ONLY the unmodified module. The `ast.parse(src)` calls further
# down that parse a locally-built or deliberately-altered string are left
# alone: caching those would change what is asserted.
_APP_CACHE = {}


def _app_source():
    if 'src' not in _APP_CACHE:
        _APP_CACHE['src'] = io.open(os.path.join(REPO_ROOT, 'genizah_app.py'),
                                    encoding='utf-8').read()
    return _APP_CACHE['src']


# `ast.get_source_segment` re-splits the whole 1.48 MB file on EVERY call
# (99.9 ms measured), so it is used once here and never per assertion. Lines are
# split once; a node's segment is sliced out of them.
#
# col_offset / end_col_offset are UTF-8 BYTE offsets, not character offsets. A
# plain str slice is therefore wrong on any line containing a multi-byte
# character -- genizah_app.py has emoji in UI strings, and a naive slice
# overshot into the trailing newline on exactly those lines. Verified
# byte-identical to ast.get_source_segment across all 1,657 functions and
# methods in the file.
# The line split must agree with the tokenizer's, or every lineno below it is
# off by the number of disagreements. `str.splitlines` breaks on characters
# Python's tokenizer treats as ordinary whitespace -- form feed most plausibly,
# since it is legal in Python source and some tools emit it as a page break --
# so _EXTRA_SPLIT_CHARS is asserted absent rather than assumed absent.
# The file has none today, and the assertion is what
# makes that a checked fact instead of a lucky one.
_EXTRA_SPLIT_CHARS = '\v\f\x1c\x1d\x1e\x85  '


def _split_lines_for_ast(src):
    bad = sorted({c for c in _EXTRA_SPLIT_CHARS if c in src})
    assert not bad, (
        'genizah_app.py contains %s, which str.splitlines breaks on but '
        'Python does not count as a line -- every AST lineno past the first '
        'occurrence would be shifted, so slice with a tokenizer-faithful '
        'split instead of str.splitlines'
        % ', '.join('U+%04X' % ord(c) for c in bad))
    return src.splitlines(keepends=True)


def _node_segment(lines, node):
    first, last = node.lineno - 1, node.end_lineno - 1
    if first == last:
        return (lines[first].encode('utf-8')
                [node.col_offset:node.end_col_offset].decode('utf-8'))
    head = lines[first].encode('utf-8')[node.col_offset:].decode('utf-8')
    tail = lines[last].encode('utf-8')[:node.end_col_offset].decode('utf-8')
    return ''.join([head] + lines[first + 1:last] + [tail])


def _app_index():
    """(functions, methods) AST NODES keyed by name, plus the split lines.

    Nodes, not segments: extracting 1,657 segments up front cost 165 s. The
    segment is sliced on demand instead. `functions` keeps the FIRST function
    of each name, exactly as the previous `ast.walk` + first-match loop did.
    """
    if 'index' not in _APP_CACHE:
        src = _app_source()
        tree = ast.parse(src)
        functions, methods = {}, {}
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                functions.setdefault(node.name, node)
            elif isinstance(node, ast.ClassDef):
                for fn in node.body:
                    if isinstance(fn, ast.FunctionDef):
                        methods.setdefault((node.name, fn.name), fn)
        _APP_CACHE['index'] = (functions, methods,
                               _split_lines_for_ast(src))
    return _APP_CACHE['index']


def _function_source(name):
    functions, _methods, lines = _app_index()
    if name not in functions:
        raise AssertionError('%s not found in genizah_app.py' % name)
    return _node_segment(lines, functions[name])


def test_dispatch_revalidates_the_method_through_the_wrapper():
    seg = _function_source('run_composition')
    assert '_passage_disabled_reason_now(' in seg, (
        'run_composition must re-check the gate: a restore path, a scope '
        'flip or a re-index can leave passage selected when it is no longer '
        'allowed, and dispatch is the last place that can still fall back '
        'to chunk instead of raising inside a worker thread')


def test_the_restore_path_revalidates_too():
    seg = _function_source('_restore_comp_passage_preferences')
    assert '_passage_disabled_reason_now(' in seg


def test_recursive_search_branches_by_engine_rather_than_refusing():
    """"Recursive" means something different per engine, and both meanings
    are correct for their own engine.

    Chunk decomposes a query into independent per-chunk lookups with no
    shared budget, so concatenating result texts is exactly equivalent to a
    union -- measured, 392 manuscripts both ways with an empty difference in
    both directions. The passage engine spends a per-query POSTING budget, so
    the same concatenation starves: 48.2% against 74.1% fused, and below the
    56.7% of the best SINGLE witness.

    This replaces a guard that asserted the function REFUSED in passage mode.
    That assertion still passes against the branching version -- both
    `_comp_method()` and `'passage'` appear either way -- so it had stopped
    testing anything it claimed to.
    """
    seg = _function_source('run_recursive_composition')
    assert "_run_auto_expand()" in seg, (
        'the passage branch no longer runs rank-fused expansion')
    assert "combined_text" in seg, (
        'the chunk branch no longer concatenates -- that is correct for it')
    # The passage branch must RETURN before reaching the concatenation.
    passage_at = seg.index("'passage'")
    concat_at = seg.index("combined_text")
    assert passage_at < concat_at, (
        'a passage run falls through into the concatenating path')


def test_the_retired_refusal_string_is_gone_from_the_code():
    """The button is no longer disabled in letter-level mode, so the message
    explaining why it was has no caller. A string left behind outlives the
    behaviour it described and reappears in the next translation sweep."""
    assert 'Recursive search uses chunk search for now' not in _app_source()
    from shared import genizah_translations
    assert not [k for k in genizah_translations.TRANSLATIONS
                if 'Recursive search uses chunk search' in k], (
        'the retired message is still in the translation table')


def test_the_close_check_runs_before_any_shutdown_state_is_set():
    """Deferring AFTER `_app_shutting_down = True` leaves a running app whose
    telemetry and session-save paths are already disarmed."""
    seg = _function_source('closeEvent')
    defer = seg.index('self._defer_close_for_passage')
    # Match the STATEMENT, not the string: the comment above it quotes
    # `_app_shutting_down = True` verbatim, and a bare `.index()` finds the
    # comment first -- which made this gate fail against correct code.
    match = re.search(r'^\s*self\._app_shutting_down = True$', seg,
                      re.MULTILINE)
    assert match is not None, 'the shutdown flag statement moved or changed'
    flag = match.start()
    assert defer < flag, (
        'the busy-worker check must run before the shutdown flag is set')


def test_this_feature_never_terminates_a_thread():
    """Terminating a passage scan kills a thread holding live memory
    mappings; terminating a build strands a multi-GB staging directory."""
    for name in ('_defer_close_for_passage', '_retry_pending_close',
                 '_passage_workers_busy', '_finish_passage_build',
                 '_start_passage_build_worker'):
        seg = _function_source(name)
        assert 'terminate()' not in seg, (name, 'calls terminate()')


def test_the_stop_paths_all_route_through_the_one_guard():
    for name in ('toggle_composition', 'cancel_composition'):
        seg = _function_source(name)
        assert '_refuse_stop_during_passage_scan()' in seg, (
            name, 'does not consult the passage stop guard')
    # New is not a Stop (GS-14): it clears the tab at once and the scan
    # ends in the background, held; tests/test_new_keeps_session_file.py has the behaviour.
    assert '_refuse_stop_during_passage_scan()' not in _function_source('_reset_composition')


def test_the_release_seam_forwards_the_generation():
    """The late-close guard is only as good as the seam's cooperation: a seam
    that accepts `expect_generation` and then calls `close_passage_state()`
    with no argument compiles, runs, and silently reinstates the bug."""
    seg = _function_source('_on_passage_release_requested')
    assert 'close_passage_state(' in seg
    assert 'expect_generation' in seg, (
        'the seam drops the generation it was handed')


def test_the_telemetry_method_prop_is_allowlisted_and_emitted():
    """End-to-end or not at all: the chokepoint silently drops any property
    not on the allowlist, so emitting without listing ships a scrubbed
    field that looks wired."""
    from desktop import telemetry
    assert 'method' in telemetry._ALLOWED_PROPS
    seg = _function_source('_emit_comp_search_telemetry')
    assert "'method'" in seg


# ---------------------------------------------------------------------------
# Shared vocabulary: the web already has strings
# for this feature -- use them, and if we change one, change both. Both
# surfaces read the SAME genizah_translations.TRANSLATIONS, so identical
# English is what makes that true mechanically rather than by discipline.
# ---------------------------------------------------------------------------

def _tr_strings(rel_path):
    src = io.open(os.path.join(REPO_ROOT, rel_path), encoding='utf-8').read()
    out = set()
    for node in ast.walk(ast.parse(src)):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == 'tr' and node.args):
            a = node.args[0]
            if isinstance(a, ast.Constant) and isinstance(a.value, str):
                out.add(a.value)
    return out


# The strings BOTH surfaces show for the same thing. Not a third copy to
# drift: the test asserts each one is present in both files, so editing
# either surface alone fails here and names the other.
_SHARED_WITH_WEB = (
    # Method selector items
    'Chunk search (slower)',
    'Letter-level search',
    # Policy axis labels and items
    'Match width', 'Passage length', 'Search depth',
    'Narrow (near-exact)', 'Medium width', 'Wide width',
    'Very wide', 'Maximal (may add noise)',
    'Normal passages', 'Also short passages',
    'Only long passages',
    'Normal (fast)', 'Deep (slower, more witnesses)',
    'Deepest (slowest, most)',
    # What each option does is not here: both apps take it from
    # shared/option_help.py (tests/test_option_help.py).
)


# The six that predate this work and are tracked separately. Listed rather
# than pattern-matched so adding a seventh is a deliberate act.
_UNTRANSLATED_BEFORE_THIS_WORK = {
    'Filter Local', 'JSON', 'No Local', 'Only Local', 'PGP',
    'Library Hide filter not applied to search/composition',
}


@pytest.mark.parametrize('rel_path', ['genizah_app.py',
                                      os.path.join('web', 'pages',
                                                   'parallels.py'),
                                      os.path.join('desktop',
                                                   'lists_web_removals_dialog.py'),
                                      os.path.join('desktop', 'passage_build_end.py')])
def test_every_tr_string_has_a_hebrew_entry(rel_path):
    """`tr()` returns its ARGUMENT when the table has no entry, so a missing
    translation is invisible on an English machine and shows up as a lone
    English control on a Hebrew one. Nothing fails; it just reads wrong.

    That is how the web shipped "Witness text is too long (max {cap}
    characters)" untranslated across three call sites -- found only when the
    desktop needed the same string.

    Both files, because these two surfaces share one table: an English string
    added to either without an entry is the same defect.
    """
    from shared import genizah_translations

    used = _tr_strings(rel_path)
    missing = sorted(
        s for s in used
        if s not in genizah_translations.TRANSLATIONS
        and s.isascii()                       # Hebrew literals are their own text
        and s not in _UNTRANSLATED_BEFORE_THIS_WORK
    )
    assert missing == [], (
        'these tr() strings have no Hebrew and will render in English on a '
        'Hebrew machine: %r' % (missing,))


@pytest.mark.parametrize('shared', _SHARED_WITH_WEB)
def test_the_desktop_and_web_say_the_same_thing(shared):
    """Identical English on both surfaces, so one TRANSLATIONS entry serves
    both and a reworded string cannot land on one surface only.

    If this fails, the fix is almost never to edit this list -- it is to make
    the two surfaces agree again."""
    web = _tr_strings(os.path.join('web', 'pages', 'parallels.py'))
    app = _tr_strings('genizah_app.py')
    assert shared in web, (
        'the web no longer uses this string; if it was reworded there, the '
        'desktop needs the same rewording')
    assert shared in app, (
        'the desktop no longer uses this string; the two surfaces have '
        'drifted into separate vocabularies for one feature')


def test_the_method_is_explained_by_its_help_mark_not_a_tooltip():
    """A single tooltip on a two-option control describes BOTH options as if
    they were one. The "?" beside the combo names each method on its own line
    and ticks the selected one (shared/option_help.py, 'search_method'); the
    live line that used to sit under the row is gone with the badge."""
    app_src = _app_source()
    assert "_oh.wrap(self.comp_method_combo, 'search_method'" in app_src, (
        'the method combo lost its "?"')
    assert 'comp_method_combo.setToolTip' not in app_src, (
        'a combined tooltip on the method combo describes both methods')
    for gone in ('lbl_comp_method_help', 'lbl_comp_method_new',
                 '_ANNOUNCE_METHOD'):
        assert gone not in app_src, (
            '%s is back beside the method combo, which the "?" replaced' % gone)


def test_the_deep_search_warning_is_a_desktop_only_line_of_the_shared_text():
    """The desktop says one thing the web does not: Stop will not answer
    during a deep search. It is a desktop-only line of the shared Search
    depth entry, not a desktop copy of the entry, so the shared lines cannot
    fork into a second version that stops changing when the web's does."""
    from shared import option_help as oh
    depth = oh.entry('search_depth')
    warning = [ln for ln in depth.lines if ln.warning]
    assert [(ln.text, ln.app) for ln in warning] == [
        ('A deep search cannot be interrupted once it has started.', oh.DESKTOP)]
    assert warning[0] not in depth.lines_for(oh.WEB)
    app_src = _app_source()
    assert "(self.comp_passage_depth_combo, 'search_depth')" in app_src
    assert 'How much of the corpus' not in app_src, 'the desktop has its own copy again'


# ---------------------------------------------------------------------------
# The Hebrew gate. Both directions, because both fail silently --
# an untranslated string shows English inside a Hebrew UI, and a dead entry
# is a string someone renamed on one side only.
# ---------------------------------------------------------------------------

_PHASE146_BLOCK_MARKER = '# --- Desktop letter-level (passage) search'
_HEBREW = re.compile(r'[\u0590-\u05FF]')


def _phase146_translation_keys():
    """The keys of the letter-level block in genizah_translations.py, read from
    the source rather than by diffing against a base commit -- this has to
    keep working long after the branch is merged."""
    src = io.open(os.path.join(REPO_ROOT, 'shared/genizah_translations.py'),
                  encoding='utf-8').read()
    start = src.index(_PHASE146_BLOCK_MARKER)
    block = src[start:]
    tree = ast.parse(block[block.index('TRANSLATIONS.update('):])
    call = tree.body[0].value
    return [(k.value, v.value) for k, v in zip(call.args[0].keys,
                                               call.args[0].values)]


def test_every_letter_level_string_has_real_hebrew():
    pairs = _phase146_translation_keys()
    assert len(pairs) >= 30, ('the letter-level block shrank unexpectedly: %d'
                              % len(pairs))
    for en, he in pairs:
        assert _HEBREW.search(he), (
            'no Hebrew characters in the translation of %r -- an untranslated '
            'entry shows English inside a Hebrew UI, which is worse than a '
            'missing key because nothing reports it' % en[:60])
        assert he != en, ('translation is identical to the English', en[:60])


def test_no_phase146_translation_is_dead():
    """A key nothing calls is a string that was reworded on one side only."""
    # "Already running" and its text sit in this block; the start gate shows them now.
    used = _tr_strings('genizah_app.py') | _tr_strings(
        os.path.join('desktop', 'settings_dialogs.py')) | _tr_strings(
        os.path.join('desktop', 'data_location_gate.py')) | _tr_strings(
        os.path.join('desktop', 'passage_local_question.py'))   # the My Library question
    for en, _he in _phase146_translation_keys():
        assert en in used, (
            'nothing calls tr() with %r any more; if it was reworded, the '
            'translation entry needs the same rewording' % en[:60])


def test_the_placeholder_counts_match():
    """`{}` counts must agree, or `.format()` raises at runtime in Hebrew
    only -- a crash no English-locale test run would ever see."""
    for en, he in _phase146_translation_keys():
        assert en.count('{}') == he.count('{}'), (
            'placeholder count differs for %r: %d vs %d'
            % (en[:50], en.count('{}'), he.count('{}')))


def test_the_disk_check_runs_before_the_confirmation():
    """Check the drive first. The worker's own
    preflight is authoritative but runs AFTER the user has approved a 7 GB
    build, so being refused there means being asked to consent to something
    that could never start."""
    seg = _function_source('run_passage_index_build')
    check = seg.index('disk_usage')
    promise = seg.index('QMessageBox.question')
    assert check < promise, (
        'the free-space check must run before the confirmation dialog')
    assert 'STAGING_DIRNAME' in seg, (
        'a crashed staging tree holds space the build reclaims; not counting '
        'it refuses every retry after a failure, forever')


# ---------------------------------------------------------------------------
# Startup wiring. Everything else was wired -- dispatch, the gate, the build --
# and none of it was reachable across a restart, because nothing opened the
# index at launch. `_state` was None on every start, so the gate said "not
# built" and offered to rebuild a 3.5 GB artifact already sitting on disk.
# ---------------------------------------------------------------------------

def test_startup_actually_opens_the_index():
    """The single call that makes the feature reachable at all."""
    seg = _function_source('on_startup_finished')
    assert '_start_passage_load()' in seg, (
        'startup never loads the letter-level index, so it can only ever be '
        'used in the session that built it')


def test_the_load_worker_recovers_and_opens():
    """`recover_at_startup` is both halves: it walks the candidates, promotes
    whichever actually opens, and returns that opened index. Calling
    `load_passage_state` instead would open the live directory without ever
    repairing a run that died mid-swap."""
    src = io.open(os.path.join(REPO_ROOT, 'desktop', 'passage_workers.py'),
                  encoding='utf-8').read()
    assert 'recover_at_startup' in src, (
        'the startup worker does not run recovery')
    tree = ast.parse(src)
    names = [n.name for n in ast.walk(tree)
             if isinstance(n, ast.ClassDef)]
    assert 'PassageLoadThread' in names


def test_the_loaded_index_is_installed(monkeypatch):
    installed = []
    monkeypatch.setattr(pl, 'install_passage_state',
                        lambda st: installed.append(st) or True)
    w = _Win()
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    idx = object()
    result = type('R', (), {'index': idx, 'live_dir': 'd',
                            'status': 'live_ok'})()
    APP._on_passage_loaded(w, result)
    assert installed and installed[0].index is idx, (
        'the index the startup worker opened was never installed, so '
        'passage_available() stays False and the feature stays hidden')


def test_nothing_is_installed_when_there_is_no_index(monkeypatch):
    installed = []
    monkeypatch.setattr(pl, 'install_passage_state',
                        lambda st: installed.append(st) or True)
    w = _Win()
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    result = type('R', (), {'index': None, 'live_dir': '',
                            'status': 'no_prior_state'})()
    APP._on_passage_loaded(w, result)
    assert installed == []


def test_a_restored_passage_preference_survives_the_load_race(monkeypatch):
    """The restore runs ~200ms after launch; the index finishes opening later.
    So a session saved with letter-level search selected is demoted to chunk
    before the index has had any chance to load, and the user's method is
    silently lost on EVERY launch unless the intent is remembered."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pl, 'install_passage_state', lambda st: True)
    w = _window(scope='genizah')
    w.comp_method_combo = _Combo([('chunk', ''), ('passage', '')], index=0)
    w._comp_method_deferred = 'passage'
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    w._apply_passage_mode_ui = lambda _on: None
    w._show_passage_reason = lambda _k: None

    APP._on_passage_loaded(w, type('R', (), {
        'index': object(), 'live_dir': 'd', 'status': 'live_ok'})())

    assert w.comp_method_combo.currentData() == 'passage', (
        "the user's restored method was dropped because the index had not "
        'finished loading when the restore ran')
    assert w._comp_method_deferred is None, 'the deferral must be one-shot'


def test_only_a_not_built_demotion_is_deferred():
    """A demotion for scope or Lab Mode reflects real current state and must
    stand -- re-applying it later would override the user."""
    seg = _function_source('_restore_comp_passage_preferences')
    assert 'REASON_NOT_BUILT' in seg, (
        'the deferral is not restricted to the transient reason')


def test_the_close_check_tracks_the_load_worker():
    """It holds an open index and may be mid-rename inside recovery; exiting
    under it leaves exactly the half-swapped state recovery exists to fix."""
    seg = _function_source('_passage_workers_busy')
    assert 'passage_load_thread' in seg


# ---------------------------------------------------------------------------
# Use-before-create in the tab builders.
#
# This file is deliberately Qt-free, which means nothing here ever RUNS
# `create_composition_tab` -- and a widget added to a layout ~70 lines before
# the line that creates it crashed the app on launch while all 60 tests
# stayed green. A full GUI construction test would catch it, at the cost of a
# QApplication and real segfault risk in this lane. Reading the build order
# statically costs neither and catches the same class of defect across every
# tab builder in the file, not just the one that broke.
# ---------------------------------------------------------------------------

def _use_before_create(fn):
    """First read of `self.X` earlier in the function than its first
    assignment, for attributes the function itself assigns.

    Bodies of nested defs and lambdas are skipped: those run later (they are
    signal handlers), so a read there is not a build-order error."""
    nested = set()
    for n in ast.walk(fn):
        if n is not fn and isinstance(
                n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            for c in ast.walk(n):
                nested.add(id(c))
    stores, loads = {}, {}
    for n in ast.walk(fn):
        if id(n) in nested:
            continue
        if (isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name)
                and n.value.id == 'self'):
            pos = (n.lineno, n.col_offset)
            if isinstance(n.ctx, ast.Store):
                if n.attr not in stores or pos < stores[n.attr]:
                    stores[n.attr] = pos
            elif isinstance(n.ctx, ast.Load):
                if n.attr not in loads or pos < loads[n.attr]:
                    loads[n.attr] = pos
    return [(a, loads[a][0], p[0]) for a, p in stores.items()
            if loads.get(a) and loads[a] < p]


def _tab_builders():
    tree = ast.parse(_app_source())
    return [n for n in ast.walk(tree)
            if isinstance(n, ast.FunctionDef)
            and n.name.startswith('create_') and n.name.endswith('_tab')]


def test_the_tab_builders_create_every_widget_before_using_it():
    builders = _tab_builders()
    assert len(builders) >= 5, 'the tab builders moved or were renamed'
    problems = []
    for fn in builders:
        for attr, read_line, made_line in _use_before_create(fn):
            problems.append(
                '%s: self.%s read at line %d but created at line %d'
                % (fn.name, attr, read_line, made_line))
    assert not problems, (
        'a widget is used before it exists, which is an AttributeError on '
        'launch and not something a Qt-free test can otherwise see:\n  '
        + '\n  '.join(problems))


# ---------------------------------------------------------------------------
# Attributes read but never assigned.
#
# `getattr(self, 'X', default)` turns a name that exists nowhere into a silent
# default instead of an AttributeError. Two real defects shipped this way:
# `startup_complete` (never set, so every build was refused with "still
# starting up") and `_comp_grouping_active` (read by the Stop guard and the
# combo-freeze logic, set by nobody, so the combo un-froze early and Stop was
# refused during grouping).
# ---------------------------------------------------------------------------

# Pre-existing and NOT introduced by this phase. Listed so the gate can go in
# without dragging an unrelated fix along; it is a real latent bug in the
# responsa path and deserves its own change.
_KNOWN_UNASSIGNED = {'_last_responsa_options'}


def _gui_class():
    tree = ast.parse(_app_source())
    return next(n for n in ast.walk(tree)
                if isinstance(n, ast.ClassDef) and n.name == 'GenizahGUI')


def test_no_attribute_is_read_via_getattr_but_never_assigned():
    cls = _gui_class()
    assigned = set()
    for n in ast.walk(cls):
        if (isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name)
                and n.value.id == 'self' and isinstance(n.ctx, ast.Store)):
            assigned.add(n.attr)
    for n in cls.body:                       # class-level: signals, constants, methods
        # A method always exists on the instance, so getattr(self, '<method>', None)
        # is a guard for a stand-in object, not a default that is its only value.
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            assigned.add(n.name)
        if isinstance(n, ast.Assign):
            for tg in n.targets:
                if isinstance(tg, ast.Name):
                    assigned.add(tg.id)
        if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name):
            assigned.add(n.target.id)

    unassigned = {}
    for n in ast.walk(cls):
        if (isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                and n.func.id == 'getattr' and len(n.args) >= 2
                and isinstance(n.args[0], ast.Name) and n.args[0].id == 'self'
                and isinstance(n.args[1], ast.Constant)
                and isinstance(n.args[1].value, str)):
            name = n.args[1].value
            if name not in assigned and name not in _KNOWN_UNASSIGNED:
                unassigned.setdefault(name, n.lineno)

    assert not unassigned, (
        'read via getattr with a default but never assigned anywhere in the '
        'class, so the default is the ONLY value it can ever have: '
        + ', '.join('self.%s (line %d)' % (k, v)
                    for k, v in sorted(unassigned.items())))


def test_the_grouping_flag_is_set_and_cleared():
    """It gates two different behaviours, so a stuck value breaks both: the
    method combo stays frozen through grouping, and the Stop guard is scoped
    to the SCAN so grouping keeps today's Stop behaviour."""
    src = _app_source()
    assert 'self._comp_grouping_active = True' in src, 'never set'
    assert src.count('self._comp_grouping_active = False') >= 2, (
        'cleared on fewer paths than it is set on, so it can stick on')
    for fn in ('on_comp_finished', 'on_grouping_error', 'reset_comp_ui'):
        assert '_comp_grouping_active = False' in _function_source(fn), (
            '%s leaves the grouping flag set' % fn)


# ---------------------------------------------------------------------------
# The startup offer.
# ---------------------------------------------------------------------------

class _NoDialog:
    def __init__(self, *a, **k):
        raise AssertionError(
            'a dialog was shown in a case that must be silent')


def _offer_window(monkeypatch, **kw):
    w = _window(**{k: v for k, v in kw.items()
                   if k in ('scope', 'lab', 'engine_ready', 'building')})
    w._maybe_offer_passage_build = APP._maybe_offer_passage_build
    monkeypatch.setattr(genizah_app, 'QMessageBox', _NoDialog)
    monkeypatch.setattr(genizah_app.passage_offer, 'ask', _NoDialog)   # the question itself
    return w


@pytest.mark.parametrize('case', [
    'already_available', 'build_in_flight', 'main_index_missing',
    'already_shown', 'never_again',
])
def test_the_offer_stays_silent_when_it_would_be_useless(monkeypatch, case):
    """An offer the user cannot act on, or has already answered, is worse
    than no offer. The main-index case matters most: `on_startup_finished`
    already asks about that, and stacking a second modal on someone with no
    index at all is noise."""
    monkeypatch.setattr(pl, 'passage_available',
                        lambda: case == 'already_available')
    monkeypatch.setattr(genizah_app.passage_offer, 'load_app_config',
                        lambda: {'passage_build_prompt':
                                 'never' if case == 'never_again' else ''})
    w = _offer_window(monkeypatch,
                      engine_ready=(case != 'main_index_missing'),
                      building=(case == 'build_in_flight'))
    w._passage_offer_shown = (case == 'already_shown')
    APP._maybe_offer_passage_build(w)      # must not construct a dialog


def test_with_no_corpus_to_build_from_the_question_still_comes(monkeypatch, tmp_path):
    """It used to be silent: there was nothing to build from. The index is a
    download now (desktop/passage_offer.py), which needs no transcriptions."""
    monkeypatch.setattr(pl, 'passage_available', lambda: False)
    monkeypatch.setattr(genizah_app.passage_offer, 'load_app_config', lambda: {})
    monkeypatch.setattr(genizah_app.Config, 'FILE_V8',
                        str(tmp_path / 'absent.txt'))
    w = _offer_window(monkeypatch)
    asked = []
    monkeypatch.setattr(genizah_app.passage_offer, 'ask',
                        lambda win, explicit=False: asked.append(explicit))
    w._passage_offer_shown = False
    APP._maybe_offer_passage_build(w)
    assert asked == [False] and w._passage_offer_shown
    APP._maybe_offer_passage_build(w)                  # once per launch
    APP._maybe_offer_passage_build(w, explicit=True)   # unless asked for
    assert asked == [False, True]


def test_the_offer_only_fires_once_the_load_has_reported():
    """Before the load worker answers, "no index" means "not loaded yet", and
    offering there would prompt on every single launch."""
    seg = _function_source('_on_passage_loaded')
    assert '_maybe_offer_passage_build()' in seg


# Letter-level search picked by hand while the index is still being opened at
# startup (`_passage_load_in_flight`): the gate can only say "not built" then.

class _Loaded:
    def __init__(self, index):
        self.index, self.live_dir = index, 'd' if index is not None else ''
        self.status = 'live_ok' if index is not None else 'no_prior_state'


def _load_window(monkeypatch, never=True):
    """The real pick handler, offer path (`passage_offer.maybe_ask`), reason
    line and load slot; the question is recorded, not shown. `never`: "Do not
    ask again" was ticked in an earlier launch."""
    state = {'available': False}
    monkeypatch.setattr(pl, 'passage_available', lambda: state['available'])
    monkeypatch.setattr(pl, 'install_passage_state',
                        lambda st: state.update(available=True) or True)
    monkeypatch.setattr(genizah_app.passage_offer, 'load_app_config',
                        lambda: {'passage_build_prompt': 'never' if never else ''})
    w = _window(scope='genizah')
    w.asked = []
    monkeypatch.setattr(genizah_app.passage_offer, 'ask',
                        lambda win, explicit=False: w.asked.append(explicit))
    w.comp_method_combo = _Combo([('chunk', ''), ('passage', '')], index=0)
    w.lbl_comp_passage_reason = _Label()
    w.applied = []
    w._apply_passage_mode_ui = lambda on: w.applied.append(on)
    w._show_passage_reason = lambda key: APP._show_passage_reason(w, key)
    w._maybe_offer_passage_build = (
        lambda explicit=False: APP._maybe_offer_passage_build(w, explicit))
    w._revalidate_comp_method = lambda: None
    w._save_session = lambda: None
    return w


def _pick_letter_level(w):
    w.comp_method_combo.setCurrentIndex(1)
    APP._on_comp_method_changed(w, 1)


def test_a_pick_while_the_index_opens_asks_nothing_and_is_honoured(monkeypatch):
    """The index is on this computer and about two seconds from being open.
    Offering to download or build it there asked for one that already exists;
    the pick is kept instead, and the load turns letter-level search on."""
    w = _load_window(monkeypatch)
    w._passage_load_in_flight = True            # as `_start_passage_load` sets it
    _pick_letter_level(w)
    assert w.asked == [], (
        'the download / build question came while the index was still being '
        'opened, for an index that is already on this computer')
    assert w.comp_method_combo.currentData() == 'chunk'
    assert w._comp_method_deferred == 'passage', 'the pick was not kept'
    assert w.lbl_comp_passage_reason.visible and w.lbl_comp_passage_reason.text == (
        genizah_app.tr('the letter-level index is being opened').capitalize() + '.'), (
        'the pick snapped back to chunk with nothing saying why')

    APP._on_passage_loaded(w, _Loaded(object()))
    assert w.comp_method_combo.currentData() == 'passage', (
        'the load found the index and the pick made during it was dropped')
    assert w.applied[-1] is True
    assert w.asked == []
    assert not w.lbl_comp_passage_reason.visible, 'the opening line outlived the load'
    assert '_passage_offer_owed' not in w.__dict__


def test_a_pick_while_the_index_opens_is_asked_explicitly_if_none_is_found(
        monkeypatch):
    """The load that finds no index asks as it does at every startup -- but
    the pick made during it asked on purpose, so "Do not ask again" does not
    silence it, as it would not have a second later."""
    w = _load_window(monkeypatch, never=True)
    w._passage_load_in_flight = True
    _pick_letter_level(w)
    APP._on_passage_loaded(w, _Loaded(None))
    assert w.asked == [True], (
        'a pick made while the index was being opened went unanswered once '
        'the load found none')
    assert not w.lbl_comp_passage_reason.visible, (
        'the line still says the index is being opened after the load found none')
    assert w._comp_method_deferred == 'passage', 'kept for the build it asks for'
    assert '_passage_offer_owed' not in w.__dict__, 'asked once, not again'


@pytest.mark.parametrize('never', [True, False])
def test_a_pick_after_a_load_that_found_nothing_still_asks(monkeypatch, never):
    w = _load_window(monkeypatch, never=never)
    w._passage_load_in_flight = True
    APP._on_passage_loaded(w, _Loaded(None))
    startup = [] if never else [False]
    assert w.asked == startup, 'the startup question no longer follows its rules'
    _pick_letter_level(w)
    assert w.asked == startup + [True], (
        'picking letter-level search with no index no longer offers it')
    assert not w.lbl_comp_passage_reason.visible, (
        'the dialog owns "not built"; the opening line is for the load only')


def test_build_now_does_not_ask_the_same_question_twice():
    """The offer already stated the figures and got an explicit yes; a second
    dialog with identical numbers reads as a bug.

    Checking that `if not confirm:` merely EXISTS is not enough -- emptying
    its body leaves that text in place and the branch falls through to the
    dialog anyway. The branch has to start the build and return."""
    assert 'def run_passage_index_build(self, confirm=True)' in _app_source()
    from desktop import passage_offer
    assert 'run_passage_index_build(confirm=False)' in inspect.getsource(passage_offer.act)

    src = _app_source()
    fn = next(n for n in ast.walk(ast.parse(src))
              if isinstance(n, ast.FunctionDef)
              and n.name == 'run_passage_index_build')
    branch = None
    for node in ast.walk(fn):
        if (isinstance(node, ast.If) and isinstance(node.test, ast.UnaryOp)
                and isinstance(node.test.op, ast.Not)
                and isinstance(node.test.operand, ast.Name)
                and node.test.operand.id == 'confirm'):
            branch = node
            break
    assert branch is not None, 'no `if not confirm:` branch'
    body = ast.dump(ast.Module(body=branch.body, type_ignores=[]))
    assert '_start_passage_build_worker' in body, (
        'the skip-confirmation branch does not actually start the build')
    assert any(isinstance(n, ast.Return) for n in ast.walk(branch)), (
        'the branch falls through to the confirmation dialog it exists to '
        'skip')


# ---------------------------------------------------------------------------
# Choosing letter-level search while its index is unbuilt offers the build.
# ---------------------------------------------------------------------------

def test_clicking_the_unbuilt_option_offers_to_build_it():
    """A label pointing at Settings is a worse answer than the dialog that
    can just build it."""
    seg = _function_source('_on_comp_method_changed')
    assert 'REASON_NOT_BUILT' in seg and 'explicit=True' in seg, (
        'clicking letter-level search while unbuilt only refuses; it must '
        'offer the build')


def test_an_explicit_click_overrides_dont_ask_again():
    """Those guards exist to stop US nagging. The user just asked on purpose,
    so suppressing the dialog would make the control look broken."""
    from desktop import passage_offer
    seg = inspect.getsource(passage_offer.maybe_ask)
    assert 'not explicit and getattr(win' in seg, (
        'the once-per-launch guard still suppresses an explicit click')
    assert "if not explicit:" in seg, (
        "'don't ask again' still suppresses an explicit click")


def test_the_offer_says_what_it_should_say():
    from desktop import passage_offer
    words = passage_offer.HEADING + ' ' + passage_offer.BODY
    for phrase in ('needs its index', 'finds parallels in Parallels Search',
                   'much faster', 'far fewer unrelated results'):
        assert phrase in words, ('the offer no longer says %r' % phrase)


def test_the_method_row_leads_the_panel():
    """It decides what every control below it means. It was previously buried
    in the action row beside scope, Lab Mode, Deep Scan, Pause and Analyze,
    with its own help line under the PARAGRAPH controls two rows away."""
    seg = _function_source('create_composition_tab')
    method = seg.index('in_l.addWidget(method_box)')        # each row wraps (a FlowWidget)
    boundary = seg.index('in_l.addWidget(boundary_box)')
    passage = seg.index('in_l.addWidget(self.comp_passage_row)')  # wraps
    assert method < boundary, (
        'the paragraph controls come before the method that selects them')
    assert method < passage < boundary, (
        'the letter-level options are separated from the method they belong '
        'to')


def test_the_method_controls_left_the_action_row():
    """That row already holds the corpus scope, Lab Mode, Deep Scan, Pause,
    Analyze, Full Recursive Search and New."""
    seg = _function_source('create_composition_tab')
    for widget in ('self.comp_method_combo', 'self.lbl_comp_method_caption'):
        assert 'cr.addWidget(%s)' % widget not in seg, (
            '%s is back in the crowded action row' % widget)


# ---------------------------------------------------------------------------
# Build progress. The builder reports
# `progress('pass1', n_records_seen, n_records_indexed, elapsed)` -- so the
# second value is the INDEXED count, not a total, and pass 1 has no record
# total at all: nothing knows how many records a 1.47 GB file holds until it
# has been read. The file SIZE is the real denominator.
# ---------------------------------------------------------------------------

from desktop.passage_workers import PassageBuildThread   # noqa: E402
from shared.passage_corpus import iter_records           # noqa: E402


class _FakeThread:
    """Borrows the generator wrapper without a QThread or a QApplication."""
    _records_with_progress = PassageBuildThread._records_with_progress

    def __init__(self):
        self.emitted = []

    def _emit(self, phase, done, total, records=0):
        self.emitted.append((phase, done, total, records))


def _corpus(tmp_path, n_records=250, body_lines=40):
    p = tmp_path / 'corpus.txt'
    with io.open(str(p), 'w', encoding='utf-8', newline='\n') as fh:
        for i in range(n_records):
            fh.write('==> rec%04d <==\n' % i)
            for j in range(body_lines):
                fh.write('אבגדהוזחטי' * 6 + ' %d\n' % j)
    return str(p)


def test_the_progress_wrapper_yields_every_record_unchanged(tmp_path):
    """The wrapper sits between the corpus and the builder. A record dropped
    or altered here would silently produce a PARTIAL index that passes every
    structural check the loader makes -- the worst failure available in this
    subsystem, and invisible until a search quietly misses manuscripts."""
    path = _corpus(tmp_path)
    plain = list(iter_records(path))
    wrapped = list(_FakeThread()._records_with_progress(path))
    assert wrapped == plain, (
        'the progress wrapper changed what the builder receives')
    assert len(plain) == 250


def test_the_read_progress_is_a_real_fraction(tmp_path):
    path = _corpus(tmp_path)
    th = _FakeThread()
    list(th._records_with_progress(path))
    reads = [e for e in th.emitted if e[0] == 'read']
    assert reads, 'no read progress was reported at all'
    pcts = [e[1] for e in reads]
    assert pcts == sorted(pcts), 'progress went backwards: %r' % (pcts[:20],)
    assert max(pcts) <= 100, 'progress exceeded 100%%: %d' % max(pcts)
    assert reads[-1][1] == 100, 'the bar never reaches the end'
    assert reads[-1][2] == 100, 'the denominator is not a percentage scale'
    counts = [e[3] for e in reads]
    assert counts == sorted(counts) and counts[-1] == 250, (
        'the record count is not the number of records actually yielded')


def test_the_read_progress_is_throttled(tmp_path):
    """One signal per record would queue hundreds of thousands of events on
    the UI thread and make the dialog slower than the build it reports."""
    path = _corpus(tmp_path, n_records=250)
    th = _FakeThread()
    list(th._records_with_progress(path))
    reads = [e for e in th.emitted if e[0] == 'read']
    assert len(reads) <= 101 + 1, (
        'emitted %d progress events for 250 records -- not throttled to '
        'whole percents' % len(reads))


def test_pass1_from_the_builder_is_not_used_as_a_total():
    """Its second argument is n_records_indexed. Feeding that to a progress
    bar as a maximum is what produced a number with no unit."""
    src = io.open(os.path.join(REPO_ROOT, 'desktop', 'passage_workers.py'),
                  encoding='utf-8').read()
    assert "if phase == 'pass1':" in src and 'return' in src, (
        "the builder's pass1 callback is still being forwarded as a total")


def test_the_build_dialog_shows_a_determinate_bar():
    seg = _function_source('_on_passage_build_progress')
    assert "phase == 'read'" in seg
    assert 'setRange(0, 100)' in seg, (
        'the read phase still uses an indeterminate barber-pole bar')
    assert 'records so far' in seg, (
        'the record count has no unit beside it')


def test_the_not_built_line_is_gone_now_that_a_dialog_says_it():
    """The dialog appears at startup and on any click of the letter-level
    option, and it can actually start the build. A line under the control
    that can only point at Settings is noise beside it. While the index is
    still being opened no dialog comes, and the line says that instead."""
    w = _Win()
    w.lbl_comp_passage_reason = _Label()
    APP._show_passage_reason(w, pl.REASON_NOT_BUILT)
    assert not w.lbl_comp_passage_reason.visible and not w.lbl_comp_passage_reason.text, (
        'the not-built reason still renders an inline label')
    w._passage_load_in_flight = True
    APP._show_passage_reason(w, pl.REASON_NOT_BUILT)
    assert w.lbl_comp_passage_reason.visible
    assert w.lbl_comp_passage_reason.text == (
        genizah_app.tr('the letter-level index is being opened').capitalize() + '.')
    APP._show_passage_reason(w, pl.REASON_LAB_ACTIVE)          # other reasons as before
    assert w.lbl_comp_passage_reason.text == APP._passage_reason_text(w, pl.REASON_LAB_ACTIVE)
    assert 'Settings \u2192' not in _app_source(), (
        'the "(Settings -> Build...)" suffix is still being appended')


# ---------------------------------------------------------------------------
# The paragraph row is HIDDEN in letter-level mode, not greyed.
# Letter-level search has no paragraph boundaries at all, so these controls
# describe a concept the method does not have.
# ---------------------------------------------------------------------------

class _FakeLayoutItem:
    def __init__(self, w):
        self._w = w

    def widget(self):
        return self._w


class _FakeRow:
    def __init__(self, widgets):
        self._items = [_FakeLayoutItem(w) for w in widgets]

    def count(self):
        return len(self._items)

    def itemAt(self, i):
        return self._items[i]


def _boundary_window():
    w = _Win()
    w.boundary_caption = _Label()
    w.boundary_mode_combo = _Label()
    w.separator_caption = _Label()
    w.boundary_delimiter_combo = _Label()
    w.btn_boundary_advanced = _Label()
    w.boundary_stats_label = _Label()
    for lbl in (w.boundary_caption, w.boundary_mode_combo,
                w.separator_caption, w.boundary_delimiter_combo,
                w.boundary_stats_label):
        lbl.visible = True
    w._comp_boundary_row = _FakeRow([
        w.boundary_caption, w.boundary_mode_combo, w.separator_caption,
        w.boundary_delimiter_combo, w.btn_boundary_advanced,
        w.boundary_stats_label])
    return w


def test_the_paragraph_row_hides_in_letter_level_mode():
    w = _boundary_window()
    APP._set_boundary_row_visible(w, False)
    for name in ('boundary_caption', 'boundary_mode_combo',
                 'separator_caption', 'boundary_delimiter_combo',
                 'boundary_stats_label', 'btn_boundary_advanced'):
        assert not getattr(w, name).visible, (
            '%s is still on screen in letter-level mode' % name)


def test_the_paragraph_row_comes_back_for_chunk_search():
    w = _boundary_window()
    APP._set_boundary_row_visible(w, False)
    APP._set_boundary_row_visible(w, True)
    for name in ('boundary_caption', 'boundary_mode_combo',
                 'separator_caption', 'boundary_delimiter_combo',
                 'boundary_stats_label'):
        assert getattr(w, name).visible, (
            '%s did not come back when the method returned to chunk' % name)


def test_showing_the_row_does_not_override_the_advanced_button():
    """It owns its own visibility -- non-full modes only, per
    `_on_boundary_mode_changed`. Forcing it visible here would reveal a
    button for a paragraph mode that is not selected."""
    w = _boundary_window()
    w.btn_boundary_advanced.visible = False      # full mode: correctly hidden
    APP._set_boundary_row_visible(w, False)
    APP._set_boundary_row_visible(w, True)
    assert not w.btn_boundary_advanced.visible, (
        'the Advanced button was forced back on for a mode that does not '
        'use it')


def test_the_mode_switch_hides_the_row():
    seg = _function_source('_apply_passage_mode_ui')
    assert '_set_boundary_row_visible(not on)' in seg, (
        'letter-level mode only greys the paragraph controls instead of '
        'removing them')


# ---------------------------------------------------------------------------
# The exported "Search Settings" block. A report that names settings which
# took no part in producing its rows is not merely untidy -- it is a false
# statement about provenance, and it outlives the session that made it.
# ---------------------------------------------------------------------------

class _Spin:
    def __init__(self, value):
        self._v = value

    def value(self):
        return self._v


# ASCII sentinels, not the real labels: the subject of these tests is which
# item the stamped key resolves to, and asserting on wording would only pin
# the current translation table.
_WIDTHS = [('standard-40', 'W-STD'), ('wide-40', 'W-WIDE'),
           ('wider-40', 'W-WIDER'), ('widest-40', 'W-WIDEST'),
           ('max-40', 'W-MAX')]
_LENGTHS = [('normal', 'L-NORMAL'), ('short', 'L-SHORT'), ('long', 'L-LONG')]
_DEPTHS = [('normal', 'D-NORMAL'), ('deep', 'D-DEEP'),
           ('deepest', 'D-DEEPEST')]
_MODES = [('exact', 'M-EXACT'), ('variants', 'M-VARIANTS'),
          ('fuzzy', 'M-FUZZY')]


def _export_window(method='chunk', chunk_stamp=None, width=None, length=None,
                   depth=None, live_axes=(3, 0, 0), live_mode=0, lab=False,
                   deep=False):
    """A window whose LIVE controls are deliberately set to values other than
    the stamp's, so any test that passes could only have read the stamp."""
    w = _Win()
    w.comp_passage_width_combo = _Combo(_WIDTHS, index=live_axes[0])
    w.comp_passage_length_combo = _Combo(_LENGTHS, index=live_axes[1])
    w.comp_passage_depth_combo = _Combo(_DEPTHS, index=live_axes[2])
    w.comp_mode_combo = _Combo(_MODES, index=live_mode)
    w.spin_chunk = _Spin(7)
    w.spin_freq = _Spin(11)
    w.spin_filter = _Spin(9)
    w.btn_lab_mode_toggle_comp = _Toggle(lab)
    w.chk_lab_deep_comp = _Toggle(deep)
    w._comp_last_result_method = method
    w._comp_last_result_width = width
    w._comp_last_result_length = length
    w._comp_last_result_depth = depth
    w._comp_last_result_chunk = chunk_stamp
    return w


def _tr(s):
    return genizah_app.tr(s)


def test_a_letter_level_report_names_no_chunk_setting():
    """A letter-level export carried "Chunk: 5 / Max
    Freq: 10 / Search Mode: Exact / Filter > 5 / Lab Mode: Off". None of
    those five numbers took part in the search."""
    lines = _export_window(method='passage', width='widest-40',
                           length='normal', depth='normal'
                           )._comp_export_settings_lines()
    blob = ' | '.join(lines)
    for gone in ('Chunk: ', 'Max Freq: ', 'Search Mode', 'Filter > ',
                 'Lab Mode', 'Deep Scan'):
        assert _tr(gone) not in blob, (
            '%r is chunk-search vocabulary and has no meaning for a '
            'letter-level run: %r' % (gone, blob))


def test_a_letter_level_report_names_the_method_and_all_three_axes():
    lines = _export_window(method='passage', width='widest-40',
                           length='normal', depth='normal'
                           )._comp_export_settings_lines()
    blob = ' | '.join(lines)
    for present in ('Search method', 'Match width', 'Passage length',
                    'Search depth'):
        assert _tr(present) in blob, (
            '%r is part of what a letter-level run WAS and is missing from '
            'the report: %r' % (present, blob))
    assert _tr('Letter-level search') in blob
    # "New!" is an affordance for a control, not the name of a search in a
    # document the user keeps.
    assert 'New!' not in blob


def test_the_axis_labels_come_from_the_stamp_not_the_live_controls():
    """The controls are left on their defaults and the stamp says something
    else; a report describes the run, and the user may well have changed a
    control since."""
    w = _export_window(method='passage', width='standard-40', length='short',
                       depth='deepest', live_axes=(3, 0, 0))
    blob = ' | '.join(w._comp_export_settings_lines())
    for sentinel in ('W-STD', 'L-SHORT', 'D-DEEPEST'):
        assert sentinel in blob, (sentinel, blob)
    for live in ('W-WIDEST', 'L-NORMAL', 'D-NORMAL'):
        assert live not in blob, (
            'the report read the live control instead of the stamp: %r' % blob)


def test_a_pre_axis_stamp_falls_back_to_the_control():
    """A passage stamp with no axes cannot happen from a dispatch, but a
    hand-edited or future-shaped session could carry one. It must still name
    something true rather than print None."""
    blob = ' | '.join(_export_window(method='passage')
                      ._comp_export_settings_lines())
    assert 'W-WIDEST' in blob and 'None' not in blob, blob


def test_an_unknown_axis_value_is_reported_verbatim():
    """Better a raw key -- which is at least what ran -- than a blank line or
    a made-up label."""
    blob = ' | '.join(_export_window(method='passage', width='wider-99')
                      ._comp_export_settings_lines())
    assert 'wider-99' in blob, blob


def test_a_chunk_report_still_says_everything_it_used_to():
    stamp = {'chunk': 5, 'freq': 10, 'mode_index': 0, 'appendix': 5,
             'lab': False, 'deep': False}
    lines = _export_window(method='chunk',
                           chunk_stamp=stamp)._comp_export_settings_lines()
    blob = ' | '.join(lines)
    for kept in ('Chunk: ', 'Max Freq: ', 'Search Mode', 'Filter > ',
                 'Lab Mode'):
        assert _tr(kept) in blob, (kept, blob)
    assert _tr('Chunk search') in blob, (
        'once there are two methods, a report that does not name its own is '
        'ambiguous')
    assert 'M-EXACT' in blob and '5' in blob and '10' in blob


def test_a_chunk_report_is_not_rewritten_by_a_later_method_switch():
    """THE second defect this fix closes. Letter-level mode FORCES the chunk
    knobs, so a settings block read from live widgets would change the
    reported settings of a chunk search that had already finished, merely
    because the user then looked at the other method."""
    stamp = {'chunk': 5, 'freq': 10, 'mode_index': 0, 'appendix': 5,
             'lab': False, 'deep': False}
    w = _export_window(method='chunk', chunk_stamp=stamp, live_mode=2)
    w.spin_chunk = _Spin(5000)          # what forcing would leave behind
    w.spin_freq = _Spin(50)
    blob = ' | '.join(w._comp_export_settings_lines())
    assert '5000' not in blob and '50' not in blob, (
        'the report was rewritten from the widgets as they stand now: %r'
        % blob)
    assert 'M-EXACT' in blob and 'M-FUZZY' not in blob, blob


def test_with_no_stamp_the_chunk_half_reads_the_restored_widgets():
    """A session restored from disk has no run behind it. Falling back to the
    widgets is right there and not a degradation: the restore populated them
    from the same saved file as the rows."""
    blob = ' | '.join(_export_window(method='chunk', chunk_stamp=None,
                                     live_mode=1)
                      ._comp_export_settings_lines())
    assert '7' in blob and '11' in blob and '9' in blob, blob
    assert 'M-VARIANTS' in blob, blob


def test_deep_scan_is_reported_only_for_a_lab_run():
    off = ' | '.join(_export_window(
        method='chunk', chunk_stamp={'lab': False, 'deep': True})
        ._comp_export_settings_lines())
    assert _tr('Deep Scan') not in off, off
    on = ' | '.join(_export_window(
        method='chunk', chunk_stamp={'lab': True, 'deep': True})
        ._comp_export_settings_lines())
    assert _tr('Deep Scan') in on, on


def test_the_export_reads_the_run_record_and_no_widget():
    """Source-anchored: the whole point is that the settings block is not
    assembled from live controls. A future edit that reaches for one again
    reddens here."""
    seg = _function_source('export_comp_report')
    assert '_comp_export_settings_lines()' in seg, (
        'the export stopped going through the run record')
    for widget in ('spin_chunk', 'spin_freq', 'spin_filter',
                   'comp_mode_combo', 'chk_lab_deep_comp'):
        assert widget not in seg, (
            'the export reads %s directly again -- that is what made a '
            'letter-level report describe a chunk search' % widget)


def test_a_restored_snapshot_carries_its_own_provenance():
    """Without this the export of restored letter-level rows describes a
    chunk search: `_comp_last_result_method` defaults to 'chunk', and in a
    report a default is indistinguishable from a fact."""
    tail = _function_source('_display_restored_comp_snapshot')
    for field in ('last_result_method', 'last_result_width',
                  'last_result_length', 'last_result_depth'):
        assert "comp.get('%s')" % field in tail, (
            'the restore re-displays rows without re-establishing %s'
            % field)
    assert '_comp_last_result_chunk = None' in tail, (
        'a stale chunk stamp from an earlier run would outrank the widgets '
        'the restore just populated')


# ---------------------------------------------------------------------------
# Three review findings, all real.
# ---------------------------------------------------------------------------

class _Worker:
    def __init__(self, running=True):
        self._running = running
        self.paused = False
        self.resumed = False

    def isRunning(self):
        return self._running

    def pause(self):
        self.paused = True

    def resume(self):
        self.resumed = True


class _Ctx:
    def __init__(self, state='running'):
        self.state = state
        self.epoch = 0
        self.pause_started = 0.0
        self.paused_total = 0.0


class _Result:
    def __init__(self, status):
        self.status = status
        self.index = None
        self.live_dir = ''


# --- 1. A timed-out release leaves nothing behind, and must say so ---------

def _finish_window(monkeypatch, status, in_use=True):
    """`_on_passage_build_finished` with no index to install, which is what
    every failed swap looks like. `in_use`: the index in the slot when it
    ends -- a rebuild's, which every failed swap but a timed-out release
    leaves in place (a first build's ending is
    `tests/test_passage_build_end_messages.py`)."""
    monkeypatch.setattr(pl, 'passage_available', lambda *a, **k: in_use)
    w = _Win()
    w._close_pending = False
    w.statusBar = StatusBar
    w.calls = []
    w._finish_passage_build = lambda: w.calls.append('finish')
    w._revalidate_comp_method = lambda: w.calls.append('revalidate')
    w._start_passage_load = lambda: w.calls.append('reload')
    APP._on_passage_build_finished(w, _Result(status))
    return w


def test_a_timed_out_release_reloads_the_index(monkeypatch):
    """The generation guard stops an abandoned seam closing a NEWER index.
    It does nothing when nothing newer was installed -- exactly the timeout
    case -- so the late close lands on a matching generation, succeeds, and
    clears the live state with nothing left to reinstall it."""
    w = _finish_window(monkeypatch, 'release_timed_out')
    assert 'reload' in w.calls, (
        'a timed-out release left the state to be closed by a seam that was '
        'abandoned, not cancelled, and nothing re-established it')


@pytest.mark.parametrize('status', ['readers_active', 'rename_blocked',
                                    'cancelled', 'reload_failed_rolled_back'])
def test_every_other_failed_swap_keeps_its_index_and_does_not_reload(
        monkeypatch, status):
    """The reload is for the ONE status whose index may still be closed
    behind us. Reloading after the others would be a pointless ~109 MB scan
    of an index that is already installed and working."""
    w = _finish_window(monkeypatch, status)
    assert 'reload' not in w.calls, (
        '%s left a working index behind and does not need re-establishing'
        % status)


def test_the_timeout_branch_does_not_claim_the_swap_guarantee():
    seg = _function_source('_on_passage_build_finished')
    assert "'release_timed_out'" in seg, (
        'the one status that does not leave a working index behind is back '
        'in the branch that says one is still in use')
    head, _, tail = seg.partition("elif status == 'release_timed_out':")
    assert '_start_passage_load()' in tail


# --- 2. Pause is the fourth way to ask a scan to stop ----------------------

def _pause_window(passage_running):
    w = _Win()
    w._pause_comp = _Ctx()
    w._pause_search = _Ctx()
    w.worker = _Worker()
    w._pause_worker_for = lambda ctx: w.worker
    w.lbl_comp_status = _Label()
    w.is_comp_running = passage_running
    w._comp_last_result_method = 'passage' if passage_running else 'chunk'
    w._comp_grouping_active = False
    w._apply_pause_state = lambda ctx, s: None
    w._paint_pause_status = lambda ctx, s: None
    return w


def test_pause_is_refused_during_a_passage_scan():
    """`PassageSearcher` never calls the progress callback, and the worker's
    only `_checkpoint()` lives inside it -- so pause() would park a disabled
    button at "Pausing..." waiting for an acknowledgement that cannot come."""
    w = _pause_window(True)
    APP._on_pause_clicked(w, w._pause_comp)
    assert not w.worker.paused, (
        'the worker was asked to pause by a path that can never acknowledge')
    assert w._pause_comp.state == 'running', (
        'the UI went to "pausing" for a scan that will not pause')
    assert w.lbl_comp_status.text, 'the refusal said nothing to the user'


def test_pause_still_works_for_a_chunk_scan():
    w = _pause_window(False)
    APP._on_pause_clicked(w, w._pause_comp)
    assert w.worker.paused and w._pause_comp.state == 'pausing'


def test_a_passage_scan_does_not_freeze_the_search_tabs_pause():
    """The guard is scoped to the composition context. A letter-level scan
    says nothing about whether a search-tab run may be paused, and the two
    can be running at once."""
    w = _pause_window(True)
    APP._on_pause_clicked(w, w._pause_search)
    assert w.worker.paused and w._pause_search.state == 'pausing', (
        'a passage scan on the composition tab refused an unrelated pause')


# --- 3. Persist the user's settings, not the ones we forced on them --------

def _pref_window(cached=None):
    w = _Win()
    w.comp_mode_combo = _Combo(_MODES, index=0)
    w.spin_chunk = _Spin(5)
    w.spin_freq = _Spin(50)
    w.spin_min_chunks = _Spin(1)
    w.boundary_mode_combo = _Combo([('full', 'F'), ('boundary', 'B')], 0)
    if cached is not None:
        w._passage_cached_chunk_state = cached
    return w


def test_with_no_cache_the_preference_is_the_live_widget():
    """Every path outside letter-level mode, which must behave exactly as
    it did before."""
    w = _pref_window()
    assert w._comp_chunk_preference('spin_chunk') == 5
    assert w._comp_chunk_preference('spin_freq') == 50
    assert w._comp_chunk_preference('comp_mode_combo') == 0


def test_the_cached_value_outranks_the_forced_widget():
    """The widgets here read exactly what letter-level mode forces them to
    (chunk=5, freq=50, mode=Exact); the cache holds what the user chose."""
    w = _pref_window({'spin_chunk': 9, 'spin_freq': 12,
                      'comp_mode_combo': 2})
    assert w._comp_chunk_preference('spin_chunk') == 9
    assert w._comp_chunk_preference('spin_freq') == 12
    assert w._comp_chunk_preference('comp_mode_combo') == 2


def test_an_unknown_control_has_no_preference():
    assert _pref_window()._comp_chunk_preference('spin_filter') is None


@pytest.mark.parametrize('fn', ['_save_session', '_add_comp_search_to_history'])
def test_neither_persistence_surface_stores_a_forced_value(fn):
    """Both write chunk PREFERENCES. The session is one surface; the history
    entry does the same thing two hundred lines away, and the in-memory
    cache that would have restored either dies with the process."""
    seg = _function_source(fn)
    for widget, reader in (('spin_chunk', '.value()'),
                           ('spin_freq', '.value()'),
                           ('comp_mode_combo', '.currentIndex()')):
        assert ('self.%s%s' % (widget, reader)) not in seg, (
            '%s persists the LIVE %s, which letter-level mode forces'
            % (fn, widget))
    assert '_comp_chunk_preference(' in seg


# ---------------------------------------------------------------------------
# Review fixes.
# ---------------------------------------------------------------------------

_SNAPSHOT = {'results': [{'x': 1}], 'filtered_results': [],
             'last_result_method': 'passage', 'last_result_scope': 'genizah',
             'last_result_width': 'wider-40', 'last_result_length': 'short',
             'last_result_depth': 'deep'}


def _snapshot_window(monkeypatch, available=True, in_flight=False,
                     scope='genizah'):
    monkeypatch.setattr(pl, 'passage_available', lambda: available)
    w = _window(scope=scope)
    w._passage_load_in_flight = in_flight
    w.displayed = []
    w.display_comp_results = lambda *a: w.displayed.append(a)
    return w


@pytest.mark.parametrize('method,in_flight,rows,expected', [
    # THE regression: a letter-level snapshot while the index is opening.
    ('passage', True,  True,  True),
    ('passage', False, True,  False),   # the answer is known: judge it
    ('chunk',   True,  True,  False),   # a chunk snapshot never waits
    ('passage', True,  False, False),   # nothing to hold back
])
def test_only_an_unanswerable_letter_level_snapshot_waits(
        monkeypatch, method, in_flight, rows, expected):
    w = _snapshot_window(monkeypatch, available=False, in_flight=in_flight)
    comp = dict(_SNAPSHOT, last_result_method=method)
    if not rows:
        comp['results'] = []
        comp['filtered_results'] = []
    assert w._passage_snapshot_must_wait(comp) is expected


def test_the_deferred_snapshot_is_displayed_once_the_index_is_there(
        monkeypatch):
    """The whole point of waiting: the rows survive."""
    w = _snapshot_window(monkeypatch, available=True)
    assert w._display_restored_comp_snapshot(dict(_SNAPSHOT)) is True
    assert w.displayed, 'the snapshot was held back and then never shown'
    assert w.comp_raw_items == [{'x': 1}]


def test_a_displayed_snapshot_carries_its_provenance(monkeypatch):
    w = _snapshot_window(monkeypatch, available=True)
    w._display_restored_comp_snapshot(dict(_SNAPSHOT))
    assert w._comp_last_result_method == 'passage'
    assert w._comp_last_result_width == 'wider-40'
    assert w._comp_last_result_depth == 'deep'
    assert w._comp_last_result_chunk is None


def test_a_snapshot_that_really_cannot_run_is_still_refused(monkeypatch):
    """Deferring must not become never judging. Once the index has loaded
    and letter-level is genuinely impossible for the stamped scope, the rows
    go -- they describe a search the app would refuse to perform."""
    w = _snapshot_window(monkeypatch, available=True, scope='genizah')
    stranded = dict(_SNAPSHOT, last_result_scope='local')
    assert w._display_restored_comp_snapshot(stranded) is False
    assert not w.displayed


def test_the_restore_defers_instead_of_guessing():
    seg = _function_source('_restore_session')
    assert '_passage_snapshot_must_wait(comp)' in seg, (
        'the session restore judges a letter-level snapshot while the index '
        'is still opening -- which discards it on every launch')
    assert '_deferred_comp_snapshot' in seg


def test_the_load_slot_judges_what_was_deferred():
    # Both index loads hand a held-back snapshot to the one judge, which
    # displays it once nothing it depends on is still loading.
    for name in ('_on_passage_loaded', '_on_local_passage_loaded'):
        assert 'self._judge_deferred_comp_snapshot()' in _function_source(
            name), (
            f'{name}: a snapshot held back by the startup race is never '
            'looked at again')
    seg = _function_source('_judge_deferred_comp_snapshot')
    assert '_display_restored_comp_snapshot(deferred)' in seg


def test_the_flag_is_set_before_the_thread_starts():
    """Set after start() it would be a race against the very thread it
    describes; the restore timer reads it moments later."""
    seg = _function_source('_start_passage_load')
    assert seg.index('_passage_load_in_flight = True') < seg.index('.start()')


# --- history records the method it ran ------------------------------------

def test_history_records_the_method_and_policy_from_the_stamp():
    seg = _function_source('_add_comp_search_to_history')
    for key in ("'comp_method'", "'comp_passage_width'",
                "'comp_passage_length'", "'comp_passage_depth'"):
        assert key in seg, (
            'a history entry without %s re-runs whichever method happens to '
            'be selected later, under the name of the one recorded' % key)
    assert '_comp_last_result_method' in seg, (
        'the method must come from the dispatch stamp, not a live widget')


def test_history_applies_the_recorded_method_before_re_running():
    seg = _function_source('_restore_comp_search_from_state')
    assert '_restore_comp_passage_preferences(' in seg, (
        'the recorded method is never applied on the way back')
    assert (seg.index('_restore_comp_passage_preferences(')
            < seg.index('self.run_composition()')), (
        'the method is applied AFTER the re-run has already been dispatched')


# ---------------------------------------------------------------------------
# Review fixes.
# ---------------------------------------------------------------------------

class _Signal:
    def __init__(self):
        self.emitted = []

    def emit(self, *args):
        self.emitted.append(args)


class _BuildResult:
    def __init__(self, status, error=None):
        self.status = status
        self.error = error
        self.index = None
        self.live_dir = ''


class _BuildStub:
    """Borrows the worker's `run` -- no QThread, no event loop."""
    run = PassageBuildThread.run

    def __init__(self):
        self._root = 'root'
        self._corpus_path = 'corpus'
        self.finished_signal = _Signal()
        self.cancelled_signal = _Signal()
        self.error_signal = _Signal()

    def _records_with_progress(self, path):
        return iter(())

    def _on_progress(self, *a, **k):
        pass

    def _cancel_check(self):
        return False

    def _release_live_state(self, generation):
        return True


def _run_worker(monkeypatch, result):
    from desktop import passage_workers
    monkeypatch.setattr(passage_workers.passage_lifecycle,
                        'run_build_and_swap',
                        lambda *a, **k: result)
    w = _BuildStub()
    w.run()
    return w


def test_a_returned_build_error_reaches_the_error_handler(monkeypatch):
    """`run_build_and_swap` RETURNS a failed build instead of raising it, so
    the worker's `except` never sees it. Emitted as a normal completion it
    dropped the diagnostic and told the user the previous index was still in
    use -- on a first build, an index that never existed."""
    w = _run_worker(monkeypatch, _BuildResult('error', error='disk on fire'))
    assert w.error_signal.emitted == [('disk on fire',)], (
        'a returned failure was reported as a completed build')
    assert not w.finished_signal.emitted


def test_a_cancelled_build_still_reports_cancellation(monkeypatch):
    w = _run_worker(monkeypatch, _BuildResult('cancelled'))
    assert w.cancelled_signal.emitted and not w.error_signal.emitted


def test_a_good_build_still_finishes_normally(monkeypatch):
    w = _run_worker(monkeypatch, _BuildResult('installed'))
    assert w.finished_signal.emitted and not w.error_signal.emitted


def test_a_swap_failure_is_not_an_error_signal(monkeypatch):
    """`readers_active` and friends leave a working index behind and are
    reported through the normal completion path, which says so."""
    w = _run_worker(monkeypatch, _BuildResult('readers_active'))
    assert w.finished_signal.emitted and not w.error_signal.emitted


def test_history_takes_the_scope_from_the_same_stamp_as_the_method():
    """Nothing disables the scope selector during a run, so a live read here
    could pair a letter-level method with a My Library scope -- impossible,
    demoted to chunk on reopen, and a different search re-run under the
    recorded one's name."""
    seg = _function_source('_add_comp_search_to_history')
    idx = seg.index("'comp_corpus_scope'")
    tail = seg[idx:idx + 400]
    assert '_comp_last_result_scope' in tail, (
        'the history entry records the scope as it stands now, not the one '
        'the run was dispatched under')


# ---------------------------------------------------------------------------
# Stop, at the witness boundary.
#
# A multi-witness batch CAN be stopped -- its loop checkpoints between
# witnesses. It still cannot be KILLED: the witness in flight may be ~19s from
# done at Deepest, and terminating a thread that holds live memory mappings is
# the failure the single-search guard exists to prevent. Stoppable is not
# killable, and these pin the difference.
# ---------------------------------------------------------------------------

class _Tree:
    def __init__(self):
        self.cleared = 0

    def clear(self):
        self.cleared += 1


class _FakeBatchThread:
    """Stands in for MultiWitnessCompositionThread. Not a subclass by
    accident: `_passage_batch_in_flight` uses isinstance, so the tests
    monkeypatch that symbol rather than fake an inheritance the real code
    would then be free to stop relying on."""

    def __init__(self, running=True):
        self.cancelled = 0
        self.terminated = 0
        self.waited = []
        self._running = running

    def request_cancel(self):
        self.cancelled += 1

    def isRunning(self):
        return self._running

    def wait(self, ms=None):
        self.waited.append(ms)
        return True

    def terminate(self):
        self.terminated += 1


def _batch_window(monkeypatch, running=True):
    """A window mid-way through a multi-witness passage batch."""
    w = _Win()
    w.is_comp_running = True
    w._comp_last_result_method = 'passage'
    w._comp_grouping_active = False
    w.comp_thread = _FakeBatchThread(running=running)
    w.lbl_comp_status = _Label()
    monkeypatch.setattr(genizah_app, 'MultiWitnessCompositionThread',
                        _FakeBatchThread)
    return w


def _single_window():
    """A window mid-way through an ORDINARY single-witness passage search."""
    w = _Win()
    w.is_comp_running = True
    w._comp_last_result_method = 'passage'
    w._comp_grouping_active = False
    w.comp_thread = object()          # not a batch
    w.lbl_comp_status = _Label()
    return w


def test_a_single_witness_passage_scan_still_refuses_stop():
    """Unchanged from v9.0.0: one search has no checkpoint at all, so a flag
    would leave "Cancelling..." on screen for up to ~19s and then complete
    anyway."""
    w = _single_window()
    assert APP._refuse_stop_during_passage_scan(w) is True


def test_a_multi_witness_batch_allows_stop(monkeypatch):
    w = _batch_window(monkeypatch)
    assert APP._refuse_stop_during_passage_scan(w) is False


def test_stopping_a_batch_says_the_current_witness_finishes_first(monkeypatch):
    """Promising an instant stop and then taking 19 seconds is the same lie
    as refusing one that would work."""
    w = _batch_window(monkeypatch)
    APP._refuse_stop_during_passage_scan(w)
    # Compared against tr(), not an English substring. The earlier version
    # asserted `'witness' in ...`, which passed only because the string had
    # no Hebrew entry yet -- it was pinned to the translation GAP, and adding
    # the approved Hebrew broke it.
    from genizah_core import tr as _tr
    assert w.lbl_comp_status.text == _tr(
        "Stopping after the current witness finishes. Results found so far "
        "are kept.")


def test_a_chunk_search_is_untouched_by_any_of_this():
    w = _Win()
    w.is_comp_running = True
    w._comp_last_result_method = 'chunk'
    w._comp_grouping_active = False
    assert APP._refuse_stop_during_passage_scan(w) is False
    assert APP._passage_batch_in_flight(w) is False


# ---------------------------------------------------------------------------
# The announcements are ONE-SHOT.
#
# An orange accent that returns every launch stops reading as "this is new"
# and starts reading as "this control is in a warning state". Stored in
# `config.pkl`, not the session file: "you have already been told" is a fact
# about the person, and a user who declines session restore must not be
# re-announced to on every launch.
# ---------------------------------------------------------------------------

class _CurrentTab:
    """A QTabWidget stand-in that answers only the question the announcement
    asks: is this the tab in front of the user."""

    def __init__(self, current):
        self._current = current

    def currentWidget(self):
        return self._current


def _announce_window(monkeypatch, seen=False, raises=False, method='chunk'):
    """A window whose announcement store is a dict in this test, not the
    user's real config."""
    reads, writes = [], []
    # STATEFUL, because that is the only shape in which a re-read can be
    # caught: a store that forgets every write makes a badge that re-reads
    # look exactly like one that does not.
    store = {APP._ANNOUNCE_WITNESSES: seen}

    def _load():
        reads.append(1)
        if raises:
            raise OSError('unreadable config')
        return dict(store)

    def _save(data):
        writes.append(data)
        store.update(data)

    monkeypatch.setattr(genizah_app, 'load_app_config', _load)
    monkeypatch.setattr(genizah_app, 'save_app_config', _save)
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(genizah_app.Config, 'FILE_V8', __file__)
    w = _window(scope='genizah')
    # Undo `_unannounced`: these tests are ABOUT the store, so they supply
    # their own rather than skipping it.
    del w._announcements_allowed
    del w._announcements_written
    w.comp_method_combo = _Combo([('chunk', ''), ('passage', '')],
                                 index=0 if method == 'chunk' else 1)
    w.btn_comp_witnesses = _Combo([], index=0)       # takes a stylesheet
    w.lbl_comp_witnesses_new = _Label()
    # ON the tab: every test here is about what happens once the badge can
    # be SEEN. The construction case has its own test below.
    w.composition_tab = object()
    w.tabs = _CurrentTab(w.composition_tab)
    w.reads, w.writes = reads, writes
    return w


def _badge(w):
    """The Witnesses badge, the one-shot that still lives on this tab."""
    APP._update_witness_affordance(w, True)
    return w.lbl_comp_witnesses_new.visible


def test_the_badge_is_silent_once_it_has_been_seen(monkeypatch):
    w = _announce_window(monkeypatch, seen=True)
    assert not _badge(w), (
        'the badge is announced again on a launch that already announced it')
    assert 'border' not in (w.btn_comp_witnesses.style or ''), (
        'the accent border comes back every launch, which reads as a '
        'control stuck in a warning state')


def test_showing_the_badge_spends_it(monkeypatch):
    w = _announce_window(monkeypatch, seen=False)
    assert _badge(w), 'the first launch says nothing'
    assert w.writes == [{APP._ANNOUNCE_WITNESSES: True}], (
        'nothing was recorded, so the badge is announced again next launch')


def test_the_badge_does_not_vanish_from_under_the_reader(monkeypatch):
    """The write happens on the first paint. Re-reading the store on the next
    refresh -- a scope change, a finished search, any repaint -- would take
    the badge away mid-launch, which is not "once", it is a flicker."""
    w = _announce_window(monkeypatch, seen=False)
    _badge(w)
    w.writes[:] = []
    assert _badge(w), 'the badge disappeared during the very launch that showed it'
    assert w.writes == [], 'the config is rewritten on every refresh'


def test_retiring_the_badge_takes_it_down_now(monkeypatch):
    """Not next launch: the user has plainly found the feature."""
    w = _announce_window(monkeypatch, seen=False)
    assert _badge(w)
    APP._retire_announcement(w, APP._ANNOUNCE_WITNESSES)
    assert not _badge(w), 're-announces a feature the user has used'


def test_an_unreadable_config_stays_quiet(monkeypatch):
    """We do not know whether the user has been told, and silence is the
    cheaper of the two mistakes."""
    w = _announce_window(monkeypatch, raises=True)
    assert not _badge(w)


def test_the_store_is_read_once_per_launch(monkeypatch):
    """It is a pickle load. Three refreshes must not be three reads."""
    w = _announce_window(monkeypatch, seen=False)
    for _ in range(3):
        _badge(w)
    assert len(w.reads) == 1, 'the config is re-read on every refresh'


# ---------------------------------------------------------------------------
# Letter-level search is the DEFAULT once an index exists
# -- but a stored method is a decision and outranks it, `chunk`
# included. The correction that shapes this: never override the last search
# state.
# ---------------------------------------------------------------------------

def _default_window(monkeypatch, available=True, scope='genizah',
                    method='chunk'):
    monkeypatch.setattr(pl, 'passage_available', lambda: available)
    w = _window(scope=scope)
    w.comp_method_combo = _Combo([('chunk', ''), ('passage', '')],
                                 index=0 if method == 'chunk' else 1)
    w.applied = []
    w._apply_passage_mode_ui = lambda on: w.applied.append(on)
    w._show_passage_reason = lambda _k: None
    return w


def test_letter_level_is_the_default_once_an_index_exists(monkeypatch):
    w = _default_window(monkeypatch)
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'passage', (
        'a faster method with far fewer unrelated results is still behind a '
        'dropdown nobody opens')
    assert w.applied == [True], (
        'the method moved but the letter-level controls did not follow it -- '
        'a programmatic setCurrentIndex fires no handler')


def test_the_default_does_not_fire_without_an_index(monkeypatch):
    w = _default_window(monkeypatch, available=False)
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk'


def test_the_default_does_not_fire_where_letter_level_would_refuse(
        monkeypatch):
    """A My Library scope refuses letter-level search outright; defaulting to
    it would open on a method that can only say no."""
    w = _default_window(monkeypatch, scope='local')
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk'


def test_a_stored_chunk_choice_outranks_the_new_default(monkeypatch):
    """The whole reason this is not simply a new
    initial index: do not override the last search state -- when it WAS a
    choice, which the session records as `comp_method_chosen`."""
    w = _default_window(monkeypatch)
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    APP._restore_comp_passage_preferences(
        w, {'comp_method': 'chunk', 'comp_method_chosen': True})
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk', (
        "the user's own last method was overwritten by the default")


def test_an_autosaved_chunk_nobody_chose_does_not_block_the_default(monkeypatch):
    """Composition Search must open on letter-level search
    IF AND ONLY IF an index is ready. It did not, for anyone: the autosave
    writes the live combo on every save, so every session since v9.1.0 held a
    `chunk` nobody picked, and the restore read it as a decision."""
    w = _default_window(monkeypatch)
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    APP._restore_comp_passage_preferences(w, {'comp_method': 'chunk'})
    assert getattr(w, '_comp_method_user_choice_seen', False) is False
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'passage', (
        'an autosaved chunk still counts as a choice and blocks the default')


def test_an_autosaved_chunk_stays_chunk_without_an_index(monkeypatch):
    """The other half of IF AND ONLY IF."""
    w = _default_window(monkeypatch, available=False)
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    APP._restore_comp_passage_preferences(w, {'comp_method': 'chunk'})
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk'


def test_the_session_records_whether_the_method_was_chosen():
    src = _function_source('_comp_passage_preference_fields')
    assert "'comp_method_chosen'" in src
    assert '_comp_method_user_choice_seen' in src, (
        'the flag written to the session must be the one the click handler sets')
    handler = _function_source('_on_comp_method_changed')
    assert '_comp_method_user_choice_seen = True' in handler


def test_a_session_with_no_stored_method_leaves_the_default_standing(
        monkeypatch):
    """A session saved before letter-level search existed stores no method at all. Restoring it must not
    write `chunk` over a default the load race already applied."""
    w = _default_window(monkeypatch, method='passage')
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    APP._restore_comp_passage_preferences(w, {}, absent_method=None)
    assert w.comp_method_combo.currentData() == 'passage', (
        'a session that predates the method silently demoted the default')


def test_a_history_entry_with_no_method_is_still_chunk_by_definition(
        monkeypatch):
    """The SAME absent key means the opposite thing here. A pre-v9 history
    entry recorded a search that ran before the method existed; re-running it
    as letter-level would run a different search under the same name -- and
    now that letter-level is the default, that is what "leave it alone" would
    do."""
    w = _default_window(monkeypatch, method='passage')
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    APP._restore_comp_passage_preferences(w, {})
    assert w.comp_method_combo.currentData() == 'chunk', (
        'a pre-v9 history entry re-runs as a letter-level search')


def test_the_two_callers_disagree_on_purpose():
    """Reached, not merely correct: the distinction is worth nothing if both
    call sites pass the same thing."""
    hist = _function_source('_restore_comp_search_from_state')
    sess = _function_source('_restore_session')
    assert '_restore_comp_passage_preferences(params or {})' in hist, (
        'the history restore no longer takes the pre-v9 chunk fallback')
    assert 'absent_method=None' in sess, (
        'the session restore writes chunk over the letter-level default')


def test_a_click_on_chunk_is_a_choice_the_default_must_not_undo(monkeypatch):
    """Every programmatic move blocks signals, so reaching the handler means
    a person moved the control -- and choosing chunk is as much a decision as
    choosing letter-level."""
    w = _default_window(monkeypatch)
    w._save_session = lambda: None
    APP._on_comp_method_changed(w, 0)
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk', (
        'the default overrode a method the user had just picked by hand')


def test_the_default_is_applied_where_the_index_first_answers(monkeypatch):
    """Reached, not merely correct: at construction the combo cannot know
    whether an index exists, so the only two moments with a true answer are
    the startup load and the end of a build."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pl, 'install_passage_state', lambda st: True)
    w = _default_window(monkeypatch)
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    APP._on_passage_loaded(w, type('R', (), {
        'index': object(), 'live_dir': 'd', 'status': 'live_ok'})())
    assert w.comp_method_combo.currentData() == 'passage'

    w2 = _default_window(monkeypatch)
    w2._close_pending = False
    w2.statusBar = StatusBar
    w2._finish_passage_build = lambda: None
    w2._revalidate_comp_method = lambda: None
    w2._start_passage_load = lambda: None
    APP._on_passage_build_finished(w2, type('R', (), {
        'index': object(), 'live_dir': 'd', 'status': 'installed'})())
    assert w2.comp_method_combo.currentData() == 'passage', (
        'a user who just spent ten minutes building the index is left on '
        'the method they built it to replace')


def test_the_default_waits_for_the_session_restore(monkeypatch):
    """`_apply_passage_mode_ui` caches the chunk knobs as "the user's own"
    the FIRST time it runs and only then. Applying the default while the
    restore is still pending caches the construction values (5 / 10 / Exact);
    the restore then writes the real ones into widgets that are already
    forced and disabled, and the next save reads the cache -- silently
    resetting the user's chunk settings."""
    w = _default_window(monkeypatch)
    w._restoring_session = True
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk', (
        'the default ran during the restore window and cached the '
        "construction chunk values as the user's own")
    assert w.applied == [], 'the mode UI was applied mid-restore'

    w._restoring_session = False
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'passage', (
        'held back and never applied is not a deferral, it is a drop')


def test_the_restore_re_enters_the_default_on_every_path():
    """It sits in the `finally`, so a no-data start, a declined restore,
    `restore_mode='never'` and an exception mid-restore all reach it -- and
    those are the starts most likely to have no stored method at all."""
    seg = _function_source('_restore_session')
    _, _, after = seg.partition('self._restoring_session = False')
    assert '_apply_default_comp_method' in after.split('def ')[0], (
        'the default is never re-applied after the restore window closes, '
        'so a load that beat the restore drops it silently')


# ---------------------------------------------------------------------------
# Amber accents and the dark theme.
#
# Both accents shipped naming a light `background` and no `color`, so the
# text kept the palette's own near-white and the control read as pale text on
# cream. The Witnesses button was reported with a screenshot;
# the Text Position selector had been doing it silently since
# an earlier release, and only when set to a non-default position -- which is exactly
# when the highlight exists to be read.
# ---------------------------------------------------------------------------

class _Colour:
    def __init__(self, lightness):
        self._l = lightness

    def lightness(self):
        return self._l


class _Palette:
    def __init__(self, lightness):
        self._c = _Colour(lightness)

    def color(self, _role):
        return self._c


def _themed_window(lightness=240):
    w = _unannounced(_Win())
    w.palette = lambda: _Palette(lightness)
    return w


def _calls_inside(name):
    """The attribute calls inside `name`, as bare names.

    A substring check against the source cannot tell a call from the comment
    above it -- which has bitten this branch four times -- and
    `_highlight_text_position` is a CLOSURE, so `ast.walk` over the module is
    also the only way to reach it by name at all.
    """
    tree = ast.parse(io.open(
        os.path.join(REPO_ROOT, 'genizah_app.py'), encoding='utf-8').read())
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return {c.func.attr for c in ast.walk(node)
                    if isinstance(c, ast.Call)
                    and isinstance(c.func, ast.Attribute)}
    raise AssertionError('no function named %r' % name)


def test_the_text_position_accent_names_both_halves_of_its_pair():
    for lightness in (20, 240):
        style = APP._text_position_accent(_themed_window(lightness))
        assert 'background' in style and 'color' in style, (
            'the accent leaves half the contrast pair to the theme, so the '
            'combo is unreadable on one of them (lightness=%d)' % lightness)


def test_the_text_position_accent_follows_the_theme():
    dark = APP._text_position_accent(_themed_window(20))
    light = APP._text_position_accent(_themed_window(240))
    assert dark != light, (
        'one hard-coded background for both themes is the reported bug')
    assert '#3d3522' in dark and '#fffacd' in light


def test_the_text_position_accent_keeps_its_own_border_colour():
    """It is not the Witnesses button. Sharing the PAIR is the point; sharing
    the whole rule would repaint a control this change is not about, and
    adding padding or a radius would move a toolbar row that already needs
    1423 px on a 1440 px screen."""
    style = APP._text_position_accent(_themed_window())
    assert '#f39c12' in style, 'the Text Position border changed colour'
    assert 'padding' not in style and 'border-radius' not in style, (
        'the accent now changes the combo metrics, not just its colours')


def test_a_raising_palette_still_yields_an_accent():
    """These are recomputed during construction and teardown too."""
    w = _unannounced(_Win())

    def _boom():
        raise RuntimeError('no palette yet')

    w.palette = _boom
    assert 'background' in APP._text_position_accent(w)


def test_both_accents_read_one_pair():
    """A second hand-rolled copy is a second chance to make the same
    mistake -- which is how there came to be two of them."""
    for name in ('_witness_button_accent', '_text_position_accent'):
        assert '_accent_amber_pair' in _calls_inside(name), (
            '%s computes its own colours again' % name)


def test_the_highlight_closure_reaches_the_helper():
    """Reached, not merely correct: the rule lived inline in a closure, where
    no test could see it and the palette was never consulted."""
    calls = _calls_inside('_highlight_text_position')
    assert '_text_position_accent' in calls, (
        'the closure still hard-codes its own stylesheet')


def test_the_default_position_clears_the_accent_rather_than_repainting_it():
    """`Anywhere` is not a filter, so the control must go back to the
    theme's own look -- an accent recoloured to "normal" is still a control
    the theme no longer owns."""
    seg = _function_source('_highlight_text_position')
    head, _, _ = seg.partition('else:')
    assert 'setStyleSheet("")' in head, (
        'the default position no longer clears the stylesheet')


# ---------------------------------------------------------------------------
# Three review findings, all real, all introduced by the
# letter-level default and its one-shot markers.
# ---------------------------------------------------------------------------

def test_an_explicit_click_survives_the_build_it_asked_for():
    """The sharpest of the three. With no index, clicking letter-level
    records a CHOICE (correctly -- a person moved the control), reverts to
    chunk and offers the build. Ten minutes later the build succeeds and the
    default cannot help, because the default's whole rule is that it never
    overrules a choice. The user is handed back the method they had just
    asked to leave."""
    seg = _function_source('_on_comp_method_changed')
    head, _, _ = seg.partition('_revert_comp_method_to_chunk')
    assert "_comp_method_deferred = 'passage'" in head, (
        'the intent is not recorded before the demotion, so nothing can '
        'bring it back')


def test_the_build_honours_the_deferral_before_the_default():
    """Order matters: the deferral carries an explicit choice, the default
    only fills a vacuum. Reached, not merely correct -- the deferral used to
    live inline in the load handler, which a build never runs."""
    calls = _calls_inside('_on_passage_build_finished')
    assert '_honour_deferred_comp_method' in calls, (
        'a finished build never re-applies the method that asked for it')
    seg = _function_source('_on_passage_build_finished')
    assert (seg.index('_honour_deferred_comp_method')
            < seg.index('_apply_default_comp_method')), (
        'the default runs first and returns, so the deferral is moot')


def test_the_deferral_is_one_helper_for_both_moments():
    calls = _calls_inside('_on_passage_loaded')
    assert '_honour_deferred_comp_method' in calls, (
        'the load handler grew its own second copy of the deferral')


def test_a_deferred_passage_choice_is_applied_once_the_index_exists(
        monkeypatch):
    w = _default_window(monkeypatch)
    w._comp_method_deferred = 'passage'
    APP._honour_deferred_comp_method(w)
    assert w.comp_method_combo.currentData() == 'passage'
    assert w.applied == [True], 'the mode UI did not follow the method'
    assert w._comp_method_deferred is None, 'the deferral must be one-shot'


def test_a_deferral_is_refused_while_letter_level_still_cannot_run(
        monkeypatch):
    """A demotion for scope or Lab Mode reflects real current state."""
    w = _default_window(monkeypatch, scope='local')
    w._comp_method_deferred = 'passage'
    APP._honour_deferred_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk'


def test_a_stored_method_is_read_before_the_restore_can_bail_out():
    """`restore_mode='never'`, a declined prompt and a no-data start all
    return before `_restore_comp_passage_preferences` runs -- so nothing
    marked a stored `chunk` as chosen, and the default in the `finally`
    then overrode a preference the user had actually expressed."""
    seg = _function_source('_restore_session')
    head, _, _ = seg.partition("if restore_mode == 'never':")
    assert '_apply_persistent_session_preferences' in head, (
        'the persistent-preference path no longer precedes the early exits')
    pref = _function_source('_apply_persistent_session_preferences')
    assert '_comp_method_user_choice_seen' in pref, (
        'a stored method is never marked as chosen on the path that '
        'survives every early return')


def _persist_window(stored, chosen=None):
    w = _unannounced(_Win())
    w._local_file_optouts = set()
    w.corpus_scope_combo = _Combo([('genizah', ''), ('local', ''),
                                   ('all', '')], index=0)
    w.comp_corpus_scope_combo = _Combo([('genizah', ''), ('local', ''),
                                        ('all', '')], index=0)
    state = {'composition_search': {}}
    if stored is not None:
        state['composition_search']['comp_method'] = stored
    if chosen is not None:
        state['composition_search']['comp_method_chosen'] = chosen
    APP._apply_persistent_session_preferences(w, state)
    return w


def test_a_stored_chunk_survives_a_session_restore_that_never_ran():
    w = _persist_window('chunk', chosen=True)
    assert w._comp_method_user_choice_seen is True, (
        "the user's stored chunk is treated as no preference, so the "
        'letter-level default overrides it')


def test_an_autosaved_chunk_on_that_path_is_still_no_preference():
    """The flag, not the value, is what marks a choice --
    on this early-return path exactly as on the full restore."""
    w = _persist_window('chunk')
    assert getattr(w, '_comp_method_user_choice_seen', False) is False


def test_a_stored_passage_survives_it_too():
    """Same footing as the corpus scope: a preference has to
    outlive `restore_mode='never'`. The index has not loaded yet, so it goes
    through the same deferral the full restore uses."""
    w = _persist_window('passage', chosen=True)
    assert w._comp_method_user_choice_seen is True
    assert w._comp_method_deferred == 'passage'
    # an autosaved passage is restored the same way; only the flag differs
    w2 = _persist_window('passage')
    assert w2._comp_method_deferred == 'passage'
    assert getattr(w2, '_comp_method_user_choice_seen', False) is False


def test_no_stored_method_still_means_no_preference():
    """The case the default exists for. It must stay free to apply."""
    w = _persist_window(None)
    assert getattr(w, '_comp_method_user_choice_seen', False) is False
    assert getattr(w, '_comp_method_deferred', None) is None


def test_a_marker_is_not_spent_while_its_tab_is_out_of_sight(monkeypatch):
    """`create_composition_tab` runs the updaters before the tab has been
    added to `self.tabs` at all. On a machine with a corpus and no
    letter-level index that spent the method marker during CONSTRUCTION, so
    a user who never opened Composition Search that launch lost it
    permanently without ever seeing it."""
    w = _announce_window(monkeypatch, seen=False)
    w.tabs = _CurrentTab(object())          # some other tab is in front
    _badge(w)
    assert w.writes == [], (
        'the marker was spent on a tab the user is not looking at')


def test_a_marker_with_no_tabs_at_all_is_not_spent(monkeypatch):
    """Construction proper: `self.tabs` does not exist yet."""
    w = _announce_window(monkeypatch, seen=False)
    del w.tabs
    _badge(w)
    assert w.writes == []


def test_arriving_on_the_tab_spends_what_is_showing():
    """Reached, not merely correct: without this the marker would be shown
    forever, because the only place that spends it is a visibility test that
    was false when the badge was computed."""
    assert '_update_witness_affordance' in _calls_inside('_on_tab_changed'), (
        'entering the composition tab does not recompute the Witnesses badge, '
        'so a marker computed off-tab is never spent')


# ---------------------------------------------------------------------------
# The DEFERRAL'S LIFETIME.
#
# `_comp_method_deferred` has three writers (a restore, the persistent-
# preference path, an explicit click) and two consumers (the startup load, a
# finished build). Two findings, one rule: a deferral lives until it is
# HONOURED or until a newer method decision SUPERSEDES it. Nothing else may
# end it -- and the load once ended it just by running.
# ---------------------------------------------------------------------------

def test_a_deferral_survives_a_load_that_found_no_index(monkeypatch):
    """The load's whole news, on a machine with no index, is that there is no
    index. Consuming the intent there threw it away at the one moment it was
    guaranteed to be unusable -- and the build the user then accepted had
    nothing left to honour, while the default could not step in either
    because a stored method had already recorded a choice."""
    w = _default_window(monkeypatch, available=False)
    w._comp_method_deferred = 'passage'
    APP._honour_deferred_comp_method(w)
    assert w._comp_method_deferred == 'passage', (
        'the deferral was spent by a load that could not act on it')
    assert w.comp_method_combo.currentData() == 'chunk'


def test_the_build_then_honours_the_retained_deferral(monkeypatch):
    """The whole point of retaining it. Same window, index now present."""
    w = _default_window(monkeypatch, available=False)
    w._comp_method_deferred = 'passage'
    APP._honour_deferred_comp_method(w)              # load: no index
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    APP._honour_deferred_comp_method(w)              # build finished
    assert w.comp_method_combo.currentData() == 'passage', (
        'the user built the index they asked for and stayed on chunk')
    assert w._comp_method_deferred is None, (
        'honoured, so now it must be spent')


def test_a_deferral_is_retained_but_not_re_honoured(monkeypatch):
    """Consumed exactly once, on the call that succeeds."""
    w = _default_window(monkeypatch)
    w._comp_method_deferred = 'passage'
    APP._honour_deferred_comp_method(w)
    w.comp_method_combo.setCurrentIndex(0)           # user goes back to chunk
    w.applied[:] = []
    APP._honour_deferred_comp_method(w)
    assert w.comp_method_combo.currentData() == 'chunk', (
        'a spent deferral fired a second time and overrode the user')
    assert w.applied == []


def _deferral_restore_window(monkeypatch, stored):
    w = _default_window(monkeypatch, method='passage')
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    w._comp_method_deferred = 'passage'
    APP._restore_comp_passage_preferences(w, {'comp_method': stored})
    return w


def test_a_chunk_restore_cancels_a_pending_passage_intent(monkeypatch):
    """Restoring a chunk history entry while the startup load is still
    running left the older deferral to flip the UI back to passage when the
    load landed -- possibly on top of the chunk re-run that restore had just
    started."""
    w = _deferral_restore_window(monkeypatch, 'chunk')
    assert w.comp_method_combo.currentData() == 'chunk'
    assert w._comp_method_deferred is None, (
        'the stale passage intent outlived the newer chunk decision')


def test_a_passage_restore_keeps_its_own_intent(monkeypatch):
    """The cancel must be aimed at chunk only -- cancelling on every restore
    would delete the intent the restore had just expressed."""
    monkeypatch.setattr(pl, 'passage_available', lambda: False)
    w = _default_window(monkeypatch, available=False, method='chunk')
    w._refresh_comp_method_enabled = lambda: None
    w._refresh_witness_panel = lambda: None
    APP._restore_comp_passage_preferences(w, {'comp_method': 'passage'})
    assert w._comp_method_deferred == 'passage', (
        'a restored passage preference on an unbuilt index left nothing to '
        'bring it back')


def test_picking_chunk_by_hand_cancels_it_too(monkeypatch):
    """The strongest supersession there is. Not in the review, but the same
    rule: an intent must not outlive the person changing their mind."""
    w = _default_window(monkeypatch)
    w._save_session = lambda: None
    w._comp_method_deferred = 'passage'
    w.comp_method_combo.setCurrentIndex(0)
    APP._on_comp_method_changed(w, 0)
    assert w._comp_method_deferred is None, (
        'the method flips back to passage when the index finishes loading, '
        'undoing a choice the user made by hand')


# ---------------------------------------------------------------------------
# A review finding that does NOT hold.
#
# The proposal: the index finishes loading before the 200 ms restore timer,
# `_on_passage_loaded` selects passage as the default, a restore that then
# bails out early only sets the choice flag, and the stored `chunk` is left
# overridden.
#
# The ordering is real; the consequence is not. `__init__` sets
# `_restoring_session = True` before it builds any UI at all, and the load's
# slot cannot run until `__init__` has returned to the event loop -- so
# `_apply_default_comp_method` refuses for the whole startup window. That
# guard was added for an unrelated reason (the chunk-knob cache),
# and it closes this too.
#
# These two tests exist so that reasoning cannot quietly stop being true.
# ---------------------------------------------------------------------------

def _method_source(cls_name, fn_name):
    """`_function_source` matches the FIRST function of that name in the
    module, which for `__init__` is some other class entirely."""
    _functions, methods, lines = _app_index()
    key = (cls_name, fn_name)
    if key not in methods:
        raise AssertionError('%s.%s not found' % (cls_name, fn_name))
    return _node_segment(lines, methods[key])


def test_the_restore_window_opens_before_any_ui_exists():
    """The invariant the whole argument rests on. If this assignment ever
    moves below `init_ui`, a fast index load really could land first."""
    seg = _method_source('GenizahGUI', '__init__')
    flag = seg.index('self._restoring_session = True')
    assert flag < seg.index('self.init_ui()'), (
        'the startup window opens after the UI is built, so a load that '
        'beats the restore timer is no longer refused')


def test_a_fast_index_load_then_an_autosaved_chunk_still_gets_the_default(monkeypatch):
    """Same startup sequence, but the stored chunk carries no
    `comp_method_chosen` -- the autosave wrote it. That is no preference, so
    the `finally` default must land on letter-level."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pl, 'install_passage_state', lambda st: True)
    w = _default_window(monkeypatch)
    w._restoring_session = True
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    w._local_file_optouts = set()
    w.corpus_scope_combo = _Combo([('genizah', ''), ('local', ''), ('all', '')], index=0)
    w.comp_corpus_scope_combo = _Combo([('genizah', ''), ('local', ''), ('all', '')], index=0)
    APP._on_passage_loaded(w, type('R', (), {
        'index': object(), 'live_dir': 'd', 'status': 'live_ok'})())
    APP._apply_persistent_session_preferences(
        w, {'composition_search': {'comp_method': 'chunk'}})
    w._restoring_session = False
    APP._apply_default_comp_method(w)
    assert w.comp_method_combo.currentData() == 'passage', (
        'an autosaved chunk blocked the letter-level default on startup')


def test_a_fast_index_load_cannot_override_a_stored_chunk(monkeypatch):
    """The proposed sequence, end to end: load first, then a restore that
    takes an early exit."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pl, 'install_passage_state', lambda st: True)
    w = _default_window(monkeypatch)
    w._restoring_session = True          # `__init__` set this; nothing has
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    w._local_file_optouts = set()
    w.corpus_scope_combo = _Combo([('genizah', ''), ('local', ''),
                                   ('all', '')], index=0)
    w.comp_corpus_scope_combo = _Combo([('genizah', ''), ('local', ''),
                                        ('all', '')], index=0)

    # 1. The index finishes loading first.
    APP._on_passage_loaded(w, type('R', (), {
        'index': object(), 'live_dir': 'd', 'status': 'live_ok'})())
    assert w.comp_method_combo.currentData() == 'chunk', (
        'the default fired during the startup window, before the stored '
        'method had been read')

    # 2. The restore reads the stored method, then takes an early exit
    #    (`restore_mode='never'`, a declined prompt, or no data) -- so
    #    `_restore_comp_passage_preferences` never runs.
    APP._apply_persistent_session_preferences(
        w, {'composition_search': {'comp_method': 'chunk',
                                   'comp_method_chosen': True}})

    # 3. What the `finally` does on every one of those paths.
    w._restoring_session = False
    APP._apply_default_comp_method(w)

    assert w.comp_method_combo.currentData() == 'chunk', (
        "the user's stored chunk was overridden on a fast startup")


def test_the_same_ordering_still_reaches_a_user_with_no_stored_method(
        monkeypatch):
    """The other half: the guard must DELAY the default, not cancel it."""
    monkeypatch.setattr(pl, 'passage_available', lambda: True)
    monkeypatch.setattr(pl, 'install_passage_state', lambda st: True)
    w = _default_window(monkeypatch)
    w._restoring_session = True
    w._revalidate_comp_method = lambda: None
    w._maybe_offer_passage_build = lambda: None
    w._local_file_optouts = set()
    w.corpus_scope_combo = _Combo([('genizah', ''), ('local', ''),
                                   ('all', '')], index=0)
    w.comp_corpus_scope_combo = _Combo([('genizah', ''), ('local', ''),
                                        ('all', '')], index=0)

    APP._on_passage_loaded(w, type('R', (), {
        'index': object(), 'live_dir': 'd', 'status': 'live_ok'})())
    APP._apply_persistent_session_preferences(w, {'composition_search': {}})
    w._restoring_session = False
    APP._apply_default_comp_method(w)

    assert w.comp_method_combo.currentData() == 'passage', (
        'the startup guard swallowed the default instead of deferring it')


# ---------------------------------------------------------------------------
# In the Composition tab, choosing letter-level
# search and then switching back to chunk search leaves the search-type
# combo and the frequency spinner disabled. Both are FORCED off while
# letter-level is selected (`_PASSAGE_FORCED_CONTROLS`), and both are ALSO
# owned by Lab Mode (`_PASSAGE_CONTROLS_LAB_ALSO_OWNS`) -- so the revert half
# of `_apply_passage_mode_ui` deliberately skips re-enabling them, on the
# theory that they "go back through Lab's own predicate". Nothing on the
# revert path ever consulted that predicate, so they stayed disabled until
# Lab Mode was toggled on and off by hand.
#
# Exercises the REAL function end to end -- every other test in this file
# that touches `_apply_passage_mode_ui` stubs it out, so none of them could
# have caught this.
# ---------------------------------------------------------------------------

class _EnabledSpin:
    """Unlike `_Spin` above (read-only: exists only to be asked `.value()`),
    this stub actually tracks enabled state, which is exactly what this bug
    is about."""

    def __init__(self, value=0):
        self._v = value
        self.enabled = True

    def value(self):
        return self._v

    def setValue(self, v):
        self._v = v

    def setEnabled(self, b):
        self.enabled = bool(b)

    def blockSignals(self, _b):
        return False


class _RevertWin(_Win):
    """`_apply_passage_mode_ui` also drives the visibility helpers below it,
    none of which `_Win` borrows (no other test runs the real function).
    Borrowed rather than stubbed, same rule the rest of this file follows:
    a stand-in would let a real defect in one of these hide behind it."""
    _set_boundary_row_visible = APP._set_boundary_row_visible
    _set_witness_panel_visible = APP._set_witness_panel_visible
    _set_passage_options_visible = APP._set_passage_options_visible
    # Freezes the conditions strip outside letter-level; a no-op without one.
    _refresh_comp_conditions_available = APP._refresh_comp_conditions_available


def _revert_window(lab=False):
    w = _RevertWin()
    w._PASSAGE_CONTROLS_LAB_ALSO_OWNS = APP._PASSAGE_CONTROLS_LAB_ALSO_OWNS
    w.comp_mode_combo = _Combo(
        [('exact', ''), ('variants', ''), ('fuzzy', '')], index=0)
    w.spin_chunk = _EnabledSpin(5)
    w.spin_freq = _EnabledSpin(50)
    w.spin_min_chunks = _EnabledSpin(1)
    w.boundary_mode_combo = _Combo([('full', ''), ('boundary', '')], 0)
    w.btn_lab_mode_toggle_comp = _Toggle(lab)
    return w


def test_reverting_from_letter_level_re_enables_the_lab_owned_controls():
    """The report, reproduced directly: Lab Mode is OFF, so nothing
    legitimately holds these two down once letter-level is deselected."""
    w = _revert_window(lab=False)
    APP._apply_passage_mode_ui(w, True)
    assert w.comp_mode_combo.enabled is False, (
        'sanity: letter-level mode did not disable the search-type combo')
    assert w.spin_freq.enabled is False, (
        'sanity: letter-level mode did not disable the frequency spinner')

    APP._apply_passage_mode_ui(w, False)
    assert w.comp_mode_combo.enabled is True, (
        'the search-type combo stayed disabled after switching back to '
        'chunk search')
    assert w.spin_freq.enabled is True, (
        'the frequency spinner stayed disabled after switching back to '
        'chunk search')


def test_reverting_while_lab_mode_is_on_still_leaves_them_disabled():
    """Lab Mode is the OTHER legitimate owner of these two controls.
    Reverting from letter-level must not re-enable a control Lab Mode is
    holding disabled for its own, unrelated reason."""
    w = _revert_window(lab=True)
    APP._apply_passage_mode_ui(w, True)
    APP._apply_passage_mode_ui(w, False)
    assert w.comp_mode_combo.enabled is False, (
        'reverting from letter-level re-enabled a control Lab Mode is '
        'legitimately holding disabled')
    assert w.spin_freq.enabled is False, (
        'reverting from letter-level re-enabled a control Lab Mode is '
        'legitimately holding disabled')


def test_the_single_owner_controls_are_unaffected_by_lab_mode():
    """`spin_chunk`, `spin_min_chunks` and `boundary_mode_combo` have only
    ONE owner (letter-level mode), so they must always come back on revert
    regardless of Lab Mode -- this must keep passing across the fix above."""
    w = _revert_window(lab=True)
    APP._apply_passage_mode_ui(w, True)
    APP._apply_passage_mode_ui(w, False)
    assert w.spin_chunk.enabled is True
    assert w.spin_min_chunks.enabled is True
    assert w.boundary_mode_combo.enabled is True


def test_a_save_before_the_index_loads_keeps_the_letter_level_choice(monkeypatch):
    """Letter-level chosen, app closed, reopened -> chunk.
    During startup the combo is parked on chunk while the restored choice
    waits in `_comp_method_deferred`; a save in that window (an autosave, or
    closing before the index finished loading) wrote chunk as CHOSEN, and the
    next launch honoured it forever."""
    monkeypatch.setattr(genizah_app.passage_witnesses, "snapshot", lambda _s: [])
    w = _window(scope='genizah')
    w.comp_method_combo = _Combo([('chunk', ''), ('passage', '')], index=0)
    w._comp_method_user_choice_seen = True
    w._comp_method_deferred = 'passage'
    w._comp_passage_axis = lambda _axis: None
    w._comp_witness_state = lambda: None

    fields = APP._comp_passage_preference_fields(w)
    assert fields['comp_method'] == 'passage'
    assert fields['comp_method_chosen'] is True

    # Once nothing is pending, the combo is the truth again.
    w._comp_method_deferred = None
    assert APP._comp_passage_preference_fields(w)['comp_method'] == 'chunk'


def test_the_restore_honours_a_parked_letter_level_choice():
    """Reproduced in the real app: the index loads at
    ~3.0 s, BEFORE the session restore (~3.2 s), so the restore's parked
    letter-level choice was never applied -- `_on_passage_loaded` had already
    run. The restore's own `finally` must honour it, and before the default,
    which would otherwise see chunk and a recorded choice and do nothing."""
    seg = _function_source('_restore_session')
    tree = ast.parse(textwrap.dedent(seg))
    fin = [n for n in ast.walk(tree) if isinstance(n, ast.Try) and n.finalbody]
    assert fin, '_restore_session lost its finally block'
    body = ast.unparse(ast.Module(body=fin[-1].finalbody, type_ignores=[]))
    assert '_honour_deferred_comp_method()' in body, (
        'the restore never applies a stored letter-level choice when the '
        'index loaded first')
    assert (body.index('_honour_deferred_comp_method()')
            < body.index('_apply_default_comp_method()'))


def test_the_desktop_length_combo_offers_every_profile_in_the_webs_order():
    """The desktop's Passage length keys reach the searcher as they are, so a
    key with no profile would fail the search; and the order matches the web's
    select (normal, short, very short, long), so 'normal' stays at index 0, the
    default. The staged choice is two searches (`compose_stages`), which the
    letter-level adapter accepts and composes."""
    import re

    from shared.passage_policy import LENGTH_PROFILES, STAGED_LENGTHS
    src = _app_source()
    start = src.index('self.comp_passage_length_combo = QComboBox()')
    block = src[start:src.index('.addItem(_lbl, _val)', start)]
    keys = re.findall(r"\('(\w+)', tr\(", block)
    assert keys == ['normal', 'short', 'very_short', 'long']
    assert set(keys) == set(LENGTH_PROFILES) | set(STAGED_LENGTHS)
    from desktop import passage_lifecycle as pl
    for k in keys:
        assert pl.get_passage_searcher(None, length=k)._length == k, (
            f'{k!r} must reach the adapter, not fall back to the default')


@pytest.mark.parametrize('label', ['Only long passages', 'Also very short passages'])
def test_help_names_the_length_choices_by_their_labels(label):
    """Help uses the control's exact label, in both languages, on both apps:
    Help.html by hand, the web Help through shared/option_help.py, whose lines
    name each choice by its control's own label."""
    from shared import option_help as oh
    from shared.genizah_translations import TRANSLATIONS
    page = io.open(os.path.join(REPO_ROOT, 'Help.html'), encoding='utf-8').read()
    for shown in (label, TRANSLATIONS[label]):
        assert '<b>%s:</b>' % shown in page, shown
    assert label in {ln.label for ln in oh.entry('passage_length').lines}
    web = io.open(os.path.join(REPO_ROOT, 'web', 'pages', 'help.py'),
                  encoding='utf-8').read()
    assert web.count('option_help.help_markdown(option_help.LETTER_LEVEL') == 2


# ---------------------------------------------------------------------------
# The letter-level index as a download (desktop/passage_download.py): a build
# and a download never overlap, and a close waits for the download as for a
# build -- its swap holds the lifecycle's lock and may have released the
# live index.
# ---------------------------------------------------------------------------

def test_a_build_is_refused_while_the_index_downloads():
    seg = _function_source('run_passage_index_build')
    assert seg.index('passage_download.active') < seg.index('_start_passage_build_worker')


def test_the_build_offer_is_silent_while_the_index_downloads():
    from desktop import passage_offer
    assert 'passage_download.active' in inspect.getsource(passage_offer.maybe_ask)


def test_a_close_cancels_the_download_and_waits_for_it():
    assert 'passage_download.running' in _function_source('_passage_workers_busy')
    assert 'passage_download.cancel_for_close' in _function_source('_defer_close_for_passage')


def test_a_build_waiting_for_the_search_index_starts_when_that_build_ends():
    """The first-run window's letter-level build waits for the search index's
    (desktop/first_run_data.py::build_letter_level): one build at a time, and
    nothing more after a cancel or at exit."""
    end = _function_source('_end_index_build')
    assert '_after_index_build' in end and 'QTimer.singleShot(0, then)' in end and 'at_exit' in end
    assert '_after_index_build = None' in _function_source('on_index_cancelled')


def test_settings_offers_the_download_beside_the_build():
    """Settings > Data & Index: the letter-level index is usually downloaded
    now; Download... opens the Data Manager at its row, which offers Download,
    Update or Repair as the list and the disk allow."""
    src = io.open(os.path.join(REPO_ROOT, 'desktop', 'settings_dialogs.py'), encoding='utf-8').read()
    assert "_open_data_manager(focus='letter-level-index')" in src
    row = src[src.index('self.btn_download_passage_index = QPushButton'):]
    row = row[:row.index('))') + 2]
    assert 'tr("Download...")' in row
    call = src[src.index('tr("Letter-level index"),'):]
    assert 'self.btn_download_passage_index, self.main_win.btn_build_passage_index' in call[:400]
    from shared import data_catalog as dc
    assert dc.spec('letter-level-index') is not None


# ---------------------------------------------------------------------------
# Not enough disk space for the build: the warning can move the data (board 9).
# ---------------------------------------------------------------------------

class _BuildWin:
    run_passage_index_build = APP.run_passage_index_build
    startup_complete = True


def test_not_enough_space_for_the_build_can_move_the_data(monkeypatch, tmp_path):
    import collections
    import shutil
    corpus = tmp_path / "Transcriptions.txt"
    corpus.write_text("x", encoding="utf-8")
    root = tmp_path / "passage_index"
    monkeypatch.setattr(genizah_app.Config, 'FILE_V8', str(corpus))
    monkeypatch.setattr(genizah_app.passage_download, 'active', lambda window: None)
    monkeypatch.setattr(pl, 'estimate_build_bytes', lambda path: 7_000_000_000)
    monkeypatch.setattr(pl, 'passage_root', lambda: str(root))
    usage = collections.namedtuple('usage', 'total used free')
    monkeypatch.setattr(shutil, 'disk_usage', lambda p: usage(1, 1, 4_000_000_000))
    calls, restarts = [], []
    monkeypatch.setattr(genizah_app.data_move_ask, 'space_warning',
                        lambda parent, title, text, **kw: calls.append((parent, title, text, kw)) or 'cancelled')
    monkeypatch.setattr(genizah_app.data_move_ask, 'restart_program',
                        lambda dialog, window: restarts.append((dialog, window)) or True)
    w = _BuildWin()
    w.run_passage_index_build()
    assert len(calls) == 1
    parent, title, text, kw = calls[0]
    assert parent is w and title == "Not enough disk space"
    assert "needs about 7.0 GB free" in text and "there is about 4.0 GB" in text
    assert kw['folder'] == str(root)
    assert kw['restart']() is True and restarts == [(None, w)]
    assert not getattr(w, '_passage_build_in_flight', False)
