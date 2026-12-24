# -*- coding: utf-8 -*-
"""Search tab: a cut-off search that found nothing says "Partial results".

A search whose candidate list was cut at the limit (the engine's cut-off signal)
and whose checked candidates held no match has not shown that nothing
matches: a Regex pattern with no prefilter reads only the first 50,000 of
~2.2M pages. The status line must then say what a stopped run says,
"0 results (Partial results)", never a bare "0 results".

The signal is in place when the results arrive: SearchThread emits
cutoff_signal just before results_signal (pinned in
tests/test_search_cutoff_signal.py), and start_search clears
_search_cutoff before the run.

Pattern: the unbound GenizahGUI.on_search_finished bound to a stub -- no
QApplication (as in tests/test_local_scope_zero_result_hint.py).
"""
from __future__ import annotations

import os
import sys
from types import SimpleNamespace

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import genizah_app   # noqa: E402
import genizah_core  # noqa: E402

APP = genizah_app.GenizahGUI


class _Widget:
    """Any widget the zero-result branch touches: every call is a no-op."""

    def __getattr__(self, name):
        return lambda *a, **k: None


class _Label:
    def __init__(self):
        self.text = None

    def setText(self, text):
        self.text = text


class _Host:
    on_search_finished = APP.on_search_finished
    _run_left_matches_out = APP._run_left_matches_out
    _forget_responsa_notes = APP._forget_responsa_notes
    _on_responsa_downgrade = APP._on_responsa_downgrade
    _downgrade_note = APP._downgrade_note
    _on_editions_unavailable = APP._on_editions_unavailable

    def __init__(self, cutoff, cancelled=False):
        self._search_cutoff = cutoff
        self._search_was_cancelled = cancelled
        self._refine_mode = False
        self._pause_search = SimpleNamespace(elapsed=lambda now: 1.0)
        self.status_label = _Label()
        self.search_progress = _Widget()
        self.chk_search_header = _Widget()
        self.last_search_query = "word"
        self.results_table = _Widget()
        self.btn_domain_filter = _Widget()
        self.export_buttons = [_Widget()]
        self.telemetry = []

    def reset_ui(self):
        pass

    def _update_search_export_label(self):
        pass

    def _history_mode_index(self):
        return 0

    def _update_local_scope_strip(self, result_count, cancelled=False):
        return False

    def _update_load_more_button(self):
        pass

    def _update_search_within_btn(self):
        pass

    def _emit_search_telemetry(self, action, result_count=None):
        self.telemetry.append((action, result_count))


@pytest.fixture(params=["en", "he"])
def lang(request, monkeypatch):
    # tr() reads genizah_core.CURRENT_LANG; this machine may run the app in Hebrew.
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", request.param)
    monkeypatch.setattr(genizah_app, "CURRENT_LANG", request.param, raising=False)
    monkeypatch.setattr(genizah_app, "QApplication",
                        SimpleNamespace(processEvents=lambda: None))
    return request.param


def _partial():
    tr = genizah_app.tr
    return f"{tr('{} results').format('0')} ({tr('Partial results')})"


def _finish(cutoff, cancelled=False):
    host = _Host(cutoff, cancelled)
    host.on_search_finished([])
    return host


def test_a_cut_off_search_with_no_match_says_partial(lang):
    host = _finish({"capped": True, "interrupted": False})
    assert host.status_label.text == _partial()
    assert host._nothing_found == {'query': 'word', 'mode': 'exact', 'partial': True}
    if lang == "en":
        assert host.status_label.text == "0 results (Partial results)"


def test_a_complete_search_with_no_match_says_no_results(lang):
    for cutoff in ({"capped": False, "interrupted": False}, None):
        host = _finish(cutoff)
        assert host.status_label.text == genizah_app.tr("{} results").format("0")
        assert host.telemetry == [("completed", 0)]


def test_a_stopped_search_still_says_partial(lang):
    host = _finish({"capped": False, "interrupted": True}, cancelled=True)
    assert host.status_label.text == _partial()
    assert host.telemetry == [("cancelled", 0)]


def test_both_strings_are_translated():
    from shared.genizah_translations import TRANSLATIONS
    assert "{} results" in TRANSLATIONS and "Partial results" in TRANSLATIONS


def test_a_cut_off_search_within_results_with_no_match_says_partial(lang):
    """Inside a refinement the zero-result line is "0 results within current scope";
    a cut-off run must not lose its "(Partial results)" there either."""
    tr = genizah_app.tr
    host = _Host({"capped": True, "interrupted": False})
    host._refine_mode = True
    host.on_search_finished([])
    assert host.status_label.text == f"{tr('0 results within current scope')} ({tr('Partial results')})"
    complete = _Host({"capped": False, "interrupted": False})
    complete._refine_mode = True
    complete.on_search_finished([])
    assert complete.status_label.text == tr('0 results within current scope')


# --- A downgraded Responsa query that matched nothing -----

NOTE = "Spelling variants disabled"


def test_a_downgraded_search_with_no_match_says_what_was_turned_off(lang):
    """With no rows there is no first row to carry the guard's downgrade: it comes on
    the thread's own signal, and the zero-result line keeps it."""
    tr = genizah_app.tr
    host = _Host({"capped": False, "interrupted": False})
    host._on_responsa_downgrade(NOTE)
    host.on_search_finished([])
    assert host.status_label.text == f"{tr('{} results').format('0')} · {NOTE}"
    within = _Host({"capped": False, "interrupted": False})
    within._refine_mode = True
    within._on_responsa_downgrade(NOTE)
    within.on_search_finished([])
    assert within.status_label.text == f"{tr('0 results within current scope')} · {NOTE}"


def test_the_search_thread_sends_its_downgrade():
    """The engine records the downgrade on the thread that searched; the thread sends
    it on before the rows, with none for a search without one."""
    from desktop.gui_threads import SearchThread
    from shared.search_engine import _set_last_responsa_downgrade

    class Fake:
        def __init__(self, note):
            self.note = note

        def execute_search(self, *a, **kw):
            if self.note:
                _set_last_responsa_downgrade(self.note)
            return []

    for note in (NOTE, None):
        t = SearchThread(Fake(note), "q", "literal", 0)
        got = []
        t.downgrade_signal.connect(lambda n: got.append(('downgrade', n)))
        t.results_signal.connect(lambda rows: got.append(('rows', rows)))
        t.run()                   # same thread: the signals are delivered directly
        assert got == [('downgrade', note), ('rows', [])]


# --- The scholarly transcriptions not searched (their index not open yet) --------------------

EDITIONS_NOTE = "The scholarly transcriptions could not be searched this time"


def test_a_search_that_could_not_read_the_editions_says_so_once(lang):
    """desktop/editions_index.py builds the index in the background; a search asked to read
    the editions before it is open runs without them, and its line says so, once."""
    tr = genizah_app.tr
    host = _Host({"capped": False, "interrupted": False})
    host._on_responsa_downgrade(NOTE)
    host._on_editions_unavailable(True)
    host.on_search_finished([])
    assert host.status_label.text == f"{tr('{} results').format('0')} · {NOTE} · {tr(EDITIONS_NOTE)}"
    assert host.status_label.text.count(tr(EDITIONS_NOTE)) == 1
    within = _Host({"capped": True, "interrupted": False})
    within._refine_mode = True
    within._on_editions_unavailable(True)
    within.on_search_finished([])
    assert within.status_label.text == (f"{tr('0 results within current scope')} ({tr('Partial results')})"
                                        f" · {tr(EDITIONS_NOTE)}")
    plain = _Host({"capped": False, "interrupted": False})
    plain._on_editions_unavailable(False)
    plain.on_search_finished([])
    assert plain.status_label.text == tr("{} results").format("0")


def test_the_editions_note_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    assert TRANSLATIONS.get(EDITIONS_NOTE)


class _SummaryHost:
    """The results line's one composer, over two shown results (the results view's
    verdict: desktop/result_view.py, GS-9)."""
    _search_status_summary = APP._search_status_summary
    _count_text = APP._count_text
    _shown_results_capped = APP._shown_results_capped
    _in_shelfmarks_note = APP._in_shelfmarks_note
    _search_excluded_note = APP._search_excluded_note
    _forget_responsa_notes = APP._forget_responsa_notes

    def __init__(self, skipped):
        from desktop.result_view import ResultRules, ResultView
        self.last_results = [{}, {}]
        self._view = ResultView(self.last_results, ResultRules(), lambda r: '', lambda r, c: '')
        self._results_editions_unavailable = skipped

    def _current_result_view(self):
        return self._view


def test_the_results_line_says_once_that_the_editions_were_not_read(lang):
    tr = genizah_app.tr
    host = _SummaryHost(True)
    shown = tr("{} results").format("2")
    assert host._search_status_summary() == f"{shown} · {tr(EDITIONS_NOTE)}"
    host._forget_responsa_notes()                # the results replaced or cleared
    assert host._search_status_summary() == shown
    assert _SummaryHost(False)._search_status_summary() == shown

