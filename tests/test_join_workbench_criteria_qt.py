# -*- coding: utf-8 -*-
"""Desktop Joins Lab: Manuscript features, chosen in the "More filters…" window.

The features filter the results already found, per manuscript (every page of a manuscript they keep stays), with
the results as the universe; their answer comes from a CriteriaMatchWorker, and until it lands -- or when it
fails -- every result shows and the list says so. What the reader's own fragment has fills the features in.

The real results pane under a QApplication over the small real sidecar (tests/criteria_sidecar.py); the workers
are run by hand, on this thread.
"""
from __future__ import annotations

import os
import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtWidgets import QApplication, QCheckBox, QComboBox, QSpinBox  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from criteria_sidecar import A, B, C, D, build_criteria_sidecar  # noqa: E402
from joins_lab_desktop import chips, english, make_pane, show  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

VELLUM = {"material": {"values": ["Vellum"]}}     # A and B (catalogue)
CHECKING = "Checking manuscript features…"
FAILED = "The manuscript features could not be applied to these results."
DROPPED = "Some saved filters were removed: this catalog data is not available."


def _service(tmp_path, monkeypatch, name="c.db", **how):
    from shared import fjms_service
    from shared.fjms_service import FjmsService
    service = FjmsService(db_path=build_criteria_sidecar(tmp_path / name, **how))
    monkeypatch.setattr(fjms_service, "_default_service", service)
    english(monkeypatch)
    return service


@pytest.fixture
def svc(tmp_path, monkeypatch):
    service = _service(tmp_path, monkeypatch)
    yield service
    service.close()


@pytest.fixture
def workers(monkeypatch):
    """CriteriaMatchWorkers are kept, not started: run_all() runs them here."""
    from desktop import gui_threads
    started = []
    monkeypatch.setattr(gui_threads.CriteriaMatchWorker, "start", lambda self: started.append(self))

    def run_all():
        while started:
            started.pop(0).run()
    run_all.started = started
    return run_all


@pytest.fixture
def pane_of(monkeypatch):
    monkeypatch.delenv("IMAGE_SCALE_ENABLED", raising=False)
    def make(rows=((A, 1), (A, 2), (B, 1), (C, 1), (D, 1))):
        from shared.joins_lab import normalize_candidate
        pane = make_pane(monkeypatch, catalogue=True)
        show(pane, [normalize_candidate({
            "display": {"id": sid, "shelfmark": f"T-S {i}", "title": "", "library_code": "CUL", "img": page},
            "uid": f"{sid}_P{page:04d}", "full_text": "x"}) for i, (sid, page) in enumerate(rows)])
        return pane
    return make


def _shown(pane):
    return [(c.sys_id, c.page) for c in pane.wb.filtered]


def _note(pane):
    return pane.view.note.full_text


def _more(pane, monkeypatch, drive):
    """Open "More filters…" the way its button does, and do *drive* with the window instead of showing it."""
    from desktop.joins_filters import MoreFilters
    monkeypatch.setattr(MoreFilters, "exec", lambda self: drive(self))
    pane._open_filter_dialog()


def test_the_features_keep_every_page_of_a_matching_manuscript(svc, workers, pane_of):
    pane = pane_of()
    pane._criteria = dict(VELLUM)
    pane.apply_filters()
    assert len(_shown(pane)) == 5 and CHECKING in _note(pane)       # not known yet: every result, and it is said
    assert len(workers.started) == 1
    workers()
    assert _shown(pane) == [(A, 1), (A, 2), (B, 1)] and "Checking" not in _note(pane)
    # Each feature is a chip, counted on the button, and removable
    assert [chip.text() for chip in chips(pane)] == ["Material: Vellum  ×"]
    assert pane.view.more.text() == "More filters… (1)"
    chips(pane)[0].click()
    assert pane._criteria == {} and len(_shown(pane)) == 5


def test_the_results_are_the_universe(svc, workers, pane_of):
    """"Not recorded" is read among the results: D has no catalogue record."""
    pane = pane_of()
    pane._criteria = {"region": {"values": ["_none"]}}
    pane.apply_filters()
    workers()
    assert _shown(pane) == [(D, 1)]
    pane.apply_filters()
    assert workers.started == []                                    # the answer is kept: nothing is asked again


def test_results_with_no_corpus_manuscript_are_answered_at_once(svc, workers, pane_of):
    """Only "My Library" ids: the answer is empty and final at once, no worker and no "Checking" left."""
    pane = pane_of(rows=(("970000000000000001", 1), ("970000000000000002", 4)))
    pane._criteria = dict(VELLUM)
    pane.apply_filters()
    assert workers.started == [] and _shown(pane) == []
    assert pane._criteria_state == "ready" and "Checking" not in _note(pane)


@pytest.fixture
def broken(svc, monkeypatch):
    from shared.fjms_service import FilterUnavailable

    def boom(*_a, **_k):
        raise FilterUnavailable("query_failed", "broken")
    monkeypatch.setattr(svc, "match_result_criteria", boom)


def test_a_failed_check_hides_nothing_and_says_so(broken, workers, pane_of):
    pane = pane_of()
    pane._criteria = dict(VELLUM)
    pane.apply_filters()
    workers()
    assert len(_shown(pane)) == 5 and FAILED in _note(pane)
    pane.apply_filters()
    assert workers.started == []                                    # not asked again on every render


def test_a_failed_check_is_tried_again_when_the_features_are_applied_again(broken, workers, pane_of, monkeypatch):
    pane = pane_of()
    pane._criteria = dict(VELLUM)
    pane.apply_filters()
    workers()
    _more(pane, monkeypatch, lambda window: window.apply_button.click())
    assert len(workers.started) == 1 and CHECKING in _note(pane)


def test_a_stale_answer_does_not_filter_new_results(svc, workers, pane_of):
    pane = pane_of()
    pane._criteria = dict(VELLUM)
    pane.apply_filters()
    pane.results = pane.results[2:]                                 # new results before the answer lands
    pane.apply_filters()
    workers()                                                       # both answers, each for its own results
    assert _shown(pane) == [(B, 1)]


def test_what_the_fragment_has_fills_the_features(svc, workers, pane_of, monkeypatch):
    """Material and width are chosen in the features' own window; what the fragment at work has is offered here,
    said as it is, and a press makes it a feature. Nothing filters before Apply."""
    pane = pane_of()
    pane.wb._anchor_meas = {"width_cm": 11.43, "material": "Vellum"}

    def drive(window):
        assert window.features.text() == "Manuscript features…"
        for kind in (QCheckBox, QSpinBox, QComboBox):
            assert window.findChildren(kind) == []
        said = [button.text().replace("\u2066", "").replace("\u2069", "") for button in window.like_it]
        assert said == ["match material: Vellum", "Width: 9.4–13.4 cm"]
        for button in window.like_it:
            button.click()
        assert window.features.text() == "Manuscript features (2)…"
        assert pane._criteria == {} and len(_shown(pane)) == 5
        window.apply_button.click()
    _more(pane, monkeypatch, drive)
    assert pane._criteria == {"material": {"values": ["Vellum"], "mode": "only", "source": "measured"},
                              "width": {"min": 9.4, "max": 13.4}}
    workers()
    assert _shown(pane) == []                                       # none in the sidecar is measured Vellum


def test_with_nothing_measured_nothing_is_offered(svc, pane_of, monkeypatch):
    offered = []
    _more(pane_of(), monkeypatch, lambda window: offered.append(window.like_it))
    assert offered == [[]]


def test_the_words_and_reset(svc, workers, pane_of, monkeypatch):
    pane = pane_of()
    pane._criteria = dict(VELLUM)
    pane.filter_in.setText("T-S 4")
    pane.apply_filters()
    workers()
    assert _shown(pane) == [] and len(chips(pane)) == 3             # the words, the material and "Clear all"

    def reset(window):
        assert (window.words.text(), window.features.text()) == ("T-S 4", "Manuscript features (1)…")
        window.reset_button.click()
        assert (window.words.text(), window.features.text()) == ("", "Manuscript features…")
        window.words.setText("t-s 4")
        window.apply_button.click()
    _more(pane, monkeypatch, reset)
    assert pane._criteria == {} and _shown(pane) == [(D, 1)]

    pane._criteria = dict(VELLUM)
    pane._clear_filters()
    assert pane._criteria == {} and pane.filter_in.text() == "" and len(_shown(pane)) == 5


# -- a kept session ----------------------------------------------------------------------------------------

def _restore(pane, criteria):
    """The window's own _restore_filters around *pane*: the notices it gave the main window."""
    from desktop.join_workbench import JoinWorkbenchWindow
    notices = []
    window = SimpleNamespace(_candidate_pane=pane, _app=SimpleNamespace(_restore_notice=notices.append))
    JoinWorkbenchWindow._restore_filters(window, {"criteria": criteria})
    return notices


def test_a_kept_session_brings_the_features_back_cleaned(svc, pane_of):
    """A malformed feature is dropped with no notice: there is nothing the file cannot answer."""
    from desktop.join_workbench import _restored_criteria
    pane = pane_of()
    assert _restore(pane, {"material": {"values": ["Vellum"]}, "lines": {"min": "many"}, "evil": {}}) == []
    assert pane._criteria == {"material": {"source": "either", "values": ["Vellum"], "mode": "only"}}
    assert _restored_criteria(None) == ({}, [])


def test_an_older_file_drops_the_features_it_cannot_answer_and_says_so(tmp_path, monkeypatch, workers, pane_of):
    """With the main window's notices of what was not restored, and beside the results until the filters are next
    applied or cleared."""
    service = _service(tmp_path, monkeypatch, "old.db", upgrade=False)
    try:
        for let_go in (lambda pane: _more(pane, monkeypatch, lambda window: window.apply_button.click()),
                       lambda pane: pane._clear_filters()):
            pane = pane_of()
            assert _restore(pane, {"period": {"min": 1000}, **VELLUM}) == [DROPPED]
            assert pane._criteria == {"material": {"source": "either", "values": ["Vellum"], "mode": "only"}}
            pane.apply_filters()
            assert DROPPED in _note(pane)
            let_go(pane)
            assert DROPPED not in _note(pane)
    finally:
        service.close()
