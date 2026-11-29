# -*- coding: utf-8 -*-
"""The "Matched in" result filter (the owner, 2026-11-29): the Search tab's combo over which
kind of text a result matched in (shared/editions_search.py's MATCH_KINDS), beside the other
post-search result filters (printed, LOCAL, domains). Its effect on the kept results is
desktop/result_view.py's job (tests/test_result_view.py, tests/test_result_view_window.py);
this file is the control itself -- laid out hidden, shown only over grouped results, applied
and remembered, and falling back to 'all' on a damaged saved value -- in the style of the
Transcriptions combo's own tests (tests/test_desktop_editions_ui.py's ``_Search``)."""
import os
from types import MethodType

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QComboBox, QLabel, QWidget  # noqa: E402

from genizah_app import GenizahGUI, _MATCHED_IN_CHOICES, _restore_matched_in_choice, tr  # noqa: E402

pytestmark = pytest.mark.gui  # imports genizah_app, which imports PyQt6

_APP = QApplication.instance() or QApplication([])


class _Search:
    """The window's "Matched in" methods on stand-in widgets (no full GenizahGUI __init__)."""

    def __init__(self):
        self.last_results = []
        self._host = QWidget()                      # never shown: its children only change state
        self.lbl_matched_in = QLabel(self._host)
        self.matched_in_combo = QComboBox(self._host)
        for key, label in _MATCHED_IN_CHOICES:
            self.matched_in_combo.addItem(label, key)
        self._matched_in_state_search = "all"
        self.applied = 0
        self.saves = 0
        self._MATCHED_IN_CHOICES = GenizahGUI._MATCHED_IN_CHOICES
        for name in ("_on_matched_in_changed", "_update_matched_in_visibility_search",
                    "_set_matched_in_choice", "_matched_in_counts", "_refresh_matched_in_counts"):
            setattr(self, name, MethodType(getattr(GenizahGUI, name), self))
        self.matched_in_combo.currentIndexChanged.connect(self._on_matched_in_changed)

    def _apply_results_table_filters(self):
        self.applied += 1

    def _schedule_session_save(self):
        self.saves += 1


def _grouped_row():
    """A result grouped by page (editions plan 3.4): offers_matched_in reads its 'members'."""
    return {"uid": "p1", "members": [{"edition": None}], "sources": ["automatic"]}


def test_the_combo_offers_all_four_choices_in_order():
    s = _Search()
    assert [s.matched_in_combo.itemData(i) for i in range(s.matched_in_combo.count())] == [
        "all", "automatic", "scholarly", "translation"]
    assert s.matched_in_combo.currentData() == "all"


def test_the_control_is_hidden_until_the_results_offer_it():
    """offers_matched_in (shared/editions_search.py): only a search with the scholarly editions
    groups results by page ('members'); an ordinary search's rows have none."""
    s = _Search()
    s._update_matched_in_visibility_search()
    assert s.lbl_matched_in.isHidden() and s.matched_in_combo.isHidden()
    s.last_results = [_grouped_row()]
    s._update_matched_in_visibility_search()
    assert not s.lbl_matched_in.isHidden() and not s.matched_in_combo.isHidden()
    s.last_results = [{"uid": "p2", "display": {"id": "991"}}]   # a plain search: no grouped rows
    s._update_matched_in_visibility_search()
    assert s.lbl_matched_in.isHidden() and s.matched_in_combo.isHidden()


def test_choosing_a_kind_applies_it_and_remembers_it():
    s = _Search()
    idx = s.matched_in_combo.findData("scholarly")
    s.matched_in_combo.setCurrentIndex(idx)
    assert s._matched_in_state_search == "scholarly" and s.applied == 1 and s.saves == 1
    idx = s.matched_in_combo.findData("all")
    s.matched_in_combo.setCurrentIndex(idx)
    assert s._matched_in_state_search == "all" and s.applied == 2 and s.saves == 2


def test_a_saved_value_not_among_the_choices_falls_back_to_all():
    s = _Search()
    s._set_matched_in_choice("translation")
    assert s._matched_in_state_search == "translation" and s.matched_in_combo.currentData() == "translation"
    s._set_matched_in_choice("bogus-from-a-damaged-file")
    assert s._matched_in_state_search == "all" and s.matched_in_combo.currentData() == "all"


def test_restoring_a_choice_does_not_fire_the_change_handler_or_save():
    """_restore_matched_in_choice puts the value in place silently (session JSON, a history
    entry): the combo's own change handler must not re-apply it or save again."""
    s = _Search()
    _restore_matched_in_choice(s, "scholarly")
    assert s._matched_in_state_search == "scholarly" and s.matched_in_combo.currentData() == "scholarly"
    assert s.applied == 0 and s.saves == 0


def test_restoring_shows_the_control_when_the_restored_results_offer_it():
    s = _Search()
    s.last_results = [_grouped_row()]
    _restore_matched_in_choice(s, "automatic")
    assert not s.matched_in_combo.isHidden()


# --- counts in the combo items (the owner, 2026-11-29) --------------------------------------

def _row(uid, sources):
    """A result grouped by page with the given 'sources' (shared.editions_search.matched_in
    reads it): offers_matched_in needs 'members' too."""
    return {"uid": uid, "members": [{"edition": None}], "sources": sources}


def test_the_combo_items_show_how_many_results_each_choice_would_leave():
    s = _Search()
    s.last_results = [
        _row("p1", ["automatic"]),
        _row("p2", ["automatic"]),
        _row("p3", ["fgp_edition"]),
        _row("p4", ["fgp_translation"]),
        _row("p5", ["fgp_edition", "fgp_translation"]),   # counts both: scholarly AND translation
    ]
    s._update_matched_in_visibility_search()
    texts = [s.matched_in_combo.itemText(i) for i in range(s.matched_in_combo.count())]
    assert texts == [
        tr("All"),
        f"{tr('Automatic transcription')} (2)",
        f"{tr('Scholarly transcription')} (2)",
        f"{tr('Translation')} (2)",
    ]


def test_counts_are_refreshed_when_the_results_change():
    s = _Search()
    s.last_results = [_row("p1", ["automatic"])]
    s._update_matched_in_visibility_search()
    assert s.matched_in_combo.itemText(1) == f"{tr('Automatic transcription')} (1)"
    s.last_results = [_row("p1", ["automatic"]), _row("p2", ["automatic"])]
    s._update_matched_in_visibility_search()
    assert s.matched_in_combo.itemText(1) == f"{tr('Automatic transcription')} (2)"
    # An empty result list (no search yet, or one cleared): every count is 0, not left off --
    # the list itself is fully known, unlike an async fetch still in flight.
    s.last_results = []
    s._update_matched_in_visibility_search()
    assert s.matched_in_combo.itemText(1) == f"{tr('Automatic transcription')} (0)"
