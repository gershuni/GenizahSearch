# -*- coding: utf-8 -*-
"""The desktop Search tab's offers after a text search that found nothing
(desktop/empty_search_offers.py), with the window's real methods over real widgets: the links
in the order shared/empty_search_offers.py::offer_order gives, the catalogue only once counted
and only when it holds the words, a re-run through the one helper that sets the mode, Advanced
with # before the first word, and Parallels Search filled in but not run.
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QComboBox, QLabel, QLineEdit, QPlainTextEdit, QWidget

import genizah_core
from desktop import empty_search_offers as offers
from desktop.catalog_search import MODE_VALUES
from genizah_app import GenizahGUI

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

#: 12 words, 43 letters: a pasted passage.
PASSAGE = 'ויאמר אלהים יהי אור ויהי אור וירא אלהים את האור כי טוב'


class _Window(QWidget):
    _hide_layout_suggestion = GenizahGUI._hide_layout_suggestion
    _take_layout_suggestion = GenizahGUI._take_layout_suggestion
    _show_layout_suggestion = GenizahGUI._show_layout_suggestion
    _with_narrowed_sources_prefix = GenizahGUI._with_narrowed_sources_prefix
    _on_catalog_counted = GenizahGUI._on_catalog_counted
    # The box's live handler (a sign and a space switch the mode and leave the box): the real one.
    _on_query_text_changed = GenizahGUI._on_query_text_changed
    _SHORTCUT_PREFIXES = GenizahGUI._SHORTCUT_PREFIXES

    def _apply_prefix_variant_preset(self, mode):
        return mode

    def _update_variant_count_preview(self):
        pass

    def __init__(self, catalog=True):
        super().__init__()
        self.query_input = QLineEdit(self)
        self.query_input.textChanged.connect(self._on_query_text_changed)
        self.layout_suggestion_label = QLabel(self)
        self.layout_suggestion_label.setTextFormat(Qt.TextFormat.RichText)
        self.layout_suggestion_label.setVisible(False)
        self.layout_suggestion_label.linkActivated.connect(self._take_layout_suggestion)
        self.mode_combo = QComboBox(self)
        self.mode_combo.addItems(MODE_VALUES)
        self.comp_text_area = QPlainTextEdit(self)
        self.comp_method_combo = QComboBox(self)
        self.comp_method_combo.addItem("Chunk search", "chunk")
        self.comp_method_combo.addItem("Letter-level search", "passage")
        self.composition_tab = QWidget(self)
        self._catalog_offered = catalog
        self._layout_suggestion = None
        self._narrowed_sources_prefix = ''
        self._run_seq = 0
        self.is_searching = False
        self.searches = []
        self.tabs = []
        self.counted = []

    def toggle_search(self):
        self.searches.append((self.mode_combo.currentIndex(), self.query_input.text()))

    def _set_active_tab(self, tab):
        self.tabs.append(tab)

    def finished_zero(self, query, mode='exact'):
        self._run_seq += 1
        offers.begin(self, self._run_seq, query, mode)

    def links(self):
        """The offers that stand now, in order (the page's buttons: tests/test_desktop_search_idle_qt.py)."""
        return list(offers.shown_targets(self._empty_offers)) if self._empty_offers else []

    def says(self, target):
        return offers.offer_text(target, self._empty_offers['query'], self._empty_offers['catalog'])


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    monkeypatch.setattr(offers, 'count_catalog',
                        lambda window, run_id, query: window.counted.append((run_id, query)))
    monkeypatch.setattr(offers, '_passage_offered', lambda: False)


def test_a_hebrew_query_offers_fuzzy_variants_advanced_then_the_counted_catalogue():
    w = _Window()
    w.finished_zero('שלום עולם')
    assert w.links() == ['fuzzy', 'variants', 'responsa']
    assert w.counted == [(1, 'שלום עולם')]
    assert w.layout_suggestion_label.isHidden()            # "Did you mean" alone is on the line
    assert w.says('responsa') == 'Advanced: ‏#שלום …'
    w._on_catalog_counted(1, 'שלום עולם', 1234)
    assert w.links() == ['fuzzy', 'variants', 'responsa', 'Catalog']
    assert w.says('Catalog') == '1,234 shelfmarks whose catalogue records mention שלום עולם'


def test_a_catalogue_that_holds_nothing_is_not_offered():
    w = _Window()
    w.finished_zero('שלום')
    w._on_catalog_counted(1, 'שלום', 0)
    assert w.links() == ['fuzzy', 'variants', 'responsa']


def test_a_latin_query_offers_the_catalogue_first():
    w = _Window()
    w.finished_zero('Saadia')
    assert w.links() == ['fuzzy', 'variants']           # the catalogue waits for its count
    w._on_catalog_counted(1, 'Saadia', 5)
    assert w.links() == ['Catalog', 'fuzzy', 'variants']


def test_no_catalogue_where_it_is_not_offered():
    w = _Window(catalog=False)
    w.finished_zero('שלום')
    assert w.links() == ['fuzzy', 'variants', 'responsa'] and w.counted == []


def test_no_offer_of_the_mode_just_run():
    w = _Window()
    w.finished_zero('שלום', mode='fuzzy')
    assert w.links() == ['variants', 'responsa']
    w = _Window()
    w.finished_zero('שלום', mode='variants')
    assert w.links() == ['fuzzy', 'responsa']


def test_a_late_count_for_another_search_is_dropped():
    w = _Window()
    w.finished_zero('שלום')
    w.finished_zero('עולם')
    w._on_catalog_counted(1, 'שלום', 9)                  # the first run's count
    assert 'Catalog' not in w.links()
    w.is_searching = True
    w._on_catalog_counted(2, 'עולם', 9)                  # a search is running
    assert 'Catalog' not in w.links()


@pytest.mark.parametrize('target, index, box', [
    ('fuzzy', 3, 'שלום עולם'),
    ('variants', 1, 'שלום עולם'),
    ('responsa', 2, '#שלום עולם'),                        # Advanced: # before the first word
])
def test_a_rerun_sets_the_mode_and_runs_the_same_query(target, index, box):
    w = _Window()
    w.finished_zero('שלום עולם')
    w.layout_suggestion_label.linkActivated.emit(f'offer:{target}')
    assert w.searches == [(index, box)]
    assert MODE_VALUES[index] == target
    assert w.layout_suggestion_label.isHidden()


def test_a_rerun_of_the_catalogue():
    w = _Window()
    w.finished_zero('Saadia')
    w._on_catalog_counted(1, 'Saadia', 5)
    w.layout_suggestion_label.linkActivated.emit('offer:Catalog')
    assert w.searches == [(MODE_VALUES.index('Catalog'), 'Saadia')]


def test_a_query_beginning_with_a_sign_character_keeps_it():
    """``=?abc`` searched ``?abc``: its Fuzzy re-run puts ``~ ?abc`` in the box, and the box's
    live handler (``_on_query_text_changed``, connected here) must not take the ``~ `` away --
    that left ``?abc``, which the search read as Variants for ``abc``."""
    w = _Window()
    w.finished_zero('?abc')
    w.layout_suggestion_label.linkActivated.emit('offer:fuzzy')
    assert w.searches == [(3, '~ ?abc')]


def test_an_offer_not_shown_or_while_searching_does_nothing():
    w = _Window()
    w.finished_zero('שלום')
    w._take_layout_suggestion('offer:Catalog')           # not counted yet: not shown
    w.is_searching = True
    w._take_layout_suggestion('offer:fuzzy')
    assert w.searches == []


def test_a_pasted_passage_fills_parallels_search_and_runs_nothing(monkeypatch):
    monkeypatch.setattr(offers, '_passage_offered', lambda: True)
    w = _Window(catalog=False)
    w.finished_zero(PASSAGE)
    assert w.links() == ['parallels', 'fuzzy', 'variants', 'responsa']
    assert w.says('parallels') == 'Search as a passage in Parallels Search'
    w.layout_suggestion_label.linkActivated.emit('offer:parallels')
    assert w.comp_text_area.toPlainText() == PASSAGE
    assert w.comp_method_combo.currentData() == 'passage'
    assert w.tabs == [w.composition_tab] and w.searches == []


def test_did_you_mean_and_the_offers_show_together():
    w = _Window()
    w.finished_zero('dcuk')
    w._show_layout_suggestion('גבול')
    assert w.layout_suggestion_label.text() == 'Did you mean <a href="layout">גבול</a>?'
    assert w.links() == ['fuzzy', 'variants'], w.links()


def test_the_hebrew_line_reads_in_hebrew(monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "he")
    w = _Window()
    w.finished_zero('שלום')
    assert [w.says(target) for target in w.links()] == ['מקורב', 'וריאנטים', 'מתקדם: ‏#שלום']
