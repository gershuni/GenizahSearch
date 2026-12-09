# -*- coding: utf-8 -*-
"""The desktop's Fuzzy inside Variants, and Basic as the level a session opens with.

The mode list keeps the Fuzzy row (``MODE_INDEX_FUZZY``, the engine mode 'fuzzy'), hidden from its
popup and passed by the arrow keys, so that a saved index, the history, Settings' start mode and
the sign ~ still choose it; the list then reads FUZZY_CHOICE. Beside the list, once Variants is
chosen: the three levels, the × box, a gap, ~ Fuzzy and the row's "?". The × box and the count are
the levels' own. Under Variants in the list, a smaller line; above Title, a divider.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QSlider, QStyleOptionViewItem  # noqa: E402

from desktop.catalog_search import (  # noqa: E402
    CAPTION_ROLE, DIVIDER_ROLE, MODE_INDEX_FUZZY, MODE_INDEX_RESPONSA, MODE_INDEX_TITLE,
    MODE_INDEX_VARIANTS, MODE_VALUES,
)
from desktop.settings_search_tab import DEFAULT_KEYS, apply_start_defaults  # noqa: E402
from desktop.variant_choice import DEFAULT_LEVEL  # noqa: E402
from genizah_core import tr  # noqa: E402
from shared import option_help as oh  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_LEVELS = (('btn_variant_basic', 30), ('btn_variant_extended', 70), ('btn_variant_maximum', 150))


def _choose(w, index):
    w.mode_combo.setCurrentIndex(index)
    QApplication.processEvents()


def _state(w):
    """What the variant row shows: whether it is shown, the level checked, Fuzzy, the × box."""
    checked = [pairs for name, pairs in _LEVELS if getattr(w, name).isChecked()]
    return {
        'row': not w.variant_controls_container.isHidden(),
        'level': checked[0] if len(checked) == 1 else (None if not checked else checked),
        'fuzzy': w.fuzzy_choice.button.isChecked(),
        'changes': not w.spin_max_changes.isHidden(),
        'count': not w.variant_count_label.isHidden(),
    }


def test_the_list_keeps_a_hidden_row_for_fuzzy(search_tab):  # noqa: F811  (the imported fixture)
    w, _panel = search_tab
    combo = w.mode_combo
    row = combo._row(MODE_INDEX_FUZZY)
    assert combo.view().isRowHidden(row)
    assert not combo.model().item(row).isEnabled()
    assert combo.itemData(MODE_INDEX_FUZZY) == MODE_VALUES[MODE_INDEX_FUZZY] == 'fuzzy'
    assert combo.itemText(MODE_INDEX_FUZZY) == tr(oh.FUZZY_CHOICE)
    # The arrow keys pass Fuzzy and Regex by, both ways: Advanced, then Title.
    _choose(w, MODE_INDEX_RESPONSA)
    combo.setFocus()
    QTest.keyClick(combo, Qt.Key.Key_Down)
    assert combo.currentIndex() == MODE_INDEX_TITLE
    QTest.keyClick(combo, Qt.Key.Key_Up)
    assert combo.currentIndex() == MODE_INDEX_RESPONSA


def test_the_list_says_variants_includes_fuzzy_and_divides_before_title(search_tab):  # noqa: F811
    w, _panel = search_tab
    combo = w.mode_combo
    assert combo.itemData(MODE_INDEX_VARIANTS, CAPTION_ROLE) == oh.variants_caption(tr)
    assert oh.variants_caption(lambda s: s) == 'Includes Fuzzy (~)'
    assert [i for i in range(len(MODE_VALUES)) if combo.itemData(i, DIVIDER_ROLE)] == [MODE_INDEX_TITLE]
    # The divider's strip makes Title's row taller than Shelfmark's, by the strip.
    delegate, model = combo.itemDelegate(), combo.model()
    option = QStyleOptionViewItem()
    option.font = combo.view().font()
    title = delegate.sizeHint(option, model.index(combo._row(MODE_INDEX_TITLE), 0))
    shelfmark = delegate.sizeHint(option, model.index(combo._row(6), 0))
    assert title.height() == shelfmark.height() + delegate.DIVIDER


def test_a_session_opens_at_basic(search_tab):  # noqa: F811
    w, _panel = search_tab
    assert DEFAULT_LEVEL == 30 and DEFAULT_KEYS['variant_level'] == ('default_variant_level', 30)
    assert w._current_variant_preset == 30 and w._get_current_variant_pairs_count() == 30
    _choose(w, MODE_INDEX_VARIANTS)
    assert _state(w) == {'row': True, 'level': 30, 'fuzzy': False, 'changes': True, 'count': True}


def test_a_level_chosen_before_keeps_winning(search_tab):  # noqa: F811
    """Settings' Extended, a restored session's and a history item's: Extended, its button
    checked (the session and the history set the level without its button until 12.0)."""
    w, _panel = search_tab
    _choose(w, MODE_INDEX_VARIANTS)
    apply_start_defaults(w, {'default_variant_level': 70})
    QApplication.processEvents()
    assert w._get_current_variant_pairs_count() == 70 and _state(w)['level'] == 70
    w._set_variant_preset(30)
    # A restored session and a history item restore through _set_variant_preset (the
    # source holds no other assignment of the level).
    import inspect

    import genizah_app
    src = inspect.getsource(genizah_app)
    assert "self._set_variant_preset(reg['variant_preset'])" in src
    assert "self._set_variant_preset(params['variant_preset'])" in src
    assert src.count('self._current_variant_preset = ') == 2   # the default, and _set_variant_preset
    w._set_variant_preset(70)
    QApplication.processEvents()
    assert w._get_current_variant_pairs_count() == 70 and _state(w)['level'] == 70


def test_choosing_fuzzy_beside_the_levels(search_tab):  # noqa: F811
    w, _panel = search_tab
    _choose(w, MODE_INDEX_VARIANTS)
    w.fuzzy_choice.button.click()
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY
    assert w.mode_combo.currentText() == tr(oh.FUZZY_CHOICE)
    assert _state(w) == {'row': True, 'level': None, 'fuzzy': True, 'changes': False, 'count': False}
    assert w.fuzzy_choice.help.current() == 'fuzzy'
    # A second click keeps it chosen.
    w.fuzzy_choice.button.click()
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY and _state(w)['fuzzy']
    # A level chosen: Variants at that level.
    w.btn_variant_maximum.click()
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_VARIANTS
    assert _state(w) == {'row': True, 'level': 150, 'fuzzy': False, 'changes': True, 'count': True}
    assert w.fuzzy_choice.help.current() == 'maximum'


def test_the_slider_moved_leaves_fuzzy(search_tab):  # noqa: F811
    w, _panel = search_tab
    _choose(w, MODE_INDEX_FUZZY)
    w.variant_slider.triggerAction(QSlider.SliderAction.SliderSingleStepAdd)
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_VARIANTS


def test_fuzzy_chosen_another_way_chooses_it_beside_the_levels(search_tab):  # noqa: F811
    """A history item or a session (an index), the sign ~ typed, Settings' start mode saved
    before 12.0."""
    w, _panel = search_tab
    _choose(w, MODE_INDEX_FUZZY)
    assert _state(w)['fuzzy'] and _state(w)['row']
    _choose(w, 0)
    assert not _state(w)['row']
    w.query_input.setText("~ ")
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY and _state(w)['fuzzy']
    w.query_input.clear()
    _choose(w, 0)
    apply_start_defaults(w, {'default_search_mode': 'fuzzy'})
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY and _state(w)['fuzzy']


def test_an_empty_search_offer_chooses_fuzzy_beside_the_levels(search_tab):  # noqa: F811
    """An empty search's Fuzzy offer (desktop/empty_search_offers.py::set_target) chooses the
    hidden Fuzzy row, so the row shows Variants with Fuzzy chosen; its Variants offer, a level."""
    from desktop.empty_search_offers import set_target
    w, _panel = search_tab
    _choose(w, 0)
    set_target(w, 'fuzzy')
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY
    assert _state(w)['row'] and _state(w)['fuzzy'] and not _state(w)['changes']
    set_target(w, 'variants')
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_VARIANTS
    assert _state(w)['row'] and not _state(w)['fuzzy'] and _state(w)['level'] is not None


def test_a_fuzzy_variant_default_opens_variants_with_fuzzy(search_tab):  # noqa: F811
    w, _panel = search_tab
    _choose(w, 0)
    apply_start_defaults(w, {'default_search_mode': 'variants', 'default_variant_level': 'fuzzy'})
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY
    assert w._get_current_variant_pairs_count() == 30, 'the level stays the default'
    # Later, Variants chosen in the list opens with Fuzzy too.
    _choose(w, 0)
    w.mode_combo.setCurrentIndex(MODE_INDEX_VARIANTS)
    w.mode_combo.activated.emit(w.mode_combo._row(MODE_INDEX_VARIANTS))
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_FUZZY


def test_without_a_fuzzy_default_variants_in_the_list_opens_the_level(search_tab):  # noqa: F811
    w, _panel = search_tab
    _choose(w, MODE_INDEX_FUZZY)
    _choose(w, 0)
    w.mode_combo.setCurrentIndex(MODE_INDEX_VARIANTS)
    w.mode_combo.activated.emit(w.mode_combo._row(MODE_INDEX_VARIANTS))
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_VARIANTS and _state(w)['level'] == 30
