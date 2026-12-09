# -*- coding: utf-8 -*-
"""The desktop Search tab's Gap field and its Tabular Search button beside the mode list.

The Gap field shows only in the modes whose search reads the gap
(``shared/search_engine.py::MODES_WITHOUT_GAP``) and keeps its value while hidden. The Tabular
Search button beside the mode list, the only one, shows in every mode that searches the text
(not Title, Shelfmark, Catalog or PGP Tags); clicked, it switches to Responsa and opens the
builder. PGP Tags hides row 1's other controls with its own rule
(desktop/search_row1.py::show_for_tags): leaving it ends with these. A mode's own options
row (Responsa, Catalog) sits right under row 1, above the options of every mode; and in the
builder, the first word box takes the keyboard and Enter in a word box searches.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QCheckBox, QDialog, QPushButton, QWidget  # noqa: E402

import genizah_app as app  # noqa: E402
from desktop.catalog_search import MODE_VALUES  # noqa: E402
from shared.search_engine import MODES_WITHOUT_GAP  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _shown(w):
    return not w.gap_input.isHidden(), not w.btn_query_builder.isHidden()


def _expected(index):
    mode = MODE_VALUES[index]
    # No Tabular Search in Regex either: Advanced with its Regex switch on hides the row's
    # other controls.
    return mode not in MODES_WITHOUT_GAP, mode not in {'Title', 'Shelfmark', 'Catalog', 'pgp_tags', 'Regex'}


def _choose(w, index):
    w.mode_combo.setCurrentIndex(index)
    QApplication.processEvents()


def test_each_mode_shows_the_gap_and_the_button_by_its_rule(search_tab):  # noqa: F811  (the imported fixture)
    w, _panel = search_tab
    w.gap_input.setText("3")
    seen = {}
    for index in [*range(w.mode_combo.count()), 0]:
        _choose(w, index)
        seen[MODE_VALUES[index]] = _shown(w)
        assert _shown(w) == _expected(index), (MODE_VALUES[index], seen)
    for mode in ('exact', 'responsa', 'Regex', 'Title', 'Shelfmark', 'pgp_tags'):
        assert mode in seen, (mode, seen)
    assert w.gap_input.text() == "3"            # hidden, never cleared


@pytest.mark.parametrize("path", [
    (0, 7, 4, 7, 0),        # Exact -> PGP Tags -> Regex -> PGP Tags -> Exact
    (2, 7, 0),              # Responsa -> PGP Tags -> Exact
    (0, 7, 2, 7, 5, 1),     # ... -> Responsa -> PGP Tags -> Title -> Variants
])
def test_leaving_pgp_tags_ends_with_the_new_modes_rule(search_tab, path):  # noqa: F811  (the imported fixture)
    w, _panel = search_tab
    for index in path:
        _choose(w, index)
        assert _shown(w) == _expected(index), (index, path)


class _Builder:
    """The builder, recording the mode it opened in and closing at once."""

    opened = []

    def __init__(self, parent):
        self.chk_opt_variants, self.chk_opt_ja = QCheckBox(), QCheckBox()
        self.chk_opt_flex, self.chk_opt_bidir = QCheckBox(), QCheckBox()
        _Builder.opened.append(parent.mode_combo.currentIndex())

    def exec(self):
        return QDialog.DialogCode.Rejected


def test_the_button_switches_to_responsa_and_opens_the_builder(search_tab, monkeypatch):  # noqa: F811  (the imported fixture)
    w, _panel = search_tab
    monkeypatch.setattr(app, "TabularQueryBuilderDialog", _Builder)
    monkeypatch.setattr(_Builder, "opened", [])
    _choose(w, 3)                                       # Fuzzy: the gap, the button
    assert w.btn_query_builder.isVisible()
    QTest.mouseClick(w.btn_query_builder, Qt.MouseButton.LeftButton)
    QApplication.processEvents()
    assert _Builder.opened == [w.MODE_RESPONSA]         # in Responsa when it opened
    assert w.mode_combo.currentIndex() == w.MODE_RESPONSA
    assert w.responsa_sub_row.isVisible() and w.btn_query_builder.isVisible()
    QTest.mouseClick(w.btn_query_builder, Qt.MouseButton.LeftButton)     # and again, in Responsa
    QApplication.processEvents()
    assert _Builder.opened == [w.MODE_RESPONSA, w.MODE_RESPONSA]


def test_the_responsa_row_has_no_button_of_its_own(search_tab):  # noqa: F811  (the imported fixture)
    w, panel = search_tab
    buttons = [b for b in panel.findChildren(QPushButton) if b.text() == w.btn_query_builder.text()]
    assert buttons == [w.btn_query_builder]
    assert not w.responsa_sub_row.isAncestorOf(w.btn_query_builder)


@pytest.mark.parametrize("index,row", [(2, "responsa_sub_row"), (8, "catalog_sub_row")])
def test_a_modes_own_options_sit_under_row_one_above_the_common_options(search_tab, index, row):  # noqa: F811
    w, _panel = search_tab
    if index >= w.mode_combo.count():
        pytest.skip("Catalog is not offered here")
    _choose(w, index)
    own = getattr(w, row)
    assert own.isVisible()
    y = {name: getattr(w, name).mapTo(_panel, getattr(w, name).rect().topLeft()).y()
         for name in ("search_row1_container", row, "search_row2")}
    assert y["search_row1_container"] < y[row] < y["search_row2"], y


@pytest.fixture
def builder():
    """The builder on its own, shown; closed afterwards."""
    from desktop.settings_dialogs import TabularQueryBuilderDialog
    dlg = TabularQueryBuilderDialog()
    dlg.show()
    QApplication.processEvents()
    yield dlg
    dlg.close()
    dlg.deleteLater()
    QApplication.processEvents()


def test_the_builder_opens_on_its_first_word_box(builder):
    assert builder.focusWidget() is builder._component_widgets[0]['inputs'][0]


@pytest.mark.parametrize("key", [Qt.Key.Key_Return, Qt.Key.Key_Enter])
def test_enter_in_a_word_box_of_the_builder_searches(builder, key):
    dlg = builder
    word = dlg._component_widgets[0]['inputs'][0]
    word.setText("שלום")                                # typed (QTest.keyClicks crashes on Hebrew here)
    components = len(dlg._component_widgets)
    QTest.keyClick(word, key)
    QApplication.processEvents()
    assert dlg.result() == QDialog.DialogCode.Accepted
    assert len(dlg._component_widgets) == components    # + Add Component was not pressed
    assert "שלום" in dlg.get_syntax()


class _HelpHost(QWidget):
    """The main window's stand-in: records each Help section it is asked to open."""

    def __init__(self):
        super().__init__()
        self.opened = []

    def open_help_center(self, anchor=None):
        self.opened.append(anchor)


def test_the_builders_question_mark_and_f1_open_help_at_tabular_search():
    from desktop.settings_dialogs import TabularQueryBuilderDialog
    host = _HelpHost()
    dlg = TabularQueryBuilderDialog(host)
    dlg.show()
    dlg.activateWindow()
    QTest.qWaitForWindowActive(dlg, 2000)       # F1 is the window's own key: it must be active
    try:
        assert dlg._btn_help.text() == "?" and not dlg._btn_help.autoDefault()
        QTest.mouseClick(dlg._btn_help, Qt.MouseButton.LeftButton)
        QTest.keyClick(dlg._component_widgets[0]['inputs'][0], Qt.Key.Key_F1)
        QApplication.processEvents()
        assert host.opened == ["tabular", "tabular"]
        assert dlg.isVisible() and dlg.result() == 0       # the builder stays open
    finally:
        dlg.close()
        dlg.deleteLater()
        host.deleteLater()
        QApplication.processEvents()


def test_help_has_the_builders_section_in_both_languages():
    """Help.html keeps only the reader's language (HelpDialog), so each part needs the id."""
    with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "Help.html"),
              encoding="utf-8") as f:
        text = f.read()
    for lang in ("EN", "HE"):
        part = text[text.index(f"<!-- START_LANG_{lang} -->"):text.index(f"<!-- END_LANG_{lang} -->")]
        assert part.count('id="tabular"') == 1, lang


def test_lab_mode_disables_the_button_with_the_mode_list(search_tab):  # noqa: F811  (the imported fixture)
    w, _panel = search_tab
    w.update_lab_ui_state(True)
    assert not w.btn_query_builder.isEnabled() and not w.mode_combo.isEnabled()
    w.update_lab_ui_state(False)
    assert w.btn_query_builder.isEnabled() and w.mode_combo.isEnabled()
