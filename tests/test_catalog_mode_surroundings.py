"""Around the catalogue search's modes, in both apps: what the Catalog item says it searches, the
startup tips the catalogue search and Title's Fuzzy search retire, and PGP Tags keeping the mode
list (the way back).

The one-time "New" the release announced them with ("New! Catalog (%)" and "New! Fuzzy search",
highlighted) was removed on 2026-12-12, with the website's What's New line for it.

Desktop: GenizahGUI. Website: web/components/mode_list.py (the /search page itself:
tests/render_smoke/test_search_mode_list_render_smoke.py).
"""

import ast
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from pathlib import Path

import pytest
from PyQt6.QtWidgets import QApplication, QCheckBox, QComboBox, QHBoxLayout, QLabel, QLineEdit, QWidget

import genizah_app
from desktop import option_help as doh
from desktop import startup_tips
from desktop.catalog_search import MODE_INDEX_CATALOG
from genizah_app import GenizahGUI, tr

_APP = QApplication.instance() or QApplication([])
_ROOT = Path(__file__).resolve().parent.parent
_SRC = (_ROOT / "genizah_app.py").read_text(encoding="utf-8")


@pytest.fixture
def cfg(monkeypatch):
    """config.pkl as a dict, for startup_tips and the window alike."""
    store = {}
    for module in (startup_tips, genizah_app):
        monkeypatch.setattr(module, "load_app_config", lambda: dict(store))
        monkeypatch.setattr(module, "save_app_config", store.update)
    monkeypatch.setattr(startup_tips, "_used_cache", None)
    return store


class _Host:
    """The parts of GenizahGUI these use, with the real methods."""

    for _name in ("_title_switch_clicked", "_feature_used", "_show_row1_for_tags", "_MODE_INDEX_TITLE"):
        locals()[_name] = GenizahGUI.__dict__[_name]
    del _name

    def __init__(self):
        self.search_tab = QWidget()
        self.mode_combo = QComboBox(self.search_tab)
        self.mode_combo.addItems([str(i) for i in range(MODE_INDEX_CATALOG)])
        self.mode_combo.addItem(tr("Catalog") + " (%)")
        self.catalog_sub_row = QWidget(self.search_tab)
        self.chk_catalog_near = QCheckBox(tr("Fuzzy search"), self.catalog_sub_row)


@pytest.mark.gui
def test_turning_title_fuzzy_on_retires_its_tip(cfg):
    host = _Host()
    host.mode_combo.setCurrentIndex(5)
    host._title_switch_clicked(False)                    # turned off: not used
    assert "title_fuzzy" not in startup_tips.features_used()
    host.mode_combo.setCurrentIndex(0)
    host._title_switch_clicked(True)                     # on, but not in Title
    assert "title_fuzzy" not in startup_tips.features_used()
    host.mode_combo.setCurrentIndex(5)
    host._title_switch_clicked(True)
    assert "title_fuzzy" in startup_tips.features_used()


@pytest.mark.gui
def test_pgp_tags_keeps_the_mode_list(cfg):
    """PGP Tags hid row 1 whole, the mode list with it, so it
    could not be left. Leaving shows again what it hid, and only that."""
    host = _Host()
    host.search_row1_container = QWidget()
    row = QHBoxLayout(host.search_row1_container)
    query, badge = QLineEdit(), QLabel("refine")
    for widget in (query, host.mode_combo, badge):
        row.addWidget(widget)
    badge.setVisible(False)                              # its own rule: shown in refine mode only
    host._show_row1_for_tags(True)
    host._show_row1_for_tags(True)                       # twice: still knows what it hid
    assert (query.isHidden(), host.mode_combo.isHidden(), badge.isHidden()) == (True, False, True)
    host._show_row1_for_tags(False)
    assert (query.isHidden(), host.mode_combo.isHidden(), badge.isHidden()) == (False, False, True)


@pytest.mark.gui
def test_pgp_tags_keeps_the_wrapped_mode_list_and_its_help(cfg):
    """Row 1 as the window builds it: the list inside option_help.wrap's box with its "?".
    The row holds the box, not the list, so keeping only `mode_combo` hid the box and the
    list with it. The box stays, the "?" with it; leaving shows again exactly what it hid."""
    host = _Host()
    host.search_row1_container = QWidget()
    row = QHBoxLayout(host.search_row1_container)
    query, badge = QLineEdit(), QLabel("refine")
    box = doh.wrap(host.mode_combo, 'search_tab_mode', lambda anchor=None: None)
    for widget in (query, box, badge):
        row.addWidget(widget)
    badge.setVisible(False)                              # its own rule: shown in refine mode only
    host.search_row1_container.show()
    assert row.indexOf(host.mode_combo) == -1 and box.isAncestorOf(host.mode_combo)

    def state():
        return (query.isVisible(), box.isVisible(), host.mode_combo.isVisible(),
                box.help_button.isVisible(), badge.isVisible())

    host._show_row1_for_tags(True)
    assert state() == (False, True, True, True, False)
    assert host._row1_hidden_for_tags == [query]        # exactly what it hid
    host._show_row1_for_tags(False)
    assert state() == (True, True, True, True, False)
    host.search_row1_container.hide()


# -- the desktop's call sites -------------------------------------------------------------------

def _function(name):
    tree = ast.parse(_SRC)
    return ast.unparse(next(f for f in ast.walk(tree) if isinstance(f, ast.FunctionDef) and f.name == name))


def test_the_one_time_new_is_gone_from_both_apps():
    """Removed 2026-12-12: no "New" label, highlight or spent flag is left to draw or keep."""
    from shared.genizah_translations import TRANSLATIONS
    for gone in ("_update_new_feature_marks", "_ANNOUNCE_CATALOG_MODE", "_ANNOUNCE_TITLE_FUZZY",
                 "_NEW_COMBO_STYLE", "New! Catalog", "New! Fuzzy search"):
        assert gone not in _SRC, gone
    assert "New! Catalog" not in TRANSLATIONS and "New! Fuzzy search" not in TRANSLATIONS
    assert not (_ROOT / "web" / "components" / "new_mark.py").exists()
    page = (_ROOT / "web" / "pages" / "search.py").read_text(encoding="utf-8")
    css = (_ROOT / "web" / "static" / "common.css").read_text(encoding="utf-8")
    assert "new_mark" not in page and "gs-new-highlight" not in css and "gs-new-option" not in css


def test_turning_title_fuzzy_on_is_wired_to_its_tip():
    wire = _function("_wire_tip_signals")
    assert "near.clicked.connect(self._title_switch_clicked)" in wire
    assert "near.toggled.connect" not in wire                     # the reader's click, not code


def test_a_search_retires_its_features_tip():
    start = _function("start_search")
    title = start.index("if mode == 'Title' and getattr(self, '_last_search_params', None) is not None")
    catalog = start.index("elif mode == 'Catalog':")
    assert title < start.index("self._feature_used('title_fuzzy')") < catalog
    assert catalog < start.index("self._feature_used('catalog_search')") < start.index("self.search_thread.start()")


def test_a_mode_change_keeps_the_list_in_pgp_tags():
    changed = _function("_on_search_mode_changed")
    assert "self._show_row1_for_tags(is_pgp_tags)" in changed
    assert "search_row1_container.setVisible" not in changed


def test_the_catalog_item_says_what_it_searches():
    """Its tooltip is its own line of the list's "?", as every mode's is (describe(); on real
    widgets in tests/test_option_help_gui.py)."""
    from shared import option_help as oh
    line = next(ln for ln in oh.entry('search_tab_mode').lines if ln.value == 'Catalog')
    assert line.text.startswith('The catalogue records about the manuscripts')
    assert "_oh.wrap(self.mode_combo, 'search_tab_mode', self.open_help_center)" in _SRC


def test_the_found_records_retire_their_tip():
    assert "startup_tips.mark_used('catalog_found')" in _function("_fill_browse_found")
    dialog = (_ROOT / "desktop" / "result_dialog.py").read_text(encoding="utf-8")
    fill = ast.unparse(next(f for f in ast.walk(ast.parse(dialog))
                            if isinstance(f, ast.FunctionDef) and f.name == "_fill_found_pane"))
    assert fill.index("self.text_src.setHtml(found)") < fill.index("startup_tips.mark_used('catalog_found')")


def test_the_tips_show_me_opens_the_mode():
    run = _function("_run_tip_action")
    assert "elif kind == 'catalog_mode':" in run and "self.mode_combo.setCurrentIndex(MODE_INDEX_CATALOG)" in run
    assert "elif kind == 'title_fuzzy':" in run and "self._flash_widget(self.chk_catalog_near)" in run


# -- the website (web/components/mode_list.py) ----------------------------------------------------

def test_the_website_catalog_item_tooltip_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    from web.components import mode_list
    assert TRANSLATIONS[mode_list.CATALOG_MODE_TIP] == "חיפוש במידע קטלוגי"


def test_the_option_slot_tips_the_catalog_item():
    from web.components import mode_list
    slot = mode_list.option_slot("קטלוג (%)", "חיפוש במידע קטלוגי")
    assert 'v-bind="props.itemProps"' in slot                      # Quasar's own item and behaviour
    assert "<q-tooltip v-if=\"props.opt.label === 'קטלוג (%)'\">חיפוש במידע קטלוגי</q-tooltip>" in slot
    assert ':class=' not in slot                                    # no item is highlighted
    quoted = mode_list.option_slot("a'b\"c", "<tip>")
    assert quoted.count("a\\'b&quot;c") == 1 and "&lt;tip&gt;" in quoted   # nothing closes the attribute
    assert 'q-tooltip' not in mode_list.option_slot()               # catalogue not served: no tooltip
