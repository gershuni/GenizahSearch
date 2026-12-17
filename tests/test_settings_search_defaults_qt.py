# -*- coding: utf-8 -*-
"""Settings, Search, Defaults (2026-12-08): the modes a session opens with when the last
one is not restored. A restored session wins; New keeps the mode in use; a default never set
changes nothing (the method and the letter-level options keep following the last session)."""
import inspect
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication, QComboBox, QMainWindow  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from desktop import settings_dialogs, settings_search_tab as sst  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


# --- start_defaults ----------------------------------------------------------

def test_nothing_set_is_no_default_but_the_genizah():
    """The scope is the one default applied while it is not set: a session not restored opens on
    the Genizah, not on the scope the last one was left on (\"As last used\" keeps that)."""
    assert sst.start_defaults({}) == {'scope': 'genizah'}
    assert sst.start_defaults({'default_comp_method': 'last', 'default_passage_width': 'last'}) == {
        'scope': 'genizah'}
    assert sst.start_defaults({'default_corpus_scope': 'last'}) == {}
    assert sst.start_defaults({'default_corpus_scope': 'nonsense'}) == {'scope': 'genizah'}
    assert sst.start_defaults({'default_corpus_scope': 'all'}) == {'scope': 'all'}


def test_each_set_default_is_read():
    cfg = {'default_corpus_scope': 'local', 'default_search_mode': 'responsa', 'default_variant_level': 150,
           'default_comp_method': 'chunk', 'default_comp_mode': 'fuzzy',
           'default_passage_width': 'wide-40', 'default_passage_length': 'short',
           'default_passage_depth': 'deep'}
    assert sst.start_defaults(cfg) == {'scope': 'local', 'search_mode': 2, 'variant_level': 150,
                                       'comp_method': 'chunk',
                                       'comp_mode': 2, 'width': 'wide-40', 'length': 'short',
                                       'depth': 'deep'}


def test_catalog_only_when_installed_and_a_bad_value_is_ignored():
    genizah = {'scope': 'genizah'}
    assert sst.start_defaults({'default_search_mode': 'catalog'}) == genizah
    assert sst.start_defaults({'default_search_mode': 'catalog'}, catalog=True) == {
        **genizah, 'search_mode': 8}
    assert sst.start_defaults({'default_search_mode': 'nonsense', 'default_variant_level': 99}) == genizah


def test_fuzzy_is_a_variant_default_and_a_mode_saved_before_still_reads():
    """Fuzzy is Variants' choice since 12.0: the variant default offers it, the mode box not;
    a start mode of Fuzzy saved before still opens Fuzzy (the list's hidden row)."""
    from desktop.catalog_search import MODE_INDEX_FUZZY
    assert 'fuzzy' not in [k for k, _ in sst.SEARCH_MODES]
    assert [k for k, _ in sst.VARIANT_DEFAULTS] == [30, 70, 150, 'fuzzy']
    assert sst.start_defaults({'default_variant_level': 'fuzzy'}) == {
        'scope': 'genizah', 'variant_level': 'fuzzy'}
    assert sst.start_defaults({'default_search_mode': 'fuzzy', 'default_variant_level': 70}) == {
        'scope': 'genizah', 'search_mode': MODE_INDEX_FUZZY, 'variant_level': 70}


def test_basic_is_the_level_no_one_chose():
    assert sst.DEFAULT_KEYS['variant_level'] == ('default_variant_level', 30)


def test_the_lists_are_the_windows_own():
    """The modes, levels and options in the order and words of the boxes they set."""
    source = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    # Regex's row reads REGEX_CHOICE (hidden from the list; this box offers it under that name).
    # Fuzzy's row (hidden too) is chosen beside the levels: the variant default offers it.
    labels = {k: 'tr(REGEX_CHOICE)' if k == 'regex' else f'tr("{label}")'
              for k, label in sst.SEARCH_MODES}
    labels['fuzzy'] = 'tr(FUZZY_CHOICE)'
    from desktop.catalog_search import MODE_VALUES
    modes = ", ".join(labels[v.lower()] for v in MODE_VALUES[:-1])
    assert f"self.mode_combo.addItems([{modes}])" in source
    assert all(sst.SEARCH_MODE_INDEX[k] == [v.lower() for v in MODE_VALUES].index(k)
               for k, _ in sst.SEARCH_MODES)
    assert 'self.mode_combo.addItem(tr("Catalog") + " (%)")' in source
    from desktop.catalog_search import MODE_INDEX_CATALOG
    assert sst.SEARCH_MODE_INDEX['catalog'] == MODE_INDEX_CATALOG
    comp = ", ".join(f'tr("{label}")' for _k, label in sst.COMP_MODES)
    assert f"self.comp_mode_combo = QComboBox(); self.comp_mode_combo.addItems([{comp}])" in source
    for _axis, _label, items in sst.PASSAGE_AXES:
        for value, label in items:
            assert f"('{value}', tr(\"{label}\"))" in source, (value, label)
    for count, _name in sst.VARIANT_LEVELS:
        assert f"_set_variant_preset({count})" in source


# --- The Search tab's boxes --------------------------------------------------

class Main(QMainWindow):
    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *a, **k: None


@pytest.fixture
def dialog(monkeypatch):
    yield from _dialog(monkeypatch, 'en')


def _dialog(monkeypatch, lang):
    import genizah_core
    from desktop import image_cache_settings
    cfg = {}
    for module in (genizah_core, settings_dialogs, image_cache_settings):
        monkeypatch.setattr(module, 'CURRENT_LANG', lang)
    monkeypatch.setattr(settings_dialogs, 'load_app_config', lambda: dict(cfg))
    monkeypatch.setattr(settings_dialogs, 'save_app_config', cfg.update)
    main = Main()
    saved = []
    main.lab_engine = SimpleNamespace(settings=SimpleNamespace(save=lambda: saved.append(1)))
    dlg = settings_dialogs.SettingsDialog(main)
    dlg.config = cfg
    yield dlg
    dlg.deleteLater()
    main.deleteLater()


def boxes(dlg):
    return dlg._search_panel.default_boxes


def test_unset_defaults_show_todays_behaviour_and_ok_writes_none(dialog):
    dialog.refresh_search()
    shown = {name: box.currentData() for name, box in boxes(dialog).items()}
    assert shown == {'scope': 'genizah', 'search_mode': 'exact', 'variant_level': 30, 'comp_method': 'last',
                     'comp_mode': 'exact', 'width': 'last', 'length': 'last', 'depth': 'last'}
    assert boxes(dialog)['comp_method'].currentText() == "As last used"
    dialog.save_search()                                   # OK, nothing touched
    assert not any(key.startswith('default_') for key in dialog.config)


def test_ok_writes_what_changed_and_cancel_nothing(dialog):
    dialog.refresh_search()
    box = boxes(dialog)['search_mode']
    box.setCurrentIndex(box.findData('variants'))
    assert 'default_search_mode' not in dialog.config        # nothing before OK
    dialog.refresh_search()                                  # Cancel, then Settings opens again
    assert boxes(dialog)['search_mode'].currentData() == 'exact'
    box.setCurrentIndex(box.findData('variants'))
    method = boxes(dialog)['comp_method']
    method.setCurrentIndex(method.findData('chunk'))
    dialog.save_search()                                     # OK
    assert dialog.config == {'default_search_mode': 'variants', 'default_comp_method': 'chunk'}
    dialog.refresh_search()                                  # the next opening shows them
    assert boxes(dialog)['search_mode'].currentData() == 'variants'
    method.setCurrentIndex(method.findData('last'))          # back to the last session's
    dialog.save_search()
    assert dialog.config['default_comp_method'] == 'last'
    assert 'comp_method' not in sst.start_defaults(dialog.config)


def test_a_level_saved_before_is_kept_and_restore_gives_basic(dialog):
    """Extended saved in Settings stays Extended (it is the stored value, not the new default);
    Restore default settings gives Basic."""
    dialog.config.update({'default_variant_level': 70})
    dialog.refresh_search()
    level = boxes(dialog)['variant_level']
    assert level.currentData() == 70
    dialog.save_search()
    assert dialog.config['default_variant_level'] == 70
    assert sst.start_defaults(dialog.config) == {'scope': 'genizah', 'variant_level': 70}
    panel = dialog._search_panel
    panel.reset_to_defaults({})
    assert level.currentData() == 30 and not panel.chk_default_fuzzy.isChecked()


def test_fuzzy_as_the_variant_default(dialog):
    """The Fuzzy box beside the slider and the level box's Fuzzy are one choice; unticked, the
    level chosen before comes back."""
    dialog.refresh_search()
    panel = dialog._search_panel
    level = boxes(dialog)['variant_level']
    level.setCurrentIndex(level.findData(150))
    panel.chk_default_fuzzy.setChecked(True)
    assert level.currentData() == 'fuzzy'
    panel.chk_default_fuzzy.setChecked(False)
    assert level.currentData() == 150
    level.setCurrentIndex(level.findData('fuzzy'))
    assert panel.chk_default_fuzzy.isChecked()
    dialog.save_search()
    assert dialog.config['default_variant_level'] == 'fuzzy'


def test_a_fuzzy_start_mode_saved_before_shows_as_variants_with_fuzzy(dialog):
    dialog.config.update({'default_search_mode': 'fuzzy'})
    dialog.refresh_search()
    assert boxes(dialog)['search_mode'].currentData() == 'variants'
    assert boxes(dialog)['variant_level'].currentData() == 'fuzzy'
    dialog.save_search()                                   # OK writes it the new way
    assert dialog.config['default_search_mode'] == 'variants'
    assert dialog.config['default_variant_level'] == 'fuzzy'


# --- Applied when the last session is not restored ---------------------------

def window():
    import genizah_app
    host = MagicMock()
    host._catalog_offered = False
    host.mode_combo = QComboBox()
    from desktop.catalog_search import MODE_VALUES
    host.mode_combo.addItems(list(MODE_VALUES[:-1]))     # the rows, in the window's order
    host.comp_mode_combo = QComboBox()
    host.comp_mode_combo.addItems([label for _k, label in sst.COMP_MODES])
    for axis, _label, items in sst.PASSAGE_AXES:
        combo = QComboBox()
        for value, label in items:
            combo.addItem(label, value)
        setattr(host, 'comp_passage_%s_combo' % axis, combo)
    host.comp_method_combo = QComboBox()
    host.comp_method_combo.addItem("Chunk", 'chunk')
    host.comp_method_combo.addItem("Letter-level", 'passage')
    host.comp_method_combo.setCurrentIndex(1)
    host.lab_engine = SimpleNamespace(settings=SimpleNamespace(variant_use_slider=False))
    host._comp_method_deferred = 'passage'
    for name in ('corpus_scope_combo', 'comp_corpus_scope_combo'):
        combo = QComboBox()
        for value, label in sst.SCOPES:
            combo.addItem(label, value)
        combo.setCurrentIndex(combo.findData('all'))     # where the last session left it
        setattr(host, name, combo)
    host._apply_start_defaults = genizah_app.GenizahGUI._apply_start_defaults.__get__(host)
    return host


def scopes(host):
    return host.corpus_scope_combo.currentData(), host.comp_corpus_scope_combo.currentData()


def test_the_defaults_set_the_window():
    host = window()
    host._apply_start_defaults({'default_search_mode': 'responsa', 'default_variant_level': 150,
                                'default_comp_mode': 'variants', 'default_comp_method': 'chunk',
                                'default_passage_depth': 'deepest'})
    assert host.mode_combo.currentIndex() == 2
    host._set_variant_preset.assert_called_once_with(150)
    assert host.comp_mode_combo.currentIndex() == 1
    assert host.comp_method_combo.currentData() == 'chunk'
    assert host._comp_method_deferred is None and host._comp_method_user_choice_seen is True
    assert host.comp_passage_depth_combo.currentData() == 'deepest'
    assert host.comp_passage_width_combo.currentIndex() == 0      # not set: untouched
    assert scopes(host) == ('genizah', 'genizah')                 # not set: the Genizah


@pytest.mark.parametrize("value, expected", [(None, ('genizah', 'genizah')),
                                             ('genizah', ('genizah', 'genizah')),
                                             ('local', ('local', 'local')),
                                             ('last', ('all', 'all')),
                                             ('nonsense', ('genizah', 'genizah'))])
def test_both_tabs_open_on_the_default_scope(value, expected):
    """Both search tabs' scope, the Genizah until another is chosen; As last used leaves the one
    the last session was left on."""
    host = window()
    host._apply_start_defaults({} if value is None else {'default_corpus_scope': value})
    assert scopes(host) == expected


def test_the_scopes_are_the_windows_own():
    """Both search tabs' boxes and Settings read the scope rows from one list
    (desktop/search_scope.py::SCOPE_LABELS), so all three name each row alike; the window
    spells none of them out."""
    from desktop.search_scope import SCOPE_LABELS, scope_rows
    assert sst.SCOPES == tuple(scope_rows('en'))
    source = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    for name in ('corpus_scope_combo', 'comp_corpus_scope_combo'):
        assert (f"for _value, _label in scope_rows(CURRENT_LANG):\n"
                f"            self.{name}.addItem(_label, _value)") in source, name
    for _value, en, he in SCOPE_LABELS:
        assert f'.addItem("{en}"' not in source and f'.addItem("{he}"' not in source
    for old in ("Local", "מקומי", "גניזה", "ALL", "הכול"):
        assert f'.addItem("{old}"' not in source, old


def test_each_scope_row_says_where_it_searches():
    """Each row names where it searches: the Genizah, My Library, or both, alike in both languages
    ("גניזה / מקומי / בגניזה ובספרייה שלי" did not read as one list)."""
    from desktop.search_scope import scope_rows
    assert scope_rows('he') == [('genizah', "בגניזה"), ('local', "בספרייה שלי"),
                                ('all', "בגניזה ובספרייה שלי")]
    assert scope_rows('en') == [('genizah', "Genizah"), ('local', "My Library"),
                                ('all', "Genizah and My Library")]


@pytest.mark.parametrize("lang, rows", [
    ('en', ["Genizah", "My Library", "Genizah and My Library", "As last used"]),
    ('he', ["בגניזה", "בספרייה שלי", "בגניזה ובספרייה שלי", "כמו בחיפוש האחרון"]),
])
def test_the_settings_scope_box_reads_as_the_search_tabs(monkeypatch, lang, rows):
    """Settings › Search › Defaults lists the scope rows in the interface language, as the
    search tabs' boxes do, then "As last used"."""
    dialogs = _dialog(monkeypatch, lang)
    dlg = next(dialogs)
    try:
        box = boxes(dlg)['scope']
        assert [box.itemText(i) for i in range(box.count())] == rows
        assert [box.itemData(i) for i in range(box.count())] == ['genizah', 'local', 'all', 'last']
    finally:
        next(dialogs, None)                     # the fixture's own clean-up


def test_nothing_set_leaves_the_window_as_it_is_but_the_scope():
    host = window()
    host._apply_start_defaults({})
    assert host.mode_combo.currentIndex() == 0 and host.comp_method_combo.currentData() == 'passage'
    assert host._comp_method_deferred == 'passage'
    host._set_variant_preset.assert_not_called()
    assert scopes(host) == ('genizah', 'genizah')


def test_the_variant_level_waits_for_the_slider():
    host = window()
    host.lab_engine.settings.variant_use_slider = True
    host._apply_start_defaults({'default_variant_level': 30})
    host._set_variant_preset.assert_not_called()


@pytest.mark.parametrize("restore_mode, state", [("never", {'regular_search': {'results': [1]}}),
                                                 ("always", None),
                                                 ("always", {'regular_search': {}})])
def test_restore_applies_the_defaults_only_when_nothing_is_replayed(monkeypatch, restore_mode, state):
    import genizah_app
    from shared import session_persistence
    monkeypatch.setattr(session_persistence, 'load_session_state', lambda: state)
    monkeypatch.setattr(genizah_app, 'load_app_config', lambda: {'restore_mode': restore_mode})
    host = MagicMock()
    genizah_app.GenizahGUI._restore_session(host)
    host._apply_start_defaults.assert_called_once()


def test_new_keeps_the_mode():
    import genizah_app
    for name in ('_reset_search', '_reset_composition'):
        body = inspect.getsource(getattr(genizah_app.GenizahGUI, name))
        assert "mode_combo.setCurrentIndex(0)" not in body, name


def test_a_replayed_session_wins_over_the_defaults(monkeypatch):
    import genizah_app
    from shared import session_persistence
    monkeypatch.setattr(session_persistence, 'load_session_state',
                        lambda: {'regular_search': {'results': [{'sys_id': '990001'}]}})
    monkeypatch.setattr(genizah_app, 'load_app_config', lambda: {'restore_mode': 'always'})
    host = MagicMock()
    genizah_app.GenizahGUI._restore_session(host)
    host._apply_start_defaults.assert_not_called()
