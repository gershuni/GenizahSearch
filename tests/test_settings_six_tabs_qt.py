# -*- coding: utf-8 -*-
"""Settings' six tabs (2026-12-08): General / Display / Search / Data / Indexes / About.

* Search is the variant search settings (the ⚙ beside the search box opened them as their own
  window): filled from the Lab settings each time Settings opens, saved only on OK.
* "Pairs at each level..." lists the pairs Basic, Extended and Maximum (or the slider) use, with
  the calculated variant frequency of each.
* Display holds the side menu's names, the transcription's size and line numbers too, which are
  also changed where they are.
* General asks again the questions answered "Do not ask again"; Data has the image cache's limit.
"""
import sys
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication, QMainWindow  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from desktop import settings_dialogs  # noqa: E402
from desktop import settings_ask_again, settings_search_tab, variant_pairs_dialog  # noqa: E402


class Main(QMainWindow):
    """The main window's side: what Settings calls."""

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *a, **k: None


class Config(dict):
    def load(self):
        return dict(self)

    def save(self, data):
        self.update(data)


@pytest.fixture
def config(monkeypatch):
    import genizah_core
    from desktop import image_cache_settings
    cfg = Config()
    for module in (genizah_core, settings_dialogs, image_cache_settings):
        monkeypatch.setattr(module, 'CURRENT_LANG', 'en')
    from desktop import result_dialog, startup_tips
    from desktop.widgets import line_number_text_edit
    for module in (settings_dialogs, genizah_core, result_dialog, line_number_text_edit, startup_tips):
        monkeypatch.setattr(module, 'load_app_config', cfg.load)
        monkeypatch.setattr(module, 'save_app_config', cfg.save)
    return cfg


@pytest.fixture
def dialog(config):
    main = Main()
    dlg = settings_dialogs.SettingsDialog(main)
    yield dlg
    dlg.hide()
    dlg.deleteLater()
    main.deleteLater()


def lab_settings(**over):
    saved = []
    values = dict(variant_min_word_len=3, variant_aggressive=True, variant_use_slider=False,
                  variant_pairs_count=70, custom_variants={'ק=א': True, 'כו=מ': True},
                  variant_max_changes_by_preset={'basic': 1, 'extended': 3, 'maximum': 2})
    values.update(over)
    settings = SimpleNamespace(**values)
    settings.save = lambda: saved.append(dict(vars(settings)))
    return settings, saved


# --- Search ----------------------------------------------------------------

def test_the_search_tab_is_off_until_there_are_settings_and_saves_nothing(dialog):
    panel = dialog._search_panel
    assert not panel.isEnabled()
    assert dialog.save_search() is False


def test_the_search_tab_shows_the_lab_settings_and_saves_them_on_ok(dialog):
    settings, saved = lab_settings()
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    panel = dialog._search_panel
    assert panel.isEnabled()
    assert panel.spin_variant_min_len.value() == 3
    assert panel.chk_variant_aggressive.isChecked()
    assert panel.spin_variant_max_changes_by_preset['extended'].value() == 3
    assert panel.txt_custom_variants.toPlainText().split('\n') == ['ק=א', 'כו=מ']
    panel.spin_variant_min_len.setValue(4)
    panel.txt_custom_variants.setPlainText('ב=פ\nnot a pair\nרי=ה')
    assert saved == []                                   # nothing until OK
    assert dialog.save_search() is True
    assert settings.variant_min_word_len == 4
    assert settings.custom_variants == {'ב=פ': True, 'רי=ה': True}
    assert len(saved) == 1


def test_cancel_saves_nothing_and_the_next_opening_shows_the_settings_again(dialog):
    settings, saved = lab_settings()
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    dialog._search_panel.spin_variant_min_len.setValue(5)
    dialog.refresh_search()                              # Cancel, then Settings opens again
    assert dialog._search_panel.spin_variant_min_len.value() == 3
    assert saved == [] and settings.variant_min_word_len == 3


def test_the_slider_row_shows_only_with_the_slider(dialog):
    settings, _saved = lab_settings(variant_use_slider=True, variant_pairs_count=120)
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    panel = dialog._search_panel
    assert panel.slider_container.isVisibleTo(panel)
    assert not panel.default_boxes['variant_level'].isVisibleTo(panel)     # the slider instead
    assert panel.slider_variant_pairs.value() == 120
    panel.rb_levels.setChecked(True)
    assert not panel.slider_container.isVisibleTo(panel)
    assert panel.default_boxes['variant_level'].isVisibleTo(panel)


def test_pairs_at_each_level_opens_the_list_for_what_the_tab_shows(dialog, monkeypatch):
    settings, _saved = lab_settings(variant_use_slider=True, variant_pairs_count=120)
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    opened = []
    monkeypatch.setattr(variant_pairs_dialog.VariantPairsDialog, 'exec',
                        lambda self: opened.append(self.sections) or 0)
    dialog._search_panel.btn_pairs.click()
    (secs,) = opened
    assert len(secs) == 1 and secs[0].slider and secs[0].last == 120
    dialog._search_panel.rb_levels.setChecked(True)
    dialog._search_panel.btn_pairs.click()
    assert [s.name for s in opened[1]] == ["Basic", "Extended", "Maximum"]


def test_the_custom_pairs_text_names_two_letters_for_one():
    from shared.genizah_translations import TRANSLATIONS
    key = 'Add character pairs for the variant search to use (e.g. {first}, {second}).'
    shown = TRANSLATIONS[key].format(first='ק=א', second='כו=מ')
    assert shown == 'הוסיפו זוגות תווים שחיפוש הווריאנטים ישתמש בהם (למשל ק=א, כו=מ).'
    assert (TRANSLATIONS['Variants:'], TRANSLATIONS['Levels'], TRANSLATIONS['Slider']) == ('וריאנטים:', 'רמות קבועות', 'סרגל בחירה')
    assert TRANSLATIONS['Variant default:'] == 'ברירת מחדל וריאנטים:'
    assert TRANSLATIONS['Advanced variant settings...'] == 'הגדרות וריאנטים מתקדמות...'
    assert TRANSLATIONS['As last used'] == 'כמו בחיפוש האחרון'
    assert settings_search_tab.parse_custom_pairs(' כו=מ \n\nא') == {'כו=מ': True}


# --- The pair list ---------------------------------------------------------

PAIRS = [('ד', 'ר', 50), ('ב', 'כ', 30), ('רי', 'ה', 15), ('ו', 'י', 5)]


def test_the_levels_are_the_search_bars_buttons():
    from pathlib import Path
    from shared.variants import VariantManager
    assert dict(variant_pairs_dialog.LEVELS) == {
        'Basic': VariantManager._MODE_PAIRS_COUNT['variants'],
        'Extended': VariantManager._MODE_PAIRS_COUNT['variants_extended'],
        'Maximum': VariantManager._MODE_PAIRS_COUNT['variants_maximum']}
    source = (Path(__file__).resolve().parents[1] / "genizah_app.py").read_text(encoding="utf-8")
    for _name, count in variant_pairs_dialog.LEVELS:
        assert f"_set_variant_preset({count})" in source


def test_sections_number_each_pair_and_count_its_share(monkeypatch):
    monkeypatch.setattr(variant_pairs_dialog, 'LEVELS', (("Basic", 1), ("Extended", 3), ("Maximum", 4)))
    basic, extended, maximum = variant_pairs_dialog.sections(False, 0, PAIRS)
    assert basic.rows == ((1, 'ד', 'ר', 50.0),) and basic.share == 50.0
    assert [r[0] for r in extended.rows] == [2, 3] and extended.first == 2 and extended.last == 3
    assert extended.share == 95.0                    # with the levels before it
    assert maximum.rows == ((4, 'ו', 'י', 5.0),) and maximum.share == 100.0
    (slider,) = variant_pairs_dialog.sections(True, 2, PAIRS)
    assert slider.slider and slider.last == 2 and slider.share == 80.0


def test_the_real_levels_cover_about_46_60_and_73_percent():
    secs = variant_pairs_dialog.sections(False, 0)
    assert [(s.first, s.last) for s in secs] == [(1, 30), (31, 70), (71, 150)]
    assert [round(s.share) for s in secs] == [46, 60, 73]
    assert secs[0].rows[0][1:3] == ('ד', 'ר')
    assert variant_pairs_dialog.share_text(secs[0].rows[0][3]) == "7.2%"
    two_for_one = [r[0] for s in secs for r in s.rows if len(r[1]) != len(r[2])]
    assert two_for_one == [59, 79, 90, 116, 141]


def test_more_opens_the_rest_of_a_level(config, monkeypatch):
    monkeypatch.setattr(variant_pairs_dialog, 'CURRENT_LANG', 'en')
    dlg = variant_pairs_dialog.VariantPairsDialog(None, use_slider=False)
    try:
        more = dlg.more_buttons[0]
        assert more.text() == "… 24 more"
        more.click()
        assert more.text() == "Show fewer"
        more.click()
        assert more.text() == "… 24 more"
        assert [b.text() for b in dlg.more_buttons] == ["… 24 more", "… 34 more", "… 74 more"]
    finally:
        dlg.deleteLater()


# --- Display ---------------------------------------------------------------

def test_display_applies_at_once_and_follows_changes_made_elsewhere(dialog, config):
    expanded = []
    dialog.main_win.side_nav = SimpleNamespace(set_expanded=expanded.append)
    dialog.chk_side_names.setChecked(False)
    assert config['side_nav_expanded'] is False and expanded == [False]
    dialog.chk_line_numbers.setChecked(False)
    assert config['show_line_numbers'] is False
    config['side_nav_expanded'] = True                   # the side menu's ☰, then Settings opens
    config['show_line_numbers'] = True                   # Browse's # Lines
    dialog.refresh_display()
    assert dialog.chk_side_names.isChecked() and dialog.chk_line_numbers.isChecked()


def test_the_transcription_size_buttons_change_the_shared_size(dialog, config):
    from desktop.result_dialog import TEXT_PT_DEFAULT, TEXT_PT_STEP, reading_text_size
    start = reading_text_size().value()
    dialog.btn_reading_larger.click()
    assert config['viewer_text_pt'] == start + TEXT_PT_STEP
    assert dialog.lbl_reading_size.text() == f"{start + TEXT_PT_STEP} pt"
    reading_text_size().set(TEXT_PT_DEFAULT)              # Browse's A- / A+ change it too
    assert dialog.lbl_reading_size.text() == f"{TEXT_PT_DEFAULT} pt"


def test_cancel_puts_back_the_defaults_of_settings_never_saved_before(dialog, config):
    from desktop.image_cache_prune import DEFAULT_MAX_MB
    from desktop.result_dialog import TEXT_PT_DEFAULT
    defaults = dict(settings_dialogs.SettingsDialog._CANCEL_DEFAULTS)
    assert defaults['viewer_text_pt'] == TEXT_PT_DEFAULT
    assert defaults['image_cache_max_mb'] == DEFAULT_MAX_MB
    dialog.refresh_config_snapshot()
    dialog.chk_side_names.setChecked(False)
    dialog._image_cache_limit.spin.setValue(2048)
    dialog._on_cancel()
    assert config['side_nav_expanded'] is True and config['image_cache_max_mb'] == DEFAULT_MAX_MB
    dialog.refresh_display()                             # the next opening (Codex, PR 295)
    assert dialog._image_cache_limit.spin.value() == DEFAULT_MAX_MB


# --- Display: the icons ----------------------------------------------------

@pytest.fixture
def drawn(monkeypatch):
    """The icons start as Modern (the default), and the style is put back after the test."""
    from desktop.widgets import icons
    monkeypatch.setattr(icons, '_style', icons.MODERN)
    return icons


def test_the_icons_switch_at_once_and_cancel_puts_them_back(dialog, config, drawn):
    icons = drawn
    combo = dialog.combo_icon_style
    assert [combo.itemText(i) for i in range(combo.count())] == ["Modern", "Classic"]
    assert combo.currentIndex() == 0
    dialog.refresh_config_snapshot()
    combo.setCurrentIndex(1)
    assert icons.style() == icons.CLASSIC and config['icon_style'] == 'classic'
    dialog._on_cancel()
    assert config['icon_style'] == 'modern'                      # never saved before: the default
    win = SimpleNamespace(_apply_nav_layout=lambda v: None, _apply_results_text_level=lambda v: None,
                          RESULTS_TEXT_KEY='results_text_level')
    settings_dialogs.restore_display(win, config.load())         # GenizahGUI.cancel_settings
    assert icons.style() == icons.MODERN


@pytest.mark.parametrize("leave", ["escape", "close button", "cancel"])
def test_esc_and_the_close_button_put_the_icons_back_as_cancel_does(dialog, config, drawn, leave):
    """Every way out but OK goes the Cancel way: the icons chosen, then Esc or the window's
    close button, are put back on screen and in the settings (they stayed, saved). Cancel
    itself (GenizahGUI.cancel_settings, which its button calls) runs once."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtTest import QTest
    icons = drawn
    win = SimpleNamespace(_apply_nav_layout=lambda v: None, _apply_results_text_level=lambda v: None,
                          RESULTS_TEXT_KEY='results_text_level')
    cancelled = []

    def cancel_settings():                                       # GenizahGUI.cancel_settings
        cancelled.append(True)
        dialog._on_cancel()
        settings_dialogs.restore_display(win, config.load())

    dialog.main_win.cancel_settings = cancel_settings
    dialog.refresh_config_snapshot()
    dialog.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
    dialog.show()
    dialog.combo_icon_style.setCurrentIndex(1)
    assert icons.style() == icons.CLASSIC and config['icon_style'] == 'classic'
    if leave == "escape":
        QTest.keyClick(dialog, Qt.Key.Key_Escape)
    elif leave == "close button":
        dialog.close()
    else:
        dialog.main_win.cancel_settings()
    assert not dialog.isVisible() and cancelled == [True]          # once, no loop
    assert icons.style() == icons.MODERN and config['icon_style'] == 'modern'


def test_after_esc_the_general_tab_shows_the_saved_settings_and_ok_keeps_them(dialog, config, drawn):
    """General's controls save as they change; Esc puts the saved settings back, and the dialog,
    built once, shows them when it opens again -- not the values Esc discarded."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtTest import QTest
    win = SimpleNamespace(_apply_nav_layout=lambda v: None, _apply_results_text_level=lambda v: None,
                          RESULTS_TEXT_KEY='results_text_level')

    def cancel_settings():                                       # GenizahGUI.cancel_settings
        dialog._on_cancel()
        settings_dialogs.restore_display(win, config.load())

    main = dialog.main_win
    main.cancel_settings = cancel_settings
    config.update({'history_limit': 30, 'restore_mode': 'always', 'notifications_enabled': True,
                   'tips_off': False})
    dialog.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
    dialog.refresh_config_snapshot()
    dialog.show()
    assert main.spin_history_limit.value() == 30 and main.combo_restore_mode.currentIndex() == 1
    main.spin_history_limit.setValue(60)
    main.combo_restore_mode.setCurrentIndex(2)
    main.chk_notifications.setChecked(False)
    dialog.chk_startup_tips.setChecked(False)
    assert (config['history_limit'], config['restore_mode'], config['tips_off']) == (60, 'never', True)
    QTest.keyClick(dialog, Qt.Key.Key_Escape)
    assert not dialog.isVisible()
    assert (config['history_limit'], config['restore_mode'], config['notifications_enabled'],
            config['tips_off']) == (30, 'always', True, False)
    dialog.refresh_config_snapshot()                             # Settings opened again
    dialog.show()
    assert main.spin_history_limit.value() == 30
    assert main.combo_restore_mode.currentIndex() == 1
    assert main.chk_notifications.isChecked() and dialog.chk_startup_tips.isChecked()
    assert config['history_limit'] == 30                         # showing them saved nothing
    main.spin_history_limit.setValue(40)
    dialog.accept()                                              # OK
    assert config['history_limit'] == 40
    dialog.refresh_config_snapshot()
    dialog.show()
    assert main.spin_history_limit.value() == 40 and config['history_limit'] == 40


def test_restoring_defaults_puts_the_drawn_icons_back(dialog, config, drawn):
    icons = drawn
    dialog.combo_icon_style.setCurrentIndex(1)
    assert dialog.reset_to_defaults(confirm=lambda: True) is True
    assert icons.style() == icons.MODERN and config['icon_style'] == 'modern'
    assert dialog.combo_icon_style.currentIndex() == 0


def test_settings_opens_on_the_icons_in_use(dialog, config, drawn, monkeypatch):
    """Cancel may have put the icons back since the dialog last showed its choice."""
    import genizah_app
    icons = drawn
    dialog.combo_icon_style.setCurrentIndex(1)                   # chosen, then put back by Cancel
    icons.set_style(icons.MODERN, save=False)
    monkeypatch.setattr(dialog, 'exec', lambda: None)
    host = SimpleNamespace(settings_dialog=dialog, nav_layout='tabs', results_text_level=0)
    genizah_app.GenizahGUI._open_settings_dialog(host)
    assert dialog.combo_icon_style.currentIndex() == 0
    icons.set_style(icons.CLASSIC, save=False)
    genizah_app.GenizahGUI._open_settings_dialog(host)
    assert dialog.combo_icon_style.currentIndex() == 1


def test_the_hebrew_for_the_icons_choice():
    from shared.genizah_translations import TRANSLATIONS
    assert TRANSLATIONS["Icons:"] == "סמלים:"
    assert [TRANSLATIONS[k] for k in ("Modern", "Classic")] == ["מודרני", "קלאסי"]
    from desktop.widgets import icons
    assert all(label in TRANSLATIONS for label in icons.STYLE_LABELS.values())


# --- General: ask again ----------------------------------------------------

def test_ask_again_clears_both_answers(dialog, config):
    from desktop import first_run_data, passage_offer
    row = dialog._ask_again
    assert not row.button.isEnabled()
    assert row.label.text().endswith(": 0")
    config.update({first_run_data.DECLINED_KEY: True, passage_offer.NEVER_KEY: 'never'})
    row.refresh()
    assert row.button.isEnabled() and row.label.text().endswith(": 2")
    assert settings_ask_again.answered(config) == [settings_ask_again.DATA_SETUP, settings_ask_again.LETTER_LEVEL]
    row.button.click()
    assert not config[first_run_data.DECLINED_KEY] and config[passage_offer.NEVER_KEY] != 'never'
    assert settings_ask_again.answered(config) == [] and not row.button.isEnabled()


def test_telemetry_is_not_among_the_questions_asked_again():
    from desktop.telemetry import TELEMETRY_NEVER_ASK_KEY
    keys = [key for _q, key, _n, _a in settings_ask_again._keys()]
    assert TELEMETRY_NEVER_ASK_KEY not in keys


# --- Data: the image cache's limit -----------------------------------------

def test_the_image_cache_limit_is_saved_as_it_changes(dialog, config):
    from desktop.image_cache_prune import MAX_MB_KEY
    spin = dialog._image_cache_limit.spin
    assert spin.value() == 1024
    spin.setValue(0)
    assert config[MAX_MB_KEY] == 0 and spin.text() == "No limit"
    spin.setValue(4096)
    assert config[MAX_MB_KEY] == 4096


def test_the_saved_limit_is_read_back_and_kept_in_range():
    from desktop.image_cache_settings import LIMIT_MAX_MB, saved_limit_mb
    assert saved_limit_mb(lambda: {'image_cache_max_mb': 512}) == 512
    assert saved_limit_mb(lambda: {'image_cache_max_mb': -5}) == 0
    assert saved_limit_mb(lambda: {'image_cache_max_mb': 10 ** 9}) == LIMIT_MAX_MB
    assert saved_limit_mb(lambda: {'image_cache_max_mb': 'x'}) == 1024


# --- Hebrew ----------------------------------------------------------------

def test_the_hebrew_tab_names(config, monkeypatch):
    import genizah_core
    for module in (genizah_core, settings_dialogs):
        monkeypatch.setattr(module, 'CURRENT_LANG', 'he')
    monkeypatch.setattr(settings_dialogs, 'tr', lambda s: genizah_core.TRANSLATIONS.get(s, s))
    main = Main()
    dlg = settings_dialogs.SettingsDialog(main)
    try:
        assert [dlg._tabs.tabText(i) for i in range(dlg._tabs.count())] == [
            "כללי", "תצוגה", "חיפוש", "נתונים", "אינדקסים", "אודות"]
    finally:
        dlg.deleteLater()
        main.deleteLater()


def test_the_advanced_window_holds_the_rest_and_its_cancel_puts_it_back(dialog, monkeypatch):
    """The tab keeps the defaults and the variants; the rest is in "Advanced variant settings..."
    (2026-12-08: the window was too tall)."""
    settings, saved = lab_settings()
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    panel = dialog._search_panel
    adv = panel.advanced_dialog
    for widget in (panel.spin_variant_min_len, panel.chk_variant_aggressive, panel.txt_custom_variants,
                   panel.btn_pairs):
        assert adv.isAncestorOf(widget) and not panel.isAncestorOf(widget)
    assert panel.isAncestorOf(panel.rb_slider) and panel.isAncestorOf(panel.btn_advanced)

    def change_then(close):
        def run():
            panel.spin_variant_min_len.setValue(5)
            close()
            return 0
        return run
    monkeypatch.setattr(adv, 'exec', change_then(adv.reject))
    panel.open_advanced()
    assert panel.spin_variant_min_len.value() == 3                       # Cancel: as it was
    monkeypatch.setattr(adv, 'exec', change_then(adv.accept))
    panel.open_advanced()
    assert panel.spin_variant_min_len.value() == 5 and saved == []       # kept, not saved yet
    dialog.save_search()                                                 # Settings' OK
    assert settings.variant_min_word_len == 5 and len(saved) == 1


# --- Parallels rows: their explanations; "Restore default settings..." ---------

def test_the_parallels_rows_explain_themselves(dialog):
    from desktop import option_help as dh
    from desktop.settings_search_tab import LAST, LAST_TOOLTIP
    from PyQt6.QtCore import Qt
    panel = dialog._search_panel
    for name, key in (('comp_method', 'search_method'), ('comp_mode', 'search_mode'),
                      ('width', 'match_width'), ('length', 'passage_length'), ('depth', 'search_depth')):
        combo = panel.default_boxes[name]
        assert combo.toolTip() == dh.lead(key), name                       # the box's tooltip
        assert getattr(combo.parentWidget(), 'help_button', None) is not None, name   # and its "?"
    width = panel.default_boxes['width']
    assert width.itemData(width.findData('widest-40'), Qt.ItemDataRole.ToolTipRole)   # each choice's
    assert width.itemData(width.findData(LAST), Qt.ItemDataRole.ToolTipRole) == LAST_TOOLTIP
    assert width.findData(LAST) == width.count() - 1                      # last, out of the way


def changed_config(config):
    from desktop import first_run_data, passage_offer
    from desktop.telemetry import TELEMETRY_ENABLED_KEY
    config.update({'nav_layout': 'side', 'results_text_level': 2, 'side_nav_expanded': False,
                   'show_line_numbers': False, 'restore_mode': 'never', 'history_limit': 50,
                   'notifications_enabled': False, 'image_cache_max_mb': 4096, 'tips_off': True,
                   'default_search_mode': 'responsa', 'default_comp_method': 'chunk',
                   first_run_data.DECLINED_KEY: True, passage_offer.NEVER_KEY: 'never',
                   TELEMETRY_ENABLED_KEY: True, 'some_other_key': 'kept'})


def test_restore_default_settings_resets_all_but_what_is_yours(dialog, config):
    from desktop import settings_ask_again
    from desktop.telemetry import TELEMETRY_ENABLED_KEY
    settings, saved = lab_settings(variant_min_word_len=4, variant_use_slider=True, variant_pairs_count=200)
    settings.order_bonus = 33.0                                       # Lab Mode's weights
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    changed_config(config)
    main = dialog.main_win                                             # General's controls show it
    for widget, setter, value in ((main.combo_restore_mode, 'setCurrentIndex', 2),
                                  (main.spin_history_limit, 'setValue', 50),
                                  (main.chk_notifications, 'setChecked', False),
                                  (dialog.chk_startup_tips, 'setChecked', False)):
        widget.blockSignals(True)
        getattr(widget, setter)(value)
        widget.blockSignals(False)
    assert dialog.reset_to_defaults(confirm=lambda: False) is False    # No: nothing
    assert config['nav_layout'] == 'side'
    assert dialog.reset_to_defaults(confirm=lambda: True) is True
    assert (config['nav_layout'], config['results_text_level'], config['side_nav_expanded'],
            config['show_line_numbers'], config['restore_mode'], config['history_limit'],
            config['notifications_enabled'], config['image_cache_max_mb']) == (
        'tabs', 0, True, True, 'ask', 20, True, 1024)
    assert config['default_search_mode'] is None and config['default_comp_method'] is None
    assert settings_ask_again.answered(config) == []
    assert config[TELEMETRY_ENABLED_KEY] is True and config['some_other_key'] == 'kept'   # yours
    panel = dialog._search_panel
    assert panel.default_boxes['search_mode'].currentData() == 'exact'
    assert panel.rb_levels.isChecked() and panel.spin_variant_min_len.value() == 2
    assert dialog._image_cache_limit.spin.value() == 1024
    assert config['tips_off'] is False
    assert (main.combo_restore_mode.currentIndex(), main.spin_history_limit.value()) == (0, 20)
    assert main.chk_notifications.isChecked() and dialog.chk_startup_tips.isChecked()
    assert saved == []                                                 # the Lab settings on OK
    dialog.save_search()
    from shared.lab_settings import LabSettings
    assert settings.order_bonus == LabSettings(load=False).order_bonus
    assert settings.variant_use_slider is False and settings.variant_min_word_len == 2
    assert settings.custom_variants == {'ק=א': True, 'כו=מ': True}      # yours: kept


def test_cancel_after_restoring_defaults_puts_everything_back(dialog, config):
    changed_config(config)
    dialog.refresh_config_snapshot()
    settings, saved = lab_settings()
    dialog.main_win.lab_engine = SimpleNamespace(settings=settings)
    dialog.refresh_search()
    dialog.reset_to_defaults(confirm=lambda: True)
    dialog._on_cancel()                                                # Cancel
    assert config['nav_layout'] == 'side' and config['default_search_mode'] == 'responsa'
    assert config['history_limit'] == 50 and saved == []
