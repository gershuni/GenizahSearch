# -*- coding: utf-8 -*-
"""Settings, Search (2026-12-08): the defaults a session opens with, the variants, and
"Advanced variant settings...", a window with the rest of what the ⚙ beside the search box opened
as its own Search Settings window until then.

* **Defaults**: the Search mode, the Parallels Search method, chunk search's mode and the
  letter-level options a session opens with when the last one is not restored (Restore State
  "Never", "Ask" answered No, or nothing to restore). A restored session wins; New keeps the mode
  in use. Each is kept in config.pkl (:data:`DEFAULT_KEYS`) only once it is changed here, on OK:
  one never set changes nothing, so the method and the options keep following the last session
  ("As last used"). :func:`start_defaults` reads them and :func:`apply_start_defaults` puts them
  on the main window.
* **Which texts to search** (2026-12-17), both search tabs' scope: the one default applied while
  never set (:data:`APPLIED_UNSET`). A session not restored opens on the Genizah, not on the
  scope of the last one; "As last used" keeps that.
* **Variants**: the level buttons or the slider, and the default of the one chosen: a level
  (``default_variant_level``, as above; Basic until one is set, the desktop's Extended until 12.0)
  or the slider's number of pairs (the Lab settings'), or Fuzzy (a choice beside the slider): a
  session then opens Variants with Fuzzy chosen (desktop/variant_choice.py). Fuzzy is not in the
  Search mode box: a ``default_search_mode`` of 'fuzzy', saved before 12.0, still opens Variants
  with Fuzzy chosen, and the boxes show it so.
* **Advanced variant settings...**: short words, changes per word, aggressive mode, "Pairs at each
  level..." (desktop/variant_pairs_dialog.py), custom pairs and "Advanced Scoring..." (Lab Mode's
  weights). Its OK keeps the changes for the Settings window's OK; its Cancel puts them back.

The variant settings are the Lab settings (``shared/lab_settings.py``, ``Config.LAB_CONFIG_FILE``,
not config.pkl): :meth:`SearchSettingsPanel.load` fills the controls from them each time Settings
opens and :meth:`SearchSettingsPanel.save` writes them back on OK; Cancel writes nothing. Until
:meth:`load` has run (the window is built before the Lab settings are read) the tab is off.
"""
from __future__ import annotations

from typing import Callable, Optional

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QCheckBox, QGridLayout, QHBoxLayout, QLabel, QPushButton, QSlider, QSpinBox, QTextEdit,
    QVBoxLayout, QWidget,
)

from desktop.catalog_search import MODE_VALUES
from desktop.search_scope import scope_rows
from genizah_core import tr
from shared.option_help import REGEX_CHOICE

_LEVELS = (('basic', 'Basic'), ('extended', 'Extended'), ('maximum', 'Maximum'))

# The Search tab's modes, in the order of its mode box (genizah_app ``mode_combo``; Catalog is last
# and there only when the catalogue is installed). Its list hides Regex, the Advanced mode's Regex
# choice (desktop/regex_switch.py); this box offers it, under the name the list shows for it. Fuzzy
# is Variants' choice: the variant default offers it (VARIANT_DEFAULTS).
SEARCH_MODES = (('exact', "Exact (=)"), ('variants', "Variants (?)"), ('responsa', "Advanced (&)"),
                ('regex', REGEX_CHOICE), ('title', "Title ($)"),
                ('shelfmark', "Shelfmark (#)"), ('pgp_tags', "PGP Tags"), ('catalog', "Catalog"))
# Each start mode's index in the Search tab's mode box (MODE_VALUES' order), 'fuzzy' too: a default
# saved before 12.0.
SEARCH_MODE_INDEX = {value.lower(): index for index, value in enumerate(MODE_VALUES)}
VARIANT_LEVELS = ((30, 'Basic'), (70, 'Extended'), (150, 'Maximum'))
VARIANT_DEFAULTS = VARIANT_LEVELS + (('fuzzy', 'Fuzzy'),)   # the variant default's box
COMP_METHODS = (('passage', "Letter-level search when its index is installed"),
                ('chunk', "Chunk search (slower)"))
COMP_MODES = (('exact', "Exact"), ('variants', "Variants"), ('fuzzy', "Fuzzy"))   # comp_mode_combo's order
# The letter-level options, as Parallels Search lists them (genizah_app ``comp_passage_*_combo``).
PASSAGE_AXES = (
    ('width', "Match width", (('standard-40', "Narrow (near-exact)"), ('wide-40', "Medium width"),
                              ('wider-40', "Wide width"), ('widest-40', "Very wide"),
                              ('max-40', "Maximal (may add noise)"))),
    ('length', "Passage length", (('normal', "Normal passages"), ('short', "Also short passages"),
                                  ('very_short', "Also very short passages"), ('long', "Only long passages"))),
    ('depth', "Search depth", (('normal', "Normal (fast)"), ('deep', "Deep (slower, more witnesses)"),
                               ('deepest', "Deepest (slowest, most)"))),
)
# The method and the letter-level options follow the last session today (they are kept even when
# it is not restored): their boxes start with this, which sets nothing.
LAST = 'last'
LAST_TEXT = "As last used"
LAST_TOOLTIP = "What was chosen the last time Parallels Search was used."
# The explanation of each letter-level option (shared/option_help.py), as Parallels Search uses it.
HELP_KEYS = {'width': 'match_width', 'length': 'passage_length', 'depth': 'search_depth'}
FOLLOWS_LAST = ('scope', 'comp_method', 'width', 'length', 'depth')
# The scope both search tabs open with, as their boxes list it (genizah_app ``corpus_scope_combo``
# and ``comp_corpus_scope_combo``). The scope is kept even when the last session is not restored,
# so one left on Genizah and My Library followed its user into every session, and letter-level
# search then asked for a My Library index: while not set, the default is applied, the Genizah.
SCOPES = tuple(scope_rows('en'))     # the box shows them in the interface language (_build_defaults)
APPLIED_UNSET = ('scope',)

# The config.pkl key of each default, and the value today's behaviour amounts to (what the boxes
# show while it is not set).
DEFAULT_KEYS = {
    'scope': ('default_corpus_scope', 'genizah'),
    'search_mode': ('default_search_mode', 'exact'),
    'variant_level': ('default_variant_level', 30),   # Basic (Extended until 12.0)
    'comp_method': ('default_comp_method', LAST),
    'comp_mode': ('default_comp_mode', 'exact'),
    'width': ('default_passage_width', LAST),
    'length': ('default_passage_length', LAST),
    'depth': ('default_passage_depth', LAST),
}


def _choices(name):
    if name in FOLLOWS_LAST:
        return [LAST] + _own_choices(name)
    return _own_choices(name)


def _own_choices(name):
    if name == 'scope':
        return [k for k, _ in SCOPES]
    if name == 'search_mode':
        return list(SEARCH_MODE_INDEX)
    if name == 'variant_level':
        return [k for k, _ in VARIANT_DEFAULTS]
    if name == 'comp_method':
        return [k for k, _ in COMP_METHODS]
    if name == 'comp_mode':
        return [k for k, _ in COMP_MODES]
    return [k for k, _ in dict((a, v) for a, _l, v in PASSAGE_AXES)[name]]


def start_defaults(config: dict, *, catalog: bool = False) -> dict:
    """The defaults set in Settings, by name, each only when it is set and valid (the scope also
    when it is not: :data:`APPLIED_UNSET`): ``search_mode`` as the mode box's index (Catalog only
    when ``catalog``), ``comp_mode`` as its box's index, the others as their values."""
    out = {}
    for name, (key, today) in DEFAULT_KEYS.items():
        value = (config or {}).get(key)
        if name in APPLIED_UNSET and (value is None or value not in _choices(name)):
            value = today
        if value is None or value == LAST or value not in _choices(name):
            continue
        if name == 'search_mode':
            if value == 'catalog' and not catalog:
                continue
            out[name] = SEARCH_MODE_INDEX[value]
        elif name == 'comp_mode':
            out[name] = _choices(name).index(value)
        else:
            out[name] = value
    return out


def apply_start_defaults(win, config: dict) -> None:
    """Put the defaults set here on the main window (``GenizahGUI._apply_start_defaults``): the
    Search mode, the variant level, Parallels Search's method, chunk search's mode and the
    letter-level options. Each only when it is set: one never set leaves today's behaviour (Exact,
    Basic, and the method and options of the last session). A variant default of Fuzzy opens
    Variants with Fuzzy chosen. The scope, in both tabs, first: Parallels Search's method is then
    judged on it."""
    found = start_defaults(config, catalog=bool(getattr(win, '_catalog_offered', False)))
    for name in ('corpus_scope_combo', 'comp_corpus_scope_combo'):
        combo = getattr(win, name, None)
        index = combo.findData(found['scope']) if 'scope' in found and combo is not None else -1
        if index >= 0:
            combo.setCurrentIndex(index)    # its handler keeps and saves it, as a person's choice
    if 'search_mode' in found and hasattr(win, 'mode_combo') \
            and found['search_mode'] < win.mode_combo.count():
        win.mode_combo.setCurrentIndex(found['search_mode'])
    if found.get('variant_level') == 'fuzzy':
        from desktop.variant_choice import open_with_fuzzy
        open_with_fuzzy(win)
    elif 'variant_level' in found:
        lab = getattr(win, 'lab_engine', None)
        if not getattr(getattr(lab, 'settings', None), 'variant_use_slider', False):
            win._set_variant_preset(found['variant_level'])
    if 'comp_mode' in found and hasattr(win, 'comp_mode_combo'):
        win.comp_mode_combo.setCurrentIndex(found['comp_mode'])
    for axis in ('width', 'length', 'depth'):
        combo = getattr(win, 'comp_passage_%s_combo' % axis, None)
        if axis in found and combo is not None:
            index = combo.findData(found[axis])
            if index >= 0:
                combo.setCurrentIndex(index)
    method = found.get('comp_method')
    combo = getattr(win, 'comp_method_combo', None)
    if method == 'chunk' and combo is not None:
        win._comp_method_deferred = None              # not turned to letter-level later
        combo.setCurrentIndex(combo.findData('chunk'))
        win._comp_method_user_choice_seen = True
    elif method == 'passage':
        # Letter-level once its index answers (now, or when it has loaded or been built).
        win._comp_method_user_choice_seen = False
        win._comp_method_deferred = 'passage'


def after_search_settings_saved(win) -> None:
    """The variant settings were saved (Settings, Search, OK; ``GenizahGUI.apply_settings``): the
    main window's variant manager and search bar follow them."""
    if getattr(win, 'var_mgr', None) is not None and getattr(win, 'lab_engine', None) is not None:
        win.var_mgr.set_settings(win.lab_engine.settings)
    # Buttons or the slider, as the settings now say.
    use_slider = getattr(win.lab_engine.settings, 'variant_use_slider', False)
    if hasattr(win, 'variant_presets_widget'):
        win.variant_presets_widget.setVisible(not use_slider)
    if hasattr(win, 'variant_slider_widget'):
        win.variant_slider_widget.setVisible(use_slider)
    # The tab may have changed the shown level's x1-x3, or switched between buttons
    # and slider (another level shown): the search bar shows what the next search uses.
    win._show_level_max_changes()


def parse_custom_pairs(text: str) -> dict:
    """The custom pairs as the Lab settings keep them: ``{"ק=א": True}``, one per line with ``=``."""
    out = {}
    for line in (text or '').split('\n'):
        line = line.strip()
        if '=' in line:
            out[line] = True
    return out


class SearchSettingsPanel(QWidget):
    """The Search tab's page: the defaults, the variants (levels or slider, and the default of
    each), and "Advanced variant settings...", a window with the rest (2026-12-08: the
    tab was too tall)."""

    def __init__(self, parent=None, *, open_scoring: Optional[Callable[[], object]] = None,
                 open_help: Optional[Callable[..., object]] = None):
        super().__init__(parent)
        self._settings = None
        self._open_scoring = open_scoring
        self._open_help = open_help or (lambda *a, **k: None)   # the Help window, at an option's section
        self._reset_lab = False         # "Restore default settings...": the Lab settings on OK
        layout = QVBoxLayout(self)
        layout.setContentsMargins(20, 16, 20, 16)
        self._build_defaults(layout)
        layout.addStretch()
        self._build_advanced()
        self.setEnabled(False)          # until load(): there are no settings to show or save yet

    # -- The window "Advanced variant settings..." opens -----------------------
    def _build_advanced(self):
        """The variant settings that are set once: short words, changes per word, aggressive mode,
        the pair list, custom pairs and Lab Mode's scoring. Its OK keeps what was changed, saved
        with the Settings window's OK; its Cancel puts back what it showed when it opened."""
        from PyQt6.QtWidgets import QDialog
        dlg = self.advanced_dialog = QDialog(self)
        dlg.setWindowTitle(tr("Advanced variant settings"))
        from genizah_core import CURRENT_LANG
        if CURRENT_LANG == 'he':
            dlg.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        layout = QVBoxLayout(dlg)

        intro = QLabel(tr("Configure variant search behavior for Standard Search modes."))
        intro.setWordWrap(True)
        layout.addWidget(intro)

        grid = QGridLayout()
        lbl_variant = QLabel(tr("Variant Search Limits:"))
        lbl_variant.setStyleSheet("font-weight: bold; margin-top: 10px;")
        grid.addWidget(lbl_variant, 0, 0, 1, 2)

        self.spin_variant_min_len = QSpinBox()
        self.spin_variant_min_len.setRange(1, 5)
        self.spin_variant_min_len.setValue(2)
        self.spin_variant_min_len.setMaximumWidth(80)
        self.spin_variant_min_len.setToolTip(tr("Words of up to this many letters get at most one change"))
        grid.addWidget(QLabel(tr("Short word length (letters):")), 1, 0)
        grid.addWidget(self.spin_variant_min_len, 1, 1)

        from shared.variants import max_changes_by_preset
        table = max_changes_by_preset(None)
        self.spin_variant_max_changes_by_preset = {}
        changes_row = QHBoxLayout()
        for level, label in _LEVELS:
            spin = QSpinBox()
            spin.setRange(1, 3)
            spin.setPrefix("×")
            spin.setValue(table[level])
            spin.setToolTip(tr("Maximum character substitutions per word. Higher = more results but slower."))
            self.spin_variant_max_changes_by_preset[level] = spin
            changes_row.addWidget(QLabel(tr(label)))
            changes_row.addWidget(spin)
        changes_row.addStretch()
        grid.addWidget(QLabel(tr("Max changes per word, at each level:")), 2, 0)
        grid.addLayout(changes_row, 2, 1)

        self.chk_variant_aggressive = QCheckBox(tr("Apply the max changes to short words too"))
        self.chk_variant_aggressive.setToolTip(tr("More results, but also more noise"))
        grid.addWidget(self.chk_variant_aggressive, 3, 0, 1, 2)
        grid.setColumnStretch(2, 1)
        layout.addLayout(grid)

        # The pairs the levels use, and how frequent each is.
        pairs_row = QHBoxLayout()
        self.btn_pairs = QPushButton(tr("Pairs at each level..."))
        self.btn_pairs.setObjectName("btn_variant_pairs")
        self.btn_pairs.clicked.connect(self.show_pairs)
        pairs_row.addWidget(self.btn_pairs)
        pairs_hint = QLabel(tr(
            "the pairs Basic, Extended and Maximum use, and the calculated frequency of each"))
        pairs_hint.setWordWrap(True)
        pairs_hint.setStyleSheet("color: gray;")
        pairs_row.addWidget(pairs_hint, 1)
        layout.addLayout(pairs_row)

        lbl_custom = QLabel(tr("Additional pairs of letters or letter groups:"))
        lbl_custom.setStyleSheet("font-weight: bold; margin-top: 15px;")
        layout.addWidget(lbl_custom)
        # Each example in a right-to-left isolate: in the English window the comma between them
        # would otherwise join the Hebrew run and the two would read in the wrong order.
        lbl_custom_help = QLabel(tr("Add character pairs for the variant search to use (e.g. {first}, {second}).").format(
            first="\u2067ק=א\u2069", second="\u2067כו=מ\u2069"))
        lbl_custom_help.setStyleSheet("color: gray;")
        lbl_custom_help.setWordWrap(True)
        layout.addWidget(lbl_custom_help)
        self.txt_custom_variants = QTextEdit()
        self.txt_custom_variants.setPlaceholderText(tr("Enter one pair per line:\nק=א\nכו=מ\nב=פ"))
        self.txt_custom_variants.setMaximumHeight(120)
        layout.addWidget(self.txt_custom_variants)

        buttons = QHBoxLayout()
        if self._open_scoring is not None:
            self.btn_scoring = QPushButton(tr("Advanced Scoring..."))
            self.btn_scoring.setObjectName("btn_advanced_scoring")
            self.btn_scoring.clicked.connect(lambda: self._open_scoring())
            buttons.addWidget(self.btn_scoring)
        buttons.addStretch()
        cancel = QPushButton(tr("Cancel"))
        cancel.clicked.connect(dlg.reject)
        ok = QPushButton(tr("OK"))
        ok.setDefault(True)
        ok.clicked.connect(dlg.accept)
        buttons.addWidget(cancel)
        buttons.addWidget(ok)
        layout.addLayout(buttons)
        dlg.rejected.connect(lambda: self._put_advanced(self._advanced_shown))
        self._advanced_shown = None

    def _advanced_values(self):
        return (self.spin_variant_min_len.value(),
                {level: spin.value() for level, spin in self.spin_variant_max_changes_by_preset.items()},
                self.chk_variant_aggressive.isChecked(), self.txt_custom_variants.toPlainText())

    def _put_advanced(self, values):
        if values is None:
            return
        min_len, changes, aggressive, custom = values
        self.spin_variant_min_len.setValue(min_len)
        for level, spin in self.spin_variant_max_changes_by_preset.items():
            spin.setValue(changes[level])
        self.chk_variant_aggressive.setChecked(aggressive)
        self.txt_custom_variants.setPlainText(custom)

    def open_advanced(self):
        """"Advanced variant settings...": the window, over Settings."""
        self._advanced_shown = self._advanced_values()
        return self.advanced_dialog.exec()

    # -- The tab --------------------------------------------------------------
    def _build_defaults(self, layout):
        """"Defaults": one box per default, showing today's behaviour until it is set; the
        variants, levels or slider, with the default of the one chosen."""
        from PyQt6.QtWidgets import QButtonGroup, QComboBox, QFrame, QRadioButton
        head = QLabel(tr("Defaults"))
        head.setStyleSheet("font-weight: bold;")
        layout.addWidget(head)
        hint = QLabel(tr("When the program opens without restoring the last session. "
                         "New keeps the mode in use."))
        hint.setWordWrap(True)
        hint.setStyleSheet("color: gray;")
        layout.addWidget(hint)
        grid = QGridLayout()
        self.default_boxes = {}

        def box(name, label, items, row, help_key=None):
            combo = QComboBox()
            combo.setObjectName(f"default_{name}")
            if name in FOLLOWS_LAST:
                # Last: the "?" and the tooltips read the choices by position as well as by value.
                items = tuple(items) + ((LAST, LAST_TEXT),)
            for value, text in items:
                combo.addItem(tr(text) + (" (%)" if value == 'catalog' else ""), value)
            grid.addWidget(QLabel(tr(label)), row, 0)
            if help_key is None:
                grid.addWidget(combo, row, 1)
            else:
                # The option's own explanation (shared/option_help.py), as Parallels Search shows
                # it: a "?" with every choice, the box's tooltip and each choice's.
                from desktop import option_help as _oh
                # The whole cell, as the other boxes have: the box as wide as theirs, its "?" after it.
                grid.addWidget(_oh.wrap(combo, help_key, self._open_help), row, 1)
                if name in FOLLOWS_LAST:
                    combo.setItemData(combo.findData(LAST), tr(LAST_TOOLTIP), Qt.ItemDataRole.ToolTipRole)
            self.default_boxes[name] = combo
            return combo

        # Both search tabs' scope first: the one default applied while not set (APPLIED_UNSET).
        from genizah_core import CURRENT_LANG
        box('scope', "Which texts to search:", scope_rows(CURRENT_LANG), 0)
        box('search_mode', "Search mode:", SEARCH_MODES, 1)

        # Variants: the level buttons or the slider (the Lab settings' variant_use_slider).
        radios = QHBoxLayout()
        self.rb_levels = QRadioButton(tr("Levels"))
        self.rb_levels.setObjectName("rb_variant_levels")
        self.rb_slider = QRadioButton(tr("Slider"))
        self.rb_slider.setObjectName("rb_variant_slider")
        self._variants_group = QButtonGroup(self)
        for rb in (self.rb_levels, self.rb_slider):
            self._variants_group.addButton(rb)
            radios.addWidget(rb)
        radios.addStretch()
        self.rb_levels.setChecked(True)
        self.chk_use_slider = self.rb_slider        # what the pair list and save() read
        grid.addWidget(QLabel(tr("Variants:")), 2, 0)
        grid.addLayout(radios, 2, 1)

        # The default of the one chosen: a level, or the slider's number of pairs.
        level = QComboBox()
        level.setObjectName("default_variant_level")
        for value, text in VARIANT_DEFAULTS:
            level.addItem(tr(text), value)
        self.default_boxes['variant_level'] = level
        self.slider_container = QWidget()
        slider_row = QHBoxLayout(self.slider_container)
        slider_row.setContentsMargins(0, 0, 0, 0)
        self.slider_variant_pairs = QSlider(Qt.Orientation.Horizontal)
        self.slider_variant_pairs.setRange(10, 300)
        self.slider_variant_pairs.setValue(70)
        self.slider_variant_pairs.setToolTip(tr(
            "Number of variant pairs to use. Higher = more substitutions but slower search.\n"
            "Based on frequency: top pairs are most common HTR confusions."))
        self.lbl_pairs_value = QLabel(str(self.slider_variant_pairs.value()))
        self.lbl_pairs_value.setMinimumWidth(32)
        self.slider_variant_pairs.valueChanged.connect(lambda v: self.lbl_pairs_value.setText(str(v)))
        slider_row.addWidget(self.slider_variant_pairs, 1)
        slider_row.addWidget(self.lbl_pairs_value)
        # Fuzzy beside the slider, as on the Search tab: the variant default box's Fuzzy.
        self.chk_default_fuzzy = QCheckBox(tr("Fuzzy"))
        self.chk_default_fuzzy.setObjectName("chk_default_fuzzy")
        slider_row.addWidget(self.chk_default_fuzzy)
        self._level_before_fuzzy = 30
        self.chk_default_fuzzy.toggled.connect(self._default_fuzzy_toggled)
        level.currentIndexChanged.connect(self._variant_default_changed)
        cell = QHBoxLayout()
        cell.addWidget(level)
        cell.addWidget(self.slider_container, 1)
        grid.addWidget(QLabel(tr("Variant default:")), 3, 0)
        grid.addLayout(cell, 3, 1)
        self.slider_container.setVisible(False)
        self.rb_slider.toggled.connect(self._show_variant_default)

        self.btn_advanced = QPushButton(tr("Advanced variant settings..."))
        self.btn_advanced.setObjectName("btn_advanced_variants")
        self.btn_advanced.clicked.connect(self.open_advanced)
        advanced_row = QHBoxLayout()
        advanced_row.addWidget(self.btn_advanced)
        advanced_row.addStretch()
        grid.addLayout(advanced_row, 4, 1)

        rule = QFrame()
        rule.setFrameShape(QFrame.Shape.HLine)
        rule.setStyleSheet("color: #555;")
        grid.addWidget(rule, 5, 0, 1, 3)

        box('comp_method', "Parallels Search method:", COMP_METHODS, 6, 'search_method')
        box('comp_mode', "Chunk search mode:", COMP_MODES, 7, 'search_mode')
        for row, (axis, label, items) in enumerate(PASSAGE_AXES, 8):
            box(axis, label + ":", items, row, HELP_KEYS[axis])
        grid.setColumnStretch(2, 1)
        layout.addLayout(grid)
        self._defaults_loaded = None

    def _default_fuzzy_toggled(self, on: bool) -> None:
        level = self.default_boxes['variant_level']
        if on == (level.currentData() == 'fuzzy'):
            return
        level.setCurrentIndex(level.findData('fuzzy' if on else self._level_before_fuzzy))

    def _variant_default_changed(self, _index) -> None:
        value = self.default_boxes['variant_level'].currentData()
        if value != 'fuzzy':
            self._level_before_fuzzy = value
        blocked = self.chk_default_fuzzy.blockSignals(True)
        try:
            self.chk_default_fuzzy.setChecked(value == 'fuzzy')
        finally:
            self.chk_default_fuzzy.blockSignals(blocked)

    def _show_variant_default(self, slider: bool):
        self.default_boxes['variant_level'].setVisible(not slider)
        self.slider_container.setVisible(slider)

    def load_defaults(self, config: dict) -> None:
        """The boxes as ``config`` (the app config) has the defaults; today's behaviour where
        one is not set."""
        self._defaults_loaded = dict(config or {})
        for name, (key, today) in DEFAULT_KEYS.items():
            combo = self.default_boxes[name]
            value = (config or {}).get(key)
            index = combo.findData(value if value is not None else today)
            combo.setCurrentIndex(index if index >= 0 else max(0, combo.findData(today)))
        if (config or {}).get(DEFAULT_KEYS['search_mode'][0]) == 'fuzzy':
            # Saved before 12.0, when Fuzzy was a mode: Variants, with Fuzzy its default.
            for name, value in (('search_mode', 'variants'), ('variant_level', 'fuzzy')):
                combo = self.default_boxes[name]
                combo.setCurrentIndex(combo.findData(value))

    def defaults_to_save(self) -> dict:
        """The defaults OK writes: those set before, and those changed since ``load_defaults``."""
        if self._defaults_loaded is None:
            return {}
        out = {}
        for name, (key, today) in DEFAULT_KEYS.items():
            value = self.default_boxes[name].currentData()
            before = self._defaults_loaded.get(key)
            if before is not None or value != today:
                if value != before:
                    out[key] = value
        return out

    def load(self, settings) -> None:
        """Fill the controls from ``settings`` (the Lab settings), or leave them off when None."""
        self._settings = settings
        self._reset_lab = False         # a reset not saved with OK is dropped with the rest
        self.setEnabled(settings is not None)
        if settings is None:
            return
        from shared.variants import max_changes_by_preset
        self.spin_variant_min_len.setValue(getattr(settings, 'variant_min_word_len', 2))
        table = max_changes_by_preset(getattr(settings, 'variant_max_changes_by_preset', None))
        for level, spin in self.spin_variant_max_changes_by_preset.items():
            spin.setValue(table[level])
        self.chk_variant_aggressive.setChecked(getattr(settings, 'variant_aggressive', False))
        slider = bool(getattr(settings, 'variant_use_slider', False))
        (self.rb_slider if slider else self.rb_levels).setChecked(True)
        self._show_variant_default(slider)
        self.slider_variant_pairs.setValue(getattr(settings, 'variant_pairs_count', 70))
        custom = getattr(settings, 'custom_variants', {}) or {}
        self.txt_custom_variants.setPlainText('\n'.join(custom.keys()))

    def reset_to_defaults(self, config: dict) -> None:
        """"Restore default settings...": the defaults as ``config`` has them (cleared already),
        and the variant controls as the Lab settings' defaults; the custom pairs are kept. OK saves
        the Lab settings' defaults, scoring weights included (``save``); Cancel nothing."""
        from shared.lab_settings import LabSettings
        from shared.variants import max_changes_by_preset
        fresh = LabSettings(load=False)
        self.load_defaults(config)
        self.spin_variant_min_len.setValue(fresh.variant_min_word_len)
        table = max_changes_by_preset(getattr(fresh, 'variant_max_changes_by_preset', None))
        for level, spin in self.spin_variant_max_changes_by_preset.items():
            spin.setValue(table[level])
        self.chk_variant_aggressive.setChecked(fresh.variant_aggressive)
        (self.rb_slider if fresh.variant_use_slider else self.rb_levels).setChecked(True)
        self._show_variant_default(fresh.variant_use_slider)
        self.slider_variant_pairs.setValue(fresh.variant_pairs_count)
        self._reset_lab = True

    def save(self, save_config: Optional[Callable[[dict], object]] = None) -> bool:
        """OK: the defaults that changed to the app config (``save_config``), and the controls back
        to the Lab settings ``load`` was given, saved. True when there were Lab settings to save."""
        if save_config is not None:
            changed = self.defaults_to_save()
            if changed:
                save_config(changed)
        settings = self._settings
        if settings is None:
            return False
        if self._reset_lab:
            # Every Lab setting back to its default (Lab Mode's weights, the paragraph search), but
            # the custom pairs; the controls below then write what the tab shows.
            from shared.lab_settings import LabSettings
            for name, value in vars(LabSettings(load=False)).items():
                if name != 'custom_variants':
                    setattr(settings, name, value)
            self._reset_lab = False
        settings.variant_min_word_len = self.spin_variant_min_len.value()
        settings.variant_max_changes_by_preset = {
            level: spin.value() for level, spin in self.spin_variant_max_changes_by_preset.items()}
        settings.variant_aggressive = self.chk_variant_aggressive.isChecked()
        settings.variant_pairs_count = self.slider_variant_pairs.value()
        settings.variant_use_slider = self.chk_use_slider.isChecked()
        settings.custom_variants = parse_custom_pairs(self.txt_custom_variants.toPlainText().strip())
        settings.save()
        return True

    def show_pairs(self):
        """The pair list, for what the tab shows now (the slider's count when it is ticked)."""
        from desktop.variant_pairs_dialog import VariantPairsDialog
        dlg = VariantPairsDialog(self, use_slider=self.chk_use_slider.isChecked(),
                                 pairs_count=self.slider_variant_pairs.value())
        dlg.exec()
        return dlg
