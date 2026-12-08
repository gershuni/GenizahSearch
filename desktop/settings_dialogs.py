# -*- coding: utf-8 -*-
"""Top-level modal dialogs (extracted from genizah_app.py).

Provides four modal QDialog subclasses moved out of the
28K-line ``genizah_app.py`` god file:

  - LabScoringDialog(QDialog)         — advanced Lab-mode scoring weights
  - HelpDialog(QDialog)               — bundled Help.html viewer
  - TabularQueryBuilderDialog(QDialog)— visual Responsa-syntax composer
  - SettingsDialog(QDialog)           — General, Display, Search, Data, Indexes and About

The variant search settings, SearchSettingsDialog until 2026-12-08, are Settings' Search tab
(desktop/settings_search_tab.py).

ZERO behavior change vs. the originals. ``genizah_app.py`` re-exports these
via a plain re-export import (MOVE-and-shim, mirroring genizah_core; the
``# noqa: F401`` marker is not needed — the classes are
used internally so the import is no longer a bare re-export).

NO module-level ``import genizah_app`` — shared symbols come from the
``genizah_core`` facade only.

The SettingsDialog telemetry-consent snapshot strip
(``_TELEMETRY_SNAPSHOT_EXCLUDE`` / ``self._config_snapshot`` / ``_on_cancel``)
is moved VERBATIM. It is load-bearing: ``save_app_config`` is additive-merge,
so Cancel must NOT overwrite freshly-set consent keys.
"""
from __future__ import annotations

import os

from PyQt6.QtWidgets import (
    QDialog,
    QVBoxLayout,
    QHBoxLayout,
    QGridLayout,
    QLabel,
    QPushButton,
    QDoubleSpinBox,
    QSpinBox,
    QCheckBox,
    QWidget,
    QScrollArea,
    QFrame,
    QLineEdit,
    QTabWidget,
    QComboBox,
    QProgressBar,
    QTextBrowser,
    QMessageBox,
    QApplication,
    QStyle,
)
from PyQt6.QtCore import Qt, QTimer, QEvent
from PyQt6.QtGui import QIcon, QCursor, QPalette

from version import APP_VERSION

from genizah_core import (
    Config, tr, CURRENT_LANG,
    load_app_config, save_app_config, generate_tabular_syntax, get_logger,
)
from desktop.vs_cache import VSDownloadThread

logger = get_logger(__name__)


class LabScoringDialog(QDialog):
    """Configuration for Lab Mode Scoring (Advanced)."""
    def __init__(self, parent, lab_engine):
        super().__init__(parent)
        self.setWindowTitle(tr("Advanced Scoring"))
        self.resize(500, 500)
        self.lab_engine = lab_engine
        self.settings = lab_engine.settings
        if CURRENT_LANG == 'he':
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)

        layout = QVBoxLayout()
        layout.addWidget(QLabel(tr("Adjust how the algorithm prioritizes results.")))

        grid = QGridLayout()

        # Order Bonus
        self.spin_order_bonus = QDoubleSpinBox(); self.spin_order_bonus.setRange(0.0, 100.0); self.spin_order_bonus.setSingleStep(1.0); self.spin_order_bonus.setValue(getattr(self.settings, 'order_bonus', 10.0))
        lbl_order = QLabel(tr("Sequential Order Bonus:")); lbl_order.setStyleSheet("color: #2980b9; font-weight: bold;")
        grid.addWidget(lbl_order, 0, 0); grid.addWidget(self.spin_order_bonus, 0, 1)

        # Coverage
        self.spin_coverage_power = QDoubleSpinBox(); self.spin_coverage_power.setRange(1.0, 10.0); self.spin_coverage_power.setValue(self.settings.coverage_power)
        grid.addWidget(QLabel(tr("Coverage Penalty Power:")), 1, 0); grid.addWidget(self.spin_coverage_power, 1, 1)

        # Noise Suppression
        lbl_noise = QLabel(tr("Stop-Word Suppression:")); lbl_noise.setStyleSheet("font-weight: bold; margin-top: 10px;")
        grid.addWidget(lbl_noise, 2, 0, 1, 2)

        # Short Word Score
        self.spin_stop_score = QDoubleSpinBox(); self.spin_stop_score.setRange(0.0, 50.0); self.spin_stop_score.setSingleStep(0.5); self.spin_stop_score.setValue(getattr(self.settings, 'stop_word_score', 1.0))
        self.spin_stop_score.setToolTip(tr("Points given for very short words (<3 letters). Keep low to reduce noise."))
        grid.addWidget(QLabel(tr("Score for Short Words (<3):")), 3, 0); grid.addWidget(self.spin_stop_score, 3, 1)

        # Common 3-Char Score
        self.spin_common3_score = QDoubleSpinBox(); self.spin_common3_score.setRange(0.0, 50.0); self.spin_common3_score.setSingleStep(0.5); self.spin_common3_score.setValue(getattr(self.settings, 'common_3char_score', 2.0))
        self.spin_common3_score.setToolTip(tr("Points for common 3-letter words (e.g. 'ליה', 'הכי')."))
        grid.addWidget(QLabel(tr("Score for Common 3-Letter:")), 4, 0); grid.addWidget(self.spin_common3_score, 4, 1)

        # Other Weights
        lbl_other = QLabel(tr("Standard Weights:")); lbl_other.setStyleSheet("font-weight: bold; margin-top: 10px;")
        grid.addWidget(lbl_other, 5, 0, 1, 2)

        self.spin_len_bonus = QDoubleSpinBox(); self.spin_len_bonus.setRange(1.0, 10.0); self.spin_len_bonus.setValue(self.settings.length_bonus_factor)
        grid.addWidget(QLabel(tr("Long Word Bonus:")), 6, 0); grid.addWidget(self.spin_len_bonus, 6, 1)

        self.spin_unique_base = QSpinBox(); self.spin_unique_base.setRange(10, 1000); self.spin_unique_base.setValue(self.settings.unique_bonus_base)
        grid.addWidget(QLabel(tr("Unique Match Base Score:")), 7, 0); grid.addWidget(self.spin_unique_base, 7, 1)

        self.spin_density = QDoubleSpinBox(); self.spin_density.setRange(0.0, 5.0); self.spin_density.setValue(self.settings.density_penalty)
        grid.addWidget(QLabel(tr("Distance Penalty:")), 8, 0); grid.addWidget(self.spin_density, 8, 1)

        self.spin_common_factor = QDoubleSpinBox(); self.spin_common_factor.setRange(0.0, 1.0); self.spin_common_factor.setValue(self.settings.common_penalty_factor)
        grid.addWidget(QLabel(tr("Repeated Word Factor:")), 9, 0); grid.addWidget(self.spin_common_factor, 9, 1)

        # Display Limit
        self.spin_display_limit = QSpinBox(); self.spin_display_limit.setRange(50, 1000); self.spin_display_limit.setValue(getattr(self.settings, 'lab_display_limit', 500))
        self.spin_display_limit.setToolTip(tr("Lower values prevent the app from freezing. All results are still exported."))
        grid.addWidget(QLabel(tr("Max Results to Display:")), 10, 0); grid.addWidget(self.spin_display_limit, 10, 1)

        layout.addLayout(grid)
        layout.addStretch()

        btn_box = QHBoxLayout()
        # Help Button
        btn_help = QPushButton("?")
        btn_help.setFixedWidth(30)
        btn_help.setStyleSheet("background-color: #f39c12; color: white; font-weight: bold; border-radius: 15px;")
        # Find main window to call open_help_center
        def open_help():
            main = parent
            while main and not hasattr(main, 'open_help_center'):
                main = main.parent()
            if main: main.open_help_center(anchor="lab")

        btn_help.clicked.connect(open_help)
        btn_box.addWidget(btn_help)

        btn_box.addStretch()
        self.btn_save = QPushButton(tr("Save & Close")); self.btn_save.clicked.connect(self.save_and_close)
        self.btn_cancel = QPushButton(tr("Cancel")); self.btn_cancel.clicked.connect(self.reject)
        btn_box.addStretch(); btn_box.addWidget(self.btn_cancel); btn_box.addWidget(self.btn_save)
        layout.addLayout(btn_box)
        self.setLayout(layout)

    def save_and_close(self):
        self.settings.coverage_power = self.spin_coverage_power.value()
        self.settings.length_bonus_factor = self.spin_len_bonus.value()
        self.settings.common_penalty_factor = self.spin_common_factor.value()
        self.settings.density_penalty = self.spin_density.value()
        self.settings.unique_bonus_base = self.spin_unique_base.value()
        if hasattr(self.settings, 'order_bonus'): self.settings.order_bonus = self.spin_order_bonus.value()
        if hasattr(self.settings, 'stop_word_score'):
            self.settings.stop_word_score = self.spin_stop_score.value()
            self.settings.common_3char_score = self.spin_common3_score.value()

        self.settings.lab_display_limit = self.spin_display_limit.value()
        self.settings.save()
        self.accept()


class HelpDialog(QDialog):
    """Display HTML help content from the bundled Help.html file with graceful fallback."""
    def __init__(self, parent, title, source_path=None, anchor=None, fallback_html="", lang="en"):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setWindowIcon(QIcon(os.path.join(Config.BASE_DIR, "icon.ico")))
        self.resize(900, 700)
        layout = QVBoxLayout()
        self.text = QTextBrowser()
        self.text.setOpenExternalLinks(True)
        layout.addWidget(self.text)

        self._load_content(source_path, anchor, fallback_html, lang)

        btn = QPushButton(tr("Close"))
        btn.clicked.connect(self.close)
        layout.addWidget(btn)
        self.setLayout(layout)

    def _load_content(self, source_path, anchor, fallback_html, lang):
        if source_path and os.path.exists(source_path):
            try:
                with open(source_path, "r", encoding="utf-8") as f:
                    content = f.read()

                # --- 1. LANGUAGE FILTERING (Content Stripping) ---
                # Since QTextBrowser ignores "display: none", we must remove the unused language block manually.
                # We rely on markers added to Help.html.
                if lang == 'he':
                    # Keep Hebrew -> Remove English
                    start_marker = "<!-- START_LANG_EN -->"
                    end_marker = "<!-- END_LANG_EN -->"
                else:
                    # Keep English -> Remove Hebrew
                    start_marker = "<!-- START_LANG_HE -->"
                    end_marker = "<!-- END_LANG_HE -->"

                s_idx = content.find(start_marker)
                e_idx = content.find(end_marker)

                if s_idx != -1 and e_idx != -1:
                    # Remove the block including markers
                    content = content[:s_idx] + content[e_idx + len(end_marker):]

                # Removed explicit Dark Mode CSS injection to allow "native" palette behavior
                # as requested by the user ("do what the previous version did").
                # By removing explicit background colors in HTML, QTextBrowser uses QPalette.

                self.text.setHtml(content)
                if anchor:
                    QTimer.singleShot(0, lambda: self.text.scrollToAnchor(anchor))
                return
            except Exception as e:
                logger.warning("Failed to load help file %s: %s", source_path, e)
        # Fallback: prefer clean content without warning if we have a fallback HTML snippet
        if fallback_html:
            self.text.setHtml(fallback_html)
        else:
            notice = "<p style='color:#c0392b;'><b>{}</b></p><p>{}</p>".format(
                tr("The Help file could not be loaded."),
                tr("Reinstall the application, or read the Help at "
                   "<a href='https://genizahsearch.com/help'>genizahsearch.com/help</a>."))
            self.text.setHtml(notice)
        if anchor:
            QTimer.singleShot(0, lambda: self.text.scrollToAnchor(anchor))


class TabularQueryBuilderDialog(QDialog):
    """Tabular Query Builder for Responsa syntax composition.

    Provides a visual interface for composing Responsa queries using
    2-4 component columns with per-word modifiers and distance controls.
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle(tr("Tabular Search"))
        self.setMinimumSize(750, 500)
        self.resize(800, 550)

        self._syntax = ''
        self._negated_words = []
        self._active_word = None  # (comp_idx, word_idx)
        self._updating_modifiers = False
        self._max_components = 4
        self._max_words_per_component = 4
        self._initial_words_visible = 2
        self._initial_components = 2

        # Internal state
        self._component_data = []  # List of component state dicts
        self._distance_spinners = []  # QSpinBox list
        self._component_widgets = []  # List of component UI widget groups
        self._distance_containers = []  # Container widgets for distance spinners

        # Dark mode detection
        palette = self.palette()
        self._is_dark = palette.color(palette.ColorRole.Window).lightness() < 128

        self._setup_ui()
        self._initialize_components()

    def _setup_ui(self):
        """Build the complete dialog UI."""
        main_layout = QVBoxLayout(self)
        main_layout.setSpacing(8)

        # --- Scope Row ---
        scope_row = QHBoxLayout()
        scope_row.addWidget(QLabel(tr("Scope") + ":"))
        from PyQt6.QtWidgets import QRadioButton, QButtonGroup
        self._scope_group = QButtonGroup(self)
        self._rb_word_range = QRadioButton(tr("Word Range"))
        self._rb_word_range.setChecked(True)
        self._rb_within_doc = QRadioButton(tr("Within Document"))
        self._rb_lines = QRadioButton(tr("Lines"))
        self._scope_group.addButton(self._rb_word_range, 0)
        self._scope_group.addButton(self._rb_within_doc, 1)
        self._scope_group.addButton(self._rb_lines, 2)
        scope_row.addWidget(self._rb_word_range)
        scope_row.addWidget(self._rb_within_doc)
        scope_row.addWidget(self._rb_lines)
        scope_row.addStretch()
        self._scope_group.idToggled.connect(self._on_scope_changed)
        main_layout.addLayout(scope_row)

        # --- Components Area (scrollable) ---
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)
        scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)
        scroll.setVerticalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        scroll.setMinimumHeight(250)

        self._components_container = QWidget()
        self._components_layout = QHBoxLayout(self._components_container)
        self._components_layout.setSpacing(6)
        self._components_layout.setContentsMargins(4, 4, 4, 4)
        scroll.setWidget(self._components_container)
        main_layout.addWidget(scroll)

        # --- Add Component Button ---
        self._btn_add_component = QPushButton("+ " + tr("Add Component"))
        self._btn_add_component.setFixedWidth(160)
        self._btn_add_component.clicked.connect(self._add_component)
        add_comp_row = QHBoxLayout()
        add_comp_row.addWidget(self._btn_add_component)
        add_comp_row.addStretch()
        main_layout.addLayout(add_comp_row)

        # --- Modifiers Row ---
        mod_row = QHBoxLayout()
        mod_row.addWidget(QLabel(tr("Modifiers") + ":"))

        self.chk_prefix = QCheckBox(tr("Prefixes #_"))
        self.chk_prefix.setToolTip(tr("Grammatical prefixes tooltip"))
        mod_row.addWidget(self.chk_prefix)

        self.chk_suffix = QCheckBox(tr("Suffixes _#"))
        self.chk_suffix.setToolTip(tr("Grammatical suffixes tooltip"))
        mod_row.addWidget(self.chk_suffix)

        self.chk_wild_start = QCheckBox(tr("Wildcard *_"))
        self.chk_wild_start.setToolTip(tr("Words ending with..."))
        mod_row.addWidget(self.chk_wild_start)

        self.chk_wild_end = QCheckBox(tr("Wildcard _*"))
        self.chk_wild_end.setToolTip(tr("Words starting with..."))
        mod_row.addWidget(self.chk_wild_end)

        self.chk_plene = QCheckBox(tr("Plene/Defective %"))
        self.chk_plene.setToolTip(tr("Plene/defective spelling tooltip"))
        mod_row.addWidget(self.chk_plene)

        self.chk_negation = QCheckBox(tr("Negation −"))
        self.chk_negation.setToolTip(tr("Negation tooltip"))
        mod_row.addWidget(self.chk_negation)

        self.chk_line_start = QCheckBox(tr("Start of line |_"))
        self.chk_line_start.setToolTip(tr("Word must appear at start of line"))
        mod_row.addWidget(self.chk_line_start)
        self.chk_line_start.setVisible(False)  # Only visible in Lines scope

        self.chk_line_end = QCheckBox(tr("End of line _|"))
        self.chk_line_end.setToolTip(tr("Word must appear at end of line"))
        mod_row.addWidget(self.chk_line_end)
        self.chk_line_end.setVisible(False)  # Only visible in Lines scope

        mod_row.addStretch()
        main_layout.addLayout(mod_row)

        # Connect modifier checkboxes
        for chk in [self.chk_prefix, self.chk_suffix, self.chk_wild_start,
                     self.chk_wild_end, self.chk_plene, self.chk_negation,
                     self.chk_line_start, self.chk_line_end]:
            chk.stateChanged.connect(self._on_modifier_changed)

        # --- Search Options Row ---
        opts_row = QHBoxLayout()
        opts_row.addWidget(QLabel(tr("Search Options") + ":"))
        self.chk_opt_variants = QCheckBox(tr("Variants"))
        self.chk_opt_ja = QCheckBox(tr("Judeo-Arabic"))
        self.chk_opt_flex = QCheckBox(tr("Flex Spacing"))
        self.chk_opt_bidir = QCheckBox(tr("Bidirectional"))
        opts_row.addWidget(self.chk_opt_variants)
        opts_row.addWidget(self.chk_opt_ja)
        opts_row.addWidget(self.chk_opt_flex)
        opts_row.addWidget(self.chk_opt_bidir)
        opts_row.addStretch()
        main_layout.addLayout(opts_row)

        # --- Preview Row ---
        preview_row = QHBoxLayout()
        preview_row.addWidget(QLabel(tr("Preview") + ":"))
        self._preview_label = QLabel("")
        if self._is_dark:
            preview_bg = '#2d2d2d'
            preview_border = '#555'
        else:
            preview_bg = '#f8f9fa'
            preview_border = '#dee2e6'
        self._preview_label.setStyleSheet(
            f"font-family: 'Consolas', 'Courier New', monospace; font-size: 13px; "
            f"padding: 4px 8px; background: {preview_bg}; border: 1px solid {preview_border}; border-radius: 4px; "
            f"min-height: 22px;"
        )
        self._preview_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self._preview_label.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        preview_row.addWidget(self._preview_label, 1)
        main_layout.addLayout(preview_row)

        # --- Buttons Row ---
        btn_row = QHBoxLayout()
        btn_clear = QPushButton(tr("Clear All"))
        btn_clear.clicked.connect(self._clear_all)
        btn_row.addWidget(btn_clear)
        btn_row.addStretch()
        btn_cancel = QPushButton(tr("Cancel"))
        btn_cancel.clicked.connect(self.reject)
        btn_row.addWidget(btn_cancel)
        btn_search = QPushButton(tr("Search"))
        btn_search.setStyleSheet("background-color: #27ae60; color: white; font-weight: bold; padding: 6px 20px;")
        btn_search.clicked.connect(self._apply)
        btn_row.addWidget(btn_search)
        main_layout.addLayout(btn_row)

    def _initialize_components(self):
        """Create the initial 2 components with distance spinner between them."""
        for i in range(self._initial_components):
            self._create_component(i)
            if i < self._initial_components - 1:
                self._create_distance_spinner(i)
        self._update_add_component_visibility()

    def _create_component(self, index):
        """Create a component card (QFrame with word inputs)."""
        # Data
        comp_data = {
            'words': [{'text': '', 'mods': {}} for _ in range(self._max_words_per_component)]
        }
        self._component_data.append(comp_data)

        # UI
        frame = QFrame()
        frame.setFrameStyle(QFrame.Shape.Box | QFrame.Shadow.Plain)
        if self._is_dark:
            frame_bg = '#2a2a2a'
            frame_border = '#555'
        else:
            frame_bg = '#fafafa'
            frame_border = '#bdc3c7'
        frame.setStyleSheet(
            f"QFrame {{ border: 1px solid {frame_border}; border-radius: 6px; background: {frame_bg}; }}"
        )
        frame_layout = QVBoxLayout(frame)
        frame_layout.setSpacing(4)
        frame_layout.setContentsMargins(8, 6, 8, 6)

        # Title
        title_label = QLabel(tr("Component") + f" {index + 1}")
        title_color = '#ddd' if self._is_dark else '#333'
        title_label.setStyleSheet(f"font-weight: bold; font-size: 12px; border: none; background: transparent; color: {title_color};")
        title_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        frame_layout.addWidget(title_label)

        # Word inputs and modifier indicators
        inputs = []
        indicators = []
        ind_color = '#7cabd4' if self._is_dark else '#2980b9'
        for wi in range(self._max_words_per_component):
            inp = QLineEdit()
            inp.setPlaceholderText(tr("Word") + f" {wi + 1}")
            inp.setMinimumWidth(120)
            if self._is_dark:
                inp_bg = '#3a3a3a'
                inp_border = '#666'
                inp_color = '#eee'
            else:
                inp_bg = 'white'
                inp_border = '#ccc'
                inp_color = '#333'
            inp.setStyleSheet(f"border: 1px solid {inp_border}; border-radius: 3px; padding: 3px; background: {inp_bg}; color: {inp_color};")
            inp.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
            inp.installEventFilter(self)
            inp.textChanged.connect(self._on_word_text_changed)
            frame_layout.addWidget(inp)
            # Modifier indicator label below input
            mod_ind = QLabel("")
            mod_ind.setStyleSheet(f"font-size: 9px; color: {ind_color}; border: none; background: transparent; margin-top: -2px;")
            mod_ind.setVisible(False)
            frame_layout.addWidget(mod_ind)
            indicators.append(mod_ind)
            inputs.append(inp)
            # Hide extra word slots
            if wi >= self._initial_words_visible:
                inp.setVisible(False)
                mod_ind.setVisible(False)

        # Add word button
        btn_add_word = QPushButton("+ " + tr("Add Word"))
        add_word_color = '#5dade2' if self._is_dark else '#2980b9'
        btn_add_word.setStyleSheet(f"font-size: 10px; border: none; color: {add_word_color}; background: transparent;")
        btn_add_word.setCursor(QCursor(Qt.CursorShape.PointingHandCursor))
        frame_layout.addWidget(btn_add_word)

        # Remove button (only for components 3+)
        btn_remove = QPushButton(tr("Remove"))
        remove_color = '#e74c3c' if self._is_dark else '#c0392b'
        btn_remove.setStyleSheet(f"font-size: 10px; color: {remove_color}; border: none; background: transparent;")
        btn_remove.setCursor(QCursor(Qt.CursorShape.PointingHandCursor))
        btn_remove.setVisible(index >= self._initial_components)
        frame_layout.addWidget(btn_remove)

        frame_layout.addStretch()

        comp_widget = {
            'frame': frame,
            'inputs': inputs,
            'indicators': indicators,
            'btn_add_word': btn_add_word,
            'btn_remove': btn_remove,
            'title_label': title_label,
            'visible_words': self._initial_words_visible,
        }
        self._component_widgets.append(comp_widget)

        # Connect buttons with closure over index
        ci = len(self._component_widgets) - 1
        btn_add_word.clicked.connect(lambda checked=False, idx=ci: self._show_next_word(idx))
        btn_remove.clicked.connect(lambda checked=False, idx=ci: self._remove_component(idx))

        self._components_layout.addWidget(frame)
        self._update_add_word_visibility(ci)

    def _create_distance_spinner(self, pair_index):
        """Create a distance spinner between components pair_index and pair_index+1."""
        container = QWidget()
        container_layout = QVBoxLayout(container)
        container_layout.setContentsMargins(2, 0, 2, 0)
        container_layout.setSpacing(2)
        container_layout.addStretch()

        dist_label = QLabel(tr("Distance"))
        dist_color = '#aab' if self._is_dark else '#7f8c8d'
        dist_label.setStyleSheet(f"font-size: 10px; color: {dist_color};")
        dist_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        container_layout.addWidget(dist_label)

        spinner = QSpinBox()
        spinner.setRange(0, 50)
        spinner.setValue(0)
        spinner.setFixedWidth(60)
        spinner.setAlignment(Qt.AlignmentFlag.AlignCenter)
        spinner.valueChanged.connect(lambda v: self._update_preview())
        container_layout.addWidget(spinner)

        words_label = QLabel(tr("words"))
        words_sub_color = '#999' if self._is_dark else '#95a5a6'
        words_label.setStyleSheet(f"font-size: 9px; color: {words_sub_color};")
        words_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        container_layout.addWidget(words_label)

        container_layout.addStretch()

        self._distance_spinners.append(spinner)
        self._distance_containers.append(container)

        # Insert in layout before the next component
        # The layout has: comp0, dist0, comp1, dist1, comp2, ...
        # We insert at position 2*pair_index + 1
        insert_pos = 2 * pair_index + 1
        self._components_layout.insertWidget(insert_pos, container)

        # Hide if scope is Within Document
        if self._rb_within_doc.isChecked():
            container.setVisible(False)

    def _update_add_word_visibility(self, comp_idx):
        """Show/hide the + button based on how many word slots are visible."""
        if comp_idx >= len(self._component_widgets):
            return
        cw = self._component_widgets[comp_idx]
        visible_count = cw['visible_words']
        cw['btn_add_word'].setVisible(visible_count < self._max_words_per_component)

    def _update_add_component_visibility(self):
        """Show/hide the + Component button based on current count."""
        active_count = len(self._component_widgets)
        self._btn_add_component.setVisible(active_count < self._max_components)

    def _show_next_word(self, comp_idx):
        """Reveal the next hidden word input in the given component."""
        if comp_idx >= len(self._component_widgets):
            return
        cw = self._component_widgets[comp_idx]
        visible = cw['visible_words']
        if visible < self._max_words_per_component:
            cw['inputs'][visible].setVisible(True)
            cw['visible_words'] = visible + 1
            self._update_add_word_visibility(comp_idx)

    def _add_component(self):
        """Add a new component (up to max 4)."""
        current_count = len(self._component_widgets)
        if current_count >= self._max_components:
            return
        # Add distance spinner before the new component
        self._create_distance_spinner(current_count - 1)
        self._create_component(current_count)
        self._update_add_component_visibility()
        self._update_preview()

    def _remove_component(self, comp_idx):
        """Remove a component (cannot go below 2)."""
        if len(self._component_widgets) <= self._initial_components:
            return
        if comp_idx < self._initial_components:
            return

        # Remove the component widget
        cw = self._component_widgets.pop(comp_idx)
        cw['frame'].setParent(None)
        cw['frame'].deleteLater()

        # Remove component data
        self._component_data.pop(comp_idx)

        # Remove the distance spinner before this component
        dist_idx = comp_idx - 1
        if dist_idx >= 0 and dist_idx < len(self._distance_spinners):
            self._distance_spinners.pop(dist_idx)
            container = self._distance_containers.pop(dist_idx)
            container.setParent(None)
            container.deleteLater()

        # Reset active word if it was in the removed component
        if self._active_word and self._active_word[0] >= len(self._component_widgets):
            self._active_word = None

        # Renumber component titles
        for i, cw in enumerate(self._component_widgets):
            cw['title_label'].setText(tr("Component") + f" {i + 1}")
            cw['btn_remove'].setVisible(i >= self._initial_components)

        # Reconnect button lambdas (re-bind indices)
        for i, cw in enumerate(self._component_widgets):
            try:
                cw['btn_add_word'].clicked.disconnect()
            except TypeError:
                pass
            try:
                cw['btn_remove'].clicked.disconnect()
            except TypeError:
                pass
            cw['btn_add_word'].clicked.connect(lambda checked=False, idx=i: self._show_next_word(idx))
            cw['btn_remove'].clicked.connect(lambda checked=False, idx=i: self._remove_component(idx))

        self._update_add_component_visibility()
        self._update_preview()

    def _on_scope_changed(self, button_id, checked):
        """Toggle distance spinner/modifier visibility based on scope."""
        if not checked:
            return
        is_word_range = (button_id == 0)
        is_lines = (button_id == 2)
        # Distance spinners: visible for word_range and lines, hidden for within_document
        for container in self._distance_containers:
            container.setVisible(is_word_range or is_lines)
        # Update distance labels: "words" vs "lines"
        for container in self._distance_containers:
            labels = container.findChildren(QLabel)
            for lbl in labels:
                if lbl.text() in (tr("words"), tr("lines")):
                    lbl.setText(tr("lines") if is_lines else tr("words"))
        # Line position modifiers: only visible in Lines scope
        self.chk_line_start.setVisible(is_lines)
        self.chk_line_end.setVisible(is_lines)
        self._update_preview()

    def _on_word_focus(self, comp_idx, word_idx):
        """Handle focus on a word input -- update modifier checkboxes."""
        self._active_word = (comp_idx, word_idx)
        self._updating_modifiers = True
        try:
            mods = self._component_data[comp_idx]['words'][word_idx].get('mods', {})
            self.chk_prefix.setChecked(mods.get('prefix', False))
            self.chk_suffix.setChecked(mods.get('suffix', False))
            self.chk_wild_start.setChecked(mods.get('wildcard_prefix', False))
            self.chk_wild_end.setChecked(mods.get('wildcard_suffix', False))
            self.chk_plene.setChecked(mods.get('plene', False))
            self.chk_negation.setChecked(mods.get('negation', False))
            self.chk_line_start.setChecked(mods.get('line_start', False))
            self.chk_line_end.setChecked(mods.get('line_end', False))
        finally:
            self._updating_modifiers = False

    _MOD_DISPLAY = {
        'prefix': '#_', 'suffix': '_#',
        'wildcard_prefix': '*_', 'wildcard_suffix': '_*',
        'plene': '%', 'negation': '−',
        'line_start': '|_', 'line_end': '_|',
    }

    def _update_mod_indicator(self, ci, wi):
        """Update the modifier indicator label for a specific word."""
        if ci < len(self._component_widgets) and wi < len(self._component_widgets[ci].get('indicators', [])):
            mods = self._component_data[ci]['words'][wi]['mods']
            parts = [v for k, v in self._MOD_DISPLAY.items() if mods.get(k)]
            text = ' '.join(parts)
            ind = self._component_widgets[ci]['indicators'][wi]
            ind.setText(text)
            ind.setVisible(bool(text))

    def _on_modifier_changed(self):
        """Save modifier state to the active word's data."""
        if self._updating_modifiers or self._active_word is None:
            return
        ci, wi = self._active_word
        if ci >= len(self._component_data):
            return
        mods = {
            'prefix': self.chk_prefix.isChecked(),
            'suffix': self.chk_suffix.isChecked(),
            'wildcard_prefix': self.chk_wild_start.isChecked(),
            'wildcard_suffix': self.chk_wild_end.isChecked(),
            'plene': self.chk_plene.isChecked(),
            'negation': self.chk_negation.isChecked(),
            'line_start': self.chk_line_start.isChecked(),
            'line_end': self.chk_line_end.isChecked(),
        }
        self._component_data[ci]['words'][wi]['mods'] = mods
        self._update_mod_indicator(ci, wi)
        self._update_preview()

    def _on_word_text_changed(self, text):
        """Sync QLineEdit text back to component data and update preview."""
        sender = self.sender()
        if sender is None:
            return
        for ci, cw in enumerate(self._component_widgets):
            for wi, inp in enumerate(cw['inputs']):
                if inp is sender:
                    self._component_data[ci]['words'][wi]['text'] = text
                    self._update_preview()
                    return

    def _update_preview(self):
        """Regenerate syntax from current state and update preview label."""
        # Build components list in generate_tabular_syntax format
        components = []
        for ci, comp in enumerate(self._component_data):
            words = []
            for wi, word_data in enumerate(comp['words']):
                # Only include words from visible slots
                if ci < len(self._component_widgets) and wi < self._component_widgets[ci]['visible_words']:
                    words.append({
                        'text': word_data.get('text', ''),
                        'mods': word_data.get('mods', {}),
                    })
            components.append({'words': words})

        # Build distances list
        distances = [s.value() for s in self._distance_spinners]

        # Get scope
        if self._rb_lines.isChecked():
            scope = 'lines'
        elif self._rb_within_doc.isChecked():
            scope = 'within_document'
        else:
            scope = 'word_range'

        try:
            syntax, negated = generate_tabular_syntax(components, distances, scope)
            self._syntax = syntax
            self._negated_words = negated
        except Exception:
            self._syntax = ''  # Syntax parse failed; reset to empty
            self._negated_words = []

        self._preview_label.setText(self._syntax if self._syntax else "")

    def _clear_all(self):
        """Reset all inputs, modifiers, spinners, and components to initial state."""
        # Remove extra components (keep only initial 2)
        while len(self._component_widgets) > self._initial_components:
            idx = len(self._component_widgets) - 1
            cw = self._component_widgets.pop(idx)
            cw['frame'].setParent(None)
            cw['frame'].deleteLater()
            self._component_data.pop(idx)

        # Remove extra distance spinners
        while len(self._distance_spinners) > self._initial_components - 1:
            self._distance_spinners.pop()
            container = self._distance_containers.pop()
            container.setParent(None)
            container.deleteLater()

        # Reset remaining components
        for ci, cw in enumerate(self._component_widgets):
            for wi, inp in enumerate(cw['inputs']):
                inp.blockSignals(True)
                inp.clear()
                inp.blockSignals(False)
                inp.setVisible(wi < self._initial_words_visible)
            cw['visible_words'] = self._initial_words_visible
            self._update_add_word_visibility(ci)
            # Reset data
            self._component_data[ci] = {
                'words': [{'text': '', 'mods': {}} for _ in range(self._max_words_per_component)]
            }

        # Reset spinners
        for spinner in self._distance_spinners:
            spinner.blockSignals(True)
            spinner.setValue(0)
            spinner.blockSignals(False)

        # Reset modifiers
        self._active_word = None
        self._updating_modifiers = True
        for chk in [self.chk_prefix, self.chk_suffix, self.chk_wild_start,
                     self.chk_wild_end, self.chk_plene, self.chk_negation]:
            chk.setChecked(False)
        self._updating_modifiers = False

        # Reset scope
        self._rb_word_range.setChecked(True)

        self._update_add_component_visibility()
        self._update_preview()

    def _apply(self):
        """Generate final syntax and accept the dialog."""
        self._update_preview()
        self.accept()

    def get_syntax(self) -> str:
        """Return the generated Responsa syntax string."""
        self._update_preview()
        return self._syntax

    def get_negated_words(self) -> list:
        """Return list of words marked for exclusion."""
        self._update_preview()
        return self._negated_words

    def eventFilter(self, obj, event):
        """Catch focus events on word inputs to update modifier checkboxes."""
        if event.type() == QEvent.Type.FocusIn:
            for ci, comp in enumerate(self._component_widgets):
                for wi, inp in enumerate(comp['inputs']):
                    if inp is obj:
                        self._on_word_focus(ci, wi)
                        return super().eventFilter(obj, event)
        return super().eventFilter(obj, event)


RESET_KEEPS = ("Every setting goes back to its default, except the language, telemetry, where the data is "
               "kept and your custom variant pairs. If you click Cancel in the Settings window, the reset "
               "is undone.")


class SettingsDialog(QDialog):
    """Modal settings dialog: General, Display, Search, Data, Indexes and About."""

    FULL_CITATION = (
        "Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., "
        "Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., "
        "Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., "
        "Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). "
        "MiDRASH Automatic Transcriptions. Zenodo. "
        "https://doi.org/10.5281/zenodo.17734473"
    )

    def __init__(self, parent):
        super().__init__(parent)
        self.main_win = parent
        is_heb = CURRENT_LANG == 'he'
        self.setWindowTitle(tr("הגדרות") if is_heb else "Settings")
        # Not a fixed size: the General tab is taller than 500 px, and its layout then
        # stretched the dialog past a 1920x1080 screen at 150 % (OK and Cancel under the
        # taskbar). It scrolls instead; _fit_to_screen sizes the dialog on each opening.
        self.setMinimumSize(self.MIN_SIZE[0], self.MIN_SIZE[1])
        self.resize(650, 500)
        self._fitted = False
        self.setModal(True)
        if is_heb:
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)

        # Palette-aware colors
        pal = QApplication.palette()
        self._is_dark = pal.color(QPalette.ColorRole.Window).lightness() < 128
        self._text = pal.color(QPalette.ColorRole.Text).name()
        self._base = pal.color(QPalette.ColorRole.Base).name()
        self._muted = '#888' if self._is_dark else '#666'
        self._border = '#555' if self._is_dark else '#d0d0d0'
        self._combo_w = 140
        self._cit_bg = '#1e2a36' if self._is_dark else '#eef3f8'
        self._cit_border = '#2c3e50' if self._is_dark else '#c8d6e0'

        self.refresh_config_snapshot()

        outer = QVBoxLayout(self)
        outer.setContentsMargins(0, 0, 0, 0)

        # Six tabs (2026-12-08, the owner): General (set once), Display (how the window looks),
        # Search (the variant settings, the ⚙ beside the search box), Data and Indexes (Data &
        # Index divided in two), About. Every tab but About scrolls on a short screen.
        self._tabs = QTabWidget()
        self._general_area = self._scrolling(self._build_general_tab())
        self._display_area = self._scrolling(self._build_display_tab())
        self._search_area = self._scrolling(self._build_search_tab())
        self._data_area = self._scrolling(self._build_data_tab())
        self._indexes_area = self._scrolling(self._build_indexes_tab())
        self._scrolling_areas = (self._general_area, self._display_area, self._search_area,
                                 self._data_area, self._indexes_area)
        self._tab_keys = ('general', 'display', 'search', 'data', 'indexes', 'about')
        self._tabs.addTab(self._general_area, tr("כללי") if is_heb else "General")
        self._tabs.addTab(self._display_area, tr("Display"))
        self._tabs.addTab(self._search_area, "חיפוש" if is_heb else "Search")   # tr("Search") is the verb
        self._tabs.addTab(self._data_area, tr("Data"))
        self._tabs.addTab(self._indexes_area, tr("Indexes"))
        self._tabs.addTab(self._build_about_tab(), tr("אודות") if is_heb else "About")
        outer.addWidget(self._tabs)

        # OK / Cancel buttons. The OK/Cancel click paths route through the thin
        # GenizahGUI.apply_settings()/cancel_settings() API
        # instead of reaching into GUI internals; the dialog still owns
        # the config snapshot via _on_cancel.
        btn_layout = QHBoxLayout()
        btn_layout.setContentsMargins(12, 4, 12, 12)
        btn_layout.addStretch()
        btn_cancel = QPushButton(tr("ביטול") if is_heb else tr("Cancel"))
        btn_cancel.setFixedWidth(90)
        btn_cancel.clicked.connect(self.main_win.cancel_settings)
        btn_layout.addWidget(btn_cancel)
        btn_ok = QPushButton(tr("אישור") if is_heb else tr("OK"))
        btn_ok.setFixedWidth(90)
        btn_ok.setDefault(True)
        btn_ok.clicked.connect(self.main_win.apply_settings)
        btn_layout.addWidget(btn_ok)
        outer.addLayout(btn_layout)

    # The settings the dialog writes at once, with their defaults (refresh_config_snapshot).
    _CANCEL_DEFAULTS = (('nav_layout', 'tabs'), ('results_text_level', 0),
                        ('side_nav_expanded', True), ('show_line_numbers', True),
                        ('viewer_text_pt', 16), ('show_translations', False),
                        ('notifications_enabled', True), ('restore_mode', 'ask'),
                        ('history_limit', 20), ('image_cache_max_mb', 1024))
    MIN_SIZE = (480, 360)
    _TITLE_BAR_ALLOWANCE = 48   # the frame Windows adds above the client area, at most

    @staticmethod
    def _scrolling(page):
        """``page`` in a frameless scroll area: it scrolls when the screen is too short."""
        area = QScrollArea()
        area.setWidgetResizable(True)
        area.setFrameShape(QFrame.Shape.NoFrame)
        area.setWidget(page)
        return area

    def _fit_to_screen(self, available=None):
        """The first time: tall enough for the tallest of the scrolling tabs and wide enough for
        the widest row of any, so switching tabs does not resize it.
        Every time: no larger than the screen's free area (``available``, a QRect; the
        dialog's screen by default), where the tabs scroll instead."""
        if available is None:
            screen = self.screen() or QApplication.primaryScreen()
            if screen is None:
                return
            available = screen.availableGeometry()
        self.layout().activate()
        width, height = self.width(), self.height()
        max_height = available.height() - self._TITLE_BAR_ALLOWANCE
        if not self._fitted:
            # Every tab's page has the same rectangle: what is around it (the tab bar, the
            # buttons, the margins) is the dialog's size less the page's.
            shown = self._tabs.currentWidget()
            wants = [area.widget().sizeHint() for area in self._scrolling_areas]
            height = max(height, max(w.height() for w in wants) + height - shown.height())
            width = max(width, max(w.width() for w in wants) + width - shown.width())
            if height > max_height:       # it will scroll: room for the scroll bar
                width += self.style().pixelMetric(QStyle.PixelMetric.PM_ScrollBarExtent)
            self._fitted = True
        width = max(self.MIN_SIZE[0], min(width, available.width()))
        height = max(self.MIN_SIZE[1], min(height, max_height))
        if (width, height) != (self.width(), self.height()):
            self.resize(width, height)

    def showEvent(self, event):
        # Before QDialog.showEvent, which places the dialog over its parent with this size.
        if not event.spontaneous():
            self._fit_to_screen()
            self.refresh_data_summary()   # what is installed now, not when the dialog was built
            self.refresh_display()        # changed outside Settings since (☰, A- / A+, # Lines)
            self.refresh_search()         # the Lab settings now; Cancel last time saved nothing
            ask_again = getattr(self, '_ask_again', None)
            if ask_again is not None:
                ask_again.refresh()
            location = getattr(self, '_data_location', None)
            if location is not None:
                location.refresh()        # what the data uses now, counted off the UI thread
        super().showEvent(event)

    def refresh_data_summary(self):
        """The "Research data" box's lines, read again (``data_manager.settings_summary``)."""
        lines_box = getattr(self, '_summary_lines', None)
        if lines_box is None:
            return
        while lines_box.count():
            w = lines_box.takeAt(0).widget()
            if w is not None:
                w.setParent(None)         # gone at once, not at the next event loop pass
                w.deleteLater()
        from desktop.data_manager import settings_summary
        try:
            lines = settings_summary()
        except Exception:
            lines = []                    # its state could not be read; the manager shows it
        for words, state, installed in lines:
            line = QWidget()
            line.setObjectName("data_summary_line")
            row = QHBoxLayout(line)
            row.setContentsMargins(0, 0, 0, 0)
            row.setSpacing(8)
            icon = QLabel("\u2713" if installed else "\u2014")
            icon.setStyleSheet(("color: #27ae60; font-weight: bold;" if installed else f"color: {self._muted};")
                               + " font-size: 13px;")
            icon.setFixedWidth(16)
            row.addWidget(icon)
            row.addWidget(QLabel(words))
            row.addStretch()
            status = QLabel(state)
            status.setStyleSheet(f"color: {self._muted};")
            row.addWidget(status)
            lines_box.addWidget(line)

    def refresh_config_snapshot(self):
        """Snapshot config so Cancel can restore it. Taken again each time the
        dialog opens (GenizahGUI._open_settings_dialog): the dialog is built once
        at startup, and a snapshot from then made Cancel undo every setting
        changed since outside the dialog -- the menu layout chosen from ☰, the
        Translations button."""
        # Telemetry keys are stripped from the snapshot
        # so that save_app_config(self._config_snapshot) in _on_cancel cannot
        # overwrite them. save_app_config is additive-merge (genizah_core.py:2882-2890:
        # cfg.update(new_data) — keys absent from new_data are left untouched),
        # so omitted keys remain whatever set_consent() last wrote. DO NOT "fix" this
        # back to a full dict() — the strip is intentional.
        from desktop.telemetry import (  # noqa: PLC0415
            TELEMETRY_ENABLED_KEY, FIRST_RUN_SHOWN_KEY as _FRSKEY,
            TELEMETRY_INSTALL_ID_KEY, CONSENT_TIMESTAMP_KEY,
            CONSENT_APP_VERSION_KEY, CONSENT_UI_VERSION_KEY, IDENTIFIED_USER_KEY,
        )
        _TELEMETRY_SNAPSHOT_EXCLUDE = frozenset({
            TELEMETRY_ENABLED_KEY, _FRSKEY, TELEMETRY_INSTALL_ID_KEY,
            CONSENT_TIMESTAMP_KEY, CONSENT_APP_VERSION_KEY,
            CONSENT_UI_VERSION_KEY, IDENTIFIED_USER_KEY,
        })
        self._config_snapshot = {
            k: v for k, v in load_app_config().items()
            if k not in _TELEMETRY_SNAPSHOT_EXCLUDE
        }
        # Settings this dialog writes at once that may never have been saved:
        # Cancel puts their defaults back. save_app_config only merges, so a
        # key absent from the snapshot kept the value chosen in the dialog.
        from desktop import startup_tips  # noqa: PLC0415
        for key, default in self._CANCEL_DEFAULTS + ((startup_tips.TIPS_OFF_KEY, False),
                                                     (startup_tips.TIPS_ALL_KEY, False)):
            self._config_snapshot.setdefault(key, default)

    def _on_cancel(self):
        """Restore config snapshot and close."""
        save_app_config(self._config_snapshot)
        self.reject()

    # ── General Tab ──────────────────────────────────────────────
    def _pref_row(self, label_text, widget):
        """A label with its control right beside it."""
        row = QHBoxLayout()
        row.setSpacing(8)
        row.addWidget(QLabel(label_text))
        row.addWidget(widget)
        row.addStretch()
        return row

    @staticmethod
    def _alone(widget):
        """``widget`` on a row of its own, at the row's start."""
        row = QHBoxLayout()
        row.addWidget(widget)
        row.addStretch()
        return row

    def _build_general_tab(self):
        """What is set once: the language, what happens when the program starts, notifications,
        the history, updates and telemetry (2026-12-08, the owner: the menu, the text sizes and
        the translations went to Display, the variant settings to Search)."""
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 16, 20, 16)
        layout.setSpacing(0)

        layout.addWidget(self._section_label(tr("שפה") if CURRENT_LANG == 'he' else "Language"))
        layout.addSpacing(6)
        # Language
        self.combo_language = QComboBox()
        self.combo_language.addItems(["עברית", "English"])
        self.combo_language.setCurrentIndex(0 if CURRENT_LANG == 'he' else 1)
        self.combo_language.setFixedWidth(self._combo_w)
        self.combo_language.currentIndexChanged.connect(self.main_win._on_language_combo_changed)
        layout.addLayout(self._pref_row(tr("שפה:") if CURRENT_LANG == 'he' else "Language:", self.combo_language))
        layout.addSpacing(4)

        layout.addSpacing(8)
        layout.addWidget(self._section_label(tr("When the program starts")))
        layout.addSpacing(6)
        # Restore State
        self.main_win.combo_restore_mode = QComboBox()
        self.main_win.combo_restore_mode.addItems([tr("Ask"), tr("Always"), tr("Never")])
        restore_mode = load_app_config().get('restore_mode', 'ask')
        self.main_win.combo_restore_mode.setCurrentIndex({'ask': 0, 'always': 1, 'never': 2}.get(restore_mode, 0))
        self.main_win.combo_restore_mode.setToolTip(tr("Whether to restore previous search state on startup"))
        self.main_win.combo_restore_mode.currentIndexChanged.connect(
            lambda idx: save_app_config({'restore_mode': ['ask', 'always', 'never'][idx]})
        )
        self.main_win.combo_restore_mode.setFixedWidth(self._combo_w)
        layout.addLayout(self._pref_row(tr("Restore State:"), self.main_win.combo_restore_mode))
        layout.addSpacing(4)

        # Startup tips (desktop/startup_tips.py): the strip's own
        # "Don't show tips" turns them off; this turns them back on.
        from PyQt6.QtWidgets import QCheckBox
        from desktop import startup_tips
        self.chk_startup_tips = QCheckBox(tr("Show a tip when the program starts"))
        self.chk_startup_tips.setChecked(not startup_tips.tips_off())
        self.chk_startup_tips.toggled.connect(lambda on: startup_tips.set_tips_off(not on))
        # Every tip has been shown, or is about a feature in use.
        self.btn_tips_again = QPushButton(tr("Show all tips again"))
        self.btn_tips_again.setToolTip(tr("The tips are reset and all of them are shown again."))
        self.btn_tips_again.clicked.connect(self._show_all_tips_again)
        tips_row = QHBoxLayout()
        tips_row.addWidget(self.chk_startup_tips)
        tips_row.addSpacing(12)
        tips_row.addWidget(self.btn_tips_again)
        tips_row.addStretch()
        layout.addLayout(tips_row)
        layout.addSpacing(4)

        # The questions answered "Don't ask again" (desktop/settings_ask_again.py): asked again.
        from desktop import settings_ask_again  # noqa: PLC0415
        self._ask_again = settings_ask_again.AskAgainRow(muted=self._muted)
        layout.addLayout(self._ask_again.row)
        layout.addSpacing(8)

        sep = QFrame(); sep.setFrameShape(QFrame.Shape.HLine)
        sep.setStyleSheet(f"color: {self._border};")
        layout.addWidget(sep)
        layout.addSpacing(8)
        # Desktop Notifications
        from PyQt6.QtWidgets import QCheckBox
        self.main_win.chk_notifications = QCheckBox(tr("Desktop Notifications"))
        self.main_win.chk_notifications.setChecked(load_app_config().get('notifications_enabled', True))
        self.main_win.chk_notifications.setToolTip(tr("Flash taskbar when search completes while app is in background"))
        self.main_win.chk_notifications.stateChanged.connect(
            lambda state: save_app_config({'notifications_enabled': state == 2})
        )
        notif_row = QHBoxLayout()
        notif_row.addWidget(self.main_win.chk_notifications)
        notif_row.addStretch()
        layout.addLayout(notif_row)
        layout.addSpacing(4)

        # History Limit
        self.main_win.spin_history_limit = QSpinBox()
        self.main_win.spin_history_limit.setRange(5, 100)
        self.main_win.spin_history_limit.setValue(load_app_config().get('history_limit', 20))
        self.main_win.spin_history_limit.setToolTip(tr(
            "How many recent searches each history list keeps. Saved (starred) searches are not counted."))
        self.main_win.spin_history_limit.valueChanged.connect(
            lambda val: save_app_config({'history_limit': val})
        )
        self.main_win.spin_history_limit.setFixedWidth(80)
        layout.addLayout(self._pref_row(tr("History Limit:"), self.main_win.spin_history_limit))
        layout.addSpacing(4)

        layout.addSpacing(8)

        # — Updates —
        sep1 = QFrame(); sep1.setFrameShape(QFrame.Shape.HLine)
        sep1.setStyleSheet(f"color: {self._border};")
        layout.addWidget(sep1)
        layout.addSpacing(8)
        layout.addWidget(self._section_label(tr("עדכונים") if CURRENT_LANG == 'he' else "Updates"))
        layout.addSpacing(6)

        ver_row = QHBoxLayout()
        from desktop.data_wording import ltr
        self.main_win.lbl_version = QLabel(tr("Version: {version}").format(version=ltr(APP_VERSION)))
        self.main_win.lbl_version.setStyleSheet(f"color: {self._muted};")
        ver_row.addWidget(self.main_win.lbl_version)
        ver_row.addSpacing(12)
        self.main_win.btn_check_updates = QPushButton(tr("Check for Updates"))
        self.main_win.btn_check_updates.clicked.connect(self.main_win.check_updates_manual)
        ver_row.addWidget(self.main_win.btn_check_updates)
        ver_row.addStretch()
        layout.addLayout(ver_row)

        layout.addSpacing(12)

        # — Telemetry —
        sep = QFrame(); sep.setFrameShape(QFrame.Shape.HLine)
        sep.setStyleSheet(f"color: {self._border};")
        layout.addWidget(sep)
        layout.addSpacing(8)
        layout.addWidget(self._section_label(tr("Telemetry")))
        layout.addSpacing(6)
        # Telemetry toggle
        # Consent routes ONLY through set_consent() — never raw save_app_config.
        # Confirm-on-change → immediate set_consent(); revert on cancel-of-confirm.
        from desktop.telemetry import is_enabled as _tel_is_enabled, set_consent as _tel_set_consent  # noqa: PLC0415
        from desktop.consent_dialog import PrivacyDialog  # noqa: PLC0415

        # UI-language single string (only the one-time startup consent dialog is
        # bilingual; Settings follows CURRENT_LANG).
        _he_tel = CURRENT_LANG == 'he'
        self.chk_telemetry = QCheckBox(
            "עזרו לשפר את האפליקציה — שליחת נתוני שימוש תוך שמירה על הפרטיות"
            if _he_tel else
            "Help improve the app — send privacy-preserving usage data"
        )
        # Pitfall 5: block signals during initial setChecked to prevent spurious
        # stateChanged on dialog open.
        self.chk_telemetry.blockSignals(True)
        self.chk_telemetry.setChecked(_tel_is_enabled())
        self.chk_telemetry.blockSignals(False)

        def _on_telemetry_changed(state):
            # Read the widget directly rather than interpreting `state` as int 2 —
            # PyQt6's stateChanged may deliver a Qt.CheckState enum in newer bindings,
            # where `state == 2` is False even when checked (privacy-critical).
            new_val = self.chk_telemetry.isChecked()
            prior = _tel_is_enabled()
            if new_val == prior:
                return
            _he = CURRENT_LANG == 'he'
            if new_val:
                if _he:
                    title = "הפעלת טלמטריה?"
                    msg = (
                        "נתוני שימוש יתחילו להישלח כעת, תוך שמירה על הפרטיות.\n"
                        "אפשר לכבות בכל עת בהגדרות."
                    )
                else:
                    title = "Enable telemetry?"
                    msg = (
                        "Privacy-preserving usage data will start being sent now.\n"
                        "You can turn this off at any time in Settings."
                    )
            else:
                if _he:
                    title = "כיבוי טלמטריה?"
                    msg = (
                        "איסוף נתוני השימוש ייפסק כעת.\n"
                        "אירועים בתור יימחקו מיד."
                    )
                else:
                    title = "Disable telemetry?"
                    msg = (
                        "Privacy-preserving usage data collection will stop now.\n"
                        "Queued events will be discarded immediately."
                    )
            # Build an instance (not the static question()) so the Yes/No buttons
            # can be localized — Qt ships English standard-button text; tr() maps
            # "Yes"/"No" → "כן"/"לא" in the Hebrew UI.
            box = QMessageBox(self)
            box.setIcon(QMessageBox.Icon.Question)
            box.setWindowTitle(title)
            box.setText(msg)
            box.setStandardButtons(
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
            )
            box.setDefaultButton(QMessageBox.StandardButton.No)
            _yes_btn = box.button(QMessageBox.StandardButton.Yes)
            _no_btn = box.button(QMessageBox.StandardButton.No)
            if _yes_btn is not None:
                _yes_btn.setText(tr("Yes"))
            if _no_btn is not None:
                _no_btn.setText(tr("No"))
            box.exec()
            if box.standardButton(box.clickedButton()) == QMessageBox.StandardButton.Yes:
                _tel_set_consent(new_val)  # sole write path
                # Mid-session opt-in — re-run coordinator so
                # identify fires for the logged-in user and session_start fires
                # (once) before any subsequent usage event. The coordinator
                # lives on the main window (GenizahGUI), not on this dialog.
                if new_val:
                    mw = getattr(self, 'main_win', None)
                    fn = getattr(mw, '_run_startup_telemetry_coordinator', None)
                    if callable(fn):
                        fn()
            else:
                # Revert visual, do NOT call set_consent
                self.chk_telemetry.blockSignals(True)
                self.chk_telemetry.setChecked(prior)
                self.chk_telemetry.blockSignals(False)

        self.chk_telemetry.stateChanged.connect(_on_telemetry_changed)

        btn_privacy = QPushButton("פרטיות" if _he_tel else "Privacy details")
        btn_privacy.setFlat(True)
        btn_privacy.setCursor(Qt.CursorShape.PointingHandCursor)
        btn_privacy.setStyleSheet("color: #2563eb; text-decoration: underline; border: none;")
        btn_privacy.clicked.connect(lambda: PrivacyDialog(self).exec())

        telemetry_row = QHBoxLayout()
        telemetry_row.addWidget(self.chk_telemetry)
        telemetry_row.addSpacing(8)
        telemetry_row.addWidget(btn_privacy)
        telemetry_row.addStretch()
        layout.addLayout(telemetry_row)
        layout.addSpacing(12)

        # Every setting of this window back to its default (2026-12-08, the owner), but what is
        # the user's own: the language, telemetry, where the data is kept, the custom pairs.
        sep = QFrame(); sep.setFrameShape(QFrame.Shape.HLine)
        sep.setStyleSheet(f"color: {self._border};")
        layout.addWidget(sep)
        layout.addSpacing(8)
        reset_row = QHBoxLayout()
        self.btn_reset_defaults = QPushButton(tr("Restore default settings..."))
        self.btn_reset_defaults.setObjectName("btn_reset_defaults")
        self.btn_reset_defaults.setToolTip(tr(RESET_KEEPS))
        self.btn_reset_defaults.clicked.connect(lambda: self.reset_to_defaults())
        reset_row.addWidget(self.btn_reset_defaults)
        reset_row.addStretch()
        layout.addLayout(reset_row)

        layout.addStretch()
        return page

    def reset_to_defaults(self, confirm=None) -> bool:
        """"Restore default settings...": after a question (``confirm``: tests answer it), every
        setting of this window back to its default -- General, Display, Search (its defaults and
        the variant settings, Lab Mode's weights included), the image cache's limit, the questions
        answered "Do not ask again" -- applied at once as the controls do, so Cancel undoes it. Kept:
        the language, telemetry (consent is written only through ``set_consent``), where the data
        is kept, and the custom variant pairs."""
        if confirm is None:
            confirm = self._confirm_reset
        if not confirm():
            return False
        from desktop import settings_ask_again, startup_tips  # noqa: PLC0415
        from desktop.settings_search_tab import DEFAULT_KEYS  # noqa: PLC0415
        values = dict(self._CANCEL_DEFAULTS)
        values[startup_tips.TIPS_OFF_KEY] = False
        values.update({key: None for key, _today in DEFAULT_KEYS.values()})
        save_app_config(values)
        settings_ask_again.ask_again(save_app_config)
        # The window follows at once, as when each control is changed.
        main = self.main_win
        for name, arg in (('set_nav_layout', values['nav_layout']),
                          ('set_results_text_level', values['results_text_level'])):
            fn = getattr(main, name, None)
            if callable(fn):
                fn(arg)
        self._set_side_names(values['side_nav_expanded'])
        self._set_line_numbers(values['show_line_numbers'])
        try:
            from desktop.result_dialog import reading_text_size  # noqa: PLC0415
            reading_text_size().set(values['viewer_text_pt'])
        except Exception:  # noqa: BLE001 - a preference, never worth an error
            logger.debug("Resetting the transcription size failed", exc_info=True)
        trans = getattr(main, 'chk_show_translations', None)
        if trans is not None and hasattr(trans, 'isChecked') and trans.isChecked():
            trans.setChecked(False)               # its handler syncs the Translations buttons
        # The controls show it.
        for name, setter, value in (
                ('combo_nav_layout', 'setCurrentIndex', 0), ('combo_results_text', 'setCurrentIndex', 0)):
            widget = getattr(self, name, None)
            if widget is not None:
                widget.blockSignals(True)
                getattr(widget, setter)(value)
                widget.blockSignals(False)
        for widget, setter, value in (
                (getattr(main, 'combo_restore_mode', None), 'setCurrentIndex', 0),
                (getattr(main, 'spin_history_limit', None), 'setValue', values['history_limit']),
                (getattr(main, 'chk_notifications', None), 'setChecked', values['notifications_enabled']),
                (getattr(self, 'chk_startup_tips', None), 'setChecked', True)):
            if widget is not None and hasattr(widget, 'blockSignals'):
                widget.blockSignals(True)
                getattr(widget, setter)(value)
                widget.blockSignals(False)
        self.refresh_display()
        ask_again = getattr(self, '_ask_again', None)
        if ask_again is not None:
            ask_again.refresh()
        panel = getattr(self, '_search_panel', None)
        if panel is not None:
            panel.reset_to_defaults(load_app_config())
        return True

    def _confirm_reset(self) -> bool:
        box = QMessageBox(self)
        box.setIcon(QMessageBox.Icon.Question)
        box.setWindowTitle(tr("Restore default settings?"))
        box.setText(tr(RESET_KEEPS))
        box.setStandardButtons(QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
        box.setDefaultButton(QMessageBox.StandardButton.No)
        for button, text in ((QMessageBox.StandardButton.Yes, tr("Yes")), (QMessageBox.StandardButton.No, tr("No"))):
            if box.button(button) is not None:
                box.button(button).setText(text)
        box.exec()
        return box.standardButton(box.clickedButton()) == QMessageBox.StandardButton.Yes

    # ── Display Tab ──────────────────────────────────────────────
    def _build_display_tab(self):
        """How the window looks, each applied at once: the menu, the text sizes, line numbers,
        translations. The side menu's names, the transcription's size and line numbers are also
        changed where they are (the side menu's ☰, Browse's A- / A+ and # Lines): both places
        write the same setting, and _open_settings_dialog shows the current one."""
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 16, 20, 16)
        layout.setSpacing(0)

        # Menu layout: the tab bar, or the side menu. Applied at once.
        self.combo_nav_layout = QComboBox()
        self.combo_nav_layout.addItems([tr("Tabs at the top"), tr("Side menu")])
        self.combo_nav_layout.setCurrentIndex(
            1 if load_app_config().get('nav_layout') == 'side' else 0)
        self.combo_nav_layout.setFixedWidth(self._combo_w)
        self.combo_nav_layout.currentIndexChanged.connect(
            lambda idx: self.main_win.set_nav_layout(('tabs', 'side')[idx]))
        layout.addLayout(self._pref_row(tr("Menu:"), self.combo_nav_layout))
        layout.addSpacing(4)

        # The side menu: names beside the icons, or icons only (its ☰ switches it too).
        self.chk_side_names = QCheckBox(tr("Side menu: names beside the icons"))
        self.chk_side_names.setObjectName("chk_side_names")
        self.chk_side_names.setChecked(bool(load_app_config().get('side_nav_expanded', True)))
        self.chk_side_names.toggled.connect(self._set_side_names)
        layout.addLayout(self._alone(self.chk_side_names))
        layout.addSpacing(4)

        # Text size of the result lists. Applied at once.
        self.combo_results_text = QComboBox()
        self.combo_results_text.addItems([tr("Normal"), tr("Large"), tr("Larger"), tr("Largest")])
        self.combo_results_text.setCurrentIndex(
            max(0, min(3, int(load_app_config().get('results_text_level', 0) or 0))))
        self.combo_results_text.setFixedWidth(self._combo_w)
        self.combo_results_text.setToolTip(tr(
            "The text in the search, parallels, identification and list results. "
            "Also Ctrl+= and Ctrl+-, and Ctrl+0 for normal. The transcription has "
            "its own A- / A+ buttons."))
        self.combo_results_text.currentIndexChanged.connect(self.main_win.set_results_text_level)
        layout.addLayout(self._pref_row(tr("Text size in result lists:"), self.combo_results_text))
        layout.addSpacing(4)

        # The transcription's text size: the Manuscript Viewer's and Browse's A- / A+.
        layout.addLayout(self._reading_size_row())
        layout.addSpacing(4)

        # Line numbers beside the transcription (Browse's and the viewer's # Lines).
        self.chk_line_numbers = QCheckBox(tr("Line numbers in the transcription"))
        self.chk_line_numbers.setObjectName("chk_line_numbers")
        from desktop.widgets.line_number_text_edit import is_line_numbers_enabled  # noqa: PLC0415
        self.chk_line_numbers.setChecked(is_line_numbers_enabled())
        self.chk_line_numbers.toggled.connect(self._set_line_numbers)
        layout.addLayout(self._alone(self.chk_line_numbers))
        layout.addSpacing(4)

        # Show Translations toggle
        self.main_win.chk_show_translations = QCheckBox(tr("Show translations"))
        self.main_win.chk_show_translations.setChecked(load_app_config().get('show_translations', False))
        self.main_win.chk_show_translations.setToolTip(tr("Show translated descriptions when available"))
        def _on_settings_trans_changed(state):
            checked = state == 2
            save_app_config({'show_translations': checked})
            _label = tr('Translations ON') if checked else tr('Translations OFF')
            if hasattr(self.main_win, 'btn_b_translations'):
                self.main_win.btn_b_translations.setChecked(checked)
                self.main_win.btn_b_translations.setText(_label)
            if hasattr(self.main_win, 'btn_search_translations'):
                self.main_win.btn_search_translations.setChecked(checked)
                self.main_win.btn_search_translations.setText(_label)
        self.main_win.chk_show_translations.stateChanged.connect(_on_settings_trans_changed)
        trans_row = QHBoxLayout()
        trans_row.addWidget(self.main_win.chk_show_translations)
        trans_row.addStretch()
        layout.addLayout(trans_row)

        layout.addSpacing(4)

        layout.addStretch()
        return page

    def _set_side_names(self, on):
        """The side menu's names beside its icons, or icons only: applied and remembered, as its ☰ does."""
        save_app_config({'side_nav_expanded': bool(on)})
        nav = getattr(self.main_win, 'side_nav', None)
        if nav is not None and hasattr(nav, 'set_expanded'):
            nav.set_expanded(bool(on))

    def _reading_size_row(self):
        """"Text size in the transcription:" A- A+ and the size: the one size the Manuscript Viewer
        and Browse share (desktop/result_dialog.py reading_text_size), which follow at once."""
        from desktop.result_dialog import (  # noqa: PLC0415
            TEXT_PT_MAX, TEXT_PT_MIN, TEXT_PT_STEP, reading_text_size,
        )
        size = reading_text_size()
        self.btn_reading_smaller = QPushButton("A−")
        self.btn_reading_smaller.setObjectName("btn_reading_smaller")
        self.btn_reading_larger = QPushButton("A+")
        self.btn_reading_larger.setObjectName("btn_reading_larger")
        for button in (self.btn_reading_smaller, self.btn_reading_larger):
            button.setFixedWidth(40)
        self.lbl_reading_size = QLabel("")
        self.lbl_reading_size.setStyleSheet(f"color: {self._muted};")

        def show(pt):
            from desktop.data_wording import ltr  # noqa: PLC0415
            self.lbl_reading_size.setText(ltr(f"{pt} pt"))
            self.btn_reading_smaller.setEnabled(pt > TEXT_PT_MIN)
            self.btn_reading_larger.setEnabled(pt < TEXT_PT_MAX)

        self.btn_reading_smaller.clicked.connect(lambda: size.set(size.value() - TEXT_PT_STEP))
        self.btn_reading_larger.clicked.connect(lambda: size.set(size.value() + TEXT_PT_STEP))
        size.changed.connect(show)
        self._show_reading_size = lambda: show(size.value())
        self._show_reading_size()
        row = QHBoxLayout()
        row.setSpacing(8)
        row.addWidget(QLabel(tr("Text size in the transcription:")))
        row.addWidget(self.btn_reading_smaller)
        row.addWidget(self.btn_reading_larger)
        row.addWidget(self.lbl_reading_size)
        row.addStretch()
        return row

    def _set_line_numbers(self, on):
        """Line numbers beside the transcription: remembered, and Browse's # Lines and gutter follow
        at once (a viewer window already open follows at its next # Lines or opening)."""
        from desktop.widgets.line_number_text_edit import (  # noqa: PLC0415
            refresh_visibility, set_line_numbers_enabled,
        )
        set_line_numbers_enabled(bool(on))
        button = getattr(self.main_win, 'btn_b_line_numbers', None)
        if button is not None and hasattr(button, 'setChecked'):
            button.setChecked(bool(on))
        text = getattr(self.main_win, 'browse_text', None)
        if text is not None:
            refresh_visibility(text)

    def refresh_display(self):
        """The Display tab's controls as the settings are now: they are also changed outside
        Settings (the side menu's ☰, Browse's A- / A+ and # Lines, the Translations buttons)."""
        cfg = load_app_config()
        for name, value in (('chk_side_names', bool(cfg.get('side_nav_expanded', True))),
                            ('chk_line_numbers', bool(cfg.get('show_line_numbers', True)))):
            box = getattr(self, name, None)
            if box is not None:
                box.blockSignals(True)
                box.setChecked(value)
                box.blockSignals(False)
        trans = getattr(self.main_win, 'chk_show_translations', None)
        if trans is not None and hasattr(trans, 'blockSignals'):
            trans.blockSignals(True)
            trans.setChecked(bool(cfg.get('show_translations', False)))
            trans.blockSignals(False)
        show = getattr(self, '_show_reading_size', None)
        if show is not None:
            show()
        limit = getattr(self, '_image_cache_limit', None)
        if limit is not None:
            limit.refresh()               # Cancel restored the setting, not the spin box

    # ── Search Tab ───────────────────────────────────────────────
    def _build_search_tab(self):
        """The variant search settings (desktop/settings_search_tab.py): filled from the Lab
        settings each time Settings opens, saved on OK."""
        from desktop.settings_search_tab import SearchSettingsPanel  # noqa: PLC0415
        self._search_panel = SearchSettingsPanel(
            open_scoring=self._open_scoring,
            open_help=lambda *a, **k: self.main_win.open_help_center(*a, **k))
        return self._search_panel

    def _lab_settings(self):
        engine = getattr(self.main_win, 'lab_engine', None)
        return getattr(engine, 'settings', None) if engine is not None else None

    def refresh_search(self):
        """The Search tab from the Lab settings as they are now (none yet: the tab stays off)."""
        panel = getattr(self, '_search_panel', None)
        if panel is not None:
            panel.load(self._lab_settings())
            panel.load_defaults(load_app_config())

    def save_search(self) -> bool:
        """OK: the Search tab's settings saved, and the search bar told (GenizahGUI.apply_settings)."""
        panel = getattr(self, '_search_panel', None)
        return bool(panel is not None and panel.save(save_app_config))

    def _open_scoring(self):
        """Lab Mode's Advanced Scoring, over Settings (it saves its own weights)."""
        engine = getattr(self.main_win, 'lab_engine', None)
        if engine is None:
            return None
        dlg = LabScoringDialog(self, engine)
        dlg.exec()
        return dlg

    def show_tab(self, name):
        """Bring a tab to the front by its key: 'general', 'display', 'search', 'data', 'indexes', 'about'."""
        index = self._tab_keys.index(name) if name in self._tab_keys else 0
        self._tabs.setCurrentIndex(index)

    # ── Data Tab ─────────────────────────────────────────────────
    def _build_data_tab(self):
        """Where the data is kept, the research data, the image cache. Data & Index became Data and
        Indexes on 2026-12-08 (the owner)."""
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 16, 20, 16)
        layout.setSpacing(0)

        # Where the data is kept: the folder, what it uses, its drive's free space
        # (desktop/data_location_box.py); counted again each time the dialog opens. "Move to
        # another drive..." asks for a move, which runs at the next start.
        box, lay = self._data_box(tr("Where the data is kept"))
        from desktop import data_location_box  # noqa: PLC0415
        self._data_location = data_location_box.fill(lay, box, muted=self._muted,
                                                     move=self._ask_data_move)
        layout.addWidget(box)
        layout.addSpacing(8)

        # What is installed, with the Data Manager, where every item is downloaded, updated,
        # checked or removed (after the clean-machine test, 2026-12-07); the indexes this computer
        # builds are on the Indexes tab.
        box, lay = self._data_box(tr("Research data"))
        # Filled again each time the dialog opens and when the Data Manager closes: the dialog is
        # built once at startup, before the first run installs anything (refresh_data_summary).
        self._summary_lines = QVBoxLayout()
        self._summary_lines.setSpacing(6)
        lay.addLayout(self._summary_lines)
        self.refresh_data_summary()
        manage_row = QHBoxLayout()
        btn_manage = QPushButton(tr("Manage data..."))
        btn_manage.setObjectName("btn_manage_data")
        btn_manage.clicked.connect(lambda: self._open_data_manager())
        manage_row.addWidget(btn_manage)
        hint = QLabel(tr("Download, update, check or remove each item, or install from a file."))
        hint.setWordWrap(True)
        hint.setStyleSheet(f"color: {self._muted};")
        manage_row.addWidget(hint, 1)
        lay.addLayout(manage_row)
        layout.addWidget(box)
        layout.addSpacing(8)

        box, lay = self._data_box(None)
        from desktop.image_cache_settings import image_cache_limit_row, image_cache_row  # noqa: PLC0415
        lay.addLayout(image_cache_row(self))
        # The cache's cap (2026-12-08, the owner): saved as it changes, as the other settings are.
        self._image_cache_limit = image_cache_limit_row(self, load=load_app_config, save=save_app_config)
        lay.addLayout(self._image_cache_limit)
        layout.addWidget(box)

        # The server route /api/visual_similarity_db was removed on 2026-09-25; any future download needs a new, rate-limited delivery path, so do not re-enable this as is.
        # — Visual Similarity Download — deferred (nginx proxy_max_temp_file_size blocks 1.3GB)
        # TODO: re-enable after fixing nginx config for large file downloads

        layout.addStretch()
        return page

    # ── Indexes Tab ──────────────────────────────────────────────
    def _build_indexes_tab(self):
        """The indexes built on this computer: the search index, the letter-level index and My
        Library's. Built after Data: the main window's buttons it makes (btn_build_index and the
        rest) are made after the Research data box, as before."""
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 16, 20, 16)
        layout.setSpacing(0)

        box, lay = self._data_box(tr("Indexes built on this computer"))
        self.main_win.btn_build_index = QPushButton(tr("Build / Rebuild"))
        self.main_win.btn_build_index.setObjectName("btn_build_index")
        self.main_win.btn_build_index.clicked.connect(self.main_win.run_indexing)
        self.main_win.btn_build_index.setEnabled(False)
        lay.addLayout(self._index_row(
            tr("Search index"),
            tr("Usually downloaded. Building it here reads the transcriptions and takes a while."),
            self.main_win.btn_build_index))
        # Which format the index on this computer has: filled once
        # the index is open, and again after a rebuild (GenizahGUI._show_index_format).
        self.main_win.lbl_index_format = QLabel("")
        self.main_win.lbl_index_format.setWordWrap(True)
        self.main_win.lbl_index_format.setStyleSheet(f"color: {self._muted}; font-size: 11px;")
        lay.addWidget(self.main_win.lbl_index_format)
        if hasattr(self.main_win, '_show_index_format'):
            self.main_win._show_index_format()
        # The letter-level (passage) index: stored on main_win, disabled at creation and enabled in
        # on_startup_finished's shared block, as btn_build_index is.
        # What a build here needs free, from the transcriptions on this computer: the figure its
        # preflight refuses on, rounded up (passage_lifecycle.corpus_build_need_gb).
        from desktop import passage_lifecycle
        build_need = passage_lifecycle.corpus_build_need_gb()
        self.main_win.btn_build_passage_index = QPushButton(tr("Build / Rebuild"))
        self.main_win.btn_build_passage_index.setObjectName("btn_build_passage_index")
        self.main_win.btn_build_passage_index.setToolTip(tr(
            "Builds the index used by letter-level search, from the "
            "transcriptions already on this computer. Needs about {} GB free "
            "while it runs; the finished index is about 3.5 GB.").format(build_need))
        self.main_win.btn_build_passage_index.clicked.connect(
            self.main_win.run_passage_index_build)
        self.main_win.btn_build_passage_index.setEnabled(False)
        # Usually downloaded since 2026-12-07 (desktop/passage_download.py): the Data Manager at its
        # row, which offers Download, Update or Repair as the list and the disk allow.
        self.btn_download_passage_index = QPushButton(tr("Download..."))
        self.btn_download_passage_index.setObjectName("btn_download_passage_index")
        self.btn_download_passage_index.clicked.connect(
            lambda: self._open_data_manager(focus='letter-level-index'))
        lay.addLayout(self._index_row(
            tr("Letter-level index"),
            tr("Usually downloaded. Building it here reads the transcriptions: about 10 minutes, with about {} GB "
               "free while it runs; the index is about 3.5 GB.").format(build_need),
            self.btn_download_passage_index, self.main_win.btn_build_passage_index))
        # The My Library letter-level index: the same gate (enabled once startup completes).
        self.main_win.btn_build_local_passage_index = QPushButton(tr("Build / Rebuild"))
        self.main_win.btn_build_local_passage_index.setObjectName("btn_build_local_passage_index")
        self.main_win.btn_build_local_passage_index.setToolTip(tr(
            "Builds the index used by letter-level search in My Library, "
            "from the texts My Library has already extracted. It does not "
            "update by itself: rebuild it when My Library changes."))
        self.main_win.btn_build_local_passage_index.clicked.connect(
            lambda: self.main_win.run_local_passage_index_build())
        self.main_win.btn_build_local_passage_index.setEnabled(
            bool(getattr(self.main_win, 'startup_complete', False)))
        lay.addLayout(self._index_row(
            tr("Letter-level index for My Library"),
            tr("For the texts in My Library. It does not update by itself: rebuild it after My Library changes."),
            self.main_win.btn_build_local_passage_index))
        self.main_win.index_progress = QProgressBar()
        self.main_win.index_progress.setVisible(False)
        lay.addWidget(self.main_win.index_progress)
        layout.addWidget(box)
        layout.addSpacing(8)

        layout.addStretch()
        return page

    def _start_vs_download(self):
        """Start downloading the full visual_similarity.db with robustness checks."""
        from shared import data_location
        dest_dir = data_location.data_dir()
        server_url = "https://genizahsearch.com"
        self._vs_download_btn.setEnabled(False)
        self._vs_download_btn.setText(tr("Downloading..."))
        self._vs_download_progress.setVisible(True)
        self._vs_download_progress.setRange(0, 100)
        self._vs_download_progress.setValue(0)
        self._vs_download_status.setText(tr("Downloading..."))

        self._vs_dl_thread = VSDownloadThread(server_url, dest_dir, self)
        self._vs_dl_thread.progress.connect(self._on_vs_download_progress)
        self._vs_dl_thread.finished.connect(self._on_vs_download_complete)
        self._vs_dl_thread.error.connect(self._on_vs_download_error)
        self._vs_dl_thread.start()

    def _on_vs_download_progress(self, downloaded, total):
        if total > 0:
            pct = int(downloaded * 100 / total)
            self._vs_download_progress.setValue(pct)
            mb_done = downloaded / (1024 * 1024)
            mb_total = total / (1024 * 1024)
            self._vs_download_status.setText(f"{mb_done:.0f} / {mb_total:.0f} MB ({pct}%)")

    def _on_vs_download_complete(self, path):
        self._vs_download_btn.setEnabled(True)
        self._vs_download_btn.setText(tr("Download complete"))
        self._vs_download_progress.setValue(100)
        self._vs_download_status.setText(f"\u2713 {tr('Download complete')}")
        self._vs_download_status.setStyleSheet("color: #27ae60; font-size: 11px;")
        # Reset service singleton to pick up new local DB
        from shared.visual_similarity_service import reset_vs_service
        reset_vs_service()

    def _on_vs_download_error(self, error_msg):
        self._vs_download_btn.setEnabled(True)
        self._vs_download_btn.setText(tr("Download full visual similarity database"))
        self._vs_download_progress.setVisible(False)
        self._vs_download_status.setText(f"\u2717 {tr('Download failed')}: {error_msg}")
        self._vs_download_status.setStyleSheet("color: #e74c3c; font-size: 11px;")

    # ── About Tab ────────────────────────────────────────────────
    def _build_about_tab(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 16, 20, 16)
        layout.setSpacing(8)

        about_html_en = f"""
        <style>
            h3 {{ margin-bottom: 2px; margin-top: 10px; }}
            p {{ margin-top: 4px; margin-bottom: 4px; line-height: 1.4; }}
            a {{ color: #2980b9; text-decoration: none; }}
        </style>
        <div style='font-family: Arial; font-size: 12px; color: {self._text};'>
            <div style='text-align:center;'>
                <h2 style='margin-bottom:4px;'>Dicta Genizah Search Pro {APP_VERSION}</h2>
                <p style='color: {self._muted};'>Developed by Hillel Gershuni
                (<a href='mailto:gershuni@gmail.com'>gershuni@gmail.com</a>)</p>
                <p>Web: <a href='https://genizahsearch.com'>GenizahSearch.com</a> &mdash; Dicta Genizah Search</p>
            </div>
            <hr>
            <h3>Dedicated to the memory of our beloved teacher, Prof. Menachem Kahana z"l</h3>

            <h3>Credits</h3>
            <p>This tool was built with the coding assistance of <b>Claude</b> (Anthropic),
            <b>Gemini</b> (Google), and <b>ChatGPT</b> (OpenAI).</p>
            <p>Many thanks to Prof. Moshe Koppel and <a href='https://dicta.org.il/'>Dicta</a>
            for their generous support and guidance.</p>
            <p>Thanks also to Avi Shmidman, Josh Guedalia, Elisha Rosenzweig, Ephraim Meiri,
            Elazar Gershuni, Itai Kagan, Elnatan Chen, and Adiel Breuer
            for their advice and support.</p>
            <p>Searching in local files ("My Library" feature) was inspired by Yehuda Seewald's GenizahLocal prototype.</p>
            <h3>Local Index Cache Privacy</h3>
            <p>Your indexed document text is stored in <code>local_index.sqlite3</code> inside your LOCAL index folder.
            The text is compressed with <b>zstd</b> (compression, not encryption).
            This cached data is <b>never uploaded</b> to GenizahSearch servers.
            For at-rest encryption, use OS-level disk encryption (BitLocker / FileVault).</p>

            <h3>Data Source &amp; Acknowledgments</h3>
            <p>This software is built on the transcription dataset produced by the <b>MiDRASH Project</b>.
            I am grateful to the project leaders &ndash; Daniel Stoekl Ben Ezra, Marina Rustow,
            Nachum Dershowitz, Avi Shmidman, and Judith Olszowy-Schlanger &ndash; and to
            Tsafra Siew and Yitzchak Gila from the National Library of Israel.
            Many thanks also to the rest of the project team: Luigi Bambaci, Benjamin Kiessling,
            Hayim Lapin, Nurit Ezer, Elena Lolli, Berat Kurar Barakat, Sharva Gogawale,
            Moshe Lavee, Vered Raziel Kretzmer, and Daria Vasyutinsky Shapira.</p>
            <p>Making such a complex and valuable dataset freely available to the public is a
            significant step for Open Science, and I deeply appreciate their generosity.</p>

            <h3>License</h3>
            <p>The underlying dataset is licensed under the Creative Commons Attribution 4.0
            International (<a href='https://creativecommons.org/licenses/by/4.0/'>CC BY 4.0</a>) license.</p>

            <h3>Citation</h3>
            <p style='background-color: {self._cit_bg}; border: 1px solid {self._cit_border};
               border-radius: 4px; padding: 8px; font-size: 11px;'>
            If you use these results in your research, please cite:<br>
            <b>{self.FULL_CITATION}</b></p>
        </div>
        """
        about_txt = tr("ABOUT_HTML") if CURRENT_LANG == 'he' else about_html_en
        browser = QTextBrowser()
        browser.setHtml(about_txt)
        browser.setOpenExternalLinks(True)
        browser.setStyleSheet("border: none; background: transparent;")
        layout.addWidget(browser)

        # Telemetry disclosure block below the About QTextBrowser.
        # Single-language per UI (CURRENT_LANG) — only the one-time startup consent
        # dialog is bilingual; Settings/About follow the interface language.
        _tel_style = """
        <style>
            h3 { margin-bottom: 2px; margin-top: 8px; font-size: 12px; }
            p { margin-top: 3px; margin-bottom: 3px; line-height: 1.4; font-size: 11px; }
            ul { margin: 3px 0; padding-left: 18px; font-size: 11px; }
        </style>
        """
        if CURRENT_LANG == 'he':
            telemetry_disclosure_html = _tel_style + f"""
        <div dir='rtl' style='font-family: Arial; font-size: 11px; color: {self._text};'>
            <hr style='border:0; border-top:1px solid {self._border}; margin: 4px 0 8px 0;'>
            <h3 style='font-size:12px;'>טלמטריית שימוש</h3>
            <p>האפליקציה שולחת באופן אופציונלי <b>נתוני שימוש</b> (תוך שמירה על הפרטיות) לשיפורה.
            טלמטריה היא <b>הצטרפות בלבד</b> — שום דבר לא נשלח אלא אם כן תפעילו זאת
            בהגדרות &larr; כללי &larr; טלמטריה.</p>
            <p><b>מה נשלח:</b> ספירות תכונות (ללא תוכן), גרסת האפליקציה ומערכת ההפעלה,
            קטגוריות זמן תגובה, סימני קריסה (סוג השגיאה בלבד).</p>
            <p><b>מה לעולם לא נשלח:</b> שאילתות החיפוש שלכם, נתיבי קבצים ושמות קבצים
            מ&#x2018;הספרייה שלי&#x2019;, שמכם או כתובת הדוא&#x05F4;ל. כשאתם מחוברים,
            המזהה היחיד הוא ה-<code>user.id</code> הפסאודו-אנונימי של Supabase — כמו באתר.</p>
            <p>הנתונים מעובדים על ידי
            <a href='https://posthog.com/privacy'>PostHog</a> (אזור האיחוד האירופי) ודיקטה.</p>
        </div>
        """
        else:
            telemetry_disclosure_html = _tel_style + f"""
        <div dir='ltr' style='font-family: Arial; font-size: 11px; color: {self._text};'>
            <hr style='border:0; border-top:1px solid {self._border}; margin: 4px 0 8px 0;'>
            <h3 style='font-size:12px;'>Usage Telemetry</h3>
            <p>This app optionally sends <b>privacy-preserving usage data</b> to help improve it.
            Telemetry is <b>opt-in only</b> — nothing is sent unless you enable it in Settings
            &rarr; General &rarr; Telemetry.</p>
            <p><b>What IS sent:</b> feature counts (no content), app &amp; OS version,
            performance timing buckets, crash signals (exception type only).</p>
            <p><b>What is NEVER sent:</b> your search queries, My Library file paths or
            filenames, your name or email. When logged in, the only identity attached is your
            bare Supabase <code>user.id</code> — a pseudonymous identifier, the same one
            the website already uses.</p>
            <p>Data is processed by
            <a href='https://posthog.com/privacy'>PostHog</a> (EU region) and Dicta.</p>
        </div>
        """
        tel_browser = QTextBrowser()
        tel_browser.setHtml(telemetry_disclosure_html)
        tel_browser.setOpenExternalLinks(True)
        tel_browser.setStyleSheet("border: none; background: transparent;")
        tel_browser.setMaximumHeight(200)
        layout.addWidget(tel_browser)

        # "Privacy details" button to open the canonical bilingual PrivacyDialog
        from desktop.consent_dialog import PrivacyDialog  # noqa: PLC0415
        btn_privacy_about = QPushButton("פרטיות" if CURRENT_LANG == 'he' else "Privacy details")
        btn_privacy_about.setFlat(True)
        btn_privacy_about.setCursor(Qt.CursorShape.PointingHandCursor)
        btn_privacy_about.setStyleSheet("color: #2563eb; text-decoration: underline; border: none;")
        btn_privacy_about.clicked.connect(lambda: PrivacyDialog(self).exec())
        privacy_row = QHBoxLayout()
        privacy_row.addWidget(btn_privacy_about)
        privacy_row.addStretch()
        layout.addLayout(privacy_row)

        return page

    # ── Helpers ───────────────────────────────────────────────────
    def _show_all_tips_again(self):
        """A round of every tip, from the first; the first is on the strip at once."""
        from desktop import startup_tips  # noqa: PLC0415
        startup_tips.show_all_again()
        self.chk_startup_tips.blockSignals(True)
        self.chk_startup_tips.setChecked(True)
        self.chk_startup_tips.blockSignals(False)
        show_next = getattr(self.main_win, '_show_next_tip', None)
        if show_next is not None:
            show_next()

    def _ask_data_move(self):
        """"Move to another drive...": the questions (desktop/data_move_ask.py); a move asked for
        closes Settings and the program, which moves the data as it starts again."""
        from desktop import data_move_ask  # noqa: PLC0415
        return data_move_ask.ask(self, restart=lambda: data_move_ask.restart_program(self, self.main_win))

    def _open_data_manager(self, focus=None):
        from desktop.data_manager import open_data_manager
        dlg = open_data_manager(self.main_win, focus=focus, over=self)   # in front of Settings, closed first
        finished = getattr(dlg, 'finished', None)
        if finished is not None:
            finished.connect(lambda *_: self.refresh_data_summary())   # what it installed or removed
        return dlg

    def _data_box(self, title):
        """A framed box of the Data and Indexes tabs, with its title; returns it and its layout."""
        box = QFrame()
        box.setObjectName("data_box")
        box.setStyleSheet(f"QFrame#data_box {{ border: 1px solid {self._border}; border-radius: 8px; }}")
        lay = QVBoxLayout(box)
        lay.setContentsMargins(14, 10, 14, 10)
        lay.setSpacing(8)
        if title:
            head = QLabel(title)
            font = head.font()
            font.setBold(True)
            head.setFont(font)
            lay.addWidget(head)
        return box, lay

    def _index_row(self, title, hint, *buttons):
        """An index built here: its name and what it is for, and its buttons."""
        row = QHBoxLayout()
        words = QVBoxLayout()
        words.setSpacing(2)
        words.addWidget(QLabel(title))
        what = QLabel(hint)
        what.setWordWrap(True)
        what.setStyleSheet(f"color: {self._muted}; font-size: 11px;")
        words.addWidget(what)
        row.addLayout(words, 1)
        for button in buttons:
            row.addWidget(button, 0, Qt.AlignmentFlag.AlignTop)
        return row

    def _section_label(self, text):
        lbl = QLabel(text)
        lbl.setStyleSheet(f"font-weight: bold; font-size: 13px; color: {self._text};")
        return lbl


def restore_display(win, cfg: dict) -> None:
    """After Cancel in Settings (``GenizahGUI.cancel_settings``): the main window shows the
    restored *cfg* again. The menu layout, the text sizes and the Display tab's other settings
    apply as they change, so Cancel puts them back on the window too."""
    from desktop.result_dialog import reading_text_size  # noqa: PLC0415
    from desktop.widgets.line_number_text_edit import (  # noqa: PLC0415
        is_line_numbers_enabled, refresh_visibility,
    )
    win._apply_nav_layout(cfg.get('nav_layout', 'tabs'))
    win._apply_results_text_level(cfg.get(win.RESULTS_TEXT_KEY, 0))
    nav = getattr(win, 'side_nav', None)
    if nav is not None:
        nav.set_expanded(bool(cfg.get('side_nav_expanded', True)))
    reading_text_size().set(reading_text_size().value())     # the views follow the restored size
    if hasattr(win, 'btn_b_line_numbers'):
        win.btn_b_line_numbers.setChecked(is_line_numbers_enabled())
        refresh_visibility(win.browse_text)
    if hasattr(win, 'chk_show_translations'):     # made by the Settings dialog, on this window
        # Its handler syncs the Translations buttons.
        win.chk_show_translations.setChecked(bool(cfg.get('show_translations', False)))
