from PyQt6.QtGui import QPalette
from PyQt6.QtWidgets import (QButtonGroup, QDialog, QVBoxLayout, QLabel, QLineEdit, QCheckBox,
                             QHBoxLayout, QPushButton, QRadioButton)
from genizah_core import tr
from shared.title_filter import MODE_LABELS, PHRASE, TITLE_MODES, WORD_MODES_HINT, title_mode


class ColumnFilterDialog(QDialog):
    """Dialog to filter a column by include/exclude text."""
    def __init__(self, parent, column_label, current_text="", exclude=False,
                 mode=PHRASE):
        """*mode*: which of the three choices under the text box is chosen -- exact phrase,
        all the words, any of the words (shared/title_filter.py)."""
        super().__init__(parent)
        self.setWindowTitle(tr("Filter {}").format(column_label))
        self.resize(420, 160)

        layout = QVBoxLayout()
        layout.addWidget(QLabel(tr("Enter text to filter this column:")))

        self.text_input = QLineEdit()
        self.text_input.setPlaceholderText(tr("Filter text..."))
        self.text_input.setText(current_text)
        layout.addWidget(self.text_input)

        self.mode_buttons = {}
        mode = title_mode(mode)
        modes_row = QHBoxLayout()
        group = QButtonGroup(self)
        for key in TITLE_MODES:
            btn = QRadioButton(tr(MODE_LABELS[key]))
            btn.setChecked(key == mode)
            group.addButton(btn)
            modes_row.addWidget(btn)
            self.mode_buttons[key] = btn
        modes_row.addStretch()
        layout.addLayout(modes_row)
        self.hint_label = QLabel(tr(WORD_MODES_HINT))
        self.hint_label.setWordWrap(True)
        # Muted like a placeholder, through the palette: no style string
        # (tests/test_desktop_stylesheet_ratchet.py).
        muted = self.hint_label.palette()
        muted.setColor(QPalette.ColorRole.WindowText, muted.color(QPalette.ColorRole.PlaceholderText))
        self.hint_label.setPalette(muted)
        layout.addWidget(self.hint_label)
        group.buttonToggled.connect(lambda *_: self._show_hint())
        self._show_hint()

        self.exclude_checkbox = QCheckBox(tr("Exclude matches (must NOT contain the text)"))
        self.exclude_checkbox.setChecked(exclude)
        layout.addWidget(self.exclude_checkbox)

        btn_row = QHBoxLayout()
        btn_row.addStretch()
        btn_cancel = QPushButton(tr("Cancel"))
        btn_cancel.clicked.connect(self.reject)
        btn_ok = QPushButton(tr("OK"))
        btn_ok.clicked.connect(self.accept)
        btn_ok.setDefault(True)
        btn_ok.setAutoDefault(True)
        btn_cancel.setAutoDefault(False)
        btn_row.addWidget(btn_cancel)
        btn_row.addWidget(btn_ok)
        layout.addLayout(btn_row)

        self.setLayout(layout)
        self._fit_height()

    def get_text(self):
        return self.text_input.text()

    def is_exclude(self):
        return self.exclude_checkbox.isChecked()

    def get_mode(self):
        """The mode chosen."""
        return next((key for key, btn in self.mode_buttons.items() if btn.isChecked()), PHRASE)

    def _show_hint(self):
        """The spaces-and-commas line shows only for the two word modes."""
        self.hint_label.setVisible(self.get_mode() != PHRASE)
        self._fit_height()

    def _fit_height(self):
        """Tall enough for the hint, which wraps to two lines in English or in large text: a
        dialog does not grow by itself for a label that wraps."""
        layout = self.layout()
        if layout is not None:
            layout.activate()
            self.resize(self.width(), max(self.height(), layout.totalHeightForWidth(self.width())))
