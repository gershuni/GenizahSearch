"""
Corrections UI Components for PyQt6 Desktop App
Integrates with the Genizah Corrections API
"""
import logging
from typing import Optional
from datetime import datetime

from PyQt6.QtWidgets import (
    QDialog, QWidget, QVBoxLayout, QHBoxLayout, QGridLayout,
    QLabel, QLineEdit, QPushButton, QTextEdit, QComboBox,
    QTableWidget, QTableWidgetItem, QGroupBox, QFrame, QMessageBox, QDoubleSpinBox, QCheckBox, QScrollArea,
    QSplitter, QListWidget, QListWidgetItem,
    QCompleter, QInputDialog, QApplication, QProgressDialog
)
from PyQt6.QtCore import Qt, pyqtSignal, QTimer
from PyQt6.QtGui import QColor, QPalette

try:
    from genizah_core import tr, CURRENT_LANG, normalize_shelfmark
except ImportError:
    def tr(text): return text
    CURRENT_LANG = 'en'
    def normalize_shelfmark(s): return s.lower().replace(' ', '') if s else ''

from desktop.corrections_client import (
    CorrectionsClient, get_corrections_client,
    Correction, Comment,
)
from desktop.supabase_corrections_client import CHECK_EMAIL_MESSAGE
from desktop import theme
from shared.transcription_credits import MIDRASH_V08_NAME
from desktop.widgets.icons import IconLabel, set_icon, set_row_icon
from shared.joins_manager import next_record, records_by_name
from shared.shelfmark_tree_limits import JOIN_MAX_ITEMS, limit_for
from shared.shown_shelfmark import shelfmark_map, shown_names


def safe_date_str(date_value, default: str = "") -> str:
    """Safely extract date string (YYYY-MM-DD) from various formats."""
    if not date_value:
        return default
    if isinstance(date_value, datetime):
        return date_value.strftime("%Y-%m-%d")
    if isinstance(date_value, str) and len(date_value) >= 10:
        return date_value[:10]
    return str(date_value) if date_value else default

logger = logging.getLogger("genizah." + __name__)


def _comment_scope_label(comment) -> str:
    """Badge text for a comment: the page it is filed under, or the whole manuscript.

    `comments` has no category column; `comment_type` holds the stored `scope`
    ('page' or 'manuscript'; 'general' on desktop rows written before
    2026-05-12). The website places a comment by its `page_number`
    (web/components/notes_display.py), so the number decides, not the scope.
    """
    if comment.page_number:
        return f"{tr('Page')} {comment.page_number}"
    return tr("Entire manuscript")


class LoginDialog(QDialog):
    """Dialog for user login"""
    login_success = pyqtSignal(object)  # Emits User object

    def __init__(self, parent=None, client: CorrectionsClient = None):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.setWindowTitle(tr("Login to Corrections System"))
        self.resize(400, 280)
        self.init_ui()
        self._load_saved_credentials()

    def _load_saved_credentials(self):
        """Load saved credentials and pre-fill the form."""
        try:
            if hasattr(self.client, 'get_saved_login_credentials'):
                email, password = self.client.get_saved_login_credentials()
                if email:
                    self.email_input.setText(email)
                    self.remember_checkbox.setChecked(True)
                    if password:
                        self.password_input.setText(password)
        except Exception as e:
            logger.debug(f"Could not load saved credentials: {e}")

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header
        header = QLabel(tr("Login to submit corrections and comments"))
        header.setStyleSheet("font-weight: bold; font-size: 14px;")
        layout.addWidget(header)

        # Form
        form = QGridLayout()

        form.addWidget(QLabel(tr("Email:")), 0, 0)
        self.email_input = QLineEdit()
        self.email_input.setPlaceholderText("your@email.com")
        form.addWidget(self.email_input, 0, 1)

        form.addWidget(QLabel(tr("Password:")), 1, 0)
        self.password_input = QLineEdit()
        self.password_input.setEchoMode(QLineEdit.EchoMode.Password)
        form.addWidget(self.password_input, 1, 1)

        layout.addLayout(form)

        # Remember me checkbox
        self.remember_checkbox = QCheckBox(tr("Remember me"))
        self.remember_checkbox.setToolTip(tr("Save login credentials for next time"))
        layout.addWidget(self.remember_checkbox)

        # Forgot password link
        forgot_link = QLabel(f'<a href="#">{tr("Forgot password?")}</a>')
        forgot_link.setOpenExternalLinks(False)
        forgot_link.linkActivated.connect(self.open_forgot_password)
        forgot_link.setAlignment(Qt.AlignmentFlag.AlignRight)
        layout.addWidget(forgot_link)

        # Buttons
        btn_layout = QHBoxLayout()

        self.btn_register = QPushButton(tr("Register"))
        theme.set_role(self.btn_register, theme.QUIET_ROLE)
        self.btn_register.clicked.connect(self.open_register)
        btn_layout.addWidget(self.btn_register)

        btn_layout.addStretch()

        self.btn_cancel = QPushButton(tr("Cancel"))
        theme.set_role(self.btn_cancel, theme.QUIET_ROLE)
        self.btn_cancel.clicked.connect(self.reject)
        btn_layout.addWidget(self.btn_cancel)

        self.btn_login = QPushButton(tr("Login"))
        theme.set_role(self.btn_login, theme.PRIMARY_ROLE)
        self.btn_login.clicked.connect(self.do_login)
        self.btn_login.setDefault(True)
        btn_layout.addWidget(self.btn_login)

        layout.addLayout(btn_layout)

        # Enter key triggers login
        self.password_input.returnPressed.connect(self.do_login)

    def do_login(self):
        email = self.email_input.text().strip()
        password = self.password_input.text()

        if not email or not password:
            QMessageBox.warning(self, tr("Error"), tr("Please enter email and password"))
            return

        self.btn_login.setEnabled(False)
        self.btn_login.setText(tr("Logging in..."))

        success, message = self.client.login(email, password)

        if success:
            # Save or clear credentials based on "Remember me" checkbox
            if hasattr(self.client, 'save_login_credentials'):
                if self.remember_checkbox.isChecked():
                    self.client.save_login_credentials(email, password)
                else:
                    # Clear saved credentials if user unchecked "Remember me"
                    if hasattr(self.client, 'clear_saved_login_credentials'):
                        self.client.clear_saved_login_credentials()
            self.login_success.emit(self.client.current_user)
            self.accept()
        else:
            QMessageBox.warning(self, tr("Login Failed"), tr(message))
            self.btn_login.setEnabled(True)
            self.btn_login.setText(tr("Login"))

    def open_forgot_password(self):
        """Open forgot password dialog to send reset email."""
        email = self.email_input.text().strip()
        if not email:
            email, ok = QInputDialog.getText(
                self, tr("Forgot Password"),
                tr("Enter your email address:"),
                QLineEdit.EchoMode.Normal
            )
            if not ok or not email:
                return

        # Send password reset email via Supabase
        try:
            result = self.client.request_password_reset(email)
            if result.get('success'):
                QMessageBox.information(
                    self, tr("Email Sent"),
                    tr("A password reset link has been sent to your email.\n\nIf you signed up with Google, this will let you set a password for desktop login.")
                )
            else:
                QMessageBox.warning(self, tr("Error"), result.get('error', tr("Failed to send reset email")))
        except Exception as e:
            QMessageBox.warning(self, tr("Error"), str(e))

    def open_register(self):
        dialog = RegisterDialog(self, self.client)
        if dialog.exec():
            # Pre-fill email after successful registration
            self.email_input.setText(dialog.email_input.text())


def signed_in(window, client, text: str) -> bool:
    """Is an account signed in? When none is, *text* says what one is needed for, over Login and
    Cancel; Login opens the login window, and signed in there the reader's action goes on."""
    if client.is_logged_in():
        return True
    box = QMessageBox(QMessageBox.Icon.Information, tr("Login Required"), text, parent=window)
    login = box.addButton(tr("Login"), QMessageBox.ButtonRole.AcceptRole)
    box.addButton(QMessageBox.StandardButton.Cancel)
    box.setDefaultButton(login)
    box.exec()
    if box.clickedButton() is not login:
        return False
    main = getattr(window, "_app", None) or window
    while main is not None and not hasattr(main, "_show_login_dialog"):
        main = main.parent()
    if main is not None:                    # the program's own way in: lists, the Community tab
        main._show_login_dialog(window)
    else:
        LoginDialog(window, client).exec()
    return bool(client.is_logged_in())


class RegisterDialog(QDialog):
    """Dialog for user registration"""

    def __init__(self, parent=None, client: CorrectionsClient = None):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.setWindowTitle(tr("Create Account"))
        self.resize(450, 400)
        self.init_ui()

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header
        header = QLabel(tr("Create a new account to contribute corrections"))
        header.setStyleSheet("font-weight: bold; font-size: 14px;")
        layout.addWidget(header)

        # Form
        form = QGridLayout()

        form.addWidget(QLabel(tr("Email*:")), 0, 0)
        self.email_input = QLineEdit()
        self.email_input.setPlaceholderText("your@email.com")
        form.addWidget(self.email_input, 0, 1)

        form.addWidget(QLabel(tr("Username*:")), 1, 0)
        self.username_input = QLineEdit()
        self.username_input.setPlaceholderText(tr("Choose a username"))
        form.addWidget(self.username_input, 1, 1)

        form.addWidget(QLabel(tr("Password*:")), 2, 0)
        self.password_input = QLineEdit()
        self.password_input.setEchoMode(QLineEdit.EchoMode.Password)
        form.addWidget(self.password_input, 2, 1)

        form.addWidget(QLabel(tr("Confirm Password*:")), 3, 0)
        self.confirm_input = QLineEdit()
        self.confirm_input.setEchoMode(QLineEdit.EchoMode.Password)
        form.addWidget(self.confirm_input, 3, 1)

        form.addWidget(QLabel(tr("Full Name:")), 4, 0)
        self.name_input = QLineEdit()
        form.addWidget(self.name_input, 4, 1)

        form.addWidget(QLabel(tr("Affiliation:")), 5, 0)
        self.affiliation_input = QLineEdit()
        self.affiliation_input.setPlaceholderText(tr("University, institute, etc."))
        form.addWidget(self.affiliation_input, 5, 1)

        layout.addLayout(form)

        # Password requirements
        req_label = QLabel(tr("Password: 8+ characters, uppercase letter, number"))
        req_label.setStyleSheet("color: gray; font-size: 10px;")
        layout.addWidget(req_label)

        # Buttons
        btn_layout = QHBoxLayout()
        btn_layout.addStretch()

        self.btn_cancel = QPushButton(tr("Cancel"))
        theme.set_role(self.btn_cancel, theme.QUIET_ROLE)
        self.btn_cancel.clicked.connect(self.reject)
        btn_layout.addWidget(self.btn_cancel)

        self.btn_register = QPushButton(tr("Register"))
        theme.set_role(self.btn_register, theme.PRIMARY_ROLE)
        self.btn_register.clicked.connect(self.do_register)
        btn_layout.addWidget(self.btn_register)

        layout.addLayout(btn_layout)

    def do_register(self):
        email = self.email_input.text().strip()
        username = self.username_input.text().strip()
        password = self.password_input.text()
        confirm = self.confirm_input.text()

        if not email or not username or not password:
            QMessageBox.warning(self, tr("Error"), tr("Please fill all required fields"))
            return

        if password != confirm:
            QMessageBox.warning(self, tr("Error"), tr("Passwords do not match"))
            return

        self.btn_register.setEnabled(False)
        self.btn_register.setText(tr("Registering..."))

        success, message = self.client.register(
            email=email,
            username=username,
            password=password,
            full_name=self.name_input.text().strip() or None,
            affiliation=self.affiliation_input.text().strip() or None
        )

        if success:
            if message == CHECK_EMAIL_MESSAGE:
                # The account waits for its confirmation link: no sign-in yet.
                QMessageBox.information(self, tr("Create Account"), tr(CHECK_EMAIL_MESSAGE).format(email=email))
            else:
                QMessageBox.information(self, tr("Success"), tr("Account created! You can now login."))
            self.accept()
        else:
            QMessageBox.warning(self, tr("Registration Failed"), message)
            self.btn_register.setEnabled(True)
            self.btn_register.setText(tr("Register"))


class CorrectionSubmitDialog(QDialog):
    """Dialog for submitting a new correction"""
    correction_submitted = pyqtSignal(object)  # Emits Correction object

    def __init__(
        self,
        parent=None,
        client: CorrectionsClient = None,
        document_id: str = None,
        original_text: str = None,
        shelfmark: str = None,
        system_id: str = None,
        page_number: int = None,
        context_before: str = None,
        context_after: str = None
    ):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.document_id = document_id
        self.original_text = original_text or ""
        self.shelfmark = shelfmark
        self.system_id = system_id
        self.page_number = page_number
        self.context_before = context_before
        self.context_after = context_after

        self.setWindowTitle(tr("Submit Correction"))
        self.resize(600, 550)
        self.init_ui()

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header
        header = QLabel(tr("Submit a Transcription Correction"))
        header.setStyleSheet("font-weight: bold; font-size: 14px;")
        layout.addWidget(header)

        # Document info
        if self.document_id:
            info = QLabel(f"{tr('Document')}: {self.document_id}")
            if self.shelfmark:
                info.setText(f"{tr('Document')}: {self.shelfmark} ({self.document_id})")
            info.setStyleSheet("color: gray;")
            layout.addWidget(info)

        # Original text (read-only)
        layout.addWidget(QLabel(tr("Original Text:")))
        self.original_edit = QTextEdit()
        self.original_edit.setPlainText(self.original_text)
        self.original_edit.setReadOnly(True)
        self.original_edit.setMaximumHeight(80)
        self.original_edit.setStyleSheet("background-color: #ffebee;")
        layout.addWidget(self.original_edit)

        # Corrected text
        layout.addWidget(QLabel(tr("Corrected Text:")))
        self.corrected_edit = QTextEdit()
        self.corrected_edit.setPlainText(self.original_text)
        self.corrected_edit.setMaximumHeight(80)
        self.corrected_edit.setStyleSheet("background-color: #e8f5e9;")
        layout.addWidget(self.corrected_edit)

        # Options row
        options = QHBoxLayout()

        options.addWidget(QLabel(tr("Type:")))
        self.type_combo = QComboBox()
        self.type_combo.addItems([
            tr("Text Correction"),
            tr("Text Addition"),
            tr("Text Deletion"),
            tr("Reading Suggestion"),
            tr("Paleographic Note"),
            tr("Uncertain Reading")
        ])
        self.type_values = [
            "text_correction", "text_addition", "text_deletion",
            "reading_suggestion", "paleographic", "uncertain"
        ]
        options.addWidget(self.type_combo)

        options.addWidget(QLabel(tr("Confidence:")))
        self.confidence_spin = QDoubleSpinBox()
        self.confidence_spin.setRange(0.1, 1.0)
        self.confidence_spin.setValue(0.8)
        self.confidence_spin.setSingleStep(0.1)
        self.confidence_spin.setSuffix("")
        options.addWidget(self.confidence_spin)

        if self.page_number:
            options.addWidget(QLabel(f"{tr('Image')}: {self.page_number}"))

        options.addStretch()
        layout.addLayout(options)

        # Source reference
        layout.addWidget(QLabel(tr("Source/Reference (optional):")))
        self.source_edit = QLineEdit()
        self.source_edit.setPlaceholderText(tr("Academic source, manuscript comparison, etc."))
        layout.addWidget(self.source_edit)

        # Notes
        layout.addWidget(QLabel(tr("Notes (optional):")))
        self.notes_edit = QTextEdit()
        self.notes_edit.setMaximumHeight(60)
        self.notes_edit.setPlaceholderText(tr("Explain the reasoning for this correction..."))
        layout.addWidget(self.notes_edit)

        # Buttons
        btn_layout = QHBoxLayout()

        self.btn_save_draft = QPushButton(tr("Save as Draft"))
        self.btn_save_draft.clicked.connect(self.save_draft)
        btn_layout.addWidget(self.btn_save_draft)

        btn_layout.addStretch()

        self.btn_cancel = QPushButton(tr("Cancel"))
        self.btn_cancel.clicked.connect(self.reject)
        btn_layout.addWidget(self.btn_cancel)

        self.btn_submit = QPushButton(tr("Submit for Review"))
        theme.set_role(self.btn_submit, theme.PRIMARY_ROLE)
        self.btn_submit.clicked.connect(self.submit_correction)
        btn_layout.addWidget(self.btn_submit)

        layout.addLayout(btn_layout)

    def save_draft(self):
        """Save as draft without submitting"""
        correction = self._create_correction()
        if correction:
            QMessageBox.information(
                self,
                tr("Draft Saved"),
                tr("Your correction has been saved as a draft. You can submit it later.")
            )
            self.correction_submitted.emit(correction)
            self.accept()

    def submit_correction(self):
        """Create and submit for review"""
        correction = self._create_correction()
        if correction:
            # Submit for review
            success, message = self.client.submit_correction(correction.id)
            if success:
                QMessageBox.information(
                    self,
                    tr("Submitted"),
                    tr("Your correction has been submitted for review. Thank you!")
                )
                self.correction_submitted.emit(correction)
                self.accept()
            else:
                QMessageBox.warning(self, tr("Error"), message)

    def _create_correction(self) -> Optional[Correction]:
        """Create the correction object"""
        original = self.original_edit.toPlainText().strip()
        corrected = self.corrected_edit.toPlainText().strip()

        if not corrected:
            QMessageBox.warning(self, tr("Error"), tr("Please enter the corrected text"))
            return None

        if original == corrected:
            QMessageBox.warning(self, tr("Error"), tr("The corrected text must be different from the original"))
            return None

        correction, error = self.client.create_correction(
            document_id=self.document_id or "unknown",
            original_text=original,
            corrected_text=corrected,
            correction_type=self.type_values[self.type_combo.currentIndex()],
            page_number=self.page_number,
            confidence_score=self.confidence_spin.value(),
            source_reference=self.source_edit.text().strip() or None,
            notes=self.notes_edit.toPlainText().strip() or None,
            shelfmark=self.shelfmark,
            system_id=self.system_id,
            context_before=self.context_before,
            context_after=self.context_after
        )

        if error and not correction:
            QMessageBox.warning(self, tr("Error"), error)
            return None

        return correction


class CorrectionsViewerDialog(QDialog):
    """Dialog for viewing corrections on a document"""

    def __init__(
        self,
        parent=None,
        client: CorrectionsClient = None,
        document_id: str = None,
        shelfmark: str = None,
        on_view_result=None,  # Callback for eye icon (view in result dialog)
        on_browse=None        # Callback for book icon (browse in browse tab)
    ):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.document_id = document_id
        self.shelfmark = shelfmark
        self.on_view_result = on_view_result
        self.on_browse = on_browse

        self.setWindowTitle(tr("Document Corrections"))
        self.resize(900, 600)
        self.init_ui()
        self.load_corrections()

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header with action buttons for current document
        header_layout = QHBoxLayout()
        header_text = tr("Corrections for {}").format(self.shelfmark or self.document_id)
        header = QLabel(header_text)
        header.setStyleSheet("font-weight: bold; font-size: 14px;")
        header_layout.addWidget(header)
        header_layout.addStretch()

        # Eye icon - view in result dialog
        if self.on_view_result:
            btn_view = QPushButton()
            set_row_icon(btn_view, "visibility")
            btn_view.setToolTip(tr("View in Result Dialog"))
            btn_view.setFixedSize(32, 32)
            btn_view.clicked.connect(lambda: self._do_view_result(self.shelfmark))
            header_layout.addWidget(btn_view)

        # Book icon - browse
        if self.on_browse:
            btn_browse = QPushButton()
            set_row_icon(btn_browse, "auto_stories")
            btn_browse.setToolTip(tr("Browse Document"))
            btn_browse.setFixedSize(32, 32)
            btn_browse.clicked.connect(lambda: self._do_browse(self.shelfmark))
            header_layout.addWidget(btn_browse)

        layout.addLayout(header_layout)

        # Table
        self.table = QTableWidget()
        self.table.setColumnCount(6)
        self.table.setHorizontalHeaderLabels([
            tr("Status"), tr("Original"), tr("Corrected"),
            tr("Author"), tr("Score"), tr("Date")
        ])
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.doubleClicked.connect(self.on_row_double_click)
        layout.addWidget(self.table)

        # Buttons
        btn_layout = QHBoxLayout()

        self.btn_refresh = QPushButton(tr("Refresh"))
        self.btn_refresh.clicked.connect(self.load_corrections)
        btn_layout.addWidget(self.btn_refresh)

        btn_layout.addStretch()

        self.btn_close = QPushButton(tr("Close"))
        self.btn_close.clicked.connect(self.accept)
        btn_layout.addWidget(self.btn_close)

        layout.addLayout(btn_layout)

    def load_corrections(self):
        """Load corrections for the document"""
        if not self.document_id:
            return

        self.table.setRowCount(0)

        # Quick server availability check (500ms timeout) to prevent UI freeze
        if not self.client.is_server_available():
            return

        corrections = self.client.get_corrections_for_document(
            self.document_id,
            include_drafts=self.client.is_logged_in()
        )

        for correction in corrections:
            row = self.table.rowCount()
            self.table.insertRow(row)

            # Status with color
            status_item = QTableWidgetItem(correction.status)
            status_colors = {
                'approved': QColor('#27ae60'),
                'pending': QColor('#f39c12'),
                'rejected': QColor('#e74c3c'),
                'draft': QColor('#95a5a6')
            }
            if correction.status in status_colors:
                status_item.setForeground(status_colors[correction.status])
            self.table.setItem(row, 0, status_item)

            self.table.setItem(row, 1, QTableWidgetItem(correction.original_text[:50] + "..."))
            self.table.setItem(row, 2, QTableWidgetItem(correction.corrected_text[:50] + "..."))
            self.table.setItem(row, 3, QTableWidgetItem(correction.author_username or ""))

            score = correction.upvotes - correction.downvotes
            score_item = QTableWidgetItem(str(score))
            if score > 0:
                score_item.setForeground(QColor('#27ae60'))
            elif score < 0:
                score_item.setForeground(QColor('#e74c3c'))
            self.table.setItem(row, 4, score_item)

            date_str = safe_date_str(correction.created_at)
            self.table.setItem(row, 5, QTableWidgetItem(date_str))

            # Store correction ID
            self.table.item(row, 0).setData(Qt.ItemDataRole.UserRole, correction.id)

        self.table.resizeColumnsToContents()

    def _do_view_result(self, shelfmark):
        """Call view result callback"""
        if self.on_view_result and shelfmark:
            self.on_view_result(shelfmark)

    def _do_browse(self, shelfmark):
        """Call browse callback"""
        if self.on_browse and shelfmark:
            self.on_browse(shelfmark)

    def on_row_double_click(self, index):
        """Open correction detail on double-click"""
        correction_id = self.table.item(index.row(), 0).data(Qt.ItemDataRole.UserRole)
        if correction_id:
            correction = self.client.get_correction(correction_id)
            if correction:
                dialog = CorrectionDetailDialog(self, self.client, correction)
                dialog.exec()


class CorrectionDetailDialog(QDialog):
    """Dialog showing correction details with voting"""

    def __init__(
        self,
        parent=None,
        client: CorrectionsClient = None,
        correction: Correction = None,
        original_v08_text: str = None
    ):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.correction = correction
        self.original_v08_text = original_v08_text

        self.setWindowTitle(tr("Correction Details"))
        self.resize(550, 450)
        self.init_ui()

    def init_ui(self):
        layout = QVBoxLayout(self)

        if not self.correction:
            layout.addWidget(QLabel(tr("No correction data")))
            return

        c = self.correction

        # Status
        status_box = QGroupBox(tr("Status"))
        status_layout = QHBoxLayout(status_box)
        status_label = QLabel(c.status.upper())
        status_colors = {
            'approved': '#27ae60',
            'pending': '#f39c12',
            'rejected': '#e74c3c',
            'draft': '#95a5a6'
        }
        status_label.setStyleSheet(f"font-weight: bold; color: {status_colors.get(c.status, 'black')};")
        status_layout.addWidget(status_label)
        status_layout.addStretch()
        layout.addWidget(status_box)

        # Diff
        diff_box = QGroupBox(tr("Correction"))
        diff_layout = QVBoxLayout(diff_box)

        # Use V0.8 text if provided, otherwise fall back to stored original_text
        if self.original_v08_text:
            original_text = self.original_v08_text
            version_label = MIDRASH_V08_NAME
        else:
            original_text = c.original_text
            version_label = tr("Original")

        diff_layout.addWidget(QLabel(f"{version_label}:"))
        orig = QTextEdit()
        orig.setPlainText(original_text)
        orig.setReadOnly(True)
        orig.setMaximumHeight(60)
        orig.setStyleSheet("background-color: #4a2020; color: #ffcccc; border: 1px solid #6a3030;")
        diff_layout.addWidget(orig)

        diff_layout.addWidget(QLabel(tr("Corrected:")))
        corr = QTextEdit()
        corr.setPlainText(c.corrected_text)
        corr.setReadOnly(True)
        corr.setMaximumHeight(60)
        corr.setStyleSheet("background-color: #1a3a1a; color: #ccffcc; border: 1px solid #2a5a2a;")
        diff_layout.addWidget(corr)

        layout.addWidget(diff_box)

        # Metadata
        meta_box = QGroupBox(tr("Details"))
        meta_layout = QGridLayout(meta_box)
        meta_layout.addWidget(QLabel(tr("Type:")), 0, 0)
        meta_layout.addWidget(QLabel(c.correction_type), 0, 1)
        meta_layout.addWidget(QLabel(tr("Author:")), 1, 0)
        meta_layout.addWidget(QLabel(c.author_username or "-"), 1, 1)
        meta_layout.addWidget(QLabel(tr("Confidence:")), 2, 0)
        meta_layout.addWidget(QLabel(f"{c.confidence_score:.0%}"), 2, 1)
        if c.source_reference:
            meta_layout.addWidget(QLabel(tr("Source:")), 3, 0)
            meta_layout.addWidget(QLabel(c.source_reference[:100]), 3, 1)
        layout.addWidget(meta_box)

        # Notes
        if c.notes:
            notes_box = QGroupBox(tr("Notes"))
            notes_layout = QVBoxLayout(notes_box)
            notes_text = QTextEdit()
            notes_text.setPlainText(c.notes)
            notes_text.setReadOnly(True)
            notes_text.setMaximumHeight(60)
            notes_text.setStyleSheet("background-color: #2a2a3a; color: #ccccff; border: 1px solid #3a3a5a;")
            notes_layout.addWidget(notes_text)
            layout.addWidget(notes_box)

        # Voting
        vote_box = QGroupBox(tr("Community Rating"))
        vote_layout = QHBoxLayout(vote_box)

        self.btn_upvote = QPushButton()
        set_icon(self.btn_upvote, "thumb_up", label=False)
        self.btn_upvote.setToolTip(tr("Upvote"))
        self.btn_upvote.clicked.connect(lambda: self.vote(1))
        vote_layout.addWidget(self.btn_upvote)

        score = c.upvotes - c.downvotes
        self.score_label = QLabel(str(score))
        self.score_label.setStyleSheet("font-size: 18px; font-weight: bold;")
        vote_layout.addWidget(self.score_label)

        self.btn_downvote = QPushButton()
        set_icon(self.btn_downvote, "thumb_down", label=False)
        self.btn_downvote.setToolTip(tr("Downvote"))
        self.btn_downvote.clicked.connect(lambda: self.vote(-1))
        vote_layout.addWidget(self.btn_downvote)

        vote_layout.addStretch()
        layout.addWidget(vote_box)

        # Close button
        btn_layout = QHBoxLayout()
        btn_layout.addStretch()
        self.btn_close = QPushButton(tr("Close"))
        self.btn_close.clicked.connect(self.accept)
        btn_layout.addWidget(self.btn_close)
        layout.addLayout(btn_layout)

    def vote(self, value: int):
        """Vote on the correction"""
        if not signed_in(self, self.client, tr("Please login to vote")):
            return

        success, message = self.client.vote_correction(self.correction.id, value)
        if success:
            # Refresh correction data
            self.correction = self.client.get_correction(self.correction.id)
            if self.correction:
                score = self.correction.upvotes - self.correction.downvotes
                self.score_label.setText(str(score))
        else:
            QMessageBox.warning(self, tr("Error"), message)


class CommentsViewerDialog(QDialog):
    """Dialog for viewing comments on a document"""

    def __init__(
        self,
        parent=None,
        client: CorrectionsClient = None,
        document_id: str = None,
        shelfmark: str = None
    ):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.document_id = document_id
        self.shelfmark = shelfmark
        self.setWindowTitle(tr("Document Comments"))
        self.resize(700, 500)
        self.init_ui()
        self.load_comments()

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header
        header_text = f"{tr('Comments for')} {self.shelfmark or self.document_id}"
        header = QLabel(header_text)
        header.setStyleSheet("font-weight: bold; font-size: 14px;")
        layout.addWidget(header)

        # Add comment button
        add_btn_layout = QHBoxLayout()
        add_btn_layout.addStretch()
        self.btn_add_comment = QPushButton(tr("Comment or ask"))
        theme.set_role(self.btn_add_comment, theme.PRIMARY_ROLE)
        self.btn_add_comment.clicked.connect(self.open_add_comment)
        add_btn_layout.addWidget(self.btn_add_comment)
        layout.addLayout(add_btn_layout)

        # Comments list
        self.comments_scroll = QScrollArea()
        self.comments_scroll.setWidgetResizable(True)
        self.comments_widget = QWidget()
        self.comments_layout = QVBoxLayout(self.comments_widget)
        self.comments_layout.setAlignment(Qt.AlignmentFlag.AlignTop)
        self.comments_scroll.setWidget(self.comments_widget)
        layout.addWidget(self.comments_scroll)

        # Buttons
        btn_layout = QHBoxLayout()
        self.btn_refresh = QPushButton(tr("Refresh"))
        self.btn_refresh.clicked.connect(self.load_comments)
        btn_layout.addWidget(self.btn_refresh)
        btn_layout.addStretch()
        self.btn_close = QPushButton(tr("Close"))
        self.btn_close.clicked.connect(self.accept)
        btn_layout.addWidget(self.btn_close)
        layout.addLayout(btn_layout)

    def load_comments(self):
        """Load comments for the document"""
        # Clear existing
        while self.comments_layout.count():
            item = self.comments_layout.takeAt(0)
            if item.widget():
                item.widget().deleteLater()

        # Quick server availability check (500ms timeout) to prevent UI freeze
        if not self.client.is_server_available():
            unavailable_label = QLabel(tr("Server unavailable"))
            secondary_color = self.palette().color(QPalette.ColorRole.PlaceholderText).name()
            unavailable_label.setStyleSheet(f"color: {secondary_color}; font-size: 14px;")
            unavailable_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
            self.comments_layout.addWidget(unavailable_label)
            return

        comments = self.client.get_comments_for_document(self.document_id)

        if not comments:
            empty_label = QLabel(tr("No comments yet"))
            secondary_color = self.palette().color(QPalette.ColorRole.PlaceholderText).name()
            empty_label.setStyleSheet(f"color: {secondary_color}; font-size: 14px;")
            empty_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
            self.comments_layout.addWidget(empty_label)
            return

        for comment in comments:
            comment_widget = self.create_comment_widget(comment)
            self.comments_layout.addWidget(comment_widget)

    def create_comment_widget(self, comment: Comment) -> QFrame:
        """Create a widget for a comment"""
        frame = QFrame()
        # Use palette colors for dark mode support
        palette = self.palette()
        bg_color = palette.color(QPalette.ColorRole.Base).name()
        border_color = palette.color(QPalette.ColorRole.Mid).name()
        frame.setObjectName("commentItem")       # by name: a plain QFrame rule boxes every label in it
        frame.setStyleSheet(f"""
            QFrame#commentItem {{
                background: {bg_color};
                border: 1px solid {border_color};
                border-radius: 5px;
                padding: 10px;
                margin: 2px;
            }}
        """)

        layout = QVBoxLayout(frame)

        # Header
        header_layout = QHBoxLayout()

        # Where it applies
        type_label = QLabel(_comment_scope_label(comment))
        type_label.setObjectName("comment_scope_badge")
        type_label.setStyleSheet("background: #3498db; color: white; padding: 2px 8px; border-radius: 3px; font-size: 10px;")
        header_layout.addWidget(type_label)

        # Private indicator
        if not comment.is_public:
            private_label = IconLabel("lock", tr("Private"))
            private_label.setStyleSheet("color: #e67e22; font-size: 10px;")
            header_layout.addWidget(private_label)

        # Pinned indicator
        if comment.is_pinned:
            pin_label = IconLabel("push_pin", tip=tr("Pinned"))
            header_layout.addWidget(pin_label)

        # Resolved indicator
        if comment.is_resolved:
            resolved_label = QLabel("✓ " + tr("Resolved"))
            resolved_label.setStyleSheet("color: #27ae60; font-size: 10px;")
            header_layout.addWidget(resolved_label)

        header_layout.addStretch()

        # Date
        if comment.created_at:
            date_label = QLabel(safe_date_str(comment.created_at))
            secondary_color = palette.color(QPalette.ColorRole.PlaceholderText).name()
            date_label.setStyleSheet(f"color: {secondary_color}; font-size: 10px;")
            header_layout.addWidget(date_label)

        layout.addLayout(header_layout)

        # Author
        author_name = tr("Anonymous") if comment.is_anonymous else (comment.author_username or "-")
        author_label = IconLabel("account_circle", author_name)
        author_label.setStyleSheet("font-weight: bold; font-size: 11px;")
        layout.addWidget(author_label)

        # Content
        content_label = QLabel(comment.content)
        content_label.setWordWrap(True)
        content_label.setStyleSheet("font-size: 12px; margin-top: 5px;")
        layout.addWidget(content_label)

        # Reply count
        if comment.reply_count > 0:
            reply_label = IconLabel("comment", f"{comment.reply_count} {tr('replies')}")
            secondary_color = palette.color(QPalette.ColorRole.PlaceholderText).name()
            reply_label.setStyleSheet(f"color: {secondary_color}; font-size: 10px; margin-top: 5px;")
            layout.addWidget(reply_label)

        return frame

    def open_add_comment(self):
        """Comment or ask, about this manuscript."""
        from desktop.community_share import comment_or_ask, main_window_of, place_of
        window = main_window_of(self)
        comment_or_ask(window, place_of(window, self.document_id, shelfmark=self.shelfmark or ''), self,
                       on_saved=self.load_comments)


class TextEditorDialog(QDialog):
    """Full-featured text editor for editing transcriptions"""
    text_saved = pyqtSignal(str)  # Emits the edited text

    def __init__(
        self,
        parent=None,
        client: CorrectionsClient = None,
        document_id: str = None,
        page_number: int = None,
        shelfmark: str = None,
        original_text: str = "",
        system_id: str = None
    ):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.document_id = document_id
        self.page_number = page_number
        self.shelfmark = shelfmark
        self.original_text = original_text
        self.system_id = system_id

        self.setWindowTitle(tr("Edit Transcription"))
        self.resize(800, 600)
        self.init_ui()

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header
        header_layout = QHBoxLayout()
        header = QLabel(tr("Edit Transcription"))
        header.setStyleSheet("font-weight: bold; font-size: 16px;")
        header_layout.addWidget(header)

        # Document info
        if self.shelfmark or self.document_id:
            doc_info = self.shelfmark or self.document_id
            if self.page_number:
                doc_info += f" • {tr('Page')} {self.page_number}"
            doc_label = QLabel(doc_info)
            doc_label.setStyleSheet("color: #3498db; font-family: monospace;")
            header_layout.addWidget(doc_label)

        header_layout.addStretch()
        layout.addLayout(header_layout)

        # Splitter for original and edited text
        splitter = QSplitter(Qt.Orientation.Horizontal)

        # Original text (read-only)
        original_group = QGroupBox(tr("Original Text"))
        original_layout = QVBoxLayout(original_group)
        self.original_edit = QTextEdit()
        self.original_edit.setPlainText(self.original_text)
        self.original_edit.setReadOnly(True)
        self.original_edit.setStyleSheet("background-color: #f5f5f5;")
        # RTL for Hebrew
        self.original_edit.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        original_layout.addWidget(self.original_edit)

        # Copy from original button
        copy_btn = QPushButton(tr("Copy to Editor"))
        copy_btn.clicked.connect(self.copy_to_editor)
        original_layout.addWidget(copy_btn)

        splitter.addWidget(original_group)

        # Edited text
        edited_group = QGroupBox(tr("Your Correction"))
        edited_layout = QVBoxLayout(edited_group)
        self.edited_edit = QTextEdit()
        self.edited_edit.setPlainText(self.original_text)
        self.edited_edit.setStyleSheet("background-color: #e8f5e9;")
        # RTL for Hebrew
        self.edited_edit.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.edited_edit.textChanged.connect(self.on_text_changed)
        edited_layout.addWidget(self.edited_edit)

        # Word count
        self.word_count_label = QLabel()
        self.word_count_label.setStyleSheet("color: gray; font-size: 10px;")
        edited_layout.addWidget(self.word_count_label)

        splitter.addWidget(edited_group)

        # Equal sizes
        splitter.setSizes([400, 400])
        layout.addWidget(splitter)

        # Status bar
        status_layout = QHBoxLayout()
        self.status_label = QLabel(tr("Ready to edit"))
        self.status_label.setStyleSheet("color: gray;")
        status_layout.addWidget(self.status_label)
        status_layout.addStretch()
        layout.addLayout(status_layout)

        # Notes
        notes_group = QGroupBox(tr("Notes (explain your correction)"))
        notes_layout = QVBoxLayout(notes_group)
        self.notes_input = QTextEdit()
        self.notes_input.setMaximumHeight(80)
        self.notes_input.setPlaceholderText(tr("Explain what you changed and why..."))
        notes_layout.addWidget(notes_group)
        layout.addWidget(notes_group)

        # Buttons
        btn_layout = QHBoxLayout()

        self.btn_reset = QPushButton(tr("Reset to Original"))
        self.btn_reset.clicked.connect(self.reset_text)
        btn_layout.addWidget(self.btn_reset)

        btn_layout.addStretch()

        self.btn_cancel = QPushButton(tr("Cancel"))
        self.btn_cancel.clicked.connect(self.reject)
        btn_layout.addWidget(self.btn_cancel)

        self.btn_save_draft = QPushButton(tr("Save Draft"))
        self.btn_save_draft.clicked.connect(self.save_draft)
        btn_layout.addWidget(self.btn_save_draft)

        self.btn_submit = QPushButton(tr("Submit Correction"))
        theme.set_role(self.btn_submit, theme.PRIMARY_ROLE)
        self.btn_submit.clicked.connect(self.submit_correction)
        btn_layout.addWidget(self.btn_submit)

        layout.addLayout(btn_layout)

        # Update word count
        self.on_text_changed()

    def on_text_changed(self):
        """Update word count and status"""
        edited_text = self.edited_edit.toPlainText()
        word_count = len(edited_text.split())
        char_count = len(edited_text)

        # Count changes
        original_words = set(self.original_text.split())
        edited_words = set(edited_text.split())
        changed_words = len(original_words.symmetric_difference(edited_words))

        self.word_count_label.setText(f"{word_count} {tr('words')} • {char_count} {tr('characters')} • {changed_words} {tr('words changed')}")

        # Update status
        if edited_text != self.original_text:
            self.status_label.setText(tr("Unsaved changes"))
            self.status_label.setStyleSheet("color: #e67e22;")
        else:
            self.status_label.setText(tr("No changes"))
            self.status_label.setStyleSheet("color: gray;")

    def copy_to_editor(self):
        """Copy original text to editor"""
        self.edited_edit.setPlainText(self.original_text)

    def reset_text(self):
        """Reset to original text"""
        reply = QMessageBox.question(
            self,
            tr("Reset"),
            tr("Are you sure you want to reset to the original text?"),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
        )
        if reply == QMessageBox.StandardButton.Yes:
            self.edited_edit.setPlainText(self.original_text)

    def save_draft(self):
        """Save as local draft"""
        edited_text = self.edited_edit.toPlainText()
        self.text_saved.emit(edited_text)
        QMessageBox.information(self, tr("Draft Saved"), tr("Your draft has been saved locally"))

    def submit_correction(self):
        """Submit the correction to the server"""
        edited_text = self.edited_edit.toPlainText().strip()

        if edited_text == self.original_text:
            QMessageBox.warning(self, tr("No Changes"), tr("No changes to submit"))
            return

        if not signed_in(self, self.client, tr("Please login to submit corrections")):
            return

        # Create correction
        correction, error = self.client.create_correction(
            document_id=self.document_id or self.system_id or "unknown",
            original_text=self.original_text,
            corrected_text=edited_text,
            correction_type="text_correction",
            page_number=self.page_number,
            shelfmark=self.shelfmark,
            system_id=self.system_id,
            notes=self.notes_input.toPlainText().strip() or None
        )

        if error and not correction:
            QMessageBox.warning(self, tr("Error"), error)
            return

        # Auto-submit
        success, message = self.client.submit_correction(correction.id)
        if success:
            QMessageBox.information(
                self,
                tr("Submitted"),
                tr("Your correction has been submitted for review")
            )
            self.text_saved.emit(edited_text)
            self.accept()
        else:
            QMessageBox.warning(self, tr("Error"), message)


# =============================================================================
# Fragment Joins Dialog
# =============================================================================

class JoinsDialog(QDialog):
    """Dialog for viewing and managing fragment joins with autocomplete support"""

    # fragments B taken from the shelf at a time (a join is rarely more than 20): ticking stops there
    JOIN_MAX = JOIN_MAX_ITEMS

    def __init__(
        self,
        parent=None,
        client: CorrectionsClient = None,
        document_id: str = None,
        shelfmark: str = None,
        on_browse=None,  # Callback to browse a shelfmark
        shelf_model=None,  # QStandardItemModel for shelfmark autocomplete
        joins_mgr=None,  # JoinsManager for offline-first data
        shelf_completer=None,  # ShelfmarkCompleter instance for autocomplete
        lists_mgr=None,  # ListsManager for picking from personal lists
        meta_mgr=None  # MetadataManager for getting titles
    ):
        super().__init__(parent)
        self.client = client or get_corrections_client()
        self.document_id = document_id
        self.shelfmark = shelfmark
        self.on_browse = on_browse
        self.shelf_model = shelf_model
        self.joins_mgr = joins_mgr
        self.shelf_completer = shelf_completer
        self.lists_mgr = lists_mgr
        self.meta_mgr = meta_mgr
        self.connected_data = None

        self.setWindowTitle(tr("Fragment Joins"))
        self.resize(800, 550)
        self.init_ui()
        self.load_joins()

    def _normalize_shelfmark(self, text: str) -> str:
        """Normalize shelfmark using the canonical function from genizah_core."""
        return normalize_shelfmark(text)

    def init_ui(self):
        layout = QVBoxLayout(self)

        # Header - get canonical shelfmark from document_id via meta_mgr
        header_layout = QHBoxLayout()
        header_shelfmark = None
        if self.document_id and self.meta_mgr:
            try:
                header_shelfmark, _ = self.meta_mgr.get_meta_for_id(self.document_id)
            except (KeyError, AttributeError, IndexError):
                pass
        if not header_shelfmark or header_shelfmark == "Unknown":
            header_shelfmark = self.shelfmark
            if header_shelfmark and ' | ' in header_shelfmark:
                header_shelfmark = header_shelfmark.split(' | ')[-1]
        header_text = tr("Connected Fragments for {}").format(header_shelfmark or self.document_id or tr("Unknown"))
        self.header = QLabel(header_text)
        self.header.setStyleSheet("font-weight: bold; font-size: 14px;")
        header_layout.addWidget(self.header)
        header_layout.addStretch()

        # Info label showing cluster size
        self.cluster_info = QLabel("")
        self.cluster_info.setStyleSheet("color: #666;")
        header_layout.addWidget(self.cluster_info)

        layout.addLayout(header_layout)

        # Main content splitter
        splitter = QSplitter(Qt.Orientation.Vertical)

        # ---- Connected Fragments List ----
        fragments_group = QGroupBox(tr("Connected Fragments"))
        fragments_layout = QVBoxLayout(fragments_group)

        self.fragments_list = QListWidget()
        self.fragments_list.setMinimumHeight(120)
        self.fragments_list.itemDoubleClicked.connect(self.on_fragment_double_click)
        fragments_layout.addWidget(self.fragments_list)

        # Navigate button
        frag_btn_layout = QHBoxLayout()
        self.btn_navigate = QPushButton(tr("Navigate to Selected"))
        self.btn_navigate.setEnabled(False)
        self.btn_navigate.clicked.connect(self.navigate_to_selected)
        frag_btn_layout.addWidget(self.btn_navigate)
        frag_btn_layout.addStretch()
        fragments_layout.addLayout(frag_btn_layout)

        splitter.addWidget(fragments_group)

        # ---- Joins Table ----
        joins_group = QGroupBox(tr("Join Details"))
        self.joins_layout = QVBoxLayout(joins_group)

        self.table = QTableWidget()
        self.table.setColumnCount(7)
        self.table.setHorizontalHeaderLabels([
            tr("Fragment A"), tr("Fragment B"), tr("Relationship"),
            tr("Source"), tr("Created By"), tr("Date"), tr("Notes")
        ])
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.setMinimumHeight(150)
        self.joins_layout.addWidget(self.table)

        # Community Puzzle Joins container — cleared and repopulated in load_joins()
        self.community_container = QWidget()
        self.community_layout = QVBoxLayout(self.community_container)
        self.community_layout.setContentsMargins(0, 0, 0, 0)
        self.joins_layout.addWidget(self.community_container)

        splitter.addWidget(joins_group)

        layout.addWidget(splitter)

        # ---- Create Join Section ----
        create_group = QGroupBox(tr("Create New Join"))
        create_layout = QGridLayout(create_group)

        # Fragment A - get canonical shelfmark from document_id via meta_mgr
        # This is the current document, we have its document_id
        canonical_shelfmark_a = None
        if self.document_id and self.meta_mgr:
            try:
                canonical_shelfmark_a, _ = self.meta_mgr.get_meta_for_id(self.document_id)
            except (KeyError, AttributeError, IndexError):
                pass
        # Fallback to extracting plain shelfmark if meta_mgr lookup failed
        if not canonical_shelfmark_a or canonical_shelfmark_a == "Unknown":
            canonical_shelfmark_a = self.shelfmark
            if canonical_shelfmark_a and ' | ' in canonical_shelfmark_a:
                canonical_shelfmark_a = canonical_shelfmark_a.split(' | ')[-1]

        create_layout.addWidget(QLabel(tr("Fragment A:")), 0, 0)
        self.frag_a_input = QLineEdit()
        self.frag_a_input.setText(canonical_shelfmark_a or self.document_id or "")
        self.frag_a_input.setReadOnly(True)  # Read-only since we use document_id
        # Use palette-aware color for dark mode support
        palette = self.palette()
        is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
        readonly_bg = "#3a3a3a" if is_dark else "#f0f0f0"
        readonly_fg = "#cccccc" if is_dark else "#333333"
        self.frag_a_input.setStyleSheet(f"background-color: {readonly_bg}; color: {readonly_fg};")
        create_layout.addWidget(self.frag_a_input, 0, 1)

        # Fragment B (with autocomplete)
        create_layout.addWidget(QLabel(tr("Fragment B:")), 0, 2)

        # Fragment B input with "From List" button
        frag_b_layout = QHBoxLayout()
        self.frag_b_input = QLineEdit()
        self.frag_b_input.setPlaceholderText(tr("Start typing shelfmark..."))
        self._setup_completer(self.frag_b_input)
        self._selected_doc_id_b = None  # Store document_id when picked from list
        self._picked_b = []  # several fragments B chosen from the shelf: [(shelfmark, sys_id)]
        # the several shown last and the box's text for them: the box reading that text again (an
        # Undo) takes them back; every shelfmark ever shown as several, to refuse what is left of a
        # list typed over
        self._several_text, self._several_picks, self._several_known = '', [], set()
        # Clear stored doc_id(s) when user types (need to resolve from shelfmark instead)
        self.frag_b_input.textChanged.connect(self._frag_b_edited)
        frag_b_layout.addWidget(self.frag_b_input, 1)

        # Pick from the shelf, one or several (a join holds any number of fragments): each is
        # fragment B by its record, as the list's pick (text, then the id)
        from desktop.widgets.shelf_pick_button import ShelfPickButton
        self.btn_frag_b_shelf = ShelfPickButton(self, on_several=self._fragments_b_from_shelf)

        # "From List" button
        if self.lists_mgr:
            self.btn_from_list = QPushButton()
            set_row_icon(self.btn_from_list, "tool:lists")
            self.btn_from_list.setFixedWidth(30)
            self.btn_from_list.setToolTip(tr("Pick from personal list"))
            self.btn_from_list.clicked.connect(self._show_list_picker)
            frag_b_layout.addWidget(self.btn_from_list)

        # "Find joins in Join Lab" button — open the Workbench anchored on Fragment A (plain, no pick-back)
        self.btn_vs_pick = QPushButton()
        set_row_icon(self.btn_vs_pick, "tool:joins")
        self.btn_vs_pick.setFixedWidth(30)
        self.btn_vs_pick.setToolTip(tr("find joins in joins lab"))
        self.btn_vs_pick.clicked.connect(self._show_vs_picker)
        frag_b_layout.addWidget(self.btn_vs_pick)
        frag_b_layout.addWidget(self.btn_frag_b_shelf)

        frag_b_widget = QWidget()
        frag_b_widget.setLayout(frag_b_layout)
        frag_b_layout.setContentsMargins(0, 0, 0, 0)
        create_layout.addWidget(frag_b_widget, 0, 3)

        # Relationship type
        create_layout.addWidget(QLabel(tr("Relationship:")), 1, 0)
        self.type_combo = QComboBox()
        self.type_combo.addItem(tr("Not sure / Related"), "")
        self.type_combo.addItem(tr("Physical join"), "physical_join")
        self.type_combo.addItem(tr("Same composition"), "same_composition")
        create_layout.addWidget(self.type_combo, 1, 1)

        # Notes
        create_layout.addWidget(QLabel(tr("Notes:")), 1, 2)
        self.notes_input = QLineEdit()
        self.notes_input.setPlaceholderText(tr("Optional notes about this join"))
        create_layout.addWidget(self.notes_input, 1, 3)

        # Create button
        self.btn_create = QPushButton(tr("Create Join"))
        theme.set_role(self.btn_create, theme.PRIMARY_ROLE)
        self.btn_create.clicked.connect(self.create_new_join)
        create_layout.addWidget(self.btn_create, 0, 4, 2, 1)

        # Login message
        if not self.client.is_logged_in():
            self.btn_create.setEnabled(False)
            login_msg = QLabel(tr("Login to create joins"))
            login_msg.setStyleSheet("color: #e74c3c; font-size: 11px;")
            create_layout.addWidget(login_msg, 2, 0, 1, 5)

        layout.addWidget(create_group)

        # ---- Bottom Buttons ----
        btn_layout = QHBoxLayout()

        self.btn_refresh = QPushButton(tr("Refresh"))
        self.btn_refresh.clicked.connect(lambda: self.load_joins(force_fresh=True))
        btn_layout.addWidget(self.btn_refresh)

        self.btn_delete = QPushButton(tr("Delete Selected Join"))
        self.btn_delete.setEnabled(False)
        self.btn_delete.clicked.connect(self.delete_selected_join)
        # Only show delete button for admins
        is_admin = (self.client.is_logged_in() and
                    self.client.current_user and
                    self.client.current_user.role == 'admin')
        self.btn_delete.setVisible(is_admin)
        self.btn_delete.setToolTip(tr("Delete selected join (admin only)"))
        btn_layout.addWidget(self.btn_delete)

        btn_layout.addStretch()

        self.btn_close = QPushButton(tr("Close"))
        self.btn_close.clicked.connect(self.accept)
        btn_layout.addWidget(self.btn_close)

        layout.addLayout(btn_layout)

        # Connect selection changes
        self.fragments_list.itemSelectionChanged.connect(self.on_fragment_selection_changed)
        self.table.itemSelectionChanged.connect(self.on_table_selection_changed)

    def _setup_completer(self, line_edit: QLineEdit):
        """Setup autocomplete on a line edit using the parent's completer/model."""
        import re

        # Try to get model from parent's shelf_completer or shelf_model
        model = None
        if self.shelf_completer and hasattr(self.shelf_completer, 'model'):
            model = self.shelf_completer.model()
        elif self.shelf_model:
            model = self.shelf_model

        if not model:
            return

        # Create a custom completer that normalizes input like ShelfmarkCompleter
        class NormalizingCompleter(QCompleter):
            @staticmethod
            def normalize(text):
                t = re.sub(r'^\s*m[\.\s]*s[\.\s]*\.?\s*', '', text, flags=re.IGNORECASE)
                return re.sub(r"[^\w\./]", "", t).lower()

            def splitPath(self, path):
                return [self.normalize(path)]

            def pathFromIndex(self, index):
                return index.data(Qt.ItemDataRole.DisplayRole)

        completer = NormalizingCompleter(model, self)
        completer.setCompletionRole(Qt.ItemDataRole.UserRole)
        completer.setCaseSensitivity(Qt.CaseSensitivity.CaseInsensitive)
        completer.setCompletionMode(QCompleter.CompletionMode.PopupCompletion)
        completer.setFilterMode(Qt.MatchFlag.MatchStartsWith)
        line_edit.setCompleter(completer)

    def _get_fjms_joins(self):
        """Get FJMS scholarly joins for the current document.

        Returns:
            tuple: (fjms_fragment_shelfmarks, fjms_joins, fjms_fragment_details)
        """
        try:
            from shared.fjms_service import get_fjms_service
            fjms_svc = get_fjms_service()
            if not fjms_svc.is_available() or not self.document_id:
                return [], [], []

            fjms_members = fjms_svc.get_join_group(self.document_id)
            if not fjms_members:
                return [], [], []

            plain_shelfmark = self.shelfmark
            if plain_shelfmark and ' | ' in plain_shelfmark:
                plain_shelfmark = plain_shelfmark.split(' | ')[-1]
            current_upper = plain_shelfmark.upper() if plain_shelfmark else ''

            fjms_shelfmarks = []
            fjms_joins = []
            fjms_details = []

            for member in fjms_members:
                alma_id = member.get('alma_id', '')
                # Resolve shelfmark from metadata manager
                shelf = None
                if self.meta_mgr and alma_id:
                    try:
                        shelf, _ = self.meta_mgr.get_meta_for_id(alma_id)
                    except Exception:
                        pass
                if not shelf or shelf == 'Unknown':
                    shelf = alma_id  # Fallback to raw alma_id

                fjms_shelfmarks.append(shelf)
                fjms_details.append({'shelfmark': shelf, 'document_id': alma_id})

                # Skip self-join
                if shelf.upper() == current_upper:
                    continue

                fjms_joins.append({
                    'id': None,
                    'fragment_a': plain_shelfmark or '',
                    'fragment_b': shelf,
                    'relationship_type': ', '.join(member.get('join_types', [])) if member.get('join_types') else '',
                    'source': 'FJMS',
                    'created_by_username': ', '.join(member.get('scholar_names', [])) if member.get('scholar_names') else '',
                    'created_at': '',
                    'notes': '',
                })

            return fjms_shelfmarks, fjms_joins, fjms_details
        except Exception as e:
            logger.error(f"Error getting FJMS joins: {e}")
            return [], [], []

    def _merge_fjms_joins_into_display(self, existing_fragments_upper):
        """Merge FJMS scholarly joins into an already-populated display.

        Args:
            existing_fragments_upper: Set of uppercased shelfmark strings already in fragments list

        Returns the count of FJMS joins added.
        """
        fjms_frags, fjms_joins, fjms_details = self._get_fjms_joins()
        if not fjms_joins:
            return 0

        # Extract plain shelfmark
        plain_shelfmark = self.shelfmark
        if plain_shelfmark and ' | ' in plain_shelfmark:
            plain_shelfmark = plain_shelfmark.split(' | ')[-1]

        # Add new FJMS fragments not already displayed (deduplicate)
        for frag in fjms_frags:
            if frag.upper() in existing_fragments_upper:
                continue
            existing_fragments_upper.add(frag.upper())

            title = ""
            # Try to get title from details
            doc_id = None
            for fd in fjms_details:
                if fd.get('shelfmark', '').upper() == frag.upper():
                    doc_id = fd.get('document_id')
                    break
            if doc_id and self.meta_mgr:
                try:
                    _, title = self.meta_mgr.get_meta_for_id(doc_id)
                    if title and len(title) > 35:
                        title = title[:35] + "..."
                except Exception:
                    pass

            display_text = f"{frag} - {title}" if title else frag
            item = QListWidgetItem(display_text)
            item.setData(Qt.ItemDataRole.UserRole, frag)
            if plain_shelfmark and frag.upper() == plain_shelfmark.upper():
                item.setForeground(QColor('#27ae60'))
                item.setText(f"{display_text} ({tr('current')})")
            self.fragments_list.addItem(item)

        # Build lookup: pair -> row index for existing joins in the table
        existing_pair_rows = {}  # (fa_upper, fb_upper) -> row_index
        for r in range(self.table.rowCount()):
            fa = self.table.item(r, 0).text().upper() if self.table.item(r, 0) else ''
            fb = self.table.item(r, 1).text().upper() if self.table.item(r, 1) else ''
            if fa and fb:
                existing_pair_rows[(fa, fb)] = r
                existing_pair_rows[(fb, fa)] = r

        deduped_fjms_joins = []
        for fj in fjms_joins:
            pair = (fj.get('fragment_a', '').upper(), fj.get('fragment_b', '').upper())
            if pair in existing_pair_rows:
                # Merge FJMS source into existing row instead of dropping
                existing_row = existing_pair_rows[pair]

                # Update source column (col 3) to show dual source
                source_item = self.table.item(existing_row, 3)
                if source_item:
                    current_source = source_item.text()
                    if 'FJMS' not in current_source:
                        new_source = f"{current_source}, FJMS" if current_source else "FJMS"
                        source_item.setText(new_source)
                        source_item.setForeground(QColor('#555555'))  # Neutral color for dual-source

                # Merge scholar name (col 4) if existing is empty
                fjms_scholar = fj.get('created_by_username', '')
                existing_scholar = self.table.item(existing_row, 4)
                if fjms_scholar and existing_scholar and not existing_scholar.text():
                    existing_scholar.setText(fjms_scholar)

                # Merge relationship type (col 2) if existing is empty or Unknown
                fjms_rel = fj.get('relationship_type', '')
                if fjms_rel:
                    existing_rel = self.table.item(existing_row, 2)
                    if existing_rel:
                        existing_rel_text = existing_rel.text()
                        unknown_label = tr('Unknown')
                        if not existing_rel_text or existing_rel_text == unknown_label:
                            rel_display = {
                                'physical_join': tr('Physical join'),
                                'physical': tr('Physical join'),
                                'same_composition': tr('Same composition'),
                                'content': tr('Same composition'),
                                'uncertain': tr('Unknown'),
                            }.get(fjms_rel, fjms_rel)
                            existing_rel.setText(rel_display)
                        elif fjms_rel not in existing_rel_text:
                            fjms_rel_display = {
                                'physical_join': tr('Physical join'),
                                'physical': tr('Physical join'),
                                'same_composition': tr('Same composition'),
                                'content': tr('Same composition'),
                                'uncertain': tr('Unknown'),
                            }.get(fjms_rel, fjms_rel)
                            if fjms_rel_display not in existing_rel_text:
                                existing_rel.setText(f"{existing_rel_text}, {fjms_rel_display}")
            else:
                deduped_fjms_joins.append(fj)
                existing_pair_rows[pair] = None  # Mark as seen (no row to update)
                existing_pair_rows[(pair[1], pair[0])] = None

        # Add truly new FJMS join rows (reuse _add_pgp_join_rows pattern with FJMS styling)
        for join in deduped_fjms_joins:
            row = self.table.rowCount()
            self.table.insertRow(row)

            frag_a = join.get('fragment_a', '')
            frag_b = join.get('fragment_b', '')

            self.table.setItem(row, 0, QTableWidgetItem(frag_a))
            self.table.setItem(row, 1, QTableWidgetItem(frag_b))

            rel_type = join.get('relationship_type')
            rel_display = {
                'physical_join': tr('Physical join'),
                'physical': tr('Physical join'),
                'same_composition': tr('Same composition'),
                'content': tr('Same composition'),
                'uncertain': tr('Unknown'),
            }.get(rel_type, rel_type or tr('Unknown'))
            self.table.setItem(row, 2, QTableWidgetItem(rel_display))

            # FJMS source label with purple color
            source_item = QTableWidgetItem('FJMS')
            source_item.setForeground(QColor('#7e22ce'))
            self.table.setItem(row, 3, source_item)

            self.table.setItem(row, 4, QTableWidgetItem(join.get('created_by_username', '')))
            self.table.setItem(row, 5, QTableWidgetItem(''))
            self.table.setItem(row, 6, QTableWidgetItem(join.get('notes', '')))

            # Store None as join ID (prevents deletion)
            self.table.item(row, 0).setData(Qt.ItemDataRole.UserRole, None)

        return len(deduped_fjms_joins)

    def _get_pgp_joins(self):
        """Get PGP multi-fragment joins for the current document, if any.

        Returns:
            tuple: (pgp_fragment_shelfmarks, pgp_joins, pgp_fragment_details) where
                   pgp_fragment_shelfmarks is a list of shelfmark strings,
                   pgp_joins is a list of join dicts, and
                   pgp_fragment_details is a list of {shelfmark, document_id} dicts.
                   Returns ([], [], []) if no PGP joins exist.
        """
        try:
            from shared.document_service import get_document_for_fragment, get_fragments_for_document

            # Look up PGP document for this fragment
            pgp_doc = get_document_for_fragment(self.document_id)
            if not pgp_doc:
                return [], [], []

            pgpid = pgp_doc.get('pgpid')
            if not pgpid:
                return [], [], []

            # Get all fragments for this PGP document
            pgp_fragments = get_fragments_for_document(pgpid)

            # Only include if there are MORE THAN 1 unique sys_ids
            # (filters out single-fragment PGP documents - no false "Related Fragments")
            unique_sys_ids = set()
            for pf in pgp_fragments:
                sid = pf.get('sys_id')
                if sid:
                    unique_sys_ids.add(sid)

            if len(unique_sys_ids) <= 1:
                return [], [], []

            # Extract plain shelfmark for comparison
            plain_shelfmark = self.shelfmark
            if plain_shelfmark and ' | ' in plain_shelfmark:
                plain_shelfmark = plain_shelfmark.split(' | ')[-1]
            current_shelfmark_upper = plain_shelfmark.upper() if plain_shelfmark else ''

            pgp_fragment_shelfmarks = []
            pgp_joins = []
            pgp_fragment_details = []

            for pf in pgp_fragments:
                pf_shelfmark = pf.get('shelfmark', '')
                pf_sys_id = pf.get('sys_id', '')

                if not pf_shelfmark:
                    continue

                pgp_fragment_shelfmarks.append(pf_shelfmark)
                pgp_fragment_details.append({
                    'shelfmark': pf_shelfmark,
                    'document_id': pf_sys_id
                })

                # Skip current shelfmark for join entries (don't create self-join)
                if pf_shelfmark.upper() == current_shelfmark_upper:
                    continue

                pgp_joins.append({
                    'id': None,  # Not user-created, prevents delete
                    'fragment_a': plain_shelfmark or '',
                    'fragment_b': pf_shelfmark,
                    'relationship_type': 'same_composition',
                    'source': 'PGP',
                    'created_by_username': '',
                    'created_at': '',
                    'notes': f'PGP Document #{pgpid}',
                    'document_id_b': pf_sys_id  # For navigation
                })

            return pgp_fragment_shelfmarks, pgp_joins, pgp_fragment_details
        except Exception as e:
            logger.error(f"Error getting PGP joins: {e}")
            return [], [], []

    def load_joins(self, force_fresh: bool = False):
        """Load connected fragments - from cache if available, else API

        Args:
            force_fresh: If True, try to refresh from API first (but fall back to cache if unavailable)
        """
        # Always clear community section before repopulating
        self._clear_community_section()

        if not self.shelfmark and not self.document_id:
            self.cluster_info.setText(tr("No shelfmark available"))
            self._load_community_joins()
            return

        self.fragments_list.clear()
        self.table.setRowCount(0)

        # Extract plain shelfmark (without library prefix like "Cambridge | ")
        plain_shelfmark = self.shelfmark
        if plain_shelfmark and ' | ' in plain_shelfmark:
            plain_shelfmark = plain_shelfmark.split(' | ')[-1]

        # Helper to get local cache data
        def get_local_cache():
            if not self.joins_mgr:
                return None
            cached = None
            # First try document_id lookup (most reliable)
            if self.document_id:
                cached = self.joins_mgr.get_connected_fragments_by_id(self.document_id)
            # Fall back to plain shelfmark lookup
            if (not cached or cached.get('total_fragments', 0) <= 1) and plain_shelfmark:
                cached = self.joins_mgr.get_connected_fragments(plain_shelfmark, self.document_id)
            return cached

        # Check server availability first (500ms timeout)
        server_available = self.client.is_server_available()

        # If server unavailable, always use local cache
        if not server_available:
            cached = get_local_cache()
            if cached and (cached.get('total_joins', 0) > 0 or cached.get('total_fragments', 0) > 1):
                self._display_cached_joins(cached)
            else:
                # No user joins in cache - still check PGP and FJMS joins
                pgp_frags, pgp_joins, pgp_details = self._get_pgp_joins()
                if pgp_joins:
                    self._display_pgp_only_joins(pgp_frags, pgp_joins, pgp_details)
                else:
                    # Try FJMS joins as last resort
                    fjms_frags, fjms_joins, fjms_details = self._get_fjms_joins()
                    if fjms_joins:
                        self._display_pgp_only_joins(fjms_frags, fjms_joins, fjms_details)
                    else:
                        self.cluster_info.setText(tr("No joins found (offline)"))
            self._load_community_joins()
            return

        # Server is available
        # If not force_fresh, try local cache first
        if not force_fresh:
            cached = get_local_cache()
            if cached and (cached.get('total_joins', 0) > 0 or cached.get('total_fragments', 0) > 1):
                self._display_cached_joins(cached)
                self._load_community_joins()
                return

        # Load from API - prefer document_id lookup
        if self.document_id:
            self.connected_data = self.client.get_connected_fragments_by_id(self.document_id)
        else:
            self.connected_data = self.client.get_connected_fragments(plain_shelfmark or self.shelfmark)

        if not self.connected_data:
            # No user joins from API - still check PGP and FJMS joins
            pgp_frags, pgp_joins, pgp_details = self._get_pgp_joins()
            if pgp_joins:
                self._display_pgp_only_joins(pgp_frags, pgp_joins, pgp_details)
            else:
                # Try FJMS joins as last resort
                fjms_frags, fjms_joins, fjms_details = self._get_fjms_joins()
                if fjms_joins:
                    self._display_pgp_only_joins(fjms_frags, fjms_joins, fjms_details)
                else:
                    self.cluster_info.setText(tr("No joins found"))
            self._load_community_joins()
            return

        # Update local cache with fetched data
        if self.joins_mgr and self.connected_data:
            self._update_local_cache(self.connected_data)

        self._display_connected_data(self.connected_data)
        self._load_community_joins()

    def _clear_community_section(self):
        """Clear all widgets from the community container."""
        while self.community_layout.count():
            item = self.community_layout.takeAt(0)
            if item.widget():
                item.widget().deleteLater()

    def _load_community_joins(self):
        """Load published community puzzle joins for the current fragment."""
        if not self.document_id or not self.client:
            return
        try:
            community_joins = self.client.get_published_joins_for_fragment(self.document_id)
            if not community_joins:
                return

            separator = QFrame()
            separator.setFrameShape(QFrame.Shape.HLine)
            self.community_layout.addWidget(separator)

            header = QLabel(f"<b>{tr('Community Puzzle Joins')}</b>")
            header.setStyleSheet("font-size: 13px; color: #00bcd4;")
            self.community_layout.addWidget(header)

            for cj in community_joins:
                cj_frame = QFrame()
                cj_frame.setStyleSheet("border: 1px solid #00bcd4; border-radius: 4px; padding: 6px;")
                cj_layout = QHBoxLayout(cj_frame)
                cj_layout.addWidget(QLabel(cj.get('title', 'Untitled')))
                author = cj.get('author_name', '')
                if author:
                    author_label = QLabel(f"by {author}")
                    author_label.setStyleSheet("color: gray; font-size: 11px;")
                    cj_layout.addWidget(author_label)
                shelfmarks = cj.get('shelfmarks', [])
                if shelfmarks:
                    sm_label = QLabel(' + '.join(shelfmarks[:3]))
                    sm_label.setStyleSheet("color: #3498db; font-family: monospace; font-size: 11px;")
                    cj_layout.addWidget(sm_label)
                cj_layout.addStretch()
                btn_open = QPushButton(tr("Open in Puzzle"))
                theme.set_role(btn_open, theme.QUIET_ROLE)
                btn_open.clicked.connect(lambda _, jid=cj['id']: self._fork_and_open_puzzle(jid))
                cj_layout.addWidget(btn_open)
                self.community_layout.addWidget(cj_frame)
        except Exception as e:
            logger.error(f"Error loading community puzzle joins: {e}")

    def _fork_and_open_puzzle(self, join_id: str):
        """Fork a community join and open it in PuzzleCanvasWindow."""
        if not self.client:
            return
        new_doc_id = self.client.fork_puzzle_join(join_id)
        if not new_doc_id:
            QMessageBox.warning(self, tr("Error"), tr("Could not fork puzzle join"))
            return
        # Walk parent chain to find GenizahGUI (may be 1 or 2 hops up)
        widget = self.parent()
        while widget and not hasattr(widget, '_open_puzzle_window'):
            widget = widget.parent()
        if widget:
            widget._open_puzzle_window()
            if widget._puzzle_window:
                widget._puzzle_window._load_document(new_doc_id)
            self.accept()
        else:
            QMessageBox.information(self, tr("Forked"), tr("Join forked to local workspace. Open Fragment Puzzle to view it."))

    def _update_local_cache(self, connected_data):
        """Update the local JoinsManager cache with data fetched from API."""
        if not self.joins_mgr:
            return

        # Get joins from the response
        joins = []
        if hasattr(connected_data, 'joins'):
            joins = connected_data.joins
        elif isinstance(connected_data, dict):
            joins = connected_data.get('joins', [])

        # Get fragment_details for document_id mapping
        fragment_details = []
        if hasattr(connected_data, 'fragment_details'):
            fragment_details = connected_data.fragment_details
        elif isinstance(connected_data, dict):
            fragment_details = connected_data.get('fragment_details', [])

        # Build document_id mapping from fragment_details
        doc_id_map = {}
        for fd in fragment_details:
            if hasattr(fd, 'shelfmark') and hasattr(fd, 'document_id'):
                if fd.document_id:
                    doc_id_map[fd.shelfmark] = fd.document_id
            elif isinstance(fd, dict):
                shelf = fd.get('shelfmark', '')
                doc_id = fd.get('document_id')
                if shelf and doc_id:
                    doc_id_map[shelf] = doc_id

        # Add each join to the local cache
        for join in joins:
            join_dict = {}
            if hasattr(join, 'id'):
                # It's a Join object
                join_dict = {
                    'id': join.id,
                    'fragment_a': join.fragment_a,
                    'fragment_b': join.fragment_b,
                    'document_id_a': getattr(join, 'document_id_a', None) or doc_id_map.get(join.fragment_a),
                    'document_id_b': getattr(join, 'document_id_b', None) or doc_id_map.get(join.fragment_b),
                    'relationship_type': join.relationship_type,
                    'notes': join.notes,
                    'source': join.source,
                    'created_by_username': getattr(join, 'created_by_username', None),
                    'created_at': getattr(join, 'created_at', None)
                }
            elif isinstance(join, dict):
                join_dict = {
                    'id': join.get('id'),
                    'fragment_a': join.get('fragment_a'),
                    'fragment_b': join.get('fragment_b'),
                    'document_id_a': join.get('document_id_a') or doc_id_map.get(join.get('fragment_a', '')),
                    'document_id_b': join.get('document_id_b') or doc_id_map.get(join.get('fragment_b', '')),
                    'relationship_type': join.get('relationship_type'),
                    'notes': join.get('notes'),
                    'source': join.get('source'),
                    'created_by_username': join.get('created_by_username'),
                    'created_at': join.get('created_at')
                }

            if join_dict.get('id'):
                # Add to local cache, in place of what it had: also under the shelfmarks it had there
                if known := self.joins_mgr.data['joins'].get(join_dict['id']):
                    self.joins_mgr._unindex_join(known)
                self.joins_mgr.data['joins'][join_dict['id']] = join_dict
                self.joins_mgr._index_join(join_dict)

        # Save the updated cache
        self.joins_mgr.save()

    def _display_pgp_only_joins(self, pgp_frags, pgp_joins, pgp_details):
        """Display PGP-only joins when no user joins exist."""
        # Extract plain shelfmark for comparison
        plain_shelfmark = self.shelfmark
        if plain_shelfmark and ' | ' in plain_shelfmark:
            plain_shelfmark = plain_shelfmark.split(' | ')[-1]

        total_frags = len(set(pgp_frags))
        total_joins = len(pgp_joins)
        self.cluster_info.setText(
            tr("{} fragments in cluster, {} joins (PGP)").format(total_frags, total_joins)
        )

        # Build shelfmark -> document_id map from PGP details
        shelfmark_to_docid = {}
        for pd in pgp_details:
            shelf = pd.get('shelfmark', '')
            doc_id = pd.get('document_id')
            if shelf and doc_id:
                shelfmark_to_docid[shelf.upper()] = doc_id

        # Build fallback map from csv_bank
        shelf_to_sys = {}
        if self.meta_mgr and hasattr(self.meta_mgr, 'csv_bank'):
            shelf_to_sys = shelfmark_map(self.meta_mgr.csv_bank, self._normalize_shelfmark)

        # Populate fragments list (deduplicated)
        seen_upper = set()
        for frag in pgp_frags:
            if frag.upper() in seen_upper:
                continue
            seen_upper.add(frag.upper())

            title = ""
            doc_id = shelfmark_to_docid.get(frag.upper())
            if not doc_id and self.meta_mgr:
                norm_frag = self._normalize_shelfmark(frag)
                doc_id = shelf_to_sys.get(norm_frag)
            if doc_id and self.meta_mgr:
                try:
                    _, title = self.meta_mgr.get_meta_for_id(doc_id)
                    if title and len(title) > 35:
                        title = title[:35] + "..."
                except (KeyError, AttributeError, IndexError):
                    pass

            display_text = f"{frag} - {title}" if title else frag
            item = QListWidgetItem(display_text)
            item.setData(Qt.ItemDataRole.UserRole, frag)
            if plain_shelfmark and frag.upper() == plain_shelfmark.upper():
                item.setForeground(QColor('#27ae60'))
                item.setText(f"{display_text} ({tr('current')})")
            self.fragments_list.addItem(item)

        # Populate joins table with PGP joins
        self._add_pgp_join_rows(pgp_joins, plain_shelfmark)

        # Also merge FJMS joins
        existing_frags_upper = set(f.upper() for f in pgp_frags)
        fjms_count = self._merge_fjms_joins_into_display(existing_frags_upper)
        if fjms_count > 0:
            new_total_joins = total_joins + fjms_count
            new_total_frags = self.fragments_list.count()
            self.cluster_info.setText(
                tr("{} fragments in cluster, {} joins").format(new_total_frags, new_total_joins)
            )

        self.table.resizeColumnsToContents()

    def _add_pgp_join_rows(self, pgp_joins, plain_shelfmark):
        """Add PGP join rows to the joins table with green PGP source styling."""
        for join in pgp_joins:
            row = self.table.rowCount()
            self.table.insertRow(row)

            frag_a = join.get('fragment_a', '')
            frag_b = join.get('fragment_b', '')

            self.table.setItem(row, 0, QTableWidgetItem(frag_a))
            self.table.setItem(row, 1, QTableWidgetItem(frag_b))

            rel_type = join.get('relationship_type')
            rel_display = {
                'physical_join': tr('Physical join'),
                'physical': tr('Physical join'),
                'same_composition': tr('Same composition'),
                'content': tr('Same composition'),
                'uncertain': tr('Unknown'),
            }.get(rel_type, rel_type or tr('Unknown'))
            self.table.setItem(row, 2, QTableWidgetItem(rel_display))

            # PGP source label with green color
            source_item = QTableWidgetItem(join.get('source', 'PGP'))
            source_item.setForeground(QColor('#27ae60'))
            self.table.setItem(row, 3, source_item)

            self.table.setItem(row, 4, QTableWidgetItem(join.get('created_by_username', '')))

            date_str = safe_date_str(join.get('created_at'))
            self.table.setItem(row, 5, QTableWidgetItem(date_str))
            self.table.setItem(row, 6, QTableWidgetItem(join.get('notes', '')))

            # Store None as join ID (prevents deletion)
            self.table.item(row, 0).setData(Qt.ItemDataRole.UserRole, None)

            # Highlight direct joins (PGP joins always involve current shelfmark)
            is_direct = (frag_a.upper() == plain_shelfmark.upper() or
                         frag_b.upper() == plain_shelfmark.upper()) if plain_shelfmark else False
            if is_direct:
                palette = self.palette()
                is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
                highlight_color = QColor('#1b4332') if is_dark else QColor('#e8f5e9')
                for col in range(self.table.columnCount()):
                    item = self.table.item(row, col)
                    if item:
                        item.setBackground(highlight_color)

    def _merge_pgp_joins_into_display(self, existing_fragments_upper):
        """Merge PGP joins into an already-populated display.

        Args:
            existing_fragments_upper: Set of uppercased shelfmark strings already in fragments list

        Modifies the fragments list and joins table in-place, adding PGP joins.
        Returns the count of PGP joins added.
        """
        pgp_frags, pgp_joins, pgp_details = self._get_pgp_joins()
        if not pgp_joins:
            return 0

        # Extract plain shelfmark
        plain_shelfmark = self.shelfmark
        if plain_shelfmark and ' | ' in plain_shelfmark:
            plain_shelfmark = plain_shelfmark.split(' | ')[-1]

        # Build shelfmark -> document_id map
        shelfmark_to_docid = {}
        for pd in pgp_details:
            shelf = pd.get('shelfmark', '')
            doc_id = pd.get('document_id')
            if shelf and doc_id:
                shelfmark_to_docid[shelf.upper()] = doc_id

        # Build fallback map from csv_bank
        shelf_to_sys = {}
        if self.meta_mgr and hasattr(self.meta_mgr, 'csv_bank'):
            shelf_to_sys = shelfmark_map(self.meta_mgr.csv_bank, self._normalize_shelfmark)

        # Add new PGP fragments not already displayed (deduplicate)
        for frag in pgp_frags:
            if frag.upper() in existing_fragments_upper:
                continue
            existing_fragments_upper.add(frag.upper())

            title = ""
            doc_id = shelfmark_to_docid.get(frag.upper())
            if not doc_id and self.meta_mgr:
                norm_frag = self._normalize_shelfmark(frag)
                doc_id = shelf_to_sys.get(norm_frag)
            if doc_id and self.meta_mgr:
                try:
                    _, title = self.meta_mgr.get_meta_for_id(doc_id)
                    if title and len(title) > 35:
                        title = title[:35] + "..."
                except (KeyError, AttributeError, IndexError):
                    pass

            display_text = f"{frag} - {title}" if title else frag
            item = QListWidgetItem(display_text)
            item.setData(Qt.ItemDataRole.UserRole, frag)
            if plain_shelfmark and frag.upper() == plain_shelfmark.upper():
                item.setForeground(QColor('#27ae60'))
                item.setText(f"{display_text} ({tr('current')})")
            self.fragments_list.addItem(item)

        # Deduplicate PGP joins against existing user joins in the table
        existing_pairs = set()
        for r in range(self.table.rowCount()):
            fa = self.table.item(r, 0).text().upper() if self.table.item(r, 0) else ''
            fb = self.table.item(r, 1).text().upper() if self.table.item(r, 1) else ''
            if fa and fb:
                existing_pairs.add((fa, fb))
                existing_pairs.add((fb, fa))

        deduped_pgp_joins = []
        for pj in pgp_joins:
            pair = (pj.get('fragment_a', '').upper(), pj.get('fragment_b', '').upper())
            if pair not in existing_pairs:
                deduped_pgp_joins.append(pj)
                existing_pairs.add(pair)
                existing_pairs.add((pair[1], pair[0]))

        # Add PGP join rows
        self._add_pgp_join_rows(deduped_pgp_joins, plain_shelfmark)
        return len(deduped_pgp_joins)

    def _display_cached_joins(self, cached: dict):
        """Display joins from the local cache."""
        total_frags = cached.get('total_fragments', 0)
        total_joins = cached.get('total_joins', 0)

        if total_frags <= 1:
            self.cluster_info.setText(tr("No joins found"))
        else:
            self.cluster_info.setText(tr("{} fragments in cluster, {} joins").format(total_frags, total_joins))

        # Extract plain shelfmark for comparison (without library prefix)
        plain_shelfmark = self.shelfmark
        if plain_shelfmark and ' | ' in plain_shelfmark:
            plain_shelfmark = plain_shelfmark.split(' | ')[-1]

        # Populate fragments list - use fragment_details if available for document_id lookup
        named = records_by_name(cached.get('fragment_details'))
        fragments = cached.get('fragments', [])

        # Build fallback map from csv_bank for shelfmarks without document_id
        shelf_to_sys = {}
        if self.meta_mgr and hasattr(self.meta_mgr, 'csv_bank'):
            shelf_to_sys = shelfmark_map(self.meta_mgr.csv_bank, self._normalize_shelfmark)

        for frag in fragments:
            # Try to get title using document_id
            title = ""
            doc_id = next_record(named, frag)

            # Fallback: look up sys_id from csv_bank using normalized shelfmark
            if not doc_id and self.meta_mgr:
                norm_frag = self._normalize_shelfmark(frag)
                doc_id = shelf_to_sys.get(norm_frag)

            if doc_id and self.meta_mgr:
                try:
                    _, title = self.meta_mgr.get_meta_for_id(doc_id)
                    if title and len(title) > 35:
                        title = title[:35] + "..."
                except (KeyError, AttributeError, IndexError):
                    pass

            display_text = f"{frag} - {title}" if title else frag
            item = QListWidgetItem(display_text)
            item.setData(Qt.ItemDataRole.UserRole, frag)  # Store plain shelfmark for navigation

            # Compare with plain shelfmark (joins store plain shelfmarks)
            if plain_shelfmark and frag.upper() == plain_shelfmark.upper():
                item.setForeground(QColor('#27ae60'))
                item.setText(f"{display_text} ({tr('current')})")
            self.fragments_list.addItem(item)

        # Populate joins table
        for join in cached.get('joins', []):
            row = self.table.rowCount()
            self.table.insertRow(row)

            frag_a = join.get('fragment_a', '')
            frag_b = join.get('fragment_b', '')

            self.table.setItem(row, 0, QTableWidgetItem(frag_a))
            self.table.setItem(row, 1, QTableWidgetItem(frag_b))

            rel_type = join.get('relationship_type')
            rel_display = {
                'physical_join': tr('Physical join'),
                'physical': tr('Physical join'),
                'same_composition': tr('Same composition'),
                'content': tr('Same composition'),
                'uncertain': tr('Unknown'),
            }.get(rel_type, rel_type or tr('Unknown'))
            self.table.setItem(row, 2, QTableWidgetItem(rel_display))

            self.table.setItem(row, 3, QTableWidgetItem(join.get('source', 'user')))
            self.table.setItem(row, 4, QTableWidgetItem(join.get('created_by_username', '')))

            date_str = safe_date_str(join.get('created_at'))
            self.table.setItem(row, 5, QTableWidgetItem(date_str))
            self.table.setItem(row, 6, QTableWidgetItem(join.get('notes', '')))

            self.table.item(row, 0).setData(Qt.ItemDataRole.UserRole, join.get('id'))

            # Highlight direct joins (joins that involve the current shelfmark)
            is_direct = (frag_a.upper() == plain_shelfmark.upper() or
                         frag_b.upper() == plain_shelfmark.upper()) if plain_shelfmark else False
            if is_direct:
                # Use palette-aware color for dark mode support
                palette = self.palette()
                is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
                highlight_color = QColor('#1b4332') if is_dark else QColor('#e8f5e9')
                for col in range(self.table.columnCount()):
                    item = self.table.item(row, col)
                    if item:
                        item.setBackground(highlight_color)

        # Merge PGP joins into display
        existing_frags_upper = set(f.upper() for f in fragments)
        pgp_count = self._merge_pgp_joins_into_display(existing_frags_upper)

        # Merge FJMS scholarly joins into display
        fjms_count = self._merge_fjms_joins_into_display(existing_frags_upper)

        extra_count = pgp_count + fjms_count
        if extra_count > 0:
            new_total_joins = total_joins + extra_count
            new_total_frags = self.fragments_list.count()
            self.cluster_info.setText(
                tr("{} fragments in cluster, {} joins").format(new_total_frags, new_total_joins)
            )

        self.table.resizeColumnsToContents()

    def _display_connected_data(self, data):
        """Display joins from API response."""
        total_frags = data.total_fragments
        total_joins = data.total_joins

        if total_frags <= 1:
            self.cluster_info.setText(tr("No joins found"))
        else:
            self.cluster_info.setText(tr("{} fragments in cluster, {} joins").format(total_frags, total_joins))

        # Extract plain shelfmark for comparison (without library prefix)
        plain_shelfmark = self.shelfmark
        if plain_shelfmark and ' | ' in plain_shelfmark:
            plain_shelfmark = plain_shelfmark.split(' | ')[-1]

        # Build a map of shelfmark -> document_id from fragment_details
        shelfmark_to_docid = {}
        for fd in data.fragment_details:
            shelf = fd.shelfmark
            doc_id = fd.document_id
            if shelf and doc_id:
                shelfmark_to_docid[shelf.upper()] = doc_id

        # Build fallback map from csv_bank for shelfmarks without document_id
        shelf_to_sys = {}
        if self.meta_mgr and hasattr(self.meta_mgr, 'csv_bank'):
            shelf_to_sys = shelfmark_map(self.meta_mgr.csv_bank, self._normalize_shelfmark)

        # Populate fragments list
        for frag in data.fragments:
            # Try to get title using document_id
            title = ""
            doc_id = shelfmark_to_docid.get(frag.upper())

            # Fallback: look up sys_id from csv_bank using normalized shelfmark
            if not doc_id and self.meta_mgr:
                norm_frag = self._normalize_shelfmark(frag)
                doc_id = shelf_to_sys.get(norm_frag)

            if doc_id and self.meta_mgr:
                try:
                    _, title = self.meta_mgr.get_meta_for_id(doc_id)
                    if title and len(title) > 35:
                        title = title[:35] + "..."
                except (KeyError, AttributeError, IndexError):
                    pass

            display_text = f"{frag} - {title}" if title else frag
            item = QListWidgetItem(display_text)
            item.setData(Qt.ItemDataRole.UserRole, frag)  # Store plain shelfmark for navigation

            # Compare with plain shelfmark (joins store plain shelfmarks)
            if plain_shelfmark and frag.upper() == plain_shelfmark.upper():
                item.setForeground(QColor('#27ae60'))
                item.setText(f"{display_text} ({tr('current')})")
            self.fragments_list.addItem(item)

        # Populate joins table
        for join in data.joins:
            row = self.table.rowCount()
            self.table.insertRow(row)

            frag_a = join.fragment_a
            frag_b = join.fragment_b

            self.table.setItem(row, 0, QTableWidgetItem(frag_a))
            self.table.setItem(row, 1, QTableWidgetItem(frag_b))

            rel_display = {
                'physical_join': tr('Physical join'),
                'physical': tr('Physical join'),
                'same_composition': tr('Same composition'),
                'content': tr('Same composition'),
                'uncertain': tr('Unknown'),
            }.get(join.relationship_type, join.relationship_type or tr('Unknown'))
            self.table.setItem(row, 2, QTableWidgetItem(rel_display))

            self.table.setItem(row, 3, QTableWidgetItem(join.source or 'user'))
            self.table.setItem(row, 4, QTableWidgetItem(join.created_by_username or ""))

            date_str = safe_date_str(join.created_at)
            self.table.setItem(row, 5, QTableWidgetItem(date_str))
            self.table.setItem(row, 6, QTableWidgetItem(join.notes or ""))

            self.table.item(row, 0).setData(Qt.ItemDataRole.UserRole, join.id)

            # Highlight direct joins (joins that involve the current shelfmark)
            is_direct = (frag_a.upper() == plain_shelfmark.upper() or
                         frag_b.upper() == plain_shelfmark.upper()) if plain_shelfmark else False
            if is_direct:
                # Use palette-aware color for dark mode support
                palette = self.palette()
                is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
                highlight_color = QColor('#1b4332') if is_dark else QColor('#e8f5e9')
                for col in range(self.table.columnCount()):
                    item = self.table.item(row, col)
                    if item:
                        item.setBackground(highlight_color)

        # Merge PGP joins into display
        existing_frags_upper = set(f.upper() for f in data.fragments)
        pgp_count = self._merge_pgp_joins_into_display(existing_frags_upper)

        # Merge FJMS scholarly joins into display
        fjms_count = self._merge_fjms_joins_into_display(existing_frags_upper)

        extra_count = pgp_count + fjms_count
        if extra_count > 0:
            new_total_joins = total_joins + extra_count
            new_total_frags = self.fragments_list.count()
            self.cluster_info.setText(
                tr("{} fragments in cluster, {} joins").format(new_total_frags, new_total_joins)
            )

        self.table.resizeColumnsToContents()

    def create_new_join(self):
        """Create a new join between fragments"""
        picked = list(getattr(self, '_picked_b', None) or ())
        if len(picked) > 1:                        # several chosen from the shelf: one join to each
            self._create_several_joins(picked)
            return
        frag_a = self.frag_a_input.text().strip()
        frag_b = self.frag_b_input.text().strip()

        if not frag_a or not frag_b:
            QMessageBox.warning(self, tr("Error"), tr("Please enter both fragment shelfmarks"))
            return
        # several shown ("a; b"), then typed over: not one shelfmark. Known by the shelfmarks in it
        # (one shown as several in this dialog), not by the separator: a typed catalogue form with
        # "; " in it names none of them and is resolved as before
        known = getattr(self, '_several_known', None) or ()
        if ';' in frag_b and any(part.strip().upper() in known for part in frag_b.split(';')):
            QMessageBox.warning(self, tr("Error"), tr("Please select a fragment"))
            return

        # A fragment joined to itself: by its record when fragment B was chosen as one (two
        # records can share a shelfmark: "Ms. 1358"), else by the shelfmark typed
        picked_b = getattr(self, '_selected_doc_id_b', None)
        if (str(picked_b) == str(self.document_id)) if (picked_b and self.document_id) \
                else frag_a.upper() == frag_b.upper():
            QMessageBox.warning(self, tr("Error"), tr("Cannot join a fragment to itself"))
            return

        rel_type = self.type_combo.currentData() or None
        notes = self.notes_input.text().strip() or None

        # Always use document_id for fragment A - that's the primary identifier
        doc_id_a = self.document_id

        # Get document_id for fragment B
        doc_id_b = getattr(self, '_selected_doc_id_b', None)

        # If not picked from list, try to resolve from shelfmark using csv_bank
        if not doc_id_b and self.meta_mgr and hasattr(self.meta_mgr, 'csv_bank'):
            # The one record of that shelfmark, else the one whose shelfmark differs by its dots alone. Where
            # there are several, or it is one's former shelfmark, the resolver below asks which: it reads the
            # other call numbers too, and what was one's shelfmark may be another's second number.
            norm_frag_b = self._normalize_shelfmark(frag_b)
            norm_frag_b_no_dots = norm_frag_b.replace('.', '')
            exact, dotless, former = set(), set(), False
            for sys_id, meta in self.meta_mgr.csv_bank.items():
                for shelf in shown_names(meta):
                    norm_shelf = self._normalize_shelfmark(shelf)
                    if norm_shelf == norm_frag_b:
                        exact.add(sys_id)
                        former = former or shelf != meta.get('shelfmark')
                    elif norm_shelf.replace('.', '') == norm_frag_b_no_dots:
                        dotless.add(sys_id)
            found = exact or dotless
            doc_id_b = next(iter(found)) if len(found) == 1 and not former else None

        # Still unresolved: ask the shared resolver (catalogue forms included) off the UI
        # thread, then finish in _on_frag_b_resolved. Matches above are unchanged.
        if not doc_id_b and self.meta_mgr and hasattr(self.meta_mgr, 'resolve_system_by_shelfmark'):
            self._resolve_frag_b_then_create(frag_a, frag_b, rel_type, notes, doc_id_a)
            return

        self._finish_create_join(frag_a, frag_b, rel_type, notes, doc_id_a, doc_id_b)

    def _resolve_frag_b_then_create(self, frag_a, frag_b, rel_type, notes, doc_id_a):
        from desktop.gui_threads import ShelfmarkResolveThread, _keep_until_finished
        thread = ShelfmarkResolveThread(self.meta_mgr, frag_b)
        args = (frag_a, frag_b, rel_type, notes, doc_id_a)
        thread.resolved.connect(lambda result, a=args: self._on_frag_b_resolved(a, result))
        thread.failed.connect(lambda _err, a=args: self._on_frag_b_resolved(a, None))
        # Held by the dialog until its answer arrives (cleared in _on_frag_b_resolved, which
        # breaks the dialog -> thread -> slot -> dialog cycle), and by the module keeper once
        # RUNNING -- the keeper releases a thread that is not running yet, so start() first.
        self._frag_b_pending = thread
        self.btn_create.setEnabled(False)
        thread.start()
        _keep_until_finished(thread)

    def _on_frag_b_resolved(self, args, result):
        """One record: join with it. Several: the picker; cancel creates nothing. None
        (or a failed lookup): create the join by shelfmark only, as before."""
        try:
            from PyQt6 import sip
            if sip.isdeleted(self):
                return
        except ImportError:
            pass
        self._frag_b_pending = None
        self.btn_create.setEnabled(True)
        if not self.isVisible():
            return  # closed while the lookup ran
        frag_a, frag_b, rel_type, notes, doc_id_a = args
        doc_id_b = None
        result = result or {}
        if result.get('sys_id'):
            doc_id_b = result['sys_id']
            frag_b = result.get('selected_shelfmark') or frag_b
        elif result.get('options'):
            from desktop.shelfmark_picker import pick_shelfmark_option
            choice = pick_shelfmark_option(self, result['options'])
            if choice is None:
                return
            doc_id_b, frag_b = choice['sys_id'], choice['shelfmark']
        self._finish_create_join(frag_a, frag_b, rel_type, notes, doc_id_a, doc_id_b)

    def _finish_create_join(self, frag_a, frag_b, rel_type, notes, doc_id_a, doc_id_b):
        if doc_id_a and str(doc_id_a) == str(doc_id_b):     # typed by another of its shelfmarks
            QMessageBox.warning(self, tr("Error"), tr("Cannot join a fragment to itself"))
            return
        outcome, msg = self._create_one_join(frag_a, frag_b, rel_type, notes, doc_id_a, doc_id_b)
        if outcome == 'created':
            QMessageBox.information(self, tr("Success"), tr("Join created successfully"))
            self.frag_b_input.clear()
            self.notes_input.clear()
            # Reload to show the new join
            self.load_joins()
        elif outcome == 'offline':
            QMessageBox.information(
                self, tr("Saved Offline"),
                tr("Join saved locally. Will sync when connection is restored.")
            )
            self.frag_b_input.clear()
            self.notes_input.clear()
            self.load_joins()
        else:
            QMessageBox.critical(self, tr("Error"), tr("Failed to create join: {}").format(msg))

    def _create_one_join(self, frag_a, frag_b, rel_type, notes, doc_id_a, doc_id_b):
        """One join from fragment A to fragment B: online, added to the local cache at once; on a
        connection failure queued in the JoinsManager to sync later. Answers ``('created' |
        'offline' | None, message)``; the caller says what happened (one join, or several)."""
        # Try to create via API first
        join, msg = self.client.create_join(frag_a, frag_b, rel_type, notes, document_id_a=doc_id_a, document_id_b=doc_id_b)
        if join:
            # Immediately add to local cache (faster than full sync)
            if self.joins_mgr:
                join_data = {
                    'id': join.id,
                    'fragment_a': join.fragment_a,
                    'fragment_b': join.fragment_b,
                    'document_id_a': getattr(join, 'document_id_a', None) or doc_id_a,
                    'document_id_b': getattr(join, 'document_id_b', None) or doc_id_b,
                    'relationship_type': join.relationship_type,
                    'notes': join.notes,
                    'source': join.source,
                    'created_by_username': getattr(join, 'created_by_username', None),
                    'created_at': getattr(join, 'created_at', None)
                }
                self.joins_mgr.data['joins'][join.id] = join_data
                self.joins_mgr._index_join(join_data)
                self.joins_mgr.save()
            return 'created', msg
        # If online create failed but we have JoinsManager, queue for later
        if self.joins_mgr and "connection" in (msg or '').lower():
            self.joins_mgr.create_join_local(frag_a, frag_b, rel_type, notes, document_id_a=doc_id_a, document_id_b=doc_id_b)
            return 'offline', msg
        return None, msg

    def _create_several_joins(self, picks):
        """Several fragments B chosen from the shelf: one join from fragment A to each, with the
        relationship and notes given, then one summary (not one message per join). Those not
        created stay in the box, so Create Join tries only them again; all made, the box and the
        notes are cleared. A progress window shows each one (create_join waits for the server)."""
        frag_a = self.frag_a_input.text().strip()
        if not frag_a:
            QMessageBox.warning(self, tr("Error"), tr("Please enter both fragment shelfmarks"))
            return
        rel_type = self.type_combo.currentData() or None
        notes = self.notes_input.text().strip() or None
        doc_id_a = self.document_id
        made, offline, failed, first_error = 0, 0, [], None
        progress = QProgressDialog('', tr("Cancel"), 0, len(picks), self)
        progress.setWindowTitle(tr("Create Join"))
        progress.setWindowModality(Qt.WindowModality.WindowModal)
        progress.setMinimumDuration(0)
        progress.setAutoClose(False)
        self.btn_create.setEnabled(False)
        left = list(picks)
        try:
            while left:
                shelfmark, sys_id = left[0]
                progress.setValue(len(picks) - len(left))
                progress.setLabelText(shelfmark)
                QApplication.processEvents()
                # after the events: a Cancel clicked during the last request is seen before the next
                if progress.wasCanceled():
                    break
                try:
                    outcome, msg = self._create_one_join(frag_a, shelfmark, rel_type, notes, doc_id_a, sys_id)
                except Exception as exc:  # noqa: BLE001 -- one failure leaves the others to be made
                    logger.exception("Join to %s not created", shelfmark)
                    outcome, msg = None, str(exc)
                left.pop(0)
                if outcome == 'created':
                    made += 1
                elif outcome == 'offline':
                    offline += 1
                else:
                    failed.append((shelfmark, sys_id))
                    first_error = first_error or msg
        finally:
            progress.close()
            progress.deleteLater()
            self.btn_create.setEnabled(self.client.is_logged_in())
        kept = failed + left                       # not made, or not tried (the progress cancelled)
        lines = [tr("{n} joins created").format(n=made + offline)]
        if offline:
            lines.append(tr("Join saved locally. Will sync when connection is restored."))
        if kept:
            lines.append(tr("Not created: {}").format(", ".join(shelf for shelf, _sid in kept)))
            self._show_fragments_b(kept)
        else:
            self._several_text, self._several_picks = '', []   # made: an Undo never takes them back
            self.frag_b_input.clear()
            self.notes_input.clear()
        if first_error:
            lines.append(tr("Failed to create join: {}").format(first_error))
        if made or offline:
            self.load_joins()
        if failed:
            QMessageBox.warning(self, tr("Error"), "\n".join(lines))
        else:
            QMessageBox.information(self, tr("Success"), "\n".join(lines))

    def delete_selected_join(self):
        """Delete the selected join"""
        selected = self.table.selectedItems()
        if not selected:
            return

        row = selected[0].row()
        join_id = self.table.item(row, 0).data(Qt.ItemDataRole.UserRole)

        if not join_id:
            return

        reply = QMessageBox.question(
            self, tr("Confirm Delete"),
            tr("Are you sure you want to delete this join?"),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
        )

        if reply == QMessageBox.StandardButton.Yes:
            success, msg = self.client.delete_join(join_id)
            if success:
                QMessageBox.information(self, tr("Success"), tr("Join deleted"))
                # Immediately remove from local cache
                if self.joins_mgr:
                    self.joins_mgr.delete_join_local(join_id)
                # Reload to show updated state
                self.load_joins()
            else:
                # If online delete failed, try local delete
                if self.joins_mgr:
                    self.joins_mgr.delete_join_local(join_id)
                    QMessageBox.information(
                        self, tr("Deleted Locally"),
                        tr("Join deleted locally. Will sync when connection is restored.")
                    )
                    self.load_joins()
                else:
                    QMessageBox.critical(self, tr("Error"), tr("Failed to delete: {}").format(msg))

    def on_fragment_selection_changed(self):
        """Enable/disable navigate button based on selection"""
        selected = self.fragments_list.selectedItems()
        self.btn_navigate.setEnabled(bool(selected))

    def on_table_selection_changed(self):
        """Enable/disable delete button based on selection - admin only, direct joins only"""
        selected = self.table.selectedItems()
        can_delete = False

        # Only allow delete if logged in as admin
        is_admin = (self.client.is_logged_in() and
                    self.client.current_user and
                    self.client.current_user.role == 'admin')

        if is_admin and selected:
            # Get selected row
            row = selected[0].row()
            join_id = self.table.item(row, 0).data(Qt.ItemDataRole.UserRole) if self.table.item(row, 0) else None

            # PGP joins have None as join ID - cannot be deleted
            if join_id is None:
                can_delete = False
            else:
                frag_a = self.table.item(row, 0).text() if self.table.item(row, 0) else ''
                frag_b = self.table.item(row, 1).text() if self.table.item(row, 1) else ''

                # Extract plain shelfmark for comparison
                plain_shelfmark = self.shelfmark
                if plain_shelfmark and ' | ' in plain_shelfmark:
                    plain_shelfmark = plain_shelfmark.split(' | ')[-1]

                # Only allow delete if this join DIRECTLY involves the current shelfmark
                if plain_shelfmark:
                    is_direct = (frag_a.upper() == plain_shelfmark.upper() or
                                 frag_b.upper() == plain_shelfmark.upper())
                    can_delete = is_direct

        self.btn_delete.setEnabled(can_delete)

    def _show_list_picker(self):
        """Show dialog to pick a fragment from personal lists."""
        if not self.lists_mgr:
            return

        dialog = QDialog(self)
        dialog.setWindowTitle(tr("Pick from List"))
        dialog.resize(400, 300)

        layout = QVBoxLayout(dialog)

        # List selection
        list_layout = QHBoxLayout()
        list_layout.addWidget(QLabel(tr("List:")))
        list_combo = QComboBox()
        list_combo.addItem(tr("-- Select list --"), None)
        lists = self.lists_mgr.get_all_lists(include_recent=True)
        for lst in lists:
            display_name = lst.get('name', tr("Unnamed"))
            if lst.get('is_recent'):
                display_name = tr("Recent")
            list_combo.addItem(display_name, lst.get('id'))
        list_layout.addWidget(list_combo, 1)
        layout.addLayout(list_layout)

        # Items list
        items_list = QListWidget()
        layout.addWidget(items_list, 1)

        def load_list_items():
            items_list.clear()
            list_id = list_combo.currentData()
            if not list_id:
                return

            items = self.lists_mgr.get_items_in_list(list_id)
            for item in items:
                sys_id = item.get('sys_id', '')
                shelfmark = sys_id  # Default to sys_id
                title = ""

                # Try to get shelfmark and title from meta_mgr
                if self.meta_mgr and sys_id:
                    try:
                        shelf, _ = self.meta_mgr.get_meta_for_id(sys_id)
                        if shelf:
                            shelfmark = shelf
                        # Try to get title
                        cached = self.meta_mgr.nli_cache.get(sys_id, {})
                        title = cached.get('title', '')
                        if title and len(title) > 40:
                            title = title[:40] + "..."
                    except (KeyError, AttributeError, IndexError):
                        pass

                display = shelfmark
                if title:
                    display = f"{shelfmark} - {title}"

                list_item = QListWidgetItem(display)
                list_item.setData(Qt.ItemDataRole.UserRole, {'sys_id': sys_id, 'shelfmark': shelfmark})
                items_list.addItem(list_item)

        list_combo.currentIndexChanged.connect(load_list_items)

        # Buttons
        btn_layout = QHBoxLayout()
        btn_layout.addStretch()
        btn_cancel = QPushButton(tr("Cancel"))
        btn_cancel.clicked.connect(dialog.reject)
        btn_layout.addWidget(btn_cancel)
        btn_select = QPushButton(tr("Select"))
        btn_select.setEnabled(False)
        btn_layout.addWidget(btn_select)
        layout.addLayout(btn_layout)

        def on_item_selected():
            btn_select.setEnabled(bool(items_list.selectedItems()))

        items_list.itemSelectionChanged.connect(on_item_selected)
        items_list.itemDoubleClicked.connect(lambda: btn_select.click())

        def do_select():
            selected = items_list.selectedItems()
            if selected:
                data = selected[0].data(Qt.ItemDataRole.UserRole)
                # Store document_id for use when creating join
                self._set_fragment_b(data.get('shelfmark', ''), data.get('sys_id'))
                dialog.accept()

        btn_select.clicked.connect(do_select)

        dialog.exec()

    def _show_vs_picker(self):
        """Opens the Join Workbench anchored on Fragment A as a normal (toggle-OFF) browse.

        No pick-back to Fragment B — the user creates the join
        from inside the Lab via 'Add as Join'. Opens the Workbench PLAIN (no source='visual',
        no pick_callback), then closes this JoinsDialog so the user works in the Lab.
        """
        parent_app = self.parent()
        if not parent_app or not hasattr(parent_app, "open_joins_workbench"):
            return
        if not self.document_id:
            return
        shelf_a = self.frag_a_input.text() or self.shelfmark or self.document_id
        res = {
            "display": {
                "id": self.document_id,
                "shelfmark": shelf_a,
                "library_code": "",
                "title": "",
                "img": None,
            }
        }
        parent_app.open_joins_workbench(res)   # plain open, toggle OFF, no pick-back
        self.close()                            # abandon the in-progress JoinsDialog; user works in the Lab

    def _set_fragment_b(self, shelfmark, sys_id):
        """Fragment B chosen as a record (a list, the shelf): the text first, then the id, since
        typing in the box -- and setting its text -- forgets the id. Set the other way round, the
        join was made by the shelfmark alone and could name another record of the same shelfmark."""
        self.frag_b_input.setText(shelfmark or '')
        self._selected_doc_id_b = sys_id or None

    def _frag_b_edited(self, text=''):
        """The box changed (typed, or set by a pick that sets the record after it): the record(s)
        chosen are forgotten, so a typed shelfmark is resolved again -- except that the box reading
        the text of the several shown last again (an Undo) takes them back."""
        self._selected_doc_id_b = None
        several = getattr(self, '_several_picks', None)
        self._picked_b = list(several) if several and text == self._several_text else []

    def _show_fragments_b(self, picks):
        """Fragment B as chosen from the shelf: one is the list's single pick (``_set_fragment_b``);
        several show their shelfmarks in the box, the records kept beside it (text first, then the
        records, as for one)."""
        if len(picks) == 1:
            self._several_text, self._several_picks = '', []
            self._set_fragment_b(*picks[0])
            return
        text = "; ".join(shelf for shelf, _sid in picks)
        self._several_known.update(shelf.strip().upper() for shelf, _sid in picks)
        self._several_text, self._several_picks = text, list(picks)
        self.frag_b_input.setText(text)
        self._picked_b = list(picks)

    def _frag_b_shelf_start(self):
        """Where the picker opens: the last fragment chosen, else what is typed, else fragment A
        (its neighbours on the shelf)."""
        if self._picked_b:
            return self._picked_b[-1][1]
        return self.frag_b_input.text().strip() or self.document_id

    def _fragments_b_from_shelf(self, service):
        """The shelf button: the picker's multiple-choice mode (a join holds any number of
        fragments). Kept only while the picker is open (no store)."""
        import desktop.widgets.shelfmark_tree_picker as shelf_picker
        shelf_picker.pick_several_from_shelf(
            self, service, purpose='join', on_confirm=lambda entries, _label: self._take_fragments_b(entries),
            start=self._frag_b_shelf_start(), title=tr("Pick from the shelf"),
            confirm_label=tr("Add them to the join"), limit=limit_for('join'))

    def _take_fragments_b(self, entries):
        """The picker's confirm: the corpus manuscripts chosen, in the order chosen, without
        fragment A itself or repeats, become fragment B (one, or several: Create Join then makes one
        join to each). None left, or more than JOIN_MAX: a warning, nothing taken, the picker stays
        open with the choice."""
        from desktop.widgets.shelf_pick_button import corpus_pick
        frag_a = self.frag_a_input.text().strip().upper()
        picks: dict = {}
        for entry in entries:
            if not corpus_pick(entry):
                continue
            sid = str(entry['sys_id'])
            shelfmark = entry.get('shelfmark') or sid
            # fragment A by its record; without one, by its shelfmark (as Create Join decides)
            if (sid == str(self.document_id)) if self.document_id else shelfmark.upper() == frag_a:
                continue
            picks.setdefault(sid, shelfmark)
        on_top = QApplication.activeModalWidget() or self
        if not picks:
            QMessageBox.warning(on_top, tr("Error"), tr("Cannot join a fragment to itself"))
            return ()
        if len(picks) > self.JOIN_MAX:
            QMessageBox.warning(on_top, tr("Error"),
                                tr("A join takes at most {n} fragments at a time").format(n=self.JOIN_MAX))
            return ()
        self._show_fragments_b([(shelf, sid) for sid, shelf in picks.items()])
        return None

    def on_fragment_double_click(self, item):
        """Navigate to fragment on double-click"""
        # Get shelfmark from UserRole if available, otherwise parse from text
        shelfmark = item.data(Qt.ItemDataRole.UserRole)
        if not shelfmark:
            shelfmark = item.text()
        self.navigate_to_fragment(shelfmark)

    def navigate_to_selected(self):
        """Navigate to the selected fragment"""
        selected = self.fragments_list.selectedItems()
        if selected:
            # Get shelfmark from UserRole if available, otherwise parse from text
            shelfmark = selected[0].data(Qt.ItemDataRole.UserRole)
            if not shelfmark:
                shelfmark = selected[0].text()
            self.navigate_to_fragment(shelfmark)

    def navigate_to_fragment(self, fragment_text):
        """Navigate to a fragment"""
        # Remove " (current)" suffix if present - handle various formats
        shelfmark = fragment_text
        current_suffix = f" ({tr('current')})"
        if shelfmark.endswith(current_suffix):
            shelfmark = shelfmark[:-len(current_suffix)]
        shelfmark = shelfmark.strip()

        if self.on_browse and shelfmark:
            # Store callback and shelfmark, close dialog, then call callback
            # Using QTimer to ensure dialog is fully closed before callback
            callback = self.on_browse
            self.accept()  # Close dialog
            try:
                QTimer.singleShot(50, lambda: self._safe_navigate(callback, shelfmark))
            except Exception as e:
                logger.error(f"Navigation failed: {e}")
        else:
            QMessageBox.information(
                self, tr("Navigate"),
                tr("To view {}, search for it in the Browse tab").format(shelfmark)
            )

    def _safe_navigate(self, callback, shelfmark):
        """Safely call navigation callback with error handling."""
        try:
            callback(shelfmark)
        except Exception as e:
            logger.error(f"Navigation callback failed: {e}", exc_info=True)


# =============================================================================
# Joins Feed Dialog - Browse all joins or user's joins
# =============================================================================
