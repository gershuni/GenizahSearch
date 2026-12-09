# -*- coding: utf-8 -*-
"""Update-notification and progress UI classes (extracted from genizah_app.py).

Provides four PyQt6 widget / dialog subclasses moved verbatim out of the
28K-line ``genizah_app.py`` god file:

  - UpdateNotificationBar(QFrame)   — narrow top-of-screen update banner
  - WhatsNewBar(QFrame)             — "what's new" feature announcement bar
  - WhatsNewDialog(QDialog)         — detailed "What's New" scrollable dialog
  - UpdateProgressDialog(QDialog)   — download progress + installer launch dialog

ZERO behavior change vs. the originals. ``genizah_app.py`` re-exports these
via a shim (MOVE-and-shim, mirroring genizah_core 122-125). The shim carries
NO ``# noqa: F401`` because all four classes are instantiated by GenizahGUI.

NO module-level ``import genizah_app`` — symbols come from
``genizah_core`` (tr / CURRENT_LANG), ``gui_threads`` (lazy), PyQt6.
"""
from __future__ import annotations

from PyQt6.QtWidgets import (
    QFrame,
    QDialog,
    QHBoxLayout,
    QVBoxLayout,
    QLabel,
    QPushButton,
    QProgressBar,
    QScrollArea,
    QMessageBox,
)
from PyQt6.QtCore import Qt, QTimer, pyqtSignal, QUrl
from PyQt6.QtGui import QDesktopServices

from genizah_core import tr, CURRENT_LANG


class UpdateNotificationBar(QFrame):
    """A narrow notification bar at the top of the screen."""

    dismissed = pyqtSignal(str) # Emits version string on dismiss
    update_requested = pyqtSignal(str, str, str)  # version, html_url, installer_url
    # "What's new?": what changed since this copy's version.
    notes_requested = pyqtSignal(str, str, str)  # version, html_url, installer_url

    def __init__(self, parent=None):
        super().__init__(parent)
        self.html_url = ""
        self.installer_url = ""
        self.version_tag = ""

        self.setFrameShape(QFrame.Shape.StyledPanel)
        self.setStyleSheet("background-color: #d1ecf1; color: #0c5460; border-bottom: 1px solid #bee5eb;")
        self.setFixedHeight(40)

        layout = QHBoxLayout(self)
        layout.setContentsMargins(10, 0, 10, 0)

        self.lbl_msg = QLabel()
        self.lbl_msg.setStyleSheet("font-weight: bold; font-size: 13px; border: none; background: transparent;")

        self.btn_download = QPushButton(tr("Update Now"))
        self.btn_download.setStyleSheet("background-color: #17a2b8; color: white; font-weight: bold; border-radius: 4px; padding: 4px 8px;")
        self.btn_download.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_download.clicked.connect(self.on_download)

        self.btn_notes = QPushButton(tr("What's new?"))
        self.btn_notes.setFlat(True)
        self.btn_notes.setStyleSheet("color: #0c5460; text-decoration: underline; border: none; "
                                     "background: transparent; font-weight: bold;")
        self.btn_notes.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_notes.clicked.connect(self.on_notes)

        self.btn_dismiss = QPushButton("✕")
        self.btn_dismiss.setToolTip(tr("Dismiss until next version"))
        self.btn_dismiss.setStyleSheet("""
            QPushButton { background: transparent; color: #0c5460; font-weight: bold; border: none; font-size: 16px; }
            QPushButton:hover { color: #dc3545; }
        """)
        self.btn_dismiss.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_dismiss.clicked.connect(self.on_dismiss)

        layout.addWidget(self.lbl_msg)
        layout.addStretch()
        layout.addWidget(self.btn_notes)
        layout.addSpacing(6)
        layout.addWidget(self.btn_download)
        layout.addSpacing(10)
        layout.addWidget(self.btn_dismiss)

        self.hide()

    def on_notes(self):
        self.notes_requested.emit(self.version_tag, self.html_url, self.installer_url)

    def show_update(self, version: str, html_url: str, installer_url: str = ""):
        self.version_tag = version
        self.html_url = html_url
        self.installer_url = installer_url
        self.lbl_msg.setText(tr("New version available: {}").format(version))
        self.show()

    def on_download(self):
        self.update_requested.emit(self.version_tag, self.html_url, self.installer_url)

    def on_dismiss(self):
        self.hide()
        self.dismissed.emit(self.version_tag)


# The What's New CONTENT the bar and dialog describe -- not APP_VERSION. The bar
# shows until this content has been dismissed, so a release with no desktop news
# keeps the value and shows nothing to whoever already read it.
# Change it together with the bar and dialog
# texts.
WHATS_NEW_CONTENT_VERSION = "12.0.0"


class WhatsNewBar(QFrame):
    """A notification bar showing new features after a version update."""

    dismissed = pyqtSignal()
    learn_more = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFrameShape(QFrame.Shape.StyledPanel)
        self.setStyleSheet("background-color: #d1fae5; color: #065f46; border-bottom: 1px solid #a7f3d0;")
        self.setFixedHeight(40)

        layout = QHBoxLayout(self)
        layout.setContentsMargins(10, 0, 10, 0)

        self.lbl_msg = QLabel()
        self.lbl_msg.setStyleSheet("font-weight: bold; font-size: 13px; border: none; background: transparent;")
        # A label that does not wrap asks for its whole line as its minimum width, and the
        # bar passes that on to the main window: 11.0.0's line (about 1,000 px) would hold the
        # window that wide while the bar shows. It may be cut short instead; "Learn More" has
        # the rest.
        self.lbl_msg.setMinimumWidth(1)

        self.btn_learn_more = QPushButton(tr("Learn More"))
        self.btn_learn_more.setStyleSheet("background-color: #10b981; color: white; font-weight: bold; border-radius: 4px; padding: 4px 8px;")
        self.btn_learn_more.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_learn_more.clicked.connect(self.on_learn_more)

        self.btn_dismiss = QPushButton("\u2715")
        self.btn_dismiss.setToolTip(tr("Dismiss"))
        self.btn_dismiss.setStyleSheet("""
            QPushButton { background: transparent; color: #065f46; font-weight: bold; border: none; font-size: 16px; }
            QPushButton:hover { color: #dc3545; }
        """)
        self.btn_dismiss.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_dismiss.clicked.connect(self.on_dismiss)

        layout.addWidget(self.lbl_msg)
        layout.addStretch()
        layout.addWidget(self.btn_learn_more)
        layout.addSpacing(10)
        layout.addWidget(self.btn_dismiss)

        self.hide()

    def show_whats_new(self, version: str):
        # Its OWN string, not the method selector's marker. They shared
        # one while both said the same three words; the banner has a full
        # sentence, and a sentence that long
        # inside a QComboBox item would be unreadable. Different text on
        # different surfaces is two entries, not one.
        #
        # v9.1.0: the bar names the witnesses and stops there. A draft
        # also announced letter-level search becoming the default;
        # that clause was cut. The release changes the
        # default without advertising it, which is a choice about noise,
        # not an oversight -- but note what it is NOT: the v9.0.0 text this
        # replaces said "Chunk search stays the default", and leaving that
        # in place would have asserted the opposite of what now happens.
        # v9.2.0: the bar names the new control and the reason for it. The
        # citation change is a correctness fix as much as a feature -- the app
        # credited MiDRASH for Princeton and Friedberg editions, which are what
        # the Browse tab shows by default -- so the bar says what it now does
        # rather than announcing a button alone.
        # v9.2.1: the window change is the
        # one users notice on day one; everything else is "further improvements
        # and fixes", which is what the dialog is for.
        # v9.3.0: the bar's sentence.
        # v9.4.0: the bar's sentence; the dialog says the rest.
        # v9.5.0: speed first, and
        # fuller results said plainly, with no before/after figures.
        # v9.6.0: no desktop What's New.
        # v9.6.1: the bar's sentence.
        # v9.6.2: faster again -- the matcher changed, not the pattern -- so the bar
        # says so in one line; the dialog adds the word-gap limit.
        # v9.7.0: the bar's sentence.
        # v9.8.0: the Joins Lab only -- the desktop half of the release.
        # v9.10.0: the four features a user can reach at once.
        # v9.11.0: the FGP transcriptions from FGP's own files.
        # v9.12.0: keyboard shortcuts and the cursor in the search box.
        # v9.13.0: the Manuscript features.
        # v9.16.0: "Only long passages".
        # v10.0.0: the scholarly transcriptions in the search.
        # v10.1.0: the catalogue search and Title's Fuzzy search.
        # v11.0.0: Pick from the shelf.
        # v11.2.0: Quick look in Pick from the shelf.
        # v11.4.0: the PGP refresh, the background export and the filters over every result.
        # v11.5.0: the translations in the search.
        # v11.6.0: very short passages and marked words in Composition Search.
        # v12.0.0: upgrading users only (a new install sees the first-run window): the
        # improvements and the data location, with no details in the line.
        self.lbl_msg.setText(tr("New: interface and search improvements and fixes, and a choice of where the program's data is kept"))
        self.show()

    def on_learn_more(self):
        self.learn_more.emit()

    def on_dismiss(self):
        self.hide()
        self.dismissed.emit()


class TelemetryConsentBar(QFrame):
    """Non-modal re-invite bar for telemetry consent.

    Mirrors WhatsNewBar (QFrame, 40px, tr() strings, pyqtSignal slots,
    self.hide() in __init__) rather than adding a new blocking modal. Shown at
    most ~3 times, throttled by desktop.telemetry.should_reask_consent — this
    class is purely the surface; the gate + bookkeeping live in telemetry.

    Signals:
      enable_requested    — user clicked "Enable" (the ONLY implicit-opt-in path;
                            the handler calls set_consent(True)).
      learn_more          — user clicked "Learn more" (opens PrivacyDialog).
      never_ask_requested — user clicked "Don't ask again" (hard opt-out).
      dismissed           — user clicked "✕" (ignored this time; ask already counted).

    The copy is an honest invite with no pressure and no default action.
    NO module-level ``import genizah_app`` — tr()/CURRENT_LANG come
    from genizah_core.
    """

    enable_requested = pyqtSignal()
    learn_more = pyqtSignal()
    never_ask_requested = pyqtSignal()
    dismissed = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFrameShape(QFrame.Shape.StyledPanel)
        self.setStyleSheet("background-color: #e0e7ff; color: #3730a3; border-bottom: 1px solid #c7d2fe;")
        self.setFixedHeight(40)

        layout = QHBoxLayout(self)
        layout.setContentsMargins(10, 0, 10, 0)

        self.lbl_msg = QLabel()
        self.lbl_msg.setStyleSheet("font-weight: bold; font-size: 13px; border: none; background: transparent;")

        self.btn_enable = QPushButton(tr("Enable"))
        self.btn_enable.setStyleSheet("background-color: #10b981; color: white; font-weight: bold; border-radius: 4px; padding: 4px 8px;")
        self.btn_enable.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_enable.clicked.connect(self.on_enable)

        self.btn_learn_more = QPushButton(tr("Learn more"))
        self.btn_learn_more.setFlat(True)
        self.btn_learn_more.setStyleSheet("color: #3730a3; text-decoration: underline; border: none; background: transparent;")
        self.btn_learn_more.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_learn_more.clicked.connect(self.on_learn_more)

        self.btn_never = QPushButton(tr("Don't ask again"))
        self.btn_never.setFlat(True)
        self.btn_never.setStyleSheet("color: #6b7280; border: none; background: transparent;")
        self.btn_never.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_never.clicked.connect(self.on_never_ask)

        self.btn_dismiss = QPushButton("✕")
        self.btn_dismiss.setToolTip(tr("Dismiss"))
        self.btn_dismiss.setStyleSheet("""
            QPushButton { background: transparent; color: #3730a3; font-weight: bold; border: none; font-size: 16px; }
            QPushButton:hover { color: #dc3545; }
        """)
        self.btn_dismiss.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_dismiss.clicked.connect(self.on_dismiss)

        layout.addWidget(self.lbl_msg)
        layout.addStretch()
        layout.addWidget(self.btn_enable)
        layout.addSpacing(6)
        layout.addWidget(self.btn_learn_more)
        layout.addSpacing(6)
        layout.addWidget(self.btn_never)
        layout.addSpacing(10)
        layout.addWidget(self.btn_dismiss)

        self.hide()

    def show_reask(self):
        self.lbl_msg.setText(tr(
            "Help improve Dicta Genizah Search Pro? You can share anonymous "
            "usage data — never your searches or your library."
        ))
        self.show()

    def on_enable(self):
        self.enable_requested.emit()

    def on_learn_more(self):
        self.learn_more.emit()

    def on_never_ask(self):
        self.hide()
        self.never_ask_requested.emit()

    def on_dismiss(self):
        self.hide()
        self.dismissed.emit()


class WhatsNewDialog(QDialog):
    """Dialog showing detailed What's New information."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle(tr("New Features!"))
        self.setModal(True)
        # Resizable + scrollable body (set below) so the What's New bullets,
        # some of them long, never clip on smaller displays.
        self.setMinimumSize(520, 480)
        self.resize(520, 600)
        self.setWindowFlags(self.windowFlags() & ~Qt.WindowType.WindowContextHelpButtonHint)
        if CURRENT_LANG == 'he':
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(24, 24, 24, 24)
        layout.setSpacing(16)

        title = QLabel(tr("New Features!"))
        title.setStyleSheet("font-size: 18px; font-weight: bold; color: #065f46;")
        title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(title)

        is_heb = CURRENT_LANG == 'he'
        # v9.13.0: five bullets: the
        # Manuscript features window, its lists and counts, where it opens and Browse by
        # Identification over the whole corpus, catalogue or measured sources, and the
        # period's full date range with the restored catalogue sources.
        # v9.13.1: a sixth, the features in the Joins Lab;
        # WHATS_NEW_CONTENT_VERSION stays 9.13.0 (not shown again to its readers).
        # v9.16.0: one bullet, "Only long
        # passages"; the 9.13.x bullets stay in "All versions".
        # v10.0.0: five bullets, the
        # scholarly transcriptions in the search, a result opening on its edition, Find
        # going from match to match, PGP editions of both sides, and the sign-in kept;
        # 9.16.0's stays in "All versions".
        # v10.1.0: four bullets, the
        # catalogue search, Fuzzy search, the catalogue offer on an empty search, and the
        # fixes ("Found in the catalogue records" left to the version history); 10.0.0's
        # stay in "All versions".
        # v11.0.0: eight bullets, Pick from the
        # shelf, looking before opening, several at once, the shelf order on Browse, faster
        # browsing, the table and thumbnails, the new Reading Desk, and
        # Katz and the Bodleian; no fixes (they are in the version history). 10.1.0's stay in
        # "All versions".
        # v11.2.0:
        # three bullets, Quick look with its keys, the Details tab with
        # the same keys, and faster search; the fixes are in the version history. 11.0.0's
        # stay in "All versions".
        # v11.4.0: five bullets, the PGP refresh,
        # filters and Export over every result, Stop / New / Close, Focus Search per tab, and
        # the PGP join labels (released on the web in 11.3.0); the rest is in the version
        # history. 11.2.0's stay in "All versions".
        # v11.5.0:
        # five bullets, the translations in the search, a result found in a
        # translation, "Matched in", the counts in the filters, and the index the program rebuilds
        # after the update. 11.4.0's stay in "All versions".
        # v11.6.0: five bullets, "Also very
        # short passages", marked words, more candidates at normal depth, the Quoted texts
        # filter and the "(?)" buttons. 11.5.0's stay in "All versions".
        # v12.0.0: eight bullets for upgrading users, the data on any drive, the simpler
        # search modes, Fuzzy and Advanced's explanations, the Parallels Search name, the
        # maqaf, the Data Manager, Settings in six tabs and Help beside the program; the
        # installer itself is for new users (the first-run window, the release page).
        # 11.6.0's stay in "All versions".
        items = [
            tr("The research data on the drive you choose: Settings → Data shows where the data is kept and how much room is left on the drive, and Move to another drive... moves it to any drive you choose, not only the one the program is installed on – for example when drive C is full. When a drive runs out of room, the program offers the move itself."),
            tr('The search modes are simpler: Fuzzy search is now an option inside "Variants", and Regex an option inside "Advanced" (formerly "Responsa". New shortcut: &. The old shortcuts still work too).'),
            tr("Fuzzy search has been improved and finds more relevant results, and Advanced search (in both its forms) now explains its options more fully."),
            tr('"Composition Search" is now called "Parallels Search", as on the website, in the same place (Ctrl+2). Its run button reads "Search".'),
            tr("Parallels Search now separates words joined by a maqaf. Re-index My Library for the fix to apply there."),
            tr("Manage data: Settings → Data → Manage data... shows every database and index with its version and source, installs updates only after checking them against a signed list, and lets you download the letter-level index for Parallels Search instead of building it."),
            tr('Settings in six tabs: the ⚙ beside the search box now opens the "Search" tab of Settings, in place of the Search Settings window. There you choose the defaults the program opens with (the search mode, the variants, the Parallels Search method).'),
            tr('Help beside the program: Help opens in a window beside the program, which keeps working, with a table of contents, Find in Help (Ctrl+F) and Back. Every tab has a "?" that opens it at the matching section.'),
        ]
        bullet = "\u200f\u2022 " if is_heb else "\u2022 "
        features_text = "\n\n".join(f"{bullet}{item}" for item in items)

        features_label = QLabel()
        features_label.setTextFormat(Qt.TextFormat.PlainText)
        features_label.setWordWrap(True)
        features_label.setStyleSheet("font-size: 14px; font-weight: bold;")
        if is_heb:
            features_label.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
            features_label.setAlignment(
                Qt.AlignmentFlag.AlignAbsolute
                | Qt.AlignmentFlag.AlignRight
                | Qt.AlignmentFlag.AlignTop
            )
        else:
            features_label.setAlignment(
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignTop
            )
        features_label.setText(features_text)
        # Wrap in a scroll area so the (sometimes long) bullets never clip on
        # smaller displays; the dialog is resizable rather than fixed-size.
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)
        scroll.setWidget(features_label)
        layout.addWidget(scroll, 1)

        btn_ok = QPushButton(tr("Got it!"))
        btn_ok.setStyleSheet("background-color: #10b981; color: white; font-weight: bold; border-radius: 4px; padding: 8px 24px; font-size: 14px;")
        btn_ok.setCursor(Qt.CursorShape.PointingHandCursor)
        btn_ok.clicked.connect(self.accept)
        # Every version's news.
        self.btn_all_versions = QPushButton(tr("All versions"))
        self.btn_all_versions.setFlat(True)
        self.btn_all_versions.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_all_versions.setStyleSheet("color: #065f46; text-decoration: underline; border: none;")
        self.btn_all_versions.clicked.connect(self._open_all_versions)
        btn_layout = QHBoxLayout()
        btn_layout.addStretch()
        btn_layout.addWidget(btn_ok)
        btn_layout.addWidget(self.btn_all_versions)
        btn_layout.addStretch()
        layout.addLayout(btn_layout)

    def _open_all_versions(self):
        from desktop.version_history import VersionHistoryDialog
        from shared.whats_new_history import releases
        VersionHistoryDialog(self, releases=releases()).exec()


class UpdateProgressDialog(QDialog):
    """Shows download progress and handles update installation."""

    def __init__(self, parent, version: str, installer_url: str, html_url: str):
        super().__init__(parent)
        self.version = version
        self.installer_url = installer_url
        self.html_url = html_url
        self.download_thread = None
        self.downloaded_path = None

        self.setWindowTitle(tr("Updating Dicta Genizah Search Pro"))
        self.setModal(True)
        self.setFixedSize(420, 180)
        self.setWindowFlags(self.windowFlags() & ~Qt.WindowType.WindowContextHelpButtonHint)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(20, 20, 20, 20)
        layout.setSpacing(12)

        # Title
        title_label = QLabel(tr("Updating to version {}").format(version))
        title_label.setStyleSheet("font-size: 14px; font-weight: bold;")
        layout.addWidget(title_label)

        # Progress bar
        self.progress_bar = QProgressBar()
        self.progress_bar.setMinimum(0)
        self.progress_bar.setMaximum(100)
        self.progress_bar.setValue(0)
        self.progress_bar.setTextVisible(True)
        self.progress_bar.setStyleSheet("""
            QProgressBar {
                border: 1px solid #ccc;
                border-radius: 4px;
                text-align: center;
                height: 24px;
            }
            QProgressBar::chunk {
                background-color: #17a2b8;
                border-radius: 3px;
            }
        """)
        layout.addWidget(self.progress_bar)

        # Status label
        self.status_label = QLabel(tr("Preparing download..."))
        self.status_label.setStyleSheet("color: #666;")
        layout.addWidget(self.status_label)

        layout.addStretch()

        # Buttons
        btn_layout = QHBoxLayout()
        btn_layout.addStretch()

        self.btn_cancel = QPushButton(tr("Cancel"))
        self.btn_cancel.clicked.connect(self.on_cancel)
        btn_layout.addWidget(self.btn_cancel)

        layout.addLayout(btn_layout)

    def start_download(self):
        """Start the download process."""
        import tempfile
        import os

        if not self.installer_url:
            QMessageBox.warning(
                self, tr("Download Error"),
                tr("No direct download available. Opening browser instead...")
            )
            QDesktopServices.openUrl(QUrl(self.html_url))
            self.reject()
            return

        # Determine download path
        temp_dir = tempfile.gettempdir()
        safe_version = self.version.replace('/', '_').replace('\\', '_')
        target_path = os.path.join(temp_dir, f"GenizahSearchPro_{safe_version}_Setup.exe")

        # Import and start download thread
        from desktop.gui_threads import UpdateDownloaderThread
        self.download_thread = UpdateDownloaderThread(self.installer_url, target_path)
        self.download_thread.progress_signal.connect(self.on_progress)
        self.download_thread.finished_signal.connect(self.on_download_finished)
        self.download_thread.start()

        self.status_label.setText(tr("Downloading..."))

    def on_progress(self, downloaded: int, total: int):
        """Update progress bar with download progress."""
        if total > 0:
            percent = int((downloaded / total) * 100)
            self.progress_bar.setValue(percent)

            # Format size display
            downloaded_mb = downloaded / (1024 * 1024)
            total_mb = total / (1024 * 1024)
            self.status_label.setText(
                tr("Downloading: {:.1f} MB / {:.1f} MB").format(downloaded_mb, total_mb)
            )
        else:
            # Unknown total size - show indeterminate
            self.progress_bar.setMaximum(0)
            downloaded_mb = downloaded / (1024 * 1024)
            self.status_label.setText(tr("Downloaded: {:.1f} MB").format(downloaded_mb))

    def on_download_finished(self, success: bool, result: str):
        """Handle download completion."""
        if success:
            self.downloaded_path = result
            self.progress_bar.setValue(100)
            self.status_label.setText(tr("Download complete. Installing update..."))
            self.btn_cancel.setEnabled(False)

            # Execute the update
            QTimer.singleShot(500, self.execute_update)
        else:
            # Download failed
            self.progress_bar.setValue(0)
            self.status_label.setText(tr("Download failed"))

            reply = QMessageBox.question(
                self, tr("Download Failed"),
                tr("Failed to download update: {}").format(result) + "\n\n" +
                tr("Would you like to download manually from the website?"),
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
            )
            if reply == QMessageBox.StandardButton.Yes:
                QDesktopServices.openUrl(QUrl(self.html_url))

            self.reject()

    def execute_update(self):
        """Run the installer in silent mode (Windows only)."""
        import subprocess
        import sys

        # Check platform
        if sys.platform != 'win32':
            QMessageBox.information(
                self, tr("Update Ready"),
                tr("The update has been downloaded to:") + f"\n{self.downloaded_path}\n\n" +
                tr("Please run the installer manually.")
            )
            self.accept()
            return

        # Check if running as compiled executable
        if not getattr(sys, 'frozen', False):
            # Running from Python (development mode)
            QMessageBox.information(
                self, tr("Development Mode"),
                tr("Auto-update is not available in development mode.") + "\n" +
                tr("The installer has been downloaded to:") + f"\n{self.downloaded_path}"
            )
            self.accept()
            return

        # Update status
        self.status_label.setText(tr("Launching installer..."))

        # Close all sidecar DB connections before the installer tries to
        # overwrite the bundled .db files — otherwise Windows file locks
        # prevent the installer from replacing pgp.db / fjms_enrichment.db
        try:
            from shared.document_service import reset_pgp_service
            from shared.fjms_service import reset_fjms_service
            from shared.nli_crossref_service import reset_nli_crossref_service
            reset_pgp_service()
            reset_fjms_service()
            reset_nli_crossref_service()
        except Exception:
            pass  # Best-effort — installer's CloseApplications=force is fallback

        # Run the installer with silent mode
        # The installer will:
        # 1. Close this running app (CloseApplications=force)
        # 2. Install the update
        # 3. Restart the app (RestartApplications=yes)
        try:
            subprocess.Popen(
                [self.downloaded_path, '/VERYSILENT', '/RESTARTAPPLICATIONS'],
                creationflags=subprocess.DETACHED_PROCESS
            )
        except Exception as e:
            QMessageBox.critical(
                self, tr("Update Error"),
                tr("Could not start installer: {}").format(str(e))
            )
            self.reject()
            return

        # Don't call QApplication.quit() — let the installer's CloseApplications=force
        # handle shutdown. This allows Restart Manager to track the process and relaunch
        # the app after installation. If we quit first, Restart Manager has nothing to restart.
        self.accept()

    def on_cancel(self):
        """Handle cancel button click."""
        if self.download_thread and self.download_thread.isRunning():
            reply = QMessageBox.question(
                self, tr("Cancel Download"),
                tr("Are you sure you want to cancel the update?"),
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
            )
            if reply == QMessageBox.StandardButton.Yes:
                self.download_thread.cancel()
                self.status_label.setText(tr("Cancelling..."))
                self.btn_cancel.setEnabled(False)
        else:
            self.reject()

    def closeEvent(self, event):
        """Handle dialog close event."""
        if self.download_thread and self.download_thread.isRunning():
            reply = QMessageBox.question(
                self, tr("Cancel Download"),
                tr("Download is in progress. Cancel and close?"),
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
            )
            if reply == QMessageBox.StandardButton.Yes:
                self.download_thread.cancel()
                self.download_thread.wait(3000)  # Wait up to 3 seconds
                event.accept()
            else:
                event.ignore()
        else:
            event.accept()
