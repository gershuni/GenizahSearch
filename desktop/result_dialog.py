"""ResultDialog -- manuscript result viewer dialog (extracted from genizah_app.py, v7.9)."""

import re
import sys
import threading

from PyQt6.QtWidgets import (
    QApplication, QComboBox, QDialog, QHBoxLayout, QInputDialog, QLabel, QLineEdit,
    QMenu, QMessageBox, QPushButton, QSpinBox, QSplitter,
    QTextBrowser, QToolButton, QToolTip, QVBoxLayout, QWidget,
)
from PyQt6.QtCore import QMargins, QObject, QPoint, QRect, QSize, Qt, QTimer, QUrl, pyqtSignal
from PyQt6.QtGui import (
    QColor, QDesktopServices, QFont, QGuiApplication, QKeySequence, QPalette, QPixmap, QShortcut,
)

from genizah_core import (
    CURRENT_LANG, get_library_display, get_logger,
    load_app_config, resolve_volume_suffix, save_app_config, tr,
)
from desktop.gui_threads import EnrichMetadataThread, PGPSourceWorker
from desktop.corrections_client import correction_author_key, is_own_correction
from desktop.corrections_ui import (
    CommentsViewerDialog, CorrectionsViewerDialog, JoinsDialog, signed_in,
)
from desktop.widgets import (
    grow_with_text,
    text_has_pattern_markers,
    show_list_state,
    FindNavigator, LibraryLinkButton, apply_find_highlight, mark_pattern_hits, markers_to_bold_html, text_lines_to_html,
    exact_hit_at, mark_hits, result_hit_snippet, result_page_hit, scroll_to_first_match,
    _get_folio_number_from_shelfmark,
    _get_folio_image_index,
)
from desktop.widgets.line_number_text_edit import (
    apply_line_numbered_text,
    is_line_numbers_enabled,
    set_line_numbers_enabled,
    refresh_visibility as refresh_line_number_visibility,
)
from desktop.community_share import comment_or_ask, place_of
from desktop.title_helpers import (
    _get_title_svc, _is_hebrew_text, _translate_hebrew_date,
    _resolve_display_title, _set_label_with_tooltip,
)
from desktop import theme
from desktop.widgets.icons import describe_version, set_icon, status_icon, without_icon
from desktop.image_loader import ImageLoaderThread
from desktop.marks_legend import make_marks_legend_button, sync_marks_legend_button
from desktop.visual_similarity_button import VisualSimilarityButton, shelfmark_of
from desktop import edit_mode, image_scale, readings_view, startup_tips, word_places
from desktop import passage_cues_view as _pcv  # marked words (*word*): their highlight
from desktop.widgets.flow_layout import FlowWidget
from desktop.widgets.overflow_row import (
    PINNED, OverflowRow, explicitly_hidden,
)
from desktop.widgets.side_nav import LayoutProofShortcuts
from desktop.shortcuts_dialog import arrow_keys, key_label
from shared.new_readings import result_text, row_reading
from shared.transcription_credits import MIDRASH_V08_NAME, READING_SOURCE, shown_source_name
from shared.catalog_text_rows import FOUND_HEADING
from shared.codicological import bodleian_cache_needs_refresh
from shared.synthetic_sys_id import is_synthetic_sys_id

logger = get_logger(__name__)


# The viewer's frame before it is shown, when Windows has not reported it yet: a
# title bar and thin borders. Only an estimate -- fit_on_screen() runs again once
# the window is up and uses the real frame.
_FRAME_ESTIMATE = QMargins(8, 32, 8, 8)

# Manuscript / source text size in the viewer and the Browse tab (A- / A+), in points.
VIEWER_TEXT_PT_KEY = 'viewer_text_pt'
TEXT_PT_DEFAULT, TEXT_PT_MIN, TEXT_PT_MAX, TEXT_PT_STEP = 16, 9, 40, 2


def _saved_text_pt():
    try:
        pt = int(load_app_config().get(VIEWER_TEXT_PT_KEY, TEXT_PT_DEFAULT))
    except Exception:  # noqa: BLE001 - unreadable config: the default
        return TEXT_PT_DEFAULT
    return max(TEXT_PT_MIN, min(TEXT_PT_MAX, pt))



def _cached_meta_needs_enrichment(meta_mgr, sys_id, cached_meta) -> bool:
    """Refresh partial metadata and library links or images resolved by obsolete rules."""
    from shared.cudl_identity import entry_decision_stale
    from shared.nli_crossref_service import katz_cache_needs_refresh, manchester_cache_needs_refresh
    # The decision of THIS entry -- the one the dialog would show -- not a re-read.
    return (not cached_meta or 'marc' not in cached_meta
            or entry_decision_stale(meta_mgr, cached_meta)
            or katz_cache_needs_refresh(sys_id, cached_meta)
            or manchester_cache_needs_refresh(sys_id, cached_meta)
            or bodleian_cache_needs_refresh(meta_mgr, sys_id, cached_meta))

class _ReadingTextSize(QObject):
    """The transcription text size, one for the Manuscript Viewer and the Browse
    tab (the text size is adjustable): saved under
    VIEWER_TEXT_PT_KEY and announced, so a view that is open follows a change
    made in the other -- the viewer is a window of its own beside the main one."""

    changed = pyqtSignal(int)

    def value(self) -> int:
        return _saved_text_pt()

    def set(self, pt) -> int:
        pt = max(TEXT_PT_MIN, min(TEXT_PT_MAX, int(pt)))
        try:
            save_app_config({VIEWER_TEXT_PT_KEY: pt})
        except Exception:  # noqa: BLE001 - a preference, never worth an error
            pass
        self.changed.emit(pt)
        return pt


_READING_TEXT_SIZE = None


def reading_text_size() -> _ReadingTextSize:
    """The one shared reading-text size (made on first use, after QApplication)."""
    global _READING_TEXT_SIZE
    if _READING_TEXT_SIZE is None:
        _READING_TEXT_SIZE = _ReadingTextSize()
    return _READING_TEXT_SIZE


# Kept free between a fitted viewer and the screen edge (logical px).
SCREEN_MARGIN = 12


def fit_window_geometry(available: QRect, want: QSize, minimum: QSize,
                        center: QPoint, frame: QMargins):
    """Where and how big a top-level window may be so it fits on its screen.

    Returns ``(frame_top_left, client_size)``. The client size is ``want`` shrunk to
    what ``available`` holds once the frame is added, but never below ``minimum``.
    The frame is centred on ``center`` and then pushed inside ``available``. When
    the window is still too big, its TOP-LEFT wins, so the title bar -- the only
    handle for moving it -- is always on screen.

    Before v9.2.1 Qt's own QDialog placement guaranteed this; the explicit move()
    that centres the unparented viewer turned that placement off, and on a short
    screen the 850 px viewer opened with its title bar above the top edge.
    """
    fx, fy = frame.left() + frame.right(), frame.top() + frame.bottom()
    w = max(min(want.width(), available.width() - fx), minimum.width())
    h = max(min(want.height(), available.height() - fy), minimum.height())
    fw, fh = w + fx, h + fy
    x = center.x() - fw // 2
    y = center.y() - fh // 2
    x = max(min(x, available.left() + available.width() - fw), available.left())
    y = max(min(y, available.top() + available.height() - fh), available.top())
    return QPoint(x, y), QSize(w, h)


def _page_hit(dialog):
    """(snippet, crossing) of the result *dialog* shows, on the page its hit stands on
    (desktop/widgets::result_page_hit): the folio a scholarly-transcription hit claims, else
    the row's hit page -- where its match starts, or the page it was found on, which the row
    keeps when it follows the folio shown (_rd_align_data_with_page). Module-level, not a
    method: test hosts borrow the methods that call it."""
    data = getattr(dialog, 'data', None)
    target = getattr(dialog, '_rd_edition_target', None)
    page_key = getattr(dialog, '_rd_page_key', None)
    if target is not None and callable(page_key):
        snippet = result_hit_snippet(data)
        if snippet is None or not target.owns(page_key()):
            return None, False
        return snippet, bool(data.get('cross_page'))
    return result_page_hit(data, getattr(dialog, 'current_page_uid', None))


class ResultDialog(QDialog):
    """Allow browsing a single search result and its surrounding pages."""

    metadata_loaded = pyqtSignal(int, dict)
    thumb_resolved = pyqtSignal(str, object)

    #: What a list gone through adds: Browse by Identification's (desktop/catalog_window.py::Through).
    through = None

    def __init__(self, parent, all_results, current_index, meta_mgr, searcher):
        # The viewer is an INDEPENDENT top-level window: no Qt
        # parent, non-modal, its own taskbar button. Parented to the main
        # window it was a Win32 OWNED window -- always above its owner, no
        # taskbar button of its own -- and .exec() made it application-modal,
        # so minimizing it left the main window disabled and buried behind
        # whatever app Windows activated next, which read as "the whole app
        # minimized" (measured on the live desktop: IsIconic(main) stayed
        # False in every parent/modality combination). `parent` is still
        # the host for every callback, via `self._app`; only the Qt
        # ownership is gone. Shown by GenizahGUI._show_result_dialog, which
        # holds the one reference that keeps an unparented dialog alive.
        super().__init__(None)
        self._app = parent
        self.setModal(False)
        self.setWindowFlags(
            self.windowFlags()
            | Qt.WindowType.WindowMinMaxButtonsHint
            | Qt.WindowType.WindowCloseButtonHint)
        # result_detail feature_opened — single canonical construction site (covers all 6
        # ResultDialog(...) construction sites in genizah_app.py). Routed through the host's gated
        # _emit_feature_opened(): a ResultDialog opened in the ~700ms startup
        # window before the telemetry coordinator fires must NOT emit an orphan event with
        # session_id='' — the host's _telemetry_ready() gate + correct session_id apply there.
        try:
            self._app._emit_feature_opened(dialog_name='result_detail')
        except Exception:
            pass  # telemetry is best-effort; never block ResultDialog init

        # Per-dialog controller scope so this dialog's
        # PDF render state is isolated from Browse's on the shared PdfImageController.
        self._pdf_scope = id(self)
        # Guarantee scope teardown on EVERY dialog-finish
        # path (accept/reject/done/Esc) — closeEvent alone misses reject/accept/done.
        self.finished.connect(self._on_pdf_dialog_finished)
        # Esc / reject / accept / done never reach closeEvent, and since the
        # viewer became unparented, its host deleteLater()s it
        # right after `finished` -- so the workers must be stopped HERE too,
        # or a late image callback lands on deleted widgets.
        self.finished.connect(self._on_dialog_finished_teardown)

        self.all_results = all_results
        self.current_result_idx = current_index
        self.meta_mgr = meta_mgr
        self.searcher = searcher
        self.thumb_resolved.connect(self._on_thumb_resolved)
        
        # State for internal browsing
        self.current_sys_id = None
        self.current_p_num = None
        self.current_total_pages = 0
        self.current_fl_id = None
        self.current_metadata_only = False
        self.current_page_text = None
        self.current_page_uid = None
        self.current_internal_idx = None
        self.current_volume_ie = None  # Active IE for multi-volume manuscripts

        self.current_meta_request = 0
        self.extended_info_visible = False

        # External Viewer State
        self.ext_data = None
        self.ext_canvases = []

        self.init_ui()
        self._install_shortcuts()
        self.metadata_loaded.connect(self.on_metadata_loaded)
        self.load_result_by_index(self.current_result_idx)

    def _install_shortcuts(self):
        """The window's keys: Ctrl+arrow the next / previous
        result, Ctrl+Shift+arrow the next / previous manuscript -- the arrows
        mirrored in Hebrew -- Ctrl+PgDown / Ctrl+PgUp the next / previous image,
        Ctrl+B Browse, Ctrl+F the Find box, Ctrl+= / Ctrl+- / Ctrl+0 the text
        size; Esc closes it, as it closes any dialog. A key presses its button,
        so a disabled one does nothing, and the button's tooltip names the key.
        Ctrl+B and Ctrl+F also answer to the physical key in a Hebrew layout."""
        nxt, prev = arrow_keys(CURRENT_LANG == 'he')
        self._shortcuts = []

        def bind(keys, slot):
            shortcut = QShortcut(QKeySequence(keys), self)
            shortcut.activated.connect(slot)
            self._shortcuts.append(shortcut)

        for keys, buttons, tip in (
                (f"Ctrl+{nxt}", (self.btn_res_next,), tr("Next result")),
                (f"Ctrl+{prev}", (self.btn_res_prev,), tr("Previous result")),
                (f"Ctrl+Shift+{nxt}", (self.btn_res_next_ms,), self.btn_res_next_ms.toolTip()),
                (f"Ctrl+Shift+{prev}", (self.btn_res_prev_ms,), self.btn_res_prev_ms.toolTip()),
                ("Ctrl+PgDown", (self.btn_pg_next, self.btn_compact_pg_next), tr("Next image")),
                ("Ctrl+PgUp", (self.btn_pg_prev, self.btn_compact_pg_prev), tr("Previous image")),
                ("Ctrl+B", (self.btn_view_transcription,), self.btn_view_transcription.toolTip())):
            bind(keys, buttons[0].click)
            for button in buttons:
                button.setToolTip(f"{tip} ({key_label(keys, CURRENT_LANG == 'he')})")
        bind("Ctrl+F", self._focus_find)
        for keys, step in (("Ctrl+=", TEXT_PT_STEP), ("Ctrl++", TEXT_PT_STEP),
                           ("Ctrl+-", -TEXT_PT_STEP)):
            bind(keys, lambda s=step: self._change_text_size(s))
        bind("Ctrl+0", lambda: reading_text_size().set(TEXT_PT_DEFAULT))
        for button, tip, keys in ((self.btn_text_smaller, tr("Smaller text"), "Ctrl+-"),
                                  (self.btn_text_larger, tr("Larger text"), "Ctrl+=")):
            button.setToolTip(f"{tip} ({key_label(keys, CURRENT_LANG == 'he')})")
        if sys.platform == 'win32':
            self._layout_keys = LayoutProofShortcuts(self, {
                ('B', Qt.KeyboardModifier.ControlModifier): self.btn_view_transcription.click,
                ('F', Qt.KeyboardModifier.ControlModifier): self._focus_find,
            })
            QApplication.instance().installEventFilter(self._layout_keys)

    def _focus_find(self):
        """Ctrl+F: the cursor in "Find in text", its text selected -- the text
        brought back first when its toggle hid it beside the image."""
        if not self.btn_toggle_text.isChecked():
            self.btn_toggle_text.setChecked(True)
        self.find_ms_input.setFocus(Qt.FocusReason.ShortcutFocusReason)
        self.find_ms_input.selectAll()

    def fit_on_screen(self, center=None, screen=None):
        """Size and place the viewer so it fits ``screen`` with its title bar visible.

        Called by the host before the first show (centred over the main window, on
        the main window's screen, with an estimated frame) and once more right after
        it, when the real frame is known. Keeps the current size when it fits.
        """
        screen = screen or self.screen() or QGuiApplication.primaryScreen()
        if screen is None:
            return
        if self.isVisible():
            fg, g = self.frameGeometry(), self.geometry()
            frame = QMargins(g.left() - fg.left(), g.top() - fg.top(),
                             fg.right() - g.right(), fg.bottom() - g.bottom())
        else:
            frame = _FRAME_ESTIMATE
        if center is None:
            center = self.frameGeometry().center()
        avail = screen.availableGeometry()
        # A margin inside the screen edge: Windows' real frame (DWM shadow and
        # resize borders) is a few pixels wider than the one Qt reports, so a
        # window fitted flush to the edge ended about 15 px past it -- the start
        # of every row cut off in the Hebrew UI.
        m = SCREEN_MARGIN
        inner = avail.adjusted(m, m, -m, -m) if avail.width() > 4 * m and avail.height() > 4 * m else avail
        # Too short even for the full header (1920x1080 at 300% leaves ~360 px):
        # switch to the compact header, which the reader can expand again with the
        # toggle, instead of letting the window run off the bottom.
        # Measured on the laid-out window only -- before show() Qt reports an
        # understated minimum -- so a screen the full header fits keeps it.
        if (self.isVisible() and not self.btn_compact_toggle.isChecked()
                and self.minimumSizeHint().height() + frame.top() + frame.bottom()
                > inner.height()):
            self._toggle_compact_mode(True)
            self.layout().activate()
        top_left, size = fit_window_geometry(
            inner, self.size(), self.minimumSizeHint(), center, frame)
        if size != self.size():
            self.resize(size)
        self.move(top_left)

    def init_ui(self):
        self.setWindowTitle(tr("Manuscript Viewer"))
        self.resize(1300, 850) # Wider for split view
        
        main_layout = QVBoxLayout()
        
        # --- Top Bar (Result Nav) ---
        self.btn_res_prev = QPushButton(tr("◀ Prev Result")); self.btn_res_prev.clicked.connect(lambda: self.navigate_results(-1))
        # Prevent btn_res_prev from capturing Enter keypress.
        # QPushButton in a QDialog defaults to autoDefault=True, which means pressing
        # Enter activates the focused button. When the user types a page number into
        # spin_page and presses Enter, the focused button (Prev Result) fires instead
        # of spin_page.editingFinished. Setting autoDefault=False on both nav buttons
        # ensures Enter inside spin_page only triggers the spinbox's own signal.
        self.btn_res_prev.setAutoDefault(False)
        self.lbl_res_count = QLabel(); self.lbl_res_count.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.btn_compact_toggle = QPushButton(tr("Hide the toolbars"))
        self.btn_compact_toggle.setToolTip(tr("More room for the manuscript"))
        self.btn_compact_toggle.setCheckable(True)
        self.btn_compact_toggle.setChecked(False)
        set_icon(self.btn_compact_toggle, "expand_less")
        self.btn_compact_toggle.clicked.connect(lambda checked: self._toggle_compact_mode(checked))
        self.btn_res_next = QPushButton(tr("Next Result ▶")); self.btn_res_next.clicked.connect(lambda: self.navigate_results(1))
        self.btn_res_next.setAutoDefault(False)
        # Manuscript-level navigation. A composition result list is PAGES:
        # several consecutive entries can belong to one manuscript, so Next
        # Result walks through a fragment already read before reaching the
        # next one. Hidden unless the list actually has that shape -- see
        # _update_manuscript_nav.
        self.btn_res_prev_ms = QPushButton(tr("◀◀ Prev Manuscript"))
        self.btn_res_prev_ms.setToolTip(tr("Skip to the previous manuscript in the results"))
        self.btn_res_prev_ms.setAutoDefault(False)
        self.btn_res_prev_ms.setVisible(False)
        self.btn_res_prev_ms.clicked.connect(lambda: self.navigate_manuscript_results(-1))
        self.btn_res_next_ms = QPushButton(tr("Next Manuscript ▶▶"))
        self.btn_res_next_ms.setToolTip(tr("Skip to the next manuscript in the results"))
        self.btn_res_next_ms.setAutoDefault(False)
        self.btn_res_next_ms.setVisible(False)
        self.btn_res_next_ms.clicked.connect(lambda: self.navigate_manuscript_results(1))
        self.btn_res_next_ms.clicked.connect(lambda: startup_tips.mark_used('next_ms'))
        # --- Composition result context (hidden for every other caller) ---
        # The current result's category (Main / Appendix / Filtered / Excluded),
        # the result-list filters that shaped this list (a snapshot taken when
        # the viewer opened, so frozen too) and the way back to change them.
        # They share the navigation row rather than a row of their own: on a
        # short screen every row is reading height (seen at 300%).
        self.lbl_res_category = QLabel()
        self.lbl_res_category.setStyleSheet("font-weight: bold; color: palette(highlight);")
        self.lbl_res_category.setVisible(False)
        self.btn_res_filters = QToolButton()
        self.btn_res_filters.setText(tr("Filters"))
        self.btn_res_filters.setVisible(False)
        self.btn_res_filters.clicked.connect(self._show_results_filters)
        self.btn_back_to_results = QPushButton(tr("Back to results"))
        self.btn_back_to_results.setToolTip(tr("Show the results list, where the filters can be changed"))
        self.btn_back_to_results.setAutoDefault(False)
        self.btn_back_to_results.setVisible(False)
        self.btn_back_to_results.clicked.connect(self._back_to_results)
        # Closing: the window's own X and Esc. This small button replaced a
        # full-width footer bar, which cost a whole row of reading height.
        self.btn_close = QPushButton(tr("Close"))
        self.btn_close.setAutoDefault(False)
        self.btn_close.clicked.connect(self.close)

        # One row that never forces the window wider than the screen: what does
        # not fit moves into "More" (desktop/widgets/overflow_row.py). Result
        # Prev/Next and the counter always stay.
        self.nav_bar = OverflowRow(tr("More"))
        self.nav_bar.add(self.btn_res_prev_ms, 3)
        self.nav_bar.add(self.btn_res_prev, PINNED, short_text="◀")
        # The category may leave the row when there is no room; the counter's
        # tooltip carries it too (_update_results_context).
        self.nav_bar.add(self.lbl_res_category, 5)
        self.nav_bar.add(self.lbl_res_count, PINNED, stretch=True)
        self.nav_bar.add(self.btn_res_filters, 2)
        self.nav_bar.add(self.btn_back_to_results, 2)
        self.nav_bar.add(self.btn_compact_toggle, PINNED)
        self.nav_bar.add(self.btn_res_next, PINNED, short_text="▶")
        self.nav_bar.add(self.btn_res_next_ms, 3)
        self.nav_bar.add(self.btn_close, 6)
        main_layout.addWidget(self.nav_bar)

        # --- Compact Bar (initially hidden, shown in compact mode) ---
        self.compact_bar = QWidget()
        self.compact_bar.setVisible(False)
        compact_layout = QHBoxLayout(self.compact_bar)
        compact_layout.setContentsMargins(4, 2, 4, 2)
        compact_layout.setSpacing(6)

        # Shelfmark (compact)
        self.lbl_compact_shelf = QLabel()
        self.lbl_compact_shelf.setFont(QFont("Arial", 13, QFont.Weight.Bold))
        self.lbl_compact_shelf.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        compact_layout.addWidget(self.lbl_compact_shelf)

        compact_layout.addWidget(QLabel(" | "))

        # Image navigation (compact)
        compact_layout.addWidget(QLabel(tr("Image:")))
        self.btn_compact_pg_prev = QPushButton("<")
        theme.follow_text_size(self.btn_compact_pg_prev, 0, width=25)
        self.btn_compact_pg_prev.setAutoDefault(False)  # prevent Enter interception
        self.btn_compact_pg_prev.clicked.connect(lambda: self.load_page(offset=-1))
        compact_layout.addWidget(self.btn_compact_pg_prev)

        self.lbl_compact_page = QLabel("1 / ?")
        self.lbl_compact_page.setMinimumWidth(50)
        self.lbl_compact_page.setAlignment(Qt.AlignmentFlag.AlignCenter)
        compact_layout.addWidget(self.lbl_compact_page)

        self.btn_compact_pg_next = QPushButton(">")
        theme.follow_text_size(self.btn_compact_pg_next, 0, width=25)
        self.btn_compact_pg_next.setAutoDefault(False)  # prevent Enter interception
        self.btn_compact_pg_next.clicked.connect(lambda: self.load_page(offset=1))
        compact_layout.addWidget(self.btn_compact_pg_next)

        compact_layout.addWidget(QLabel(" | "))

        # The compact twins share one overflow row, like the full action row.
        self.compact_actions = OverflowRow(tr("More"))

        # Add to List (compact)
        self.btn_compact_add_list = QPushButton()
        show_list_state(self.btn_compact_add_list)
        self.btn_compact_add_list.setToolTip(tr("Add to List"))
        self.btn_compact_add_list.clicked.connect(self.add_current_to_list)
        self.compact_actions.add(self.btn_compact_add_list, 0)

        # Extended Info (compact)
        self.btn_compact_ext_info = QPushButton(tr('Info'))
        set_icon(self.btn_compact_ext_info, "info")
        self.btn_compact_ext_info.setToolTip(tr("Show Extended Info"))
        self.btn_compact_ext_info.setCheckable(True)
        self.btn_compact_ext_info.setVisible(False)  # shown when extended info available
        self.btn_compact_ext_info.toggled.connect(self.toggle_extended_info)
        self.compact_actions.add(self.btn_compact_ext_info, 1)
        self.btn_compact_library_link = LibraryLinkButton()
        self.compact_actions.add(self.btn_compact_library_link, 2)

        # Bib buttons (compact)
        self.btn_compact_bib_fjms = QPushButton()
        set_icon(self.btn_compact_bib_fjms, "menu_book", label=True)
        self.btn_compact_bib_fjms.setVisible(False)
        self.btn_compact_bib_fjms.clicked.connect(self._show_rd_fjms_bib)
        self.compact_actions.add(self.btn_compact_bib_fjms, 2)
        self.btn_compact_bib_nli = QPushButton()
        set_icon(self.btn_compact_bib_nli, "menu_book", label=True)
        self.btn_compact_bib_nli.setVisible(False)
        self.btn_compact_bib_nli.clicked.connect(self._show_rd_nli_bib)
        self.compact_actions.add(self.btn_compact_bib_nli, 2)

        # Catalog Records (compact)
        self.btn_compact_catalog = QPushButton()
        set_icon(self.btn_compact_catalog, "tool:catalogue", label=True)
        self.btn_compact_catalog.setVisible(False)
        self.btn_compact_catalog.clicked.connect(self._show_rd_catalog)
        self.compact_actions.add(self.btn_compact_catalog, 2)

        # PGP (compact) -- twin of btn_rd_pgp; every conditional button in
        # this dialog has a compact counterpart, and both are driven by the
        # single _update_rd_pgp_button() call.
        self.btn_compact_pgp = QPushButton("PGP")
        self.btn_compact_pgp.setToolTip(tr("Open on the Princeton Geniza Project website"))
        self.btn_compact_pgp.setVisible(False)
        self.btn_compact_pgp.clicked.connect(self.open_pgp_link)
        self.compact_actions.add(self.btn_compact_pgp, 2)

        # Measurements (compact)
        self.btn_compact_measurements = QPushButton()
        set_icon(self.btn_compact_measurements, "straighten", label=True)
        self.btn_compact_measurements.setVisible(False)
        self.btn_compact_measurements.clicked.connect(self._show_rd_measurements)
        self.compact_actions.add(self.btn_compact_measurements, 2)

        # Joins (compact) - chain icon like normal mode
        self.btn_compact_joins = QToolButton()
        set_icon(self.btn_compact_joins, "link")
        self.btn_compact_joins.setToolTip(tr("View joined fragments"))
        self.btn_compact_joins.setMinimumWidth(32)  # no fixed 40x32: it stood taller than its row at 300%
        theme.set_marked(self.btn_compact_joins, False)
        self.btn_compact_joins.setPopupMode(QToolButton.ToolButtonPopupMode.MenuButtonPopup)
        self.btn_compact_joins.clicked.connect(self._rd_view_joins)
        self.compact_actions.add(self.btn_compact_joins, 1)

        # Cite (compact) - twin of btn_cite; menu attached once rd_cite_menu exists
        self.btn_compact_cite = QToolButton()
        set_icon(self.btn_compact_cite, "format_quote")
        self.btn_compact_cite.setToolTip(tr("Cite this page"))
        self.btn_compact_cite.setMinimumWidth(32)  # no fixed 40x32: it stood taller than its row at 300%
        self.btn_compact_cite.clicked.connect(self._rd_copy_page_citation)
        self.compact_actions.add(self.btn_compact_cite, 0)

        # Website twins: compact mode hides the header, which holds
        # "Open on the website" and "Copy link"; like Cite and PGP they need a
        # compact counterpart, driven by the same handlers and hidden together
        # for a My Library document.
        self.btn_compact_open_web = QToolButton()
        self.btn_compact_open_web.setIcon(QApplication.windowIcon())
        if QApplication.windowIcon().isNull():
            set_icon(self.btn_compact_open_web, "open_in_new", emoji="\u2197")
        self.btn_compact_open_web.setToolTip(tr("Open this page on genizahsearch.com"))
        self.btn_compact_open_web.setAccessibleName(tr("Open on the website"))
        self.btn_compact_open_web.clicked.connect(self._rd_open_on_web)
        self.compact_actions.add(self.btn_compact_open_web, 1)
        self.btn_compact_copy_web = QToolButton()
        set_icon(self.btn_compact_copy_web, "content_copy")
        self.btn_compact_copy_web.setToolTip(tr("Copy a link to this page on genizahsearch.com"))
        self.btn_compact_copy_web.setAccessibleName(tr("Copy link"))
        self.btn_compact_copy_web.clicked.connect(self._rd_copy_web_link)
        self.compact_actions.add(self.btn_compact_copy_web, 0)

        # Translation toggle (compact)
        self.btn_compact_translations = QPushButton()
        self.btn_compact_translations.setCheckable(True)
        _trans_on_c = load_app_config().get('show_translations', False)
        self.btn_compact_translations.setChecked(_trans_on_c)
        self.btn_compact_translations.setText(tr('Trans ON') if _trans_on_c else tr('Trans OFF'))
        set_icon(self.btn_compact_translations, "translate")
        theme.set_role(self.btn_compact_translations, theme.TOGGLE_ROLE)
        self.btn_compact_translations.toggled.connect(self._rd_toggle_translations)
        self.compact_actions.add(self.btn_compact_translations, 1)

        compact_layout.addWidget(self.compact_actions, 1)

        main_layout.addWidget(self.compact_bar)

        # --- Header ---
        header_widget = QWidget()
        header_layout = QHBoxLayout(header_widget); header_layout.setContentsMargins(0, 5, 0, 10)
        
        # Left: Meta + Controls
        meta_col = QVBoxLayout(); meta_col.setAlignment(Qt.AlignmentFlag.AlignTop); meta_col.setSpacing(4)
        
        self.lbl_shelf = QLabel(); self.lbl_shelf.setFont(QFont("Arial", 16, QFont.Weight.Bold)); self.lbl_shelf.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.lbl_title = QLabel(); self.lbl_title.setFont(QFont("Arial", 14)); self.lbl_title.setAlignment(Qt.AlignmentFlag.AlignLeft); self.lbl_title.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        # Wrap rather than widen: an unwrapped label's minimum width is its whole
        # text, and a long library name + shelfmark then sets the window's width.
        self.lbl_shelf.setWordWrap(True)
        self.lbl_title.setWordWrap(True)

        # Controls Row
        self.btn_img = QPushButton(tr("Go to Ktiv")); set_icon(self.btn_img, "open_in_new"); self.btn_img.clicked.connect(self.open_catalog); theme.follow_text_size(self.btn_img, 0, width=100)
        self.btn_external_link = LibraryLinkButton()
        # Princeton Geniza Project. Hidden until _on_rd_pgp_loaded reports a
        # url for this manuscript -- most manuscripts have no PGP document,
        # so this follows btn_external_link rather than btn_img (Ktiv), which
        # exists for every non-synthetic sys_id.
        self.btn_rd_pgp = QPushButton(tr("View on PGP"))
        self.btn_rd_pgp.setToolTip(tr("Open on the Princeton Geniza Project website"))
        self.btn_rd_pgp.setVisible(False)
        self.btn_rd_pgp.clicked.connect(self.open_pgp_link)
        self._rd_pgp_url = None
        self.lbl_info = QLabel(); self.lbl_info.setStyleSheet("font-size: 11px; color: palette(text);"); self.lbl_info.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.lbl_meta_loading = QLabel(tr("Loading...")); self.lbl_meta_loading.setStyleSheet("color: orange; font-size: 11px;"); self.lbl_meta_loading.setVisible(False)

        # Domain info (in info_flow)
        self.lbl_rd_domains = QLabel("")
        self.lbl_rd_domains.setStyleSheet("color: #8e44ad; font-size: 11px;")
        self.lbl_rd_domains.setVisible(False)

        # Printed material badge (in info_flow)
        self.lbl_rd_printed = QLabel("")
        self.lbl_rd_printed.setStyleSheet("color: #dc2626; font-weight: bold; font-size: 11px;")
        self.lbl_rd_printed.setVisible(False)

        # The page on genizahsearch.com: open it, or copy its
        # address. shared/web_links.py builds the website's own locator for the
        # page on screen; a My Library document has none, so both hide for it.
        # "Open" sits beside Go to Ktiv, with the app's own icon (it IS
        # genizahsearch.com; the globe already means Ktiv and translations).
        # "Copy link" is an icon beside Cite, like Cite itself.
        self.btn_rd_open_web = QPushButton(tr("Open on the website"))
        self.btn_rd_open_web.setIcon(QApplication.windowIcon())
        self.btn_rd_open_web.setToolTip(tr("Open this page on genizahsearch.com"))
        self.btn_rd_open_web.clicked.connect(self._rd_open_on_web)
        self.btn_rd_copy_web = QToolButton()
        set_icon(self.btn_rd_copy_web, "content_copy")
        self.btn_rd_copy_web.setToolTip(tr("Copy a link to this page on genizahsearch.com"))
        self.btn_rd_copy_web.setAccessibleName(tr("Copy link"))
        self.btn_rd_copy_web.setMinimumWidth(32)
        self.btn_rd_copy_web.clicked.connect(self._rd_copy_web_link)

        # Composition Search conditions: what each text established on the
        # image shown.
        self.lbl_rd_compound = QLabel("")
        self.lbl_rd_compound.setStyleSheet("color: #16a085; font-size: 11px;")
        self.lbl_rd_compound.setWordWrap(True)
        self.lbl_rd_compound.setVisible(False)

        # Wraps onto a second line instead of widening the window.
        self.info_flow = FlowWidget(margin=0)
        for _w in (self.btn_img, self.btn_rd_open_web, self.btn_external_link, self.btn_rd_pgp, self.lbl_info,
                   self.lbl_rd_domains, self.lbl_rd_printed, self.lbl_rd_compound,
                   self.lbl_meta_loading):
            self.info_flow.add_widget(_w)

        # Nav Row (Inside Header)
        nav_row = QHBoxLayout()

        # Arrows logic (Standard: Prev <, Next > regardless of RTL)
        prev_arrow = "<"
        next_arrow = ">"

        # Item 6: full-size nav buttons are instance attributes so load_local_page
        # can enable/disable them (previously only compact buttons were updated).
        self.btn_pg_prev = QPushButton(prev_arrow); theme.follow_text_size(self.btn_pg_prev, 0, width=30); self.btn_pg_prev.setAutoDefault(False); self.btn_pg_prev.clicked.connect(lambda: self.load_page(offset=-1))
        # Item 1: replace editingFinished (fires on focus-loss too) with Enter-only
        # commit via returnPressed. setKeyboardTracking(False) prevents mid-edit
        # intermediate signals from valueChanged; returnPressed fires only on Enter.
        self.spin_page = QSpinBox(); self.spin_page.setRange(1, 9999); theme.follow_text_size(self.spin_page, 0, width=80); self.spin_page.setKeyboardTracking(False)
        self.spin_page.lineEdit().returnPressed.connect(self._commit_spin_page_jump)
        self.btn_pg_next = QPushButton(next_arrow); theme.follow_text_size(self.btn_pg_next, 0, width=30); self.btn_pg_next.setAutoDefault(False); self.btn_pg_next.clicked.connect(lambda: self.load_page(offset=1))
        self.lbl_total = QLabel("/ ?")

        self.lbl_img_label = QLabel("")
        self.lbl_img_label.setStyleSheet("color: #2980b9; font-weight: bold; margin-left: 10px;")

        nav_row.addWidget(QLabel(tr("Image:"))); nav_row.addWidget(self.btn_pg_prev); nav_row.addWidget(self.spin_page);
        nav_row.addWidget(self.lbl_total); nav_row.addWidget(self.btn_pg_next); nav_row.addWidget(self.lbl_img_label); nav_row.addStretch()

        self.btn_view_transcription = QPushButton(tr('Browse'))
        set_icon(self.btn_view_transcription, "auto_stories")
        self.btn_view_transcription.setToolTip(tr("Browse manuscript"))
        self.btn_view_transcription.clicked.connect(self.open_full_transcription)
        self.btn_search_parallels = QPushButton(tr('Parallels'))
        set_icon(self.btn_search_parallels, "tool:parallels", emoji="\U0001F50D")
        self.btn_search_parallels.setToolTip(tr("Search for parallels"))
        self.btn_search_parallels.clicked.connect(self.search_for_parallels)

        # Add to List button
        self.btn_add_to_list = QPushButton()
        show_list_state(self.btn_add_to_list)
        self.btn_add_to_list.setToolTip(tr("Add to List"))
        self.btn_add_to_list.clicked.connect(self.add_current_to_list)

        # Add to Puzzle button
        self.btn_add_to_puzzle = QPushButton(tr('Puzzle'))
        set_icon(self.btn_add_to_puzzle, "tool:puzzle")
        self.btn_add_to_puzzle.setToolTip(tr("Add to Fragment Puzzle"))
        self.btn_add_to_puzzle.clicked.connect(self._add_to_puzzle)

        # Find joins button
        self.btn_rd_find_joins = QPushButton(tr('Find joins'))
        set_icon(self.btn_rd_find_joins, "tool:joins")
        self.btn_rd_find_joins.setToolTip(tr("Find joins"))
        self.btn_rd_find_joins.setAccessibleName(tr("Find joins"))
        self.btn_rd_find_joins.clicked.connect(self._open_join_workbench)

        # "Visual Similarity (N)", as on the website's Browse page: shown while the manuscript
        # has look-alikes (_sync_lookalikes_button), it opens the Joins Lab with the toggle on.
        self.btn_rd_lookalikes = VisualSimilarityButton(self._rd_search_visual_similarity)

        self.btn_ext_info = QPushButton(tr('Info'))
        set_icon(self.btn_ext_info, "info")
        self.btn_ext_info.setToolTip(tr("Show Extended Info"))
        self.btn_ext_info.setCheckable(True)
        self.btn_ext_info.toggled.connect(self.toggle_extended_info)
        self.btn_ext_info.setVisible(False)

        # Toggle Image Button
        self.btn_toggle_image = QPushButton()
        set_icon(self.btn_toggle_image, "image")
        self.btn_toggle_image.setToolTip(tr("Show the image"))
        self.btn_toggle_image.setAccessibleName(tr("Show the image"))
        self.btn_toggle_image.setCheckable(True)
        self.btn_toggle_image.setMaximumWidth(44)  # an icon; it drew as a wide empty bar
        self.btn_toggle_image.setChecked(True) # Default open
        self.btn_toggle_image.clicked.connect(self.toggle_external_viewer)
        self.btn_toggle_image.setVisible(False) # Hidden until images avail

        # Deprecated: btn_external_view replaced/merged logic
        self.btn_external_view = self.btn_toggle_image

        # Text toggle, the twin of the image toggle beside it:
        # pressed = the text pane is shown; released, the image has
        # the whole window -- on a short or narrow screen side-by-side leaves a
        # few lines of text and a thumbnail. Offered only while the image pane
        # is shown, and the text comes back whenever the image goes away, so the
        # window is never left empty.
        self.btn_toggle_text = QPushButton()
        set_icon(self.btn_toggle_text, "description")
        self.btn_toggle_text.setToolTip(tr("Show the text"))
        self.btn_toggle_text.setAccessibleName(tr("Show the text"))
        self.btn_toggle_text.setCheckable(True)
        self.btn_toggle_text.setChecked(True)
        self.btn_toggle_text.setMaximumWidth(44)
        self.btn_toggle_text.setVisible(False)
        self.btn_toggle_text.toggled.connect(self._set_text_shown)

        self.btn_rd_bib_fjms = QPushButton()
        set_icon(self.btn_rd_bib_fjms, "menu_book", label=True)
        self.btn_rd_bib_fjms.setVisible(False)
        self.btn_rd_bib_fjms.clicked.connect(self._show_rd_fjms_bib)
        self.btn_rd_bib_nli = QPushButton()
        set_icon(self.btn_rd_bib_nli, "menu_book", label=True)
        self.btn_rd_bib_nli.setVisible(False)
        self.btn_rd_bib_nli.clicked.connect(self._show_rd_nli_bib)
        self.btn_rd_catalog = QPushButton(f"{tr('Catalog')} (0)")
        set_icon(self.btn_rd_catalog, "tool:catalogue")
        self.btn_rd_catalog.setToolTip(tr("Catalog Records"))
        self.btn_rd_catalog.setEnabled(False)
        self.btn_rd_catalog.setVisible(False)
        self.btn_rd_catalog.clicked.connect(self._show_rd_catalog)
        self.btn_rd_measurements = QPushButton(tr('Measurements'))
        set_icon(self.btn_rd_measurements, "straighten")
        self.btn_rd_measurements.setToolTip(tr("Physical Measurements"))
        self.btn_rd_measurements.setEnabled(False)
        self.btn_rd_measurements.setVisible(False)
        self.btn_rd_measurements.clicked.connect(self._show_rd_measurements)
        self._rd_measurements_data = None
        self._rd_fjms_bib = []
        self._rd_marc_bib = []
        self._rd_catalog_detail = None

        # Translation toggle button
        self.btn_rd_translations = QPushButton()
        self.btn_rd_translations.setCheckable(True)
        _trans_on = load_app_config().get('show_translations', False)
        self.btn_rd_translations.setChecked(_trans_on)
        self.btn_rd_translations.setText(tr('Trans ON') if _trans_on else tr('Trans OFF'))
        self.btn_rd_translations.setToolTip(tr("Toggle translations"))
        set_icon(self.btn_rd_translations, "translate")
        theme.set_role(self.btn_rd_translations, theme.TOGGLE_ROLE)
        self.btn_rd_translations.toggled.connect(self._rd_toggle_translations)


        # "Open file" button for LOCAL hits.
        # Visible only when current result is a LOCAL file. Calls os.startfile().
        self.btn_rd_open_file = QPushButton(tr("Open file"))
        self.btn_rd_open_file.setToolTip(tr("Open the source file in the default OS application"))
        self.btn_rd_open_file.setVisible(False)  # Hidden until a LOCAL result is shown
        self.btn_rd_open_file.clicked.connect(self._rd_open_local_file)
        self._rd_local_filepath = None  # filepath for the current LOCAL result

        # v7.16: "Open file location" — reveal the file in the OS file manager.
        self.btn_rd_open_file_location = QPushButton(tr("Open file location"))
        self.btn_rd_open_file_location.setToolTip(tr("Open the containing folder and select this file"))
        self.btn_rd_open_file_location.setVisible(False)  # Hidden until a LOCAL result is shown
        self.btn_rd_open_file_location.clicked.connect(self._rd_open_file_location)

        # --- Second row: Community features (Edit, Version, Comment) ---
        self.community_row = community_row = OverflowRow(tr("More"))

        # Version selector
        community_row.add(QLabel(tr("Version:")), PINNED)
        self.rd_version_combo = QComboBox()
        self.rd_version_combo.addItem(MIDRASH_V08_NAME, {"source": "original"})
        # Up to 240 px, grown with the text, for PGP scholar names, but allowed to give way on a
        # narrow screen (it was a fixed 240) down to the automatic transcription's own name.
        self.rd_version_combo.setMinimumWidth(110)
        grow_with_text(self.rd_version_combo, 240, greatest=True)
        self.rd_version_combo.setSizeAdjustPolicy(
            QComboBox.SizeAdjustPolicy.AdjustToMinimumContentsLengthWithIcon)
        self.rd_version_combo.setMinimumContentsLength(len(MIDRASH_V08_NAME))
        self.rd_version_combo.setEnabled(False)
        self.rd_version_combo.currentIndexChanged.connect(self._rd_change_version)
        community_row.add(self.rd_version_combo, PINNED)
        # GS-274: "?" beside a Genuzot transcription opens the team's legend.
        self.btn_rd_marks_legend = make_marks_legend_button(self)
        community_row.add(self.btn_rd_marks_legend, PINNED)
        self._rd_versions_cache = {}


        # Edit button
        self.btn_rd_edit = QPushButton(without_icon(tr("✏️ Edit")))
        set_icon(self.btn_rd_edit, "edit")
        self.btn_rd_edit.setToolTip(tr("Enable edit mode to make corrections"))
        self.btn_rd_edit.clicked.connect(self._rd_toggle_edit_mode)
        community_row.add(self.btn_rd_edit, 0)

        # Edit action buttons (hidden by default, shown in edit mode)
        self.btn_rd_save_draft = QPushButton(tr('Save'))
        set_icon(self.btn_rd_save_draft, "save")
        self.btn_rd_save_draft.clicked.connect(lambda: self._rd_save_correction(submit=False))
        self.btn_rd_save_draft.setEnabled(False)
        self.btn_rd_save_draft.setVisible(False)
        community_row.add(self.btn_rd_save_draft, 0)

        self.btn_rd_submit = QPushButton(tr('Submit'))
        set_icon(self.btn_rd_submit, "send")
        self.btn_rd_submit.clicked.connect(lambda: self._rd_save_correction(submit=True))
        self.btn_rd_submit.setEnabled(False)
        self.btn_rd_submit.setVisible(False)
        community_row.add(self.btn_rd_submit, 0)

        # Edit status label (hidden by default)
        self.rd_edit_status = QLabel("")
        self.rd_edit_status.setVisible(False)
        community_row.add(self.rd_edit_status, PINNED)


        # Comment button
        self.btn_comment = QPushButton(tr("Comment or ask"))
        set_icon(self.btn_comment, "comment")
        self.btn_comment.clicked.connect(self.add_comment)
        community_row.add(self.btn_comment, 2)

        # View Corrections button
        self.btn_view_corrections = QPushButton(tr('Corrections'))
        set_icon(self.btn_view_corrections, "fact_check")
        self.btn_view_corrections.setToolTip(tr("View Corrections"))
        self.btn_view_corrections.clicked.connect(self.view_corrections)
        community_row.add(self.btn_view_corrections, 2)

        # View Comments button (icon, visible when comments exist)
        self.btn_view_comments = QPushButton()
        set_icon(self.btn_view_comments, "tool:community", emoji="\U0001F4AC")
        self.btn_view_comments.setToolTip(tr("View Comments"))
        self.btn_view_comments.setMinimumWidth(32)
        self.btn_view_comments.setVisible(False)
        self.btn_view_comments.clicked.connect(self.view_comments)
        community_row.add(self.btn_view_comments, 2)

        # Joins button with dropdown
        self.btn_joins = QToolButton()
        set_icon(self.btn_joins, "link")
        self.btn_joins.setToolTip(tr("View joined fragments"))
        self.btn_joins.setMinimumWidth(32)  # no fixed 40x32: it stood taller than its row at 300%
        theme.set_marked(self.btn_joins, False)
        self.btn_joins.setPopupMode(QToolButton.ToolButtonPopupMode.MenuButtonPopup)
        self.btn_joins.clicked.connect(self._rd_view_joins)
        self.rd_joins_menu = QMenu(self)
        self.rd_joins_menu.aboutToShow.connect(self._rd_on_joins_menu_show)
        self.btn_joins.setMenu(self.rd_joins_menu)
        community_row.add(self.btn_joins, 1)

        # ONE button, "Cite this page", matching the Browse tab's `btn_b_cite`.
        # It replaced a two-entry menu that also offered
        # the application citation.
        #
        # THE CONSEQUENCE, since it is not obvious: this dialog is
        # application-modal, so the citation bar behind it is inert -- citing
        # the application now means closing the dialog first. One Escape away,
        # and a deliberate choice; the alternative was the only cite control in
        # the app that behaved differently from its twin.
        self.btn_cite = QToolButton()
        set_icon(self.btn_cite, "format_quote")
        self.btn_cite.setToolTip(tr("Cite this page"))
        self.btn_cite.setMinimumWidth(32)  # no fixed 40x32: it stood taller than its row at 300%
        self.btn_cite.clicked.connect(self._rd_copy_page_citation)


        # The action row, built now that the Cite button exists. What does not fit
        # shrinks to its icon, then moves into a menu, lowest priority first
        # (Browse, List and Cite stay; Parallels is rare
        # enough to leave first). Info is its own button. The bibliographies,
        # Catalog and Measurements are separate buttons while there is room and
        # fold into one "Sources" menu -- with their counts -- only when there is
        # not; each still shows and hides itself as metadata arrives.
        self.actions_row = OverflowRow(tr("More"))
        self.actions_row.add(self.btn_view_transcription, 0)
        self.actions_row.add(self.btn_add_to_list, 0)
        self.actions_row.add(self.btn_cite, 0)
        self.actions_row.add(self.btn_rd_copy_web, 0)
        self.actions_row.add(self.btn_ext_info, 1)
        for _src in (self.btn_rd_bib_fjms, self.btn_rd_bib_nli,
                     self.btn_rd_catalog, self.btn_rd_measurements):
            self.actions_row.add(_src, 2, group=tr("Sources"))
        self.actions_row.add(self.btn_rd_translations, 1)
        self.actions_row.add(self.btn_toggle_image, 1)
        self.actions_row.add(self.btn_toggle_text, 1)
        self.actions_row.add(self.btn_rd_open_file, 0)
        self.actions_row.add(self.btn_rd_open_file_location, 1)
        self.actions_row.add(self.btn_search_parallels, 3)
        self.actions_row.add(self.btn_add_to_puzzle, 3)
        self.actions_row.add(self.btn_rd_find_joins, 3)
        self.actions_row.add(self.btn_rd_lookalikes, 3)

        self.txt_extended_info = QTextBrowser()
        self.txt_extended_info.setVisible(False)
        self.txt_extended_info.setMaximumHeight(200)
        # Use standard palette (transparent background allowed) to support dark mode
        self.txt_extended_info.setStyleSheet("border: 1px solid #ccc; padding: 5px;")
        self.txt_extended_info.setOpenLinks(False)
        self.txt_extended_info.anchorClicked.connect(self._on_rd_ext_link_clicked)

        meta_col.addWidget(self.lbl_shelf); meta_col.addWidget(self.lbl_title); meta_col.addWidget(self.info_flow); meta_col.addLayout(nav_row); meta_col.addWidget(self.actions_row); meta_col.addWidget(community_row)

        # Thumbnail (kept as hidden dummy for compatibility with existing methods)
        self.lbl_thumb = QLabel()
        self.lbl_thumb.setVisible(False)

        header_layout.addLayout(meta_col, 1)
        self.header_widget = header_widget
        main_layout.addWidget(header_widget)

        # Extended info (moved outside header to remain visible in compact mode)
        main_layout.addWidget(self.txt_extended_info)

        # Set compact joins button menu (now that rd_joins_menu is created)
        self.btn_compact_joins.setMenu(self.rd_joins_menu)
        # The compact Cite twin needs no menu now that the button is a single
        # action -- it is wired straight to the same handler where it is built.
        #
        # It still has to EXIST: `_toggle_compact_mode` hides `header_widget`
        # wholesale, so a button only in `community_row` vanishes in compact
        # mode. Joins, PGP and Catalog have compact twins; Edit, Comment and
        # Corrections do not. A citation belongs with the first group, because
        # this dialog is modal and losing the control to a layout toggle would
        # be a hole rather than a trim.
        
        # --- SPLIT VIEW (Manuscript | Source | External) ---
        self.main_splitter = QSplitter(Qt.Orientation.Horizontal)

        # 1. Manuscript View (Left)
        ms_widget = QWidget()
        ms_layout = QVBoxLayout(ms_widget); ms_layout.setContentsMargins(0,0,0,0)
        ms_text_widget = QWidget()
        ms_text_layout = QVBoxLayout(ms_text_widget); ms_text_layout.setContentsMargins(0,0,0,0)
        ms_text_layout.addWidget(QLabel("<b>" + tr("Manuscript Text") + "</b>"))
        ms_find_row = QHBoxLayout()
        ms_find_row.addWidget(QLabel(tr("Find:")))
        self.find_ms_input = QLineEdit()
        self.find_ms_input.setPlaceholderText(tr("Find in text..."))
        ms_find_row.addWidget(self.find_ms_input)
        # The count and the arrows through the matches; the text is attached below.
        self.find_ms_nav = FindNavigator(self.find_ms_input)
        ms_find_row.addWidget(self.find_ms_nav)

        # Text size, for the manuscript and the source-context panes together.
        # Saved, so the next viewer opens at the same size.
        self.btn_text_smaller = QToolButton()
        # Left-to-right marks: in the Hebrew UI a bare "A-" displays as "-A".
        self.btn_text_smaller.setText("‎A−‎")
        self.btn_text_smaller.setToolTip(tr("Smaller text"))
        self.btn_text_smaller.setAccessibleName(tr("Smaller text"))
        self.btn_text_smaller.clicked.connect(lambda: self._change_text_size(-TEXT_PT_STEP))
        self.btn_text_larger = QToolButton()
        self.btn_text_larger.setText("‎A+‎")
        self.btn_text_larger.setToolTip(tr("Larger text"))
        self.btn_text_larger.setAccessibleName(tr("Larger text"))
        self.btn_text_larger.clicked.connect(lambda: self._change_text_size(TEXT_PT_STEP))
        for _b in (self.btn_text_smaller, self.btn_text_larger):
            ms_find_row.addWidget(_b)

        # Line-number gutter toggle (shared config key with Browse tab)
        self.btn_rd_line_numbers = QPushButton(tr("# Lines"))
        self.btn_rd_line_numbers.setCheckable(True)
        self.btn_rd_line_numbers.setChecked(is_line_numbers_enabled())
        self.btn_rd_line_numbers.setToolTip(tr("Toggle line numbers"))

        def _toggle_rd_line_numbers():
            new_state = self.btn_rd_line_numbers.isChecked()
            set_line_numbers_enabled(new_state)
            refresh_line_number_visibility(self.text_ms)

        self.btn_rd_line_numbers.clicked.connect(_toggle_rd_line_numbers)
        # In Hebrew (RTL) UI the gutter sits on the visual right of the text
        # pane; placing the toggle at index 0 of the QHBoxLayout makes RTL
        # mirroring render it on the rightmost edge, directly above the
        # gutter. LTR UI keeps the toggle appended on the right of the find
        # row (preserving the existing English-UI layout).
        from genizah_core import CURRENT_LANG as _cur_lang_for_lines_btn
        if _cur_lang_for_lines_btn == 'he':
            ms_find_row.insertWidget(0, self.btn_rd_line_numbers)
        else:
            ms_find_row.addWidget(self.btn_rd_line_numbers)

        ms_text_layout.addLayout(ms_find_row)
        self._text_pt = _saved_text_pt()
        self.text_ms = QTextBrowser(); self.text_ms.setFont(QFont("SBL Hebrew", self._text_pt)); self.text_ms.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        ms_text_layout.addWidget(self.text_ms)
        self.find_ms_nav.attach(self.text_ms)
        # Attach line-number gutter as sibling widget (selection-safe).
        # First real render at _rd_display_text / browse_render_page will populate.
        apply_line_numbered_text(self.text_ms, "", source_text="", is_html=True)

        # 2. Source Context (Below Manuscript Text)
        self.src_widget = QWidget() # Container to hide/show easily
        src_layout = QVBoxLayout(self.src_widget); src_layout.setContentsMargins(0,0,0,0)
        # Its heading says which it shows: a composition's match, or where a catalogue search
        # found the manuscript (load_result_by_index).
        self.lbl_src_heading = QLabel("<b>" + tr("Match Context (Source)") + "</b>")
        src_layout.addWidget(self.lbl_src_heading)
        self.text_src = QTextBrowser()
        self.text_src.setFont(QFont("SBL Hebrew", self._text_pt))
        # A viewer reopened at a saved limit shows which way is left.
        self.btn_text_smaller.setEnabled(self._text_pt > TEXT_PT_MIN)
        self.btn_text_larger.setEnabled(self._text_pt < TEXT_PT_MAX)
        # A change made in the Browse tab (or another viewer) reaches this one.
        reading_text_size().changed.connect(self._apply_text_size)
        self.text_src.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        line_height = self.text_src.fontMetrics().lineSpacing()
        self.text_src.setMinimumHeight(line_height * 3 + 12)
        src_layout.addWidget(self.text_src)

        self.ms_text_splitter = QSplitter(Qt.Orientation.Vertical)
        self.ms_text_splitter.addWidget(ms_text_widget)
        self.ms_text_splitter.addWidget(self.src_widget)
        self.ms_text_splitter.setStretchFactor(0, 5)
        self.ms_text_splitter.setStretchFactor(1, 1)
        self.ms_text_splitter.setSizes([600, line_height * 3 + 12])
        ms_layout.addWidget(self.ms_text_splitter)

        self.main_splitter.addWidget(ms_widget)
        self.ms_widget = ms_widget

        # 3. External Viewer Pane (Initially Hidden)
        self.external_pane = QWidget()
        self.external_pane.setVisible(False)
        ext_layout = QVBoxLayout(self.external_pane); ext_layout.setContentsMargins(0,0,0,0)

        self.lbl_ext_attr = QLabel(tr("External Viewer"))
        # Palette-aware header so the bar adapts to dark mode
        # (previously hardcoded light #ecf0f1, which read as a white bar in dark theme).
        _ext_dark = self.palette().color(QPalette.ColorRole.Window).lightness() < 128
        if _ext_dark:
            self.lbl_ext_attr.setStyleSheet("font-weight: bold; padding: 5px; background: #3a3f44; color: #ecf0f1;")
        else:
            self.lbl_ext_attr.setStyleSheet("font-weight: bold; padding: 5px; background: #ecf0f1; color: #2c3e50;")
        self.lbl_ext_attr.setWordWrap(True)

        self.txt_ext_meta = QTextBrowser()
        self.txt_ext_meta.setMaximumHeight(100)
        self.txt_ext_meta.setStyleSheet("font-size: 11px;")

        # New: Reusable Viewer Widget
        from desktop.viewers import ManuscriptViewerWidget
        self.ms_viewer = ManuscriptViewerWidget()

        ext_layout.addWidget(self.lbl_ext_attr)
        ext_layout.addWidget(self.txt_ext_meta)
        ext_layout.addWidget(self.ms_viewer, 1)
        self.rd_word_places = word_places.viewer_places(self, ms_find_row)
        image_scale.dialog_scale(self)

        self.main_splitter.addWidget(self.external_pane)
        # The text toggle follows the image pane, whichever of the many code paths
        # shows or hides it (metadata arrival, the toggle, navigation).
        self.external_pane.installEventFilter(self)
        self.main_splitter.setStretchFactor(0, 1)
        self.main_splitter.setStretchFactor(1, 1)
        self.main_splitter.setSizes([650, 650])

        main_layout.addWidget(self.main_splitter, 1)

        # Fully suppress all dialog-default button behavior.
        # setAutoDefault(False) prevents Qt from auto-promoting any button to
        # "default" when the current default is hidden; setDefault(False) clears
        # any explicitly-set default. Both are required together — either alone
        # can still allow Enter propagation to a button in edge cases.
        # Note: spin_page.lineEdit().returnPressed (Item 1) is the sole Enter
        # handler intended for page navigation; buttons must NOT intercept it.
        self.setLayout(main_layout)  # must be set before findChildren works
        for _btn in self.findChildren(QPushButton):
            _btn.setAutoDefault(False)
            _btn.setDefault(False)

    def _commit_spin_page_jump(self):
        """Enter-only spin_page commit handler.

        Connected to spin_page.lineEdit().returnPressed so that ONLY an explicit
        Enter key press triggers a page jump — focus-loss (editingFinished) no
        longer causes passive jumps when the user clicks elsewhere in the dialog.
        Reads spin_page.value() and dispatches to load_page(target=...) which
        routes to load_local_page for LOCAL sys_ids and to get_browse_page for
        Genizah hits.
        """
        self.load_page(target=self.spin_page.value())

    def _toggle_compact_mode(self, compact):
        """Toggle between compact and full header mode."""
        self.compact_bar.setVisible(compact)
        self.header_widget.setVisible(not compact)
        self.btn_compact_toggle.setChecked(compact)
        self.btn_compact_toggle.setText(tr("Show the toolbars") if compact else tr("Hide the toolbars"))
        set_icon(self.btn_compact_toggle, "expand_more" if compact else "expand_less", label=True)

        if compact:
            # Sync compact bar state from full header
            self.lbl_compact_shelf.setText(self.lbl_shelf.text())
            page_num = self.spin_page.value()
            total_text = self.lbl_total.text()  # "/ N"
            self.lbl_compact_page.setText(f"{page_num} {total_text}")

            # Sync extended info button state
            # Whether its own code shows it (not isVisible(): it may be parked
            # in the overflow row, or the header may be hidden).
            self.btn_compact_ext_info.setVisible(not explicitly_hidden(self.btn_ext_info))
            self.btn_compact_ext_info.blockSignals(True)
            self.btn_compact_ext_info.setChecked(self.btn_ext_info.isChecked())
            self.btn_compact_ext_info.blockSignals(False)
            # Its label, not its text: shortened to its icon, the full Info button shows none
            self.btn_compact_ext_info.setText(self.actions_row.label_of(self.btn_ext_info))

    def _change_text_size(self, delta):
        """Enlarge or shrink the manuscript and source text; remember the size
        (shared with the Browse tab, which follows)."""
        pt = max(TEXT_PT_MIN, min(TEXT_PT_MAX, self._text_pt + delta))
        if pt != self._text_pt:
            reading_text_size().set(pt)

    def _apply_text_size(self, pt):
        self._text_pt = pt
        for pane in (self.text_ms, self.text_src):
            f = pane.font()
            f.setPointSize(pt)
            pane.setFont(f)
        self.btn_text_smaller.setEnabled(pt > TEXT_PT_MIN)
        self.btn_text_larger.setEnabled(pt < TEXT_PT_MAX)

    def eventFilter(self, obj, event):  # noqa: N802 - Qt API
        from PyQt6.QtCore import QEvent
        if obj is getattr(self, 'external_pane', None) and event.type() in (
                QEvent.Type.Show, QEvent.Type.Hide,
                QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            self._sync_text_toggle()
        return super().eventFilter(obj, event)

    def _sync_text_toggle(self):
        """Offer the text toggle only while the image pane is shown; bring the
        text back when the image goes away, so the dialog is never left empty."""
        btn = getattr(self, 'btn_toggle_text', None)
        if btn is None:
            return
        image_shown = not explicitly_hidden(self.external_pane)
        if btn.isHidden() == image_shown:
            btn.setVisible(image_shown)
        if not image_shown and not btn.isChecked():
            btn.setChecked(True)

    def _set_text_shown(self, shown):
        pane = getattr(self, 'ms_widget', None)
        if pane is not None:
            pane.setVisible(bool(shown))

    @staticmethod
    def _visible_anchor(widget):
        """``widget`` if it is on screen, else the row that holds it.

        A button that moved into a row's More menu is parked outside the row
        (desktop/widgets/overflow_row.py), so a tooltip mapped from it would
        open off-screen -- "Link copied" chosen from More showed nothing.
        """
        row = widget.parentWidget()
        if row is not None and not row.rect().intersects(widget.geometry()):
            return row
        return widget

    def _show_results_filters(self):
        """Show the full result-list filter summary next to its button."""
        text = self.btn_res_filters.toolTip()
        if text:
            anchor = self._visible_anchor(self.btn_res_filters)
            QToolTip.showText(anchor.mapToGlobal(anchor.rect().bottomLeft()), text, anchor)

    def set_results_filter_summary(self, summary):
        """Composition caller: the frozen one-line summary of the result-list filters
        that shaped this list ('' when unfiltered)."""
        self._results_filter_summary = summary or ''
        self._update_results_context()

    def _update_results_context(self):
        """Show the current result's category, the Filters button and "Back to
        results" -- only for entries that carry a composition category. Any other
        list (every other caller, or a row load_by_shelfmark appended) shows
        nothing new."""
        if getattr(self, 'lbl_res_category', None) is None:
            return
        try:
            cat = (self.all_results[self.current_result_idx] or {}).get('category')
        except (IndexError, TypeError, AttributeError):
            cat = None
        summary = getattr(self, '_results_filter_summary', '')
        if not isinstance(cat, dict):
            # Not a composition result -- e.g. a joined fragment load_by_shelfmark
            # appended. The filters did not select it, so neither the filters nor
            # "Back to results" describes it.
            self.lbl_res_category.setText('')
            self.lbl_res_category.setVisible(False)
            self.lbl_res_count.setToolTip('')
            self.btn_res_filters.setToolTip('')
            self.btn_res_filters.setVisible(False)
            self.btn_back_to_results.setVisible(False)
            return
        label = cat.get('label') or ''
        sub = cat.get('subgroup')
        if sub:
            label = f"{label} — {sub}"
        self.lbl_res_category.setText(label)
        self.lbl_res_category.setVisible(bool(label))
        self.lbl_res_count.setToolTip(label)
        # The summary is often a long sentence; the button keeps it one click away
        # instead of spending a row on it.
        self.btn_res_filters.setToolTip(summary)
        self.btn_res_filters.setVisible(bool(summary))
        self.btn_back_to_results.setVisible(True)

    def _back_to_results(self):
        """Bring the main window forward, on the results list."""
        host = self._app
        if host is None:
            return
        # The user may have changed tabs while this non-modal viewer stayed open;
        # the strip's filters belong to the Composition results, so go there.
        # _set_active_tab is the programmatic switch (no tab-activation telemetry).
        tab = getattr(host, 'composition_tab', None)
        if tab is not None and hasattr(host, '_set_active_tab'):
            try:
                host._set_active_tab(tab)
            except RuntimeError:
                pass
        try:
            if host.isMinimized():
                host.showNormal()
            host.raise_()
            host.activateWindow()
        except RuntimeError:
            pass

    def navigate_results(self, direction):
        new_idx = self.current_result_idx + direction
        if self.through is not None and self.through.goes_on(new_idx):
            if edit_mode.leave_viewer(self):
                self.through.turn(direction)
        elif 0 <= new_idx < len(self.all_results) and edit_mode.leave_viewer(self):
            self.current_result_idx = new_idx
            self.load_result_by_index(new_idx)

    def _result_manuscript_key(self, idx):
        """Which manuscript result `idx` belongs to.

        The sys_id parsed from the header, which is what every other part of
        this dialog treats as manuscript identity. Falls back to the
        display id and then the shelfmark so a header the parser cannot
        place still groups with its own siblings; last of all to the index
        itself, so unparseable rows count as separate manuscripts rather
        than collapsing into one enormous fake one.
        """
        try:
            res = self.all_results[idx]
        except (IndexError, TypeError, KeyError):
            return None
        display = res.get('display', {}) or {}
        sid = None
        try:
            sid = self.meta_mgr.parse_full_id_components(
                res.get('raw_header', '') or '').get('sys_id')
        except Exception:                                    # noqa: BLE001
            sid = None
        return sid or display.get('id') or display.get('shelfmark') or f'#{idx}'

    def _manuscript_keys(self):
        """One manuscript key per result, computed once per list length.

        Recomputed wholesale rather than appended to: `load_by_shelfmark`
        grows the list, and a cache that only ever grew would keep stale
        keys for rows a caller had replaced.
        """
        cache = self.__dict__.setdefault('_ms_key_cache', [])
        if len(cache) != len(self.all_results):
            cache[:] = [self._result_manuscript_key(i)
                        for i in range(len(self.all_results))]
        return cache

    def _next_manuscript_index(self, direction):
        """Index of the NEAREST result, that way, in a different manuscript.

        Nearest in BOTH directions -- exactly where pressing Prev/Next
        Result repeatedly would land, minus the pages in between. Going
        back therefore reaches the LAST page of the previous manuscript,
        not its first: skipping past a manuscript to its top would pass
        over results the reader has not seen.
        """
        keys = self._manuscript_keys()
        idx = self.current_result_idx
        if not keys or not (0 <= idx < len(keys)):
            return None
        step = 1 if direction > 0 else -1
        current = keys[idx]
        j = idx + step
        while 0 <= j < len(keys) and keys[j] == current:
            j += step
        if not (0 <= j < len(keys)):
            return None
        return j

    def navigate_manuscript_results(self, direction):
        target = self._next_manuscript_index(direction)
        if target is None or not edit_mode.leave_viewer(self):
            return
        self.current_result_idx = target
        self.load_result_by_index(target)

    def _update_manuscript_nav(self):
        """Show the manuscript buttons only where they do something Next
        Result does not -- i.e. when some manuscript holds more than one
        result, which is the ordinary shape of a composition search and not
        of a one-row-per-page list. Two buttons that merely duplicate the
        two beside them are worse than no buttons."""
        keys = self._manuscript_keys()
        distinct = set(keys)
        useful = len(distinct) > 1 and len(keys) > len(distinct)
        self.btn_res_prev_ms.setVisible(useful)
        self.btn_res_next_ms.setVisible(useful)
        if not useful:
            return
        self.btn_res_prev_ms.setEnabled(
            self._next_manuscript_index(-1) is not None)
        self.btn_res_next_ms.setEnabled(
            self._next_manuscript_index(1) is not None)

    def open_full_transcription(self):
        parent = self._app
        if parent and hasattr(parent, "open_result_in_browse"):
            parent.open_result_in_browse(
                self.data,
                shelfmark=self.lbl_shelf.text(),
                title=self.lbl_title.text(),
                fl_id=self.current_fl_id,
            )
            self.close()

    def search_for_parallels(self):
        parent = self._app
        if parent and hasattr(parent, "send_result_to_composition"):
            # Trim title to first 6 words and append ... if longer
            full_title = self.lbl_title.text() or ""
            words = full_title.split()
            if len(words) > 6:
                short_title = " ".join(words[:6]) + "..."
            else:
                short_title = full_title

            parent.send_result_to_composition(
                self.data,
                source_text=self._rd_text_for_parallels(),
                title=short_title,
            )
            self.close()

    def _rd_text_for_parallels(self):
        """The page as the viewer shows it: the version chosen in its chooser (an FGP or PGP
        edition, a correction, a reader's version), else the automatic transcription; a
        translation sends the page's own text (shared/edition_target.py::parallels_text). While
        editing, the text in the editor, whatever the chooser showed before."""
        from shared.edition_target import parallels_text
        if getattr(self, '_rd_edit_mode', False):
            return parallels_text(self.current_page_text, self.text_ms.toPlainText())
        combo = getattr(self, 'rd_version_combo', None)
        data = combo.currentData() if combo is not None else None
        shown = None
        if isinstance(data, dict) and data.get('source') not in (None, 'original'):
            shown = (data.get('content') or data.get('corrected_text')
                     or self.text_ms.toPlainText())
        return parallels_text(self.current_page_text, shown, data if isinstance(data, dict) else None)

    def add_current_to_list(self):
        """Add the current manuscript to a list."""
        parent = self._app
        if not parent or not hasattr(parent, 'lists_mgr') or not parent.lists_mgr:
            return

        # Get system ID from current result
        sys_id = None
        if self.data:
            display = self.data.get('display', {})
            sys_id = display.get('id')

        if sys_id:
            fl_id = parent._normalize_fl_id(self.current_fl_id)
            img = self.current_p_num
            parent.show_add_to_list_menu(
                [{'sys_id': sys_id, 'fl_id': fl_id, 'img': img}],
                source=tr("from browse"),
                anchor_widget=self.btn_add_to_list
            )
            # Also add to recently viewed
            parent.lists_mgr.add_to_recent(sys_id, fl_id=fl_id, img=img)
            self._update_add_to_list_button()

    def _add_to_puzzle(self):
        """Add current result to puzzle canvas (mirrors _browse_add_to_puzzle logic)."""
        parent = self._app
        if not parent or not hasattr(parent, 'add_to_puzzle'):
            return
        sys_id = self.current_sys_id
        if not sys_id:
            return
        shelfmark = self._shown_shelfmark()
        # Get fl_id from the viewer's image list (same approach as _browse_add_to_puzzle).
        # Only use fl_id when on NLI images — external sources (Cambridge, Oxford, etc.)
        # need the async PuzzleMetaLoaderThread path which carries image_url.
        fl_id = None
        folio_label = '1r'
        if hasattr(self, 'ms_viewer') and self.ms_viewer:
            if self.ms_viewer.active_list is self.ms_viewer.images_nli:
                if self.ms_viewer.current_idx < len(self.ms_viewer.active_list):
                    current_img = self.ms_viewer.active_list[self.ms_viewer.current_idx]
                    fl_id = current_img.get('fl_id', '')
                    folio_label = current_img.get('label', '1r')
        parent.add_to_puzzle(sys_id, shelfmark, folio_label, fl_id)
        self.close()

    def _open_join_workbench(self):
        """Entry point: open/re-anchor the Join Workbench with the live page state.
        Builds the anchor from self.data (the live result dict) + the live current_* page attrs
        (self.current_result does NOT exist - use self.data)."""
        res = dict(self.data) if getattr(self, "data", None) else {}
        # overlay the live page sys_id / page so the anchor matches what the scholar is viewing
        sid = getattr(self, "current_sys_id", None)
        if sid:
            res["display"] = dict(res.get("display") or {})
            res["display"]["id"] = sid
            res["display"]["shelfmark"] = self._shown_shelfmark()
            pnum = getattr(self, "current_p_num", None)   # REAL attr (result_dialog.py:68) - NOT p_num
            if pnum:
                res["display"]["img"] = pnum
        # carry the live page text + uid so the workbench has the current folio's transcription/uid
        txt = getattr(self, "current_page_text", None)
        if txt:
            res["full_text"] = txt
        uid = getattr(self, "current_page_uid", None)
        if uid:
            res["uid"] = uid
        app = getattr(self, "_app", None) or self.parent()
        if app is not None and hasattr(app, "open_joins_workbench"):
            app.open_joins_workbench(res)
        self.close()   # ResultDialog closes after launching the workbench

    def _shown_shelfmark(self):
        """The name of the manuscript on screen, for Find joins, Add to puzzle and Visual
        Similarity: the search result's own while its manuscript is shown (a file of My Library
        has no other), else the catalogue's. Paging runs on into the next manuscript while the
        result stays the one opened, and its row then carries the new number (_rd_align_data_with_page)."""
        sid = self.current_sys_id
        on_result = sid and sid == getattr(self, '_rd_result_sid', None)
        if on_result and 0 <= self.current_result_idx < len(self.all_results or []):
            result = self.all_results[self.current_result_idx]
            own = (result.get('display') or {}).get('shelfmark') or result.get('shelfmark') or result.get('call_number')
            if own:
                return own
        return shelfmark_of(self.meta_mgr, sid)

    def _sync_lookalikes_button(self):
        """"Visual Similarity (N)" follows the manuscript: called wherever current_sys_id is set. So does the
        box of a list gone through."""
        self.btn_rd_lookalikes.show_for(self.current_sys_id)
        if self.through is not None:
            self.through.another_shown()

    def _rd_search_visual_similarity(self):
        """The "Visual Similarity (N)" button (btn_rd_lookalikes): open the Joins Lab on the
        manuscript shown, with its Visual Similarity toggle on, and close the viewer as Find
        joins does."""
        sys_id = self.current_sys_id
        if not sys_id:
            return
        res = {"display": {"id": sys_id, "shelfmark": self._shown_shelfmark(), "library_code": "", "title": ""}}
        pnum = getattr(self, "current_p_num", None)
        if pnum:
            res["display"]["img"] = pnum
        txt = getattr(self, "current_page_text", None)
        if txt:
            res["full_text"] = txt
        uid = getattr(self, "current_page_uid", None)
        if uid:
            res["uid"] = uid
        app = getattr(self, "_app", None) or self.parent()
        if app is not None and hasattr(app, "open_joins_workbench"):
            app.open_joins_workbench(res, source="visual")
        self.close()

    def _update_add_to_list_button(self):
        parent = self._app
        if not parent or not hasattr(parent, 'lists_mgr') or not parent.lists_mgr:
            return
        if not self.current_sys_id:
            return
        in_list = parent._is_item_in_non_recent_list(
            self.current_sys_id,
            img=self.current_p_num,
            fl_id=parent._normalize_fl_id(self.current_fl_id),
        )
        show_list_state(self.btn_add_to_list, in_list)
        if hasattr(self, 'btn_compact_add_list'):
            show_list_state(self.btn_compact_add_list, in_list)

    def add_comment(self):
        """Comment or ask, on the image that is open."""
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return
        comment_or_ask(parent, place_of(parent, self.current_sys_id, self.current_p_num, self.current_volume_ie,
                                        self.lbl_shelf.text()), self)

    def view_corrections(self):
        """View corrections for current document."""
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return
        dialog = CorrectionsViewerDialog(
            self, parent.corrections_client,
            document_id=self.current_sys_id,
            shelfmark=self.lbl_shelf.text(),
            on_view_result=lambda s: parent._open_document_result_dialog(shelfmark=s) if hasattr(parent, '_open_document_result_dialog') else None,
            on_browse=lambda s: parent._browse_document_by_shelfmark(s) if hasattr(parent, '_browse_document_by_shelfmark') else None
        )
        dialog.exec()

    def view_comments(self):
        """View comments for current document."""
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return
        dialog = CommentsViewerDialog(
            self, parent.corrections_client,
            document_id=self.current_sys_id,
            shelfmark=self.lbl_shelf.text()
        )
        dialog.exec()

    def _rd_view_joins(self):
        """View joined fragments for current document."""
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return

        shelfmark = self.lbl_shelf.text()
        if not shelfmark:
            return

        def navigate_to_shelfmark(target_shelfmark):
            """Navigate to a shelfmark within the same results dialog."""
            # Note: JoinsDialog already closes itself before calling this callback
            # Load the document in the same ResultDialog
            self.load_by_shelfmark(target_shelfmark)

        dialog = JoinsDialog(
            self, parent.corrections_client,
            document_id=self.current_sys_id,
            shelfmark=shelfmark,
            on_browse=navigate_to_shelfmark,
            shelf_model=getattr(parent, 'shelf_model', None),
            joins_mgr=getattr(parent, 'joins_mgr', None),
            shelf_completer=getattr(parent, 'shelf_completer', None),
            lists_mgr=getattr(parent, 'lists_mgr', None),
            meta_mgr=getattr(parent, 'meta_mgr', None)
        )
        dialog.exec()

    def _rd_update_joins_menu(self):
        """Update the joins dropdown menu with connected fragments."""
        self.rd_joins_menu.clear()
        parent = self._app

        # Use document_id (sys_id) for lookup - this is the reliable key
        document_id = self.current_sys_id
        display_shelfmark = self.lbl_shelf.text()  # For display purposes only

        if not document_id:
            action = self.rd_joins_menu.addAction(tr("No document ID"))
            action.setEnabled(False)
            return

        # Get joins from JoinsManager using document_id (offline-first)
        connected = None
        plain_shelfmark = display_shelfmark.split(' | ')[-1] if ' | ' in display_shelfmark else display_shelfmark

        if parent and hasattr(parent, 'joins_mgr') and parent.joins_mgr:
            # Debug: show what's in the indexes
            joins_mgr = parent.joins_mgr
            by_doc_id = joins_mgr.data.get('by_document_id', {})
            by_normalized = joins_mgr.data.get('by_normalized', {})
            total_joins = len(joins_mgr.data.get('joins', {}))
            logger.debug("ResultDialog joins: total_joins=%s, by_document_id=%s, by_normalized=%s", total_joins, len(by_doc_id), len(by_normalized))
            logger.debug("Looking for doc_id='%s', plain_shelfmark='%s'", document_id, plain_shelfmark)

            # First try document_id lookup
            if document_id in by_doc_id:
                logger.debug("Found in by_document_id with join_ids: %s", by_doc_id[document_id])
            connected = joins_mgr.get_connected_fragments_by_id(document_id)

            # If no results by document_id, try shelfmark
            if not connected or connected.get('total_fragments', 0) <= 1:
                normalized = joins_mgr._normalize_shelfmark(plain_shelfmark)
                logger.debug("Not found by doc_id, trying normalized shelfmark: '%s'", normalized)
                if normalized in by_normalized:
                    logger.debug("Found in by_normalized with join_ids: %s", by_normalized[normalized])
                connected = joins_mgr.get_connected_fragments(plain_shelfmark)

            logger.debug("Final connected result: fragments=%s", connected.get('fragments', []) if connected else 'None')

        if not connected or connected.get('total_fragments', 0) <= 1:
            # Check PGP multi-fragment joins as fallback
            try:
                from shared.document_service import get_document_for_fragment, get_fragments_for_document
                pgp_doc = get_document_for_fragment(self.current_sys_id)
                if pgp_doc:
                    pgp_frags = get_fragments_for_document(pgp_doc.get('pgpid'))
                    if pgp_frags and len(pgp_frags) > 1:
                        theme.set_marked(self.btn_joins, True)
                        if hasattr(self, 'btn_compact_joins'):
                            theme.set_marked(self.btn_compact_joins, True)
                        header_action = self.rd_joins_menu.addAction(
                            tr("{} connected fragments").format(len(pgp_frags)) + " [PGP]"
                        )
                        header_action.setEnabled(False)
                        self.rd_joins_menu.addSeparator()
                        for frag in pgp_frags:
                            frag_sid = frag.get('sys_id', '')
                            frag_shelf = frag.get('shelfmark', frag_sid)
                            if frag_sid == self.current_sys_id:
                                continue
                            action = self.rd_joins_menu.addAction(f"[PGP] {frag_shelf}")
                            action.triggered.connect(lambda checked, sh=frag_shelf: self._rd_navigate_to_joined_fragment(sh))
                        return
            except Exception as e:
                logger.debug("PGP joins RD dropdown fallback error: %s", e)

            action = self.rd_joins_menu.addAction(tr("No joined fragments"))
            action.setEnabled(False)
            theme.set_marked(self.btn_joins, False)
            if hasattr(self, 'btn_compact_joins'):
                theme.set_marked(self.btn_compact_joins, False)
            return

        # Has joins - update button style
        theme.set_marked(self.btn_joins, True)
        if hasattr(self, 'btn_compact_joins'):
            theme.set_marked(self.btn_compact_joins, True)

        header_action = self.rd_joins_menu.addAction(
            tr("{} connected fragments").format(connected.get('total_fragments', 0))
        )
        header_action.setEnabled(False)
        self.rd_joins_menu.addSeparator()

        fragments_list = connected.get('fragments', []) if connected else []
        joins_list = connected.get('joins', []) if connected else []
        fragment_details = connected.get('fragment_details', []) if connected else []

        # Extract plain shelfmark for comparison
        plain_shelfmark = display_shelfmark.split(' | ')[-1] if ' | ' in display_shelfmark else display_shelfmark

        # Build set of directly connected fragments
        direct_fragments = set()
        for join in joins_list:
            frag_a = join.get('fragment_a', '') if isinstance(join, dict) else getattr(join, 'fragment_a', '')
            frag_b = join.get('fragment_b', '') if isinstance(join, dict) else getattr(join, 'fragment_b', '')
            if frag_a.upper() == plain_shelfmark.upper():
                direct_fragments.add(frag_b.upper())
            elif frag_b.upper() == plain_shelfmark.upper():
                direct_fragments.add(frag_a.upper())

        # Build map of shelfmark -> document_id from fragment_details for title lookup
        shelfmark_to_docid = {}
        for fd in fragment_details:
            shelf = fd.get('shelfmark', '') if isinstance(fd, dict) else getattr(fd, 'shelfmark', '')
            doc_id = fd.get('document_id') if isinstance(fd, dict) else getattr(fd, 'document_id', None)
            if shelf and doc_id:
                shelfmark_to_docid[shelf.upper()] = doc_id

        logger.debug("_rd_update_joins_menu: doc_id='%s', plain_shelfmark='%s', direct=%s", document_id, plain_shelfmark, direct_fragments)
        for frag in fragments_list:
            # Compare with plain shelfmark (joins store plain shelfmarks)
            is_current = frag.upper() == plain_shelfmark.upper()
            is_direct = frag.upper() in direct_fragments

            # Get title for display
            title_preview = ""
            frag_doc_id = shelfmark_to_docid.get(frag.upper())

            # Fallback: use parent's _shelf_to_sys map from csv_bank
            if not frag_doc_id and parent and hasattr(parent, '_shelf_to_sys') and parent._shelf_to_sys:
                norm = parent._normalize_shelfmark(frag) if hasattr(parent, '_normalize_shelfmark') else None
                if norm:
                    frag_doc_id = parent._shelf_to_sys.get(norm)

            if frag_doc_id and parent and hasattr(parent, 'meta_mgr') and parent.meta_mgr:
                try:
                    _, title = parent.meta_mgr.get_meta_for_id(frag_doc_id)
                    if title:
                        words = title.split()[:4]
                        title_preview = ' '.join(words)
                        if len(title.split()) > 4:
                            title_preview += "..."
                except (KeyError, AttributeError, IndexError):
                    pass

            if is_current:
                label = f"• {frag}"
                if title_preview:
                    label += f" - {title_preview}"
                label += f" ({tr('current')})"
                action = self.rd_joins_menu.addAction(label)
                action.setEnabled(False)
            else:
                label = f"→ {frag}"
                if title_preview:
                    label += f" - {title_preview}"
                if is_direct:
                    label += f" ({tr('direct')})"
                action = self.rd_joins_menu.addAction(label)
                action.setData(frag)
                action.triggered.connect(lambda checked, f=frag: self._rd_navigate_to_joined_fragment(f))

        self.rd_joins_menu.addSeparator()
        view_all = self.rd_joins_menu.addAction(tr("View all joins..."))
        view_all.triggered.connect(self._rd_view_joins)

    def _rd_on_joins_menu_show(self):
        """Called when joins menu is about to show - trigger sync and update."""
        parent = self._app
        # Trigger a background sync to get latest joins from server
        if parent and hasattr(parent, 'joins_mgr') and parent.joins_mgr:
            import threading
            def sync_and_update():
                parent.joins_mgr.sync_with_server()
            threading.Thread(target=sync_and_update, daemon=True).start()
        # Update menu with current data
        self._rd_update_joins_menu()

    def _rd_navigate_to_joined_fragment(self, shelfmark: str):
        """Navigate to a joined fragment within the same results dialog."""
        # Load the document in the same ResultDialog instead of switching to browse tab
        self.load_by_shelfmark(shelfmark)

    def _rd_load_versions(self):
        """Load versions for current document page."""
        parent = self._app

        # Seed BEFORE the early return below. This used to sit after it, so an
        # app with no corrections_client left `_rd_versions_cache` empty and a
        # later switch back to "V0.8" fell through to the plain
        # `_rd_original_text` (260903).
        original_text = self.text_ms.toPlainText()
        self._rd_original_text = original_text
        # 260902 (debug/oxford-fgp-image-mismatch.md sub-issue B): the
        # version cache's 'original' entry is what actually gets redisplayed
        # when the user switches back to "V0.8" -- _rd_load_version_content's
        # cache-hit branch fires for {'source': 'original'} because this key
        # is always seeded here. Seed it with the *...*-marked text load_page
        # captured just before _htmlify consumed the markers, not with
        # original_text (toPlainText() strips the highlight), so the switch
        # keeps the search-hit highlighted. Falls back to original_text when
        # load_page hasn't run yet (defensive; should not happen in practice).
        original_marked_text = getattr(self, '_rd_original_marked_text', None)
        self._rd_versions_cache = {
            'original': original_marked_text if original_marked_text is not None else original_text
        }

        if not parent or not hasattr(parent, 'corrections_client'):
            return

        doc_id = self.current_sys_id
        page_num = self.current_p_num or 1
        client = parent.corrections_client

        # Force fresh server availability check (500ms timeout) to prevent UI freeze
        if not client.is_server_available(force_check=True):
            # Server is down - skip API calls, hide version-related UI
            self.btn_view_comments.setVisible(False)
            return

        # Check for comments
        try:
            comments = client.get_comments_for_document(doc_id, page_size=1, ie_id=getattr(self, 'current_volume_ie', None))
            if comments and len(comments) > 0:
                self.btn_view_comments.setVisible(True)
            else:
                self.btn_view_comments.setVisible(False)
        except Exception:
            self.btn_view_comments.setVisible(False)  # Feature check failed; hide button

        # Fetch versions and corrections using shared method
        self._rd_refresh_versions(select_latest=True)

    def _rd_forget_versions(self, uid=None):
        """Another page (*uid*) or result: the chooser has its automatic transcriptions alone until
        its own versions arrive."""
        data = getattr(self, 'data', None) or {}
        readings_view.set_result_page(self.rd_version_combo, uid, getattr(self, '_rd_reading_row', None) or data,
                                      data.get('highlight_pattern'))
        self._rd_cached_corrections, self._rd_versions_cache = [], {}
        edit_mode.only_v08(self.rd_version_combo)

    def _rd_change_version(self, index):
        """Handle version change in ResultDialog."""
        version_data = self.rd_version_combo.currentData()
        if version_data and edit_mode.leave_viewer(self):
            edit_mode.choose(self.rd_version_combo, version_data)    # a save on the way names the draft
            self._rd_load_version_content(self.rd_version_combo.currentData())

    def _rd_refresh_versions(self, select_latest=False):
        """Refresh version list. If select_latest=True, select and load the latest version."""
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return

        doc_id = self.current_sys_id
        page_num = self.current_p_num or 1
        client = parent.corrections_client

        # Quick server availability check (500ms timeout) to prevent UI freeze
        if not client.is_server_available():
            # Server is down - skip API calls
            return

        # Remember current selection
        current_data = self.rd_version_combo.currentData()

        # Reset version combo
        self.rd_version_combo.blockSignals(True)
        self.rd_version_combo.clear()
        readings_view.add_automatic(self.rd_version_combo)
        edit_mode.choose(self.rd_version_combo)

        new_user_idx = -1  # Track user's own correction/version
        users_with_versions = set()  # Track users who have versions (to avoid duplicate corrections)

        try:
            versions_data = client.get_page_versions(doc_id, page_num)
            all_versions = versions_data.get('all_versions', [])
            logger.debug("_rd_refresh_versions: doc_id=%s, page=%s, versions=%s", doc_id, page_num, len(all_versions))
            for v in all_versions:
                logger.debug("version: source=%s, user=%s, id=%s", v.get('source'), v.get('user_name'), v.get('id'))

            # Filter to only latest version per user (use user_name as key for consistent deduplication)
            user_versions = [v for v in all_versions if v.get('source') == 'user']
            latest_by_user = {}
            for ver in user_versions:
                # Use user_name as key for deduplication (more reliable than user_id which may vary)
                user_key = ver.get('user_name', 'unknown')
                if user_key not in latest_by_user:
                    latest_by_user[user_key] = ver
                else:
                    existing = latest_by_user[user_key]
                    # Keep the one with the later created_at date
                    if ver.get('created_at', '') > existing.get('created_at', ''):
                        latest_by_user[user_key] = ver

            logger.debug("After dedup: %s unique users from %s versions", len(latest_by_user), len(user_versions))

            # Add V0.7 if available
            for ver in all_versions:
                if ver.get('source') == 'V0.7':
                    ver_id = ver.get('id')
                    is_default = ver.get('is_current_default', False)
                    label = shown_source_name('V0.7')
                    if is_default:
                        label += f" ({tr('Default')})"
                    self.rd_version_combo.addItem(label, {
                        "source": "V0.7", "version_id": ver_id, "is_default": is_default
                    })

            # Add unique user versions (latest per user)
            for ver in latest_by_user.values():
                ver_id = ver.get('id')
                user_name = ver.get('user_name') or 'User'
                created_at = ver.get('created_at', '')[:10] if ver.get('created_at') else ''
                is_default = ver.get('is_current_default', False)

                label = f"{tr('by')} {user_name}"
                if created_at:
                    label += f" ({created_at})"
                if is_default:
                    label += " ✓"

                self.rd_version_combo.addItem(label, {
                    "source": "user", "version_id": ver_id, "user_name": user_name, "is_default": is_default
                })

                # Check if this is the current user's version (by username or full name)
                is_current_user = False
                if client.current_user:
                    if user_name == client.current_user.username:
                        is_current_user = True
                    elif client.current_user.full_name and user_name == client.current_user.full_name:
                        is_current_user = True

                if is_current_user:
                    new_user_idx = self.rd_version_combo.count() - 1
                    # Also add the username to tracked set (for matching with corrections)
                    if client.current_user.username:
                        users_with_versions.add(client.current_user.username)

                # Track users who already have versions (to avoid duplicates with corrections)
                users_with_versions.add(user_name)

        except Exception as e:
            logger.debug("Error refreshing versions: %s", e)

        # Also fetch corrections from corrections API (separate from versions)
        # Only add corrections for users who don't already have a version entry
        try:
            corrections = client.get_corrections_for_document(doc_id, include_drafts=True, ie_id=getattr(self, 'current_volume_ie', None))
            # Filter corrections by page number
            page_corrections = [c for c in corrections if c.page_number == page_num or c.page_number is None]
            logger.debug("_rd_refresh_versions: corrections=%s, page_corrections=%s", len(corrections), len(page_corrections))
            for c in corrections:
                logger.debug("corr id=%s, status=%s, author=%s, page=%s", c.id, c.status, c.author_username, c.page_number)

            # Group by author (by account id: most accounts have no username), keep latest per author
            corrections_by_user = {}
            for corr in page_corrections:
                user_key = correction_author_key(corr)
                if user_key not in corrections_by_user:
                    corrections_by_user[user_key] = corr
                else:
                    existing = corrections_by_user[user_key]
                    if (corr.created_at or '') > (existing.created_at or ''):
                        corrections_by_user[user_key] = corr

            # Determine user permissions for viewing corrections
            is_reviewer_or_admin = client.current_user and client.current_user.role in ('reviewer', 'editor', 'admin')

            for corr in corrections_by_user.values():
                user_name = corr.author_username or 'User'
                status = corr.status

                # Skip if user already has a version entry (avoid duplicates)
                if corr.author_username and corr.author_username in users_with_versions:
                    logger.debug("correction: user=%s SKIPPED (has version)", user_name)
                    continue

                # Filter based on status and user permissions:
                # - Authors can see their own corrections (any status)
                # - Reviewers/admins can see all corrections
                # - Regular users can only see approved corrections from others
                own = is_own_correction(corr, client.current_user)

                if status == 'rejected':
                    # Rejected corrections: only visible to author or admin
                    if not own and not is_reviewer_or_admin:
                        logger.debug("correction: user=%s SKIPPED (rejected, not authorized)", user_name)
                        continue
                elif status in ('draft', 'pending'):
                    # Draft/Pending: only visible to author or reviewer/admin
                    if not own and not is_reviewer_or_admin:
                        logger.debug("correction: user=%s SKIPPED (%s, not authorized)", user_name, status)
                        continue

                created_at = corr.created_at[:10] if corr.created_at else ''

                # Status indicators and label
                if status == 'draft':
                    # For drafts, just show "Draft" without username
                    label = tr('Draft')
                elif status == 'pending':
                    label = f"{tr('Pending')} - {user_name}"
                elif status == 'approved':      # its word, as the others: a closed chooser reads its text
                    label = f"{tr('Approved')} - {user_name}"
                    if created_at:
                        label += f" ({created_at})"
                elif status == 'rejected':
                    label = f"{tr('Rejected')} - {user_name}"
                else:
                    label = f"{tr('by')} {user_name}"
                    if created_at:
                        label += f" ({created_at})"

                logger.debug("correction: user=%s, status=%s, id=%s", user_name, status, corr.id)

                self.rd_version_combo.addItem(status_icon(status, fallback=False), label, {
                    "source": "correction",
                    "correction_id": corr.id,
                    "user_name": user_name,
                    "status": status,
                    "corrected_text": corr.corrected_text
                })
                describe_version(self.rd_version_combo, self.rd_version_combo.count() - 1)

                # Check if this is the current user's correction
                if own:
                    new_user_idx = self.rd_version_combo.count() - 1

        except Exception as e:
            logger.debug("Error fetching corrections: %s", e)

        # Cache corrections/versions for re-appending after PGP combo rebuild, each with its
        # icon: a correction's status is its icon, no longer its label's emoji.
        self._rd_cached_corrections = []
        for i in range(self.rd_version_combo.count()):
            item_data = self.rd_version_combo.itemData(i)
            if item_data and item_data.get('source') not in ('original', 'header', READING_SOURCE, None):
                self._rd_cached_corrections.append(
                    (self.rd_version_combo.itemIcon(i), self.rd_version_combo.itemText(i), item_data))

        # Enable combo if we have versions/corrections
        if self.rd_version_combo.count() > 1:
            self.rd_version_combo.setEnabled(True)

            if select_latest:
                # Select and load the latest (last) version as default
                latest_idx = self.rd_version_combo.count() - 1
                self.rd_version_combo.setCurrentIndex(latest_idx)
                self.rd_version_combo.blockSignals(False)
                data = self.rd_version_combo.itemData(latest_idx)
                if data and data.get('source') != 'original':
                    self._rd_load_version_content(data)
                return
            elif new_user_idx >= 0:
                # Select user's own version/correction if just saved
                self.rd_version_combo.setCurrentIndex(new_user_idx)
        else:
            self.rd_version_combo.setEnabled(False)

        self.rd_version_combo.blockSignals(False)

    def _rd_load_version_content(self, version_data):
        """Load and display version content."""
        source = version_data.get('source')
        version_id = version_data.get('version_id')
        correction_id = version_data.get('correction_id')
        source_id = version_data.get('source_id')

        # Build cache key. FGP renders like PGP but namespaced (fgp_/pgp_) so the
        # shared integer source_id never collides across the two sidecars.
        if source in ('pgp_edition', 'pgp_translation', 'fgp_edition', 'fgp_translation'):
            prefix = 'fgp' if source.startswith('fgp') else 'pgp'
            cache_key = f"{prefix}_{source_id}" if source_id else source
        else:
            cache_key = f"{source}_{version_id or correction_id}" if (version_id or correction_id) else source

        if cache_key in self._rd_versions_cache:
            content = self._rd_versions_cache[cache_key]
            if source in ('pgp_translation', 'fgp_translation'):
                language = version_data.get('language', '')
                is_rtl = language != 'English'
                self._rd_display_pgp_text(content, is_rtl=is_rtl)
            elif source in ('pgp_edition', 'fgp_edition'):
                self._rd_display_pgp_text(content, is_rtl=True)
            else:
                self._rd_display_text(content)
            return

        if source == "original":
            # Restore RTL direction for V0.8 text
            self.text_ms.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
            # 260902 (sub-issue B): defensive symmetry with the cache-hit
            # branch above -- prefer the *...*-marked text over the plain
            # _rd_original_text so a highlight isn't lost here either, on
            # the rare path where this branch (rather than the cache-hit
            # branch) ends up handling the switch back to "V0.8".
            marked = getattr(self, '_rd_original_marked_text', None)
            if marked is not None:
                self._rd_display_text(marked)
            elif hasattr(self, '_rd_original_text'):
                self._rd_display_text(self._rd_original_text)
        elif source in ("pgp_edition", "fgp_edition", READING_SOURCE):
            prefix = 'fgp' if source == 'fgp_edition' else 'pgp'
            # Edition content is stored directly in version_data
            content = version_data.get('content', '')
            if content:
                if source_id:
                    self._rd_versions_cache[f"{prefix}_{source_id}"] = content
                self._rd_display_pgp_text(content, is_rtl=True)
        elif source in ("pgp_translation", "fgp_translation"):
            prefix = 'fgp' if source == 'fgp_translation' else 'pgp'
            # Translation content is stored directly in version_data
            content = version_data.get('content', '')
            language = version_data.get('language', '')
            if content:
                if source_id:
                    self._rd_versions_cache[f"{prefix}_{source_id}"] = content
                # English translations are LTR, everything else RTL
                is_rtl = language != 'English'
                self._rd_display_pgp_text(content, is_rtl=is_rtl)
        elif source == "correction":
            # Correction text is included directly in version_data
            # Restore RTL for corrections (Hebrew text)
            self.text_ms.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
            content = version_data.get('corrected_text', '')
            if content:
                self._rd_versions_cache[cache_key] = content
                self._rd_display_text(content)
        elif version_id:
            parent = self._app
            if parent and hasattr(parent, 'corrections_client'):
                # Restore RTL for user versions (Hebrew text)
                self.text_ms.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
                # Quick server availability check (500ms timeout) to prevent UI freeze
                if not parent.corrections_client.is_server_available():
                    return
                try:
                    ver_data = parent.corrections_client.get_version_content(version_id)
                    content = ver_data.get('content', '')
                    if content:
                        self._rd_versions_cache[cache_key] = content
                        self._rd_display_text(content)
                except Exception as e:
                    logger.debug("Error loading version: %s", e)

    #: What makes a result row a scholarly-transcription hit grouped by page: a copy that
    #: follows another folio drops them.
    _EDITION_ROW_KEYS = ('edition', 'members', 'sources', 'edition_match', 'page_identified',
                         'group_key', 'edition_uid', 'reading')

    def _rd_align_data_with_page(self, page_data):
        """Keep the dialog's row aligned with the folio shown -- its header, uid, text and
        manuscript, which the actions read (Browse, lists, Composition). A hit in a scholarly
        transcription keeps the edition's identity while its own folio shows (editions plan
        section 3.4); once navigation leaves that folio the dialog follows the folio shown on a
        copy, so the results table's row keeps the edition's identity, and coming back to the
        folio puts the row back."""
        if self.data is None:
            return
        target = getattr(self, '_rd_edition_target', None)
        row = getattr(self, '_rd_edition_row', None)
        if target is not None and row is not None and target.owns(self._rd_page_key()):
            # The hit's own folio (again): the edition's identity, as the chooser shows it.
            self.data = row
            return
        # The same for a page with a second automatic transcription (shared/new_readings.py).
        row = getattr(self, '_rd_reading_row', None)
        if row is not None and page_data.get('uid') == row.get('uid'):
            self.data = row
            return
        if self.data.get('edition') or self.data is row:
            self.data = {k: v for k, v in self.data.items() if k not in self._EDITION_ROW_KEYS}
            self.data['display'] = dict(self.data.get('display') or {})
            if self.data['display'].get('source') == READING_SOURCE:
                self.data['display']['source'] = 'V0.8'
        self.data['raw_header'] = page_data.get('full_header', self.data.get('raw_header', ''))
        # The page the row was found on, before the row follows another (_page_hit).
        self.data.setdefault('hit_page_uid', self.data.get('uid'))
        self.data['uid'] = page_data.get('uid', self.data.get('uid'))
        self.data['full_text'] = page_data.get('text', self.data.get('full_text', ''))
        display_block = self.data.get('display', {})
        display_block['id'] = self.current_sys_id
        self.data['display'] = display_block

    def _rd_page_key(self):
        """The folio shown (sys_id, volume, page): what a scholarly-transcription hit claims."""
        return (getattr(self, 'current_sys_id', None), getattr(self, 'current_volume_ie', None),
                getattr(self, 'current_p_num', None))

    def _rd_show_edition_notice(self, target):
        """Tell the reader, once, that a scholarly-transcription hit's edition has changed since
        the search, or that its page could not be identified (desktop/edition_view.py)."""
        message = target.notice() if target is not None else None
        if not message:
            return
        anchor = getattr(self, 'rd_version_combo', None) or self
        QToolTip.showText(anchor.mapToGlobal(anchor.rect().bottomLeft()), tr(message), anchor)

    def _mark_search_hits(self, text):
        """Re-derive the `*...*` search-hit markers from `highlight_pattern`.

        260903. Every re-render of the manuscript pane goes through here, so
        the highlight can no longer be lost by whichever text snapshot happened
        to win. Before this, keeping the highlight depended on a *marked* copy
        having been captured earlier and still being reachable, and several
        branches did not satisfy that -- most visibly
        `_rd_load_version_content`'s `original` fallback, which renders the
        deliberately-plain `_rd_original_text` whenever the versions cache was
        never seeded (`_rd_load_versions` returns before seeding when the app
        has no `corrections_client`, and `load_page` can return before setting
        `_rd_original_marked_text` at all).

        A no-op when the text is already marked, when the result carries no
        pattern (opened from Browse rather than a search), or when the pattern
        does not match this text -- so it is safe on PGP/FGP editions and on
        translations in another language.

        "Already marked" is decided by text_has_pattern_markers, not by the
        presence of an asterisk: an edition carrying a literal one of its own
        would otherwise be taken for marked text and never highlighted.
        """
        pattern_str = (getattr(self, 'data', None) or {}).get('highlight_pattern')
        reading = readings_view.marked(getattr(self, 'rd_version_combo', None), text)
        if reading is not None:
            return reading
        # The page's own marked copy (load_page): its marks include the result's spans, which
        # re-marking from the pattern alone would erase -- a hit that runs on to the next page.
        if not text or text == getattr(self, '_rd_original_marked_text', None):
            return text
        if text_has_pattern_markers(text, pattern_str):
            return text
        return mark_pattern_hits(text, pattern_str)

    def _rd_display_text(self, text):
        """Display text in the manuscript viewer; an empty text empties it."""
        if text is not None:
            shown, text = text, self._mark_search_hits(text)
            # Route through gutter helper (source_text = raw `text`)
            apply_line_numbered_text(
                self.text_ms, self._htmlify(text), source_text=text, is_html=True,
            )
            word_places.show_viewer_text(self, shown)
            # V0.8 or a correction: not a Genuzot transcription, so no legend "?".
            sync_marks_legend_button(getattr(self, 'btn_rd_marks_legend', None), None)
            # Another version in the pane: its hit in sight, as load_page does for the page.
            snippet, crossing = _page_hit(self)
            scroll_to_first_match(self.text_ms, (getattr(self, 'data', None) or {}).get('highlight_pattern'),
                                  snippet, crossing)

    def _rd_display_pgp_text(self, text, is_rtl=True):
        """Display PGP edition/translation text with proper directionality."""
        if not text:
            return
        direction = 'rtl' if is_rtl else 'ltr'
        layout_dir = Qt.LayoutDirection.RightToLeft if is_rtl else Qt.LayoutDirection.LeftToRight
        self.text_ms.setLayoutDirection(layout_dir)
        # The search picks the source that CONTAINS the searched phrase, and then
        # this path rendered it with no highlighting whatsoever. Mark it the
        # same way V0.8 is marked (no-op when the phrase isn't in this edition).
        # The edition a scholarly-transcription hit opened on: its match itself, mapped
        # from the search's span (desktop/edition_view.py).
        target = getattr(self, '_rd_edition_target', None)
        exact = (target.marked(text, self.rd_version_combo.currentData(), self._rd_page_key())
                 if target and hasattr(self, 'rd_version_combo') else None)
        exact_at = exact_hit_at(text, exact) if exact is not None else None
        shown, text = text, exact if exact is not None else self._mark_search_hits(text)
        # Escaped, as _htmlify does: editions carry `<...>` marks that setHtml
        # would drop with their contents.
        html_text = text_lines_to_html(text)
        # Bold asterisks ONLY where they can be search markers: this dialog
        # was opened from a search iff the result carries a pattern. Outside
        # one, an edition's own `*note*` is source text, and converting it
        # would delete the stars and show the word as a red hit nobody
        # searched for. The Browse twin is
        # GenizahGUI._browse_markers_are_ours, which documents the residue.
        # The exact mark of a scholarly-transcription hit is a search marker too, with or
        # without a pattern on the row.
        if '*' in text and (exact is not None or (getattr(self, 'data', None) or {}).get('highlight_pattern')):
            html_text = markers_to_bold_html(html_text)
        # Route through gutter helper (source_text = raw `text`)
        apply_line_numbered_text(
            self.text_ms,
            f"<div dir='{direction}'>{html_text}</div>",
            source_text=text,
            is_html=True,
        )
        word_places.show_viewer_text(self, shown)
        self._refresh_find_highlights()
        # The chooser's current item is what is on screen (every caller selects
        # it first), so it decides the legend "?".
        sync_marks_legend_button(getattr(self, 'btn_rd_marks_legend', None),
                                 getattr(self, 'rd_version_combo', None))
        # The edition the search's source policy chose replaces the page's text after it was
        # scrolled: its hit in sight again -- the exact mark of a scholarly-transcription hit,
        # else what _mark_search_hits marked (scroll_to_first_match: the first hit drawn).
        snippet, crossing = _page_hit(self)
        scroll_to_first_match(self.text_ms, (getattr(self, 'data', None) or {}).get('highlight_pattern'),
                              snippet, crossing, exact=exact_at)

    def _on_rd_pgp_loaded(self, sys_id, sources, pgp_doc):
        """Handle PGP sources loaded from background thread."""
        # Stale-request guard: user may have navigated to a different result
        if sys_id != self.current_sys_id:
            return

        # Store PGP data
        self._rd_pgp_sources = sources
        self._rd_pgp_doc = pgp_doc
        self._update_rd_pgp_button(pgp_doc)

        # Handle PGP extended info display:
        # Case 1: Enriched data already built HTML -> append PGP section
        # Case 2: Enriched data ran but had nothing (early return) -> build PGP-only
        # Case 3: Enriched data hasn't arrived yet -> PGP included when it runs
        if pgp_doc:
            if getattr(self, '_rd_enriched_data_loaded', False):
                self._rd_update_extended_info_with_pgp()
            elif explicitly_hidden(self.btn_ext_info):
                parent_win = self._app
                if parent_win and hasattr(parent_win, '_build_pgp_extended_info_html'):
                    pal = self.txt_extended_info.palette()
                    tc = pal.color(QPalette.ColorRole.Text).name()
                    bc = pal.color(QPalette.ColorRole.Base).name()
                    ph = parent_win._build_pgp_extended_info_html(pgp_doc, palette=pal, sys_id=getattr(self, 'current_sys_id', None))
                    if ph:
                        h = f"<div style='font-family:Arial; color:{tc}; background-color:{bc};'>{ph}</div>"
                        self.txt_extended_info.setHtml(h)
                        self.btn_ext_info.setVisible(True)
                        if hasattr(self, 'btn_compact_ext_info'):
                            self.btn_compact_ext_info.setVisible(True)

        if not sources:
            return

        parent = self._app
        if not parent:
            return

        # Populate combo with PGP items (clears and rebuilds: PGP Editions > Translations > V0.8).
        # Pass THIS dialog's context (sys_id + V0.8 text) so the coverage
        # check uses the dialog's manuscript, not the Browse tab's.
        editing = getattr(self, '_rd_edit_mode', False)
        reading_shown = readings_view.on_screen(self.rd_version_combo)     # not the page's V0.8
        has_pgp = parent._populate_pgp_combo(
            self.rd_version_combo, sources, pgp_doc,
            htr_text=self._rd_original_text if editing or reading_shown else self.text_ms.toPlainText(),
            sys_id=self.current_sys_id)

        if has_pgp:
            # Re-add cached corrections/versions after V0.8
            edit_mode.add_own(self.rd_version_combo, getattr(self, '_rd_cached_corrections', []))
            if editing:                    # what is being edited stays on screen, and named
                edit_mode.choose(self.rd_version_combo, self.text_ms.edited_version)
                self.rd_version_combo.setEnabled(True)
                return

            # Store original V0.8 text (always refresh from current display)
            current_text = self.text_ms.toPlainText()
            if current_text and not reading_shown:
                self._rd_original_text = current_text

            # Auto-select first PGP edition and display it (dialog's own context).
            # must_contain: the search-hit phrase for THIS page
            # — None on a page with no search-hit markers (e.g. reached via
            # manuscript nav rather than a matched search).
            # A hit in a scholarly transcription opens on that edition (its folio only);
            # otherwise, or when it is stale, the default choice.
            target = getattr(self, '_rd_edition_target', None)
            edition_data = (target.choose(self.rd_version_combo, self._rd_page_key(), self.searcher)
                            if target else None)
            self._rd_show_edition_notice(target)
            if edition_data is None:
                edition_data = parent._auto_select_pgp_edition(
                    self.rd_version_combo, sources=sources,
                    htr_text=getattr(self, '_rd_original_text', None) or self.text_ms.toPlainText(),
                    sys_id=self.current_sys_id,
                    must_contain=getattr(self, '_rd_search_match_text', None))
            if edition_data:
                content = edition_data.get('content', '')
                if content:
                    from desktop.edition_view import display_is_rtl
                    # An edition is always RTL; a translation a hit opened on (target.choose,
                    # above) is LTR when it is English (translations plan).
                    self._rd_display_pgp_text(
                        content, is_rtl=display_is_rtl(edition_data.get('source'), edition_data.get('language')))

            self.rd_version_combo.setEnabled(True)

    def _on_rd_pgp_error(self, sys_id, error_msg):
        """Handle PGP source fetch error -- silently fall back to existing behavior."""
        logger.debug("PGP fetch error for %s: %s", sys_id, error_msg)
        # Stale-request guard, matching _on_rd_pgp_loaded above.
        if sys_id == self.current_sys_id:
            self._update_rd_pgp_button(None)

    def _rd_update_extended_info_with_pgp(self):
        """Rebuild extended info HTML after PGP data arrives late.

        Called when PGP data arrives after on_enriched_data_loaded() already built
        the extended info. Now simply rebuilds via _rd_build_extended_html which
        includes the PGP section since _rd_pgp_doc is set.
        """
        rd_meta = getattr(self, '_rd_enrichment_meta', None)
        if not rd_meta:
            return
        oxford_part_id = rd_meta.get('_part_id')
        part_meta = rd_meta.get('_part_meta')
        html = self._rd_build_extended_html(rd_meta, oxford_part_id, part_meta)
        if html:
            self.txt_extended_info.setHtml(html)
            self.btn_ext_info.setVisible(True)
            if hasattr(self, 'btn_compact_ext_info'):
                self.btn_compact_ext_info.setVisible(True)

    def _rd_build_extended_html(self, meta, oxford_part_id=None, part_meta=None):
        """Build the full extended info HTML for ResultDialog.

        Returns the complete HTML string, or None if there's nothing to display.
        Called by on_enriched_data_loaded() and _rd_refresh_extended_info().
        """
        marc = meta.get('marc', {})
        external_meta = meta.get('external_meta', {})
        has_pgp = bool(getattr(self, '_rd_pgp_doc', None))
        if not marc and not meta.get('physical_desc') and not part_meta and not external_meta and not has_pgp:
            return None

        palette = self.txt_extended_info.palette()
        text_color = palette.color(QPalette.ColorRole.Text).name()
        base_color = palette.color(QPalette.ColorRole.Base).name()
        part_bg = QColor(base_color).lighter(115).name()

        # Check show_translations for on-demand translate badges
        from genizah_core import load_app_config as _lac
        _show_trans = _lac().get('show_translations', False)
        _ft_cache = {}
        if _show_trans:
            from desktop.gui_threads import _field_translation_cache
            _ft_cache = _field_translation_cache
            # Pre-populate cache with Oxford pre-computed translations for part fields
            if part_meta:
                try:
                    _ox_svc = _get_title_svc()
                    if _ox_svc and _ox_svc.oxford_available():
                        _ox_texts = [part_meta.get(f, '').strip() for f in ('title', 'contents') if part_meta.get(f, '').strip()]
                        if _ox_texts:
                            _ox_batch = _ox_svc.get_oxford_translations_batch(_ox_texts)
                            for _ox_eng, _ox_heb in _ox_batch.items():
                                if _ox_eng == part_meta.get('title', '').strip():
                                    _ft_cache.setdefault('rd_part_title', _ox_heb)
                                if _ox_eng == part_meta.get('contents', '').strip():
                                    _ft_cache.setdefault('rd_part_contents', _ox_heb)
                except Exception:
                    pass  # Translation lookup failed; continue without translation
        import html as _html_mod
        _tbadge = 'color: #0369a1; font-size: 11px; text-decoration: none; background: #e0f2fe; padding: 1px 4px; border-radius: 3px;'

        _ui_lang = CURRENT_LANG  # 'he' or 'en'

        def _trans_or_badge(field_key, text, label, min_len=10):
            """Return text with translate badge or cached translation."""
            if not _show_trans or not text or len(text.strip()) < min_len:
                return text
            is_he_orig = _is_hebrew_text(text)
            # Skip if text is already in the UI language (nothing to translate)
            if is_he_orig and _ui_lang == 'he':
                return text
            if not is_he_orig and _ui_lang == 'en':
                return text
            cached = _ft_cache.get(field_key)
            if cached == '__translating__':
                _loading_style = 'color: #6b7280; font-size: 11px; font-style: italic;'
                return (
                    f"{_html_mod.escape(text)} "
                    f"<span style='{_loading_style}'>{tr('Translating...')}</span>"
                )
            if cached:
                parent = self._app
                _toggle = getattr(parent, '_trans_toggle_state', {}) if parent else {}
                showing_orig = _toggle.get(field_key, False)
                show_text = text if showing_orig else cached
                badge_label = tr('Original') if not showing_orig else tr('Translated')
                if is_he_orig:
                    _dir = 'rtl' if showing_orig else 'ltr'
                else:
                    _dir = 'ltr' if showing_orig else 'rtl'
                return (
                    f"<span dir='{_dir}'>{_html_mod.escape(show_text)}</span> "
                    f"<a href='toggle-trans:{field_key}:{_html_mod.escape(text)}' style='{_tbadge}'>{badge_label}</a>"
                )
            return (
                f"{_html_mod.escape(text)} "
                f"<a href='translate-field:{field_key}' style='{_tbadge}'>{tr('Translate')}</a>"
            )

        kti_html = ""
        date_val = marc.get('date')
        if date_val:
            # Pre-populate cache with direct Hebrew date conversion (avoids Dicta errors)
            if _show_trans and 'rd_date' not in _ft_cache and _is_hebrew_text(date_val):
                _direct = _translate_hebrew_date(date_val)
                if _direct:
                    _ft_cache['rd_date'] = _direct
            kti_html += f"<p><b>{tr('Date')}:</b> {_trans_or_badge('rd_date', date_val, tr('Date'), min_len=3)}</p>"

        dims = marc.get('dimensions'); phys = meta.get('physical_desc')
        if dims or phys:
            phys_text = f"{phys or ''} {dims or ''}".strip()
            kti_html += f"<p><b>{tr('Physical Description')}:</b> {_trans_or_badge('rd_phys_desc', phys_text, tr('Physical Description'))}</p>"

        eng_title = marc.get('english_title')
        if eng_title:
            kti_html += f"<p><b>{tr('English Title')}:</b> {_trans_or_badge('rd_eng_title', eng_title, tr('English Title'))}</p>"

        subjects = marc.get('subjects', [])
        if subjects:
            subjects_text = '; '.join(subjects)
            kti_html += f"<p><b>{tr('Subjects')}:</b> {_trans_or_badge('rd_subjects', subjects_text, tr('Subjects'))}</p>"

        notes = marc.get('notes', [])
        if notes:
            notes_combined = '\n'.join(notes)
            notes_result = _trans_or_badge('rd_notes', notes_combined, tr('Notes'))
            # If badge was applied to combined text, render as single block with line breaks
            if notes_result != notes_combined:
                kti_html += f"<p><b>{tr('Notes')}:</b></p>{notes_result.replace(chr(10), '<br/>')}"
            else:
                kti_html += f"<p><b>{tr('Notes')}:</b><ul>"
                for n in notes:
                    kti_html += f"<li>{_html_mod.escape(n)}</li>"
                kti_html += "</ul></p>"

        people = marc.get('people', [])
        if people:
            people_text = '; '.join(people)
            kti_html += f"<p><b>{tr('People')}:</b> {_trans_or_badge('rd_people', people_text, tr('People'))}</p>"

        external_html = ""
        if part_meta:
            part_display = self.meta_mgr.codico_mgr.get_part_display_name(oxford_part_id)
            external_html += (
                f"<div style='background-color: {part_bg}; color:{text_color}; padding: 10px; "
                "margin-bottom: 10px; border-left: 3px solid #3498db; text-align: left;' dir='ltr'>"
            )
            external_html += f"<p><b>{tr('Codicological Part')}:</b> {part_display}</p>"

            folio_range = part_meta.get('folio_range', [])
            if len(folio_range) == 2:
                if folio_range[0] == folio_range[1]:
                    external_html += f"<p><b>{tr('Folio')}:</b> {folio_range[0]}</p>"
                else:
                    external_html += f"<p><b>{tr('Folio Range')}:</b> {folio_range[0]} - {folio_range[1]}</p>"

            part_title = part_meta.get('title', '')
            if part_title:
                external_html += f"<p><b>{tr('Oxford Title')}:</b> {_trans_or_badge('rd_part_title', part_title, tr('Oxford Title'))}</p>"

            part_contents = part_meta.get('contents', '')
            if part_contents:
                external_html += f"<p><b>{tr('Contents')}:</b> {_trans_or_badge('rd_part_contents', part_contents, tr('Contents'))}</p>"

            external_html += "</div>"

        if external_meta:
            external_html += f"<div style='margin-bottom: 10px; text-align: left;' dir='ltr'><ul>"
            for k, v in external_meta.items():
                ext_key = f"rd_ext_{k}"
                external_html += f"<li><b>{tr(k)}:</b> {_trans_or_badge(ext_key, v, k)}</li>"
            external_html += "</ul></div>"

        is_rtl = self.layoutDirection() == Qt.LayoutDirection.RightToLeft
        dir_attr = "rtl" if is_rtl else "ltr"
        header_align = "right" if is_rtl else "left"
        kti_header = tr("Ktiv Info")
        if oxford_part_id:
            external_header = tr("Oxford Info")
        else:
            external_header = tr("Cambridge Info")

        html = f"<div style='font-family:Arial; color:{text_color}; background-color:{base_color};'>"
        if external_html:
            if is_rtl:
                first_title, first_html = kti_header, kti_html
                second_title, second_html = external_header, external_html
            else:
                first_title, first_html = external_header, external_html
                second_title, second_html = kti_header, kti_html

            html += (
                f"<table style='width:100%; border-collapse:collapse;' dir='{dir_attr}'>"
                f"<tr>"
                f"<th style='text-align:{header_align}; padding:4px; border-bottom:1px solid #ccc;'>{first_title}</th>"
                f"<th style='text-align:{header_align}; padding:4px; border-bottom:1px solid #ccc;'>{second_title}</th>"
                f"</tr>"
                f"<tr>"
                f"<td style='vertical-align:top; padding:6px;'>{first_html}</td>"
                f"<td style='vertical-align:top; padding:6px;'>{second_html}</td>"
                f"</tr></table>"
            )
        else:
            html += kti_html

        # Append FJMS catalog section
        parent = self._app
        if parent and hasattr(parent, '_build_fjms_catalog_html'):
            fjms_catalog = parent._build_fjms_catalog_html(self.current_sys_id, text_color)
            if fjms_catalog:
                html += fjms_catalog

        # Append PGP metadata section if available
        pgp_doc = getattr(self, '_rd_pgp_doc', None)
        if pgp_doc:
            if parent and hasattr(parent, '_build_pgp_extended_info_html'):
                pgp_html = parent._build_pgp_extended_info_html(pgp_doc, palette=palette, sys_id=getattr(self, 'current_sys_id', None))
                if pgp_html:
                    html += pgp_html

        html += "</div>"
        return html

    def _rd_refresh_extended_info(self):
        """Rebuild ResultDialog extended info with current toggle state."""
        rd_meta = getattr(self, '_rd_enrichment_meta', None)
        if not rd_meta:
            return
        scrollbar = self.txt_extended_info.verticalScrollBar()
        scroll_pos = scrollbar.value() if scrollbar else 0

        oxford_part_id = rd_meta.get('_part_id')
        part_meta = rd_meta.get('_part_meta')
        html = self._rd_build_extended_html(rd_meta, oxford_part_id, part_meta)
        if html:
            self.txt_extended_info.setHtml(html)
        if scrollbar:
            scrollbar.setValue(scroll_pos)

    def _rd_toggle_edit_mode(self):
        """Toggle edit mode in ResultDialog."""
        if getattr(self, '_rd_edit_mode', False):
            # Exit Edit gives back the text as it was (it left the edited text on screen,
            # unsaved, while a separate Cancel gave it back). First, as in Browse: leaving asks
            # for no account, or a sign-out while editing left the window stuck in edit mode.
            edit_mode.leave_viewer(self)
            return
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return
        if not signed_in(self, parent.corrections_client, tr("Please login to edit.")):
            return

        # Enter edit mode - reset draft tracking
        self._rd_edit_mode = True
        self._rd_draft_correction_id = None
        self._rd_original_edit_text = self.text_ms.toPlainText()
        edit_mode.begin(self.text_ms, self._rd_exit_edit_mode, self.rd_version_combo.currentData())
        self.text_ms.setReadOnly(False)
        # Use palette-aware colors for dark mode support
        palette = self.palette()
        is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
        if is_dark:
            edit_bg = "#3d3522"  # Dark yellowish for dark mode
        else:
            edit_bg = "#fffacd"  # Light lemon for light mode
        self.text_ms.setStyleSheet(f"background-color: {edit_bg}; border: 2px solid #f39c12;")
        # Show edit action buttons
        self.btn_rd_save_draft.setVisible(True)
        self.btn_rd_submit.setVisible(True)
        self.rd_edit_status.setVisible(True)
        # As in Browse: the way out, in red, since leaving drops what was not saved.
        self.btn_rd_edit.setText(without_icon(tr("❌ Exit Edit")))
        # What a click does now (shortened to its icon, the tooltip is its name too)
        self.btn_rd_edit.setToolTip(without_icon(tr("❌ Exit Edit")))
        set_icon(self.btn_rd_edit, "close", emoji="\u274C")
        theme.set_role(self.btn_rd_edit, theme.DANGER_ROLE)
        self.text_ms.textChanged.connect(self._rd_on_text_changed)

    def _rd_exit_edit_mode(self):
        """Leave edit mode, the text left as it is: after a submit, or when another is drawn."""
        edit_mode.end(self.text_ms)
        self._rd_edit_mode = False
        self._rd_draft_correction_id = None
        try:
            self.text_ms.textChanged.disconnect(self._rd_on_text_changed)
        except (RuntimeError, AttributeError):
            pass
        self.text_ms.setReadOnly(True)
        self.text_ms.setStyleSheet("")
        # Hide edit action buttons
        self.btn_rd_save_draft.setVisible(False)
        self.btn_rd_submit.setVisible(False)
        self.rd_edit_status.setVisible(False)
        self.rd_edit_status.setText("")
        self.btn_rd_edit.setText(without_icon(tr("✏️ Edit")))
        self.btn_rd_edit.setToolTip(tr("Enable edit mode to make corrections"))
        set_icon(self.btn_rd_edit, "edit")
        theme.clear_role(self.btn_rd_edit)
        self._rd_offer_edit(getattr(self, '_rd_edit_offered', True))   # off again on a My Library result

    def _rd_offer_edit(self, offered):
        """Edit only where a correction can be made (not on a My Library result). While editing,
        Exit Edit stays enabled whatever the result: with no Cancel beside it, it is the one way
        out."""
        self._rd_edit_offered = offered
        self.btn_rd_edit.setEnabled(offered or getattr(self, '_rd_edit_mode', False))

    def _rd_on_text_changed(self):
        """Handle text changes in edit mode."""
        current = self.text_ms.toPlainText()
        has_changes = current != getattr(self, '_rd_original_edit_text', '')
        draft_id = getattr(self, '_rd_draft_correction_id', None)
        self.btn_rd_save_draft.setEnabled(has_changes)
        # Enable submit if has changes OR has saved draft
        self.btn_rd_submit.setEnabled(has_changes or draft_id is not None)

        # Get palette-aware background color
        palette = self.palette()
        is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
        edit_bg = "#3d3522" if is_dark else "#fffacd"

        if has_changes:
            self.rd_edit_status.setText(tr("Modified"))
            self.rd_edit_status.setStyleSheet("color: #e67e22;")
            # Orange border for unsaved changes
            self.text_ms.setStyleSheet(f"background-color: {edit_bg}; border: 2px solid #f39c12;")
        elif draft_id:
            self.rd_edit_status.setText(f"✓ {tr('Saved')}")
            self.rd_edit_status.setStyleSheet("color: #27ae60; font-weight: bold;")
            # Green border for saved draft
            self.text_ms.setStyleSheet(f"background-color: {edit_bg}; border: 2px solid #27ae60;")
        else:
            self.rd_edit_status.setText("")
            # Orange border (default edit mode)
            self.text_ms.setStyleSheet(f"background-color: {edit_bg}; border: 2px solid #f39c12;")

    def _rd_cancel_edit(self):
        """Exit Edit: the text as it was when Edit was pressed, or the draft saved since."""
        if not edit_mode.give_back(self.text_ms):
            self._rd_display_text(self._rd_original_edit_text)
        # The chooser still holds the item of what is given back: it decides the legend "?".
        sync_marks_legend_button(getattr(self, 'btn_rd_marks_legend', None),
                                 getattr(self, 'rd_version_combo', None))
        self._rd_exit_edit_mode()

    def _rd_save_correction(self, submit=False):
        """Save correction from ResultDialog."""
        parent = self._app
        if not parent or not hasattr(parent, 'corrections_client'):
            return
        if not signed_in(self, parent.corrections_client, tr("Please login to edit.")):
            return

        new_text = self.text_ms.toPlainText()
        original = getattr(self, '_rd_original_edit_text', new_text)

        # Check if there are changes OR if we have a saved draft to submit
        draft_correction_id = getattr(self, '_rd_draft_correction_id', None)
        has_changes = new_text != original

        if not has_changes and not draft_correction_id:
            if submit:
                QMessageBox.information(self, tr("No Changes"), tr("No changes were made to the text."))
            return

        notes = None
        if submit:
            notes, ok = QInputDialog.getMultiLineText(
                self, tr("Correction Notes"),
                tr("Please provide a brief explanation for your correction (optional):"), ""
            )
            if not ok:
                return
            notes = notes if notes else None

        try:
            # If submitting an existing draft, try submit_correction API first
            if submit and draft_correction_id:
                success, message = parent.corrections_client.submit_correction(draft_correction_id, notes)
                if success or 'approved' in message.lower():
                    # Success, or already approved (which means it succeeded earlier)
                    QMessageBox.information(self, tr("Correction Submitted"),
                        tr("Your correction has been submitted for review. Thank you for your contribution!"))
                    self._rd_exit_edit_mode()
                    self._rd_original_edit_text = new_text
                    self._rd_draft_correction_id = None
                    # Refresh versions to show the submitted correction
                    edit_mode.refreshed(self.rd_version_combo, self._rd_refresh_versions)
                else:
                    # Submit failed, try creating a new pending correction instead
                    correction, create_msg = parent.corrections_client.create_correction(
                        document_id=self.current_sys_id,
                        original_text=original if original else new_text,
                        corrected_text=new_text,
                        correction_type="text_correction",
                        page_number=self.current_p_num,
                        notes=notes,
                        shelfmark=self.lbl_shelf.text(),
                        system_id=self.current_sys_id,
                        status='pending',
                        ie_id=getattr(self, 'current_volume_ie', None)
                    )
                    if correction:
                        QMessageBox.information(self, tr("Correction Submitted"),
                            tr("Your correction has been submitted for review. Thank you for your contribution!"))
                        self._rd_exit_edit_mode()
                        self._rd_original_edit_text = new_text
                        self._rd_draft_correction_id = None
                        edit_mode.refreshed(self.rd_version_combo, self._rd_refresh_versions)
                    else:
                        QMessageBox.warning(self, tr("Error"), f"{tr('Failed to submit correction')}: {create_msg}")
            else:
                # Create new correction (draft or direct submit)
                correction, message = parent.corrections_client.create_correction(
                    document_id=self.current_sys_id,
                    original_text=original if original else new_text,
                    corrected_text=new_text,
                    correction_type="text_correction",
                    page_number=self.current_p_num,
                    notes=notes,
                    shelfmark=self.lbl_shelf.text(),
                    system_id=self.current_sys_id,
                    status='pending' if submit else 'draft',
                    save_as_draft=not submit,  # Don't auto-submit when saving as draft
                    ie_id=getattr(self, 'current_volume_ie', None)
                )
                if correction:
                    if submit:
                        QMessageBox.information(self, tr("Correction Submitted"),
                            tr("Your correction has been submitted for review. Thank you for your contribution!"))
                        self._rd_exit_edit_mode()
                        self._rd_original_edit_text = new_text
                        self._rd_draft_correction_id = None
                        # Refresh versions to show the submitted correction
                        edit_mode.refreshed(self.rd_version_combo, self._rd_refresh_versions)
                    else:
                        self.rd_edit_status.setText(f"✓ {tr('Saved')}")
                        self.rd_edit_status.setStyleSheet("color: #27ae60; font-weight: bold;")
                        self._rd_draft_correction_id = correction.id  # Store draft ID for later submit
                        self._rd_original_edit_text = new_text  # Update original to mark as saved
                        # Update border to green (saved)
                        palette = self.palette()
                        is_dark = palette.color(QPalette.ColorRole.Window).lightness() < 128
                        edit_bg = "#3d3522" if is_dark else "#fffacd"
                        self.text_ms.setStyleSheet(f"background-color: {edit_bg}; border: 2px solid #27ae60;")
                        # Keep submit button enabled after saving draft
                        self.btn_rd_submit.setEnabled(True)
                        self.btn_rd_save_draft.setEnabled(False)  # Disable save since no changes
                        # Refresh versions to show the draft: Exit Edit gives it back now
                        edit_mode.refreshed(self.rd_version_combo, self._rd_refresh_versions)
                        edit_mode.saved(self.text_ms, self.rd_version_combo.currentData())
                else:
                    QMessageBox.warning(self, tr("Error"), f"{tr('Failed to save correction')}: {message}")
        except Exception as e:
            QMessageBox.warning(self, tr("Error"), f"{tr('Failed to save correction')}: {str(e)}")

    def _refresh_find_highlights(self):
        apply_find_highlight(self.text_ms, self.find_ms_input.text().strip())

    def _scroll_to_first_highlight(self, text_browser, pattern_str, page_hit=(None, False)):
        """Scroll text_browser to the hit *page_hit* places -- (snippet, crossing) of the
        result's own page (_page_hit) -- else its first drawn hit, else the first match of
        pattern_str (desktop/widgets::scroll_to_first_match)."""
        scroll_to_first_match(text_browser, pattern_str, *page_hit)



    def _show_catalogue_found(self, data):
        """The lower pane for a catalogue search's row: where the search found the manuscript.
        True for such a row: the pane is drawn now from a kept answer, or hidden until the lookup,
        run off the GUI thread, one at a time (desktop/catalog_search.py::FoundLookupQueue),
        answers. False for any other row, which keeps the pane's other use."""
        from desktop.catalog_search import FoundLookupQueue, cached_found, found_lookup
        lookup = found_lookup(data)
        self._rd_found_lookup = lookup
        if lookup is None:
            return False
        answer = cached_found(lookup)
        if answer is not None:
            self._fill_found_pane(answer)
            return True
        self.src_widget.setVisible(False)
        self.text_src.clear()
        if getattr(self, '_rd_found_queue', None) is None:
            self._rd_found_queue = FoundLookupQueue(self._on_found_answered)
        self._rd_found_queue.request(lookup)
        return True

    def _on_found_answered(self, lookup, answer):
        """A lookup answered (and kept): drawn if its result is still the one shown."""
        if getattr(self, '_workers_torn_down', False) or lookup != getattr(self, '_rd_found_lookup', None):
            return
        self._fill_found_pane(answer)

    def _fill_found_pane(self, answer):
        from desktop.catalog_search import found_html_for
        try:
            found = found_html_for(answer, tr)
        except Exception as exc:  # noqa: BLE001 -- the viewer shows the result without the pane
            logger.warning("result_dialog: catalogue pane failed: %s", exc)
            found = ""
        if not found:
            self.src_widget.setVisible(False)
            self.text_src.clear()
            return
        self.lbl_src_heading.setText("<b>" + tr(FOUND_HEADING) + "</b>")
        self.src_widget.setVisible(True)
        self.text_src.setHtml(found)
        self._give_found_pane_room()
        startup_tips.mark_used('catalog_found')  # its startup tip is no longer needed

    def _give_found_pane_room(self):
        """At least a third of the text column for the catalogue pane: its records are what the
        reader opened the result to see (the composition pane keeps three lines)."""
        sizes = self.ms_text_splitter.sizes()
        total = sum(sizes)
        if total > 0 and len(sizes) == 2 and sizes[1] < total // 3:
            self.ms_text_splitter.setSizes([total - total // 3, total // 3])

    def _source_pane(self, data, pattern_str):
        """(text, pattern) for the composition pane beside the manuscript.

        Three rules, in order.

        WHICH REGEX. Chunk search matched the composition and the page with
        one and the same pattern, so `highlight_pattern` marks both panes. A
        letter-level row's two sides matched DIFFERENT text -- approximate
        matching's whole point -- so it carries a separate query-side
        pattern, and that one wins here when present.

        WHICH TEXT. The whole pasted composition, when there is one, rather
        than the row's own excerpt: the excerpt is a +-60 character window,
        and the pane exists to show the match in its context.

        WHEN TO GIVE THAT UP. The full text is only better while the match
        can be FOUND in it. It cannot be when the winning witness was not
        the text in the box -- a promoted manuscript, or another witness of
        the same work -- and an unmarked wall of text says less than the
        excerpt that shows what actually matched. Guarded on the query-side
        pattern, which nothing but a letter-level row sets, so chunk search
        keeps its existing behaviour exactly.
        """
        src_pattern_str = data.get('source_highlight_pattern') or pattern_str
        source_text = ""
        if 'source_ctx' in data:
            parent = self._app
            if parent and hasattr(parent, "comp_text_area"):
                source_text = _pcv.clean_text(parent.comp_text_area.toPlainText()).strip()
            if not source_text:
                source_text = data.get('source_ctx', '')
        source_text = self._apply_source_highlights(source_text, src_pattern_str)
        if (data.get('source_highlight_pattern')
                and source_text and '*' not in source_text
                and data.get('source_ctx')):
            source_text = data.get('source_ctx', '')
        return source_text, src_pattern_str

    def _apply_source_highlights(self, text, pattern_str):
        if not text:
            return ""
        if pattern_str and '*' not in text:
            try:
                flags = re.IGNORECASE
                if '\\n' in pattern_str or pattern_str.startswith('^') or '^\\' in pattern_str:
                    flags |= re.MULTILINE
                regex = re.compile(pattern_str, flags)
                text = regex.sub(r'*\g<0>*', text)
            except re.error as _re_exc:
                logger.debug("result_dialog: invalid highlight regex %r: %s", pattern_str, _re_exc)
        return text

    def open_pgp_link(self):
        """Open the current manuscript's Princeton Geniza Project page."""
        if getattr(self, '_rd_pgp_url', None):
            QDesktopServices.openUrl(QUrl(self._rd_pgp_url))

    def _update_rd_pgp_button(self, pgp_doc):
        """Show the PGP buttons only while a PGP url is actually known.

        pgp_url is nullable TEXT in the sidecar, so 'this manuscript is in
        PGP' does not guarantee 'this manuscript has a PGP url' -- the
        buttons follow the url, not the document.
        """
        url = (pgp_doc or {}).get('pgp_url') or None
        self._rd_pgp_url = url
        for _attr in ('btn_rd_pgp', 'btn_compact_pgp'):
            _btn = getattr(self, _attr, None)
            if _btn is not None:
                _btn.setVisible(bool(url))

    def _rd_open_local_file(self):
        """Launch the LOCAL source file in the OS default app.

        v7.16: delegates to ``desktop.file_actions.open_local_file``, which gates
        on the shared ``_SUPPORTED_EXTENSIONS`` single source of truth (the prior
        inline ``{'.docx', '.pdf', '.txt'}`` literal wrongly refused the
        ``.html`` / ``.xlsx`` / ``.csv`` files My Library now indexes).
        """
        from desktop.file_actions import open_local_file
        open_local_file(getattr(self, '_rd_local_filepath', None))

    def _rd_open_file_location(self):
        """v7.16: reveal the current LOCAL file in the OS file manager."""
        from desktop.file_actions import reveal_local_file
        reveal_local_file(getattr(self, '_rd_local_filepath', None))

    def _htmlify(self, text):
        """Convert plain LOCAL file text to safe HTML for QTextBrowser.

        HTML-escape raw file content BEFORE
        applying newline→<br> and *...*→<b> substitutions, matching the
        Browse panel pattern in _open_local_browse_page.  Raw `<`, `>`, `&`
        in user files can no longer inject markup into ResultDialog.
        """
        if not text: return ""
        import html as _html_mod
        # 1. Escape raw file content so `<`, `>`, `&` become entities.
        t = _html_mod.escape(text)
        # 2. Convert newlines to <br> (safe — content is already escaped).
        t = t.replace("\n", "<br>")
        # 3. Apply *...*  → <b> highlighting (markers placed by regex before
        #    this call; they are unaffected by step 1 because `*` has no HTML
        #    special meaning and escape() leaves it unchanged).
        t = re.sub(r'\*(.*?)\*', r"<b style='color:red;'>\1</b>", t)
        return f"<div dir='rtl'>{t}</div>"

    def _manual_highlight_spans(self, uid):
        """The result's own spans (its ``page_highlights``) on the page *uid*, for mark_hits."""
        if not uid:
            return []
        return [tuple(ph['span']) for ph in (self.data or {}).get('page_highlights') or []
                if isinstance(ph, dict) and ph.get('uid') == uid
                and isinstance(ph.get('span'), (list, tuple)) and len(ph['span']) == 2]

    # -- Composition Search conditions ------------------------------------------

    def _compound_page_key(self):
        """The identity of the image shown NOW -- not of the entry it was
        opened from: page navigation moves within and across manuscripts."""
        from shared.compound_query import parse_page_key
        header = (getattr(self, 'current_full_header', '')
                  or (self.data or {}).get('raw_header', ''))
        key = parse_page_key(header)
        return f"{key.sys_id}|{key.ie}|{key.p}" if key else ''

    def _pattern_for_current_page(self):
        """The highlight for the image shown. An entry from a search with
        conditions carries the pattern of whichever text matched on each image
        of its manuscript; an image outside that map gets none, so no text is
        ever highlighted where it was not judged. Other entries keep their one
        pattern, as before."""
        data = self.data or {}
        patterns = data.get('compound_page_patterns')
        if patterns is None:
            return data.get('highlight_pattern')
        return patterns.get(self._compound_page_key(), '')

    def _refresh_compound_strip(self):
        lbl = getattr(self, 'lbl_rd_compound', None)
        if lbl is None:
            return
        notes = (self.data or {}).get('compound_page_notes')
        if notes is None:
            lbl.setVisible(False)
            lbl.setText('')
            return
        lbl.setText(notes.get(self._compound_page_key())
                    or tr("This image is not part of the result with conditions."))
        lbl.setVisible(True)

    def load_result_by_index(self, idx):
        data = self.all_results[idx]
        if not data.get('full_text'):
            uid = data.get('uid')
            if uid:
                data['full_text'] = result_text(data) or self.searcher.get_full_text_by_id(uid) or data.get('text', '')
            else:
                # Tag search results: get full text by sys_id from display dict
                sid = data.get('display', {}).get('id', '')
                if sid and self.searcher:
                    pages = self.searcher.get_full_manuscript(sid)
                    data['full_text'] = '\n'.join(p['text'] for p in pages if p.get('text')) if pages else data.get('text', '')
                else:
                    data['full_text'] = data.get('text', '')
        self.data = data
        # A result on a page with a second automatic transcription: the row, unchanged, while its
        # own page shows (_rd_align_data_with_page).
        self._rd_reading_row = data if row_reading(data) and not data.get('edition') else None
        self._rd_forget_versions()
        self.current_page_text = data['full_text']      # until its page is found
        # A hit in a scholarly transcription opens on that edition, its match marked
        # (desktop/edition_view.py); None for any other result.
        from desktop.edition_view import EditionTarget
        self._rd_edition_target = EditionTarget.from_row(data)
        # The row itself, put back whenever the hit's own folio shows again.
        self._rd_edition_row = data if self._rd_edition_target is not None else None

        # Show "Open file" button for LOCAL hits only.
        try:
            from shared.local_sys_id import is_local_sys_id as _is_local
            _src_id = (data.get('display', {}) or {}).get('id', '')
            _is_local_hit = bool(_src_id and _is_local(_src_id) and self._app)
            # Not on the website: the reader's own file.
            _on_web = not (_src_id and _is_local(_src_id))
            for _b in (self.btn_rd_open_web, self.btn_rd_copy_web,
                       self.btn_compact_open_web, self.btn_compact_copy_web):
                _b.setVisible(_on_web)
            if _is_local_hit:
                # Look up filepath from the indexer via parent app helper
                _fp = None
                if hasattr(self._app, '_lookup_local_filepath'):
                    _fp = self._app._lookup_local_filepath(_src_id)
                self._rd_local_filepath = _fp
                self.btn_rd_open_file.setVisible(bool(_fp))
                self.btn_rd_open_file_location.setVisible(bool(_fp))
            else:
                self._rd_local_filepath = None
                self.btn_rd_open_file.setVisible(False)
                self.btn_rd_open_file_location.setVisible(False)
        except Exception:
            self._rd_local_filepath = None
            _is_local_hit = False
            self.btn_rd_open_file.setVisible(False)
            self.btn_rd_open_file_location.setVisible(False)

        # If the newly-shown result is NOT a LOCAL PDF
        # (non-LOCAL, or LOCAL non-PDF), cancel any in-flight render for this dialog's scope
        # and hide the pane. LOCAL PDF results are rendered by load_local_page's trigger; we
        # do NOT request here (avoids duplicate-on-open). cancel (not discard_scope) — the
        # dialog scope is still live and may be re-requested when navigating back to a LOCAL PDF.
        _ctrl = self._pdf_controller()
        _is_local_pdf = bool(_is_local_hit) and _ctrl is not None and _ctrl.is_pdf(getattr(self, '_rd_local_filepath', None))
        if not _is_local_pdf:
            self._cancel_local_pdf_image()

        # v7.15.0 bug fix: LOCAL hits populate the SAME lbl_shelf + lbl_title that
        # Genizah hits use (via apply_metadata), so navigating LOCAL ↔ Genizah cannot
        # leak stale values from the prior result type. Filename → lbl_shelf; the
        # parent/folder path → lbl_title; chunk_locator (e.g. "p. 3") appended to
        # title for page context.
        try:
            if _is_local_hit:
                _display = data.get('display', {}) or {}
                _local_path = (
                    _display.get('shelfmark') or
                    getattr(self, '_rd_local_filepath', None) or
                    ''
                )
                if _local_path:
                    import os as _os
                    _fname = _os.path.basename(_local_path)
                    _dir = _os.path.dirname(_local_path)
                    _folder = _os.path.basename(_dir)
                    _parent = _os.path.basename(_os.path.dirname(_dir))
                    if _parent:
                        _local_title = f"{_parent}/{_folder}"
                    else:
                        _local_title = _folder or ''
                    # Page number lives in the spinbox; do NOT append chunk_locator
                    # to the title (would duplicate the page info).
                    self.lbl_shelf.setText(_fname)
                    self.lbl_shelf.setToolTip(_local_path)
                    _set_label_with_tooltip(self.lbl_title, _local_title)
                    if hasattr(self, 'lbl_compact_shelf'):
                        self.lbl_compact_shelf.setText(_fname)
                else:
                    self.lbl_shelf.setText('')
                    self.lbl_title.setText('')
                    if hasattr(self, 'lbl_compact_shelf'):
                        self.lbl_compact_shelf.setText('')
        except Exception:
            pass

        # Disable Genizah-only community buttons for
        # LOCAL hits.  These actions have no meaning for user-owned LOCAL files
        # (no Friedberg/NLI catalog entries, no community corrections/comments).
        # They are re-enabled when a non-LOCAL result is shown (see else branch).
        try:
            _genizah_only_btns = [
                'btn_img',           # "Go to Ktiv"
                'btn_add_to_puzzle', # Fragment Puzzle
                'btn_comment',       # Comment
                'btn_view_corrections',  # View Corrections
                'btn_joins',         # Joins
            ]
            if _is_local_hit:
                for _bn in _genizah_only_btns:
                    _btn = getattr(self, _bn, None)
                    if _btn is not None:
                        _btn.setEnabled(False)
                if hasattr(self, 'rd_version_combo'):
                    self.rd_version_combo.setEnabled(False)
            else:
                for _bn in _genizah_only_btns:
                    _btn = getattr(self, _bn, None)
                    if _btn is not None:
                        _btn.setEnabled(True)
                # rd_version_combo re-enable is handled by enrichment callback
            self._rd_offer_edit(not _is_local_hit)   # btn_rd_edit, Edit (corrections); Exit Edit stays
        except Exception:
            pass

        # Nav UI Updates
        self.lbl_res_count.setText(tr("Result {} of {}").format(idx + 1, len(self.all_results)))
        self._update_results_context()
        self.btn_res_prev.setEnabled(idx > 0)
        self.btn_res_next.setEnabled(idx < len(self.all_results) - 1)
        self._update_manuscript_nav()
        if self.through is not None:
            self.through.shown(idx)

        # Parse Meta
        ids = self.meta_mgr.parse_full_id_components(data.get('raw_header', ''))
        prev_sys_id = self.current_sys_id
        self.current_sys_id = ids['sys_id']
        if not self.current_sys_id:
            # Fallback for tag search results: get sys_id from display dict
            self.current_sys_id = data.get('display', {}).get('id', '')
        self._rd_result_sid = self.current_sys_id   # the result's own manuscript (_shown_shelfmark)
        self._sync_lookalikes_button()
        self.current_fl_id = ids.get('fl_id')
        self.current_metadata_only = data.get('metadata_only', False)
        try: p = int(ids['p_num'])
        except (ValueError, TypeError, KeyError): p = 1
        # For LOCAL hits, raw_header is empty so ids['p_num']
        # is always None → p stays 1. Use 'img' or 'p_num' from the result
        # dict directly (both hold the page/chunk number for LOCAL hits).
        try:
            from shared.local_sys_id import is_local_sys_id as _is_local
            if _is_local(self.current_sys_id):
                local_p = data.get('img') or data.get('p_num')
                if local_p is not None:
                    p_try = int(local_p)
                    if p_try >= 1:
                        p = p_try
        except Exception:
            pass

        # Extract volume_ie from result header for multi-IE manuscripts
        ie_from_header = ids.get('ie_id')
        if self.current_sys_id != prev_sys_id:
            # New manuscript — reset and re-extract
            self.current_volume_ie = None
        if ie_from_header and self.current_sys_id:
            from genizah_core import get_volumes_for_sys_id
            volumes = get_volumes_for_sys_id(self.current_sys_id)
            if len(volumes) > 1:
                self.current_volume_ie = ie_from_header

        # Add to Recently Viewed
        parent = self._app
        if parent and hasattr(parent, 'lists_mgr') and parent.lists_mgr and self.current_sys_id:
            fl_id = parent._normalize_fl_id(ids.get('fl_id'))
            parent.lists_mgr.add_to_recent(self.current_sys_id, fl_id=fl_id, img=ids.get('p_num'))

        # --- Prepare Text Content ---
        # 1. Manuscript Text (Apply Pattern!)
        ms_raw = data.get('full_text', '') or data.get('text', '')
        pattern_str = data.get('highlight_pattern') # Get regex pattern
        
        if pattern_str:
            try:
                # Apply Regex to clean full-text to verify highlighting on load
                flags = re.IGNORECASE
                if '\\n' in pattern_str or pattern_str.startswith('^') or '^\\' in pattern_str:
                    flags |= re.MULTILINE
                regex = re.compile(pattern_str, flags)
                ms_raw = regex.sub(r'*\g<0>*', ms_raw)
            except re.error as _re_exc:
                logger.debug("result_dialog: invalid highlight regex %r: %s", pattern_str, _re_exc)

        # Route through gutter helper (source_text = raw `ms_raw`)
        apply_line_numbered_text(
            self.text_ms, _pcv.mark_html(self._htmlify(ms_raw), data.get('cue_pattern')),
            source_text=ms_raw, is_html=True,
        )
        sync_marks_legend_button(self.btn_rd_marks_legend, None)  # V0.8 on screen
        self._refresh_find_highlights()
        
        # 2. Source Context -- or, for a catalogue search's result, where the search found the
        # manuscript: its matching catalogue records, whole, whatever field holds them (a note,
        # say, that no catalogue panel shows).
        source_text, src_pattern_str = self._source_pane(data, pattern_str)
        if self._show_catalogue_found(data):
            pass    # filled now from a kept answer, or once its worker answers
        elif source_text:
            self.lbl_src_heading.setText("<b>" + tr("Match Context (Source)") + "</b>")
            self.src_widget.setVisible(True)
            self.text_src.setHtml(_pcv.source_html(self._htmlify(source_text), data.get('cue_hits')))
            self._scroll_to_first_highlight(self.text_src, src_pattern_str)
        else:
            self.src_widget.setVisible(False)
            self.text_src.clear()
        
        # Load Page & Metadata
        self.load_page(target=p)

        # Preload next result
        self._preload_next_result(idx + 1)

    def _preload_next_result(self, next_idx):
        if next_idx >= len(self.all_results): return
        res = self.all_results[next_idx]

        # Extract SID logic from load_result
        meta = res.get('display', {})
        parsed = self.meta_mgr.parse_full_id_components(res.get('raw_header', ''))
        sid = parsed['sys_id'] or meta.get('id')

        if not sid: return

        # Trigger Enrich Fetch (caches metadata)
        # We don't connect signals, just run it
        self.preload_meta_worker = EnrichMetadataThread(self.meta_mgr, sid)
        self.preload_meta_worker.start()

    def load_by_shelfmark(self, shelfmark: str, page_num: int = 1):
        """Load a document by shelfmark within the same dialog."""
        try:
            parent = self._app
            if not parent:
                return False

            # Look up sys_id from shelfmark
            if hasattr(parent, '_ensure_shelf_map'):
                parent._ensure_shelf_map()
            if hasattr(parent, '_normalize_shelfmark') and hasattr(parent, '_shelf_to_sys'):
                norm = parent._normalize_shelfmark(shelfmark)
                sys_id = parent._shelf_to_sys.get(norm) if norm else None
            else:
                return False

            if not sys_id:
                QMessageBox.warning(self, tr("Error"), tr("Document not found: {}").format(shelfmark))
                return False

            # Get page data (volume_ie reset since navigating by shelfmark)
            page_data = self.searcher.get_browse_page(sys_id, p_num=page_num)
            if not page_data:
                QMessageBox.warning(self, tr("View Error"), tr("Could not load manuscript data."))
                return False
            if not edit_mode.leave_viewer(self):
                return False
            self.current_volume_ie = None

            try:
                shelfmark_display, title = self.meta_mgr.get_meta_for_id(sys_id)
            except (KeyError, AttributeError, IndexError):
                shelfmark_display = shelfmark
                title = ""

            # Create result dict
            result = {
                'uid': page_data.get('uid', ''),
                'raw_header': page_data.get('full_header', ''),
                'full_header': page_data.get('full_header', ''),
                'text': page_data.get('text', ''),
                'full_text': page_data.get('text', ''),
                'display': {
                    'id': sys_id,
                    'shelfmark': shelfmark_display,
                    'title': title,
                    'img': str(page_num),
                    'source': ''
                }
            }

            # Add to results and navigate
            self.all_results.append(result)
            new_idx = len(self.all_results) - 1
            self.current_result_idx = new_idx
            self.load_result_by_index(new_idx)
            return True
        except Exception as e:
            logger.exception("load_by_shelfmark failed: %s", e)
            return False

    def _rd_displayed_image_keys(self, total_pages=0):
        """(folio_label, fgp_image_number) of the image at the current page.

        Resolved on the MAIN thread from the manuscript's already-enriched
        ``folio_images`` in ``meta_mgr.nli_cache`` (plain dicts — no crossref
        service call, which on desktop is bound to a background thread). The FGP
        image number (``fgp_image_number_id``) is the exact per-image key;
        the folio label is the fallback. Passed into PGPSourceWorker so FGP
        transcriptions align to the displayed image (1r↔1r), volume-aware. Both
        ``''`` when the manuscript isn't enriched yet -> worker keeps all FGP.
        """
        from shared.fgp_service import (
            folio_label_for_displayed_page, fgp_image_number_for_displayed_page,
        )
        meta = self.meta_mgr.nli_cache.get(self.current_sys_id, {}) if self.meta_mgr else {}
        imgs = meta.get('folio_images') or []
        p = self.current_p_num or 1
        return (
            folio_label_for_displayed_page(imgs, p, total_pages),
            fgp_image_number_for_displayed_page(imgs, p, total_pages),
        )

    # ---- Citation ------------------------------------------------------
    #
    # This dialog is application-modal (`.exec()`, no modality override), so
    # while it is open the main window's citation bar is inert -- a reader
    # looking at a folio here has no other route to a citation.

    def _rd_page_citation(self, *, retrieved_on=None):
        """How to cite the folio this dialog is showing, or None.

        Derived from live widget state at CALL time, like the main window's
        equivalent, so nothing can go stale between a version change and a
        click.

        Shelfmark and library are read from `meta_mgr.nli_cache` -- the SAME
        source the Browse tab uses -- and deliberately NOT from `self.lbl_shelf`,
        which is an already-formatted "Library | Shelfmark" string built by a
        different path. Reusing that label would print the library twice and
        could make one manuscript cite differently here than on the Browse tab.
        """
        from shared.transcription_credits import page_citation
        from shared.local_sys_id import is_local_sys_id as _is_local

        sid = getattr(self, 'current_sys_id', None)
        meta_mgr = getattr(self, 'meta_mgr', None)
        if not sid or meta_mgr is None:
            return None

        # A LOCAL ("97") sys_id is the reader's OWN scan in My Library. Nobody
        # in this citation transcribed it, and it has no corpus library or
        # shelfmark, so there is no honest page citation to give. The site
        # citation stays available.
        if _is_local(sid) or is_synthetic_sys_id(sid):
            return None

        meta = meta_mgr.nli_cache.get(sid, {}) or {}
        shelfmark = meta.get('shelfmark')
        if not shelfmark or shelfmark == 'Unknown':
            shelfmark = None

        library_code = meta_mgr.get_library_for_id(sid)
        library = (get_library_display(library_code, short=False)
                   if library_code else None)

        folio, _img = self._rd_displayed_image_keys(self.spin_page.maximum())

        version_data = self.rd_version_combo.currentData() \
            if getattr(self, 'rd_version_combo', None) is not None else None
        # The parent owns the ONE combo-vocabulary translation; `pgp_url` is
        # passed because it is per-surface and the parent's default is the
        # Browse tab's.
        version_info = self._app._credit_version_info(
            version_data, pgp_url=getattr(self, '_rd_pgp_url', None))

        del retrieved_on          # software citation: a version, not a date
        return page_citation(
            version_info,
            lang=self._app._citation_lang(),
            library=library,
            shelfmark=shelfmark,
            folio=folio or None,
            software=self._app._software_clause(),
        )

    def _rd_copy_citation(self, text):
        # Parented to THIS dialog, not the main window: the dialog is
        # application-modal, so a message box parented to the parent would be
        # blocked behind it.
        QApplication.clipboard().setText(text)
        QMessageBox.information(self, tr("Copied"),
                                tr("Citation copied to clipboard!"))

    def _rd_web_url(self):
        """The genizahsearch.com address of the page on screen, or None."""
        from shared.web_links import web_browse_url
        return web_browse_url(self.current_sys_id, self.current_p_num,
                              self.current_volume_ie or self._rd_page_volume())

    def _rd_page_volume(self):
        """The volume (IE) of the page on screen, for a multi-volume manuscript.

        ``current_volume_ie`` is reset to None when page navigation crosses into
        another manuscript or opens one by shelfmark, while the page number is
        still counted within ONE volume -- so a link without the volume would
        open the same number in the website's default volume. The
        page's own header names its volume; the Browse tab re-reads it the
        same way on every page (``browse_render_page``).
        """
        try:
            ie = (self.meta_mgr.parse_full_id_components(
                getattr(self, 'current_full_header', '') or '') or {}).get('ie_id')
            if not ie or not self.current_sys_id:
                return None
            from genizah_core import get_volumes_for_sys_id
            return ie if len(get_volumes_for_sys_id(self.current_sys_id)) > 1 else None
        except Exception:  # noqa: BLE001 - a link without the volume, as before
            return None

    def _rd_open_on_web(self):
        url = self._rd_web_url()
        if not url:
            QMessageBox.information(self, tr("Open on the website"),
                                    tr("This page is not on genizahsearch.com."))
            return
        QDesktopServices.openUrl(QUrl(url))

    def _rd_copy_web_link(self):
        url = self._rd_web_url()
        if not url:
            QMessageBox.information(self, tr("Copy link"),
                                    tr("This page is not on genizahsearch.com."))
            return
        QApplication.clipboard().setText(url)
        anchor = self._visible_anchor(self.btn_rd_copy_web)
        QToolTip.showText(anchor.mapToGlobal(anchor.rect().bottomLeft()),
                          tr("Link copied") + "\n" + url, anchor)

    def _rd_copy_page_citation(self):
        """Cite the folio this dialog is showing.

        Says so when there is nothing to cite -- a LOCAL document, or a result
        with no manuscript -- rather than quietly copying the application
        citation instead. The reader asked for this folio; handing them a
        different citation without a word is the silent substitution this work
        exists to remove, and they would paste it believing it names the page.
        """
        citation = self._rd_page_citation()
        if citation is None:
            QMessageBox.information(
                self, tr("Citation"),
                tr("There is no manuscript page to cite. Use Copy Citation at "
                   "the bottom of the window to cite the site."))
            return
        self._rd_copy_citation(citation.text)

    def load_page(self, offset=0, target=None):
        if not self.current_sys_id or not edit_mode.leave_viewer(self): return
        # Dispatch: LOCAL hits use a separate primitive
        # (get_local_browse_page vs get_browse_page). Branch BEFORE
        # cancel_image_thread() because LOCAL has no IIIF image to cancel.
        try:
            from shared.local_sys_id import is_local_sys_id as _is_local
            if _is_local(self.current_sys_id):
                return self.load_local_page(offset=offset, target=target)
        except ImportError:
            pass  # Fall through to Genizah path on import failure (defensive)
        # A LOCAL document disables the image buttons at its first or last page;
        # here they always work, since get_browse_page answers None at the ends
        # (after a one-page LOCAL result in an all-sources list,
        # a Genizah result's image buttons, and their keys, stayed dead).
        self._set_local_page_nav_enabled(prev=True, nxt=True)
        self.cancel_image_thread()

        # Determine strict navigation source
        # If target (Spinbox jump) is set -> Use p_num logic (target)
        # If offset (Next/Prev) is set -> Use internal_index logic (prevents loops)
        
        page_data = None
        
        if target is not None:
            # Jump by number (user typed in box)
            try: p = int(target)
            except (ValueError, TypeError): p = 1
            page_data = self.searcher.get_browse_page(self.current_sys_id, p_num=p, next_prev=0, allow_cross=True, volume_ie=self.current_volume_ie)
        else:
            # Relative Navigation (Next/Prev)
            # Use internal index if we have it, otherwise rely on p_num
            idx_arg = self.current_internal_idx
            p_arg = int(self.current_p_num) if self.current_p_num is not None else None

            page_data = self.searcher.get_browse_page(
                self.current_sys_id,
                p_num=p_arg,
                next_prev=offset,
                absolute_index=idx_arg, # <--- THIS FIXES THE BUG
                allow_cross=True,
                volume_ie=self.current_volume_ie
            )
            
        if not page_data: return
        self._rd_forget_versions(page_data.get('uid'))

        # --- UPDATE STATE ---
        new_sys = page_data.get('sys_id', self.current_sys_id)
        if new_sys and new_sys != self.current_sys_id:
            self.current_volume_ie = None  # Reset volume on cross-manuscript nav
            self.current_sys_id = new_sys
            self._sync_lookalikes_button()

        self.current_p_num = page_data['p_num']
        self.current_total_pages = page_data['total_pages']
        self.current_metadata_only = page_data.get('metadata_only', False)
        self.current_internal_idx = page_data['internal_index'] # <--- SAVE IT
        
        parsed_new = self.meta_mgr.parse_full_id_components(page_data['full_header'])
        self.current_fl_id = parsed_new['fl_id']
        self.current_full_header = page_data.get('full_header', '')
        self.current_page_text = page_data.get('text', '')
        self.current_page_uid = page_data.get('uid')
        self._update_add_to_list_button()
        self._refresh_compound_strip()

        # Keep the dialog's data object aligned with the currently displayed folio (a hit in a
        # scholarly transcription: see _rd_align_data_with_page).
        self._rd_align_data_with_page(page_data)

        # Update Info Label
        info_html = f"<b>{tr('Sys')}:</b> {self.current_sys_id} | <b>{tr('FL')}:</b> {self.current_fl_id or '?'}"
        self.lbl_info.setText(info_html)

        # Update Page Controls
        self.spin_page.blockSignals(True); self.spin_page.setValue(self.current_p_num); self.spin_page.blockSignals(False)
        self.lbl_total.setText(f"/ {page_data['total_pages']}")

        # Sync compact bar page label
        if hasattr(self, 'lbl_compact_page') and self.compact_bar.isVisible():
            self.lbl_compact_page.setText(f"{self.current_p_num} {self.lbl_total.text()}")

        # 2. Sync Image (Non-Blocking)
        if self.btn_external_view.isChecked():
            QTimer.singleShot(0, self.sync_external_view)

        # --- Render Text ---
        raw_text = page_data['text']
        clean_text = raw_text  # BEFORE manual annotation markers (see below)
        manual_spans = self._manual_highlight_spans(self.current_page_uid)
        pattern_str = self._pattern_for_current_page()

        # Derive the search phrase from the
        # CLEAN page text and `highlight_pattern`, never from `raw_text`. A page
        # with saved `page_highlights` carries `*...*` markers for them
        # (`_manual_highlight_spans`), and a `*...*` scan of `raw_text`
        # could pick the reader's own annotation as the "search hit" -- which
        # would then steer the shared default-source policy (must_contain) to a
        # transcription chosen for an unrelated note. None when this page carries
        # no search hit (e.g. opened from the Browse tab).
        self._rd_search_match_text = None
        if pattern_str:
            try:
                _mc_flags = re.IGNORECASE
                if '\\n' in pattern_str or pattern_str.startswith('^') or '^\\' in pattern_str:
                    _mc_flags |= re.MULTILINE
                _mc_match = re.search(pattern_str, clean_text, _mc_flags)
                if _mc_match:
                    self._rd_search_match_text = _mc_match.group(0)
            except re.error:
                pass
        
        # The result's own spans on this page and the pattern's matches, marked together
        # (desktop/widgets::mark_hits): marking one over the other nested their markers
        # (`וי*אמר *אמר**`) and left the hit undrawn.
        raw_text = mark_hits(clean_text, manual_spans, pattern_str)

        # Diagnostic, deliberately at WARNING and deliberately narrow: the
        # results-table snippet is built from the SAME regex, so if the snippet
        # carries `*...*` markers and this page render produced none, the two
        # disagree and the reader sees a hit in the table but not in the pane
        # (seen on an Oxford manuscript, while ordinary searches
        # highlight fine). Silent in every healthy case, including a dialog
        # opened from Browse, which has no snippet markers to begin with.
        _snippet = (self.data or {}).get('snippet') or ''
        if '*' in _snippet and '*' not in raw_text:
            logger.warning(
                "result_dialog: snippet is highlighted but the page render is not "
                "-- sys_id=%s p_num=%s pattern=%r page_len=%d",
                getattr(self, 'current_sys_id', None),
                getattr(self, 'current_p_num', None),
                pattern_str, len(raw_text))

        # 260902 (debug/oxford-fgp-image-mismatch.md sub-issue B): remember the
        # *...*-marked raw text (BEFORE _htmlify below converts the markers
        # into <b> tags and the literal '*' characters vanish) so that
        # switching the Version combo back to "V0.8" can re-render with the
        # search-hit highlight intact instead of the highlight-stripped
        # toPlainText() snapshot _rd_load_versions() used to take. Kept
        # separate from self._rd_original_text (still plain, used elsewhere
        # as clean HTR text for PGP-edition coverage-ratio matching).
        self._rd_original_marked_text = raw_text

        # Route through gutter helper (source_text = raw `raw_text`)
        apply_line_numbered_text(
            self.text_ms, self._htmlify(raw_text), source_text=raw_text, is_html=True,
        )
        word_places.show_viewer_text(self, raw_text)
        sync_marks_legend_button(self.btn_rd_marks_legend, None)  # V0.8 on screen
        self._refresh_find_highlights()
        self._scroll_to_first_highlight(self.text_ms, pattern_str, _page_hit(self))

        # Load versions for this page
        self._rd_load_versions()
        # ... which opens on its second automatic transcription, unless a reader's version is
        # shown; its scholarly sources, when they arrive, may still lead (_on_rd_pgp_loaded).
        if (self.rd_version_combo.currentData() or {}).get('source') == 'original':
            reading = readings_view.leads(self.rd_version_combo, clean_text, must_contain=self._rd_search_match_text)
            if reading:
                self._rd_load_version_content(reading)

        # Start PGP source fetch for this page (runs in background)
        # Reset PGP and enriched data flags for new result
        self._rd_pgp_doc = None
        self._rd_pgp_sources = []
        self._update_rd_pgp_button(None)
        self.btn_external_link.hide()
        self.btn_compact_library_link.hide()
        self._rd_enriched_data_loaded = False
        self._rd_fjms_bib = []
        self._rd_marc_bib = []
        self._rd_catalog_detail = None
        self.btn_rd_bib_fjms.setVisible(False)
        self.btn_rd_bib_nli.setVisible(False)
        self.btn_rd_catalog.setVisible(False)
        self.btn_rd_catalog.setEnabled(False)
        if hasattr(self, 'btn_compact_bib_fjms'):
            self.btn_compact_bib_fjms.setVisible(False)
            self.btn_compact_bib_nli.setVisible(False)
        if hasattr(self, 'btn_compact_catalog'):
            self.btn_compact_catalog.setVisible(False)
        self._rd_measurements_data = None
        self.btn_rd_measurements.setVisible(False)
        self.btn_rd_measurements.setEnabled(False)
        if hasattr(self, 'btn_compact_measurements'):
            self.btn_compact_measurements.setVisible(False)
        parent = self._app
        if parent:
            # Disconnect old worker signals first to prevent stale results
            if hasattr(self, '_rd_pgp_worker') and self._rd_pgp_worker is not None:
                try:
                    self._rd_pgp_worker.finished_signal.disconnect(self._on_rd_pgp_loaded)
                    self._rd_pgp_worker.error_signal.disconnect(self._on_rd_pgp_error)
                except (TypeError, RuntimeError):
                    pass
            # Align FGP to the displayed image. Resolve the displayed image's
            # keys on the MAIN thread from the already-enriched folio_images in
            # nli_cache (the crossref singleton is thread_safe=False on desktop
            # and must NOT be queried from the worker QThread) and pass them in.
            _rd_folio, _rd_imgnum = self._rd_displayed_image_keys(
                page_data.get('total_pages', 0))
            _rd_target = getattr(self, '_rd_edition_target', None)
            self._rd_pgp_worker = PGPSourceWorker(
                self.current_sys_id, self.current_p_num or 1,
                folio_label=_rd_folio, image_number=_rd_imgnum,
                page_text=page_data.get('text') or '',
                keep_version=_rd_target.keep_version(self._rd_page_key(), self.searcher) if _rd_target else '')
            self._rd_pgp_worker.finished_signal.connect(self._on_rd_pgp_loaded)
            self._rd_pgp_worker.error_signal.connect(self._on_rd_pgp_error)
            self._rd_pgp_worker.start()

        # Update joins menu
        self._rd_update_joins_menu()

        # Update Domain info + start enrichment (AFTER reset so buttons aren't wiped)
        self._update_rd_domain_label()

    def load_local_page(self, offset=0, target=None):
        """LOCAL analog to load_page.

        Page identity contract:
          - p_num   : physical page number in the source file (sparse for PDFs —
                      blank pages are skipped by the indexer; PDFs can have
                      p_num=1552 with only 1529 indexed pages before it).
          - current_idx : 0-based ordinal in the SORTED indexed page list.
                      Dense. Used only for prev/next enabled-state arithmetic.

        The spinbox always shows and accepts p_num (physical page number).
        current_idx is kept only to evaluate whether prev/next are possible.

        Calls SearchEngine.get_local_browse_page and applies the
        same state-update code Genizah hits use. The engine primitive returns
        None at file boundaries — we disable prev/next accordingly (no
        wrap). Returns None for a p_num not present in the index (
        fall-through on missing page — spinner stays on last valid value).

        PINNED widget identifiers:
          - self.text_ms, self.btn_compact_pg_{prev,next}, self.btn_pg_{prev,next},
            self.spin_page, self.lbl_total.
        Render via apply_line_numbered_text + self._htmlify to preserve v7.12.0
        gutter AND HTML-escape file content.
        Skip cancel_image_thread() — Genizah-image-specific.
        No setFocus() — focus hack removed; Enter-only commit is now
        handled by _commit_spin_page_jump via returnPressed (Item 1).
        """
        if not self.current_sys_id:
            return
        # A LOCAL file has no PGP document, and this path returns before
        # load_page's reset block, so the button has to be dropped here
        # or it keeps pointing at the previous Genizah result.
        self._update_rd_pgp_button(None)
        self.btn_external_link.hide()
        self.btn_compact_library_link.hide()

        # Fetch the page dict from the engine primitive.
        if target is not None:
            try:
                p = int(target)
            except (ValueError, TypeError):
                p = 1
            page_data = self.searcher.get_local_browse_page(
                self.current_sys_id, p_num=p, next_prev=0
            )
        else:
            p_arg = int(self.current_p_num) if self.current_p_num is not None else None
            page_data = self.searcher.get_local_browse_page(
                self.current_sys_id, p_num=p_arg, next_prev=offset
            )

        if not page_data:
            # No wrap at boundaries; also None for unknown p_num.
            # Disable the offending direction button. PINNED identifiers.
            if offset > 0:
                self._set_local_page_nav_enabled(prev=None, nxt=False)
            elif offset < 0:
                self._set_local_page_nav_enabled(prev=False, nxt=None)
            # target jump to unknown p_num: leave spinner at previous valid value.
            return

        # State updates (mirror Genizah load_page state update block).
        self.current_page_text = page_data.get('text', '') or ''
        self.current_p_num = page_data.get('p_num')
        self.current_internal_idx = page_data.get('internal_index')
        total = page_data.get('total_pages', 0)
        # current_idx is 1-based ordinal in the sorted page list (dense).
        # Used ONLY for prev/next enabled state — NOT for spinbox display.
        cur_idx = page_data.get('current_idx', 1)
        # max_p_num is the highest physical page number in the index — used to
        # set the spinbox upper bound so the user sees a meaningful range.
        max_p_num = page_data.get('max_p_num') or max(self.current_p_num or 1, total)

        # Prepare text + apply highlight markers (mirror Genizah render path).
        text = page_data.get('text', '') or ''
        pattern_str = page_data.get('highlight_pattern', '')
        if not pattern_str and self.data:
            pattern_str = self.data.get('highlight_pattern', '')
        if pattern_str:
            try:
                import re as _re
                flags = _re.IGNORECASE
                if '\\n' in pattern_str or pattern_str.startswith('^') or '^\\' in pattern_str:
                    flags |= _re.MULTILINE
                regex = _re.compile(pattern_str, flags)
                text = regex.sub(r'*\g<0>*', text)
            except Exception:
                pass

        # Render via apply_line_numbered_text — preserves v7.12.0 gutter.
        # self._htmlify HTML-escapes the text (same
        # escape path the Genizah render uses; raw `<`, `&` in file content
        # cannot inject markup).
        # PINNED: self.text_ms is the text widget.
        # DO NOT use setHtml — bypasses the gutter helper.
        apply_line_numbered_text(
            self.text_ms,
            self._htmlify(text),
            source_text=text,
            is_html=True,
        )
        self._refresh_find_highlights()
        self._scroll_to_first_highlight(self.text_ms, pattern_str)
        sync_marks_legend_button(self.btn_rd_marks_legend, None)  # a LOCAL file

        # Item 4: spinbox displays p_num (physical page), NOT cur_idx (ordinal).
        # Spinbox max is set from max_p_num so the user sees a sensible upper
        # bound even when pages are sparse (e.g., PDF p_num=1552, total=1529).
        self.spin_page.blockSignals(True)
        self.spin_page.setValue(self.current_p_num)
        self.spin_page.setMaximum(max(max_p_num, self.current_p_num or 1))
        self.spin_page.blockSignals(False)
        self.lbl_total.setText(f"/ {total}")

        # Item 4+6: update BOTH full-size and compact prev/next buttons.
        # cur_idx is the 1-based position in the sorted indexed page list; it is
        # correct for boundary detection regardless of p_num sparseness.
        self._set_local_page_nav_enabled(prev=(cur_idx > 1), nxt=(cur_idx < total))

        # Sync compact bar page label if present (mirrors Genizah path).
        if hasattr(self, 'lbl_compact_page') and self.compact_bar.isVisible():
            self.lbl_compact_page.setText(f"{self.current_p_num} {self.lbl_total.text()}")

        # Render the LOCAL page image for the now-shown page.
        # This is the SINGLE render trigger: both initial open and
        # prev/next RESULT reach here via load_result_by_index -> load_page -> load_local_page,
        # and within-document prev/next PAGE also lands here. Placed on the success path so the
        # early-return at boundary/unknown pages does NOT request a render.
        self._render_local_pdf_image()

    def _set_local_page_nav_enabled(self, prev=None, nxt=None):
        """Shared update path for BOTH full-size and compact nav buttons.

        Calling convention: pass True/False to set, None to leave unchanged.
        Updates self.btn_pg_prev / self.btn_pg_next (full-size header nav, Item 6)
        AND self.btn_compact_pg_prev / self.btn_compact_pg_next (compact bar).
        Having a single helper prevents the compact-only bug where the full-size
        buttons were never updated in LOCAL state.
        """
        if prev is not None:
            self.btn_pg_prev.setEnabled(prev)
            self.btn_compact_pg_prev.setEnabled(prev)
        if nxt is not None:
            self.btn_pg_next.setEnabled(nxt)
            self.btn_compact_pg_next.setEnabled(nxt)

    def _update_rd_domain_label(self):
        """Update domain info label and printed badge for the current result in ResultDialog."""
        parent = self._app
        if not parent or not hasattr(parent, '_result_domain_map'):
            self.lbl_rd_domains.setVisible(False)
            self.lbl_rd_printed.setVisible(False)
            return

        domain_names = parent._result_domain_map.get(self.current_sys_id, [])
        if domain_names:
            display_names = [parent._domain_display_name(d) for d in domain_names] if hasattr(parent, '_domain_display_name') else domain_names
            self.lbl_rd_domains.setText(" | " + tr("Domain") + ": " + ", ".join(display_names))
            self.lbl_rd_domains.setVisible(True)
        else:
            self.lbl_rd_domains.setVisible(False)

        # Printed material badge — check search tab cache first, then FJMS direct lookup
        printed_ids = getattr(parent, '_printed_sys_ids', None) or getattr(parent, '_comp_printed_sys_ids', None) or set()
        is_printed = self.current_sys_id and self.current_sys_id in printed_ids
        if not is_printed and self.current_sys_id and not printed_ids:
            try:
                from shared.fjms_service import get_fjms_service
                fjms_svc = get_fjms_service()
                if fjms_svc.is_available():
                    is_printed = bool(fjms_svc.get_printed_sys_ids([self.current_sys_id]))
            except Exception:
                pass  # Cache operation failed; continue without cached data
        if is_printed:
            _printed_tag = '\u05d3\u05e4\u05d5\u05e1' if CURRENT_LANG == 'he' else 'Printed'
            self.lbl_rd_printed.setText(f" | {_printed_tag}")
            self.lbl_rd_printed.setToolTip(tr("Printed material (not handwritten manuscript)"))
            self.lbl_rd_printed.setVisible(True)
        else:
            self.lbl_rd_printed.setVisible(False)

        self.lbl_meta_loading.setVisible(False)
        self.lbl_title.setText('')
        self.lbl_img_label.setText("")

        # Clear field translation cache when navigating to a new manuscript
        from desktop.gui_threads import _field_translation_cache
        _field_translation_cache.clear()
        parent = self._app
        if parent:
            parent._trans_toggle_state = {}

        if self.ext_data and self.current_sys_id not in self.meta_mgr.nli_cache:
             self.ext_data = None
             self.ext_canvases = []
             self.btn_external_view.setVisible(False)
             self.external_pane.setVisible(False)

        cached_meta = self.meta_mgr.nli_cache.get(self.current_sys_id)
        if cached_meta:
            self.apply_metadata(cached_meta)
        else:
            self.lbl_meta_loading.setVisible(True)
            self.current_meta_request += 1
            request_id = self.current_meta_request
            def worker():
                meta = self.meta_mgr.fetch_nli_data(self.current_sys_id)
                try:
                    self.metadata_loaded.emit(request_id, meta or {})
                except RuntimeError:
                    pass  # dialog deleted after close; the answer has no home
            threading.Thread(target=worker, daemon=True).start()

        if _cached_meta_needs_enrichment(self.meta_mgr, self.current_sys_id, cached_meta):
            # Disconnect old enrich worker to prevent stale signals and GC crash
            if hasattr(self, 'enrich_worker') and self.enrich_worker is not None:
                try:
                    self.enrich_worker.finished_signal.disconnect(self.on_enriched_data_loaded)
                except (TypeError, RuntimeError):
                    pass
            self.enrich_worker = EnrichMetadataThread(self.meta_mgr, self.current_sys_id)
            self.enrich_worker.finished_signal.connect(self.on_enriched_data_loaded)
            self.enrich_worker.start()
        else:
            self.on_enriched_data_loaded(self.current_sys_id, cached_meta)

    def apply_metadata(self, meta):
        # 1. Update Text Labels
        shelf = self.meta_mgr.get_shelfmark_from_header(self.current_full_header) or meta.get('shelfmark', 'Unknown Shelf')
        # Add library name prefix
        library_code = self.meta_mgr.get_library_for_id(self.current_sys_id)
        if library_code:
            library = get_library_display(library_code, short=False)
            shelf = f"{library} | {shelf}"
        self.lbl_shelf.setText(shelf)
        if hasattr(self, 'lbl_compact_shelf'):
            self.lbl_compact_shelf.setText(shelf)
        _set_label_with_tooltip(self.lbl_title, _resolve_display_title(
            self.current_sys_id, meta.get('title', '')
        ))
        self.lbl_meta_loading.setVisible(False)

        # 2. Trigger Image Fetch using the FRESH metadata
        # (This meta object now contains 'thumb_url' from the XML 907 $d field)
        self.fetch_image(self.current_sys_id, meta)

    def toggle_extended_info(self, checked):
        self.extended_info_visible = checked
        self.txt_extended_info.setVisible(checked)
        label = tr('Hide Info') if checked else tr('Info')
        self.btn_ext_info.setText(label)
        if hasattr(self, 'btn_compact_ext_info'):
            self.btn_compact_ext_info.blockSignals(True)
            self.btn_compact_ext_info.setChecked(checked)
            self.btn_compact_ext_info.setText(label)
            self.btn_compact_ext_info.blockSignals(False)

    def _on_rd_ext_link_clicked(self, url):
        """Handle clicks on links in ResultDialog extended info."""
        url_str = url.toString()
        if url_str.startswith('tag:'):
            tag = url_str[4:]
            parent = self._app
            if parent and hasattr(parent, '_search_by_pgp_tag'):
                self.close()
                parent._search_by_pgp_tag(tag)
        elif url_str.startswith('toggle-trans:'):
            parent = self._app
            if parent:
                parts = url_str[len('toggle-trans:'):].split(':', 1)
                if len(parts) == 2:
                    field = parts[0]
                    if not hasattr(parent, '_trans_toggle_state'):
                        parent._trans_toggle_state = {}
                    parent._trans_toggle_state[field] = not parent._trans_toggle_state.get(field, False)
                    # Rebuild this dialog's extended info
                    self._rd_refresh_extended_info()
        elif url_str.startswith('translate-field:'):
            field_key = url_str[len('translate-field:'):]
            parent = self._app
            if parent:
                parent._start_field_translation(field_key, 'rd', self)
        elif url_str.startswith('toggle-always:'):
            action = url_str[len('toggle-always:'):]
            new_val = action == 'on'
            save_app_config({'show_translations': new_val})
            parent = self._app
            if parent:
                parent._trans_toggle_state = {}
            self._rd_refresh_extended_info()
        elif url_str.startswith('http'):
            QDesktopServices.openUrl(url)

    def _rd_toggle_translations(self, checked):
        """Toggle show_translations from ResultDialog toolbar button."""
        if getattr(self, '_rd_trans_syncing', False):
            return
        self._rd_trans_syncing = True
        try:
            save_app_config({'show_translations': checked})
            _rd_label = tr('Trans ON') if checked else tr('Trans OFF')
            self.btn_rd_translations.setChecked(checked)
            self.btn_rd_translations.setText(_rd_label)
            if hasattr(self, 'btn_compact_translations'):
                self.btn_compact_translations.setChecked(checked)
                self.btn_compact_translations.setText(_rd_label)
            # Sync Settings checkbox
            parent = self._app
            if parent:
                if hasattr(parent, 'chk_show_translations'):
                    parent.chk_show_translations.setChecked(checked)
                # Sync browse tab button if it exists: its handler refreshes the search results' titles
                if hasattr(parent, 'btn_b_translations'):
                    parent.btn_b_translations.setChecked(checked)    # its label is the globe
                parent._trans_toggle_state = {}
        finally:
            self._rd_trans_syncing = False
        self._rd_refresh_extended_info()
        # Refresh title (may add/remove English complement)
        self._rd_refresh_title()
        # Auto-translate all pending fields when toggled ON
        if checked:
            self._rd_auto_translate_all()

    def _rd_refresh_title(self):
        """Refresh the ResultDialog title label based on current translation toggle."""
        rd_meta = getattr(self, '_rd_enrichment_meta', None)
        if not rd_meta:
            return
        marc = rd_meta.get('marc', {})
        _display_title = _resolve_display_title(
            self.current_sys_id, rd_meta.get('title', '') or '',
            marc.get('english_title', '')
        )
        _set_label_with_tooltip(self.lbl_title, _display_title)

    def _rd_auto_translate_all(self):
        """Auto-fire translations for all translatable fields that aren't cached yet."""
        from desktop.gui_threads import _field_translation_cache
        rd_meta = getattr(self, '_rd_enrichment_meta', None)
        if not rd_meta:
            return
        parent = self._app
        if not parent:
            return
        marc = rd_meta.get('marc', {})
        part_meta = rd_meta.get('_part_meta') or {}

        # Collect all translatable field keys
        _ui_lang = CURRENT_LANG
        field_keys = []
        # Date — short Hebrew dates like "מאה ט״ו": try direct conversion first, Dicta fallback
        date_val = marc.get('date', '')
        if date_val and len(date_val.strip()) >= 3:
            is_he = _is_hebrew_text(date_val)
            if (is_he and _ui_lang != 'he') or (not is_he and _ui_lang != 'en'):
                if 'rd_date' not in _field_translation_cache and is_he:
                    _direct = _translate_hebrew_date(date_val)
                    if _direct:
                        _field_translation_cache['rd_date'] = _direct
                if 'rd_date' not in _field_translation_cache:
                    field_keys.append('rd_date')
        if marc.get('english_title') and len(marc['english_title'].strip()) >= 10:
            field_keys.append('rd_eng_title')
        phys = rd_meta.get('physical_desc', '')
        dims = marc.get('dimensions', '')
        phys_text = f"{phys or ''} {dims or ''}".strip()
        if phys_text and len(phys_text) >= 10:
            field_keys.append('rd_phys_desc')
        subjects = marc.get('subjects', [])
        if subjects:
            subjects_text = '; '.join(subjects)
            if len(subjects_text.strip()) >= 10:
                field_keys.append('rd_subjects')
        notes = marc.get('notes', [])
        if notes:
            combined = '\n'.join(notes)
            if len(combined.strip()) >= 10:
                field_keys.append('rd_notes')
        people = marc.get('people', [])
        if people:
            people_text = '; '.join(people)
            if len(people_text.strip()) >= 10:
                field_keys.append('rd_people')
        if part_meta.get('title') and len(part_meta['title'].strip()) >= 10:
            field_keys.append('rd_part_title')
        if part_meta.get('contents') and len(part_meta['contents'].strip()) >= 10:
            field_keys.append('rd_part_contents')
        for k, v in rd_meta.get('external_meta', {}).items():
            if v and len(str(v).strip()) >= 10:
                field_keys.append(f'rd_ext_{k}')

        # Fire translation for any field not already cached
        for fk in field_keys:
            if fk not in _field_translation_cache:
                parent._start_field_translation(fk, 'rd', self)

    def _show_rd_fjms_bib(self):
        """Open FJMS bibliography dialog from ResultDialog."""
        if not self._rd_fjms_bib:
            return
        shelf = self.meta_mgr.get_meta_for_id(self.current_sys_id)[0] if self.current_sys_id else ''
        from desktop.dialogs_scholarly import FjmsBibliographyDialog
        dlg = FjmsBibliographyDialog(
            self._rd_fjms_bib,
            sys_id=self.current_sys_id or '',
            shelfmark=shelf,
            parent=self,
        )
        dlg.exec()

    def _show_rd_nli_bib(self):
        """Open NLI bibliography dialog from ResultDialog."""
        if not self._rd_marc_bib:
            return
        shelf = self.meta_mgr.get_meta_for_id(self.current_sys_id)[0] if self.current_sys_id else ''
        from desktop.dialogs_scholarly import NliBibliographyDialog
        dlg = NliBibliographyDialog(
            self._rd_marc_bib,
            sys_id=self.current_sys_id or '',
            shelfmark=shelf,
            parent=self,
        )
        dlg.exec()

    def _show_rd_catalog(self):
        """Open FJMS catalog records dialog from reading desk (lazy fetch)."""
        # Lazy fetch: load catalog detail on first click if not yet loaded
        if self._rd_catalog_detail is None and self.current_sys_id:
            try:
                from shared.fjms_service import get_fjms_service
                fjms_svc = get_fjms_service()
                if fjms_svc.is_available():
                    self._rd_catalog_detail = fjms_svc.get_catalog_detail(self.current_sys_id)
            except Exception:
                pass  # Shelfmark lookup failed; use fallback identifier

        if not self._rd_catalog_detail:
            return
        shelf = self.meta_mgr.get_meta_for_id(self.current_sys_id)[0] if self.current_sys_id else ''
        # FJMS catalog feature_opened — ResultDialog open path.
        # The Browse-tab path emits from _show_fjms_catalog_dialog in genizah_app.py.
        # Routed through the host's gated _emit_feature_opened() so the
        # _telemetry_ready() gate + correct session_id apply (no orphan empty-session events).
        try:
            self._app._emit_feature_opened(dialog_name='fjms_catalog')
        except Exception:
            pass  # telemetry is best-effort; never block dialog open
        from desktop.dialogs_scholarly import FjmsCatalogDialog
        dlg = FjmsCatalogDialog(
            self._rd_catalog_detail,
            sys_id=self.current_sys_id or '',
            shelfmark=shelf,
            parent=self,
        )
        dlg.exec()

    def _show_rd_measurements(self):
        """Open measurements dialog from reading desk (lazy fetch on first click)."""
        if self._rd_measurements_data is None and self.current_sys_id:
            try:
                from shared.fjms_service import get_fjms_service
                fjms_svc = get_fjms_service()
                if fjms_svc.is_available():
                    self._rd_measurements_data = fjms_svc.get_measurements(self.current_sys_id)
            except Exception:
                pass  # Measurement query failed; try next source

        if self._rd_measurements_data:
            shelf = self.meta_mgr.get_meta_for_id(self.current_sys_id)[0] if self.current_sys_id else ''
            _side = 'recto' if (self.current_p_num or 1) == 1 else 'verso'
            from desktop.dialogs_scholarly import FjmsMeasurementsDialog
            dlg = FjmsMeasurementsDialog(
                self._rd_measurements_data,
                sys_id=self.current_sys_id or '',
                shelfmark=shelf,
                parent=self,
                image_side=_side,
            )
            dlg.exec()

    def toggle_external_viewer(self, checked):
        self.external_pane.setVisible(checked)
        if checked:
            QTimer.singleShot(0, self.sync_external_view)

    def on_enriched_data_loaded(self, sid, meta):
        if not meta: return
        # Verify this data is for the currently displayed result to prevent race conditions
        if sid != self.current_sys_id:
            return
        if self.current_sys_id not in self.meta_mgr.nli_cache: return

        # 1. Update Image Label
        fl_digits = re.sub(r"\D", "", str(self.current_fl_id or ""))
        canvas_map = meta.get('canvas_map', {})
        label = canvas_map.get(fl_digits)
        self.lbl_img_label.setText(f"({label})" if label else "")

        # Check for Oxford Part metadata
        oxford_part_id = meta.get('oxford_part_id')
        part_meta = None
        if oxford_part_id:
            part_meta = self.meta_mgr.get_part_metadata(oxford_part_id)
        elif self.current_sys_id:
            # Check if this folio belongs to a Part
            part_id = self.meta_mgr.get_part_for_folio(self.current_sys_id)
            if part_id:
                oxford_part_id = part_id
                part_meta = self.meta_mgr.get_part_metadata(part_id)

        shelfmark = meta.get('shelfmark') or self.meta_mgr.get_meta_for_id(sid)[0]
        # 2. Populate External / Image Viewer
        has_images = bool(meta.get('images_nli') or meta.get('images_ext'))
        _prev_img_visible = self.btn_toggle_image.isChecked()

        self.btn_toggle_image.setVisible(has_images)

        if has_images:
            # Show viewer by default
            self.external_pane.setVisible(True)
            self.btn_toggle_image.setChecked(True)

            self.lbl_ext_attr.setVisible(False)
            self.txt_ext_meta.setHtml("")
            self.txt_ext_meta.setVisible(False)

            # Load images into widget
            if meta.get('external_provider') == 'katz':
                self.ms_viewer.set_katz_page(meta, self.current_fl_id, self.current_p_num,
                                             metadata_only=self.current_metadata_only)
            else:
                folio_num = _get_folio_number_from_shelfmark(shelfmark)
                side_offset = 1 if (self.current_internal_idx or 0) % 2 == 1 else 0
                initial_idx = _get_folio_image_index(
                    meta,
                    folio_num if folio_num is not None else self.current_p_num,
                    side_offset=side_offset
                )
                self.ms_viewer.load_images(meta, initial_idx, target_folio=folio_num)

            # Preserve user's image toggle preference across navigation
            if not _prev_img_visible:
                self.btn_toggle_image.setChecked(False)
                self.external_pane.setVisible(False)
        else:
            self.external_pane.setVisible(False)
            self.btn_toggle_image.setChecked(False)

        for button in (self.btn_external_link, self.btn_compact_library_link):
            button.set_record(
                meta, part_meta=part_meta, shelfmark=shelfmark,
                position=lambda: {
                    'page_num': self.current_p_num or 1, 'total_pages': self.current_total_pages,
                    'folio_offset': resolve_volume_suffix(sid, self.current_volume_ie) - 1,
                },
            )

        # 3. Populate bibliography buttons (before early-return guard)
        marc = meta.get('marc', {})
        fjms_bib = meta.get('bibliography', [])
        marc_bib = marc.get('bibliography', [])
        if fjms_bib:
            self._rd_fjms_bib = fjms_bib
            lbl = f"{tr('Bib FJMS')} ({len(fjms_bib)})"
            self.btn_rd_bib_fjms.setText(lbl)
            self.btn_rd_bib_fjms.setToolTip(tr("Bibliography FJMS"))
            self.btn_rd_bib_fjms.setVisible(True)
            if hasattr(self, 'btn_compact_bib_fjms'):
                self.btn_compact_bib_fjms.setText(lbl)
                self.btn_compact_bib_fjms.setToolTip(tr("Bibliography FJMS"))
                self.btn_compact_bib_fjms.setVisible(True)
        if marc_bib:
            self._rd_marc_bib = marc_bib
            lbl = f"{tr('Bib Ktiv')} ({len(marc_bib)})"
            self.btn_rd_bib_nli.setText(lbl)
            self.btn_rd_bib_nli.setToolTip(tr("Bibliography Ktiv"))
            self.btn_rd_bib_nli.setVisible(True)
            if hasattr(self, 'btn_compact_bib_nli'):
                self.btn_compact_bib_nli.setText(lbl)
                self.btn_compact_bib_nli.setToolTip(tr("Bibliography Ktiv"))
                self.btn_compact_bib_nli.setVisible(True)

        # Catalog Records button
        # Detail is fetched lazily on button click, not during page load
        self._rd_catalog_detail = None
        try:
            from shared.fjms_service import get_fjms_service
            fjms_svc = get_fjms_service()
            if fjms_svc.is_available():
                source_names = fjms_svc.get_source_names(self.current_sys_id)
                catalog_count = len(source_names)
                self.btn_rd_catalog.setText(f"{tr('Catalog')} ({catalog_count})")
                self.btn_rd_catalog.setEnabled(catalog_count > 0)
                self.btn_rd_catalog.setVisible(True)
                if hasattr(self, 'btn_compact_catalog'):
                    self.btn_compact_catalog.setText(f"{tr('Catalog')} ({catalog_count})")
                    self.btn_compact_catalog.setToolTip(tr("Catalog Records"))
                    self.btn_compact_catalog.setEnabled(catalog_count > 0)
                    self.btn_compact_catalog.setVisible(True)
        except Exception:
            self.btn_rd_catalog.setVisible(False)  # Feature check failed; hide button
            if hasattr(self, 'btn_compact_catalog'):
                self.btn_compact_catalog.setVisible(False)

        # Measurements button (lazy check via has_measurements)
        self._rd_measurements_data = None
        try:
            from shared.fjms_service import get_fjms_service
            fjms_svc_m = get_fjms_service()
            has_m = fjms_svc_m.is_available() and fjms_svc_m.has_measurements(self.current_sys_id)
            if has_m:
                self.btn_rd_measurements.setVisible(True)
                self.btn_rd_measurements.setEnabled(True)
                self.btn_rd_measurements.setText(tr('Measurements'))
                if hasattr(self, 'btn_compact_measurements'):
                    self.btn_compact_measurements.setVisible(True)
                    self.btn_compact_measurements.setText(tr('Meas.'))
            else:
                self.btn_rd_measurements.setVisible(False)
                if hasattr(self, 'btn_compact_measurements'):
                    self.btn_compact_measurements.setVisible(False)
        except Exception as e:
            import traceback
            traceback.print_exc()
            self.btn_rd_measurements.setVisible(False)
            if hasattr(self, 'btn_compact_measurements'):
                self.btn_compact_measurements.setVisible(False)

        # 4. Build Extended Info HTML (Text)
        # Store enrichment meta for translate badge rebuild
        self._rd_enrichment_meta = {**meta, '_part_id': oxford_part_id, '_part_meta': part_meta}

        html = self._rd_build_extended_html(meta, oxford_part_id, part_meta)
        if html is None:
            self.btn_ext_info.setVisible(False)
            if hasattr(self, 'btn_compact_ext_info'):
                self.btn_compact_ext_info.setVisible(False)
            return
        self.txt_extended_info.setHtml(html)
        self.btn_ext_info.setVisible(True)
        if hasattr(self, 'btn_compact_ext_info'):
            self.btn_compact_ext_info.setVisible(True)
        # Store flag so PGP late-arrival handler knows enriched data was processed
        self._rd_enriched_data_loaded = True

        # Title display: use libraries_translations.db for clean split title
        _display_title = _resolve_display_title(
            self.current_sys_id, meta.get('title', ''), marc.get('english_title', '')
        )
        _set_label_with_tooltip(self.lbl_title, _display_title)
        shelf = meta.get('shelfmark')
        if shelf and shelf != "Unknown":
            # Try CSV library_code first, then MARC as fallback
            library_code = self.meta_mgr.get_library_for_id(self.current_sys_id)
            if library_code:
                library = get_library_display(library_code, short=False)
            else:
                library = marc.get('current_owner', '')
            if library:
                shelf = f"{library} | {shelf}"
            # Add Part info to shelfmark if available
            if oxford_part_id:
                # Pass the raw shelfmark so a whole-codex Part ID ("MS. Heb. g. 2")
                # labels the record's folio ("fol. 27") instead of a bare "[part]".
                part_label = self.meta_mgr.codico_mgr.get_part_label(
                    oxford_part_id, meta.get('shelfmark'))
                if part_label:
                    shelf = f"{shelf} [{part_label}]"
            self.lbl_shelf.setText(shelf)
            if hasattr(self, 'lbl_compact_shelf'):
                self.lbl_compact_shelf.setText(shelf)

        thumb_url = meta.get('thumb_url')
        if thumb_url and thumb_url != getattr(self, 'current_thumb_url', None):
            self.fetch_image(self.current_sys_id, meta)

        # Auto-translate fields on initial load if translations are ON
        if load_app_config().get('show_translations', False):
            self._rd_auto_translate_all()

    def sync_external_view(self):
        meta = self.meta_mgr.nli_cache.get(self.current_sys_id, {})
        if not meta:
            return
        if meta.get('external_provider') == 'katz':
            self.ms_viewer.set_katz_page(meta, self.current_fl_id, self.current_p_num,
                                         metadata_only=self.current_metadata_only)
            return
        shelfmark = meta.get('shelfmark') or self.meta_mgr.get_meta_for_id(self.current_sys_id)[0]
        folio_num = _get_folio_number_from_shelfmark(shelfmark)
        side_offset = 1 if (self.current_internal_idx or 0) % 2 == 1 else 0

        # Use viewer's images (may include dynamic images added by load_images)
        viewer_images = getattr(self.ms_viewer, 'images_ext', None)
        if viewer_images:
            idx = _get_folio_image_index(
                {'images_ext': viewer_images},
                folio_num if folio_num is not None else self.current_p_num,
                side_offset=side_offset
            )
            self.ms_viewer.set_page(idx)

    def on_metadata_loaded(self, request_id, meta):
        if request_id != self.current_meta_request:
            return
        self.apply_metadata(meta or {})

    @staticmethod
    def _wait_or_terminate_thread(thread, timeout_ms=2000):
        """Wait for a QThread to finish; terminate as last resort."""
        thread.cancel()
        if not thread.wait(timeout_ms):
            logger.warning("Image thread did not finish in %dms, terminating", timeout_ms)
            thread.terminate()
            thread.wait()

    def cancel_image_thread(self):
        img_thread = getattr(self, 'img_thread', None)
        if img_thread and img_thread.isRunning():
            self._wait_or_terminate_thread(img_thread)

        if getattr(self, 'ext_img_thread', None) and self.ext_img_thread.isRunning():
            self._wait_or_terminate_thread(self.ext_img_thread)

    def fetch_image(self, sys_id, meta=None):
        self.cancel_image_thread()
        self.lbl_thumb.setText(tr("Loading..."))
        self.lbl_thumb.setPixmap(QPixmap())

        # Ensure we look at the global cache which acts as the "Source of Truth"
        if not meta:
            meta = self.meta_mgr.nli_cache.get(sys_id)
        if meta and bodleian_cache_needs_refresh(self.meta_mgr, sys_id, meta):
            self.lbl_thumb.setText(tr("No Preview"))
            return  # enrichment will supply the current part's thumbnail

        # Retrieve the URL that MetadataManager logic (XML 907 $d) has determined
        thumb_url = meta.get('thumb_url') if meta else None

        if thumb_url:
            self.start_download(sys_id, thumb_url)
        else:
            # If meta exists but no thumb_url, it means no representative image found
            if meta:
                self.lbl_thumb.setText(tr("No Preview"))
            else:
                self.lbl_thumb.setText(tr("Waiting..."))

        def worker(target_sid=sys_id):
            url = self.meta_mgr.get_thumbnail(target_sid)
            try:
                self.thumb_resolved.emit(target_sid, url)
            except RuntimeError:
                pass  # dialog deleted after close; the answer has no home

        threading.Thread(target=worker, daemon=True).start()

    def _on_thumb_resolved(self, sid, thumb_url):
        if sid != self.current_sys_id:
            return
        if thumb_url:
            self.start_download(sid, thumb_url)
        else:
            self.on_img_failed()

    def start_download(self, sid, thumb_url):
        if sid != self.current_sys_id:
            return

        self.current_thumb_url = thumb_url
        self.cancel_image_thread()

        if not thumb_url:
            self.on_img_failed()
            return

        self.img_thread = ImageLoaderThread(thumb_url)
        self.img_thread.image_loaded.connect(self.on_img_loaded)
        self.img_thread.load_failed.connect(self.on_img_failed)
        self.img_thread.start()

    def on_img_loaded(self, image):
        pix = QPixmap.fromImage(image)
        scaled = pix.scaled(self.lbl_thumb.size(), Qt.AspectRatioMode.KeepAspectRatio, Qt.TransformationMode.SmoothTransformation)
        self.lbl_thumb.setPixmap(scaled)
        self.lbl_thumb.setText("")

    def on_img_failed(self):
        self.lbl_thumb.setPixmap(QPixmap())
        self.lbl_thumb.setText(tr("No Preview"))

    def reject(self):                       # Esc; the X comes here after closeEvent
        if edit_mode.leave_viewer(self):
            super().reject()

    def closeEvent(self, event):
        if not edit_mode.leave_viewer(self):     # a text being edited, and "Keep editing"
            event.ignore()
            return
        try:
            if hasattr(self, 'meta_mgr'):
                self.meta_mgr.save_caches()
                logger.info("Metadata caches flushed to disk on exit.")
        except Exception as e:
            logger.error("Failed to save metadata caches on exit: %s", e)

        # 2. Stop ResultDialog-owned worker threads -- idempotent with the
        # `finished` handler, which covers the paths closeEvent never sees.
        try:
            self._teardown_workers()
        finally:
            super().closeEvent(event)

    def _teardown_workers(self):
        """Stop every worker this dialog owns. Idempotent, and run on EVERY
        termination path: closeEvent (the X button, close()) AND `finished`
        (Esc, reject, accept, done), which never reaches closeEvent.

        The main window used to own this dialog, so a worker that
        outlived an Esc was harmless -- the C++ object lived until app exit.
        Now the host deleteLater()s the viewer right after `finished`, and a
        manuscript-image callback arriving afterwards would touch deleted
        widgets."""
        if getattr(self, '_workers_torn_down', False):
            return
        self._workers_torn_down = True
        # Each step is guarded on its own: one worker that fails to stop must
        # not skip the others, or the viewer's _closing flag would never be set.
        for attr in ('enrich_worker', '_rd_pgp_worker', 'preload_meta_worker'):
            try:
                worker = getattr(self, attr, None)
                if worker and worker.isRunning():
                    worker.requestInterruption()
                    if not worker.wait(2000):
                        worker.terminate()
                        worker.wait()
            except Exception:  # noqa: BLE001
                logger.exception("ResultDialog: could not stop %s", attr)

        # The catalogue pane's lookups (_show_catalogue_found): a late answer must not reach a
        # deleted viewer.
        try:
            queue = getattr(self, '_rd_found_queue', None)
            if queue is not None:
                queue.stop()
        except Exception:  # noqa: BLE001
            logger.exception("ResultDialog: could not stop the catalogue lookups")

        # Stop dialog's own thumbnail image loaders (img_thread, ext_img_thread)
        try:
            self.cancel_image_thread()
        except Exception:  # noqa: BLE001
            logger.exception("ResultDialog: could not stop the image loaders")

        try:
            if getattr(self, 'rd_word_places', None) is not None:
                self.rd_word_places.stop()
        except Exception:  # noqa: BLE001
            logger.exception("ResultDialog: could not stop the word places")

        # Stop manuscript viewer image threads (sets its _closing flag, so
        # a late loader result is dropped instead of drawn)
        try:
            if getattr(self, 'ms_viewer', None):
                self.ms_viewer.stop_threads()
        except Exception:  # noqa: BLE001
            logger.exception("ResultDialog: could not stop the manuscript viewer")

        try:
            # Fully discard this dialog's transient
            # render scope so a late worker result cannot write into the closed dialog's ms_viewer,
            # the retained callbacks (closing over this dialog + viewer) are released, AND the
            # scope's debounce/watchdog QTimer dict entries are removed (not just stopped -- they
            # would otherwise accumulate one pair per opened PDF dialog for the app session).
            # Idempotent with _on_pdf_dialog_finished.
            ctrl = self._pdf_controller()
            if ctrl is not None:
                ctrl.discard_scope(self._pdf_scope)
        except Exception:  # noqa: BLE001
            pass

    def _on_dialog_finished_teardown(self, _result):
        self._teardown_workers()

    # ------------------------------------------------------------------
    # LOCAL PDF image rendering helpers
    # ------------------------------------------------------------------

    def _pdf_controller(self):
        """Return the shared PdfImageController from the parent app, or None."""
        app = getattr(self, '_app', None)
        return getattr(app, '_pdf_image_controller', None) if app else None

    def _is_current_hit_local(self) -> bool:
        """Return True iff the current hit is a LOCAL indexed result."""
        try:
            from shared.local_sys_id import is_local_sys_id as _is_local
            return bool(
                self.current_sys_id
                and _is_local(self.current_sys_id)
                and getattr(self, '_app', None)
            )
        except Exception:  # noqa: BLE001
            return False

    def _render_local_pdf_image(self):
        """If the current hit is a LOCAL PDF, reveal the
        external pane and request a render of the current page.

        Called from load_local_page's SUCCESS path only (single source of truth
        for the shown LOCAL page). Does NOT cancel;
        non-PDF/non-LOCAL cancellation is handled by load_result_by_index +
        dialog teardown.
        """
        controller = self._pdf_controller()
        fp = getattr(self, '_rd_local_filepath', None)
        if controller is None or not self._is_current_hit_local() or not controller.is_pdf(fp):
            return  # non-LOCAL or non-PDF LOCAL: nothing to render (cancel handled elsewhere)
        sys_id = self.current_sys_id
        page_num = self.current_p_num or 1
        # Reveal the pane and keep the toggle usable for PDFs.
        self.external_pane.setVisible(True)
        self.btn_toggle_image.setVisible(True)
        self.btn_toggle_image.setChecked(True)
        # Hide the "External Viewer" header label (matches the
        # Genizah image path). The page image speaks for itself;
        # the redundant header was the only thing distinguishing the LOCAL
        # PDF pane from the Genizah image pane.
        self.lbl_ext_attr.setVisible(False)
        self.txt_ext_meta.setHtml("")
        self.txt_ext_meta.setVisible(False)
        controller.request(
            self._pdf_scope,
            sys_id,
            page_num,
            fp,
            on_image=lambda img: self.ms_viewer.display_image(img),
            on_placeholder=lambda text: self.ms_viewer.scroll_area.set_status_message(text),
        )

    def _cancel_local_pdf_image(self):
        """Invalidate any in-flight render for THIS dialog
        so a late success cannot write a stale image into ms_viewer, and hide the pane.

        Uses cancel (not discard_scope) because the dialog scope is still live and
        may be re-requested when the user navigates back to a LOCAL PDF result.
        """
        controller = self._pdf_controller()
        if controller is not None:
            controller.cancel(self._pdf_scope, silent=True)
        try:
            self.external_pane.setVisible(False)
            self.btn_toggle_image.setVisible(False)
        except Exception:  # noqa: BLE001
            pass

    def _on_pdf_dialog_finished(self, _result):
        """On any dialog termination (accept/reject/done/Esc),
        fully discard this dialog's transient render scope so a late worker result cannot
        write into the closed dialog's ms_viewer AND the scope's debounce/watchdog QTimer
        dict entries are removed (not just stopped). Idempotent with the closeEvent discard.
        """
        controller = self._pdf_controller()
        if controller is not None:
            try:
                controller.discard_scope(self._pdf_scope)
            except Exception:  # noqa: BLE001
                pass

    def open_catalog(self):
        # Synthetic sys_ids skip the NLI catalog page (no Alma record)
        if self.current_sys_id and not is_synthetic_sys_id(self.current_sys_id):
            QDesktopServices.openUrl(QUrl(f"https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/itempage?vid=KTIV&scope=KTIV&docId=PNX_MANUSCRIPTS{self.current_sys_id}"))

    def open_viewer(self):
        # Synthetic sys_ids skip the NLI viewer (no Alma record)
        if self.current_sys_id and not is_synthetic_sys_id(self.current_sys_id):
            # Use docid query param (not hash fragment) — hash-based URLs fail on direct navigation
            docid = f"PNX_MANUSCRIPTS{self.current_sys_id}-1"
            if self.current_fl_id:
                docid += f",FL{self.current_fl_id}"
            QDesktopServices.openUrl(QUrl(f"https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/viewerpage?vid=MANUSCRIPTS&docid={docid}"))

