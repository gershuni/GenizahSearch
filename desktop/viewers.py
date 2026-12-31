"""Image viewer widgets extracted from genizah_app.py (v7.9 decomposition)."""

import html
import re

from PyQt6.QtWidgets import (
    QApplication, QFileDialog, QFrame,
    QGraphicsPixmapItem, QGraphicsScene, QGraphicsSimpleTextItem,
    QGraphicsView, QHBoxLayout, QLabel, QMainWindow, QMenu, QMessageBox,
    QPushButton, QScrollArea, QSlider, QVBoxLayout, QWidget,
)
from PyQt6.QtCore import QEvent, Qt, QRectF, QTimer, QUrl, pyqtSignal
from PyQt6.QtGui import (
    QColor, QDesktopServices, QFont, QImage, QPainter, QPalette, QPixmap, QTransform,
)
from PyQt6 import sip

from genizah_core import Config, get_logger, tr
from desktop import theme
from desktop.image_loader import ImageLoaderThread, is_on_disk, memory_image
from desktop.widgets import LibraryLinkButton, map_matching_image_index
from desktop.widgets.flow_layout import FlowWidget, flow_group
from desktop.widgets.icons import IconLabel, set_icon
from desktop.widgets.list_switch import ListSwitch
from shared.codicological import bodleian_image_link_items, get_bodleian_links
from shared.same_manuscript import with_pages
from shared.synthetic_sys_id import is_synthetic_sys_id
from shared.url_hosts import (CAMBRIDGE_HOSTS, MANCHESTER_HOSTS, OXFORD_HOSTS, PRINCETON_HOSTS,
                              is_on_host)

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Helper functions used by viewer classes
# ---------------------------------------------------------------------------

def _make_scrollable_row(layout: QHBoxLayout) -> QScrollArea:
    """Wrap a QHBoxLayout in a horizontal QScrollArea so it can shrink freely in a splitter."""
    container = QWidget()
    container.setLayout(layout)
    scroll = QScrollArea()
    scroll.setWidget(container)
    scroll.setWidgetResizable(True)
    scroll.setFrameShape(QFrame.Shape.NoFrame)
    scroll.setVerticalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
    scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)
    # Derive height from content sizeHint + room for thin scrollbar, DPI-safe
    hint_h = container.sizeHint().height()
    scroll.setFixedHeight(hint_h + 8)  # 8px for the thin scrollbar when visible
    scroll.setStyleSheet("QScrollBar:horizontal { height: 6px; }")
    return scroll


def _generate_oxford_dynamic_url(oxford_part_id, folio_num, side='a'):
    """Generate dynamic Oxford image URL for a folio not in the database.

    Args:
        oxford_part_id: Part ID like "MS. Heb. f. 21/1"
        folio_num: Folio number (e.g., 21)
        side: 'a' for recto, 'b' for verso

    Returns URL string or None if generation not possible.
    """
    if not oxford_part_id:
        return None

    match = re.match(r'^MS\.?\s*Heb\.?\s*([a-z])\.?\s*(\d+)', oxford_part_id, re.IGNORECASE)
    if not match:
        return None

    letter, volume = match.groups()
    return f"https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_{letter}_{volume}_{folio_num}{side}.jpg"


# ---------------------------------------------------------------------------
# Viewer classes (ordered by dependency: base -> composite)
# ---------------------------------------------------------------------------

#: An image list that did not come is asked for again after NLI's failure is forgotten
#: (``MetadataManager._NLI_FAIL_TTL``, a minute), so many times (the website's OUTAGE_AUTO_RETRIES).
LIST_RETRY_MS, LIST_RETRIES = 61_000, 5
_IMAGE_EXTENSIONS = ('.png', '.jpg', '.jpeg', '.bmp')


def image_save_path(path: str, chosen_filter: str = '') -> str:
    """``path`` with the extension of the chosen filter (PNG unless JPEG or BMP was
    chosen) when the user typed none of the image extensions."""
    if path.lower().endswith(_IMAGE_EXTENSIONS):
        return path
    f = (chosen_filter or '').upper()
    ext = '.jpg' if f.startswith('JPEG') else '.bmp' if f.startswith('BMP') else '.png'
    return path + ext


# The ground around a picture and the colour of a message drawn on it, in either theme: dark as it
# always was, and in a light window the pale slate of the Joins Lab's own picture boxes. It was
# #222 on every theme, a near-black block in a light window.
_IMAGE_GROUND_DARK = ("#222222", "#ffffff")
_IMAGE_GROUND_LIGHT = ("#e2e8f0", "#334155")


def image_ground_colors(widget, always_dark: bool = False) -> tuple:
    """(ground, message) for a picture in ``widget``'s window: dark when the window is dark (the
    app's own test, genizah_app.py), or when the surface is dark by design."""
    if always_dark or widget.palette().color(QPalette.ColorRole.Window).lightness() < 128:
        return _IMAGE_GROUND_DARK
    return _IMAGE_GROUND_LIGHT


class _Message(QGraphicsSimpleTextItem):
    """What a view says in its image's place: in the middle of the view, over as many lines as it needs, and
    in the program's own text size."""

    def __init__(self, view):
        super().__init__()
        self._view = view

    def boundingRect(self):
        room = self._view.viewport().size()
        return QRectF(0, 0, room.width(), room.height())

    def paint(self, painter, _option, _widget=None):
        painter.setFont(self.font())
        painter.setPen(self.brush().color())
        painter.drawText(self.boundingRect().adjusted(8, 8, -8, -8),
                         int(Qt.AlignmentFlag.AlignCenter | Qt.TextFlag.TextWordWrap), self.text())


class ZoomableScrollArea(QGraphicsView):
    """A GraphicsView that supports hand-panning and wheel-zooming.

    Its ground follows the window's theme. ``always_dark`` is for the surface that is dark by
    design, its own controls drawn for it: the fullscreen window.
    """
    image_changed = pyqtSignal()        # another image, or none (desktop/word_places.py)
    tool_changed = pyqtSignal()         # ``tool`` is another one, or none
    zoomed = pyqtSignal()               # the image has another size in the view, or was turned by a quarter
    turned = pyqtSignal()               # it was turned, by whatever
    #: How far it can be zoomed: the view's pixels to one of the image's.
    zoom_range = (0.1, 5.0)
    #: The image can be moved past the view's edges, as long as so many pixels of it stay in sight, also when it is
    #: whole: for one that is laid beside another's (desktop/joins_pair.py). None: only as far as there is more of it.
    keeps_in_sight = None

    def __init__(self, parent=None, always_dark=False):
        super().__init__(parent)
        self._always_dark = always_dark
        self.tool = None                # what the pointer does on the image, when not to move it (take_tool)
        self.scene = QGraphicsScene(self)
        self.setScene(self.scene)

        self.setRenderHint(QPainter.RenderHint.Antialiasing)
        self.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        self.setDragMode(QGraphicsView.DragMode.ScrollHandDrag)
        self.setTransformationAnchor(QGraphicsView.ViewportAnchor.AnchorUnderMouse)
        self.setResizeAnchor(QGraphicsView.ViewportAnchor.AnchorUnderMouse)
        self.setFrameShape(QFrame.Shape.NoFrame)

        # Hide scrollbars but keep functionality
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setVerticalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)

        self._pixmap_item = QGraphicsPixmapItem()
        self._pixmap_item.setTransformationMode(Qt.TransformationMode.SmoothTransformation)
        self.scene.addItem(self._pixmap_item)

        self._msg_item = _Message(self)
        self._msg_item.setVisible(False)
        self.scene.addItem(self._msg_item)
        self._paint_ground()

        self._pixmap = None
        self._rotation = 0
        self._auto_fit_enabled = False

        # Image adjustment state
        self._brightness = 0      # -100..+100
        self._contrast = 0        # -100..+100
        self._gamma = 1.0         # 0.2..3.0
        self._invert = False
        self._adj_timer = None     # debounce timer for filter updates

        # Right-click context menu for copy/save
        self.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.customContextMenuRequested.connect(self._show_image_context_menu)

    def take_tool(self, tool):
        """*tool* has the pointer on this image from now on (Measure: desktop/image_measure.py); None: no tool.
        There is one at a time: the one before is told (``put_down``)."""
        before, self.tool = self.tool, tool
        if before is tool:
            return
        if before is not None:
            before.put_down()
        self.tool_changed.emit()

    def _paint_ground(self):
        """The ground and the message colour in the window's theme."""
        ground, message = image_ground_colors(self, self._always_dark)
        self.setBackgroundBrush(QColor(ground))
        self._msg_item.setBrush(QColor(message))

    def changeEvent(self, event):
        """Again when Windows switches between light and dark while the app runs."""
        super().changeEvent(event)
        if (event.type() == QEvent.Type.PaletteChange
                and getattr(self, "_msg_item", None) is not None
                and not sip.isdeleted(self._msg_item)):
            self._paint_ground()

    def _show_image_context_menu(self, pos):
        """Show context menu with Copy/Save options for the displayed image."""
        if not self._pixmap or self._pixmap.isNull():
            return
        menu = QMenu(self)
        act_copy = menu.addAction(tr("Copy Image"))
        act_save = menu.addAction(tr("Save Image As..."))
        action = menu.exec(self.mapToGlobal(pos))
        if action == act_copy:
            self._copy_image()
        elif action == act_save:
            self._save_image()

    def _copy_image(self):
        """Copy current image (with rotation) to clipboard."""
        pix = self._get_rotated_pixmap()
        if pix:
            QApplication.clipboard().setPixmap(pix)

    def _save_image(self):
        """Save current image (with rotation) to file."""
        pix = self._get_rotated_pixmap()
        if not pix:
            return
        path, chosen = QFileDialog.getSaveFileName(
            self, tr("Save Image As..."), "",
            "PNG (*.png);;JPEG (*.jpg *.jpeg);;BMP (*.bmp)")
        if not path:
            return
        path = image_save_path(path, chosen)
        # QPixmap.save reports a failure (a folder it cannot write, a locked file) only
        # by returning False; and without an extension it cannot pick a format at all.
        if not pix.save(path):
            QMessageBox.warning(self, tr("Save Image As..."),
                                tr("Could not save the image to {path}.").format(path=path))

    def _get_rotated_pixmap(self):
        """Return the current pixmap with adjustments and rotation applied (for export)."""
        if not self._pixmap or self._pixmap.isNull():
            return None
        # Apply image adjustments first
        adjusted = self._apply_adjustments_to_pixmap(self._pixmap)
        if self._rotation == 0:
            return adjusted
        transform = QTransform()
        transform.rotate(self._rotation)
        return adjusted.transformed(transform, Qt.TransformationMode.SmoothTransformation)

    def set_image(self, pixmap):
        self._pixmap = pixmap
        self._rotation = 0
        self._auto_fit_enabled = bool(pixmap)
        # Cancel any pending filter debounce timer from the previous image
        if self._adj_timer is not None:
            try:
                self._adj_timer.stop()
            except RuntimeError:
                pass
            self._adj_timer = None
        # Reset adjustments on new image (without triggering display update since we handle it below)
        self._brightness = 0
        self._contrast = 0
        self._gamma = 1.0
        self._invert = False

        # Guard against destroyed graphics items (async callback after widget close)
        if sip.isdeleted(self._msg_item) or sip.isdeleted(self._pixmap_item):
            return
        if self._pixmap_item.rotation():        # another image is upright, and drawn so
            self._pixmap_item.setRotation(0)
            self.turned.emit()

        if not pixmap or pixmap.isNull():
            self._pixmap_item.setVisible(False)
            self.set_status_message(tr("No Image"))
            self.image_changed.emit()
            return

        self._msg_item.setVisible(False)
        self._pixmap_item.setPixmap(pixmap)
        self._pixmap_item.setVisible(True)

        # Reset transform
        self.resetTransform()

        # Center item transform origin
        rect = QRectF(pixmap.rect())
        # Let scene grow automatically to fit rotated items
        self.scene.setSceneRect(QRectF())
        self._pixmap_item.setPos(0, 0)
        self._pixmap_item.setTransformOriginPoint(rect.center())
        self._sync_scene_rect()

        if not self._apply_fit_to_viewport():
             self.centerOn(self._pixmap_item)
        self.image_changed.emit()

    def _sync_scene_rect(self, zoom=None):
        """The view scrolls over the image alone. The scene's own rect only grows (every image
        and message it ever held), so a fitted image landed off centre, and a page's preview
        and its sharp image at different places: the image seemed to jump."""
        if self._pixmap and not self._pixmap.isNull() and not sip.isdeleted(self._pixmap_item):
            rect = self._pixmap_item.sceneBoundingRect()
            if self.keeps_in_sight is not None:
                zoom, room = zoom or self.transform().m11(), self.viewport().size()
                across, down = (max(0.0, side - self.keeps_in_sight) / zoom for side in (room.width(), room.height()))
                rect.adjust(-across, -down, across, down)
            self.setSceneRect(rect)

    def set_status_message(self, text):
        if sip.isdeleted(self._msg_item) or sip.isdeleted(self._pixmap_item):
            return
        self._pixmap_item.setVisible(False)
        self._msg_item.setText(text)
        self._msg_item.setFont(QFont("Arial", round(theme.text_pt(7))))      # 16 pt in the usual size
        self._msg_item.setVisible(True)
        self._update_text_pos()

    def _says(self):
        """A message is in the image's place."""
        return not sip.isdeleted(self._msg_item) and self._msg_item.isVisible()

    def _update_text_pos(self):
        """The message over the whole view, at the size of its letters: the last image was fitted, and in its
        scale "No image" could hardly be read."""
        if self._says():
            self._msg_item.prepareGeometryChange()
            self.resetTransform()
            self.setSceneRect(self._msg_item.boundingRect())
            self.viewport().update()

    def set_rotation(self, angle: float):
        """Set absolute rotation (degrees clockwise) and update view."""
        self._rotation = angle % 360 if angle is not None else 0
        self._pixmap_item.setRotation(self._rotation)
        self._sync_scene_rect()
        self.turned.emit()

    def rotate_view(self, degrees):
        """Add degrees to current rotation and update."""
        self._rotation = (self._rotation + degrees) % 360
        self._pixmap_item.setRotation(self._rotation)
        self._sync_scene_rect()
        self.zoomed.emit()
        self.turned.emit()

    def wheelEvent(self, event):
        if event.modifiers() & Qt.KeyboardModifier.ControlModifier:
            # Ctrl+wheel: zoom
            self._auto_fit_enabled = False
            delta = event.angleDelta().y()
            factor = 1.1 if delta > 0 else 0.9
            self._apply_zoom(factor)
            event.accept()
        else:
            # Plain wheel: propagate to parent for normal scrolling
            event.ignore()

    def zoom_in(self):
        self._auto_fit_enabled = False
        self._apply_zoom(1.2)

    def zoom_out(self):
        self._auto_fit_enabled = False
        self._apply_zoom(0.8)

    def _apply_zoom(self, factor):
        if self._says():
            return
        current_scale = self.transform().m11()
        new_scale = current_scale * factor

        # Clamp zoom level
        least, most = self.zoom_range
        if new_scale < least:
            factor = least / current_scale
        elif new_scale > most:
            factor = most / current_scale

        if self.keeps_in_sight is not None and factor < 1:
            self._sync_scene_rect(current_scale * factor)       # first the room, or the image would be moved
        self.scale(factor, factor)
        if self.keeps_in_sight is not None:
            self._sync_scene_rect()
        self.zoomed.emit()

    def fit_zoom(self):
        """The zoom at which the image, as it is turned, is whole in the view: what ``_apply_fit_to_viewport`` gives."""
        image, room = self._pixmap_item.sceneBoundingRect(), self.viewport().size()
        return max(1e-3, 0.95 * min((room.width() - 4) / image.width(), (room.height() - 4) / image.height()))

    def zoom_to(self, zoom, whole=False):
        """The image at *zoom* (as ``zoom_range``), about the middle of what is seen of it; *whole*: the image itself in
        the middle. Set from outside the view: it is fitted to the view no more."""
        self._auto_fit_enabled = False
        anchor = self.transformationAnchor()
        self.setTransformationAnchor(QGraphicsView.ViewportAnchor.AnchorViewCenter)
        self._apply_zoom(zoom / self.transform().m11())
        self.setTransformationAnchor(anchor)
        if whole:
            self.centerOn(self._pixmap_item)

    def resizeEvent(self, event):
        super().resizeEvent(event)
        if self._says():
            self._update_text_pos()
        elif self._auto_fit_enabled:
            self._apply_fit_to_viewport()
        elif self.keeps_in_sight is not None:
            self._sync_scene_rect()

    def _apply_fit_to_viewport(self):
        if not self._pixmap or self._pixmap.isNull():
            return False

        self._sync_scene_rect()
        self.fitInView(self._pixmap_item, Qt.AspectRatioMode.KeepAspectRatio)
        # Scale down a bit to have margins (the image, now smaller than the view, is centred by
        # the view's alignment: it scrolls over the image alone, _sync_scene_rect)
        self.scale(0.95, 0.95)
        if self.keeps_in_sight is not None:
            self._sync_scene_rect()
            self.centerOn(self._pixmap_item)
        self.zoomed.emit()
        return True

    def set_adjustments(self, brightness=None, contrast=None, gamma=None, invert=None):
        """Update image adjustment values and schedule a filter update."""
        if brightness is not None: self._brightness = brightness
        if contrast is not None: self._contrast = contrast
        if gamma is not None: self._gamma = gamma
        if invert is not None: self._invert = invert
        self._schedule_filter_update()

    def _schedule_filter_update(self):
        """Debounce filter updates to 100ms for performance on large images."""
        if self._adj_timer is not None:
            try:
                self._adj_timer.stop()
            except RuntimeError:
                pass
        self._adj_timer = QTimer()
        self._adj_timer.setSingleShot(True)
        self._adj_timer.timeout.connect(self._apply_display_filters)
        self._adj_timer.start(80)

    def _build_lut(self):
        """Build a 256-entry lookup table for brightness/contrast/gamma/invert."""
        lut = bytearray(256)
        brightness_offset = self._brightness * 2.55
        contrast_factor = 1.0 + self._contrast / 100.0
        gamma_exp = 1.0 / self._gamma if self._gamma > 0 else 1.0
        for i in range(256):
            # Contrast around midpoint
            val = (i - 128) * contrast_factor + 128 + brightness_offset
            val = max(0.0, min(255.0, val))
            # Gamma
            if gamma_exp != 1.0:
                val = 255.0 * ((val / 255.0) ** gamma_exp)
            # Invert
            if self._invert:
                val = 255.0 - val
            lut[i] = int(max(0, min(255, round(val))))
        return lut

    def _apply_display_filters(self):
        """Apply brightness/contrast/gamma/invert to display via LUT on pixels."""
        if not self._pixmap or self._pixmap.isNull():
            return
        if sip.isdeleted(self._pixmap_item):
            return

        # If all defaults, show original
        if self._brightness == 0 and self._contrast == 0 and self._gamma == 1.0 and not self._invert:
            self._pixmap_item.setPixmap(self._pixmap)
            return

        lut = self._build_lut()
        img = self._pixmap.toImage().convertToFormat(QImage.Format.Format_ARGB32)
        w, h = img.width(), img.height()

        # Use bits() for fast pixel access
        ptr = img.bits()
        if ptr is None:
            return
        ptr.setsize(h * img.bytesPerLine())
        data = bytearray(ptr)

        bpl = img.bytesPerLine()
        for y in range(h):
            offset = y * bpl
            for x in range(w):
                idx = offset + x * 4
                # ARGB32: B, G, R, A (little-endian on Windows)
                data[idx] = lut[data[idx]]         # B
                data[idx + 1] = lut[data[idx + 1]] # G
                data[idx + 2] = lut[data[idx + 2]] # R
                # Alpha (idx+3) unchanged

        result_img = QImage(bytes(data), w, h, bpl, QImage.Format.Format_ARGB32).copy()
        self._pixmap_item.setPixmap(QPixmap.fromImage(result_img))

    def _apply_adjustments_to_pixmap(self, pixmap):
        """Apply current adjustments to a pixmap and return the result. Used for export."""
        if self._brightness == 0 and self._contrast == 0 and self._gamma == 1.0 and not self._invert:
            return pixmap

        lut = self._build_lut()
        img = pixmap.toImage().convertToFormat(QImage.Format.Format_ARGB32)
        w, h = img.width(), img.height()

        ptr = img.bits()
        if ptr is None:
            return pixmap
        ptr.setsize(h * img.bytesPerLine())
        data = bytearray(ptr)

        bpl = img.bytesPerLine()
        for y in range(h):
            offset = y * bpl
            for x in range(w):
                idx = offset + x * 4
                data[idx] = lut[data[idx]]
                data[idx + 1] = lut[data[idx + 1]]
                data[idx + 2] = lut[data[idx + 2]]

        result_img = QImage(bytes(data), w, h, bpl, QImage.Format.Format_ARGB32).copy()
        return QPixmap.fromImage(result_img)

    def reset_adjustments(self):
        """Reset all image adjustments to defaults."""
        self._brightness = 0
        self._contrast = 0
        self._gamma = 1.0
        self._invert = False
        if not self._pixmap or self._pixmap.isNull():
            return
        if sip.isdeleted(self._pixmap_item):
            return
        self._pixmap_item.setPixmap(self._pixmap)

class FullscreenImageWindow(QMainWindow):
    """Borderless fullscreen window for manuscript image viewing.
    Supports zoom/pan, rotation, image adjustments, page navigation, Escape to close."""

    page_changed = pyqtSignal(int)  # emitted with delta (-1 or +1) when user navigates

    _BTN_STYLE = (
        "QPushButton { color: #ccc; background: #333; border: 1px solid #555; border-radius: 3px; padding: 2px; }"
        "QPushButton:hover { background: #444; color: white; }"
        "QPushButton:checked { background: #555; color: white; }"
    )

    def __init__(self, pixmap, parent_viewer=None):
        # Parent to the viewer's top-level window so modal dialogs (ResultDialog.exec())
        # don't block input to this fullscreen window
        parent_window = parent_viewer.window() if parent_viewer else None
        super().__init__(parent_window)
        self.setWindowFlags(
            Qt.WindowType.FramelessWindowHint | Qt.WindowType.Window)
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        self._parent_viewer = parent_viewer

        self.setStyleSheet("background: #111;")

        central = QWidget()
        self.setCentralWidget(central)
        layout = QVBoxLayout(central)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(0)

        # === Top toolbar ===
        top_bar_widget = QWidget()
        top_bar_widget.setLayoutDirection(Qt.LayoutDirection.LeftToRight)  # arrows are spatial, not semantic
        top_bar = QHBoxLayout(top_bar_widget)
        top_bar.setContentsMargins(10, 6, 10, 6)

        # Prev page button
        self._btn_prev = QPushButton("\u25c0")
        self._btn_prev.setFixedWidth(30)
        self._btn_prev.setStyleSheet(self._BTN_STYLE)
        self._btn_prev.setToolTip(tr("Previous image"))
        self._btn_prev.clicked.connect(lambda: self.page_changed.emit(-1))
        top_bar.addWidget(self._btn_prev)

        # Page info
        self._lbl_page = QLabel("")
        self._lbl_page.setStyleSheet("color: #aaa; font-size: 13px; margin: 0 6px;")
        top_bar.addWidget(self._lbl_page)

        # Next page button
        self._btn_next = QPushButton("\u25b6")
        self._btn_next.setFixedWidth(30)
        self._btn_next.setStyleSheet(self._BTN_STYLE)
        self._btn_next.setToolTip(tr("Next image"))
        self._btn_next.clicked.connect(lambda: self.page_changed.emit(1))
        top_bar.addWidget(self._btn_next)

        top_bar.addSpacing(15)

        # Zoom controls
        btn_zoom_out = QPushButton("-")
        btn_zoom_out.setFixedWidth(28)
        btn_zoom_out.setStyleSheet(self._BTN_STYLE)
        btn_zoom_out.setToolTip(tr("Zoom Out"))
        top_bar.addWidget(btn_zoom_out)
        btn_zoom_in = QPushButton("+")
        btn_zoom_in.setFixedWidth(28)
        btn_zoom_in.setStyleSheet(self._BTN_STYLE)
        btn_zoom_in.setToolTip(tr("Zoom In"))
        top_bar.addWidget(btn_zoom_in)

        top_bar.addSpacing(10)

        # Rotation controls
        btn_rot_left = QPushButton()
        set_icon(btn_rot_left, "rotate_left", label=False)
        btn_rot_left.setFixedWidth(28)
        btn_rot_left.setStyleSheet(self._BTN_STYLE)
        btn_rot_left.setToolTip(tr("Rotate Left 90\u00b0"))
        top_bar.addWidget(btn_rot_left)

        self._slider_rotation = QSlider(Qt.Orientation.Horizontal)
        self._slider_rotation.setRange(0, 360)
        self._slider_rotation.setValue(0)
        self._slider_rotation.setFixedWidth(120)
        self._slider_rotation.setToolTip(tr("Rotate image (0-360\u00b0)"))
        top_bar.addWidget(self._slider_rotation)

        btn_rot_right = QPushButton()
        set_icon(btn_rot_right, "rotate_right", label=False)
        btn_rot_right.setFixedWidth(28)
        btn_rot_right.setStyleSheet(self._BTN_STYLE)
        btn_rot_right.setToolTip(tr("Rotate Right 90\u00b0"))
        top_bar.addWidget(btn_rot_right)

        top_bar.addStretch()

        # Image adjustments
        for icon, tip, slider_cfg in [
            ("brightness_6", tr("Brightness"), {"range": (-100, 100), "val": 0, "w": 80}),
            ("contrast", tr("Contrast"), {"range": (-100, 100), "val": 0, "w": 80}),
            ("\u03b3", tr("Gamma"), {"range": (20, 300), "val": 100, "w": 80}),
        ]:
            lbl = QLabel(icon) if len(icon) == 1 else IconLabel(icon, tip=tip)
            lbl.setStyleSheet("color: #888; font-size: 14px;")
            lbl.setToolTip(tip)
            top_bar.addWidget(lbl)
            sl = QSlider(Qt.Orientation.Horizontal)
            sl.setRange(*slider_cfg["range"])
            sl.setValue(slider_cfg["val"])
            sl.setFixedWidth(slider_cfg["w"])
            top_bar.addWidget(sl)

        # Extract slider references (added in order: brightness, contrast, gamma)
        sliders = [w for w in [top_bar.itemAt(i).widget() for i in range(top_bar.count())]
                    if isinstance(w, QSlider) and w is not self._slider_rotation]
        self._sl_brightness = sliders[0]
        self._sl_contrast = sliders[1]
        self._sl_gamma = sliders[2]

        self._btn_invert = QPushButton()
        set_icon(self._btn_invert, "invert_colors", label=False)
        self._btn_invert.setCheckable(True)
        self._btn_invert.setFixedWidth(28)
        self._btn_invert.setToolTip(tr("Invert Colors"))
        self._btn_invert.setStyleSheet(self._BTN_STYLE)
        top_bar.addWidget(self._btn_invert)

        btn_reset = QPushButton()
        set_icon(btn_reset, "restart_alt", label=False)
        btn_reset.setFixedWidth(28)
        btn_reset.setToolTip(tr("Reset adjustments"))
        btn_reset.setStyleSheet(self._BTN_STYLE)
        top_bar.addWidget(btn_reset)

        top_bar.addSpacing(15)

        # Close button -- subtle, matching toolbar theme
        btn_close = QPushButton()
        set_icon(btn_close, "close", label=False)
        btn_close.setFixedSize(28, 28)
        btn_close.setStyleSheet(self._BTN_STYLE)
        btn_close.setToolTip(tr("Close fullscreen (Esc)"))
        btn_close.clicked.connect(self.close)
        top_bar.addWidget(btn_close)

        layout.addWidget(top_bar_widget)

        # === Image area ===
        self._scroll_area = ZoomableScrollArea(always_dark=True)
        layout.addWidget(self._scroll_area, 1)

        if pixmap and not pixmap.isNull():
            self._scroll_area.set_image(pixmap)

        # Wire zoom
        btn_zoom_out.clicked.connect(lambda: self._scroll_area.zoom_out())
        btn_zoom_in.clicked.connect(lambda: self._scroll_area.zoom_in())

        # Wire rotation
        self._slider_rotation.valueChanged.connect(
            lambda val: self._scroll_area.set_rotation(val))
        btn_rot_left.clicked.connect(lambda: self._adjust_rotation(-90))
        btn_rot_right.clicked.connect(lambda: self._adjust_rotation(90))

        # Wire adjustments
        self._sl_brightness.valueChanged.connect(
            lambda v: self._scroll_area.set_adjustments(brightness=v))
        self._sl_contrast.valueChanged.connect(
            lambda v: self._scroll_area.set_adjustments(contrast=v))
        self._sl_gamma.valueChanged.connect(
            lambda v: self._scroll_area.set_adjustments(gamma=v / 100.0))
        self._btn_invert.toggled.connect(
            lambda c: self._scroll_area.set_adjustments(invert=c))

        def _reset():
            self._sl_brightness.setValue(0)
            self._sl_contrast.setValue(0)
            self._sl_gamma.setValue(100)
            self._btn_invert.setChecked(False)
            self._scroll_area.reset_adjustments()
        btn_reset.clicked.connect(_reset)

        # Sync state from parent viewer
        if parent_viewer and hasattr(parent_viewer, 'scroll_area'):
            sa = parent_viewer.scroll_area
            self._sl_brightness.setValue(int(sa._brightness))
            self._sl_contrast.setValue(int(sa._contrast))
            self._sl_gamma.setValue(int(sa._gamma * 100))
            self._btn_invert.setChecked(sa._invert)
            if sa._rotation:
                self._turn_to(sa._rotation)

        self._update_page_label()
        scale = getattr(parent_viewer, 'image_scale', None)
        if scale is not None:
            scale.also_on(self._scroll_area)        # the scale bar, here too

    def _adjust_rotation(self, delta):
        self._turn_to((self._scroll_area._rotation + delta) % 360)

    def _turn_to(self, angle):
        """The slider goes by whole degrees; the image keeps the half it was given."""
        self._slider_rotation.setValue(int(angle))
        self._scroll_area.set_rotation(angle)

    def _update_page_label(self):
        if self._parent_viewer:
            idx = self._parent_viewer.current_idx
            total = len(self._parent_viewer.active_list)
            if total > 0:
                self._lbl_page.setText(f"{idx + 1} / {total}")
                self._btn_prev.setEnabled(idx > 0)
                self._btn_next.setEnabled(idx < total - 1)

    def set_image(self, pixmap):
        """Update the displayed image (called when page changes)."""
        if pixmap and not pixmap.isNull():
            b = self._sl_brightness.value()
            c = self._sl_contrast.value()
            g = self._sl_gamma.value()
            inv = self._btn_invert.isChecked()
            turned = self._scroll_area._rotation
            self._scroll_area.set_image(pixmap)
            if turned:
                self._scroll_area.set_rotation(turned)
            if b or c or g != 100 or inv:
                self._scroll_area.set_adjustments(
                    brightness=b, contrast=c, gamma=g / 100.0, invert=inv)
        self._update_page_label()

    def set_no_image(self, text):
        """The page turned to has no image: *text* in its place, never the last page's."""
        self._scroll_area.set_image(None)
        self._scroll_area.set_status_message(text)
        self._update_page_label()

    def keyPressEvent(self, event):
        key = event.key()
        if key == Qt.Key.Key_Escape:
            self.close()
        elif key in (Qt.Key.Key_Right, Qt.Key.Key_Down):
            self.page_changed.emit(1)
        elif key in (Qt.Key.Key_Left, Qt.Key.Key_Up):
            self.page_changed.emit(-1)
        else:
            super().keyPressEvent(event)

    def showFullScreen(self):
        super().showFullScreen()
        self.activateWindow()
        self.raise_()
        self.setFocus()


def with_oxford_folio(meta, images_ext, folio, index, side=0):
    """``(images_ext, index)`` with *folio* of an Oxford part among the images: when its list lacks the
    folio, its two sides are added and *index* is the recto, or the verso for *side* 1. One rule for the
    viewer and Browse's All pages (desktop/all_pages.py)."""
    if folio is None or not images_ext or any(image.get('folio_num') == folio for image in images_ext):
        return images_ext, index
    part, limits = meta.get('oxford_part_id', ''), (meta.get('oxford_part_metadata') or {}).get('folio_range', [])
    if not part or len(limits) < 2 or not limits[0] <= folio <= limits[1]:
        return images_ext, index
    sides = [(letter, _generate_oxford_dynamic_url(part, folio, letter)) for letter in 'ab']
    images_ext = images_ext + [{'label': f'{folio}{letter}', 'url': url, 'folio_num': folio, '_dynamic': True}
                               for letter, url in sides if url]
    return images_ext, len(images_ext) - 2 + side


def default_source(meta, images_ext, images_nli, external_provider):
    """'ext', 'nli' or None: the list ``load_images`` shows first. One rule with the Browse
    neighbour prefetch (desktop/browse_prefetch.py), which fetches that list's page.

    260419-cfx / 260421-aln: when external is misaligned with NLI (count OR per-position
    mismatch via classify_cambridge_alignment), default to NLI (transcription aligns with
    NLI canvases). Oxford is exempt -- it doesn't have a parallel NLI list in the same sense
    and its positional mapping is handled elsewhere. For non-CUL external providers
    (Manchester, JTS, non-CUL Cambridge) the alignment verdict is not computed; the legacy
    length check is kept as a defensive fallback.
    """
    if images_ext:
        align = (meta or {}).get('cambridge_alignment') or {}
        misaligned = align.get('verdict') == 'misaligned'
        legacy_count_mismatch = (not align and external_provider != "oxford" and images_nli
                                 and len(images_ext) != len(images_nli))
        if external_provider != "oxford" and images_nli and (misaligned or legacy_count_mismatch):
            return "nli"
        return "ext"
    return "nli" if images_nli else None


def detect_external_provider(meta):
    """The library of ``meta``'s external images (cambridge, oxford, manchester, jts, katz)."""
    # Check explicit provider from enrich_metadata (set for Manchester/JTS)
    if meta.get('external_provider'):
        return meta['external_provider']

    # Not the NLI catalogue's CUDL link (MARC 856): enrich_metadata folds it into
    # the record's one Cambridge decision, and sets external_provider when it holds.
    for img in meta.get('images_ext', []) or []:
        img_url = img.get('url', '')
        if is_on_host(img_url, CAMBRIDGE_HOSTS):
            return "cambridge"
        if is_on_host(img_url, OXFORD_HOSTS):
            return "oxford"
        if is_on_host(img_url, MANCHESTER_HOSTS):
            return "manchester"
        if is_on_host(img_url, PRINCETON_HOSTS):
            return "jts"

    # Check for Oxford Part ID
    if meta.get('oxford_part_id'):
        return "oxford"

    return None


def default_page_list(meta):
    """The image list ``load_images`` shows first for ``meta`` (without its Oxford
    dynamic folios)."""
    meta = meta or {}
    ext, nli = list(meta.get('images_ext') or []), list(meta.get('images_nli') or [])
    source = default_source(meta, ext, nli, detect_external_provider(meta))
    return ext if source == "ext" else nli if source == "nli" else []


def resolve_full_url(base_url):
    """The URL the viewer loads a page's sharp image from (2000 px for IIIF)."""
    if not base_url:
        return None
    if base_url.endswith('.jpg'):
        return base_url
    return f"{base_url}/full/2000,/0/default.jpg"


class CreditLine(QLabel):
    """The image's credit, and whose its scale is after it on the same line, where there is room for both: a second
    line would take the image's."""
    beside_shown = pyqtSignal(bool)         # there is room for it now, or not any more

    def __init__(self, text=""):
        super().__init__(text)
        self.beside = QLabel("", self)
        self.beside.hide()

    def say_beside(self, text):
        """*text* after the credit, '' for nothing; whether it is on show (then ``beside_shown``)."""
        self.beside.setText(f"\u00b7 {text}" if text else "")
        self._place()
        return not self.beside.isHidden()

    def _place(self):
        width, gap = self.beside.sizeHint().width(), 4
        said = self.fontMetrics().horizontalAdvance(self.text())
        after = (self.width() + said) // 2 + gap        # the credit is in the middle of its line
        self.beside.setGeometry(self.width() - after - width if self.isRightToLeft() else after, 0, width, self.height())
        shown = bool(self.beside.text() and self.text()) and after + width <= self.width()
        if shown == self.beside.isHidden():
            self.beside.setVisible(shown)
            self.beside_shown.emit(shown)

    def setText(self, text):  # noqa: N802 - Qt API
        super().setText(text)
        self._place()

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._place()


class ManuscriptViewerWidget(QWidget):
    """Reusable widget for displaying manuscript images with navigation."""
    _thumbnail_ready = pyqtSignal(QPixmap, int, int)  # pixmap, page_index, load_generation
    images_wanted = pyqtSignal(str)     # the image list of this manuscript, that did not come, is to be asked for again

    def __init__(self, parent=None):
        super().__init__(parent)
        self.images_nli = []
        self.images_ext = []
        self.active_list = []
        self.current_idx = 0
        self.katz_place = None  # (manuscript, page, the index of its image), from set_katz_page
        # Defined here, not first assigned in load_images: the attribution helper
        # reads it on the very first load -- an unset
        # attribute raised AttributeError before any image could appear.
        self.current_source = None
        # The page of the text beside the image, from 1 (0: the host does not say). NLI's images are
        # the pages', one for one: a page past its list has no image, not the last one's (set_page).
        self.text_page = 0
        # The image list did not come because the library is not answering: asked for again a minute
        # later (``images_wanted``), as many times as the website does.
        self._unanswered = False
        self._list_of = None         # the manuscript whose list is waited for
        self._list_retries = 0
        self._list_timer = QTimer(self)
        self._list_timer.setSingleShot(True)
        self._list_timer.setInterval(LIST_RETRY_MS)
        self._list_timer.timeout.connect(self._ask_for_the_list)
        # Last index the reader was on in each source, so switching away and back
        # RETURNS there instead of being re-derived by proportional scaling
        # (NLI index 1 of 2 scaled to image 163 of Oxford's 164).
        self._last_idx_by_source = {}
        # (source, index) the LAST source switch landed on. While the reader has not
        # navigated away from it, switching back may restore the remembered index;
        # any navigation invalidates it.
        self._last_switch_landed_at = None
        # folio_num each source was last showing, so the return path can go back
        # to that folio rather than a proportional guess.
        self._last_folio_by_source = {}
        self._nli_fallback_active = False  # 260421-aln: True when auto-flipped to NLI for a past-CUDL page
        # 260907: the Bodleian URL that last failed (offered as a link in the
        # notice strip), and whether the notice on screen describes only the
        # page that just failed (retired by the next image that renders).
        self._oxford_failed_url = ''
        self._notice_transient = False
        self._load_generation = 0  # increments on each set_page/load_images to reject stale callbacks
        self.loader_thread = None
        self.preload_worker = None
        self.preview_thread = None  # the page's small image (any IIIF library), before the sharp one
        self._wanted_page_url = None  # the page set_page shows or is loading (None: ask again)
        self._sharp_shown_gen = None  # the load generation whose sharp image is on screen
        self._inflight_threads = []  # Canceled-but-still-running QThreads kept alive until finished
        self.image_scale = None      # the scale bar and Measure, where the host gives them (desktop/image_scale.py)
        self.external_provider = None
        self._closing = False
        self._nli_silent = False
        self._nav_debounce_timer = QTimer(self)  # Persistent QTimer for debouncing rapid set_page calls
        self._nav_debounce_timer.setSingleShot(True)
        self._nav_debounce_timer.timeout.connect(self._execute_set_page)
        self._pending_page_idx = None    # Deferred page index
        self._thumbnail_ready.connect(self._on_thumbnail_ready)
        self.init_ui()

    def add_tool(self, button):
        """A button of the host's at the end of the image's bar (Browse's Hide Image)."""
        self._end_tools.layout().addWidget(button)

    def add_measuring_tool(self, button):
        """Measure and What fits in a gap, between turning the image and adjusting it: a group of their
        own, so the bar asks for no more room than before (desktop/image_scale.py)."""
        self._measuring_tools.layout().addWidget(button)
        self._measuring_tools.show()

    def set_adjustments_visible(self, visible):
        """Show or hide the image-adjustment row (the sliders keep their values)."""
        visible = bool(visible)
        self.adj_row.setVisible(visible)
        if self.btn_adjust.isChecked() != visible:
            self.btn_adjust.setChecked(visible)

    def init_ui(self):
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(0)
        # Top Bar (Source + Zoom)

        self.combo_source = ListSwitch()          # both sources in sight, one of them on
        self.combo_source.addItem("NLI")
        self.combo_source.addItem("External (Cambridge/Other)")
        self.combo_source.setVisible(False)
        self.combo_source.currentIndexChanged.connect(self._on_source_changed)

        btn_zoom_out = QPushButton()
        set_icon(btn_zoom_out, "zoom_out", label=False)
        btn_zoom_out.setToolTip(tr("Zoom Out"))
        btn_zoom_out.clicked.connect(lambda: self.scroll_area.zoom_out())

        btn_zoom_in = QPushButton()
        set_icon(btn_zoom_in, "zoom_in", label=False)
        btn_zoom_in.setToolTip(tr("Zoom In"))
        btn_zoom_in.clicked.connect(lambda: self.scroll_area.zoom_in())

        # Rotation controls: quarter turns in the bar, the slider with the adjustments
        self.slider_rotation = QSlider(Qt.Orientation.Horizontal)
        self.slider_rotation.setRange(0, 360)
        self.slider_rotation.setValue(0)
        self.slider_rotation.setMinimumWidth(60)
        self.slider_rotation.setMaximumWidth(160)
        self.slider_rotation.setToolTip(tr("Rotate image (0-360\u00b0)"))
        self.slider_rotation.valueChanged.connect(lambda val: self.scroll_area.set_rotation(val))

        btn_rot_left = QPushButton()
        set_icon(btn_rot_left, "rotate_left", label=False)
        btn_rot_left.setToolTip(tr("Rotate Left 90\u00b0"))
        btn_rot_left.clicked.connect(lambda: self.adjust_rotation(-90))

        btn_rot_right = QPushButton()
        set_icon(btn_rot_right, "rotate_right", label=False)
        btn_rot_right.setToolTip(tr("Rotate Right 90\u00b0"))
        btn_rot_right.clicked.connect(lambda: self.adjust_rotation(90))

        btn_rot_reset = QPushButton()
        set_icon(btn_rot_reset, "restart_alt", emoji="\u21a9\ufe0f", label=False)
        btn_rot_reset.setToolTip(tr("Reset rotation"))
        btn_rot_reset.clicked.connect(lambda: self.slider_rotation.setValue(0))

        self.btn_external = LibraryLinkButton(icon="link")

        # KTIV / NLI Viewer button
        self.btn_ktiv = QPushButton(tr('Ktiv'))
        set_icon(self.btn_ktiv, "open_in_new", emoji="\U0001f517")
        self.btn_ktiv.setToolTip(tr("View on Ktiv"))
        self.btn_ktiv.setVisible(False)
        self.btn_ktiv.clicked.connect(self._open_ktiv_viewer)
        self._ktiv_sys_id = None

        # Fullscreen button
        btn_fullscreen = QPushButton()
        set_icon(btn_fullscreen, "fullscreen", label=False)
        btn_fullscreen.setToolTip(tr("Fullscreen"))
        btn_fullscreen.clicked.connect(self._open_fullscreen)

        # Shows or hides the brightness / contrast / gamma / free rotation row below, closed at
        # first: it takes image height, and most pages need none of it.
        self.btn_adjust = QPushButton()
        set_icon(self.btn_adjust, "tune", label=False)
        self.btn_adjust.setToolTip(tr("Image adjustments"))
        self.btn_adjust.setAccessibleName(tr("Image adjustments"))
        self.btn_adjust.setCheckable(True)
        self.btn_adjust.toggled.connect(self.set_adjustments_visible)
        self._fullscreen_window = None

        # One line over the image, every button in sight: a pane too narrow for it wraps whole
        # groups, the widest of which is the least width of Browse. site_links is the host's to hide where it shows the links itself (Browse).
        for button in (btn_zoom_out, btn_zoom_in, btn_rot_left, btn_rot_right, btn_rot_reset, btn_fullscreen,
                       self.btn_adjust, self.btn_ktiv, self.btn_external):
            theme.set_role(button, theme.FLAT_ROLE)
        self.site_links = flow_group(self.btn_ktiv, self.btn_external, spacing=2)
        self._image_tools = flow_group(btn_zoom_out, btn_zoom_in, btn_rot_left, btn_rot_right, btn_rot_reset,
                                       spacing=0)
        self._measuring_tools = flow_group(spacing=0)
        self._measuring_tools.hide()            # until the host adds one
        self._end_tools = flow_group(self.btn_adjust, btn_fullscreen, spacing=0)
        self.image_toolbar = FlowWidget(margin=0, h_spacing=6, v_spacing=2)
        self.image_toolbar.setContentsMargins(5, 2, 5, 2)
        self.image_toolbar.add_widget(self.combo_source)
        self.image_toolbar.add_widget(self.site_links)
        self.image_toolbar.flow.addStretch()
        for tools in (self._image_tools, self._measuring_tools, self._end_tools):
            self.image_toolbar.add_widget(tools)
        layout.addWidget(self.image_toolbar)

        # 260902 (debug/oxford-fgp-image-mismatch.md sub-issue A): visible
        # notice shown when the viewer auto-falls-back from a dead external
        # source (currently: Oxford's anti-bot challenge) to the NLI image
        # list. Hidden the rest of the time.
        self.lbl_fallback_notice = QLabel("")
        self.lbl_fallback_notice.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.lbl_fallback_notice.setWordWrap(True)
        self.lbl_fallback_notice.setStyleSheet(
            "font-size: 11px; color: #c0392b; background: #fdecea; padding: 2px; margin: 0px;"
        )
        self.lbl_fallback_notice.setVisible(False)
        layout.addWidget(self.lbl_fallback_notice)

        # Image adjustment controls bar: each slider wraps with its sign
        lbl_b = IconLabel("brightness_6", tip=tr("Brightness"))
        lbl_b.setStyleSheet("font-size: 14px; color: #888;")
        self.slider_brightness = QSlider(Qt.Orientation.Horizontal)
        self.slider_brightness.setRange(-100, 100)
        self.slider_brightness.setValue(0)
        self.slider_brightness.setMinimumWidth(40)
        self.slider_brightness.setMaximumWidth(100)
        self.slider_brightness.setToolTip(tr("Brightness"))

        lbl_c = IconLabel("contrast", tip=tr("Contrast"))
        lbl_c.setStyleSheet("font-size: 14px; color: #888;")
        self.slider_contrast = QSlider(Qt.Orientation.Horizontal)
        self.slider_contrast.setRange(-100, 100)
        self.slider_contrast.setValue(0)
        self.slider_contrast.setMinimumWidth(40)
        self.slider_contrast.setMaximumWidth(100)
        self.slider_contrast.setToolTip(tr("Contrast"))

        lbl_g = QLabel("\u03b3")  # Greek gamma letter
        lbl_g.setStyleSheet("font-size: 14px; color: #888; font-style: italic;")
        lbl_g.setToolTip(tr("Gamma"))
        self.slider_gamma = QSlider(Qt.Orientation.Horizontal)
        self.slider_gamma.setRange(20, 300)
        self.slider_gamma.setValue(100)
        self.slider_gamma.setMinimumWidth(40)
        self.slider_gamma.setMaximumWidth(100)
        self.slider_gamma.setToolTip(tr("Gamma"))

        self.btn_invert = QPushButton()
        set_icon(self.btn_invert, "invert_colors", label=False)
        self.btn_invert.setCheckable(True)
        self.btn_invert.setToolTip(tr("Invert Colors"))

        btn_reset_adj = QPushButton()
        set_icon(btn_reset_adj, "restart_alt", label=False)
        btn_reset_adj.setToolTip(tr("Reset Image"))
        for button in (self.btn_invert, btn_reset_adj):
            theme.set_role(button, theme.FLAT_ROLE)

        # Connect adjustment controls
        self.slider_brightness.valueChanged.connect(
            lambda val: self.scroll_area.set_adjustments(brightness=val))
        self.slider_contrast.valueChanged.connect(
            lambda val: self.scroll_area.set_adjustments(contrast=val))
        self.slider_gamma.valueChanged.connect(
            lambda val: self.scroll_area.set_adjustments(gamma=val / 100.0))
        self.btn_invert.toggled.connect(
            lambda checked: self.scroll_area.set_adjustments(invert=checked))

        def _reset_adjustments():
            self.slider_brightness.setValue(0)
            self.slider_contrast.setValue(0)
            self.slider_gamma.setValue(100)
            self.btn_invert.setChecked(False)
            self.scroll_area.reset_adjustments()

        btn_reset_adj.clicked.connect(_reset_adjustments)

        self.adj_row = FlowWidget(margin=0, h_spacing=10, v_spacing=2)
        self.adj_row.setContentsMargins(5, 2, 5, 2)
        for group in ((lbl_b, self.slider_brightness), (lbl_c, self.slider_contrast), (lbl_g, self.slider_gamma),
                      (self.btn_invert, btn_reset_adj),
                      (IconLabel("rotate_right", tip=tr("Rotate image (0-360\u00b0)")), self.slider_rotation)):
            self.adj_row.add_widget(flow_group(*group))
        self.adj_row.setVisible(False)
        layout.addWidget(self.adj_row)

        # Attribution
        self.lbl_attribution = CreditLine("")
        self.lbl_attribution.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.lbl_attribution.setWordWrap(True)
        self.lbl_attribution.setStyleSheet("font-size: 10px; color: #7f8c8d; background: transparent; margin: 0px;")
        # Its line is kept when it is hidden: Browse empties the viewer between two
        # manuscripts, and the image grew by that line and shrank back, refitted twice
        # (the image seemed to jump on arrival).
        _attr_policy = self.lbl_attribution.sizePolicy()
        _attr_policy.setRetainSizeWhenHidden(True)
        self.lbl_attribution.setSizePolicy(_attr_policy)
        self.lbl_attribution.setVisible(False)
        layout.addWidget(self.lbl_attribution)

        self.bodleian_links = QLabel()
        self.bodleian_links.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.bodleian_links.setWordWrap(True)
        self.bodleian_links.setMargin(3)
        self.bodleian_links.setTextFormat(Qt.TextFormat.RichText)
        self.bodleian_links.setTextInteractionFlags(
            Qt.TextInteractionFlag.LinksAccessibleByMouse | Qt.TextInteractionFlag.LinksAccessibleByKeyboard)
        self.bodleian_links.setOpenExternalLinks(True)
        self.bodleian_links.hide()
        layout.addWidget(self.bodleian_links)

        # Image Area
        self.scroll_area = ZoomableScrollArea()
        layout.addWidget(self.scroll_area, 1)

    def _detect_external_provider(self, meta):
        return detect_external_provider(meta)

    def set_image_by_fl_id(self, fl_id):
        digits = re.sub(r"\D", "", str(fl_id or ""))
        if not digits:
            return False

        fallback_url = f"{Config.NLI_IIIF_BASE}/FL{digits}/full/2000,/0/default.jpg"
        self.images_nli = [{'label': f"FL{digits}", 'url': fallback_url, 'fl_id': digits}]
        self.images_ext = []
        self.active_list = self.images_nli
        self.current_source = "nli"
        self.combo_source.clear()
        self.combo_source.addItem(f"NLI (1 page)", "nli")
        self.combo_source.setVisible(False)
        self.btn_ktiv.setVisible(False)
        self._ktiv_sys_id = None
        return True

    def _remember_folio(self, source, image_list, idx):
        """Remember which folio ``source`` was showing, for the return path."""
        if not image_list or idx is None or not (0 <= idx < len(image_list)):
            return
        folio = image_list[idx].get('folio_num')
        if folio is not None:
            self._last_folio_by_source[source] = folio

    def _index_for_source_switch(self, old_list, old_idx, new_list, new_source):
        """Index to show in ``new_list`` after switching to ``new_source``.

        An immediate switch BACK returns to the image just left, so the round trip
        is reversible (the proportional branch is not invertible -- NLI
        index 1 of 2 mapped to Oxford image 163 of 164 rather than the folio just
        left). But the remembered index is only valid while the reader has not
        moved: once they page within the current source, the destination must be
        derived from the image ACTUALLY on screen -- otherwise
        switching back jumps to a stale folio, and aligned lists lose their place.
        """
        # Penn's two lists were joined on the NLI scan ID, even if the
        # manifest listed verso before recto.
        if getattr(self, 'external_provider', None) == 'katz' and 0 <= old_idx < len(old_list):
            fl_id = old_list[old_idx].get('fl_id')
            if fl_id:
                for idx, image in enumerate(new_list):
                    if image.get('fl_id') == fl_id:
                        return idx
        remembered = self._last_idx_by_source.get(new_source)
        unmoved = getattr(self, '_last_switch_landed_at', None) == (self.current_source, old_idx)
        if unmoved and remembered is not None and 0 <= remembered < len(new_list):
            return remembered
        anchor = getattr(self, '_last_folio_by_source', {}).get(new_source)
        return map_matching_image_index(old_list, old_idx, new_list, anchor_folio=anchor)

    def _showing_nli_image(self):
        """Is the image on screen an NLI one?

        Not the same question as "is the NLI list active": when CUDL has no canvas
        for a page, `_resolve_cambridge_page_or_fallback` appends a synthetic entry
        marked ``is_nli_fallback`` to ``images_ext``, so the external list can be
        active while an NLI URL is displayed. Decide from the
        ACTIVE ENTRY first, then from the containing list.
        """
        try:
            entry = self.active_list[self.current_idx]
        except (IndexError, TypeError):
            entry = None
        if isinstance(entry, dict) and entry.get('is_nli_fallback'):
            return True
        return self.current_source == "nli"

    def _apply_attribution_for_source(self):
        """Show the credit belonging to the image currently displayed.

        Called on load, from every source change (the manual combo switch, the
        Oxford->NLI auto-fallback, and the programmatic CUDL-coverage switches in
        ``genizah_app``), and whenever the displayed page changes -- a synthetic NLI
        entry inside the external list changes the answer per page. Falls back to
        the primary credit when NLI's own is unknown, and hides the label when there
        is nothing to say.
        """
        if self._showing_nli_image():
            # Never fall back to the EXTERNAL credit under an NLI image -- that is
            # the misattribution this helper exists to prevent. When NLI's own
            # credit is unknown, say NLI generically.
            attr = getattr(self, '_attr_nli', '') or tr(
                'From the collections of the National Library of Israel')
        else:
            attr = getattr(self, '_attr_ext', '')
        if not getattr(self, 'active_list', None):
            attr = ''  # no image, no credit for one
        self.lbl_attribution.setText(attr)
        self.lbl_attribution.setVisible(bool(attr))

    def _show_no_image(self):
        """Say "No Image", and take the credit away: there is no image to credit."""
        self.scroll_area.set_status_message(tr("No Image"))
        self.lbl_attribution.setVisible(False)

    def set_katz_page(self, meta, fl_id, page_num, *, metadata_only=False):
        """Show the Penn scan for an indexed page or a catalogue-only folio."""
        if metadata_only and not fl_id:
            from shared.nli_crossref_service import katz_catalogue_page_fl
            fl_id = katz_catalogue_page_fl(meta.get('images_ext') or [], meta.get('folio_images'), page_num)
        fl_id = str(fl_id or '').removeprefix('FL')
        scans = meta.get('images_ext') or []
        match = next((i for i, image in enumerate(scans) if fl_id and image.get('fl_id') == fl_id), None)
        if match is None and not metadata_only and page_num and 0 < page_num <= len(scans):
            # A transcribed page whose id is not in NLI's current list (the search index's ids are
            # from before NLI renumbered them): the scan at its place, matched to the NLI image the
            # page shows there (katz_canvases pairs one scan per canvas, in NLI's order). As the web
            # (web/components/image_resolution.py); tests/test_katz_pairing_by_place.py.
            match = page_num - 1
        if match is not None:
            self.katz_place = (meta.get('sys_id'), page_num, match)
            if getattr(self, '_current_meta', None) is meta:
                self.set_page(match)  # preserve the reader's selected source
            else:
                self.load_images(meta, match)
            return

        # No Penn scan for this page: keep the item link and show NLI's own scan -- the one with
        # this id in NLI's current list, else the page's place in it, as Browse asks for it. Never
        # an address built from the id alone: NLI answers an id it no longer knows 500.
        nli = meta.get('images_nli') or []
        idx = next((i for i, image in enumerate(nli) if fl_id and image.get('fl_id') == fl_id),
                   max(0, (page_num or 1) - 1))
        self.katz_place = (meta.get('sys_id'), page_num, idx)
        self.load_images({**meta, 'external_provider': '', 'images_ext': [], 'images_nli': nli}, idx)

    def load_images(self, meta, initial_idx=0, target_folio=None):
        self.external_provider = self._detect_external_provider(meta)
        self._current_meta = meta  # Store for dynamic image generation

        # Attribution. Two credits are kept -- the manuscript's primary image
        # source and NLI's own manifest credit -- so the label can follow the
        # image actually on screen. A fallback or a manual switch to NLI must not
        # leave the Bodleian/CUDL credit under an NLI image.
        # By the server the image came from (the rule in
        # shared/metadata_manager.py, the web's too): Cambridge's and JTS's own
        # images their library alone, NLI's the catalogue's credit (the library and Ktiv).
        import genizah_core
        from shared.metadata_manager import nli_image_credit, own_server_image_credit
        self._attr_ext = (own_server_image_credit(meta, provider=self.external_provider or '',
                                                  lang=genizah_core.CURRENT_LANG)
                          or meta.get('attribution') or '')
        self._attr_nli = nli_image_credit(meta)
        # NOT applied here: `current_source` is only decided further down, so the
        # label is set right after that -- applying it now would read a
        # stale source from the previous manuscript.
        self._last_idx_by_source = {}
        self._last_switch_landed_at = None
        self._last_folio_by_source = {}

        # meta contains 'images_nli' and 'images_ext'
        # Make copies to avoid modifying the cached meta
        self.images_nli = list(meta.get('images_nli', []))
        self.images_ext = list(meta.get('images_ext', []))

        # 260421-aln: new manuscript / full reload clears any prior
        # auto-fallback-to-NLI state. _on_source_changed and the nav
        # block manage the flag after this point.
        self._nli_fallback_active = False
        self._oxford_failed_url = ''
        self._notice_transient = False
        self.lbl_fallback_notice.setVisible(False)

        self.images_ext, initial_idx = with_oxford_folio(meta, self.images_ext, target_folio, initial_idx,
                                                         side=max(0, self.text_page - 1) % 2)

        # Determine default source
        self.combo_source.blockSignals(True)
        self.combo_source.clear()

        if self.images_ext:
            if self.external_provider == "cambridge":
                ext_label = "Cambridge"
            elif self.external_provider == "oxford":
                ext_label = "Oxford"
            elif self.external_provider == "manchester":
                ext_label = "Manchester"
            elif self.external_provider == "jts":
                ext_label = "JTS/Princeton"
            elif self.external_provider == "katz":
                ext_label = tr("Katz Center")
            else:
                ext_label = "External"
            # 260419-cfx / 260421-aln: when external is misaligned with NLI
            # (count OR per-position mismatch via classify_cambridge_alignment),
            # default to NLI (transcription aligns with NLI canvases). Both
            # sources still appear in the combo so the user can manually
            # switch. Oxford is exempt — it doesn't have a parallel NLI list
            # in the same sense and its positional mapping is handled elsewhere.
            # For non-CUL external providers (Manchester, JTS, non-CUL Cambridge)
            # the alignment verdict is not computed; legacy length check is
            # kept as a defensive fallback.
            _count_mismatch = default_source(meta, self.images_ext, self.images_nli,
                                             self.external_provider) == "nli"
            if _count_mismatch:
                self.combo_source.addItem(f"NLI ({len(self.images_nli)} pages)", "nli")
                self.combo_source.addItem(f"{ext_label} ({len(self.images_ext)} pages)", "ext")
                self.active_list = self.images_nli
                self.current_source = "nli"
            else:
                self.combo_source.addItem(f"{ext_label} ({len(self.images_ext)} pages)", "ext")
                if self.images_nli:
                    self.combo_source.addItem(f"NLI ({len(self.images_nli)} pages)", "nli")
                self.active_list = self.images_ext
                self.current_source = "ext"
        elif self.images_nli:
            self.combo_source.addItem(f"NLI ({len(self.images_nli)} pages)", "nli")
            self.active_list = self.images_nli
            self.current_source = "nli"
        else:
            self.active_list = []
            self.current_source = None

        self.combo_source.setVisible(len(self.images_nli) > 0 and len(self.images_ext) > 0)
        self.combo_source.blockSignals(False)

        self._nli_silent = bool(meta.get('nli_images_unanswered'))
        self._unanswered = self._nli_silent and not self.active_list
        self._wait_for_the_list((meta.get('sys_id'), meta.get('images_nli_volume')))
        # NLI has no list: its catalogue names one image of a volume, the first volume's first page's
        # here (``text_page`` keeps it off the others).
        if not self.active_list and not self._unanswered and (meta.get('images_nli_volume') or 1) == 1:
            fl_ids = meta.get('fl_ids') or []
            if isinstance(fl_ids, str):
                fl_ids = [fl_ids]
            for fl in fl_ids:
                if self.set_image_by_fl_id(fl):
                    break

        # Oxford has its own links in the image pane, including when the toolbar overflows.
        self.btn_external.set_record({} if meta.get('oxford_part_metadata') else meta, provider=self.external_provider)

        # KTIV button: show when NLI FGP images available
        # Synthetic sys_ids never show the KTIV button
        # (no NLI Alma record exists for them).
        image_source_info = meta.get('image_source_info', {})
        if image_source_info.get('nli_fgp'):
            # Use sys_id from meta or try fl_id-based detection
            sys_id = meta.get('sys_id', '')
            if not sys_id:
                # Try to get sys_id from the fl_ids
                fl_ids = meta.get('fl_ids', [])
                if isinstance(fl_ids, str):
                    fl_ids = [fl_ids]
            self._ktiv_sys_id = sys_id
            self.btn_ktiv.setVisible(bool(sys_id) and not is_synthetic_sys_id(sys_id))
        else:
            self._ktiv_sys_id = None
            self.btn_ktiv.setVisible(False)

        # The source is decided by now -- credit the image that will be shown.
        self._apply_attribution_for_source()

        # Set Page (a new list: always shown, even the same image)
        self._wanted_page_url = None
        self.set_page(initial_idx)

    def _wait_for_the_list(self, wanted):
        """The image list wanted now is *wanted*'s (manuscript, volume): the asking for it, where it did not
        come (``_no_image_reason``), is counted from its first time."""
        self._list_timer.stop()
        if wanted != self._list_of or not self._nli_silent:
            self._list_of, self._list_retries = wanted, 0

    def _ask_again_later(self):
        if not self._closing and self._list_retries < LIST_RETRIES and not self._list_timer.isActive():
            self._list_timer.start()

    def _ask_for_the_list(self):
        self._list_retries += 1
        self.images_wanted.emit((self._list_of or ("",))[0] or "")

    def _no_image_reason(self, index=0):
        """Why the page on show has no image; '' when it has one. *index* None: the list on show has
        none for it (a library that photographed fewer pages), and NLI's list, which may, is waited for."""
        if self._unanswered or (index is None and self._nli_silent):
            self._ask_again_later()
            again = [tr("Trying again within a minute.")] if self._list_timer.isActive() else []
            return "\n".join([tr("The library's image server is not answering."), *again])
        if index is None or not self.active_list or (
                self.current_source == "nli" and self.text_page > len(self.active_list)):
            return tr("No images available")
        return ""

    def let_go(self):
        """No image until the next list is loaded: the one on show is another manuscript's, or volume's."""
        self.load_images({})
        self.scroll_area.set_status_message(tr("Loading..."))

    def _on_source_changed(self):
        old_list = self.active_list
        old_idx = self.current_idx
        old_source = self.current_source
        if old_source:
            self._last_idx_by_source[old_source] = old_idx
            self._remember_folio(old_source, old_list, old_idx)

        data = self.combo_source.currentData()
        if data == "nli":
            self.active_list = self.images_nli
            self.current_source = "nli"
        else:
            self.active_list = self.images_ext
            self.current_source = "ext"

        # 260421-aln: user clicked the combo — this is an explicit choice,
        # so clear any auto-fallback-to-NLI state so that the nav block
        # stops trying to restore CUDL on page change.
        self._nli_fallback_active = False
        self.lbl_fallback_notice.setVisible(False)
        self._apply_attribution_for_source()

        # 260902 (debug/oxford-fgp-image-mismatch.md sub-issue C): map by
        # folio side (or relative position when the old entry carries no
        # recognizable side) rather than reusing the raw index verbatim —
        # that silently truncated to page 0 whenever the new list is
        # shorter than the old index, e.g. Oxford's 164-page whole-codex
        # list at index ~53 (folio 27b/verso) resetting to NLI index 0
        # (folio 27r/recto) instead of the matching verso image.
        if self.text_page and self.external_provider == "cambridge":
            self.set_page(self._place_beside_cambridge())
            return
        if old_list and old_idx >= len(old_list):       # the list left had no image of the page: its place in this one
            place = self.text_page - 1
            self.set_page(place if place < len(self.active_list) else None)
            return
        self.current_idx = self._index_for_source_switch(
            old_list, old_idx, self.active_list, self.current_source)
        self._last_switch_landed_at = (self.current_source, self.current_idx)

        self.set_page(self.current_idx)

    def _place_beside_cambridge(self):
        """Where the page of the text is in the list just chosen, NLI's or Cambridge's; None where it is not there.
        Cambridge's list may lack a side, and a place scaled from one list to the other is then another side's."""
        place = self.text_page - 1
        if self.current_source == "ext":
            from shared.nli_crossref_service import resolve_cambridge_canvas_for_page
            found = resolve_cambridge_canvas_for_page(self._current_meta.get('sys_id') or '', place, self.active_list) or {}
            if not found.get('degraded'):
                place = found.get('canvas_index')
        return place if place is not None and place < len(self.active_list) else None

    def _resolve_url(self, base_url):
        return resolve_full_url(base_url)

    def _retire_thread(self, thread):
        """Move a canceled QThread to the in-flight list so it stays alive until finished."""
        if thread is None:
            return
        thread.cancel()
        try:
            thread.image_loaded.disconnect()
            thread.load_failed.disconnect()
        except (TypeError, RuntimeError):
            pass
        if thread.isRunning():
            self._inflight_threads.append(thread)
            thread.finished.connect(lambda t=thread: self._cleanup_inflight(t))
        else:
            thread.deleteLater()

    def _cleanup_inflight(self, thread):
        """Remove a finished thread from the in-flight list and schedule deletion."""
        try:
            self._inflight_threads.remove(thread)
        except ValueError:
            pass
        thread.deleteLater()

    def _preload(self, index):
        if index < 0 or index >= len(self.active_list): return
        url = self.active_list[index]['url']
        final = self._resolve_url(url)

        # Retire previous preload worker safely
        if self.preload_worker:
            self._retire_thread(self.preload_worker)

        # Spawn thread without connecting signals (just for cache)
        self.preload_worker = ImageLoaderThread(final)
        self.preload_worker.start()

    def _wait_or_terminate(self, thread, timeout_ms=2000):
        """Wait for a QThread to finish; terminate as last resort to prevent destroyed-while-running."""
        thread.cancel()
        if not thread.wait(timeout_ms):
            logger.warning("Image thread did not finish in %dms, terminating", timeout_ms)
            thread.terminate()
            thread.wait()

    def stop_threads(self):
        """Stop all running image loading threads. Call before destroying widget."""
        self._closing = True
        self._nav_debounce_timer.stop()
        self._list_timer.stop()
        if self.image_scale is not None:
            self.image_scale.stop()
        # Cancel active threads
        for thread in [self.loader_thread, self.preload_worker, self.preview_thread]:
            if thread and thread.isRunning():
                try:
                    thread.image_loaded.disconnect()
                    thread.load_failed.disconnect()
                except (TypeError, RuntimeError):
                    pass
                self._wait_or_terminate(thread)
        # Wait on any in-flight retired threads
        for thread in list(self._inflight_threads):
            self._wait_or_terminate(thread)
        self._inflight_threads.clear()

    def _on_thumbnail_ready(self, pix, page_idx, generation):
        """Handle thumbnail loaded signal - only display if still on same page and same load
        generation, and the sharp image of that load is not on screen yet (a preview that
        arrives late must not replace it)."""
        if self._closing:
            return
        if (self._load_generation == generation and self.current_idx == page_idx and pix and not pix.isNull()
                and self._sharp_shown_gen != generation):
            self.scroll_area.set_image(pix)
            self._sync_fullscreen_image()
            self.slider_rotation.setValue(0)

    @staticmethod
    def preview_url_for(base_url):
        """The 400-px preview of a page: any IIIF image service (NLI, Cambridge, JTS,
        Manchester, Penn); None for a plain image file (an Oxford .jpg brings its own
        ``thumb_url``). Cambridge pages used to have no preview: the reader waited
        for the 2000-px image, about 3 s from CUDL."""
        if not base_url or base_url.endswith('.jpg') or '/full/' in base_url:
            return None
        return f"{base_url}/full/400,/0/default.jpg"

    def _start_preview(self, preview_url, page_idx, generation):
        """The page's small image through the cached loader (disk and memory; a neighbour
        prefetch may have fetched it already)."""
        if self.preview_thread:
            self._retire_thread(self.preview_thread)
        self.preview_thread = ImageLoaderThread(preview_url)
        self.preview_thread.image_loaded.connect(
            lambda img, i=page_idx, g=generation: self._on_thumbnail_ready(QPixmap.fromImage(img), i, g)
        )
        self.preview_thread.load_failed.connect(lambda: None)
        self.preview_thread.start()

    def flush_pending_page(self):
        """Start the page set_page is waiting to load now, not after its debounce: Browse
        calls it right after load_images, before it builds the manuscript's panels (about
        a quarter of a second on the UI thread, which the debounce timer waited out)."""
        if self._nav_debounce_timer.isActive():
            self._nav_debounce_timer.stop()
            self._execute_set_page()

    def _show_from_memory(self, index):
        """Draw the page at once when its sharp image is decoded in memory (a page just
        seen, or a neighbour prefetched); True when it did."""
        if not (0 <= index < len(self.active_list)):
            return False
        img = memory_image(self._resolve_url(self.active_list[index].get('url')))
        if img is None:
            return False
        self._nav_debounce_timer.stop()
        self._pending_page_idx = None
        if self.loader_thread:
            self._retire_thread(self.loader_thread)
            self.loader_thread = None
        if self.preview_thread:
            self._retire_thread(self.preview_thread)
            self.preview_thread = None
        self._load_generation += 1
        self.display_image(img)
        self._sharp_shown_gen = self._load_generation
        self._preload(index + 1)
        return True


    def set_page(self, index):
        """Show the image at *index* of the list on show; None where the page has none in it."""
        reason = self._no_image_reason(index)
        if reason:
            self.current_idx = len(self.active_list)        # none of the list is to be taken for the page's
            self._wanted_page_url = None
            # An image still on its way is another page's.
            self._nav_debounce_timer.stop()
            self._pending_page_idx = None
            self._load_generation += 1
            self._update_bodleian_links()
            self.scroll_area.set_image(None)
            self.scroll_area.set_status_message(reason)
            return

        # Bounds check
        if index < 0: index = 0
        if index >= len(self.active_list): index = len(self.active_list) - 1

        # The page on screen, or on its way, asked for again: Browse does so when it renders
        # the page text after load_images. Starting it over hid the image ("Loading...") and
        # its preview, and began the download again.
        url = self.active_list[index].get('url')
        if url and index == self.current_idx and url == self._wanted_page_url:
            return
        self._wanted_page_url = url

        self.current_idx = index
        self._update_bodleian_links()
        self._load_generation += 1  # Invalidate any in-flight callbacks immediately

        # The credit is per-IMAGE, not per-list: `images_ext` may hold a synthetic
        # NLI entry, and genizah_app's CUDL-coverage switches assign `current_source`
        # then call set_page directly.
        self._apply_attribution_for_source()

        # A page decoded in memory is drawn now, with no debounce and no thread.
        if self._show_from_memory(index):
            return

        # Update status text immediately for responsiveness
        self.scroll_area.set_status_message(tr("Loading..."))

        # Store pending index and restart debounce timer (persistent, not recreated)
        self._pending_page_idx = index
        self._nav_debounce_timer.start(150)  # 150ms debounce

    def _execute_set_page(self):
        """Actually load the image after debounce settles."""
        index = self._pending_page_idx
        if index is None or self._closing:
            return

        # Re-check bounds (active_list may have changed)
        if not self.active_list:
            return
        if index < 0: index = 0
        if index >= len(self.active_list): index = len(self.active_list) - 1

        self.current_idx = index
        self._load_generation += 1  # Fresh generation for actual load
        gen = self._load_generation

        img_data = self.active_list[index]
        base_url = img_data['url']

        if self._show_from_memory(index):   # decoded since set_page asked (a prefetch landed)
            return

        # Check for thumbnail URL (Oxford images have this); any IIIF library has a
        # 400-px preview (preview_url_for), not only NLI's.
        thumb_url = img_data.get('thumb_url', '') or self.preview_url_for(base_url)

        # Retire previous loader safely (stays alive in _inflight_threads until finished)
        if self.loader_thread:
            self._retire_thread(self.loader_thread)

        final_url = self._resolve_url(base_url)

        # Load low-res preview first for instant display, then high-res replaces it --
        # unless the sharp image is on disk already (it is drawn in a few ms).
        if thumb_url and not is_on_disk(final_url):
            self._start_preview(thumb_url, index, gen)

        self.loader_thread = ImageLoaderThread(final_url)
        self.loader_thread.image_loaded.connect(
            lambda img, g=gen: self._show_sharp(img, g)
        )
        self.loader_thread.load_failed.connect(
            lambda g=gen: self._on_image_load_failed(g)
        )
        self.loader_thread.start()

        # Preload next image
        self._preload(index + 1)

    def _on_image_load_failed(self, gen):
        """Image download/decode failed for the page requested at
        generation ``gen``.

        260902 (debug/oxford-fgp-image-mismatch.md sub-issue A): Oxford's
        image host now fronts an anti-bot challenge that answers HTTP 200
        with an HTML body instead of JPEG bytes; ``image_loader.py``
        rejects the non-image Content-Type and reports ``load_failed``
        exactly like a genuine decode error, so every Oxford page silently
        showed "No Image" even when the NLI list had a real image for the
        same folio.

        When the failing source is Oxford and an NLI list is available,
        auto-fallback to NLI, mapping the index with the same
        ``map_matching_image_index`` helper sub-issue C uses for manual
        source switches. Reuses ``_nli_fallback_active`` -- consumption of
        that flag in ``genizah_app.py``'s CUDL past-coverage restore is
        gated on ``external_provider == 'cambridge'``, so this Oxford-only
        use does not interact with it. Falls through to the plain
        "No Image" message when there's nothing to fall back to, or the
        fallback was already active (avoid retrying the dead source).
        """
        if gen != self._load_generation or self._closing:
            return
        self._wanted_page_url = None   # asked for again, the page is tried again

        if self.external_provider == 'katz' and self.current_source == 'ext' and self.images_nli:
            self.combo_source.setCurrentIndex(self.combo_source.findData('nli'))
            self._show_fallback_notice(tr('Katz Center image unavailable'), transient=True)
            return

        if self.external_provider == "oxford" and self.current_source == "ext":
            # The Oxford URL that just failed: offered as a link so the reader's own
            # browser can pass the Bodleian's JS bot-challenge (an in-app fetch cannot).
            _failed_url = ''
            if 0 <= self.current_idx < len(self.active_list):
                _failed_url = str(self.active_list[self.current_idx].get('url') or '')
            self._oxford_failed_url = _failed_url

            if not self._nli_fallback_active and self.images_nli:
                if self.current_source:
                    self._last_idx_by_source[self.current_source] = self.current_idx
                    self._remember_folio(self.current_source, self.active_list, self.current_idx)
                new_idx = self._index_for_source_switch(self.active_list, self.current_idx,
                                                        self.images_nli, "nli")
                self._last_switch_landed_at = ("nli", new_idx)

                # Flip the combo without firing _on_source_changed -- that
                # handler unconditionally clears _nli_fallback_active, which
                # would undo the flag we're about to set.
                self.combo_source.blockSignals(True)
                for i in range(self.combo_source.count()):
                    if self.combo_source.itemData(i) == "nli":
                        self.combo_source.setCurrentIndex(i)
                        break
                self.combo_source.blockSignals(False)

                self.active_list = self.images_nli
                self.current_source = "nli"
                self._nli_fallback_active = True
                self._apply_attribution_for_source()
                self._show_fallback_notice(
                    tr("Oxford image unavailable — showing the NLI image instead"),
                    _failed_url, transient=False,
                )
                self.set_page(new_idx)
                return

            # 260907: nothing to fall back to (no NLI list for this part). Say
            # why there is no image and hand over the one route that works --
            # the reader's own browser -- instead of a bare "No Image".
            self._show_fallback_notice(
                tr("Oxford image unavailable — the Bodleian site shows it only in a web browser"),
                _failed_url, transient=True,
            )
            self._show_no_image()
            return

        if (
            self.external_provider == "oxford"
            and self._nli_fallback_active
            and self.current_source == "nli"
        ):
            # 260907: the fallback itself failed. NLI no longer delivers the
            # Bodleian-held Ktiv copies (IIIF 500, Rosetta stream 401, Rosetta
            # thumbnail = a placeholder the loader now rejects), so the standing
            # notice must stop claiming an NLI image is on screen. Transient: the
            # next NLI page that does render restores the standing notice.
            self._show_fallback_notice(
                tr("Oxford image unavailable, and the National Library copy could not be loaded"),
                self._oxford_failed_url, transient=True,
            )
            self._show_no_image()
            return

        self._show_no_image()

    def _show_fallback_notice(self, text, bodleian_url='', transient=False):
        """Fill and show the red strip under the toolbar.

        ``bodleian_url`` is appended as a link when it is on the Bodleian's
        Genizah Fragments host (host-pinned: never link an arbitrary URL from an
        image record) so the reader's own browser can pass the site's
        bot-challenge. A ``transient`` notice describes only the page that just
        failed; :meth:`display_image` retires it. A standing one (the Oxford->NLI
        fallback) stays until the source changes or a new manuscript loads.
        """
        if bodleian_url.startswith("https://hebrew.bodleian.ox.ac.uk/"):
            text += (
                f' · <a href="{html.escape(bodleian_url, quote=True)}" style="color:#1f5fa8;">'
                f'{tr("Open in Bodleian Libraries")}</a>'
            )
        self.lbl_fallback_notice.setTextFormat(Qt.TextFormat.RichText)
        self.lbl_fallback_notice.setOpenExternalLinks(True)
        self.lbl_fallback_notice.setText(text)
        self.lbl_fallback_notice.setVisible(True)
        self._notice_transient = transient

    def _retire_transient_notice(self):
        """The next image that actually renders retires a transient notice. If
        the standing Oxford->NLI fallback is still in force, its notice comes
        back (the reader is again looking at an NLI image in Oxford's place);
        otherwise the strip is hidden."""
        self._notice_transient = False
        if self._nli_fallback_active and self.external_provider == "oxford":
            self._show_fallback_notice(
                tr("Oxford image unavailable — showing the NLI image instead"),
                self._oxford_failed_url, transient=False,
            )
        else:
            self.lbl_fallback_notice.setVisible(False)

    def _show_sharp(self, image, generation):
        """The page's sharp image, when it is still the page asked for."""
        if generation != self._load_generation or self._closing:
            return
        self._sharp_shown_gen = generation
        self.display_image(image)

    def display_image(self, image):
        if self._closing:
            return
        if self._notice_transient:
            self._retire_transient_notice()
        pix = QPixmap.fromImage(image)
        self.scroll_area.set_image(pix)
        # An image, its credit (again, after a page that had none); none, none
        if pix.isNull():
            self.lbl_attribution.setVisible(False)
        else:
            self._apply_attribution_for_source()
        self._sync_fullscreen_image()
        self.slider_rotation.setValue(0)
        # Reset adjustment controls on new image
        self.slider_brightness.setValue(0)
        self.slider_contrast.setValue(0)
        self.slider_gamma.setValue(100)
        self.btn_invert.setChecked(False)

    def _update_bodleian_links(self):
        meta = getattr(self, '_current_meta', None) or {}
        part = meta.get('oxford_part_metadata')
        if not part:
            self.bodleian_links.clear()
            self.bodleian_links.hide()
            return

        # An Oxford image list may span several leaves and start on either side.
        folio = None
        if self.current_source == 'ext' and self.current_idx < len(self.active_list):
            image = self.active_list[self.current_idx]
            label = image.get('label') or ''
            folio = label[:-1] if label.endswith(('a', 'b')) else image.get('folio_num')
        links = get_bodleian_links(
            part, meta.get('shelfmark'), folio_num=folio,
            page_num=self.current_idx + 1 if self.active_list else 1,
            total_pages=len(self.active_list), folio_images=meta.get('folio_images') or [],
            folio_offset=max(0, meta.get('oxford_volume_suffix', 1) - 1),
        )
        anchors = [f'<a href="{html.escape(url, quote=True)}">{html.escape(tr(label))}</a>'
                   for _, label, url in bodleian_image_link_items(links)]
        self.bodleian_links.setText(' · '.join([html.escape(tr('Bodleian')), *anchors]) if anchors else '')
        self.bodleian_links.setVisible(bool(anchors))

    def _open_ktiv_viewer(self):
        """Open the NLI KTIV manuscript viewer at the current page."""
        # Defense-in-depth — synthetic sys_ids never reach
        # KTIV (button is hidden in load_images), but guard the URL builder too.
        if self._ktiv_sys_id and not is_synthetic_sys_id(self._ktiv_sys_id):
            # Use docid query param (not hash fragment) -- hash-based URLs fail on direct navigation
            docid = f"PNX_MANUSCRIPTS{with_pages(self._ktiv_sys_id)}-1"
            # Append FL ID to navigate to the current page
            if self.active_list and self.current_source == "nli" and 0 <= self.current_idx < len(self.active_list):
                fl_id = self.active_list[self.current_idx].get('fl_id')
                if fl_id:
                    docid += f",FL{fl_id}"
            url = f"https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/viewerpage?vid=MANUSCRIPTS&docid={docid}"
            QDesktopServices.openUrl(QUrl(url))

    def _open_fullscreen(self):
        """Open current image in fullscreen window."""
        pixmap = self.scroll_area._pixmap
        if not pixmap or pixmap.isNull() or self.scroll_area._says():      # "Loading...": it is the last page's still
            return
        win = FullscreenImageWindow(pixmap, parent_viewer=self)
        win.page_changed.connect(self._on_fullscreen_page_change)
        self._fullscreen_window = win
        win.showFullScreen()

    def _on_fullscreen_page_change(self, delta):
        """Handle page navigation from fullscreen window."""
        new_idx = self.current_idx + delta
        if new_idx < 0 or new_idx >= len(self.active_list):
            return
        self.set_page(new_idx)

    def _sync_fullscreen_image(self):
        """Push current image to the fullscreen window if open."""
        if self._fullscreen_window and not sip.isdeleted(self._fullscreen_window):
            pixmap = self.scroll_area._pixmap
            if pixmap and not pixmap.isNull():
                self._fullscreen_window.set_image(pixmap)

    def adjust_rotation(self, delta):
        """Adjust rotation via slider to keep controls in sync."""
        new_val = (self.slider_rotation.value() + delta) % 360
        self.slider_rotation.setValue(int(new_val))
