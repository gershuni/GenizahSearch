# -*- coding: utf-8 -*-
"""Reading Desk, image side (desktop): the view switcher and the image views.

One frame for three views (``ReadingDeskImagePane``): the view switcher, the image column beside the
text with each image's controls above it, and a narrow list column on the outer edge.
The views (rules in ``shared/reading_desk_views.py``):

* One at a time -- the list is every image's thumbnail; the image column one large image.
  Choosing a thumbnail tells the host (``image_chosen``), which shows that image's text alone.
* All images -- every image of every fragment one under another, a row of controls each; the
  thumbnails scroll to their image, and the text side scrolls in step (the host's scroll sync).
* Puzzle images -- the pictures of the saved puzzles of the desk's fragments
  (``desktop/reading_desk_puzzles.py``), on a desk of two or more fragments; the list is the
  puzzles found, ticked to be shown.

The pane keeps no desk of its own: the host hands it the desk's state (``ReadingDeskState``,
whose ``image_view``, ``image_shown`` and ``puzzles_shown`` hold the reader's choices) and the
image list of every fragment, and redraws it with ``set_desk``. Every image loader it starts is
retired (``desktop.gui_threads._retire_worker``) when it is redrawn or shut down, so nothing a
loader sends afterwards reaches a deleted widget.
"""
from __future__ import annotations

import re
from typing import Any, Callable, Dict, Iterable, List, Optional

from PyQt6.QtCore import QRectF, QSize, Qt, QTimer, pyqtSignal
from PyQt6.QtGui import QColor, QIcon, QPainter, QPen, QPixmap
from PyQt6.QtWidgets import (
    QAbstractItemView, QButtonGroup, QFrame, QGridLayout, QHBoxLayout, QLabel, QListView, QListWidget,
    QListWidgetItem, QMenu, QPushButton, QScrollArea, QSlider, QStyle, QStyledItemDelegate, QStyleOptionViewItem,
    QToolButton, QVBoxLayout, QWidget, QWidgetAction,
)
from PyQt6 import sip

from desktop import theme
from desktop.browse_bars import Group, Panel, QuietLabel, flat, line
from desktop.gui_threads import _retire_worker
from desktop.image_loader import ImageLoaderThread
from desktop.viewers import ZoomableScrollArea
from desktop.widgets import ElidingButton, grow_with_text
from desktop.widgets.flow_layout import flow_group
from desktop.widgets.icons import set_icon
from genizah_core import Config, get_logger, tr
from shared.reading_desk_views import (
    VIEW_ALL, VIEW_JOIN, VIEW_ONE, image_fl_id, image_key, image_view, join_is_offered, page_label, shown_image,
)

logger = get_logger(__name__)

THUMB_SIZE = QSize(96, 88)
#: What a row of the list beside the image has room for: (a picture, lines of text) (``PickedOutline``).
ROOM_ROLE = Qt.ItemDataRole.UserRole + 1
#: The list column beside the image, at the first level of the 9 pt base: the thumbnails or the puzzles.
SIDE_WIDTH = 150
#: An image is kept no larger than this on its long side. The loader asks for 2000 px wide, but
#: its fallbacks may answer with the full-resolution scan.
IMAGE_MAX_SIDE = 3000
#: Thumbnails loaded at once. Each is the same 2000 px image the large view shows (disk-cached
#: by ImageLoaderThread), scaled to an icon at once and the full image let go.
THUMB_LOADS_AT_ONCE = 3
#: All images: how long the scroll bar is still before the images now in sight are fetched, in ms.
STILL = 120
#: All images: the least height of one, in pixels.
STACK_IMAGE_HEIGHT = 400
_IIIF_FULL = '/full/2000,/0/default.jpg'


# ---------------------------------------------------------------------------
# The desk's images
# ---------------------------------------------------------------------------

def shows_library_images(meta: Dict[str, Any]) -> bool:
    """The desk shows a fragment's library's own images, not NLI's: when they number as many as
    NLI's, or NLI has none."""
    images_nli = meta.get('images_nli') or []
    images_ext = meta.get('images_ext') or []
    return bool(images_ext) and (not images_nli or len(images_ext) == len(images_nli))


def known_images(sys_id: str, meta: Dict[str, Any]) -> List[Dict[str, Any]]:
    """``fragment_image_list``, but none where the entry does not say which volume its images are of (an
    earlier version's): they are fetched again, and may be another volume's than the text beside them."""
    from shared.metadata_manager import images_volume
    return fragment_image_list(meta) if images_volume(sys_id, meta or {}) is not None else []


def fragment_image_list(meta: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The images of one fragment, from its metadata cache entry (``meta_mgr.nli_cache``):
    the library's own (``shows_library_images``), else NLI's; with neither, the image of the
    fragment's FL id, but none while NLI is not answering: that one is often of the binding.
    Each a dict with ``label`` and ``url``."""
    meta = meta or {}
    image_list = meta.get('images_ext' if shows_library_images(meta) else 'images_nli') or []
    if image_list or meta.get('nli_images_unanswered') or (meta.get('images_nli_volume') or 1) != 1:
        return list(image_list)         # the catalogue names the first volume's image
    fl_ids = meta.get('fl_ids') or []
    if isinstance(fl_ids, str):
        fl_ids = [fl_ids]
    for fl in fl_ids:
        digits = re.sub(r"\D", "", str(fl or ""))
        if digits:
            return [{'label': f"FL{digits}", 'url': f"{Config.NLI_IIIF_BASE}/FL{digits}/full/2000,/0/default.jpg"}]
    return []


def place_in_volume(sys_id: str, meta: Dict[str, Any], index: int) -> Optional[tuple]:
    """``(the volume's IE, the place in it)`` of a fragment's image *index* (``fragment_image_list``), None in a
    manuscript of one volume: NLI's list is one volume's, a library's own has every volume's in turn. Each
    volume's pages are numbered from 1, so the page beside an image is told by both."""
    from genizah_core import get_volumes_for_sys_id
    from shared.metadata_manager import images_volume
    volumes = sorted(get_volumes_for_sys_id(sys_id), key=lambda v: v.get('suffix') or 1)
    if len(volumes) < 2:
        return None
    if not shows_library_images(meta):
        on_desk = images_volume(sys_id, meta) or 1
        return next(((v['ie_id'], index) for v in volumes if v.get('suffix') == on_desk), None)
    for volume in volumes:
        pages = volume.get('transcription_pages') or 0
        if index < pages:
            return volume['ie_id'], index
        index -= pages
    return None


def full_image_url(url: str) -> str:
    """The address the desk loads an image from: a IIIF image service at 2000 px wide, any
    other address as it is."""
    if url and not url.endswith('.jpg'):
        return f"{url}{_IIIF_FULL}"
    return url or ''


def desk_images(entries: List[Any], image_lists: Dict[str, List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    """Every image of every fragment on the desk, in desk order. ``entries``: the desk's
    ``ReadingDeskEntry``s; ``image_lists``: sys_id -> that fragment's images
    (``fragment_image_list``). A fragment with no images has none here."""
    images: List[Dict[str, Any]] = []
    for frag_idx, entry in enumerate(entries):
        listed = image_lists.get(entry.sys_id) or []
        for index, data in enumerate(listed):
            images.append({
                'key': image_key(entry.sys_id, index), 'sys_id': entry.sys_id, 'shelfmark': entry.shelfmark,
                'frag_idx': frag_idx, 'index': index, 'count': len(listed),
                'label': (data.get('label') or '').strip() or page_label(index, len(listed), tr),
                'url': full_image_url(data.get('url') or ''), 'fl_id': image_fl_id(data),
            })
    return images


def bounded_image(image: Any, max_side: int = IMAGE_MAX_SIDE) -> Any:
    """``image`` scaled down to ``max_side`` on its long side (as it is when smaller)."""
    if image is None or image.isNull() or max(image.width(), image.height()) <= max_side:
        return image
    return image.scaled(max_side, max_side, Qt.AspectRatioMode.KeepAspectRatio,
                        Qt.TransformationMode.SmoothTransformation)


def desk_view(state: Any, document_desk: bool) -> str:
    """The view the desk is in (the reader's, else the default)."""
    sys_ids = [e.sys_id for e in state.entries]
    return image_view(state.image_view or None, document_desk, join_is_offered(sys_ids))


def desk_shown_image(state: Any, image_lists: Dict[str, List[Dict[str, Any]]], document_desk: bool,
                     current_sys_id: str = '') -> Optional[Dict[str, Any]]:
    """The image on show in one at a time (None in the other views): one rule for the image
    side and the text side, which must agree on the image the reader is looking at."""
    if desk_view(state, document_desk) != VIEW_ONE:
        return None
    return shown_image(desk_images(state.entries, image_lists), state.image_shown or None, current_sys_id)


def in_step(value: int, here: tuple, there: tuple) -> int:
    """Where one pane is scrolled to when the other is at ``value``: the same manuscript, as far into it.
    ``here`` and ``there``: where each manuscript begins in the pane, and its scroll bar's greatest value.
    By their whole lengths alone, the images of one manuscript stood beside another's text. The end of
    one is the end of the other, though the last manuscript may be too short to reach the top."""
    (tops, most), (other_tops, other_most) = here, there
    if value >= most:
        return other_most if most else 0
    if len(tops) != len(other_tops):            # a PGP document's one text beside several manuscripts
        tops = other_tops = []
    points = [(0, 0), *((min(a, most), min(b, other_most)) for a, b in zip(tops, other_tops)), (most, other_most)]
    for (a, b), (next_a, next_b) in zip(points, points[1:]):
        if a <= value < next_a:
            return round(b + (next_b - b) * (value - a) / (next_a - a))
    return other_most


# ---------------------------------------------------------------------------
# One image's controls
# ---------------------------------------------------------------------------

def _tool(icon: str, tip: str, on_click: Callable[[], Any], name: str = '') -> QPushButton:
    """A flat icon button, *tip* its tooltip and what a screen reader says."""
    button = flat(QPushButton(), icon, tip=tip)
    button.setObjectName(name)
    button.clicked.connect(lambda _checked=False: on_click())
    return button


class ImageAdjustButton(QToolButton):
    """Brightness, contrast, gamma and invert behind one button (the controls never take the
    image's room), for one viewer."""

    def __init__(self, viewer: ZoomableScrollArea):
        super().__init__()
        self._viewer = viewer
        set_icon(self, "tune", label=False)
        self.setToolTip(tr("Image Adjustments"))
        self.setAccessibleName(tr("Image Adjustments"))
        self.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
        menu = QMenu(self)
        panel = QWidget(menu)
        layout = QVBoxLayout(panel)
        layout.setContentsMargins(8, 6, 8, 6)
        self.sliders: Dict[str, QSlider] = {}
        for name, lo, hi, start in (('Brightness', -100, 100, 0), ('Contrast', -100, 100, 0), ('Gamma', 20, 300, 100)):
            row = QHBoxLayout()
            label = QLabel(tr(name))
            label.setMinimumWidth(70)
            row.addWidget(label)
            slider = QSlider(Qt.Orientation.Horizontal)
            slider.setRange(lo, hi)
            slider.setValue(start)
            slider.setMinimumWidth(160)
            slider.setAccessibleName(tr(name))
            row.addWidget(slider)
            layout.addLayout(row)
            self.sliders[name] = slider
        self.sliders['Brightness'].valueChanged.connect(lambda v: self._viewer.set_adjustments(brightness=v))
        self.sliders['Contrast'].valueChanged.connect(lambda v: self._viewer.set_adjustments(contrast=v))
        self.sliders['Gamma'].valueChanged.connect(lambda v: self._viewer.set_adjustments(gamma=v / 100.0))
        buttons = QHBoxLayout()
        self.invert = QPushButton(tr("Invert Colors"))
        self.invert.setCheckable(True)
        self.invert.toggled.connect(lambda on: self._viewer.set_adjustments(invert=on))
        buttons.addWidget(self.invert)
        buttons.addStretch()
        reset = QPushButton(tr("Reset Image"))
        reset.clicked.connect(self.reset)
        buttons.addWidget(reset)
        layout.addLayout(buttons)
        action = QWidgetAction(menu)
        action.setDefaultWidget(panel)
        menu.addAction(action)
        self.setMenu(menu)

    def reset(self) -> None:
        """Every adjustment back to none, the controls with them."""
        for name, start in (('Brightness', 0), ('Contrast', 0), ('Gamma', 100)):
            slider = self.sliders[name]
            slider.blockSignals(True)
            slider.setValue(start)
            slider.blockSignals(False)
        self.invert.blockSignals(True)
        self.invert.setChecked(False)
        self.invert.blockSignals(False)
        self._viewer.reset_adjustments()


def reset_view(viewer: ZoomableScrollArea) -> None:
    """The image as it was first shown: unturned and fitted to its box."""
    viewer.resetTransform()
    viewer.set_rotation(0)
    viewer._auto_fit_enabled = True
    if not viewer._apply_fit_to_viewport():
        viewer._update_text_pos()


def image_tools(viewer: ZoomableScrollArea) -> QWidget:
    """Zoom, turn, the adjustments and reset view, of one image: beside its name, never over it."""
    return Group(_tool("zoom_out", tr("Zoom out"), viewer.zoom_out),
                 _tool("zoom_in", tr("Zoom in"), viewer.zoom_in),
                 _tool("rotate_left", tr("Rotate Left 90"), lambda: viewer.rotate_view(-90)),
                 _tool("rotate_right", tr("Rotate Right 90"), lambda: viewer.rotate_view(90)),
                 flat(ImageAdjustButton(viewer)),
                 _tool("restart_alt", tr("Reset View"), lambda: reset_view(viewer)), gap=0)


def place_tools(sys_id: str, index: int, count: int, on_move: Callable[[str, int], Any],
                on_remove: Callable[[str], Any]) -> QWidget:
    """Up, down and Remove, for the manuscript at ``index`` of ``count`` on the desk (the order of its
    images, its text and what the Puzzle takes). A desk of one has no up and down; at either end the way
    out is off. Arrows, not words: up is up in either language."""
    buttons = []
    if count > 1:
        up = _tool("arrow_upward", tr("Move up"), lambda: on_move(sys_id, -1), 'rd-move-up')
        down = _tool("arrow_downward", tr("Move down"), lambda: on_move(sys_id, 1), 'rd-move-down')
        up.setEnabled(index > 0)
        down.setEnabled(index < count - 1)
        buttons = [up, down]
    return Group(*buttons, _tool("close", tr("Remove"), lambda: on_remove(sys_id), 'rd-remove'), gap=0)


def _name_button(sys_id: str, shelfmark: str, on_navigate: Callable[[str], Any]) -> ElidingButton:
    """A manuscript's shelfmark, which opens it in Browse; cut where its line is narrow, whole in its
    tooltip: a long name never makes the image side wider."""
    button = ElidingButton(f"\u2066{shelfmark}\u2069".replace('&', '&&'))
    button.setObjectName('rd-name')
    button.setProperty(theme.STRONG_PROPERTY, True)
    flat(button, tip=tr("Open it in Browse by Shelfmark"))
    button.clicked.connect(lambda _checked=False: on_navigate(sys_id))
    return button


def _side_label(text: str) -> QLabel:
    """Which image it is ("1r"), as far from its line's edge as the buttons' words."""
    label = QLabel(text)
    label.setContentsMargins(theme.NARROW_PADDING_H, 0, theme.NARROW_PADDING_H, 0)
    return label


class PickedOutline(QStyledItemDelegate):
    """The thumbnail on show has a green edge, in light and dark: the list's own selection filled it, and
    the picture's edge could not be told. A wide picture stands at the foot of its room, by its name.
    A row's room is its ``ROOM_ROLE``, (a picture, lines of text), in the letters' size of the moment."""

    def sizeHint(self, option, index):  # noqa: N802 - Qt API
        picture, lines = index.data(ROOM_ROLE)
        return QSize(THUMB_SIZE.width() + 24,
                     (THUMB_SIZE.height() if picture else 0) + lines * option.fontMetrics.height() + 8)

    def initStyleOption(self, option, index):  # noqa: N802 - Qt API
        super().initStyleOption(option, index)
        option.decorationAlignment = Qt.AlignmentFlag.AlignHCenter | Qt.AlignmentFlag.AlignBottom

    def paint(self, painter, option, index):  # noqa: D102
        drawn = QStyleOptionViewItem(option)
        if drawn.state & QStyle.StateFlag.State_Selected:
            tones = theme.shades(theme.is_dark(option.palette))
            painter.save()
            painter.setRenderHint(QPainter.RenderHint.Antialiasing)
            painter.setPen(QPen(QColor(tones.toggle_on_border), 2))
            painter.setBrush(QColor(tones.toggle_on_bg))
            painter.drawRoundedRect(QRectF(option.rect).adjusted(1.5, 1.5, -1.5, -1.5), theme.RADIUS, theme.RADIUS)
            painter.restore()
            drawn.state &= ~QStyle.StateFlag.State_Selected
        super().paint(painter, drawn, index)


def picture_list(name: str) -> QListWidget:
    """The narrow list beside the image: pictures one under another, each over its name."""
    pictures = QListWidget()
    pictures.setObjectName(name)
    pictures.setViewMode(QListView.ViewMode.IconMode)
    pictures.setFlow(QListView.Flow.TopToBottom)
    pictures.setWrapping(False)
    pictures.setMovement(QListView.Movement.Static)
    pictures.setIconSize(THUMB_SIZE)
    pictures.setSpacing(2)
    pictures.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
    pictures.setItemDelegate(PickedOutline(pictures))
    return pictures


def list_icon(image: Any, widget: QWidget) -> QIcon:
    """``image`` as a picture of ``picture_list``, sharp on a scaled screen."""
    ratio = widget.devicePixelRatioF()
    picture = QPixmap.fromImage(image.scaled(THUMB_SIZE * ratio, Qt.AspectRatioMode.KeepAspectRatio,
                                             Qt.TransformationMode.SmoothTransformation))
    picture.setDevicePixelRatio(ratio)
    return QIcon(picture)


def said(text: str) -> QLabel:
    """A line in the place of an image or of a puzzle."""
    label = QLabel(text)
    label.setWordWrap(True)
    label.setAlignment(Qt.AlignmentFlag.AlignCenter)
    label.setMargin(20)
    return label


# ---------------------------------------------------------------------------
# The pane
# ---------------------------------------------------------------------------

class ReadingDeskImagePane(QWidget):
    """The desk's image side, in one frame for its three views:

        [One at a time | All images | Puzzle images      6 images, Hide Image]
        [ the shown image's name and controls ] [ list                       ]
        [                                     ] [                            ]
        [ the image(s)                        ] [ Add a manuscript           ]

    The image column lies beside the text; the narrow list column is on the outer edge (in
    Hebrew on the left, mirrored in English). The list is the thumbnails of every image in one
    at a time (choosing one shows it) and in all images (choosing one scrolls to it), and the
    puzzles found, each with a check box, in puzzle images. "Add a manuscript" is under it in all
    three: the next one's images come there. Everything is drawn in the window's own light or dark.

    ``image_chosen``: the reader chose another image in one at a time (``state.image_shown``
    is already set); the host shows its text. ``view_changed``: the reader chose another view
    (``state.image_view`` is set); the host redraws its text side. ``navigate_requested`` /
    ``remove_requested``: a fragment's sys_id. ``move_requested``: a fragment's sys_id and -1
    (up) or +1 (down). ``arrange_requested``: the desk's fragments to a new puzzle.
    ``open_puzzle_requested``: a puzzle (a ``find_joins`` dict) to open in the Puzzle.
    ``hide_requested``, ``add_requested``: Hide Image, and Add a manuscript.
    """

    image_chosen = pyqtSignal()
    images_changed = pyqtSignal()  # an image arrived, or the images were drawn anew
    view_changed = pyqtSignal()
    navigate_requested = pyqtSignal(str)
    remove_requested = pyqtSignal(str)
    move_requested = pyqtSignal(str, int)
    arrange_requested = pyqtSignal()
    open_puzzle_requested = pyqtSignal(dict)
    hide_requested = pyqtSignal()
    add_requested = pyqtSignal()

    def __init__(self, parent: Optional[QWidget] = None, *, puzzle_options: Optional[Dict[str, Any]] = None):
        """``puzzle_options``: passed to ``PuzzleImagesView`` (stand-ins, in tests)."""
        super().__init__(parent)
        self.setObjectName('rd-image-pane')
        self._puzzle_options = dict(puzzle_options or {})
        self._state: Any = None
        self._image_lists: Dict[str, List[Dict[str, Any]]] = {}
        self._pending: frozenset = frozenset()
        self._silent: frozenset = frozenset()       # those whose list NLI did not send
        self._current_sys_id = ''
        self._document_desk = False
        self._loaders: List[ImageLoaderThread] = []
        self._thumb_queue: List[tuple] = []
        #: Thumbnails on their way, by image; and who else waits for that image (what to do with it, or without).
        self._thumbs_going: Dict[str, Optional[tuple]] = {}
        self._thumb_items: Dict[str, QListWidgetItem] = {}
        self._main_loader: Optional[ImageLoaderThread] = None
        self._stack_scroll: Optional[QScrollArea] = None
        self._stack_viewers: Dict[str, ZoomableScrollArea] = {}
        self._slots: Dict[str, QWidget] = {}                # all images: each one's room in the stack
        self._waiting: Dict[str, Dict[str, Any]] = {}       # those not yet in sight, their rooms empty
        self._still = QTimer(self)
        self._still.setSingleShot(True)
        self._still.setInterval(STILL)
        self._still.timeout.connect(self._fill_in_sight)
        self._reader: Optional[tuple] = None    # all images: where the reader is (_place)
        self._kept: Optional[list] = None       # the same and the list's, until a redrawn desk is laid out
        self._settling = QTimer(self)
        self._settling.setSingleShot(True)
        self._settling.timeout.connect(self._settle)
        self._places: Dict[str, tuple] = {}   # sys_id -> its line in the list, its card in the stack
        self._to_reveal = ''
        self.viewers: List[ZoomableScrollArea] = []
        self.main_viewer: Optional[ZoomableScrollArea] = None
        self.strip: Optional[QListWidget] = None
        self.puzzle_view = None
        self.shown_key: Optional[str] = None
        # The puzzles found for the desk's fragments (sys_ids, puzzles): a redraw for another
        # reason (an image list arriving) reuses them; choosing the view looks afresh.
        self._puzzles_found: Optional[tuple] = None

        self.head_cell = self._cell('rd-head')
        self.main_cell = self._cell('rd-main')
        self.side_cell = self._cell('rd-side')

        self._view_group = QButtonGroup(self)
        self._view_group.setExclusive(True)
        self.view_buttons: Dict[str, QPushButton] = {}
        for view, text in ((VIEW_ONE, "One at a time"), (VIEW_ALL, "All images"), (VIEW_JOIN, "Puzzle images")):
            button = QPushButton(tr(text))
            button.setCheckable(True)
            button.setObjectName(f'rd-view-{view}')
            button.clicked.connect(lambda _checked=False, v=view: self._choose_view(v))
            self._view_group.addButton(button)
            self.view_buttons[view] = flat(button)
        self.count_label = QuietLabel(whole=True)
        self.hide_button = _tool("visibility_off", tr("Hide Image"), self.hide_requested.emit)
        self.add_button = ElidingButton(tr("Add a manuscript"))
        set_icon(self.add_button, "library_add")
        theme.set_role(self.add_button, theme.QUIET_ROLE)
        self.add_button.clicked.connect(lambda _checked=False: self.add_requested.emit())

        self.side = QWidget()
        grow_with_text(self.side, SIDE_WIDTH)
        side = QVBoxLayout(self.side)
        side.setContentsMargins(0, 0, 0, 0)
        side.setSpacing(4)
        side.addWidget(self.side_cell, 1)
        side.addWidget(self.add_button)
        grid = QGridLayout(self)
        grid.setContentsMargins(4, 0, 4, 0)
        grid.setHorizontalSpacing(6)
        grid.setVerticalSpacing(2)
        switch = flow_group(*self.view_buttons.values(), spacing=0)
        grid.addWidget(line(switch, after=(Group(self.count_label, self.hide_button),)), 0, 0, 1, 2)
        grid.addWidget(self.head_cell, 1, 0)
        grid.addWidget(self.main_cell, 2, 0)
        grid.addWidget(self.side, 1, 1, 2, 1)
        grid.setColumnStretch(0, 1)
        grid.setRowStretch(2, 1)

    @staticmethod
    def _cell(name: str) -> QWidget:
        cell = QWidget()
        cell.setObjectName(name)
        layout = QVBoxLayout(cell)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(0)
        return cell

    @staticmethod
    def _fill(cell: QWidget, widget: Optional[QWidget]) -> None:
        """``widget`` as the cell's only content (what was there is deleted)."""
        layout = cell.layout()
        while layout.count():
            old = layout.takeAt(0).widget()
            if old is not None:
                old.setParent(None)
                old.deleteLater()
        if widget is not None:
            layout.addWidget(widget, 1)

    # -- the host's side ----------------------------------------------------

    def set_desk(self, state: Any, image_lists: Dict[str, List[Dict[str, Any]]], *, current_sys_id: str = '',
                 document_desk: bool = False, pending: Iterable[str] = (), silent: Iterable[str] = ()) -> None:
        """Redraw for the desk ``state`` (its entries and the reader's choices). ``pending``: the
        manuscripts whose image lists are on their way."""
        self._state = state
        self._image_lists = dict(image_lists)
        self._pending, self._silent = frozenset(pending), frozenset(silent)
        self._current_sys_id = current_sys_id or ''
        self._document_desk = bool(document_desk)
        self._rebuild()

    def viewer_of(self, key: str) -> Optional[ZoomableScrollArea]:
        """The large image ``key`` (``image_key``), while it is on show."""
        if self.main_viewer is not None and self.shown_key == key:
            return self.main_viewer
        return self._stack_viewers.get(key)

    def _viewer(self, name: str) -> ZoomableScrollArea:
        """A large image's view."""
        viewer = ZoomableScrollArea()
        viewer.setObjectName(name)
        viewer.image_changed.connect(self.images_changed)
        return viewer

    def current_view(self) -> str:
        if self._state is None:
            return VIEW_ALL
        return desk_view(self._state, self._document_desk)

    def stack_scroll_bar(self):
        """The all-images stack's scroll bar, for the text side to scroll in step with (None
        in the other views)."""
        if self._stack_scroll is None or sip.isdeleted(self._stack_scroll):
            return None
        return self._stack_scroll.verticalScrollBar()

    def stack_marks(self) -> tuple:
        """Where each manuscript begins in the all-images stack, and its scroll bar's greatest value
        (``in_step``)."""
        return ([card.y() for _item, card in self._places.values() if card is not None],
                self._stack_scroll.verticalScrollBar().maximum())

    def reveal(self, sys_id: str) -> None:
        """A manuscript just added: its images brought into sight, now or once their list is here."""
        self._to_reveal = sys_id
        self._bring_into_sight()

    def shutdown(self) -> None:
        """Let every loader go (the desk is being left)."""
        self._still.stop()
        self._settling.stop()
        self._waiting = {}
        self._retire_loaders()
        if self.puzzle_view is not None and not sip.isdeleted(self.puzzle_view):
            self.puzzle_view.shutdown()

    # -- drawing --------------------------------------------------------------

    def _choose_view(self, view: str) -> None:
        if self._state is None or view == self.current_view():
            self._sync_buttons()
            return
        self._state.image_view = view
        self._to_reveal = ''
        self._puzzles_found = None  # entering the puzzles looks for them afresh
        self._rebuild(another_view=True)
        self.view_changed.emit()

    def _sync_buttons(self) -> None:
        view = self.current_view()
        offered = self._state is not None and join_is_offered(e.sys_id for e in self._state.entries)
        self.view_buttons[VIEW_JOIN].setVisible(offered)
        for name, button in self.view_buttons.items():
            button.setChecked(name == view)

    def _retire_loaders(self) -> None:
        for loader in self._loaders:
            _retire_worker(loader, 'image_loaded', 'load_failed')
        self._loaders = []
        self._thumb_queue = []
        self._thumbs_going = {}
        self._main_loader = None

    def _rebuild(self, another_view: bool = False) -> None:
        # A redraw for something that arrived leaves the reader where they were.
        self._kept = None if another_view else self._kept or [self._place(self.strip), self._place(self._stack_scroll)]
        self._reader = None
        self._retire_loaders()
        if self.puzzle_view is not None and not sip.isdeleted(self.puzzle_view):
            self.puzzle_view.shutdown()
        self.puzzle_view = None
        self._stack_scroll = None
        self._stack_viewers = {}
        self._slots = {}
        self._waiting = {}
        self._places = {}
        self.viewers = []
        self.main_viewer = None
        self.strip = None
        self.shown_key = None
        self._thumb_items = {}
        for cell in (self.head_cell, self.main_cell, self.side_cell):
            self._fill(cell, None)
        self._sync_buttons()
        if self._state is None:
            return
        images = desk_images(self._state.entries, self._image_lists)
        view = self.current_view()
        self.count_label.setText(f"{len(images)} {tr('images')}")
        self.count_label.setVisible(view != VIEW_JOIN)
        if view == VIEW_JOIN:
            self._build_puzzles()
        elif view == VIEW_ONE:
            self._build_one(images)
        else:
            self._build_all(images)
        self.images_changed.emit()      # those that were here are gone
        self._settling.start(0)     # once it is laid out

    def _tops(self, area: Any) -> Dict[str, int]:
        """How far down each manuscript begins in the list, and each and its images in the stack of them all."""
        if area is self.strip:
            at = area.verticalScrollBar().value()
            return {sid: area.visualItemRect(item).top() + at for sid, (item, _card) in self._places.items()}
        return {key: part.y() for key, part in (*((sid, card) for sid, (_item, card) in self._places.items()),
                                                *self._slots.items()) if part is not None}

    def _place(self, area: Any) -> tuple:
        """Where the reader is in *area*: how far down, what is there, and how far into it. What stands above
        may grow, or its images come later, and then the same height is another place."""
        at = 0 if area is None or sip.isdeleted(area) else area.verticalScrollBar().value()
        above = [(top, key) for key, top in self._tops(area).items() if top <= at] if at else []
        top, key = max(above, default=(0, ''))
        return at, key, at - top

    def _go_to(self, area: Any, place: Optional[tuple]) -> None:
        """Back to what ``_place`` found there."""
        if area is not None and place and place[0] and not sip.isdeleted(area):
            at, key, into = place
            top = self._tops(area).get(key)
            area.verticalScrollBar().setValue(at if top is None else top + into)

    def _stack_moved(self, _value: int) -> None:
        self._reader = self._place(self._stack_scroll)
        self._still.start()

    def _stack_grew(self, _least: int, _most: int) -> None:
        self._go_to(self._stack_scroll, self._reader)
        self._still.start()

    def _settle(self) -> None:
        kept, self._kept = self._kept, None
        for area, place in zip((self.strip, self._stack_scroll), kept or ()):
            self._go_to(area, place)
        self._bring_into_sight()
        self._fill_in_sight()

    def _bring_into_sight(self) -> None:
        item, card = self._places.get(self._to_reveal) or (None, None)
        if item is None or self.strip is None or sip.isdeleted(self.strip):
            return
        self.strip.scrollToItem(item, QAbstractItemView.ScrollHint.PositionAtTop)
        if card is not None and self._stack_scroll is not None:
            self._stack_scroll.verticalScrollBar().setValue(card.y())
        if self._to_reveal not in self._pending:
            self._to_reveal = ''

    def _load(self, url: str, on_image: Callable[[Any], None], on_failed: Callable[[], None]) -> ImageLoaderThread:
        loader = ImageLoaderThread(url)
        loader.image_loaded.connect(lambda img: on_image(bounded_image(img)))
        loader.load_failed.connect(on_failed)
        self._loaders.append(loader)
        loader.start()
        return loader

    def _none_yet(self, sys_id: str) -> str:
        return self._why_none([sys_id])

    def _why_none(self, sys_ids: List[str]) -> str:
        if self._pending.intersection(sys_ids):
            return tr("Loading...")
        return tr("The library's image server is not answering.") if self._silent.intersection(sys_ids) else tr(
            "No images available")

    # The list column: every image, under its manuscript's name ------------------

    def _build_strip(self, images: List[Dict[str, Any]], on_pick: Callable[[Dict[str, Any]], None]) -> QListWidget:
        strip = picture_list('rd-filmstrip')
        strip.setAccessibleName(tr("All images"))
        for frag_idx, entry in enumerate(self._state.entries):
            heading = QListWidgetItem(entry.shelfmark)
            heading.setFlags(Qt.ItemFlag.NoItemFlags)
            heading.setToolTip(entry.shelfmark)
            heading.setForeground(strip.palette().text())
            font = heading.font()
            font.setBold(True)
            heading.setFont(font)
            heading.setData(ROOM_ROLE, (False, 1))
            strip.addItem(heading)
            self._places[entry.sys_id] = (heading, None)
            own = [image for image in images if image['frag_idx'] == frag_idx]
            if not own:
                nothing = QListWidgetItem(self._none_yet(entry.sys_id))
                nothing.setFlags(Qt.ItemFlag.NoItemFlags)
                nothing.setData(ROOM_ROLE, (False, 2))
                strip.addItem(nothing)
            for image in own:
                item = QListWidgetItem(image['label'])
                item.setData(Qt.ItemDataRole.UserRole, image['key'])
                item.setToolTip(f"{image['shelfmark']} {image['label']}")
                item.setData(ROOM_ROLE, (True, 1))
                item.setTextAlignment(Qt.AlignmentFlag.AlignHCenter | Qt.AlignmentFlag.AlignTop)
                strip.addItem(item)
                self._thumb_items[image['key']] = item
        by_key = {i['key']: i for i in images}

        def picked(item: QListWidgetItem) -> None:
            image = by_key.get(item.data(Qt.ItemDataRole.UserRole))
            if image is not None:
                on_pick(image)

        strip.itemClicked.connect(picked)
        strip.itemActivated.connect(picked)
        self.strip = strip
        return strip

    def _place_tools(self, frag_idx: int) -> QWidget:
        return place_tools(self._state.entries[frag_idx].sys_id, frag_idx, len(self._state.entries),
                           self.move_requested.emit, self.remove_requested.emit)

    # All images ------------------------------------------------------------

    def _build_all(self, images: List[Dict[str, Any]]) -> None:
        self._fill(self.side_cell, self._build_strip(images, self._scroll_to))
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)
        container = QWidget()
        layout = QVBoxLayout(container)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(4)
        # The height of an image's line of controls, for the images that have none yet.
        room = max(b.sizeHint().height() for b in (self.hide_button, flat(QToolButton(), "tune")))
        for frag_idx, entry in enumerate(self._state.entries):
            card = Panel(line(flow_group(_name_button(entry.sys_id, entry.shelfmark, self.navigate_requested.emit)),
                              after=(self._place_tools(frag_idx),)), card=True)
            card.setObjectName(f"rd-img-frag-{frag_idx}")
            layout.addWidget(card)
            self._places[entry.sys_id] = (self._places[entry.sys_id][0], card)
            own = [image for image in images if image['frag_idx'] == frag_idx]
            if not own:
                layout.addWidget(said(self._none_yet(entry.sys_id)))
            for image in own:
                slot = QWidget()
                slot.setMinimumHeight(room + container.layout().spacing() + STACK_IMAGE_HEIGHT)
                layout.addWidget(slot)
                self._slots[image['key']] = slot
                self._waiting[image['key']] = image
                self._thumb_queue.append((image['key'], image['url']))
        layout.addStretch()
        scroll.setWidget(container)
        # Its range changes as it is laid out and as the window does.
        scroll.verticalScrollBar().valueChanged.connect(self._stack_moved)
        scroll.verticalScrollBar().rangeChanged.connect(self._stack_grew)
        self._stack_scroll = scroll
        self._fill(self.main_cell, scroll)

    def _fill_slot(self, image: Dict[str, Any]) -> None:
        """All images: one of them in its room, with its controls; its thumbnail in the list is of the
        same image."""
        key, slot = image['key'], self._slots[image['key']]
        viewer = self._viewer(f"rd-viewer-{image['frag_idx']}-{image['index']}")
        viewer.setMinimumHeight(STACK_IMAGE_HEIGHT)
        viewer.setMaximumHeight(600)
        column = QVBoxLayout(slot)
        column.setContentsMargins(0, 0, 0, 0)
        column.setSpacing(slot.parentWidget().layout().spacing())
        for part in (line(flow_group(_side_label(image['label'])), after=(image_tools(viewer),)), viewer):
            column.addWidget(part)
            part.show()     # the layout shows it later, and until then the room is closed and the list jumps
        slot.setMinimumHeight(0)            # its content's, which grows with the letters
        self.viewers.append(viewer)
        self._stack_viewers[key] = viewer
        viewer.set_status_message(tr("Loading..."))
        self._thumb_queue = [q for q in self._thumb_queue if q[0] != key]

        def loaded(img: Any) -> None:
            viewer.set_image(QPixmap.fromImage(img))
            self._set_thumb(key, img)

        def failed() -> None:
            viewer.set_status_message(tr("No Image"))

        if key in self._thumbs_going:       # its thumbnail's load is on its way, and brings the same image
            self._thumbs_going[key] = (loaded, failed)
        else:
            self._load(image['url'], loaded, failed)

    def _fill_in_sight(self) -> None:
        """All images: those in sight and a window's height around them; then the list's thumbnails.
        A desk may hold hundreds, and all of them at once held the window up for most of a minute."""
        area = self._stack_scroll
        if area is not None and not sip.isdeleted(area) and self._waiting:
            # In a narrow pane the controls stand under the image's name: the empty rooms are as high.
            filled = next((slot for key, slot in self._slots.items() if key not in self._waiting), None)
            high = filled.height() if filled is not None else 0
            for key in self._waiting if high > STACK_IMAGE_HEIGHT else ():
                self._slots[key].setMinimumHeight(high)
            area.widget().layout().activate()
            height = area.viewport().height()
            least, most = area.verticalScrollBar().value() - height, area.verticalScrollBar().value() + 2 * height
            for key in [key for key in self._waiting if self._slots[key].y() < most
                        and self._slots[key].geometry().bottom() > least]:
                self._fill_slot(self._waiting.pop(key))
        if not self._still.isActive():      # else more may come into sight, and be fetched twice
            self._next_thumbs()

    def _scroll_to(self, image: Dict[str, Any]) -> None:
        """All images: a thumbnail brings its image into view."""
        slot = self._slots.get(image['key'])
        if slot is not None and self._stack_scroll is not None and not sip.isdeleted(slot):
            self._stack_scroll.ensureWidgetVisible(slot, 0, 0)

    # One at a time -----------------------------------------------------------

    def _build_one(self, images: List[Dict[str, Any]]) -> None:
        self._fill(self.side_cell, self._build_strip(images, self._choose_image))
        for image in images:
            self._thumb_queue.append((image['key'], image['url']))
        shown = shown_image(images, self._state.image_shown or None, self._current_sys_id)
        if shown is None:
            self._fill(self.main_cell, said(self._why_none([entry.sys_id for entry in self._state.entries])))
        else:
            # The shown image's own load fills its thumbnail; no second download of it.
            self._thumb_queue = [q for q in self._thumb_queue if q[0] != shown['key']]
            self._show_main(shown)
        self._next_thumbs()

    def _show_main(self, image: Dict[str, Any]) -> None:
        """The large image, and its controls above it, for ``image``."""
        if self._main_loader is not None:
            _retire_worker(self._main_loader, 'image_loaded', 'load_failed')
            self._loaders = [w for w in self._loaders if w is not self._main_loader]
            self._main_loader = None
        viewer = self._viewer('rd-viewer-shown')
        name = _name_button(image['sys_id'], image['shelfmark'], self.navigate_requested.emit)
        self._fill(self.head_cell, line(flow_group(name, _side_label(image['label']), spacing=0),
                                        after=(image_tools(viewer), self._place_tools(image['frag_idx']))))
        self._fill(self.main_cell, viewer)
        self.main_viewer = viewer
        self.shown_key = image['key']
        item = self._thumb_items.get(image['key'])
        if item is not None and self.strip is not None:
            self.strip.setCurrentItem(item)
        viewer.set_status_message(tr("Loading..."))

        def loaded(img: Any, v=viewer, key=image['key']) -> None:
            v.set_image(QPixmap.fromImage(img))
            self._set_thumb(key, img)  # its thumbnail too, if it has none yet

        self._main_loader = self._load(image['url'], loaded,
                                       lambda v=viewer: v.set_status_message(tr("No Image")))

    def _choose_image(self, image: Dict[str, Any]) -> None:
        if self._state is None or image['key'] == self.shown_key:
            return
        self._state.image_shown = image['key']
        self._show_main(image)
        self.image_chosen.emit()

    def _next_thumbs(self) -> None:
        """Start thumbnail loads up to THUMB_LOADS_AT_ONCE."""
        while self._thumb_queue and len(self._thumbs_going) < THUMB_LOADS_AT_ONCE:
            key, url = self._thumb_queue.pop(0)
            self._thumbs_going[key] = None
            self._load(url, lambda img, k=key: self._thumb_done(k, img), lambda k=key: self._thumb_done(k, None))

    def _thumb_done(self, key: str, image: Any) -> None:
        large = self._thumbs_going.pop(key, None)       # its large image came into sight meanwhile
        if large is not None:
            on_image, on_failed = large
            on_failed() if image is None else on_image(image)
        self._set_thumb(key, image)
        self._next_thumbs()

    def _set_thumb(self, key: str, image: Any) -> None:
        """The icon of thumbnail ``key``, scaled from ``image`` (the full image is not kept)."""
        item = self._thumb_items.get(key)
        if item is None or image is None or image.isNull() or not item.icon().isNull():
            return
        item.setIcon(list_icon(image, self))

    # Puzzle images -----------------------------------------------------------

    def _build_puzzles(self) -> None:
        from desktop.reading_desk_puzzles import PuzzleImagesView
        sys_ids = tuple(e.sys_id for e in self._state.entries)
        known = self._puzzles_found[1] if self._puzzles_found and self._puzzles_found[0] == sys_ids else None
        view = PuzzleImagesView(self._state, known=known, **self._puzzle_options)
        view.found.connect(lambda joins, ids=sys_ids: setattr(self, '_puzzles_found', (ids, joins)))
        view.open_requested.connect(self.open_puzzle_requested.emit)
        view.arrange_requested.connect(self.arrange_requested.emit)
        self.puzzle_view = view
        self._fill(self.head_cell, view.head)
        self._fill(self.main_cell, view)
        self._fill(self.side_cell, view.side)
        view.begin()  # after the connections: a quick answer must not miss them
