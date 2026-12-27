# -*- coding: utf-8 -*-
"""Check boxes and radio buttons show in a dark window (``desktop/box_style.py``), measured on the
painted pixels.

An unticked box was close to invisible in Windows' dark mode: Fusion drew its edge ``#333333`` on a
``#1e1e1e`` window, and filled it with the darkest shade of the user's accent colour. The dark palette
here is the one Qt 6.10 gives on Windows, that shade included.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import gc
import os
from contextlib import contextmanager
from pathlib import Path

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QRect, Qt  # noqa: E402
from PyQt6.QtGui import QColor, QImage, QPainter, QPalette  # noqa: E402
from PyQt6.QtWidgets import (  # noqa: E402
    QApplication, QCheckBox, QFrame, QGroupBox, QListWidget, QListWidgetItem, QMenu, QRadioButton, QStyle,
    QStyleOptionButton, QTableWidget, QTableWidgetItem, QTreeWidget, QTreeWidgetItem, QVBoxLayout)

from desktop import box_style, theme  # noqa: E402
from desktop.ui_widgets import CheckBoxHeader  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
REPO = Path(__file__).resolve().parent.parent

OFF, ON, HALF = Qt.CheckState.Unchecked, Qt.CheckState.Checked, Qt.CheckState.PartiallyChecked
_Role, _Group = QPalette.ColorRole, QPalette.ColorGroup

LIGHT = {"Window": "#f0f0f0", "Base": "#ffffff", "Button": "#f0f0f0", "text": "#000000", "off": "#787878"}
DARK = {"Window": "#1e1e1e", "Base": "#2d2d2d", "Button": "#3c3c3c", "text": "#ffffff", "off": "#9d9d9d"}
#: What Windows gives a check box and a radio button for a Base in dark mode.
ACCENT_BASE = "#0f1d31"


def _palette(colours) -> QPalette:
    pal = QPalette()
    for role in ("Window", "Base", "Button"):
        pal.setColor(getattr(_Role, role), QColor(colours[role]))
    pal.setColor(_Group.Disabled, _Role.Base, QColor(colours["Window"]))
    for role in (_Role.Text, _Role.WindowText, _Role.ButtonText):
        pal.setColor(role, QColor(colours["text"]))
        pal.setColor(_Group.Disabled, role, QColor(colours["off"]))
    return pal


def _use(colours) -> None:
    """Give the program these colours, as Qt does when Windows' theme changes."""
    pal = _palette(colours)
    _APP.setPalette(pal)
    own = QPalette(pal)
    if colours is DARK:
        for group in (_Group.Active, _Group.Inactive):
            own.setColor(group, _Role.Base, QColor(ACCENT_BASE))
    for name in ("QCheckBox", "QRadioButton"):
        _APP.setPalette(own, name)
    for _ in range(3):
        _APP.processEvents()


def _set_style(style) -> None:
    """As ``tests/test_desktop_theme_roles_qt.py::_set_style``: no collection during Qt's walk."""
    gc.collect()
    gc.disable()
    try:
        _APP.setStyle(style)
    finally:
        gc.enable()


@contextmanager
def program_in(colours=None):
    """The application in the program's own style, with *colours* when given; as it was, afterwards."""
    before_style, before_palette = _APP.style().objectName(), QPalette(_APP.palette())
    _set_style(theme.fusion())
    try:
        if colours is not None:
            _use(colours)
        yield
    finally:
        _APP.setPalette(before_palette)
        _set_style(before_style)


@pytest.fixture(autouse=True)
def program():
    with program_in():
        yield


# -- every kind of box, with no words: what is painted beside the ground is the box ---------------

def _check_box(state, enabled):
    box = QCheckBox()
    box.setTristate(True)
    box.setCheckState(state)
    box.setEnabled(enabled)
    return box


def _radio(state, enabled):
    button = QRadioButton()
    button.setChecked(state == ON)
    button.setEnabled(enabled)
    return button


def _group_box(state, enabled):
    box = QGroupBox(" ")
    box.setCheckable(True)
    box.setChecked(state == ON)
    box.setEnabled(enabled)
    box.setFlat(True)                # no frame
    return box


def _item(item, state, enabled):
    item.setFlags((item.flags() | Qt.ItemFlag.ItemIsUserCheckable) if enabled else Qt.ItemFlag.ItemIsUserCheckable)
    return item


def _list(state, enabled):
    view = QListWidget()
    _item(QListWidgetItem("", view), state, enabled).setCheckState(state)
    return view


def _tree(state, enabled):
    view = QTreeWidget()
    view.setHeaderHidden(True)
    _item(QTreeWidgetItem(view, [""]), state, enabled).setCheckState(0, state)
    return view


def _table(state, enabled):
    view = QTableWidget(1, 1)
    view.setShowGrid(False)
    view.horizontalHeader().hide()
    view.verticalHeader().hide()
    item = _item(QTableWidgetItem(""), state, enabled)
    item.setCheckState(state)
    view.setItem(0, 0, item)
    return view


def _header(state, _enabled):
    view = QTableWidget(0, 1)
    header = CheckBoxHeader(view)
    header.isChecked = state == ON
    view.setHorizontalHeader(header)
    view.setHorizontalHeaderLabels([""])
    view.horizontalHeader().setSortIndicatorShown(False)
    return view


def _menu(state, enabled):
    menu = QMenu()
    action = menu.addAction(" ")
    action.setCheckable(True)
    action.setChecked(state == ON)
    action.setEnabled(enabled)
    return menu


KINDS = {"check box": _check_box, "radio button": _radio, "group box": _group_box, "list": _list, "tree": _tree,
         "table": _table, "table header": _header, "menu": _menu}
HAS_HALF = ("check box", "list", "tree", "table")
CAN_BE_OFF = tuple(kind for kind in KINDS if kind != "table header")


def _paint(widget):
    """The widget's picture, one pixel to a pixel."""
    if isinstance(widget, QMenu):
        widget.adjustSize()
    else:
        widget.resize(120, 60)
    picture = widget.grab()
    image = picture.toImage()
    assert not image.isNull()
    return image


def _picture(kind, state=OFF, enabled=True):
    widget = KINDS[kind](state, enabled)
    try:
        return _paint(widget)
    finally:
        widget.deleteLater()


def _luminance(colour: QColor) -> float:
    def part(value):
        return value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055) ** 2.4
    return 0.2126 * part(colour.redF()) + 0.7152 * part(colour.greenF()) + 0.0722 * part(colour.blueF())


def _contrast(one: QColor, other: QColor) -> float:
    a, b = sorted((_luminance(one), _luminance(other)), reverse=True)
    return (a + 0.05) / (b + 0.05)


def _pixels(image):
    return [QColor(image.pixel(x, y)) for y in range(image.height()) for x in range(image.width())]


def _count(image, colour: str) -> int:
    """How many pixels are that colour, or within a rounding step of it."""
    want = QColor(colour)
    return sum(1 for got in _pixels(image)
               if max(abs(got.red() - want.red()), abs(got.green() - want.green()),
                      abs(got.blue() - want.blue())) <= 2)


def _ground(kind) -> QColor:
    """What the box stands on: the colour beside it, in the widget's own picture."""
    image = _picture(kind)
    if kind == "table header":
        return max((QColor(image.pixel(2, y)) for y in range(4, 16)), key=_luminance)
    if kind in ("list", "tree", "table"):
        return QColor(image.pixel(100, 50))
    if kind == "menu":
        return QColor(image.pixel(image.width() - 4, image.height() // 2))
    return QColor(image.pixel(110, 55))


@pytest.mark.parametrize("kind", KINDS)
def test_an_unticked_box_stands_out_in_a_dark_window(kind):
    _use(DARK)
    ground = _ground(kind)
    most = max(_contrast(pixel, ground) for pixel in _pixels(_picture(kind)))
    assert most >= 3, f"{kind}: the clearest pixel is {most:.2f}:1 on {ground.name()}"


@pytest.mark.parametrize("kind", [k for k in KINDS if k != "radio button"])
def test_the_whole_edge_is_drawn_not_a_part_of_it(kind):
    _use(DARK)
    # four sides of a box of 13 px or more; a ring's pixels are blended with what is behind it
    assert _count(_picture(kind), theme.BOX_EDGE) >= 4 * 12


@pytest.mark.parametrize("kind", CAN_BE_OFF)
def test_a_disabled_box_shows_and_is_dimmer(kind):
    _use(DARK)
    ground = _ground(kind)
    off = max(_contrast(pixel, ground) for pixel in _pixels(_picture(kind, enabled=False)))
    on = max(_contrast(pixel, ground) for pixel in _pixels(_picture(kind)))
    assert 2.5 <= off < on, f"{kind}: {off:.2f}:1 disabled, {on:.2f}:1 enabled, on {ground.name()}"


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("colours", [LIGHT, DARK], ids=["light", "dark"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_tick_shows_inside_the_box(kind, colours, enabled):
    if not enabled and kind not in CAN_BE_OFF:
        pytest.skip("the header's box is never disabled")
    _use(colours)
    pictures = {state: _pixels(_picture(kind, state, enabled))
                for state in ((OFF, ON, HALF) if kind in HAS_HALF else (OFF, ON))}
    for one, other in ((OFF, ON), (OFF, HALF), (HALF, ON)):
        if one in pictures and other in pictures:
            most = max(_contrast(a, b) for a, b in zip(pictures[one], pictures[other]))
            assert most >= (3 if enabled else 2), f"{kind}: {one.name} against {other.name}: {most:.2f}:1"


@pytest.mark.parametrize("make", [_check_box, _radio])
def test_the_fill_is_the_text_boxes_and_not_the_accent_colour(make):
    _use(DARK)
    box = make(OFF, True)
    image = _paint(box)
    assert _count(image, ACCENT_BASE) == 0
    assert _count(image, DARK["Base"]) >= 80
    box.deleteLater()


def test_a_box_shows_on_a_card_and_on_a_tabs_ground():
    _use(DARK)
    for ground in (DARK["Base"], "#4a4a4a"):
        card = QFrame()
        pal = card.palette()
        pal.setColor(_Role.Window, QColor(ground))
        card.setPalette(pal)
        card.setAutoFillBackground(True)
        QVBoxLayout(card).addWidget(QCheckBox())
        image = _paint(card)
        assert QColor(image.pixel(1, 1)).name() == ground
        most = max(_contrast(pixel, QColor(ground)) for pixel in _pixels(image))
        assert most >= 3, f"on {ground}: {most:.2f}:1"
        card.deleteLater()


def test_the_keyboards_focus_is_seen_on_the_box():
    _use(DARK)
    option = QStyleOptionButton()
    option.rect = QRect(4, 4, 14, 14)
    option.palette = _APP.palette()
    state = QStyle.StateFlag
    edges = {}
    for name, focus in (("rest", state.State_None), ("focus", state.State_HasFocus | state.State_KeyboardFocusChange)):
        option.state = state.State_Enabled | state.State_Off | focus
        image = QImage(22, 22, QImage.Format.Format_RGB32)
        image.fill(QColor(DARK["Window"]))
        painter = QPainter(image)
        _APP.style().drawPrimitive(QStyle.PrimitiveElement.PE_IndicatorCheckBox, option, painter)
        painter.end()
        edges[name] = (_count(image, theme.BOX_EDGE), _count(image, theme.DARK.quiet_focus))
    assert edges["rest"][0] >= 4 * 12 and edges["rest"][1] == 0
    assert edges["focus"][1] >= 4 * 12 and edges["focus"][0] == 0


def test_the_named_edges_read_on_the_grounds_a_box_stands_on():
    for ground in (DARK["Window"], DARK["Base"], "#323232"):                 # the window, a card or list, a menu
        assert _contrast(QColor(theme.BOX_EDGE), QColor(ground)) >= 4.5
        assert _contrast(QColor(theme.BOX_EDGE_OFF), QColor(ground)) >= 3


# -- what is left to Fusion -----------------------------------------------------------------------

def _all_pictures():
    return {(kind, state.name, enabled): _picture(kind, state, enabled)
            for kind in KINDS for state in (OFF, ON, HALF) for enabled in (True, False)}


def test_a_light_window_keeps_fusions_boxes_to_the_pixel():
    _use(LIGHT)
    ours = _all_pictures()
    _set_style("Fusion")
    _use(LIGHT)
    fusions = _all_pictures()
    assert [key for key in ours if ours[key] != fusions[key]] == []


def test_high_contrast_keeps_fusions_boxes(monkeypatch):
    _use(DARK)
    drawn = _picture("list")
    monkeypatch.setattr(box_style, "high_contrast", lambda: True)
    left_alone = _picture("list")
    _set_style("Fusion")
    _use(DARK)
    assert left_alone == _picture("list") != drawn


def test_high_contrast_is_read_from_the_system():
    assert box_style.high_contrast() is False


# -- the theme changes while the window is open ---------------------------------------------------

@pytest.mark.parametrize("kind", KINDS)
def test_an_open_window_follows_a_change_of_theme(kind):
    _use(LIGHT)
    widget = KINDS[kind](OFF, True)
    widget.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    light = _paint(widget)
    _use(DARK)
    dark = _paint(widget)
    _use(LIGHT)
    again = _paint(widget)
    assert light != dark and again == light
    if kind != "radio button":
        assert _count(dark, theme.BOX_EDGE) >= 4 * 12 and _count(light, theme.BOX_EDGE) < 12
    widget.deleteLater()


def test_an_open_window_follows_windows_own_switch():
    """The same through Qt's own colour scheme, where the platform has one (Windows)."""
    hints = _APP.styleHints()
    box = QCheckBox()
    box.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    seen = {}
    try:
        for scheme in (Qt.ColorScheme.Light, Qt.ColorScheme.Dark, Qt.ColorScheme.Light):
            hints.setColorScheme(scheme)
            for _ in range(5):
                _APP.processEvents()
            if hints.colorScheme() != scheme or theme.is_dark(_APP.palette()) != (scheme == Qt.ColorScheme.Dark):
                pytest.skip("this platform has no colour scheme to switch")
            seen.setdefault(scheme.name, []).append(_paint(box))
    finally:
        hints.unsetColorScheme()
        box.deleteLater()
    assert _count(seen["Dark"][0], theme.BOX_EDGE) >= 4 * 12
    assert seen["Light"][0] == seen["Light"][1] and _count(seen["Light"][0], theme.BOX_EDGE) < 12


def test_no_widget_has_boxes_of_its_own():
    """A widget's own ``::indicator`` rule is drawn in place of this style's boxes. The Parallels Search
    results had one, on which a ticked row could not be told from an unticked one."""
    own = [path.relative_to(REPO).as_posix() for path in (REPO / "genizah_app.py", *(REPO / "desktop").rglob("*.py"))
           if path.name != "box_style.py" and "::indicator" in path.read_text(encoding="utf-8")]
    assert own == []


def test_the_style_answers_to_fusions_name():
    """What reads the style's name and gives it back (the tests' fixtures do) finds Fusion."""
    assert _APP.style().objectName() == "fusion"
