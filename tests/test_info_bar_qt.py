# -*- coding: utf-8 -*-
"""The five notification bars are one widget (``desktop/widgets/info_bar.py``), painted.

The bars over the tabs had five colour schemes and three heights (40, 40, 40, 32 and 36 px) and
stayed light in a dark window. These tests build each bar as the main window does, show them
together, and read the painted pixels under Fusion: one height, the kind's ground, the dark look
in a dark window, and a role button inside a bar still drawn as its role.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import gc
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QCoreApplication, QEvent, Qt  # noqa: E402
from PyQt6.QtGui import QColor, QFontMetrics  # noqa: E402
from PyQt6.QtWidgets import QApplication, QPushButton, QVBoxLayout, QWidget  # noqa: E402

from desktop import index_download, theme  # noqa: E402
from desktop.index_rebuild_bar import IndexRebuildBar  # noqa: E402
from desktop.startup_tips import TIPS_BY_KEY, TipStrip  # noqa: E402
from desktop.update_ui import TelemetryConsentBar, UpdateNotificationBar  # noqa: E402
from desktop.whats_new_tour import WhatsNewBar  # noqa: E402
from desktop.widgets.info_bar import InfoBar  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

NAMES = ("update", "whats_new", "telemetry", "tip", "index")


def _settle():
    for _ in range(5):
        QApplication.processEvents()


def _set_style(name):
    """Collect first and no collection during the walk (tests/test_desktop_theme_roles_qt.py)."""
    gc.collect()
    gc.disable()
    try:
        _APP.setStyle(name)
    finally:
        gc.enable()


@pytest.fixture(autouse=True)
def fusion():
    before_style, before_scheme = _APP.style().objectName(), dict(theme._scheme)
    _set_style("Fusion")
    theme._scheme["dark"] = False
    yield
    theme._scheme.update(before_scheme)
    _set_style(before_style)


def _window(width=1280, rtl=False, tip="flexible_shelfmark"):
    """The five bars forced on together, in the main window's order, as it fills them."""
    host = QWidget()
    if rtl:
        host.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    col = QVBoxLayout(host)
    col.setContentsMargins(0, 0, 0, 0)
    col.setSpacing(0)
    host.update, host.whats_new, host.telemetry = UpdateNotificationBar(), WhatsNewBar(), TelemetryConsentBar()
    host.tip, host.index = TipStrip(), IndexRebuildBar()
    for name in NAMES:
        col.addWidget(getattr(host, name))
    col.addStretch(1)
    host.update.show_update("12.8.0", "https://example.invalid", "")
    host.whats_new.show_news(7, "12.7.0")
    host.telemetry.show_reask()
    host.tip.set_tip(TIPS_BY_KEY[tip], "Show me", has_next=True)
    host.index.begin("beside")
    host.index.set_progress(42, 12)
    if QApplication.platformName() != "offscreen":
        host.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    host.resize(width, 400)
    host.show()
    _settle()
    return host


@pytest.fixture
def bars():
    host = _window()
    yield host
    host.close()
    host.deleteLater()


def _question_on_one_line(host):
    """The usage question wraps (a question answered with Enable is shown whole), and so does the
    tip, so the bars are compared with a short text in both: their full ones are longer than their
    room in a 1280 px row in some fonts (the offscreen platform's)."""
    host.telemetry.lbl_msg.setText("Help improve the program?")
    host.tip.lbl_msg.setText("A short tip.")
    _settle()


def _ground(bar) -> str:
    """The bar's ground, read in its corner, away from the line under it."""
    return bar.grab().toImage().pixelColor(2, 2).name()


def _line(bar) -> str:
    image = bar.grab().toImage()
    return image.pixelColor(image.width() // 2, image.height() - 1).name()


# -- one family ------------------------------------------------------------------------------------

def test_every_bar_is_an_info_bar(bars):
    for name in NAMES:
        assert isinstance(getattr(bars, name), InfoBar), name


def test_the_five_bars_shown_together_are_one_height(bars):
    """They were 40, 40, 40, 32 and 36 px. The tip and the usage question wrap their text, so
    each is the same height when its text is one line long (a short tip, at 1280 px, in any
    font)."""
    _question_on_one_line(bars)
    heights = {name: getattr(bars, name).height() for name in NAMES}
    assert len(set(heights.values())) == 1, heights
    assert heights["update"] >= theme.BAR_HEIGHT


def test_each_kind_paints_its_ground_and_its_line(bars):
    kinds = {"update": theme.INFO_KIND, "whats_new": theme.SUCCESS_KIND, "telemetry": theme.INFO_KIND,
             "tip": theme.INFO_KIND, "index": theme.INFO_KIND}
    for name, kind in kinds.items():
        bar, tones = getattr(bars, name), theme.bar_tones(kind, False)
        assert bar.kind == kind, name
        assert _ground(bar) == tones.bg, name
        assert _line(bar) == tones.border, name


def test_the_text_links_and_close_button_are_the_kinds_text_colour(bars):
    """"Don't ask again" was grey and the links bold in one bar, plain in another."""
    for name in NAMES:
        bar = getattr(bars, name)
        assert bar.lbl_msg.palette().windowText().color() == QColor(theme.bar_tones(bar.kind).text), name
    info_text = QColor(theme.bar_tones(theme.INFO_KIND).text)
    for button in (bars.update.btn_notes, bars.update.btn_dismiss, bars.telemetry.btn_learn_more,
                   bars.telemetry.btn_never, bars.telemetry.btn_dismiss, bars.tip.btn_off, bars.tip.btn_close):
        assert button.palette().buttonText().color() == info_text, button.text()
    assert bars.whats_new.btn_close.palette().buttonText().color() == \
        QColor(theme.bar_tones(theme.SUCCESS_KIND).text)
    for link in (bars.update.btn_notes, bars.telemetry.btn_never, bars.tip.btn_off):
        assert not link.font().bold(), link.text()


def test_no_part_of_a_bar_carries_a_style_string_but_its_role_buttons(bars):
    """The bar's one sheet names every look; a role button's sheet is the role's."""
    for name in NAMES:
        bar = getattr(bars, name)
        assert bar.styleSheet() == theme.info_bar_sheet(bar.kind, False), name
        for child in bar.findChildren(QWidget):
            if theme.role_of(child) is not None:
                assert child.styleSheet() == theme.build_stylesheet(False), (name, child.text())
            else:
                assert child.styleSheet() == "", (name, type(child).__name__)


def test_a_role_button_inside_a_bar_keeps_the_roles_look(bars):
    for button in (bars.update.btn_download, bars.whats_new.btn_tour, bars.telemetry.btn_enable,
                   bars.tip.btn_show):
        assert theme.role_of(button) == theme.PRIMARY_ROLE
        image = button.grab().toImage()
        assert image.pixelColor(theme.RADIUS + 3, image.height() // 2).name() == theme.LIGHT.primary_bg
    assert theme.role_of(bars.tip.btn_next) == theme.QUIET_ROLE


def test_the_mark_is_the_kinds_colour(bars):
    for name in NAMES:
        bar = getattr(bars, name)
        mark = bar.mark.grab().toImage()
        side = min(mark.width(), mark.height())
        # Inside the circle, left of the sign (the tick starts at 0.28 of it, with a round cap).
        assert mark.pixelColor(int(mark.width() / 2 - side * 0.38), mark.height() // 2).name() == \
            theme.bar_tones(bar.kind, False).accent, name


def test_the_mark_is_a_line_of_text_tall(bars):
    assert bars.update.mark.height() == bars.update.mark.fontMetrics().height()


# -- the index bar's two kinds ---------------------------------------------------------------------

def test_the_index_bar_needs_an_action_without_an_index_and_informs_while_it_builds(bars):
    win = type("W", (), {})()
    win.index_rebuild_bar = bars.index
    index_download.mark_no_index(win)
    _settle()
    assert bars.index.kind == theme.ACTION_KIND
    assert _ground(bars.index) == theme.bar_tones(theme.ACTION_KIND).bg
    assert theme.role_of(bars.index.btn_action) == theme.PRIMARY_ROLE
    assert not bars.index.btn_action.isHidden() and bars.index.bar.isHidden()
    assert bars.index.height() == bars.update.height()
    bars.index.begin("beside")
    _settle()
    assert bars.index.kind == theme.INFO_KIND
    assert _ground(bars.index) == theme.bar_tones(theme.INFO_KIND).bg
    assert bars.index.btn_action.isHidden() and not bars.index.bar.isHidden()


def test_the_progress_bar_fills_with_the_kinds_colour(bars):
    bars.index.set_progress(100, 0)
    _settle()
    bar = bars.index.bar
    image = bar.grab().toImage()
    assert image.pixelColor(image.width() // 2, image.height() // 2).name() == theme.bar_tones("info").accent


# -- dark ------------------------------------------------------------------------------------------

def test_a_switch_to_dark_draws_every_bar_dark():
    """The bars were light in a dark window, beside dark role buttons."""
    host = _window()
    try:
        _question_on_one_line(host)
        theme._use(_APP, True)
        _settle()
        for name in NAMES:
            bar = getattr(host, name)
            assert bar.styleSheet() == theme.info_bar_sheet(bar.kind, True), name
            assert _ground(bar) == theme.bar_tones(bar.kind, True).bg, name
        heights = {getattr(host, name).height() for name in NAMES}
        assert len(heights) == 1, heights
        theme._use(_APP, False)
        _settle()
        assert _ground(host.update) == theme.bar_tones(theme.INFO_KIND, False).bg
    finally:
        host.close()
        host.deleteLater()


def test_a_bar_made_in_a_dark_window_is_dark():
    theme._scheme["dark"] = True
    bar = WhatsNewBar()
    try:
        assert bar.styleSheet() == theme.info_bar_sheet(theme.SUCCESS_KIND, True)
    finally:
        bar.deleteLater()


# -- the row ---------------------------------------------------------------------------------------

def test_a_long_message_never_holds_the_window_wide():
    """A label that does not wrap asks for its whole line as its least width (the What's New
    bar's fault in 11.0.0); every one-line bar now lets its message be cut short, and the
    question wraps instead."""
    for bar in (UpdateNotificationBar(), TelemetryConsentBar(), IndexRebuildBar()):
        try:
            bar.lbl_msg.setText("A very long line " * 40)
            assert bar.minimumSizeHint().width() < 700, type(bar).__name__
        finally:
            bar.deleteLater()


def test_a_long_tip_wraps_and_the_strip_grows():
    host = _window(width=700, tip="cross_paragraph")
    try:
        assert host.tip.height() > host.update.height()
        assert host.tip.lbl_msg.wordWrap()
    finally:
        host.close()
        host.deleteLater()


def _whole_message_shown(bar) -> bool:
    """Every word of the bar's message is on screen: on one line, or wrapped with the room its
    lines need."""
    label = bar.lbl_msg
    if label.fontMetrics().horizontalAdvance(label.text()) <= label.contentsRect().width():
        return True
    return label.wordWrap() and label.height() >= label.heightForWidth(label.width())


def test_a_message_that_grows_is_shown_whole_and_a_bar_that_goes_leaves_no_band():
    """Also in a window whose layout waits for a request that was lost, as the main window's is after a search."""
    host = _window(width=700, tip="cross_paragraph")
    host.resize(700, 900)
    _settle()

    def lose_a_request():
        host.update.updateGeometry()
        QCoreApplication.removePostedEvents(host, QEvent.Type.LayoutRequest.value)
    try:
        before, below = host.tip.height(), host.index.y()
        lose_a_request()
        host.tip.lbl_msg.setText(host.tip.lbl_msg.text() + " and more words" * 4)
        _settle()
        assert host.tip.height() > before and _whole_message_shown(host.tip)
        lose_a_request()
        host.tip.hide()
        _settle()
        assert host.index.y() < below
    finally:
        host.close()
        host.deleteLater()


@pytest.mark.parametrize("lang", ["en", "he"])
def test_the_tips_buttons_leave_room_for_the_tip_in_the_narrowest_window(lang, monkeypatch):
    """With letters about as wide as a real font's at the program's largest text (the offscreen
    platform's are twice that), and the longest label of the first button."""
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    before, font = _APP.font(), _APP.font()
    while QFontMetrics(font).averageCharWidth() > 8 and font.pointSizeF() > 1:
        font.setPointSizeF(font.pointSizeF() - 0.5)
        _APP.setFont(font)
    strip = TipStrip()
    try:
        strip.set_tip(TIPS_BY_KEY["cross_paragraph"], genizah_core.tr("Build the index"), has_next=True, has_previous=True)
        buttons = (strip.btn_show, strip.btn_previous, strip.btn_next, strip.btn_off, strip.btn_close)
        assert len({b.text() for b in buttons}) == 5
        strip.resize(800, 200)
        _settle()
        assert strip.minimumSizeHint().width() <= 700
        assert all(b.width() >= b.minimumSizeHint().width() for b in buttons)
        assert strip.lbl_msg.width() >= 180
    finally:
        strip.deleteLater()
        _APP.setFont(before)


@pytest.mark.parametrize("rtl", [False, True], ids=["ltr", "rtl"])
def test_the_usage_question_is_shown_whole_in_the_narrowest_window(rtl):
    """At the main window's least width (800 px) the question is longer than its room on one
    line. A one-line bar cut it short there while Enable, which opts in, stayed beside it; the
    question wraps, and the bar grows a line."""
    host = _window(width=800, rtl=rtl)
    try:
        bar = host.telemetry
        label = bar.lbl_msg
        assert label.fontMetrics().horizontalAdvance(label.text()) > label.contentsRect().width()
        assert _whole_message_shown(bar)
        assert bar.height() > host.update.height()              # a line more than a one-line bar
        assert bar.btn_enable.isVisible() and bar.btn_dismiss.isVisible()
        assert bar.minimumSizeHint().width() < 800              # it does not hold the window wide
    finally:
        host.close()
        host.deleteLater()


def test_the_row_is_mirrored_in_hebrew():
    host = _window(rtl=True)
    try:
        for name in ("update", "telemetry"):
            bar = getattr(host, name)
            assert bar.mark.x() > bar.lbl_msg.x(), name               # the mark at the right
            assert bar.btn_dismiss.x() < bar.lbl_msg.x(), name        # the close button at the left
    finally:
        host.close()
        host.deleteLater()


def test_the_close_button_is_last_and_larger_than_the_text(bars):
    for bar, close in ((bars.update, bars.update.btn_dismiss), (bars.tip, bars.tip.btn_close)):
        row = bar.layout()
        assert row.itemAt(row.count() - 1).widget() is close
        assert close.font().pointSizeF() > bar.lbl_msg.font().pointSizeF()
        assert close.toolTip() and close.accessibleName() == close.toolTip()


def test_the_buttons_keep_their_signals(bars):
    got = []
    bars.update.update_requested.connect(lambda *a: got.append("update"))
    bars.update.notes_requested.connect(lambda *a: got.append("notes"))
    bars.update.dismissed.connect(lambda *a: got.append("dismiss"))
    for button in (bars.update.btn_download, bars.update.btn_notes, bars.update.btn_dismiss):
        button.click()
    assert got == ["update", "notes", "dismiss"]
    assert bars.update.isHidden()


def _signals_heard(bar, names):
    got = []
    for name in names:
        getattr(bar, name).connect(lambda *a, name=name: got.append(name))
    return got


@pytest.mark.parametrize("button, signal, hides", [
    ("btn_enable", "enable_requested", False),          # the one way to opt in
    ("btn_learn_more", "learn_more", False),
    ("btn_never", "never_ask_requested", True),
    ("btn_dismiss", "dismissed", True),
])
def test_each_button_of_the_usage_question_sends_its_own_signal_alone(bars, button, signal, hides):
    bar = bars.telemetry
    got = _signals_heard(bar, ("enable_requested", "learn_more", "never_ask_requested", "dismissed"))
    getattr(bar, button).click()
    _settle()
    assert got == [signal]
    assert bar.isHidden() == hides


@pytest.mark.parametrize("button, signal", [
    ("btn_tour", "tour_requested"), ("btn_news", "window_requested"), ("btn_close", "dismissed")])
def test_each_button_of_whats_new_sends_its_own_signal_alone(bars, button, signal):
    bar = bars.whats_new
    got = _signals_heard(bar, ("tour_requested", "window_requested", "dismissed"))
    getattr(bar, button).click()
    _settle()
    assert got == [signal]
    assert not bar.isHidden()       # its owner takes it away (tests/test_whats_new_tour_qt.py)


def test_a_plain_button_given_to_a_bar_takes_the_pointing_hand():
    bar = InfoBar()
    try:
        button = bar.add_button(QPushButton("x"))
        assert button.cursor().shape() == Qt.CursorShape.PointingHandCursor
    finally:
        bar.deleteLater()
