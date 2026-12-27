# -*- coding: utf-8 -*-
"""Four desktop surfaces that drew a fixed look whatever the window's theme.

- The Joins Lab writes colours into its words and marks: they are drawn anew when the window's
  theme changes while it is open.
- The line-number gutter was 30 px for two digits, and in right-to-left text it stayed where it
  was when its pane grew: the text was drawn under it. sip never calls a ``resizeEvent`` set on
  the instance once the widget has had a resize, and the Joins Lab adds its gutter after layout.
- Personal Lists drew a list's name in its colour: gold, yellow, light orange on white at 1.2-1.7:1.
- The image viewers' ground was near-black (#222) in a light window, the Lists preview's too.

Each surface follows the window's lightness, the app's own test (Window lightness < 128).
"""
from __future__ import annotations

import ast
import os
import re
import sys
import types
from pathlib import Path

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

pytest.importorskip("PyQt6.QtWidgets")

if sys.platform.startswith("linux") and not os.environ.get("DISPLAY"):
    os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtGui import QColor, QPalette  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QTextBrowser, QTreeWidget  # noqa: E402

from desktop import lists_look  # noqa: E402
from desktop.widgets.line_number_text_edit import apply_line_numbered_text  # noqa: E402

REPO = Path(__file__).resolve().parent.parent
LIGHT, DARK = "#f0f0f0", "#1e1e1e"
#: Pale colours a list can have (the lists' palette, and colours synced from the website).
PALE = ["#FFD700", "#FFEB3B", "#FFB74D", "#00BCD4", "#4CAF50", "#FF9800", "#FFF176"]
#: Dark colours, for the dark theme.
DEEP = ["#795548", "#607D8B", "#9C27B0", "#1a237e", "#000000"]


@pytest.fixture(scope="module")
def qapp():
    app = QApplication.instance() or QApplication(sys.argv)
    yield app


def _palette(window_hex: str) -> QPalette:
    palette = QPalette(QApplication.palette())
    for role in (QPalette.ColorRole.Window, QPalette.ColorRole.Base):
        palette.setColor(role, QColor(window_hex))
    return palette


@pytest.fixture
def app_theme(qapp):
    """Set the whole application's palette (what Windows' light or dark gives), then restore."""
    original = QPalette(QApplication.palette())

    def set_theme(dark: bool):
        QApplication.setPalette(_palette(DARK if dark else LIGHT))
    yield set_theme
    QApplication.setPalette(original)


@pytest.fixture(autouse=True)
def _gutter_config(monkeypatch):
    monkeypatch.setattr("desktop.widgets.line_number_text_edit.load_app_config",
                        lambda: {"show_line_numbers": True})
    monkeypatch.setattr("desktop.widgets.line_number_text_edit.save_app_config", lambda _p: None)


# ---------- 1. The Joins Lab's marked words and its marks -----------------------------------------

def _colours_in(text: str) -> set:
    return {found.lower() for found in re.findall(r"#[0-9a-fA-F]{6}", text)}


def test_the_joins_labs_colours_follow_a_theme_switch_while_open(app_theme, monkeypatch):
    """Windows can switch between light and dark while the Joins Lab is open: a colour written into a
    result's words, the line of the table or the edge of a marked result is not the palette's to change."""
    from desktop import theme
    from desktop.joins_results import edge_of
    from tests.joins_lab_desktop import candidate, make_pane, show
    app_theme(False)
    pane = make_pane(monkeypatch)
    try:
        pane.wb.triage[candidate(1).sys_id] = "yes"
        show(pane, [candidate(1, text="אבג דהו", highlight_pattern="אבג")])
        seen = {}
        for dark in (False, True, False):
            app_theme(dark)
            QApplication.processEvents()
            card, shades = pane.cards[0], theme.shades(dark)
            assert _colours_in(card.words.text()), card.words.text()
            assert seen.setdefault(dark, card.words.text()) == card.words.text()
            assert card._mark == edge_of("yes", shades)
        assert _colours_in(seen[True]) != _colours_in(seen[False])
        pane.set_view("table")
        table = pane.view.table
        table._show_texts()
        light = table.cellWidget(0, table.TEXT).text()
        app_theme(True)
        QApplication.processEvents()
        assert _colours_in(table.cellWidget(0, table.TEXT).text()) != _colours_in(light)
    finally:
        pane.deleteLater()


# ---------- 2. The line-number gutter -----------------------------------------------------------

_LINES = "\n".join(
    "ואלנקטתין מן אספל תדלאן עלי יוד מתל עיני לאן קד יגי אליוד פי כתיר מן אלמואצע %d" % i
    for i in range(1, 31))


def _text_span(browser) -> tuple:
    """(leftmost, rightmost) x any laid-out line reaches, in the browser's own coordinates."""
    doc = browser.document()
    layout = doc.documentLayout()
    offset = browser.viewport().geometry().x() - browser.horizontalScrollBar().value()
    lo, hi = 10 ** 9, -1
    block = doc.firstBlock()
    while block.isValid():
        x = layout.blockBoundingRect(block).x()
        lines = block.layout()
        for i in range(lines.lineCount()):
            rect = lines.lineAt(i).naturalTextRect()
            lo = min(lo, offset + x + rect.left())
            hi = max(hi, offset + x + rect.right())
        block = block.next()
    return lo, hi


@pytest.mark.parametrize("rtl", [True, False])
def test_the_gutter_follows_a_pane_that_grows_after_it_was_added(qapp, rtl):
    """The Joins Lab's case: the pane is laid out (and resized) before the gutter is added, then
    grows. The gutter stays on the pane's leading edge, and no text is drawn under it."""
    browser = QTextBrowser()
    if rtl:
        browser.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    browser.show()
    browser.resize(300, 220)
    qapp.processEvents()                   # the pane has had its resize before the gutter
    apply_line_numbered_text(browser, _LINES, source_text=_LINES, is_html=False)
    qapp.processEvents()
    try:
        for width in (420, 360, 520):
            browser.resize(width, 220)
            qapp.processEvents()
            area = browser._line_number_area
            gutter = area.geometry()
            contents = browser.contentsRect()
            assert gutter.width() == area.gutter_width()
            lo, hi = _text_span(browser)
            if rtl:
                assert gutter.right() == contents.right(), (width, gutter, contents)
                assert hi < gutter.left(), f"text reaches x={hi}, the gutter starts at {gutter.left()}"
            else:
                assert gutter.left() == contents.left(), (width, gutter, contents)
                assert lo > gutter.right(), f"text starts at x={lo}, the gutter ends at {gutter.right()}"
    finally:
        browser.close()
        browser.deleteLater()


def test_the_gutter_is_narrow_and_its_largest_number_still_fits(qapp):
    browser = QTextBrowser()
    text = "\n".join("שורה" for _ in range(150))
    apply_line_numbered_text(browser, text, source_text=text, is_html=False)
    try:
        area = browser._line_number_area
        metrics = area.fontMetrics()
        # 3 digits and 4 px a side; it was 8 px a side (30 px for two digits).
        assert area.gutter_width() <= metrics.horizontalAdvance("999") + 8
        from desktop.widgets import line_number_text_edit as lnte
        assert area.gutter_width() - 2 * lnte._GUTTER_PADDING_PX >= metrics.horizontalAdvance("150")
    finally:
        browser.deleteLater()


@pytest.mark.parametrize("app_rtl", [True, False])
def test_the_numbers_keep_their_padding_from_the_text(qapp, app_rtl):
    """In the Hebrew interface the application is right-to-left, and QPainter mirrored the
    numbers' AlignRight to the gutter's text side: they touched the text."""
    from desktop.widgets import line_number_text_edit as lnte
    browser = QTextBrowser()
    browser.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    before = QApplication.layoutDirection()
    QApplication.setLayoutDirection(
        Qt.LayoutDirection.RightToLeft if app_rtl else Qt.LayoutDirection.LeftToRight)
    try:
        browser.resize(320, 260)
        browser.show()
        text = "\n".join("שורה" for _ in range(12))
        apply_line_numbered_text(browser, text, source_text=text, is_html=False)
        qapp.processEvents()
        area = browser._line_number_area
        image = area.grab().toImage()
        ratio = image.devicePixelRatio()
        background = image.pixel(image.width() - 1, image.height() - 1)
        ink = [x for x in range(image.width()) for y in range(0, image.height(), 2)
               if image.pixel(x, y) != background]
        assert ink, "no number painted"
        pad = lnte._GUTTER_PADDING_PX * ratio
        # the text is to the gutter's left (RTL): the numbers keep the padding on that side
        assert min(ink) >= pad - 1, (min(ink), pad)
        assert max(ink) <= image.width() - pad + 1, (max(ink), image.width(), pad)
    finally:
        QApplication.setLayoutDirection(before)
        browser.close()
        browser.deleteLater()


def test_a_gutter_added_before_its_window_is_shown_leaves_room_for_the_text(qapp):
    """isVisible() is False until the window is shown; the text's margin must not wait for it."""
    browser = QTextBrowser()
    browser.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    apply_line_numbered_text(browser, _LINES, source_text=_LINES, is_html=False)
    try:
        assert browser.viewportMargins().right() == browser._line_number_area.gutter_width()
    finally:
        browser.deleteLater()


# ---------- 3. Personal Lists -------------------------------------------------------------------

@pytest.mark.parametrize("dark", [False, True])
@pytest.mark.parametrize("colour", PALE + DEEP)
def test_a_list_name_reads_at_4_5_to_1_in_its_own_hue(colour, dark):
    background = QColor(DARK if dark else LIGHT)
    text = lists_look.readable_color(colour, background)
    assert lists_look.contrast_ratio(text, background) >= 4.5
    original = QColor(colour)
    if lists_look.contrast_ratio(original, background) >= 4.5:
        assert text == original                        # a colour that reads is drawn as it is
    elif original.hslSaturationF() > 0.2:
        assert abs(text.hslHueF() - original.hslHueF()) < 0.03   # same hue, other lightness


def test_the_pale_colours_did_not_read_on_white():
    """The old foreground was the list's own colour, which does not read on white."""
    white = QColor("#ffffff")
    for colour in ("#FFD700", "#FFEB3B", "#FFB74D"):
        assert lists_look.contrast_ratio(QColor(colour), white) < 2.0


class _Lists:
    """The part of ListsManager that lists_refresh_sidebar reads."""
    data = {"lists": {"default": {"color": "#FFD700"}}}

    def get_all_lists(self, include_recent=True):
        return [
            {"id": "default", "name": "General", "is_default": True, "color": "#FFD700", "count": 2},
            {"id": "l1", "name": "To check", "project_id": "p1", "count": 1},
            {"id": "l2", "name": "Draft", "count": 0},
            {"id": "recent", "name": "Recently Viewed", "is_system": True, "count": 0},
        ]

    def get_projects(self):
        return [{"id": "p1", "name": "Letters", "color": "#FFEB3B"},
                {"id": "p2", "name": "Poetry", "color": "#FFB74D"}]   # p2 has no list: the second path


def _refreshed_tree(tree):
    """The real GenizahGUI.lists_refresh_sidebar run on a stand-in window holding *tree*."""
    import genizah_app
    host = types.SimpleNamespace(lists_tree=tree, lists_mgr=_Lists(), lists_current_list_id=None)
    host._get_list_display_color = types.MethodType(genizah_app.GenizahGUI._get_list_display_color, host)
    host._get_list_display_name = types.MethodType(genizah_app.GenizahGUI._get_list_display_name, host)
    genizah_app.GenizahGUI.lists_refresh_sidebar(host)
    return tree


def _tree_rows(tree):
    rows = []
    for i in range(tree.topLevelItemCount()):
        item = tree.topLevelItem(i)
        rows.append(item)
        rows.extend(item.child(j) for j in range(item.childCount()))
    return rows


@pytest.mark.parametrize("dark", [False, True])
def test_the_lists_tree_draws_each_colour_on_its_icon_and_a_name_that_reads(qapp, dark):
    """The real GenizahGUI.lists_refresh_sidebar on a stand-in window."""
    tree = QTreeWidget()
    tree.setPalette(_palette(DARK if dark else "#ffffff"))
    _refreshed_tree(tree)
    try:
        base = tree.palette().color(QPalette.ColorRole.Base)
        rows = {}
        for row in _tree_rows(tree):
            key = row.data(0, Qt.ItemDataRole.UserRole) or row.data(0, Qt.ItemDataRole.UserRole + 1)
            rows[key] = row
        # A project's colour, its lists' colour; a list outside a project takes the default's.
        expected_icon = {"p1": "#FFEB3B", "p2": "#FFB74D", "l1": "#FFEB3B", "l2": "#FFD700",
                         "default": "#FFD700"}
        for key, colour in expected_icon.items():
            row = rows[key]
            assert lists_look.contrast_ratio(row.foreground(0).color(), base) >= 4.5, key
            image = row.icon(0).pixmap(16, 16).toImage()
            centre = QColor(image.pixel(image.width() // 2, image.height() * 9 // 16))
            assert centre.name().lower() == colour.lower(), (key, centre.name())
            assert "●" not in row.text(0) and "📁" not in row.text(0)
        assert rows["p1"].text(0) == "Letters" and rows["l1"].text(0) == "To check (1)"
    finally:
        tree.deleteLater()


@pytest.mark.parametrize("dark", [False, True])
def test_the_lists_preview_picture_box_follows_the_window(qapp, app_theme, dark):
    app_theme(dark)
    label = QLabel()
    try:
        sheet = lists_look.preview_image_style(label)
        assert ("#222222" in sheet) is dark and ("#e2e8f0" in sheet) is not dark
        background = re.search(r"background-color:\s*(#[0-9a-fA-F]+)", sheet).group(1)
        text = re.search(r"(?<![-\w])color:\s*(#[0-9a-fA-F]+)", sheet).group(1)
        assert lists_look.contrast_ratio(QColor(background), QColor(text)) >= 4.5
    finally:
        label.deleteLater()


def test_the_lists_rows_and_picture_box_follow_a_theme_switch_while_open(app_theme):
    """A name's shade is worked out for one background: after a switch it is worked out again
    (gold darkened for white would read at 3.6:1 on the dark tree), and so is the picture box."""
    app_theme(False)
    tree, label = _refreshed_tree(QTreeWidget()), QLabel()
    lists_look.follow_theme(tree, label)
    try:
        for dark in (True, False, True):
            app_theme(dark)
            QApplication.processEvents()
            base = tree.palette().color(QPalette.ColorRole.Base)
            assert (base.lightness() < 128) is dark
            for row in _tree_rows(tree):
                if row.data(0, Qt.ItemDataRole.UserRole) == "recent":
                    continue
                assert lists_look.contrast_ratio(row.foreground(0).color(), base) >= 4.5, (dark, row.text(0))
            assert ("#222222" in label.styleSheet()) is dark, label.styleSheet()
    finally:
        tree.deleteLater()
        label.deleteLater()


def test_the_lists_tab_follows_the_theme_with_its_tree_and_picture_box():
    """genizah_app gives the picture box no style of its own: follow_theme gives it, on the tab's tree."""
    tree = ast.parse((REPO / "genizah_app.py").read_text(encoding="utf-8-sig"))
    styled = [node for node in ast.walk(tree)
              if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
              and node.func.attr == "setStyleSheet"
              and isinstance(node.func.value, ast.Attribute)
              and node.func.value.attr == "lists_preview_image"]
    assert styled == []
    follows = [ast.unparse(node) for node in ast.walk(tree)
               if isinstance(node, ast.Call) and ast.unparse(node.func) == "lists_look.follow_theme"]
    assert follows == ["lists_look.follow_theme(self.lists_tree, self.lists_preview_image)"]


# ---------- 4. The image viewers ----------------------------------------------------------------

@pytest.mark.parametrize("dark", [False, True])
def test_an_image_viewer_ground_follows_the_window(qapp, app_theme, dark):
    from desktop.viewers import ZoomableScrollArea
    app_theme(dark)
    view = ZoomableScrollArea()
    try:
        ground = view.backgroundBrush().color().name()
        message = view._msg_item.brush().color().name()
        assert ground == ("#222222" if dark else "#e2e8f0")
        assert lists_look.contrast_ratio(QColor(ground), QColor(message)) >= 4.5
    finally:
        view.deleteLater()


def test_an_image_viewer_follows_a_theme_change_while_open(qapp, app_theme):
    from desktop.viewers import ZoomableScrollArea
    app_theme(False)
    view = ZoomableScrollArea()
    try:
        assert view.backgroundBrush().color().name() == "#e2e8f0"
        view.setPalette(_palette(DARK))
        assert view.backgroundBrush().color().name() == "#222222"
        assert view._msg_item.brush().color().name() == "#ffffff"
    finally:
        view.deleteLater()


def test_the_fullscreen_window_stays_dark_in_a_light_window(qapp, app_theme):
    """Its toolbar is drawn for a dark ground; a photo mode, not part of a light window."""
    from desktop.viewers import FullscreenImageWindow
    app_theme(False)
    window = FullscreenImageWindow(None)
    try:
        assert window._scroll_area.backgroundBrush().color().name() == "#222222"
    finally:
        window.deleteLater()


def _viewer_calls(path: Path) -> list:
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call)
            and getattr(node.func, "id", getattr(node.func, "attr", None)) == "ZoomableScrollArea"]


def test_every_viewer_in_an_ordinary_window_follows_it():
    """The Reading Desk's too, since it is drawn in the window's own theme: only the full-screen
    window is dark by design."""
    def always_dark(call):
        return any(k.arg == "always_dark" and getattr(k.value, "value", None) is True
                   for k in call.keywords)
    desk = [call for name in ("reading_desk_images.py", "reading_desk_puzzles.py")
            for call in _viewer_calls(REPO / "desktop" / name)]
    assert len(desk) == 2 and not any(always_dark(call) for call in desk)
    others = [call for call in _viewer_calls(REPO / "desktop" / "viewers.py") if not always_dark(call)]
    assert len(others) == 1          # ManuscriptViewerWidget: Browse and the Manuscript Viewer


# ---------- 5. What a viewer says in its image's place ------------------------------------------

def _written(view) -> tuple:
    """(how many pixels high the writing on the view is, how far its middle is from the view's)."""
    image = view.grab().toImage()
    ground = view.backgroundBrush().color().rgb()
    rows = [y for y in range(image.height())
            if any(image.pixel(x, y) != ground for x in range(0, image.width(), 2))]
    assert rows, "nothing is written"
    return rows[-1] - rows[0] + 1, abs((rows[0] + rows[-1]) / 2 - image.height() / 2)


@pytest.mark.parametrize("size", [(340, 260), (900, 700)])
def test_a_viewer_says_it_has_no_image_in_letters_that_can_be_read(qapp, app_theme, size):
    """After a large image, fitted, "No image" was drawn in that image's scale: a few pixels."""
    from PyQt6.QtGui import QPixmap
    from desktop.viewers import ZoomableScrollArea
    app_theme(False)
    fresh, used = ZoomableScrollArea(), ZoomableScrollArea()
    try:
        for view in (fresh, used):
            view.resize(*size)
            view.show()
        large = QPixmap(2000, 2600)
        large.fill(QColor("#c0b090"))
        used.set_image(large)
        used.zoom_in()
        used.set_image(None)
        for view in (fresh, used):
            view.set_status_message("No image")
        assert _written(used) == _written(fresh)
        assert _written(used)[0] >= 12 and _written(used)[1] <= 6
        used.zoom_in()                              # there is nothing to zoom
        used.resize(size[0] + 60, size[1] + 40)     # the message stays, in the middle
        assert _written(used)[0] >= 12 and _written(used)[1] <= 6
        used.set_image(large)
        assert used._pixmap_item.isVisible() and not used._msg_item.isVisible()
        assert used.transform().m11() < 0.5         # and an image is fitted again
    finally:
        fresh.deleteLater()
        used.deleteLater()


def test_a_long_message_of_a_viewer_is_not_cut(qapp, app_theme):
    from PyQt6.QtCore import QRect, Qt
    from PyQt6.QtGui import QFontMetrics
    from desktop.viewers import ZoomableScrollArea
    app_theme(False)
    view = ZoomableScrollArea()
    try:
        view.resize(220, 300)
        view.show()
        view.set_status_message("The library's image server is not answering.")
        one = QFontMetrics(view._msg_item.font()).height()
        needed = QFontMetrics(view._msg_item.font()).boundingRect(
            QRect(0, 0, 204, 1000), int(Qt.TextFlag.TextWordWrap), view._msg_item.text())
        lines = _written(view)[0] / view.devicePixelRatioF() / one
        assert needed.height() > one and lines > 1.5
    finally:
        view.deleteLater()
