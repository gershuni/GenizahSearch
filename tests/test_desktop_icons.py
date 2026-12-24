# -*- coding: utf-8 -*-
"""The desktop draws the website's icons (desktop/widgets/icons.py) in place of emoji.

- The drawings: the tool drawings are the website's own object (shared/tool_drawings.py), and the
  outlined Material ones are the font's glyphs as extracted (shared/material_icons.py), up to
  date with the NiceGUI the website ships, where it is installed.
- The paint: in the colour of the button's label (role, marked look, palette), grey when disabled,
  following a switch between light and dark; on the start side of the icon's box, with room on the
  label's side; mirrored in right-to-left only for an icon that points along the line.
- The surfaces: the side menu, the Manuscript Viewer and Browse show no emoji where they now draw
  an icon, and their labels keep their words.
"""
from __future__ import annotations

import os
import pathlib
import re
import sys

import pytest

pytestmark = pytest.mark.gui

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

if not os.environ.get("QT_QPA_PLATFORM"):
    os.environ["QT_QPA_PLATFORM"] = "offscreen"

from PyQt6.QtCore import QSize, Qt  # noqa: E402
from PyQt6.QtGui import QColor, QIcon, QImage, QPainter, QPalette  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QPushButton, QStyleOptionViewItem, QToolButton  # noqa: E402

from desktop import theme  # noqa: E402
from desktop.widgets import icons  # noqa: E402
from shared import material_icons, tool_drawings  # noqa: E402

_APP = QApplication.instance() or QApplication([])


def _render(name, owner=None, size=48, mode=QIcon.Mode.Normal, state=QIcon.State.Off, box=None):
    """The icon painted on a transparent image; *box* is (width, height) when not square."""
    w, h = box or (size, size)
    img = QImage(w, h, QImage.Format.Format_ARGB32)
    img.fill(Qt.GlobalColor.transparent)
    p = QPainter(img)
    icons.icon(name, owner).paint(p, 0, 0, w, h, Qt.AlignmentFlag.AlignCenter, mode, state)
    p.end()
    return img


def _ink_pixels(img):
    out = []
    for y in range(img.height()):
        for x in range(img.width()):
            c = img.pixelColor(x, y)
            if c.alpha() > 200:
                out.append((x, y, c))
    return out


def _main_colour(img):
    px = _ink_pixels(img)
    assert px, "nothing was painted"
    counts = {}
    for _x, _y, c in px:
        counts[c.name()] = counts.get(c.name(), 0) + 1
    return max(counts, key=counts.get)


def _near(a, b, tol=40):
    a, b = QColor(a), QColor(b)
    return all(abs(x - y) <= tol for x, y in ((a.red(), b.red()), (a.green(), b.green()), (a.blue(), b.blue())))


@pytest.fixture
def scheme():
    """Put the theme in a light or dark scheme for a test, and back."""
    before = theme._scheme["dark"]

    def use(dark):
        theme._scheme["dark"] = dark
    yield use
    theme._scheme["dark"] = before


@pytest.fixture(autouse=True)
def _drawn_style(monkeypatch):
    """Each test starts from Modern, whatever the profile says; the style is put back."""
    monkeypatch.setattr(icons, "_style", icons.MODERN)


@pytest.fixture
def config(monkeypatch):
    """The settings, in memory: nothing reaches the real profile."""
    import genizah_core
    saved = {}
    monkeypatch.setattr(genizah_core, "load_app_config", lambda: dict(saved))
    monkeypatch.setattr(genizah_core, "save_app_config", saved.update)
    return saved


@pytest.fixture
def emoji_drawn(monkeypatch):
    """What the emoji style is asked to draw, in order: the offscreen platform has no emoji font,
    so every emoji there comes out as the same box, and only the text tells them apart."""
    drawn = []
    real = icons.DrawnIconEngine._paint_emoji

    def record(self, painter, box, mode, state, owner):
        drawn.append(self.emoji_text())
        real(self, painter, box, mode, state, owner)
    monkeypatch.setattr(icons.DrawnIconEngine, "_paint_emoji", record)
    return drawn


def _paint(qicon, size=48, mode=QIcon.Mode.Normal):
    img = QImage(size, size, QImage.Format.Format_ARGB32)
    img.fill(Qt.GlobalColor.transparent)
    p = QPainter(img)
    qicon.paint(p, 0, 0, size, size, Qt.AlignmentFlag.AlignCenter, mode, QIcon.State.Off)
    p.end()
    return img


# -- the drawings -------------------------------------------------------------------------------

def test_the_website_reads_the_same_drawings_object():
    from web import tool_icons
    assert tool_icons.DRAWINGS is tool_drawings.DRAWINGS


def test_the_outlined_icons_are_the_fonts_glyphs_as_extracted():
    pytest.importorskip("fontTools")
    nicegui = pytest.importorskip("nicegui")
    sys.path.insert(0, str(ROOT / "scripts"))
    try:
        import extract_material_icons as ex
    finally:
        sys.path.remove(str(ROOT / "scripts"))
    if nicegui.__version__ != material_icons.NICEGUI_VERSION:
        pytest.skip(f"NiceGUI {nicegui.__version__} here, {material_icons.NICEGUI_VERSION} extracted")
    assert (ROOT / "shared" / "material_icons.py").read_text(encoding="utf-8") == ex.module_text()


def _names_given():
    """Every icon name the desktop's code gives: set_icon, the rows, the side menu, the stars."""
    pat = re.compile(r'(?:set_(?:row_)?icon\([^,]+,\s*|add_section\(\s*|add_button\(\s*|icon=|show_list_state'
                     r'|_create_action_button\(\s*|self\.\w+_tab: |icons\.icon\(\s*|list_item\([^,]+,\s*'
                     r'|_pause_face\([^,]+,\s*|IconLabel\(\s*|_small_button\(\s*'
                     r'|^ICON = |icons\.icon\("[a-z_]+" if [^"]* else )"([a-z_:]+)"', re.M)
    sources = [ROOT / "genizah_app.py", *sorted((ROOT / "desktop").rglob("*.py"))]
    names = set()
    for path in sources:
        source = path.read_text(encoding="utf-8")
        names |= set(pat.findall(source)) | set(re.findall(r'icon[^\n]*"[a-z_]+" if [^"\n]* else "([a-z_:]+)"', source))
    assert names, "no names found: the pattern no longer matches the code"
    from desktop.widgets.shelfmark_tree_picker import SIGN_MARKS
    names |= {mark for mark in SIGN_MARKS.values() if mark.islower()}
    tables = {name for name, _colour in (*icons.STATUS_ICONS.values(), *icons.KIND_ICONS.values())}
    return names | tables | {"star", "star_border", "menu", "radio_button_unchecked"}


def test_every_name_the_desktop_gives_is_drawn():
    """Each set_icon / NavButton name in the desktop's code is a known icon."""
    missing = sorted(n for n in _names_given() if not icons.known(n))
    assert not missing, missing


@pytest.mark.parametrize("name", sorted(material_icons.OUTLINE))
def test_each_outlined_icon_draws_inside_its_grid(name):
    img = _render(name, size=48)
    px = _ink_pixels(img)
    assert len(px) > 40, f"{name} painted almost nothing"


# -- the paint ----------------------------------------------------------------------------------

def test_an_icon_takes_the_label_colour_of_its_buttons_role(scheme):
    for dark in (False, True):
        scheme(dark)
        tones = theme.shades(dark)
        for role, want in ((theme.DANGER_ROLE, theme.ON_FILLED), (theme.PRIMARY_ROLE, tones.primary_text),
                           (theme.QUIET_ROLE, tones.quiet_text)):
            b = QPushButton("x")
            b.setProperty(theme.ROLE_PROPERTY, role)
            assert _near(_main_colour(_render("save", b)), want), (dark, role)
            assert _near(_main_colour(_render("save", b, mode=QIcon.Mode.Disabled)), tones.disabled_text)
            b.deleteLater()
        marked = QToolButton()                       # the joins button, when there are joins
        theme.set_marked(marked, True)
        assert _near(_main_colour(_render("link", marked)), tones.toggle_on_text), dark
        theme.set_marked(marked, False)
        assert _near(_main_colour(_render("link", marked)), tones.quiet_text), dark
        marked.deleteLater()


def test_a_button_without_a_role_gives_the_palettes_colour_and_grey_disabled():
    b = QPushButton("x")
    pal = b.palette()
    pal.setColor(QPalette.ColorGroup.Normal, QPalette.ColorRole.ButtonText, QColor("#123456"))
    pal.setColor(QPalette.ColorGroup.Disabled, QPalette.ColorRole.ButtonText, QColor("#a0a0a0"))
    b.setPalette(pal)
    assert _near(_main_colour(_render("comment", b)), "#123456")
    assert _near(_main_colour(_render("comment", b, mode=QIcon.Mode.Disabled)), "#a0a0a0")
    b.deleteLater()


def test_the_colour_follows_a_scheme_switch_without_setting_the_icon_again(scheme):
    b = QPushButton("x")
    b.setProperty(theme.ROLE_PROPERTY, theme.PRIMARY_ROLE)
    ico = icons.icon("tool:search", b)
    colours = []
    for dark in (False, True):
        scheme(dark)
        img = QImage(48, 48, QImage.Format.Format_ARGB32)
        img.fill(Qt.GlobalColor.transparent)
        p = QPainter(img)
        ico.paint(p, 0, 0, 48, 48)
        p.end()
        colours.append(_main_colour(img))
    assert _near(colours[0], theme.LIGHT.primary_text) and _near(colours[1], theme.DARK.primary_text)
    b.deleteLater()


@pytest.mark.parametrize("rtl", [False, True])
def test_the_glyph_sits_at_the_start_of_its_box_and_the_room_faces_the_label(rtl):
    b = QPushButton("Label")
    b.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
    img = _render("save", b, box=(64, 40))
    xs = [x for x, _y, _c in _ink_pixels(img)]
    if rtl:
        assert min(xs) >= 64 - 40 - 1, "in right-to-left the glyph is on the right"
    else:
        assert max(xs) <= 40, "in left-to-right the glyph is on the left"
    b.deleteLater()


@pytest.mark.parametrize("rtl", [False, True])
def test_with_no_label_the_glyph_is_centred_in_its_box(rtl):
    """A row short of room shows a button's icon alone (desktop/widgets/overflow_row.py)."""
    b = QPushButton("")
    b.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
    img = _render("save", b, box=(64, 40))
    xs = [x for x, _y, _c in _ink_pixels(img)]
    assert abs((min(xs) + max(xs)) / 2 - 32) <= 2, (min(xs), max(xs))
    b.deleteLater()


def test_only_an_icon_along_the_line_mirrors_in_right_to_left():
    def columns(name, rtl):
        b = QPushButton()
        b.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
        img = _render(name, b, size=48)
        b.deleteLater()
        return sorted({(x, y) for x, y, _c in _ink_pixels(img)})

    send_ltr, send_rtl = columns("send", False), columns("send", True)
    assert send_ltr and send_rtl, "nothing to compare"
    assert set(send_ltr) != set(send_rtl), "send is drawn the same in both directions"
    mirrored = {(47 - x, y) for x, y in send_ltr}
    overlap = len(mirrored & set(send_rtl)) / len(send_rtl)
    assert overlap > 0.9, "send is drawn mirrored in right-to-left"
    assert columns("save", False) == columns("save", True), "save is not mirrored"
    assert columns("tool:search", False) == columns("tool:search", True), "a tool drawing never mirrors"


def test_set_icon_sizes_to_the_text_with_room_only_beside_a_label():
    labelled, bare = QPushButton("Save"), QToolButton()
    icons.set_icon(labelled, "save")
    icons.set_icon(bare, "link")
    side = icons.icon_side(labelled)
    assert labelled.iconSize() == QSize(side + round(side * icons.GAP_SHARE), side)
    assert bare.iconSize().width() == bare.iconSize().height()
    later = QPushButton()
    icons.set_icon(later, "menu_book", label=True)      # its text comes later
    assert later.iconSize().width() > later.iconSize().height()
    for b in (labelled, bare, later):
        b.deleteLater()


def test_a_key_that_carries_its_emoji_keeps_its_words():
    assert icons.without_icon("💬 Comment") == "Comment"
    assert icons.without_icon("✏️ Edit") == "Edit"
    assert icons.without_icon("💬 הערה") == "הערה"
    assert icons.without_icon("Comment") == "Comment"
    assert icons.without_icon("(3) items") == "(3) items"


# -- the surfaces -------------------------------------------------------------------------------

_EMOJI = re.compile("[\U0001F300-\U0001FAFF\u2600-\u27BF\u2B50\u2139\uFE0F]")


def test_a_button_says_which_icon_it_shows():
    b = QPushButton("x")
    icons.set_icon(b, "tool:joins")
    assert b.icon().name() == "tool:joins"
    b.deleteLater()


def test_the_side_menu_draws_the_websites_icons():
    from desktop.widgets.side_nav import SideNav
    nav = SideNav()
    btn = nav.add_section("tool:search", "Search")
    other = nav.add_button("settings", "Settings")
    plain = nav.add_button("\u2630", "Plain glyph")
    assert btn.icon().name() == "tool:search" and other.icon().name() == "settings"
    img = btn.icon().pixmap(QSize(24, 24)).toImage()
    assert any(img.pixelColor(x, y).alpha() > 200 for x in range(24) for y in range(24))
    assert not plain.icon().isNull() and plain.icon().name() == ""     # a character still draws
    nav.deleteLater()


def test_the_main_windows_side_menu_names_only_drawn_icons():
    """genizah_app gives the side menu names, not characters: each one is drawn."""
    src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    given = re.findall(r'side_nav\.add_button\(\s*"([^"]*)"', src)
    sections = re.search(r'section_icons\s*=\s*\{(.*?)\}', src, re.S)
    assert sections, "the side menu's section icons are no longer a section_icons dict"
    given += re.findall(r':\s*"([^"]*)"', sections.group(1))
    assert len(given) >= 15, given
    lettered = {"A+", "A\\u2212"}            # the text size: letters, which stay text
    assert all(icons.known(n) or n in lettered for n in given), [n for n in given if not icons.known(n)]


def test_the_viewer_and_browse_labels_carry_no_emoji_where_an_icon_is_drawn():
    """The call sites, as text: each button given an icon has a label without an emoji."""
    found = 0
    for rel in ("desktop/result_dialog.py", "genizah_app.py"):
        src = (ROOT / rel).read_text(encoding="utf-8")
        for m in re.finditer(r"self\.(btn_\w+) = QPushButton\((.*)\)\r?\n\s+set_icon\(self\.\1,", src):
            found += 1
            assert not _EMOJI.search(m.group(2)) or "without_icon(" in m.group(2), (rel, m.group(1), m.group(2))
    assert found >= 25, found


def _viewer(monkeypatch):
    from unittest.mock import MagicMock
    from desktop import result_dialog
    monkeypatch.setattr(result_dialog.ResultDialog, "load_result_by_index", lambda self, i: None)
    return result_dialog.ResultDialog(MagicMock(), [{}], 0, MagicMock(), MagicMock())


def test_the_viewers_buttons_show_their_icons_and_keep_their_words(monkeypatch):
    from shared.genizah_translations import TRANSLATIONS  # noqa: F401 - the words tr() gives
    from genizah_core import tr
    dlg = _viewer(monkeypatch)
    try:
        want = {
            "btn_view_transcription": ("auto_stories", tr("Browse")),
            "btn_search_parallels": ("tool:parallels", tr("Parallels")),
            "btn_add_to_list": ("star_border", tr("List")),
            "btn_add_to_puzzle": ("tool:puzzle", tr("Puzzle")),
            "btn_rd_find_joins": ("tool:joins", tr("Find joins")),
            "btn_ext_info": ("info", tr("Info")),
            "btn_toggle_image": ("image", ""),
            "btn_toggle_text": ("description", ""),
            "btn_rd_measurements": ("straighten", tr("Measurements")),
            "btn_comment": ("comment", icons.without_icon(tr("💬 Comment"))),
            "btn_view_corrections": ("fact_check", tr("Corrections")),
            "btn_view_comments": ("tool:community", ""),
            "btn_joins": ("link", ""),
            "btn_cite": ("format_quote", ""),
            "btn_rd_copy_web": ("content_copy", ""),
            "btn_compact_cite": ("format_quote", ""),
            "btn_compact_add_list": ("star_border", tr("List")),
            "btn_img": ("open_in_new", tr("Go to Ktiv")),
            "btn_rd_translations": ("translate", tr("Trans OFF")),
            "btn_compact_translations": ("translate", tr("Trans OFF")),
            "btn_rd_save_draft": ("save", tr("Save")),
            "btn_rd_submit": ("send", tr("Submit")),
        }
        for name, (icon_name, text) in want.items():
            b = getattr(dlg, name)
            assert b.icon().name() == icon_name, name
            assert b.text() == text, (name, b.text())
        assert dlg.btn_rd_catalog.icon().name() == "tool:catalogue"
        assert not _EMOJI.search(dlg.btn_rd_catalog.text())
        # The labels set later keep the icon and lose the emoji.
        dlg.toggle_extended_info(True)
        assert dlg.btn_ext_info.text() == tr("Hide Info") and dlg.btn_ext_info.icon().name() == "info"
        dlg.toggle_extended_info(False)
        assert dlg.btn_ext_info.text() == tr("Info")
    finally:
        dlg.deleteLater()


def test_the_list_buttons_star_fills_once_the_page_is_in_a_list():
    from desktop.widgets import show_list_state
    from genizah_core import tr
    b = QPushButton()
    show_list_state(b)
    assert (b.icon().name(), b.text()) == ("star_border", tr("List"))
    show_list_state(b, True)
    assert (b.icon().name(), b.text()) == ("star", tr("List"))
    assert b.iconSize().width() > b.iconSize().height()          # room before the label
    assert _near(_main_colour(_paint(b.icon())), theme.LIST_STAR)
    b.deleteLater()


def test_the_list_star_is_amber_in_both_schemes_and_grey_when_disabled(scheme):
    b = QToolButton()
    for dark in (False, True):
        scheme(dark)
        for in_list in (False, True):
            icons.show_star(b, in_list, row=True)
            assert b.icon().name() == ("star" if in_list else "star_border")
            assert _near(_main_colour(_paint(b.icon())), theme.LIST_STAR), (dark, in_list)
            disabled = _main_colour(_paint(b.icon(), mode=QIcon.Mode.Disabled))
            assert not _near(disabled, theme.LIST_STAR), (dark, in_list)
    b.deleteLater()


def _row_host():
    from types import SimpleNamespace
    from PyQt6.QtWidgets import QTableWidget
    return SimpleNamespace(results_table=QTableWidget())


def test_a_results_row_button_draws_its_icon_and_says_what_it_does():
    import genizah_app
    from desktop import result_table
    host = _row_host()
    b = genizah_app.GenizahGUI._create_action_button(host, "visibility", "View result (Enter)")
    assert b.icon().name() == "visibility" and b.text() == ""
    assert b.iconSize() == QSize(icons.ROW_ICON_SIDE, icons.ROW_ICON_SIDE)
    assert (b.width(), b.height()) == result_table.ACTION_BUTTON_SIZE
    assert b.accessibleName() == "View result (Enter)" and b.toolTip() == "View result (Enter)"
    assert _ink_pixels(_paint(b.icon(), size=16)), "the icon paints nothing at its row size"
    plain = genizah_app.GenizahGUI._create_action_button(host, "\u2715", "Close")
    assert plain.text() == "\u2715" and plain.icon().isNull()          # a character stays text
    host.results_table.deleteLater()


def test_the_results_tables_give_their_row_buttons_drawn_icons():
    """Search results, Browse by Identification's results and Personal Lists: every row button
    is named, none is an emoji."""
    src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    given = re.findall(r'_create_action_button\(\s*"([^"]*)"', src)
    assert len(given) >= 10, given
    assert all(icons.known(n) for n in given), given
    for name in ("visibility", "auto_stories", "content_copy", "tool:puzzle", "delete", "star_border"):
        assert name in given, name
    # The Lists tab's own Edit and Delete, above its rows.
    assert 'set_icon(self.btn_edit_list, "edit")' in src
    assert 'set_icon(self.btn_delete_list, "delete")' in src


def test_the_search_rows_star_fills_once_the_row_is_in_a_list():
    """_update_search_row_list_indicator, on a row built as the Search results build it."""
    from types import SimpleNamespace
    import genizah_app
    from desktop.widgets import ActionsHoverWidget
    from PyQt6.QtWidgets import QTableWidget
    G = genizah_app.GenizahGUI
    in_lists = {"yes": True, "no": False}
    host = SimpleNamespace(
        results_table=QTableWidget(1, 2), COL_ACTIONS=0, COL_SYS_ID=1,
        _normalize_fl_id=lambda fl: fl, _extract_fl_id=lambda res: None,
        _is_item_in_non_recent_list=lambda sid, img=None, fl_id=None: in_lists[sid])
    star = G._create_action_button(host, "star_border", "Add to List", parent=host.results_table)
    star.setProperty("action_role", "list_star")
    row = ActionsHoverWidget()
    row.add_btn(star, always_visible=True)
    host.results_table.setCellWidget(0, 0, row)
    G._update_search_row_list_indicator(host, 0, {"display": {"id": "yes"}})
    assert star.icon().name() == "star"
    assert star.iconSize() == QSize(icons.ROW_ICON_SIDE, icons.ROW_ICON_SIDE)
    assert _near(_main_colour(_paint(star.icon())), theme.LIST_STAR)
    G._update_search_row_list_indicator(host, 0, {"display": {"id": "no"}})
    assert star.icon().name() == "star_border"
    host.results_table.deleteLater()


def test_browses_rows_show_their_icons_and_keep_their_words():
    """Browse's tab, built for real."""
    import genizah_app
    from genizah_core import tr
    from PyQt6.QtWidgets import QMainWindow
    w = genizah_app.GenizahGUI.__new__(genizah_app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"   # the one thing __init__ gives the tab first
    w.setCentralWidget(w.create_browse_tab())
    try:
        want = {
            "btn_browse_shelf": ("tool:shelf", tr("Pick from the shelf")),
            "btn_find_parallels": ("tool:parallels", tr("Parallels")),
            "btn_b_catalog": ("open_in_new", tr("Ktiv")),
            "btn_b_pgp": ("open_in_new", tr("PGP")),
            "btn_rd_add": ("library_add", tr("Add")),
            "btn_rd_recent": ("history", tr("Recently Viewed")),
            "btn_rd_shelf": ("tool:shelf", tr("Pick from the shelf")),
            "btn_rd_lists": ("tool:lists", tr("Add from List")),
            "btn_rd_puzzle": ("tool:puzzle", tr("Puzzle")),
            "btn_rd_back": ("description", tr("Back to Page View")),
            "btn_b_add_to_puzzle": ("tool:puzzle", tr("Puzzle")),
            "btn_b_find_joins": ("tool:joins", tr("Find joins")),
            "btn_b_ext_info": ("info", tr("Info")),
            "btn_b_measurements": ("straighten", tr("Measurements")),
            "btn_b_comment": ("comment", icons.without_icon(tr("💬 Comment"))),
            "btn_b_view_corrections": ("fact_check", tr("Corrections")),
            "btn_b_view_comments": ("tool:community", ""),
            "btn_b_joins": ("link", tr("Joins")),
            "btn_b_save_draft": ("save", tr("Save")),
            "btn_b_save_correction": ("send", tr("Submit")),
            "btn_browse_add_to_list": ("star_border", ""),
            "btn_b_copy_web": ("link", ""),
            "btn_b_open_web": ("open_in_new", tr("Website")),
            "btn_b_copy_ids": ("content_copy", ""),
            "btn_browse_recent": ("history", ""),
            "btn_browse_by_list": ("tool:lists", tr("Browse by List")),
            "btn_b_toggle_img": ("image", ""),
            "btn_b_translations": ("translate", tr("Translations")),
            "btn_prev_ms": ("skip_previous", ""),
            "btn_b_next": ("chevron_right", ""),
            "btn_close_browse_lists": ("close", ""),
        }
        for name, (icon_name, text) in want.items():
            b = getattr(w, name)
            assert b.icon().name() == icon_name, name
            assert b.text() == text, (name, b.text())
        link = w.btn_b_external_link
        assert link.icon().name() == "open_in_new"
        link.set_record({"external_url": "https://cudl.lib.cam.ac.uk/view/MS-TS-00012-00123",
                         "external_provider": "cambridge"})
        assert link.text() == tr("Cambridge")
        assert link.toolButtonStyle() == Qt.ToolButtonStyle.ToolButtonTextBesideIcon
        w._browse_toggle_extended_info(True)
        assert w.btn_b_ext_info.text() == tr("Hide Info") and w.btn_b_ext_info.icon().name() == "info"
    finally:
        w.close()
        w.deleteLater()


# -- the emoji style (Settings > Display > Icons) ---------------------------------------------------

def test_every_name_the_desktop_gives_has_the_emoji_it_replaced():
    names = _names_given()
    assert {"tool:search", "tool:parallels", "save", "visibility", "translate"} <= names
    missing = sorted(n for n in names if not icons.EMOJI_OF.get(n))
    assert not missing, missing


def test_the_emoji_style_paints_each_icons_old_emoji_in_the_same_box(emoji_drawn):
    b = QPushButton("Save")
    drawn = _paint(icons.icon("save", b))
    icons.set_style(icons.CLASSIC, save=False)
    emoji = _paint(icons.icon("save", b))
    assert emoji_drawn == ["\U0001F4BE"]
    assert _ink_pixels(emoji), "nothing painted in the emoji style"
    assert emoji != drawn
    xs = [x for x, _y, _c in _ink_pixels(emoji)]
    assert max(xs) <= 48 * 0.95, "the emoji stays inside its square"
    b.deleteLater()


def test_a_button_that_showed_another_emoji_shows_it_again(monkeypatch, emoji_drawn):
    """Parallels showed a magnifying glass where the side menu showed a scroll, comments a speech
    bubble where Community showed people, the shelf the books, the website link an arrow."""
    dlg = _viewer(monkeypatch)
    try:
        icons.set_style(icons.CLASSIC, save=False)
        for name, want in (("btn_search_parallels", "\U0001F50D"), ("btn_view_comments", "\U0001F4AC")):
            emoji_drawn.clear()
            _paint(getattr(dlg, name).icon())
            assert emoji_drawn == [want], name
    finally:
        dlg.deleteLater()
    src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    for line in ('set_icon(self.btn_browse_shelf, "tool:shelf", emoji="\\U0001F4DA")',
                 'set_icon(self.btn_find_parallels, "tool:parallels", emoji="\\U0001F50D")',
                 'set_icon(self.btn_b_view_comments, "tool:community", emoji="\\U0001F4AC")'):
        assert line in src, line
    emoji_drawn.clear()
    _paint(icons.icon("tool:parallels", None))
    assert emoji_drawn == ["\U0001F4DC"]                    # the side menu's, by default


def test_a_switch_repaints_the_same_icon_with_nothing_set_again(emoji_drawn):
    b = QPushButton("Info")
    icons.set_icon(b, "info")
    qicon = b.icon()
    drawn = _paint(qicon)
    icons.set_style(icons.CLASSIC, save=False)
    assert _paint(qicon) != drawn and emoji_drawn == ["\u2139\uFE0F"]
    icons.set_style(icons.MODERN, save=False)
    assert _paint(qicon) == drawn
    b.deleteLater()


def test_the_emoji_style_keeps_the_size_and_the_row_behaviour():
    """Labels and sizes do not change between the styles; a row short of room still shows the
    icon alone (has_drawn_icon), and the More menu still carries it."""
    from desktop.widgets.overflow_row import has_drawn_icon
    b = QPushButton("Measurements")
    icons.set_icon(b, "straighten")
    size, text = b.iconSize(), b.text()
    icons.set_style(icons.CLASSIC, save=False)
    assert (b.iconSize(), b.text()) == (size, text)
    assert has_drawn_icon(b)
    b.deleteLater()


def test_a_disabled_buttons_emoji_is_faded():
    icons.set_style(icons.CLASSIC, save=False)
    b = QPushButton("Save")
    normal = _paint(icons.icon("save", b))
    faded = _paint(icons.icon("save", b), mode=QIcon.Mode.Disabled)
    top = lambda img: max(img.pixelColor(x, y).alpha() for x in range(48) for y in range(48))  # noqa: E731
    assert top(faded) < top(normal) * 0.6
    b.deleteLater()


def test_the_style_is_saved_and_read_back_once(config):
    icons.set_style(icons.CLASSIC)
    assert config == {icons.STYLE_KEY: icons.CLASSIC}
    icons._style = None
    assert icons.style() == icons.CLASSIC
    config[icons.STYLE_KEY] = "sparkly"
    icons._style = None
    assert icons.style() == icons.MODERN                    # anything else: the drawings
    config.clear()
    icons._style = None
    assert icons.style() == icons.MODERN                    # never chosen: the drawings
    icons.set_style("sparkly", save=False)
    assert icons.style() == icons.MODERN

def test_a_copy_of_an_icon_keeps_its_own_emoji():
    engine = icons.DrawnIconEngine("tool:parallels", None, None, "\U0001F50D")
    assert engine.clone().emoji_text() == "\U0001F50D"
    assert icons.DrawnIconEngine("tool:parallels").clone().emoji_text() == "\U0001F4DC"


def test_a_switch_repaints_every_widget():
    seen = []

    class Watched(QPushButton):
        def update(self):
            seen.append(self)
            super().update()

    w = Watched("Info")
    icons.set_style(icons.CLASSIC, save=False)
    assert w in seen
    w.deleteLater()


# -- the two styles -----------------------------------------------------------------------------

def test_every_style_has_a_name_in_settings():
    assert list(icons.STYLE_LABELS) == list(icons.STYLES) == [icons.MODERN, icons.CLASSIC]
    assert icons.STYLE_LABELS == {icons.MODERN: "Modern", icons.CLASSIC: "Classic"}


# -- statuses, kinds, list rows -----------------------------------------------------------------

def test_a_status_draws_the_websites_icon_in_its_colour():
    assert [icons.status_icon(s).name() for s in ("draft", "pending", "approved", "rejected", "odd")] == [
        "edit_note", "schedule", "check_circle", "cancel", "radio_button_unchecked"]
    assert icons.status_icon("odd", fallback=False).isNull()
    assert _near(_main_colour(_paint(icons.status_icon("approved"))), theme.ICON_GREEN)
    assert _near(_main_colour(_paint(icons.status_icon("rejected"))), theme.ICON_RED)
    assert _near(_main_colour(_paint(icons.status_icon("pending"))), theme.ICON_AMBER)


def test_a_community_posts_kind_draws_the_websites_icon():
    assert [icons.kind_icon(k).name() for k in ("discovery", "question", "identification", "note", "odd")] == [
        "lightbulb", "help_outline", "search", "note", "lightbulb"]
    assert _near(_main_colour(_paint(icons.kind_icon("question"))), theme.ICON_PURPLE)


def test_set_icon_takes_a_side_where_asked():
    b = QPushButton()
    icons.set_icon(b, "settings", label=False, side=18)
    assert b.iconSize() == QSize(18, 18) and b.icon().name() == "settings"


def test_the_classic_style_shows_what_the_lists_and_menus_showed(emoji_drawn):
    icons.set_style(icons.CLASSIC, save=False)
    for qicon, want in ((icons.status_icon("approved"), "\u2705"), (icons.status_icon("draft"), "\U0001F4DD"),
                        (icons.status_icon("pending", emoji="\U0001F535"), "\U0001F535"),
                        (icons.kind_icon("question"), "\u2753"), (icons.icon("history"), "\U0001F550"),
                        (icons.list_item("x", "info").icon(), "\u2139\uFE0F")):
        emoji_drawn.clear()
        _paint(qicon)
        assert emoji_drawn == [want]


# -- the rest of the main window and the Viewer ---------------------------------------------------

def _init_ui_source():
    import inspect
    import genizah_app
    return inspect.getsource(genizah_app.GenizahGUI.init_ui)


def test_the_corner_draws_its_icons_and_has_no_version():
    """The corner is built inside init_ui with the whole window, so as text; the pictures show it."""
    src = _init_ui_source()
    assert "corner_version_btn" not in src                     # the side menu keeps its version line
    for btn, name in (("corner_sections_btn", "menu"), ("corner_shortcuts_btn", "keyboard"),
                      ("corner_puzzle_btn", "tool:puzzle"), ("corner_joins_btn", "tool:joins"),
                      ("corner_settings_btn", "settings")):
        assert f'set_icon(self.{btn}, "{name}", label=False, side=18)' in src, btn
    assert not re.search(r"corner_\w+_btn = QPushButton\(\"(?:[^\x00-\x7f]|\\[uU])", src), "a corner symbol"
    # A narrow window shrinks the website link to the program's icon before anything goes into More.
    assert "corner_widget.add(self.corner_website_btn, 4, short_text=ICON_ONLY)" in src


def test_browses_edit_button_draws_edit_and_exit_edit():
    import genizah_app
    from genizah_core import tr
    from PyQt6.QtWidgets import QMainWindow
    w = genizah_app.GenizahGUI.__new__(genizah_app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.setCentralWidget(w.create_browse_tab())
    try:
        assert w.btn_b_edit.icon().name() == "edit" and w.btn_b_edit.text() == icons.without_icon(tr("✏️ Edit"))
        src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
        assert 'set_icon(self.btn_b_edit, "close", emoji="\\u274C")' in src
        assert src.count('set_icon(self.btn_b_edit, "edit")') == 2          # built, and the way out
    finally:
        w.close()
        w.deleteLater()


def test_the_viewers_edit_button_draws_edit(monkeypatch):
    from genizah_core import tr
    dlg = _viewer(monkeypatch)
    try:
        assert dlg.btn_rd_edit.icon().name() == "edit"
        assert dlg.btn_rd_edit.text() == icons.without_icon(tr("✏️ Edit"))
    finally:
        dlg.deleteLater()


def test_the_image_controls_draw_the_websites_icons():
    from desktop.viewers import ManuscriptViewerWidget
    from genizah_core import tr
    v = ManuscriptViewerWidget()
    try:
        names = {b.icon().name() for b in v.findChildren(QPushButton)} | {v.btn_external.icon().name()}
        assert {"rotate_left", "rotate_right", "restart_alt", "fullscreen", "tune", "invert_colors",
                "open_in_new", "link"} <= names
        assert v.btn_adjust.icon().name() == "tune" and v.btn_adjust.text() == ""
        assert v.btn_ktiv.icon().name() == "open_in_new" and v.btn_ktiv.text() == tr("Ktiv")
        for b in v.findChildren(QPushButton):
            assert not _EMOJI.search(b.text()), b.text()
    finally:
        v.deleteLater()


def test_community_lists_draw_kinds_and_statuses():
    from types import SimpleNamespace
    import genizah_app
    from PyQt6.QtWidgets import QListWidget
    G = genizah_app.GenizahGUI
    host = SimpleNamespace(discoveries_list=QListWidget())
    G._populate_discoveries_list(host, [
        {"id": 1, "title": "A find", "discovery_type": "question", "is_pinned": True, "is_anonymous": True},
        {"id": 2, "title": "Note", "discovery_type": "note", "is_anonymous": True}])
    first, second = host.discoveries_list.item(0), host.discoveries_list.item(1)
    assert first.icon().name() == "help_outline" and second.icon().name() == "note"
    assert not _EMOJI.search(first.text()) and first.text().startswith("[Pinned] ")
    empty = SimpleNamespace(discoveries_list=QListWidget())
    G._populate_discoveries_list(empty, [])
    assert empty.discoveries_list.item(0).icon().name() == "info"
    joins = QListWidget()
    G._populate_joins_list(host, [{"fragment_a": "T-S 1", "fragment_b": "T-S 2"}], joins)
    assert joins.item(0).icon().name() == "tool:joins" and not _EMOJI.search(joins.item(0).text())
    comments = QListWidget()           # My Comments and All Comments (desktop/community_refresh.py)
    G._populate_comments_list(SimpleNamespace(meta_mgr=None), [
        {"id": 7, "document_id": None, "page_number": 2, "content": "A reading", "author_username": "reader"}],
        comments, show_author=True)
    assert comments.item(0).icon().name() == "comment" and not _EMOJI.search(comments.item(0).text())
    assert "A reading" in comments.item(0).text()


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("style", [icons.MODERN, icons.CLASSIC])
def test_the_correction_lists_say_each_status_in_words(monkeypatch, style, lang):
    """My Corrections and All Corrections show a row's status only as its icon (drawn, or the
    emoji in Classic), which no screen reader says: the tooltip and the text read aloud say it,
    in the window's language, before the row's own text."""
    from types import SimpleNamespace
    import genizah_app
    import genizah_core
    from PyQt6.QtWidgets import QListWidget
    monkeypatch.setattr(icons, "_style", style)
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    tr = genizah_core.tr
    G = genizah_app.GenizahGUI
    rows = [{"id": n, "system_id": f"99{n}", "shelfmark": f"T-S {n}", "status": status,
             "corrected_text": "a reading", "author_username": "reader"}
            for n, status in enumerate(("draft", "pending", "approved", "rejected", "odd"), 1)]
    host = SimpleNamespace(my_corrections_list=QListWidget(), all_corrections_list=QListWidget())
    G._populate_my_corrections_list(host, rows)
    G._populate_all_corrections_list(host, rows)
    for lst in (host.my_corrections_list, host.all_corrections_list):
        said = {}
        for i in range(lst.count()):
            item = lst.item(i)
            spoken = item.data(Qt.ItemDataRole.AccessibleTextRole)
            shelfmark = item.text().split("\n")[0]
            said[shelfmark] = (item.toolTip(), spoken)
            if shelfmark != "T-S 5":                               # read aloud: the status, then the row
                assert spoken == f"{item.toolTip()}: {' '.join(item.text().split())}", spoken
        assert {k: v[0] for k, v in said.items()} == {
            "T-S 1": tr("Draft"), "T-S 2": tr("Pending"), "T-S 3": tr("Approved"),
            "T-S 4": tr("Rejected"), "T-S 5": ""}                    # another status: nothing to say
        assert said["T-S 5"][1] is None
    if lang == "he":
        assert host.my_corrections_list.item(2).toolTip() == "אושר"


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("style", [icons.MODERN, icons.CLASSIC])
def test_the_community_list_says_each_kind_in_words(monkeypatch, style, lang):
    """A Community row's kind (discovery, question, identification, note) is its icon alone, which
    no screen reader says, and the row's own text did not say it once the ❓ / 💡 left it: the
    tooltip and the text read aloud say it, in the Community filter's words; an unknown kind is a
    discovery, as its icon."""
    from types import SimpleNamespace
    import genizah_app
    import genizah_core
    from PyQt6.QtWidgets import QListWidget
    monkeypatch.setattr(icons, "_style", style)
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    tr = genizah_core.tr
    kinds = ("discovery", "question", "identification", "note", "odd")
    host = SimpleNamespace(discoveries_list=QListWidget())
    genizah_app.GenizahGUI._populate_discoveries_list(host, [
        {"id": n, "title": "Same title", "discovery_type": kind, "is_anonymous": True}
        for n, kind in enumerate(kinds, 1)])
    lst = host.discoveries_list
    rows = [lst.item(i) for i in range(lst.count())]
    assert [r.toolTip() for r in rows] == [tr("Discovery"), tr("Question"), tr("Identification"),
                                           tr("Note"), tr("Discovery")]
    for r in rows:
        assert r.data(Qt.ItemDataRole.AccessibleTextRole) == f"{r.toolTip()}: {' '.join(r.text().split())}"
    assert len({r.data(Qt.ItemDataRole.AccessibleTextRole) for r in rows[:4]}) == 4   # told apart
    if lang == "he":
        assert rows[1].toolTip() == "שאלה"


@pytest.mark.parametrize("lang", ["en", "he"])
def test_a_title_that_begins_with_its_kinds_word_still_has_the_kind_said(monkeypatch, lang):
    """A title is the writer's own: "Notebook from Fustat" begins with "Note", and the kind is said
    before it all the same ("Note: Notebook from Fustat"); only a correction's label, which begins
    with its status word ("Pending - name"), is read as it stands."""
    from types import SimpleNamespace
    import genizah_app
    import genizah_core
    from PyQt6.QtWidgets import QListWidget
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    tr = genizah_core.tr
    kinds = {"note": "Note", "question": "Question", "discovery": "Discovery"}
    host = SimpleNamespace(discoveries_list=QListWidget())
    genizah_app.GenizahGUI._populate_discoveries_list(host, [
        {"id": n, "title": f"{tr(word)}book from Fustat", "discovery_type": kind, "is_anonymous": True}
        for n, (kind, word) in enumerate(kinds.items(), 1)])
    lst = host.discoveries_list
    for i, word in enumerate(kinds.values()):
        row = lst.item(i)
        assert row.data(Qt.ItemDataRole.AccessibleTextRole) == \
            f"{tr(word)}: {' '.join(row.text().split())}"
    # A correction's label that begins with its status word is not said twice
    lst2 = QListWidget()
    item = icons.status_item("pending", f"{tr('Pending')} - reader")
    lst2.addItem(item)
    assert item.data(Qt.ItemDataRole.AccessibleTextRole) == f"{tr('Pending')} - reader"
    draft = icons.status_item("draft", tr("Draft"))
    assert draft.data(Qt.ItemDataRole.AccessibleTextRole) == tr("Draft")


@pytest.mark.parametrize("lang", ["en", "he"])
def test_a_pinned_posts_mark_stays_in_sight_under_a_long_title(monkeypatch, lang):
    """The 📌 stood before the title; its word does too, so a long title cut at the row's end
    keeps it in sight (and "[hidden]", for the admins, beside it). The tooltip says it after the
    kind, and the text read aloud has it."""
    from types import SimpleNamespace
    import genizah_app
    import genizah_core
    from PyQt6.QtWidgets import QListWidget
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    tr = genizah_core.tr
    pinned = f"[{tr('Pinned')}]"
    host = SimpleNamespace(discoveries_list=QListWidget())
    long_title = "A very long title about a letter from Fustat " * 4
    genizah_app.GenizahGUI._populate_discoveries_list(host, [
        {"id": 1, "title": long_title, "discovery_type": "question", "is_pinned": True,
         "is_hidden": True, "is_anonymous": True},
        {"id": 2, "title": "Short", "discovery_type": "note", "is_anonymous": True}])
    lst = host.discoveries_list
    first, second = lst.item(0), lst.item(1)
    first_line = first.text().split("\n")[0]
    assert first_line.startswith(f"{pinned} [hidden] "), first_line
    seen = lst.fontMetrics().elidedText(first_line, lst.textElideMode(), 160)   # a narrow panel
    assert seen.startswith(pinned) and seen != first_line, seen
    assert first.toolTip() == f"{tr('Question')}, {tr('Pinned')}, hidden"
    assert pinned in first.data(Qt.ItemDataRole.AccessibleTextRole)
    assert second.text().startswith("Short") and second.toolTip() == tr("Note")   # no marks


def test_the_list_star_says_whether_the_page_is_in_a_list():
    """The star's look alone said it (☆ and ⭐ were text): the List buttons (Browse, the Viewer)
    and a search row's star say "In List" as their description while the page is in a list, and
    their tooltip again ("Add to List", Qt's own fallback) once it is not; the search history's
    star says saved, not listed, by its tooltip."""
    from types import SimpleNamespace
    import genizah_app
    from genizah_core import tr
    from PyQt6.QtWidgets import QLineEdit, QTableWidget
    from desktop.widgets import ActionsHoverWidget
    G = genizah_app.GenizahGUI
    state = {"in": False}
    browse = QPushButton()
    browse.setToolTip(tr("Add to List"))
    table = QTableWidget(1, 2)
    host = SimpleNamespace(
        btn_browse_add_to_list=browse, current_browse_sid="990001", current_browse_p=1,
        browse_fl_input=QLineEdit(), results_table=table, COL_ACTIONS=0, COL_SYS_ID=1,
        _normalize_fl_id=lambda v: v or None, _extract_fl_id=lambda res: None,
        _is_item_in_non_recent_list=lambda sid, img=None, fl_id=None: state["in"])
    host._set_add_to_list_button_label = lambda b, on: G._set_add_to_list_button_label(host, b, on)
    star = G._create_action_button(host, "star_border", tr("Add to List"), parent=table)
    icons.show_star(star, False, row=True)
    star.setProperty("action_role", "list_star")
    actions = ActionsHoverWidget()
    actions.add_btn(star)
    table.setCellWidget(0, 0, actions)
    res = {"display": {"id": "990001", "img": 1}}

    def update():
        G._update_browse_add_to_list_button(host)
        G._update_search_row_list_indicator(host, 0, res)
        return browse.accessibleDescription(), star.accessibleDescription()

    try:
        assert update() == ("", "")                                  # not in a list: the tooltip
        state["in"] = True                                           # added
        assert update() == (tr("In List"), tr("In List"))
        assert (browse.icon().name(), star.icon().name()) == ("star", "star")
        assert star.accessibleName() == tr("Add to List")            # the name: what it does
        state["in"] = False                                          # removed from every list
        assert update() == ("", "")
        history = QPushButton()
        icons.show_star(history, True, row=True, describe=False)
        assert history.accessibleDescription() == ""
    finally:
        table.deleteLater()
        browse.deleteLater()


def test_an_icon_only_button_is_named_by_its_tooltip_and_keeps_a_name_of_its_own():
    """Qt reads a tooltip as the description, not the name: an icon-only button had none."""
    after = QPushButton()
    icons.set_icon(after, "fullscreen", label=False)
    after.setToolTip("Fullscreen")                          # after the icon, as the Viewer sets it
    assert after.accessibleName() == "Fullscreen"
    after.setToolTip("Leave fullscreen")
    assert after.accessibleName() == "Leave fullscreen"     # follows its tooltip
    before = QPushButton()
    before.setToolTip("Rotate Left 90\u00b0")
    icons.set_icon(before, "rotate_left", label=False)
    assert before.accessibleName() == "Rotate Left 90\u00b0"
    own = QPushButton()                                    # Image adjustments names itself
    icons.set_icon(own, "tune", label=False)
    own.setToolTip("Image adjustments")
    own.setAccessibleName("Adjustments")
    own.setToolTip("Show the adjustments")
    assert own.accessibleName() == "Adjustments"
    first = QToolButton()
    first.setAccessibleName("Menu")
    icons.set_icon(first, "menu", label=False, side=18)
    first.setToolTip("Every section")
    assert first.accessibleName() == "Menu"
    labelled = QPushButton("Reset")
    icons.set_icon(labelled, "restart_alt")
    labelled.setToolTip("Reset rotation")
    assert labelled.accessibleName() == ""                  # Qt names it by its label
    row = QPushButton()
    row.setToolTip("Add to list")
    icons.set_row_icon(row, "star_border")
    assert row.accessibleName() == "Add to list"


def _unnamed_icon_only(root):
    """The buttons under *root* that show an icon alone (``set_icon`` left no room for a label)
    with no name for assistive technology."""
    from PyQt6.QtWidgets import QAbstractButton
    out = []
    for b in root.findChildren(QAbstractButton):
        size = b.iconSize()
        if b.icon().isNull() or b.text() or size.width() != size.height():
            continue
        if not b.accessibleName():
            out.append((b.toolTip(), b.icon().name()))
    return out


def test_every_icon_only_button_in_the_viewer_and_browse_has_a_name(monkeypatch):
    """The Manuscript Viewer (its image controls too) and Browse, built for real; the corner of
    the main window is built inside init_ui, so there each icon-only button's tooltip is checked."""
    import genizah_app
    from desktop.viewers import ManuscriptViewerWidget
    from PyQt6.QtWidgets import QMainWindow
    dlg = _viewer(monkeypatch)
    image = ManuscriptViewerWidget()
    w = genizah_app.GenizahGUI.__new__(genizah_app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.setCentralWidget(w.create_browse_tab())
    try:
        for root in (dlg, image, w):
            assert _unnamed_icon_only(root) == [], type(root).__name__
        assert image.findChildren(QPushButton)                 # something was looked at
        names = {b.accessibleName() for b in image.findChildren(QPushButton)}
        from genizah_core import tr
        assert {tr("Rotate Left 90\u00b0"), tr("Rotate Right 90\u00b0"), tr("Fullscreen")} <= names
        src = _init_ui_source()
        for btn in re.findall(r"set_icon\(self\.(\w+), \"[^\"]+\", label=False", src):
            assert f"self.{btn}.setToolTip(" in src, btn
    finally:
        dlg.deleteLater()
        image.deleteLater()
        w.close()
        w.deleteLater()


def test_the_compact_info_button_takes_the_info_label_when_info_shows_its_icon_alone(monkeypatch):
    """A narrow full header shrinks Info to its icon, with no text; the compact header copied that
    text and came out empty, and so unnamed. It copies Info's label."""
    from PyQt6.QtCore import QRect
    from genizah_core import tr
    from desktop import result_dialog
    monkeypatch.setattr(result_dialog, "load_app_config", lambda: {})
    monkeypatch.setattr(result_dialog, "save_app_config", lambda data: None)
    dlg = _viewer(monkeypatch)
    try:
        dlg.btn_ext_info.setVisible(True)
        dlg.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
        dlg.show()                                                 # a row lays out what is shown
        QApplication.processEvents()
        layout = dlg.actions_row.row
        icons_only = layout._row_width(layout._applicable(), compact=True)
        layout.setGeometry(QRect(0, 0, icons_only, 30))            # every label at its icon, none in More
        assert dlg.btn_ext_info.text() == "" and dlg.actions_row.overflowed() == []
        dlg._toggle_compact_mode(True)
        assert dlg.btn_compact_ext_info.text() == tr("Info")
        dlg.toggle_extended_info(True)                             # its own label still follows
        assert dlg.btn_compact_ext_info.text() == dlg.actions_row.label_of(dlg.btn_ext_info) != ""
    finally:
        dlg.hide()
        dlg.deleteLater()


def test_the_list_button_moved_into_more_says_whether_the_page_is_in_a_list(monkeypatch):
    """The compact Viewer narrowed until List goes into More: a menu item is read by its text
    alone, and the full star said "In List" only as the button's description."""
    from PyQt6.QtCore import QRect
    from genizah_core import tr
    from desktop import result_dialog
    monkeypatch.setattr(result_dialog, "load_app_config", lambda: {})
    monkeypatch.setattr(result_dialog, "save_app_config", lambda data: None)
    dlg = _viewer(monkeypatch)
    state = {"in": False}
    dlg._app._is_item_in_non_recent_list = lambda sid, img=None, fl_id=None: state["in"]
    dlg.current_sys_id, dlg.current_p_num, dlg.current_fl_id = "990001", 1, None
    try:
        dlg.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
        dlg.show()
        dlg._toggle_compact_mode(True)
        QApplication.processEvents()
        row = dlg.compact_actions
        row.row.setGeometry(QRect(0, 0, 1, 30))                    # nothing fits: all in More
        assert dlg.btn_compact_add_list in row.overflowed()

        def list_item():
            dlg._update_add_to_list_button()
            row._fill_menu()
            return [a.text() for a in row._menu.actions() if a.text().startswith(tr("List"))]

        assert list_item() == [tr("List")]                         # in no list
        state["in"] = True
        assert list_item() == [f"{tr('List')} ({tr('In List')})"]
        state["in"] = False
        assert list_item() == [tr("List")]
    finally:
        dlg.hide()
        dlg.deleteLater()


def test_the_edit_button_says_what_a_click_does_while_editing(monkeypatch):
    """Its tooltip said "Enable edit mode" while editing, and shortened to its icon (the Viewer's
    row) the tooltip is its name: it announced the opposite of what a click does. Both windows."""
    from types import SimpleNamespace
    from PyQt6.QtCore import QRect
    from PyQt6.QtWidgets import QLabel, QTextEdit, QWidget
    import genizah_app
    from genizah_core import tr
    from desktop import result_dialog
    monkeypatch.setattr(result_dialog, "load_app_config", lambda: {})
    monkeypatch.setattr(result_dialog, "save_app_config", lambda data: None)
    enable, leave = tr("Enable edit mode to make corrections"), icons.without_icon(tr("❌ Exit Edit"))
    dlg = _viewer(monkeypatch)
    try:
        dlg.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
        dlg.show()
        QApplication.processEvents()
        edit = dlg.btn_rd_edit
        layout = edit.parentWidget().row

        def squeezed():                       # every label of its row at its icon, none in More
            layout.setGeometry(QRect(0, 0, layout._row_width(layout._applicable(), compact=True), 30))
            assert edit.text() == "" and edit not in edit.parentWidget().overflowed()
            return edit.toolTip(), edit.accessibleName()

        assert squeezed() == (enable, enable)
        dlg._rd_toggle_edit_mode()                                  # editing
        assert dlg._rd_edit_mode and squeezed() == (leave, leave)
        dlg._rd_toggle_edit_mode()                                  # out again
        assert not dlg._rd_edit_mode and squeezed() == (enable, enable)
    finally:
        dlg.hide()
        dlg.deleteLater()

    G = genizah_app.GenizahGUI
    button = QPushButton(icons.without_icon(tr("✏️ Edit")))
    icons.set_icon(button, "edit")
    button.setToolTip(enable)
    w = SimpleNamespace(
        corrections_client=SimpleNamespace(is_logged_in=lambda: True), current_browse_sid="990001",
        browse_edit_mode=False, browse_original_text="", browse_text=QTextEdit(),
        palette=QWidget().palette, browse_edit_bar=QWidget(), browse_edit_status=QLabel(),
        btn_b_save_draft=QPushButton(), btn_b_save_correction=QPushButton(), btn_b_edit=button,
        _browse_on_text_changed=lambda: None)
    w._browse_cancel_edit = lambda: G._browse_cancel_edit(w)
    w._browse_exit_edit_mode = lambda: G._browse_exit_edit_mode(w)
    w._browse_offer_edit = lambda *a, **k: G._browse_offer_edit(w, *a, **k)   # both ways out call it
    for way_out in (G._browse_exit_edit_mode, G._browse_toggle_edit_mode):  # sent, or the button
        G._browse_toggle_edit_mode(w)
        assert w.browse_edit_mode and button.toolTip() == leave
        way_out(w)
        assert not w.browse_edit_mode and button.toolTip() == enable


def test_help_describes_the_icons_in_both_languages_and_names_no_old_symbol():
    """Settings > Display > Icons in the English and the Hebrew Help, in the words of the
    Settings window; Add to View and the image adjustments are no longer found by an eye and a
    gear, which the Modern icons do not show."""
    from shared.genizah_translations import TRANSLATIONS
    html = (ROOT / "Help.html").read_text(encoding="utf-8")

    def section(title):
        start = html.index(f"<h3>{title}</h3>")
        return html[start:html.index("<h3>", start + 1)]

    en, he = section("Display"), section("תצוגה")
    assert "<b>Icons</b>" in en and "<i>Modern</i>" in en and "<i>Classic</i>" in en
    assert f"<b>{TRANSLATIONS['Icons:'].rstrip(':')}</b>" in he
    assert f"<i>{TRANSLATIONS['Modern']}</i>" in he and f"<i>{TRANSLATIONS['Classic']}</i>" in he
    for old in ("(eye icon)", "(סמל העין)", "behind the &#9881; button", "מאחורי כפתור &#9881;"):
        assert old not in html, old


#: What the desktop still writes as a character, on purpose: page arrows and the triage and status
#: marks (words' company, in the text's own font), the warning in a line of My Library, the reports,
#: which are text files, and the gear a tooltip of the Joins Lab names.
_KEPT = ("Type signs directly in a word box", "\u2715 \" + node.text(0)", "QPushButton(\"\\u2715\")", "\u26a0 low merge headroom", "PART: ",
         "shelf = f\"", "display_shelf = f\"", "EMOJI = ", "EYE = ")


def test_no_emoji_left_in_the_desktops_strings():
    """Every string of the desktop's code but docstrings: a symbol that has a drawn icon is given as
    the icon (its emoji only as the Classic style's, ``emoji=``), and words are kept without it."""
    import ast
    symbol = re.compile("[\U0001F300-\U0001FAFF\u2139\u231A-\u23F3\u24D8\u2600-\u2712\u2714-\u2716\u2718-\u27BF\u27F0-\u27FF\u2B00-\u2BFF"
                        "\u21A9\u21BA\u21BB\u21C4]")
    found = []
    for path in [ROOT / "genizah_app.py", *sorted((ROOT / "desktop").rglob("*.py"))]:
        rel = path.relative_to(ROOT).as_posix()
        if rel in ("desktop/widgets/icons.py", "desktop/startup_tips.py"):   # EMOJI_OF; the tips' own check is below
            continue
        source = path.read_text(encoding="utf-8")
        tree, lines, fine = ast.parse(source), source.splitlines(), set()
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef)) and node.body and isinstance(node.body[0], ast.Expr):
                fine.add(id(node.body[0].value))
            if isinstance(node, ast.keyword) and node.arg == "emoji" or (
                    isinstance(node, ast.Call) and getattr(node.func, "id", "") == "without_icon"):
                fine |= {id(n) for n in ast.walk(node)}
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in fine and symbol.search(node.value):
                line = lines[node.lineno - 1]
                if not any(kept in line for kept in _KEPT):
                    found.append(f"{rel}:{node.lineno}: {line.strip()}")
    assert not found, "\n".join(found)


def _label(name, text="", *, rtl=False, sheet="", **kw):
    label = icons.IconLabel(name, text, **kw)
    label.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
    label.setStyleSheet(sheet)
    label.resize(label.sizeHint())
    return label


@pytest.mark.parametrize("text", ("Dana", "\u05d3\u05e0\u05d4"))
@pytest.mark.parametrize("rtl", (False, True))
def test_an_icon_label_draws_the_icon_at_its_start_in_the_texts_colour(rtl, text):
    plain, label = QLabel(text), _label("account_circle", text, rtl=rtl, sheet="color: #cc0000;")
    side, asked = icons.icon_side(label), label.sizeHint().width()
    assert asked >= plain.sizeHint().width() + side                            # room for it, beside the words
    label.resize(asked + 200, label.height())                                  # a wide row
    ink = [x for x, _y, c in _ink_pixels(label.grab().toImage()) if _near(c, QColor("#cc0000"))]
    first = [x for x in ink if (x >= label.width() - side if rtl else x < side)]
    gap = range(label.width() - side - 2, label.width() - side) if rtl else range(side, side + 2)
    assert first and len(first) < len(ink) and not set(gap) & set(ink)         # icon, gap, words
    assert min(ink) >= label.width() - asked if rtl else max(ink) < asked      # the words beside it, not far off
    label.deleteLater()


def test_an_icon_label_keeps_its_style_sheets_padding_and_its_height():
    """The icon and the words stand inside the padding, and a crowded layout cannot press the label
    below the height its words ask for."""
    label = _label("comment", "3 replies", sheet="padding: 10px; border: 1px solid #888; color: #cc0000;")
    plain = QLabel("3 replies")
    plain.setStyleSheet(label.styleSheet())
    assert label.minimumSizeHint().height() >= plain.minimumSizeHint().height() > icons.icon_side(label) + 10
    red = [(x, y) for x, y, c in _ink_pixels(label.grab().toImage()) if _near(c, QColor("#cc0000"))]
    assert red and min(x for x, _y in red) >= 11 and max(x for x, _y in red) < label.width() - 11
    label.deleteLater()


def test_a_cards_border_is_its_own_and_not_its_labels():
    """The Joins Lab's cards and the community lists' items: the border's rule names the card, so
    the labels and icons in it are not boxed one by one."""
    for rel in ("desktop/join_workbench.py", "desktop/corrections_ui.py"):
        source = (ROOT / rel).read_text(encoding="utf-8")
        assert not re.findall(r"QFrame\s*\{+\s*(?:background[^;]*;\s*)?border", source), rel


def test_an_icon_label_alone_is_said_by_its_tip_and_the_words_follow_the_text(emoji_drawn):
    label = _label("push_pin", tip="Pinned")
    assert (label.toolTip(), label.accessibleName()) == ("Pinned", "Pinned")
    assert min(label.sizeHint().width(), label.minimumSizeHint().width()) >= icons.icon_side(label)     # not cut
    votes = _label("thumb_up", "3", tip="Community Rating")
    votes.setText("4")
    assert votes.accessibleName() == "Community Rating: 4"
    label.change("lock", "Private")
    assert (label.toolTip(), label.accessibleName(), label.icon().name()) == ("Private", "Private", icons.icon("lock").name())
    icons.set_style(icons.CLASSIC, save=False)
    label.grab()
    assert emoji_drawn == [icons.EMOJI_OF["lock"]]                             # the emoji it was
    for w in (label, votes):
        w.deleteLater()


def test_the_fullscreen_image_window_draws_its_controls():
    from PyQt6.QtGui import QPixmap
    from desktop.viewers import FullscreenImageWindow
    win = FullscreenImageWindow(QPixmap(40, 40))
    try:
        shown = {b.icon().name() for b in win.findChildren(QPushButton) if not b.icon().isNull()}
        assert shown == {icons.icon(n).name() for n in ("rotate_left", "rotate_right", "invert_colors", "restart_alt", "close")}
        assert _unnamed_icon_only(win) == []
        assert {la.icon().name() for la in win.findChildren(icons.IconLabel)} == {
            icons.icon(n).name() for n in ("brightness_6", "contrast")}
    finally:
        win.deleteLater()


def test_the_puzzles_toolbar_draws_its_icons():
    """Built with the main window's place taken by a plain window: the toolbar's every icon-only
    button has a drawn icon and a name."""
    from desktop.puzzle import PuzzleCanvasWindow
    from PyQt6.QtWidgets import QMainWindow
    owner = QMainWindow()
    win = PuzzleCanvasWindow(owner)
    try:
        shown = {b.icon().name() for b in win.findChildren(QPushButton) if not b.icon().isNull()}
        assert {icons.icon(n).name() for n in (
            "tool:lists", "link", "auto_stories", "save", "note_add", "image", "publish", "rotate_left", "rotate_right",
            "swap_horiz", "sync_alt", "crop", "delete", "flip_to_front", "flip_to_back", "palette")} <= shown
        assert _unnamed_icon_only(win) == []
    finally:
        win.deleteLater()
        owner.deleteLater()


def test_the_joins_lab_draws_its_icons_and_its_badges():
    from unittest.mock import MagicMock
    from desktop import join_workbench as jw
    from shared.joins_lab import Candidate
    pane = jw.JoinCandidatePane(wb=MagicMock(), executor=None)
    cand = Candidate(sys_id="990000000000001", page=1, shelfmark="T-S 1.1", via_vs=True)
    try:
        for button, name in ((pane.btn_vs_toggle, "compare"), (pane.btn_export, "download"),
                             (pane._bulk_browse_btn, "auto_stories"), (pane.builder.rows[0]["gear"], "settings")):
            assert button.icon().name() == icons.icon(name).name(), name
        assert _unnamed_icon_only(pane) == []
        card = jw.CandidateCard(pane, cand, 0, {})
        assert _unnamed_icon_only(card) == []
        badge = [la for la in card.findChildren(icons.IconLabel) if la.accessibleName()]
        assert [la.icon().name() for la in badge] == [icons.icon("compare").name()]
        assert badge[0].toolTip() == jw.tr("visual similarity")
        shelf = next(la for la in card.findChildren(QLabel) if la.text().startswith("T-S 1.1"))
        assert shelf.text() == "T-S 1.1"
        # the table: the shelfmark alone, the badge at the cell's end, and its word in the tooltip
        other = Candidate(sys_id="990000000000002", page=1, shelfmark="T-S 2.2", via_other_side=True)
        pane.wb.filtered = [cand, other]
        pane.wb.triage = {}
        pane._render_table()
        cell = pane.table.item(1, 1)
        assert cell.text() == "T-S 2.2" and not cell.icon().isNull()
        assert cell.toolTip() == icons.without_icon(jw.tr("  \u21c4 other side").strip())
        option = QStyleOptionViewItem()
        pane.table.itemDelegateForColumn(1).initStyleOption(option, pane.table.model().index(1, 1))
        assert option.decorationPosition == QStyleOptionViewItem.Position.Right
    finally:
        pane.deleteLater()


@pytest.mark.parametrize("size", ("s", "m", "l", "xl"))
def test_a_cards_action_buttons_stay_together_at_every_card_size(size):
    from unittest.mock import MagicMock
    from desktop import join_workbench as jw
    from shared.joins_lab import Candidate
    pane = jw.JoinCandidatePane(wb=MagicMock(), executor=None)
    pane.wb._pick_callback = None
    pane.card_size = size
    card = jw.CandidateCard(pane, Candidate(sys_id="990000000000001", page=1, shelfmark="T-S 1.1"), 0, {})
    try:
        card.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
        card.show()
        _APP.processEvents()
        names = [jw.tr(n) for n in ("Browse", "Puzzle", "List", "Add as Join", "Compare", "Re-anchor")]
        row = sorted((b.geometry() for b in card.findChildren(QPushButton) if b.accessibleName() in names), key=lambda g: g.x())
        assert len(row) == 6
        assert {b.x() - a.right() - 1 for a, b in zip(row, row[1:])} == {2}        # as the marks above them
    finally:
        card.close()
        pane.deleteLater()


@pytest.mark.parametrize("hidden, name", ((False, "visibility_off"), (True, "visibility")))
def test_a_discoverys_hide_button_draws_what_a_click_does(hidden, name):
    """The website's icons: an eye crossed out hides, an eye shows again."""
    from types import SimpleNamespace
    from desktop.corrections_ui import DiscoveryDetailDialog
    button = QPushButton()
    DiscoveryDetailDialog._show_hide_button(SimpleNamespace(btn_hide=button, discovery=SimpleNamespace(is_hidden=hidden)))
    assert button.text() and button.icon().name() == icons.icon(name).name()
    button.deleteLater()
