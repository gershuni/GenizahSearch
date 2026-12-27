"""The window's own text follows Settings > Text size (design review D5).

The text-size level (Settings > Text size, Ctrl+= / Ctrl+- / Ctrl+0, A+ / A- away from Browse)
reached the four result lists only: the tabs, the toolbars, the corner buttons and the citation
strip kept their size, and those with a size in pixels in a stylesheet kept it whatever the
window's font said. Pinned here: ``desktop/theme.py`` holds one base size and the steps the
window takes (``TEXT_STEPS``); the main window, the corner buttons, the version labels and the
citation strip follow them, with their sizes as offsets from the base and the fixed widths and
heights growing with the text; Browse's Reset button is as wide as its label.
"""

import inspect
import os
import re
from pathlib import Path
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtWidgets import (
    QApplication, QFrame, QLabel, QMainWindow, QPushButton, QVBoxLayout, QWidget,
)

from desktop import theme
from desktop.top_go_to import as_row_icon

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_SRC = (Path(__file__).resolve().parent.parent / "genizah_app.py").read_text(encoding="utf-8")
_BASE = 9.0


@pytest.fixture(autouse=True)
def _level_zero():
    theme.set_text_level(_APP, 0, _BASE)
    yield
    theme.set_text_level(_APP, 0)


def _pt(widget):
    return widget.font().pointSizeF()


def _window():
    win = QMainWindow()
    body = QWidget()
    lay = QVBoxLayout(body)
    plain = QLabel("Search")                 # the program's own size, by inheritance
    icon = QPushButton("\u2699")             # a corner symbol: 16 px beside 12 px, 30 px wide
    icon.setStyleSheet("padding: 1px 2px;")
    quiet = QPushButton("v12.7.0")           # the version: 11 px beside 12 px
    quiet.setStyleSheet("color: #7f8c8d;")
    lay.addWidget(plain)
    lay.addWidget(icon)
    lay.addWidget(quiet)
    win.setCentralWidget(body)
    theme.follow_text_size(icon, 3, width=30)
    theme.follow_text_size(quiet, -0.75)
    return win, plain, icon, quiet


def _sheeted(win):
    """A button with a stylesheet, and a label with none inside a frame that has one: Qt sizes
    both from the application's font, and only when they are polished."""
    frame = QFrame()
    frame.setObjectName("bar")
    frame.setStyleSheet("QFrame#bar { background: #eef; }")
    inner = QLabel("inside", frame)
    button = QPushButton("Search")
    button.setStyleSheet("QPushButton { color: green; padding: 3px 12px; }")
    win.centralWidget().layout().addWidget(frame)
    win.centralWidget().layout().addWidget(button)
    return inner, button


def test_the_steps_are_smaller_than_the_lists_and_one_pixel_each():
    from genizah_app import GenizahGUI
    assert len(theme.TEXT_STEPS) == len(GenizahGUI.RESULTS_TEXT_STEPS)
    assert theme.TEXT_STEPS[0] == 0
    for chrome, lists in zip(theme.TEXT_STEPS[1:], GenizahGUI.RESULTS_TEXT_STEPS[1:]):
        assert 0 < chrome < lists
    # 0.75 pt is one pixel at 96 dpi: 12 px text becomes 13, 14, 15.
    assert [round(s / 0.75, 6) for s in theme.TEXT_STEPS] == [0, 1, 2, 3]


def test_each_level_sizes_the_program_and_the_widgets_given_an_offset():
    win, plain, icon, quiet = _window()
    inner, button = _sheeted(win)
    win.show()
    QApplication.processEvents()
    assert (_pt(win), _pt(plain), _pt(icon), _pt(quiet)) == (9.0, 9.0, 12.0, 8.25)
    assert icon.width() == 30
    for level, step in enumerate(theme.TEXT_STEPS):
        assert theme.set_text_level(_APP, level) == level
        QApplication.processEvents()
        assert QApplication.font().pointSizeF() == _BASE + step
        assert _pt(win) == _pt(plain) == _BASE + step
        # A stylesheet does not keep a widget, or one inside it, at the old size.
        assert _pt(inner) == _pt(button) == _BASE + step
        assert _pt(icon) == _BASE + 3 + step
        assert _pt(quiet) == _BASE - 0.75 + step
        assert icon.width() == round(30 * (_BASE + 3 + step) / (_BASE + 3))
    theme.set_text_level(_APP, 0)
    QApplication.processEvents()        # Qt tells the windows of a new application font in a turn
    assert (_pt(win), _pt(inner), _pt(icon), _pt(quiet), icon.width()) == (9.0, 9.0, 12.0, 8.25, 30)
    win.close()


def test_a_window_made_at_a_larger_level_starts_at_it():
    theme.set_text_level(_APP, 3)
    win, plain, icon, _quiet = _window()
    inner, button = _sheeted(win)
    win.show()
    QApplication.processEvents()
    assert _pt(plain) == _pt(inner) == _pt(button) == _BASE + theme.TEXT_STEPS[3]
    assert _pt(icon) == _BASE + 3 + theme.TEXT_STEPS[3]
    win.close()


def test_a_symbol_still_fits_its_button_at_the_largest_level():
    win, _plain, icon, _quiet = _window()
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    assert icon.width() >= icon.fontMetrics().horizontalAdvance(icon.text()) + 6


def test_a_widget_made_at_a_larger_level_starts_at_it():
    theme.set_text_level(_APP, 2)
    late = QLabel("late")
    theme.follow_text_size(late, -1.5, height=30)
    assert _pt(late) == _BASE - 1.5 + theme.TEXT_STEPS[2]
    assert late.height() == round(30 * theme.text_pt(-1.5) / theme.text_pt(-1.5, 0))


def test_an_unreadable_level_is_held_to_the_steps_there_are():
    assert theme.set_text_level(_APP, 99) == len(theme.TEXT_STEPS) - 1
    assert theme.set_text_level(_APP, -4) == 0
    assert theme.set_text_level(_APP, "big") == 0


def test_the_citation_strip_follows_the_level():
    from genizah_app import GenizahGUI
    stub = SimpleNamespace(_site_citation_text=lambda: "Dicta Genizah Search Pro " * 20,
                           copy_site_citation=lambda: None)
    bar = GenizahGUI._create_citation_bar(stub)
    label = next(w for w in bar.findChildren(QLabel))
    button = next(w for w in bar.findChildren(QPushButton))
    assert (bar.height(), button.height()) == (30, 22)
    assert _pt(label) == _pt(button) == _BASE - 1.5           # 10 px beside 12 px
    for w in (bar, label, button):
        assert "font-size" not in w.styleSheet()
    theme.set_text_level(_APP, 3)
    grown = (_BASE - 1.5 + theme.TEXT_STEPS[3]) / (_BASE - 1.5)
    assert _pt(label) == _pt(button) == _BASE - 1.5 + theme.TEXT_STEPS[3]
    assert (bar.height(), button.height()) == (round(30 * grown), round(22 * grown))
    assert button.height() >= button.fontMetrics().height()


def _block(start, end):
    return _SRC[_SRC.index(start):_SRC.index(end)]


def test_the_corner_buttons_and_version_labels_take_no_pixel_size_or_fixed_width():
    corner = _block("        # Corner widget, at the other end", "        # Expand tab bar so corner widget")
    assert "font-size" not in corner
    assert "setFixedWidth(" not in corner
    assert "theme.follow_text_size(self.corner_website_btn," in corner
    for name in ("corner_shortcuts_btn", "corner_puzzle_btn", "corner_joins_btn", "corner_settings_btn"):
        assert f"as_row_icon(self.{name})" in corner, name
    look = inspect.getsource(as_row_icon)
    assert "theme.follow_text_size(button, 3, width=30)" in look and "font-size" not in look
    assert "theme.follow_text_size(btn, 0.75, width=30)" in corner     # A- and A+
    nav_version = _block("        self.nav_version_btn = QPushButton(", "        self.side_nav.add_widget(self.nav_version_btn)")
    assert "font-size" not in nav_version
    assert "theme.follow_text_size(self.nav_version_btn, -1.5)" in nav_version


def test_browse_by_identification_takes_no_pixel_size():
    """Help and the setting's tooltip say the program's text grows; on Browse by Identification the
    lists, the filters and the table each kept 10 to 13 px: a size in a stylesheet is the widget's
    whatever its font says (pinned in the tests below). The tab takes the program's size."""
    import ast
    root = Path(__file__).resolve().parent.parent
    gui = next(node for node in ast.parse(_SRC).body
               if isinstance(node, ast.ClassDef) and node.name == "GenizahGUI")
    methods = {node.name: ast.get_source_segment(_SRC, node) for node in gui.body
               if isinstance(node, ast.FunctionDef) and (node.name.startswith("_catalog_") or node.name in (
                   "create_catalog_browse_tab", "_open_catalog_library_dialog"))}
    assert {"create_catalog_browse_tab", "_open_catalog_library_dialog", "_catalog_update_chips"} <= set(methods)
    methods["the tab"] = (root / "desktop" / "catalog_browse.py").read_text(encoding="utf-8")
    for name, source in methods.items():
        for size in ("font-size", "setPixelSize", "setPointSize", "setFixedHeight"):
            assert size not in source, (name, size)


def _gui_methods(*names):
    """GenizahGUI's methods *names*, by their source."""
    import ast
    lines = _SRC.splitlines(keepends=True)
    gui = next(node for node in ast.parse(_SRC).body
               if isinstance(node, ast.ClassDef) and node.name == "GenizahGUI")
    found = {node.name: "".join(lines[node.lineno - 1:node.end_lineno]) for node in gui.body
             if isinstance(node, ast.FunctionDef) and node.name in names}
    assert set(found) == set(names), set(names) - set(found)
    return found


def test_the_search_and_browse_toolbars_take_no_pixel_size():
    """The Search and Browse tabs kept 10, 11, 12 and 16 px in their stylesheets (the refine badge,
    the variants' value and estimate, the domain and exclusion notes, the filters' count, Browse's
    record line, its place on the shelf, the folio and the page count) and fixed widths in pixels
    (Gap, the tag list, Exclude words, FL, the page and volume lists, the Reading Desk's shelfmark
    box): Settings > Text size reached none of them. Their sizes are offsets from the program's now
    (pinned at every level in tests/test_text_fits_its_room_qt.py), and so is the note under the
    record's name, which four places write in rich text."""
    methods = _gui_methods("create_search_tab", "create_browse_tab",
                           "on_browse_enriched_loaded", "browse_load_all", "_browse_load_part",
                           "browse_render_page")
    for name in ("create_search_tab", "create_browse_tab"):
        for size in ("font-size", "setPixelSize", "setPointSize"):
            assert size not in methods[name], (name, size)
    for name in ("on_browse_enriched_loaded", "browse_load_all", "_browse_load_part", "browse_render_page"):
        assert not re.search(r"font-size:\s*[\d.]+px", methods[name]), name
        assert "browse_toolbar.note_span(truncated)" in methods[name], name
    search, browse = methods["create_search_tab"], methods["create_browse_tab"]
    for fixed in ("gap_input.setFixedWidth", "tag_search_combo.setFixedWidth", "exclude_input.setMaximumWidth",
                  "variant_slider_label.setFixedWidth", "variant_count_label.setFixedWidth"):
        assert fixed not in search, fixed
    for fixed in ("browse_fl_input.setFixedWidth", "combo_browse_page.setFixedWidth",
                  "combo_browse_volume.setFixedWidth", "browse_rd_shelf_input.setMaximumWidth"):
        assert fixed not in browse, fixed
    assert "browse_toolbar.fit_page_list(self.combo_browse_page)" in methods["browse_render_page"]   # its rows


def _shown_pt(widget):
    """The size the widget's text is drawn at: its font once its stylesheet is applied (a size in
    a stylesheet leaves the font in pixels, ``pointSizeF`` -1)."""
    widget.ensurePolished()
    return widget.font().pointSizeF()


def _catalog_tab():
    """Browse by Identification as create_catalog_browse_tab builds it, on a window made without
    __init__ (no catalogue: its lists stay empty), shown 1200 x 700."""
    from genizah_app import GenizahGUI
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w.meta_mgr = w.lists_mgr = None
    w.open_help_center = lambda anchor=None: None
    panel = w.create_catalog_browse_tab()
    panel.resize(1200, 700)
    panel.show()
    _turns()
    return w, panel


def _chips(holder):
    return [c for c in holder.findChildren(QPushButton) if c.isVisible()]


def _filter_buttons(w):
    return (w._catalog_library_filter_btn, w._catalog_pgp_filter_btn, w._catalog_editions_filter_btn,
            w._catalog_criteria_btn)


def test_the_catalogues_filter_buttons_keep_the_text_size_at_every_state():
    """At the largest text size a filter's button kept its size only until its first state: each
    state's stylesheet said a size of its own again."""
    w, panel = _catalog_tab()
    small = [_shown_pt(button) for button in _filter_buttons(w)]
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    _turns()
    want = [_shown_pt(button) for button in _filter_buttons(w)]
    assert min(small) > 0 and all(now > was for now, was in zip(want, small)), (small, want)
    seen = set()
    for pgp, editions, libraries, mode in (("all", "all", [], "hide"),
                                           ("has_pgp", "no_edition", ["CUL"], "show_only"),
                                           ("no_pgp", "has_edition", ["CUL", "BL"], "hide")):
        w._catalog_pgp_filter, w._catalog_editions_filter = pgp, editions
        w._catalog_library_filter, w._catalog_library_mode = libraries, mode
        w._catalog_update_chips()
        _turns()
        assert [_shown_pt(button) for button in _filter_buttons(w)] == want, (pgp, editions, mode)
        seen.add(tuple(button.text() for button in _filter_buttons(w)[:3]))
    assert len(seen) == 3                                               # each state says itself
    panel.close()


def _chip_buttons(w):
    """The chips of what is on, in their order, without the button that clears them."""
    return [c for c in _chip_line(w) if c is not w._catalog_clear_all_btn]


def _chip_line(w):
    row = w._catalog_chips_layout
    return [row.itemAt(i).widget() for i in range(row.count()) if row.itemAt(i).widget().isVisible()]


def test_the_catalogues_chips_follow_the_text_size(monkeypatch):
    """The chips over the results (a domain, words, a transcription filter, a feature): 11 px with a
    fixed height before."""
    import desktop.dialogs_filter as dialogs_filter
    monkeypatch.setattr(dialogs_filter, "criteria_chip_texts", lambda criteria: [("script", "Script: square")])
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    w._catalog_current_domain, w._catalog_pgp_filter = "Liturgy", "has_pgp"
    w._catalog_text_all, w._catalog_text_not = ["shalom"], ["olam"]
    w._catalog_criteria = {"script": {"values": ["Square"]}}
    w._catalog_update_chips()
    _turns()
    chips = _chip_buttons(w)
    texts = [c.text() for c in chips]
    assert len(texts) == 5, texts
    assert all(word in text for word, text in zip(("Liturgy", "shalom", "olam", "PGP", "square"), texts)), texts
    for chip in chips:
        assert _shown_pt(chip) == theme.text_pt(-0.75), (chip.text(), chip.styleSheet())
        assert chip.height() >= chip.sizeHint().height(), chip.text()
    panel.close()


def test_the_filters_chips_take_a_line_of_their_own_and_no_width():
    """The chips sat in the row of Clear All, the hand-offs and the result count: a domain, five
    words and the two transcription filters made the tab 3,252 px wide at the largest text size,
    its least width without them 889. They are a line of their own that wraps, hidden while there
    are none: the tab is no wider with them."""
    from PyQt6.QtCore import QPoint
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    holder = w._catalog_chips_widget
    assert not holder.isVisible() and not w._catalog_clear_all_btn.isVisible()    # none yet
    w._catalog_library_filter = ["CUL"]
    w._catalog_update_chips()
    _turns()
    assert holder.isVisible() and w._catalog_clear_all_btn.isVisible()
    least = panel.minimumSizeHint().width()
    w._catalog_library_filter = []
    w._catalog_current_domain = "Liturgy and poetry"
    w._catalog_text_all = ["liturgy", "prayers", "Sabbath", "morning"]
    w._catalog_text_not = ["weekday"]
    w._catalog_pgp_filter, w._catalog_editions_filter = "has_pgp", "no_edition"
    w._catalog_update_chips()
    _turns()
    assert panel.minimumSizeHint().width() == least
    panel.resize(700, 1400)
    _turns()
    chips = _chip_line(w)
    assert len(_chip_buttons(w)) == 8 and len(chips) == 9
    assert chips[-1] is w._catalog_clear_all_btn                        # after the last of them
    assert len({chip.y() for chip in chips}) > 1                        # wrapped
    for chip in chips:
        left = chip.mapTo(panel, QPoint(0, 0)).x()
        assert 0 <= left and left + chip.width() <= panel.width(), chip.text()
        assert chip.width() >= chip.sizeHint().width(), chip.text()
        assert holder.rect().contains(chip.geometry()), chip.text()
    panel.close()


def test_a_long_word_is_shortened_on_its_chip_and_whole_in_its_tooltip():
    """One chip is one line however the line wraps: a long word is cut on its chip and its tooltip
    has it whole; a short one has no tooltip."""
    from desktop.catalog_browse import CHIP_LETTERS
    w, panel = _catalog_tab()
    long_word = "\u05d5\u05d1\u05d4\u05e9\u05ea\u05d7\u05d5\u05d5\u05d9\u05d4" * 4      # 40 letters
    w._catalog_text_all = ["shalom", long_word]
    w._catalog_update_chips()
    _turns()
    short, cut = _chip_buttons(w)
    assert "shalom" in short.text() and short.toolTip() == ""
    assert long_word not in cut.text() and long_word[:CHIP_LETTERS - 4] in cut.text()
    assert cut.toolTip() == long_word
    panel.close()


def _refresh_done(w, error=False):
    """The end of a refresh as a catalogue sends it (the chips, the count): none found, or the
    catalogue could not be listed."""
    w._catalog_on_async_refresh_done({"data": {"error": "x"} if error else {"results": [], "total": 0}})
    _turns()


def _inside(widget, panel):
    from PyQt6.QtCore import QPoint
    left = widget.mapTo(panel, QPoint(0, 0)).x()
    return 0 <= left and left + widget.width() <= panel.width()


_TEN_WORDS = ["morning prayers", "Sabbath prayers", "evening prayers", "prayer book", "daily prayers",
              "festival prayers", "Sabbath services", "morning service", "afternoon service",
              "evening service"]


def test_a_chip_wider_than_its_line_shortens_its_label_never_its_mark(monkeypatch):
    """A feature's chip has no cut of its own: a long one held the tab at its width, and the line
    wraps only between chips, so the mark that removes it could be cut. A chip is no wider than its
    line: its label is shortened with an ellipsis and whole in its tooltip, the mark whole."""
    import desktop.dialogs_filter as dialogs_filter
    from desktop.widgets import ElidingChip
    monkeypatch.setattr(dialogs_filter, "criteria_chip_texts",
                        lambda criteria: [("script", "W" * 120)] if criteria else [])
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    w._catalog_library_filter = ["CUL"]
    w._catalog_update_chips()
    _turns()
    least = panel.minimumSizeHint().width()
    w._catalog_library_filter, w._catalog_criteria = [], {"script": {"values": ["Square"]}}
    w._catalog_update_chips()
    _turns()
    assert panel.minimumSizeHint().width() == least
    panel.resize(least, 900)
    _turns()
    holder = w._catalog_chips_widget
    (chip,) = _chip_buttons(w)
    assert holder.rect().contains(chip.geometry()) and _inside(chip, panel)
    assert chip.width() < chip.sizeHint().width()
    assert chip.shown_label().endswith("\u2026") and chip.toolTip().endswith("W" * 120)
    twin = QPushButton(chip.shown_label() + ElidingChip.MARK, holder)   # what it paints: the same
    theme.follow_text_size(twin, -0.75)
    theme.set_role(twin, theme.CHIP_ROLE)
    twin.setGeometry(chip.geometry())
    twin.ensurePolished()
    assert twin.grab().toImage() == chip.grab().toImage()
    panel.close()


def test_the_catalogues_error_wraps_and_holds_the_tab_no_wider():
    """"The catalog could not be listed. Try again in a moment." sat on one line beside Clear All
    and the hand-offs, the tab as wide as all of them. It wraps: the tab is no wider with it than
    with a count, and the sentence and Retry are inside it."""
    from desktop.catalog_browse import say_found
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    say_found(w, 1, 50, 255723)
    _turns()
    least = panel.minimumSizeHint().width()
    _refresh_done(w, error=True)
    label = w._catalog_count_label
    assert label.text() and w._catalog_retry_btn.isVisible()
    assert panel.minimumSizeHint().width() == least
    panel.resize(least, 700)
    _turns()
    assert _inside(label, panel) and _inside(w._catalog_retry_btn, panel)
    panel.close()


#: The largest base the program can be given: Windows' Settings > Accessibility > Text size at its
#: greatest, 225 %, makes the system's 9 pt Segoe UI 20.25 pt, and the program takes the system's
#: size as its own (GenizahGUI._base_point_size) whatever it is.
_LARGEST_SYSTEM_PT = 9.0 * 2.25


def _flushed():
    """_turns, and the chips a refresh replaced gone (deleteLater waits for a turn of its own)."""
    from PyQt6.QtCore import QEvent
    for _ in range(3):
        QApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete.value)
        _turns()


def _laid_out_wrong(panel):
    """Every visible widget of the tab outside it, or given less room than it needs. Across, the
    widgets in a scroll area that never scrolls sideways (the filters' card) against its viewport,
    the rest against the tab; down, the widgets in such a scroll area against what it scrolls
    through, which must all be reachable, the rest against the tab. A list's or a table's own
    insides scroll, so they are not looked into."""
    from PyQt6.QtCore import QPoint, Qt
    from PyQt6.QtWidgets import QAbstractScrollArea, QLineEdit, QScrollArea
    wrong, seen = [], []

    def walk(widget, across, down):
        for child in widget.findChildren(QWidget, options=Qt.FindChildOption.FindDirectChildrenOnly):
            if not child.isVisible() or child.isWindow():
                continue
            seen.append(child)
            left, top = child.mapTo(across, QPoint(0, 0)).x(), child.mapTo(down, QPoint(0, 0)).y()
            need = child.minimumSizeHint()
            name = f"{type(child).__name__} {getattr(child, 'text', str)()!r}"
            if left < 0 or left + child.width() > across.width():
                wrong.append(f"outside: {name} at {left}, {child.width()} wide in {across.width()}")
            if top < 0 or top + child.height() > down.height():
                wrong.append(f"below: {name} at {top}, {child.height()} high in {down.height()}")
            if need.isValid() and (child.width() < need.width() or child.height() < need.height()):
                wrong.append(f"cut: {name} {child.width()}x{child.height()}, needs {need.width()}x{need.height()}")
            if (isinstance(child, QScrollArea) and child.widget() is not None
                    and child.horizontalScrollBarPolicy() == Qt.ScrollBarPolicy.ScrollBarAlwaysOff):
                inner = child.widget()
                seen.append(inner)
                hidden = inner.height() - child.viewport().height()
                if hidden > 0 and child.verticalScrollBar().maximum() < hidden:
                    wrong.append(f"unreachable: {type(child).__name__} hides {hidden} px, scrolls "
                                 f"{child.verticalScrollBar().maximum()}")
                walk(inner, child.viewport(), inner)
            elif not isinstance(child, (QAbstractScrollArea, QLineEdit)):       # Qt's own insides
                walk(child, across, down)

    walk(panel, panel, panel)
    return wrong, seen


@pytest.mark.parametrize("lang", ["en", "he"])
def test_every_widget_of_the_tab_lies_within_it_at_the_largest_text(monkeypatch, lang):
    """Each round of review found the next widget of Browse by Identification wider than its place
    at the next extreme: four words' chips, a long NOT word, the catalogue's error, a filter's
    button. Pinned here once for all of them: at the largest base a Windows user can give the
    program and the largest level, in English and in Hebrew, with every text a user drives long
    (long words, many words, a long domain, author, work and features, each filter's states, the
    library filter, the error), every visible widget lies in the tab at its least width, and down in
    the tab, 900 px high, or in a scroll area that reaches it (the filters' card), none given less
    room than it needs (what does not fit is shortened with an ellipsis or wraps); the tab is no
    wider than with short values, and no widget needs more room for the long values than for the
    same values cut to two letters a word."""
    import genizah_app
    import genizah_core
    import desktop.catalog_browse as catalog_browse
    import desktop.dialogs_filter as dialogs_filter
    from PyQt6.QtCore import Qt
    from desktop.widgets import ElidingButton, FittedLabel
    for module in (genizah_core, genizah_app, catalog_browse):
        monkeypatch.setattr(module, "CURRENT_LANG", lang)
    values = {"of": None}                                   # long, or each word cut to two letters
    monkeypatch.setattr(dialogs_filter, "criteria_chip_texts", lambda criteria: [
        (k, values["of"](f"{k}: twelfth to thirteenth century square script")) for k in criteria])
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT)
    w, panel = _catalog_tab()
    if lang == "he":
        panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    w._catalog_library_filter = ["CUL"]                     # short values: a chip and a count
    w._catalog_update_chips()
    catalog_browse.say_found(w, 1, 50, 255723)
    _flushed()
    short = panel.minimumSizeHint().width()

    def fill(cut):
        """Every text a user drives, long, or with each word cut to two letters: the same widgets
        and the same chips either way."""
        def of(text):
            return " ".join(part[:2] for part in text.split(" ")) if cut else text
        values["of"] = of
        w._catalog_text_all = [of("COMMENTARY ON COMMANDMENTS"), of("W" * 30)]
        w._catalog_text_any = [of(term) for term in _TEN_WORDS]
        w._catalog_text_not = [of("Hebrew Bible"), of("\u05d5\u05d1\u05d4\u05e9\u05ea\u05d7\u05d5\u05d5\u05d9\u05d4" * 4)]
        w._catalog_current_domain = of("Liturgy and poetry: piyyut, selihot and qinot")
        w._catalog_current_author = of("Saadia ben Joseph al-Fayyumi, Gaon of Sura")
        w._catalog_current_work = of("Kitab al-Amanat wal-Itiqadat (The Book of Beliefs and Opinions)")
        w._catalog_criteria = {"script": {"values": ["Square"]}, "period": {"min": 1100, "max": 1200},
                               "material": {"values": ["Paper"]}}

    for pgp, editions, libraries, mode in (("all", "all", ["CUL", "JTS"], "show_only"),
                                           ("has_pgp", "has_edition", ["CUL", "JTS", "BL", "RNL"], "hide"),
                                           ("no_pgp", "no_edition", ["CUL"], "show_only")):
        needs = []
        for cut in (True, False):
            fill(cut)
            w._catalog_pgp_filter, w._catalog_editions_filter = pgp, editions
            w._catalog_library_filter, w._catalog_library_mode = libraries, mode
            _refresh_done(w, error=True)
            _flushed()
            least = panel.minimumSizeHint().width()
            assert least == short, (pgp, cut, least, short)
            panel.resize(least, 900)
            _flushed()
            assert panel.height() == 900, (lang, panel.height(), "the tab needs more than a screen's height")
            wrong, seen = _laid_out_wrong(panel)
            assert not wrong, (lang, pgp, cut, wrong)
            needs.append([(type(c).__name__, c.minimumSizeHint().width(), c) for c in seen])
        cut_needs, long_needs = needs
        assert [n[0] for n in cut_needs] == [n[0] for n in long_needs], pgp     # the same widgets
        grew = [(name, getattr(c, "text", str)(), was, now)
                for (name, was, _), (_, now, c) in zip(cut_needs, long_needs) if now > was]
        assert not grew, (lang, pgp, grew)
        must = {*_filter_buttons(w), w._catalog_text_mode, w._catalog_text_input, w._catalog_clear_all_btn,
                w._catalog_search_within_btn, w._catalog_parallels_within_btn, w._catalog_count_label,
                w._catalog_retry_btn, w.catalog_domain_tree, w.catalog_author_input, w.catalog_author_list,
                w.catalog_work_input, w.catalog_work_list, w._catalog_list.shown()}
        assert must <= set(seen), [m.accessibleName() or type(m).__name__ for m in must - set(seen)]
        assert len(_chip_buttons(w)) >= 21
        for item in seen:                                   # what is shortened says so, whole in its tooltip
            if isinstance(item, ElidingButton) and item.shown_label() != item._label:
                assert item.shown_label().endswith("\u2026"), item.text()
                assert (item._whole or item._label) in item.toolTip(), item.text()
            if isinstance(item, FittedLabel) and item.shown_text() != item.text():
                assert "\u2026" in item.shown_text() and item.toolTip(), item.text()
    panel.close()


def test_a_shortened_button_and_label_paint_what_they_say_and_keep_their_own_tooltip():
    """ElidingButton and FittedLabel paint their shortened text as a plain button and label showing
    it would, an ellipsis at least, never nothing (Qt's elidedText gives nothing in a room as wide
    as the ellipsis's rounded advance: 21 px for 21.3 in Segoe UI); a button's own tooltip stays,
    after its whole label; a wrapping label shortens only a word wider than its line."""
    from PyQt6.QtWidgets import QStyle
    from desktop.widgets import ElidingButton, FittedLabel
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    holder = QWidget()
    holder.resize(600, 300)
    button = ElidingButton("Filter Scholarly Transcriptions", holder)
    button.setStyleSheet("QPushButton { background: #3498db; color: white; border-radius: 3px; "
                         "padding: 2px 8px; border: none; text-align: left; }")
    button.setIcon(button.style().standardIcon(QStyle.StandardPixmap.SP_FileDialogContentsView))
    button.setToolTip("Cycles through all, with and without")
    heading = FittedLabel("Catalog description", holder)
    heading.setStyleSheet("font-weight: bold; margin-top: 6px; margin-bottom: 2px;")
    sentence = FittedLabel(f'containing "in" & "{"W" * 40}"', holder)
    sentence.setWordWrap(True)
    holder.show()
    _turns()
    assert button.toolTip() == "Cycles through all, with and without"         # whole: its own only
    button.setGeometry(0, 0, button.minimumSizeHint().width(), button.sizeHint().height())
    heading.setGeometry(0, 60, heading.minimumSizeHint().width(), heading.sizeHint().height())
    _turns()
    assert button.shown_label() == heading.shown_text() == "\u2026"           # the least: an ellipsis
    kept = button.font(), heading.font()
    for pt in (8 + 0.75 * step for step in range(30)):    # at most of them an ellipsis's advance has a fraction
        for item in (button, heading):
            font = item.font()
            font.setPointSizeF(pt)
            item.setFont(font)
            item.resize(item.minimumSizeHint().width(), item.sizeHint().height())
        _turns()
        assert button.shown_label() == heading.shown_text() == "\u2026", pt
    button.setFont(kept[0])
    heading.setFont(kept[1])
    button.setGeometry(0, 0, button.sizeHint().width() // 2, button.sizeHint().height())
    heading.setGeometry(0, 60, heading.sizeHint().width() // 2, heading.sizeHint().height())
    sentence.setGeometry(0, 120, heading.sizeHint().width(), 120)
    _turns()
    assert len(button.shown_label()) > 1 and button.shown_label().endswith("\u2026")
    assert button.toolTip() == "Filter Scholarly Transcriptions\nCycles through all, with and without"
    assert len(heading.shown_text()) > 1 and heading.shown_text().endswith("\u2026")
    assert heading.toolTip() == heading.text() == "Catalog description"
    assert sentence.shown_text().startswith('containing "in" & "W') and sentence.shown_text().endswith("\u2026")
    for shortened, Plain, shown in ((button, QPushButton, button.shown_label()),
                                    (heading, QLabel, heading.shown_text()), (sentence, QLabel, sentence.shown_text())):
        twin = Plain(shown, holder)
        twin.setStyleSheet(shortened.styleSheet())
        twin.setFont(shortened.font())
        if isinstance(twin, QPushButton):
            twin.setIcon(shortened.icon())
        else:
            twin.setWordWrap(shortened.wordWrap())
        twin.setGeometry(shortened.geometry())
        twin.show()
        _turns()
        assert twin.grab().toImage() == shortened.grab().toImage(), shown
        twin.close()
    button.setText("No PGP")                                                  # a new state, whole
    _turns()
    assert button.shown_label() == "No PGP" and button.toolTip() == "Cycles through all, with and without"
    holder.close()


def test_a_fixed_size_grows_from_the_9_pt_base_and_the_help_circle_with_its_mark():
    """A width or height given to follow_text_size is the 9 pt base's, at its first level: at a
    15 pt system font the first level kept a 26 px button, its 15 pt label cut. It grows from the
    9 pt base's size, never below it. The round "?" holds its mark at any size, and stays round."""
    from desktop.help_button import HELP_BUTTON_SIZE, help_button
    lone = QPushButton("Clear All")
    theme.follow_text_size(lone, -0.75, height=26)
    question = help_button(QWidget(), "catalog-browse")
    assert lone.height() == 26 and question.width() == question.height() == HELP_BUTTON_SIZE
    theme.set_text_level(_APP, 0, 15.0)
    _turns()
    assert lone.height() == round(26 * theme.text_pt(-0.75) / (theme.DEFAULT_BASE_PT - 0.75))
    for level in (0, len(theme.TEXT_STEPS) - 1):
        theme.set_text_level(_APP, level, _LARGEST_SYSTEM_PT)
        _turns()
        for button in (lone, question):
            need = button.minimumSizeHint()
            assert button.height() >= need.height() and button.width() >= need.width(), (level, button.text())
        assert question.width() == question.height() > HELP_BUTTON_SIZE
        assert f"border-radius: {question.width() // 2}px" in question.styleSheet()
    theme.set_text_level(_APP, 0, _BASE)
    _turns()
    assert lone.height() == 26 and question.width() == question.height() == HELP_BUTTON_SIZE


def test_help_and_the_tooltip_promise_no_more_than_the_text_size_reaches():
    """Some small labels still carry a size in pixels: Help and the setting's tooltip said the
    whole program grows. They say the program's text, and that some small labels keep their size."""
    root = Path(__file__).resolve().parent.parent
    help_html = (root / "Help.html").read_text(encoding="utf-8")
    items = [help_html[i:help_html.index("</li>", i)]
             for i in (help_html.index('<h3 id="text-size">Text size</h3>'),
                       help_html.index('<h3 id="text-size">גודל הטקסט</h3>'))]
    assert "whole program" not in items[0] and "some small labels keep their size" in items[0]
    assert "בכל התוכנה" not in items[1] and "כמה תוויות קטנות נשארות בגודלן" in items[1]
    settings = (root / "desktop" / "settings_dialogs.py").read_text(encoding="utf-8")
    tip = settings[settings.index("self.combo_results_text.setToolTip("):]
    tip = tip[:tip.index("))")]
    assert "whole program" not in tip and "some small labels keep their size" in tip


def test_a_size_in_a_stylesheet_holds_a_table_whatever_its_font_says():
    """Why a result table may carry no size in its stylesheet: the results level sets its font
    (``_apply_results_text_level``), and a stylesheet's 12 px wins over it."""
    from PyQt6.QtGui import QFont
    from PyQt6.QtWidgets import QTableWidget
    sizes = []
    for sheet in ("QTableWidget { font-size: 12px; } QTableWidget::item { padding: 3px; }",
                  "QTableWidget::item { padding: 3px; }"):
        table = QTableWidget(1, 1)
        table.setStyleSheet(sheet)
        font = QFont(table.font())
        font.setPointSizeF(14.0)
        table.setFont(font)
        sizes.append((table.font().pointSizeF(), table.font().pixelSize()))
    assert sizes == [(-1.0, 12), (14.0, -1)]


def test_the_window_follows_the_level_from_its_start_and_with_the_lists():
    init = _block("    def __init__(self):\n        super().__init__()\n        self.comp_col_library",
                  "        self.meta_mgr = None")
    assert "theme.set_text_level(QApplication.instance(), load_app_config().get(self.RESULTS_TEXT_KEY, 0)" in init
    apply = _block("    def _apply_results_text_level(self, level):", "    @staticmethod\n    def _snippet_cells")
    assert "level = theme.set_text_level(QApplication.instance(), level, base)" in apply


def test_the_lists_base_is_the_first_level_not_the_grown_application_font():
    from genizah_app import GenizahGUI
    theme.set_text_level(_APP, 3)
    assert QApplication.font().pointSizeF() == _BASE + theme.TEXT_STEPS[3]
    assert GenizahGUI._base_point_size() == _BASE


def test_the_corner_text_buttons_are_as_wide_as_their_labels():
    from desktop.widgets import LabelWideButton
    from desktop.widgets.side_nav import LinkedButton
    assert issubclass(LinkedButton, LabelWideButton)            # Login and the language switch


def test_the_tab_names_come_before_the_corners_extras():
    """At the largest level the corner cluster's share of the window left Search as "S..." in a
    window 1280 px wide: the cap is now what the tab names leave, never below the cluster's
    least width, never above the share."""
    from genizah_app import GenizahGUI
    from PyQt6.QtWidgets import QTabBar, QTabWidget
    from desktop.widgets.overflow_row import OverflowRow

    class _Win(QWidget):
        _CORNER_WIDTH_SHARE = GenizahGUI._CORNER_WIDTH_SHARE
        _fit_corner_row = GenizahGUI._fit_corner_row

    win = _Win()
    win.tabs = QTabWidget(win)
    win.tabs.setTabBar(QTabBar())
    for name in ("Search", "Parallels Search", "Browse by Shelfmark", "Personal Lists"):
        win.tabs.addTab(QWidget(), name)
    win.corner_row = OverflowRow("More", spacing=4)
    for label in ("Login", "English", "GenizahSearch.com", "v12.7.0"):
        win.corner_row.add(QPushButton(label), 3)
    caps = []
    win.corner_row.set_width_cap = caps.append
    bar = win.tabs.tabBar()
    names = sum(bar.tabSizeHint(i).width() for i in range(bar.count()))
    least = win.corner_row.minimumSizeHint().width()
    share = GenizahGUI._CORNER_WIDTH_SHARE
    win.resize(names + 2000, 300)                       # room to spare: the share
    win._fit_corner_row()
    assert caps[-1] == int(win.width() * share)
    win.resize(names + least + 30, 300)                 # tight: what the names leave
    win._fit_corner_row()
    assert caps[-1] == least + 30 < int(win.width() * share)
    win.resize(names - 50, 300)                         # too tight: the cluster's least width
    win._fit_corner_row()
    assert caps[-1] == least


def _turns():
    """Qt tells the widgets of a new application font in the next turn of the event loop, and a
    refit asked for then runs in the one after."""
    for _ in range(3):
        QApplication.processEvents()


class _TabsWindow(QWidget):
    """The main window's tab row as it is built (genizah_app.py init_ui): seven tab names that
    grow, the sections menu at the start corner, the corner cluster at the other, and the text
    size applied by GenizahGUI's own handler."""

    def __init__(self):
        from genizah_app import GenizahGUI
        from PyQt6.QtCore import Qt
        from PyQt6.QtWidgets import QHBoxLayout, QTabBar, QTabWidget
        from desktop.widgets import LabelWideButton
        from desktop.widgets.overflow_row import OverflowRow
        super().__init__()
        cls = type(self)
        cls.RESULTS_TEXT_STEPS = GenizahGUI.RESULTS_TEXT_STEPS
        cls._CORNER_WIDTH_SHARE = GenizahGUI._CORNER_WIDTH_SHARE
        cls._fit_corner_row = GenizahGUI._fit_corner_row
        cls._apply_results_text_level = GenizahGUI._apply_results_text_level
        cls._base_point_size = staticmethod(GenizahGUI._base_point_size)
        self.tabs = QTabWidget()
        self.tabs.setTabBar(QTabBar())
        for name in ("Search", "Parallels Search", "Browse by Shelfmark", "Browse by Identification",
                     "Computed Identifications", "Personal Lists", "Community"):
            self.tabs.addTab(QWidget(), name)
        self.corner_menu_holder = QWidget()
        QHBoxLayout(self.corner_menu_holder).addWidget(QPushButton("\u2630"))
        self.tabs.setCornerWidget(self.corner_menu_holder, Qt.Corner.TopLeftCorner)
        self.corner_row = OverflowRow("More", spacing=4)
        for label in ("Login", "English", "GenizahSearch.com", "v12.7.0"):
            self.corner_row.add(LabelWideButton(label), 3)
        for symbol in ("\U0001F9E9", "\U0001F517", "A\u2212", "A+"):
            button = QPushButton(symbol)
            button.setFixedWidth(30)
            self.corner_row.add(button, 2)
        self.corner_row.add(QPushButton("\u2699"), -1)
        self.tabs.tabBar().setExpanding(True)
        self.tabs.tabBar().setElideMode(Qt.TextElideMode.ElideRight)
        self.tabs.setCornerWidget(self.corner_row, Qt.Corner.TopRightCorner)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(0, 0, 0, 0)
        lay.addWidget(self.tabs)

    def _results_text_widgets(self):
        return []

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._fit_corner_row()

    def names(self):
        bar = self.tabs.tabBar()
        return sum(bar.tabSizeHint(i).width() for i in range(bar.count()))

    def cut_names(self):
        bar = self.tabs.tabBar()
        return [bar.tabText(i) for i in range(bar.count())
                if bar.tabRect(i).width() < bar.tabSizeHint(i).width()]


def test_after_a_larger_text_size_every_tab_name_shows_whole():
    """Displayed, through the window's own text-size handler: the corner cluster is capped again
    once the tab names have grown. The window is as wide as the grown names, the start corner
    and the cluster's least width need, with a little to spare: the cap worked out at the normal
    size would leave the cluster wider than that and cut the names."""
    largest = len(theme.TEXT_STEPS) - 1
    win = _TabsWindow()
    win.show()
    _turns()
    theme.set_text_level(_APP, largest)
    _turns()
    grown, holder = win.names(), win.corner_menu_holder.sizeHint().width()
    least = win.corner_row.minimumSizeHint().width()
    theme.set_text_level(_APP, 0)
    _turns()
    assert win.names() < grown                                  # the names did grow
    win.resize(grown + holder + least + 40, 300)
    _turns()
    assert win.cut_names() == []
    win._apply_results_text_level(largest)
    for _ in range(3):                                          # the refit is the next turn's
        _turns()
    assert win.names() == grown
    assert win.cut_names() == [], win.cut_names()
    win.close()


def _mode_row():
    from PyQt6.QtWidgets import QComboBox, QHBoxLayout, QLineEdit
    from desktop.search_row1 import fit_mode_list
    host = QWidget()
    row = QHBoxLayout(host)
    query, modes = QLineEdit(), QComboBox()
    modes.addItems(["Exact", "Advanced (&) \u00b7 Regex", "Title"])
    row.addWidget(query)
    row.addWidget(modes)
    fit_mode_list(modes)
    return host, modes


def test_the_search_mode_list_is_measured_again_at_a_new_text_size():
    """Search's mode list has a fixed width, its longest name's: measured once, in the normal
    font, the name was cut at a larger text size."""
    largest = len(theme.TEXT_STEPS) - 1
    host, modes = _mode_row()
    normal = modes.minimumWidth()
    assert modes.maximumWidth() == normal                       # a fixed width
    theme.set_text_level(_APP, largest)
    _turns()
    _fresh_host, fresh = _mode_row()                            # built at the largest size
    assert fresh.minimumWidth() > normal
    assert modes.minimumWidth() == modes.maximumWidth() == fresh.minimumWidth()
    theme.set_text_level(_APP, 0)
    _turns()
    assert modes.minimumWidth() == normal


def _side_nav_whose_names_grow():
    """A side menu whose expanded column is wider at the largest size than at the normal one,
    both between its least and greatest widths (the fonts decide which names do that)."""
    from desktop.widgets.side_nav import SideNav
    largest = len(theme.TEXT_STEPS) - 1
    # Proportional fonts first, then those of a headless runner, which draw each letter 12 px wide.
    for names in (("Search", "Parallels Search", "Browse by Shelfmark"), ("Search", "Browse by Identification"),
                  ("Search", "Community"), ("Search", "Lab Mode Tab")):
        nav = SideNav(expanded=True)
        for name in names:
            nav.add_section("\U0001F50D", name)
        widths = []
        for level in (0, largest):
            theme.set_text_level(_APP, level)
            _turns()
            widths.append(nav._expanded_width())
        theme.set_text_level(_APP, 0)
        _turns()
        if SideNav.MIN_EXPANDED < widths[0] < widths[1] < SideNav.MAX_EXPANDED:
            return nav, widths
        nav.deleteLater()
    raise AssertionError("no names grow the expanded column within its bounds in these fonts")


def test_the_side_menu_decides_again_whether_its_names_fit_at_a_new_text_size():
    """The expanded column may take a fifth of the window: whether it does was decided on a
    resize only, so a larger text size left it wider than its share and a smaller one left only
    the icons, until the window was resized."""
    from desktop.widgets.side_nav import SideNav
    largest = len(theme.TEXT_STEPS) - 1
    nav, (normal, grown) = _side_nav_whose_names_grow()
    window = int((normal + grown) / 2 / SideNav.EXPANDED_WIDTH_SHARE)
    nav.fit_to(window)
    assert nav.is_expanded()
    theme.set_text_level(_APP, largest)
    _turns()
    assert not nav.is_expanded()                                # no room in its share now
    theme.set_text_level(_APP, 0)
    _turns()
    assert nav.is_expanded()                                    # and room again
    nav.deleteLater()


def test_a_role_buttons_floor_is_decided_again_at_a_new_text_size():
    """A role button whose label needs less than BUTTON_MIN_WIDTH is given that floor; at a
    larger size the label may need more, and the floor, kept, let a crowded row cut it."""
    largest = len(theme.TEXT_STEPS) - 1

    def made_at(level, label):
        theme.set_text_level(_APP, level)
        button = QPushButton(label)
        theme.set_role(button, theme.PRIMARY_ROLE)
        return button

    label = next((name for name in ("Show me", "Open it", "Sign in", "Open", "Find", "Send")
                  if made_at(0, name).minimumWidth() == theme.BUTTON_MIN_WIDTH
                  and made_at(largest, name).minimumWidth() < theme.BUTTON_MIN_WIDTH), None)
    assert label, "no label crosses the floor between the normal and the largest size here"
    button = made_at(0, label)
    assert button.minimumWidth() == theme.BUTTON_MIN_WIDTH
    theme.set_text_level(_APP, largest)
    assert button.minimumWidth() == made_at(largest, label).minimumWidth() < theme.BUTTON_MIN_WIDTH
    theme.set_text_level(_APP, 0)
    assert button.minimumWidth() == theme.BUTTON_MIN_WIDTH       # and the floor again


def test_a_drawn_icon_follows_the_text_size_and_what_measures_a_label_counts_it():
    """An icon is sized to its button's text (desktop/widgets/icons.py) at every level: made at the
    first and grown, it is as large as made at the level. A side given grows as a fixed size does.
    What measures a label counts the icon as QPushButton does (desktop/widgets/overflow_row.py):
    a fixed size given before the icon (``theme.follow_text_size``) and Reset's width
    (``LabelWideButton``) hold the label and the icon whole."""
    from PyQt6.QtCore import QSize
    from desktop.widgets import LabelWideButton, icons
    win, _plain, _icon, _quiet = _window()
    exit_edit = QPushButton("Exit Edit")
    theme.follow_text_size(exit_edit, 0, width=40)        # less than the label and its icon need
    icons.set_icon(exit_edit, "close")
    corner = QPushButton()
    icons.set_icon(corner, "settings", label=False, side=18)
    assert exit_edit.width() >= theme.label_room(exit_edit)[0] > 40, exit_edit.text()   # at once
    reset = LabelWideButton("Reset")
    icons.set_icon(reset, "restart_alt")
    for button in (exit_edit, corner, reset):
        win.centralWidget().layout().addWidget(button)
    win.show()
    _turns()
    for level in range(len(theme.TEXT_STEPS)):
        theme.set_text_level(_APP, level, _LARGEST_SYSTEM_PT)
        _turns()
        side = icons.icon_side(exit_edit)
        assert exit_edit.iconSize() == QSize(side + round(side * icons.GAP_SHARE), side), level
        grown = round(18 * theme.text_grown())
        assert corner.iconSize() == QSize(grown, grown), level
        made = QPushButton("Exit Edit")
        icons.set_icon(made, "close")                     # made at this level
        assert made.iconSize() == exit_edit.iconSize(), level
        for button in (exit_edit, reset):
            need = button.fontMetrics().horizontalAdvance(button.text()) + button.iconSize().width() + 4
            assert button.width() >= theme.label_room(button)[0] > need, (level, button.text())
        assert reset.sizeHint().width() > need
    theme.set_text_level(_APP, 0, _BASE)
    _turns()
    assert corner.iconSize() == QSize(18, 18)
    win.close()


def test_resets_label_fits_its_button_at_every_level():
    from desktop.widgets import LabelWideButton
    win, _plain, _icon, _quiet = _window()
    reset = LabelWideButton("\u21a9\ufe0f Reset")
    win.centralWidget().layout().addWidget(reset)
    win.show()
    for level in range(len(theme.TEXT_STEPS)):
        theme.set_text_level(_APP, level)
        QApplication.processEvents()
        need = reset.fontMetrics().horizontalAdvance(reset.text())
        assert reset.sizeHint().width() > need
        assert reset.minimumSizeHint().width() == reset.sizeHint().width()
    theme.set_text_level(_APP, 0)
    # No Fusion floor of 80 px.
    assert LabelWideButton("OK").sizeHint().width() < 80 <= QPushButton("OK").sizeHint().width()
    win.close()
