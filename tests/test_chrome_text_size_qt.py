"""The window's own text follows Settings > Text size (design review D5).

The text-size level (Settings > Text size, Ctrl+= / Ctrl+- / Ctrl+0, A+ / A- away from Browse)
reached the four result lists only: the tabs, the toolbars, the corner buttons and the citation
strip kept their size, and those with a size in pixels in a stylesheet kept it whatever the
window's font said. Pinned here: ``desktop/theme.py`` holds one base size and the steps the
window takes (``TEXT_STEPS``); the main window, the corner buttons, the version labels and the
citation strip follow them, with their sizes as offsets from the base and the fixed widths and
heights growing with the text; Browse's Reset button is as wide as its label.
"""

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
    for name in ("corner_website_btn", "corner_shortcuts_btn",
                 "corner_puzzle_btn", "corner_joins_btn", "corner_settings_btn"):
        assert f"theme.follow_text_size(self.{name}," in corner, name
    assert "theme.follow_text_size(btn, 0.75, width=30)" in corner     # A- and A+
    nav_version = _block("        self.nav_version_btn = QPushButton(", "        self.side_nav.add_widget(self.nav_version_btn)")
    assert "font-size" not in nav_version
    assert "theme.follow_text_size(self.nav_version_btn, -1.5)" in nav_version


def _catalog_methods():
    """Browse by Identification's own methods: the tab's construction and every helper that makes
    or restyles one of its widgets (``_catalog_*``, and the library dialog's opener)."""
    import ast
    gui = next(node for node in ast.parse(_SRC).body
               if isinstance(node, ast.ClassDef) and node.name == "GenizahGUI")
    return {node.name: ast.get_source_segment(_SRC, node) for node in gui.body
            if isinstance(node, ast.FunctionDef)
            and (node.name.startswith("_catalog_")
                 or node.name in ("create_catalog_browse_tab", "_open_catalog_library_dialog"))}


def test_browse_by_identification_takes_no_pixel_size():
    """Help and the setting's tooltip say the program's text grows; on Browse by Identification the
    domains, authors, works, the description filter and its labels kept 11 to 13 px, and its result
    table kept 12 px under the results level too: a size in a stylesheet is the widget's whatever
    its font says (pinned in the next test). Their sizes are offsets from the program's now, and
    so are those of the helpers that draw the tab's widgets again (the transcription and library
    filter buttons at each state, the chips), which set 10 and 11 px at every change."""
    methods = _catalog_methods()
    for helper in ("create_catalog_browse_tab", "_catalog_update_avail_filter_btns",
                   "_catalog_update_library_filter_btn", "_catalog_render_text_chips",
                   "_catalog_update_chips", "_catalog_update_criteria_btn"):
        assert helper in methods, helper
    for name, source in methods.items():
        for size in ("font-size", "setPixelSize", "setPointSize"):
            assert size not in source, (name, size)
    for name in ("_catalog_render_text_chips", "_catalog_update_chips"):
        assert "setFixedHeight" not in methods[name], name     # the chips' height grows too
    tab = methods["create_catalog_browse_tab"]
    for name, offset in (("self._catalog_clear_all_btn", "0, height=26"),
                         ("self._catalog_pgp_filter_btn", "-0.75, height=26"),
                         ("self._catalog_editions_filter_btn", "-0.75, height=26"),
                         ("self._catalog_search_within_btn", "-0.75, height=26"),
                         ("self._catalog_parallels_within_btn", "-0.75, height=26"),
                         ("self._catalog_text_summary_label", "-0.75"),
                         ("self._catalog_criteria_btn", "-0.75"),
                         ("self._catalog_text_mode", "-0.75"),     # as wide as its longest mode
                         ("self._catalog_text_input", "-0.75"),
                         ("self._catalog_library_filter_btn", "-0.75, height=26"),
                         ("domain_label", "0.75"), ("author_label", "0.75"), ("work_label", "0.75"),
                         ("text_filter_label", "0.75"), ("avail_label", "0.75"),
                         ("lib_filter_label", "0.75")):
        assert f"theme.follow_text_size({name}, {offset})" in tab, name
    for fixed in ("_catalog_search_within_btn.setFixedHeight", "_catalog_parallels_within_btn.setFixedHeight",
                  "_catalog_text_mode.setFixedWidth", "_catalog_library_filter_btn.setFixedHeight",
                  "_catalog_clear_all_btn.setFixedHeight", "_catalog_pgp_filter_btn.setFixedHeight",
                  "_catalog_editions_filter_btn.setFixedHeight"):
        assert fixed not in tab, fixed           # the size grows with the text instead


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
    methods = _gui_methods("create_search_tab", "create_browse_tab", "_update_domain_filter_label",
                           "on_browse_enriched_loaded", "browse_load_all", "_browse_load_part",
                           "browse_render_page")
    for name in ("create_search_tab", "create_browse_tab", "_update_domain_filter_label"):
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
    assert "self.status_label = FittedLabel(" in search       # shortened where narrow, whole in its tooltip
    assert "browse_toolbar.fit_page_list(self.combo_browse_page)" in methods["browse_render_page"]   # its rows


def _shown_pt(widget):
    """The size the widget's text is drawn at: its font once its stylesheet is applied (a size in
    a stylesheet leaves the font in pixels, ``pointSizeF`` -1)."""
    widget.ensurePolished()
    return widget.font().pointSizeF()


def test_the_catalogues_filter_buttons_keep_the_text_size_at_every_state(monkeypatch):
    """At the largest text size the library button kept its size only until its first state: each
    state's stylesheet said 11 px again; the transcription buttons were 11 px from the start."""
    import shared.browse_map_utils as browse_map_utils
    from genizah_app import GenizahGUI
    monkeypatch.setattr(browse_map_utils, "library_codes_with_manuscripts",
                        lambda: frozenset({"CUL", "JTS", "BL"}))
    host = SimpleNamespace()
    names = ("_catalog_pgp_filter_btn", "_catalog_editions_filter_btn", "_catalog_library_filter_btn")
    for name in names:
        button = QPushButton()
        theme.follow_text_size(button, -0.75, height=26)       # as create_catalog_browse_tab gives them
        setattr(host, name, button)
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    want = theme.text_pt(-0.75)
    assert want > theme.text_pt(-0.75, 0)
    for pgp, editions, libraries, mode in (("all", "all", [], "hide"),
                                           ("has_pgp", "no_edition", ["CUL"], "show_only"),
                                           ("no_pgp", "has_edition", ["CUL", "BL"], "hide")):
        host._catalog_pgp_filter, host._catalog_editions_filter = pgp, editions
        host._catalog_library_filter, host._catalog_library_mode = libraries, mode
        GenizahGUI._catalog_update_avail_filter_btns(host)
        GenizahGUI._catalog_update_library_filter_btn(host)
        for name in names:
            button = getattr(host, name)
            assert _shown_pt(button) == want, (name, button.text(), button.styleSheet())
            assert button.height() == round(26 * want / theme.text_pt(-0.75, 0)), name


def test_the_catalogues_chips_follow_the_text_size(monkeypatch):
    """The chips above the results (a domain, words, a transcription filter, a feature) and the
    words' chips under the description filter: 11 and 10 px with fixed heights before."""
    import desktop.dialogs_filter as dialogs_filter
    from genizah_app import GenizahGUI
    from PyQt6.QtWidgets import QHBoxLayout
    monkeypatch.setattr(dialogs_filter, "criteria_chip_texts", lambda criteria: [("script", "Script: square")])
    top_holder, side_holder = QWidget(), QWidget()
    noop = lambda *args: None                                          # noqa: E731
    host = SimpleNamespace(
        _CATALOG_CHIP_CHARS=GenizahGUI._CATALOG_CHIP_CHARS,
        _catalog_chips_layout=QHBoxLayout(top_holder), _catalog_text_chips_layout=QHBoxLayout(side_holder),
        _catalog_current_domain="Liturgy", _catalog_current_author=None, _catalog_current_work=None,
        _catalog_text_all=["shalom"], _catalog_text_any=[], _catalog_text_not=["olam"],
        _catalog_pgp_filter="has_pgp", _catalog_editions_filter="all", _catalog_criteria={"script": ["sq"]},
        _catalog_library_filter=[], _catalog_clear_all_btn=QPushButton(),
        _catalog_remove_filter=noop, _catalog_remove_text_term=noop, _catalog_remove_criterion=noop)
    host._catalog_text_chips_layout.addStretch()
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    GenizahGUI._catalog_update_chips(host)
    GenizahGUI._catalog_render_text_chips(host)

    def chips(layout):
        return [layout.itemAt(i).widget() for i in range(layout.count()) if layout.itemAt(i).widget()]

    top, side = chips(host._catalog_chips_layout), chips(host._catalog_text_chips_layout)
    texts = [c.text() for c in top]                 # domain, two words, the PGP filter, a feature
    assert len(texts) == 5, texts
    assert all(word in text for word, text in zip(("Liturgy", "shalom", "olam", "", "square"), texts)), texts
    assert len(side) == 2
    for chip_list, offset, height in ((top, -0.75, 24), (side, -1.5, 20)):
        want = theme.text_pt(offset)
        for chip in chip_list:
            assert _shown_pt(chip) == want, (chip.text(), chip.styleSheet())
            assert chip.height() == round(height * want / theme.text_pt(offset, 0)), chip.text()


def _catalog_tab():
    """Browse by Identification as create_catalog_browse_tab builds it, on a window made without
    __init__ (no catalogue: its lists stay empty), shown 1200 x 700."""
    from genizah_app import GenizahGUI
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w.open_help_center = lambda anchor=None: None
    panel = w.create_catalog_browse_tab()
    panel.resize(1200, 700)
    panel.show()
    _turns()
    return w, panel


def _chips(holder):
    return [c for c in holder.findChildren(QPushButton) if c.isVisible()]


def test_the_description_filters_chips_wrap_within_the_column():
    """The words' chips sat in one row in a column at most 400 px wide that never scrolls sideways:
    four words at the largest text size did not fit, and each chip was squeezed, its word cut.
    They wrap onto more lines: whole, side by side while they fit, inside the column at its widest
    and its narrowest."""
    from PyQt6.QtCore import QPoint
    from PyQt6.QtWidgets import QScrollArea
    for level in (0, len(theme.TEXT_STEPS) - 1):
        theme.set_text_level(_APP, level)
        w, panel = _catalog_tab()
        w._catalog_text_all = ["liturgy", "prayers", "Sabbath", "morning"]
        w._catalog_render_text_chips()
        holder = column = w._catalog_text_chips_widget
        while not isinstance(column, QScrollArea):
            column = column.parentWidget()
        for width in (column.maximumWidth(), column.minimumWidth()):
            column.parentWidget().setSizes([width, panel.width() - width])     # the splitter
            _turns()
            chips = _chips(holder)
            assert [c.text().split()[1] for c in chips] == w._catalog_text_all   # in their order
            view = column.viewport()
            for chip in chips:
                left = chip.mapTo(view, QPoint(0, 0)).x()
                assert 0 <= left and left + chip.width() <= view.width(), (level, width, chip.text())
                assert chip.width() >= chip.sizeHint().width(), (level, width, chip.text())  # whole
                assert holder.rect().contains(chip.geometry()), (level, width, chip.text())
            line = chips[0].width()                     # a chip goes down only when it does not fit
            for before, chip in zip(chips, chips[1:]):
                if chip.y() == before.y():
                    line += 4 + chip.width()
                else:
                    assert line + 4 + chip.width() > holder.width(), (level, width, chip.text())
                    line = chip.width()
        panel.close()


def test_the_filters_chips_take_a_line_of_their_own_and_no_width():
    """The chips above the results sat in the row of Clear All, the hand-offs and the result count:
    a domain, five words and the two transcription filters made the tab 3,252 px wide at the
    largest text size, its least width without them 889. They are a line of their own that wraps,
    hidden while there are none: the tab is no wider with them than with a filter that has no chip
    (the library filter, which shows Clear All as they do)."""
    from PyQt6.QtCore import QPoint
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    holder = w._catalog_chips_widget
    assert not holder.isVisible()                                       # none yet
    w._catalog_library_filter = ["CUL"]
    w._catalog_update_chips()
    _turns()
    assert not holder.isVisible() and w._catalog_clear_all_btn.isVisible()
    least = panel.minimumSizeHint().width()
    w._catalog_current_domain = "Liturgy and poetry"
    w._catalog_text_all = ["liturgy", "prayers", "Sabbath", "morning"]
    w._catalog_text_not = ["weekday"]
    w._catalog_pgp_filter, w._catalog_editions_filter = "has_pgp", "no_edition"
    w._catalog_update_chips()
    _turns()
    assert holder.isVisible()
    assert panel.minimumSizeHint().width() == least
    panel.resize(least, 700)
    _turns()
    chips = _chips(holder)
    assert len(chips) == 8
    assert len({chip.y() for chip in chips}) > 1                        # wrapped
    for chip in chips:
        left = chip.mapTo(panel, QPoint(0, 0)).x()
        assert 0 <= left and left + chip.width() <= panel.width(), chip.text()
        assert chip.width() >= chip.sizeHint().width(), chip.text()
        assert holder.rect().contains(chip.geometry()), chip.text()
    panel.close()


def test_a_long_word_is_shortened_on_its_chip_and_whole_in_its_tooltip():
    """One chip is one line however it wraps: a long word is cut on its chip, in the column and
    above the results, and its tooltip has it whole; a short one has no tooltip."""
    w, panel = _catalog_tab()
    long_word = "\u05d5\u05d1\u05d4\u05e9\u05ea\u05d7\u05d5\u05d5\u05d9\u05d4" * 4      # 40 letters
    w._catalog_text_all = ["shalom", long_word]
    w._catalog_render_text_chips()
    w._catalog_update_chips()
    _turns()
    for holder in (w._catalog_text_chips_widget, w._catalog_chips_widget):
        short, cut = _chips(holder)
        assert "shalom" in short.text() and short.toolTip() == ""
        assert long_word not in cut.text() and long_word[:w._CATALOG_CHIP_CHARS] in cut.text()
        assert cut.toolTip() == long_word
    panel.close()


def _refresh_done(w, error=False):
    """The end of a refresh as a catalogue sends it (the chips, the summary, the count): none
    found, or the catalogue could not be listed."""
    w._catalog_on_async_refresh_done({"data": {"error": "x"} if error else {"results": [], "total": 0}})
    _turns()


def _inside(widget, panel):
    from PyQt6.QtCore import QPoint
    left = widget.mapTo(panel, QPoint(0, 0)).x()
    return 0 <= left and left + widget.width() <= panel.width()


_TEN_WORDS = ["morning prayers", "Sabbath prayers", "evening prayers", "prayer book", "daily prayers",
              "festival prayers", "Sabbath services", "morning service", "afternoon service",
              "evening service"]


def test_many_words_wrap_in_the_summary_and_the_tab_keeps_its_width():
    """The sentence under the hand-offs ("at least one of ...") was one line: ten words made the
    tab 1,334 px wide at the largest text size (Windows, Segoe UI), the chips wrapped above it.
    It wraps: the tab is no wider with the ten words, and at its least width the sentence is
    inside it, on more than one line."""
    from PyQt6.QtCore import Qt
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    w._catalog_library_filter = ["CUL"]                     # Clear All, as the words show it
    _refresh_done(w)
    least = panel.minimumSizeHint().width()
    w._catalog_text_any = list(_TEN_WORDS)
    _refresh_done(w)
    label = w._catalog_text_summary_label
    assert label.isVisible() and all(f'"{word}"' in label.text() for word in _TEN_WORDS)
    assert label.textFormat() == Qt.TextFormat.PlainText               # the words as typed
    assert panel.minimumSizeHint().width() == least
    panel.resize(least, 700)
    _turns()
    assert _inside(label, panel)
    assert label.height() > 1.5 * label.fontMetrics().height()          # wrapped
    panel.close()


def test_a_long_word_is_cut_in_the_summary_as_on_its_chip():
    """A word is one line however the sentence wraps: one longer than a chip's is cut there as on
    its chip, and the tooltip has the sentence whole; a sentence with nothing cut has none."""
    w, panel = _catalog_tab()
    long_word = "\u05d5\u05d1\u05d4\u05e9\u05ea\u05d7\u05d5\u05d5\u05d9\u05d4" * 4      # 40 letters
    w._catalog_text_all = ["shalom", f"in {long_word}"]
    w._catalog_update_text_summary()
    label = w._catalog_text_summary_label
    assert "shalom" in label.text() and f'"in {long_word[:w._CATALOG_CHIP_CHARS]}' in label.text()
    assert long_word not in label.text() and long_word in label.toolTip()
    w._catalog_text_all = ["shalom", "in prayers"]
    w._catalog_update_text_summary()
    assert '"in prayers"' in label.text() and label.toolTip() == ""
    panel.close()


def test_a_chip_wider_than_its_column_shortens_its_word_never_its_mark():
    """A word's chip, cut to its first 24 letters, was still wider than the column at its least
    width at the largest text size (a NOT chip, 284 px beside 280), and the chips' line wraps only
    between chips: the mark that removes it could be cut. A chip is no wider than its line, its
    word shortened with an ellipsis and whole in its tooltip, the mark whole; the column is no
    wider with it."""
    from PyQt6.QtWidgets import QScrollArea
    from desktop.widgets import ElidingChip
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    holder = column = w._catalog_text_chips_widget
    while not isinstance(column, QScrollArea):
        column = column.parentWidget()
    column.parentWidget().setSizes([column.minimumWidth(), panel.width() - column.minimumWidth()])
    _turns()
    before = column.widget().minimumSizeHint().width()
    wide = "W" * 30                     # its first 24 letters are wider than the column in any font
    w._catalog_text_not = ["COMMENTARY ON COMMANDMENTS", wide]
    w._catalog_render_text_chips()
    _turns()
    assert column.widget().minimumSizeHint().width() == before
    chips = _chips(holder)
    assert len(chips) == 2
    for chip in chips:
        assert holder.rect().contains(chip.geometry()), chip.text()
    cut = chips[1]
    assert cut.width() < cut.sizeHint().width()
    assert cut.shown_label().startswith("NOT: W") and cut.shown_label().endswith("\u2026")
    assert cut.toolTip() == wide
    metrics = cut.fontMetrics()
    padding = cut.sizeHint().width() - metrics.horizontalAdvance(cut.text())
    assert padding + metrics.horizontalAdvance(cut.shown_label() + ElidingChip.MARK) <= cut.width()
    twin = QPushButton(cut.shown_label() + ElidingChip.MARK, holder)   # what it paints: the same
    twin.setStyleSheet(cut.styleSheet())
    twin.setFont(cut.font())
    twin.setGeometry(cut.geometry())
    assert twin.grab().toImage() == cut.grab().toImage()
    panel.close()


def test_a_chip_above_the_results_is_no_wider_than_the_tab():
    """A domain's chip has no cut of its own, nor has a feature's: a long one held the tab at its
    width. It is no wider than the tab, its label shortened and whole in its tooltip."""
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    w._catalog_library_filter = ["CUL"]                     # Clear All, as a chip shows it
    w._catalog_update_chips()
    _turns()
    least = panel.minimumSizeHint().width()
    w._catalog_current_domain = "W" * 120
    w._catalog_update_chips()
    _turns()
    assert panel.minimumSizeHint().width() == least
    panel.resize(least, 700)
    _turns()
    holder = w._catalog_chips_widget
    (chip,) = _chips(holder)
    assert holder.rect().contains(chip.geometry()) and _inside(chip, panel)
    assert chip.shown_label().endswith("\u2026") and chip.toolTip().endswith("W" * 120)
    panel.close()


def test_the_catalogues_error_wraps_and_holds_the_tab_no_wider():
    """"The catalog could not be listed. Try again in a moment." sat on one line beside Clear All
    and the hand-offs, the tab as wide as all of them. It wraps: the tab grows by less than half
    the sentence, and the sentence is inside it."""
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
    w, panel = _catalog_tab()
    w._catalog_library_filter = ["CUL"]
    _refresh_done(w)
    least = panel.minimumSizeHint().width()
    _refresh_done(w, error=True)
    label = w._catalog_count_label
    assert label.text() and w._catalog_clear_all_btn.isVisible()
    assert panel.minimumSizeHint().width() - least < label.fontMetrics().horizontalAdvance(label.text()) / 2
    panel.resize(panel.minimumSizeHint().width(), 700)
    _turns()
    assert _inside(label, panel)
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


def _laid_out_wrong(panel, column):
    """Every visible widget of the tab outside it, or given less room than it needs. Across, the
    widgets in a scroll area that never scrolls sideways (the sidebar, the chips above the results)
    against its viewport, the rest against the tab; down, the widgets in such a scroll area against
    what it scrolls through, which must all be reachable, the rest against the tab. A list's or a
    table's own insides scroll both ways, so they are not looked into. *column* is the sidebar:
    it must be one such scroll area."""
    from PyQt6.QtCore import QPoint, Qt
    from PyQt6.QtWidgets import QAbstractScrollArea, QScrollArea
    wrong, seen = [], []
    assert column.horizontalScrollBarPolicy() == Qt.ScrollBarPolicy.ScrollBarAlwaysOff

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
            elif not isinstance(child, QAbstractScrollArea):
                walk(child, across, down)

    walk(panel, panel, panel)
    return wrong, seen


@pytest.mark.parametrize("lang", ["en", "he"])
def test_every_widget_of_the_tab_lies_within_its_column_at_the_largest_text(monkeypatch, lang):
    """Each round of review found the next widget of Browse by Identification wider than its column
    at the next extreme: four words' chips, ten words' sentence, a long NOT word, the catalogue's
    error, and at a 15 pt system font "Filter Scholarly Transcriptions" (299 px in a column of 280
    that never scrolls sideways). Pinned here once for all of them: at the largest base a Windows
    user can give the program and the largest level, in English and in Hebrew, with every text a
    user drives long (long words, many words, a long domain, author, work and features, each
    filter's states, the library filter, the error), every visible widget of the sidebar lies in
    the column at its least width and every other in the tab at its least width, and down in the
    tab, 700 px high, or in a scroll area that reaches it (the chips above the results, 15 lines of
    them 1,001 px high at that size, show three lines and scroll), none given less room than it
    needs (what does not fit is shortened with an ellipsis or wraps), and none of it
    makes the tab wider than its two columns, nor wider than with short values. Nor does any widget
    need more room for the long values than for the same values cut to two letters a word."""
    import genizah_app
    import genizah_core
    import desktop.dialogs_filter as dialogs_filter
    import shared.browse_map_utils as browse_map_utils
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QScrollArea
    from desktop.widgets import ElidingButton, FittedLabel
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    monkeypatch.setattr(genizah_app, "CURRENT_LANG", lang)
    monkeypatch.setattr(browse_map_utils, "library_codes_with_manuscripts",
                        lambda: frozenset({"CUL", "JTS", "BL", "RNL", "Oxford", "AIU"}))
    values = {"of": None}                                   # long, or each word cut to two letters
    monkeypatch.setattr(dialogs_filter, "criteria_chip_texts", lambda criteria: [
        (k, values["of"](f"{k}: twelfth to thirteenth century square script")) for k in criteria])
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT)
    w, panel = _catalog_tab()
    if lang == "he":
        panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    column = w._catalog_text_chips_widget
    while not isinstance(column, QScrollArea):
        column = column.parentWidget()
    splitter = column.parentWidget()
    w._catalog_library_filter = ["CUL"]                     # short values: Clear All and a count
    w._catalog_update_library_filter_btn()
    _refresh_done(w)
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
        w._catalog_criteria = {"script": ["square"], "period": ["12"], "material": ["paper"]}
        w._catalog_update_criteria_btn()
        w._catalog_render_text_chips()

    for pgp, editions, libraries, mode in (("all", "all", ["CUL", "JTS"], "show_only"),
                                           ("has_pgp", "has_edition", ["CUL", "JTS", "BL"], "hide"),
                                           ("no_pgp", "no_edition", ["CUL"], "show_only")):
        needs = []
        for cut in (True, False):
            fill(cut)
            w._catalog_pgp_filter, w._catalog_editions_filter = pgp, editions
            w._catalog_library_filter, w._catalog_library_mode = libraries, mode
            w._catalog_update_avail_filter_btns()
            w._catalog_update_library_filter_btn()
            _refresh_done(w, error=True)
            _flushed()
            least = panel.minimumSizeHint().width()
            margins = panel.layout().contentsMargins()
            assert least == short, (pgp, cut, least, short)
            assert least == splitter.minimumSizeHint().width() + margins.left() + margins.right(), pgp
            panel.resize(least, 700)
            _flushed()
            splitter.setSizes([column.minimumWidth(), least])
            _flushed()
            assert column.width() == column.minimumWidth()
            wrong, seen = _laid_out_wrong(panel, column)
            assert not wrong, (lang, pgp, cut, wrong)
            needs.append([(type(c).__name__, c.minimumSizeHint().width(), c) for c in seen])
        cut_needs, long_needs = needs
        assert [n[0] for n in cut_needs] == [n[0] for n in long_needs], pgp     # the same widgets
        grew = [(name, getattr(c, "text", str)(), was, now)
                for (name, was, _), (_, now, c) in zip(cut_needs, long_needs) if now > was]
        assert not grew, (lang, pgp, grew)
        must = {w._catalog_pgp_filter_btn, w._catalog_editions_filter_btn, w._catalog_library_filter_btn,
                w._catalog_criteria_btn, w._catalog_text_mode, w._catalog_text_input, w._catalog_clear_all_btn,
                w._catalog_search_within_btn, w._catalog_parallels_within_btn, w._catalog_text_summary_label,
                w._catalog_count_label}
        assert must <= set(seen), [m.objectName() or type(m).__name__ for m in must - set(seen)]
        assert len(_chips(w._catalog_text_chips_widget)) == 14 and len(_chips(w._catalog_chips_widget)) >= 17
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


def test_the_corner_text_buttons_and_reset_are_as_wide_as_their_labels():
    from desktop.widgets import LabelWideButton
    from desktop.widgets.side_nav import LinkedButton
    assert issubclass(LinkedButton, LabelWideButton)            # Login and the language switch
    viewers = (Path(__file__).resolve().parent.parent / "desktop" / "viewers.py").read_text(encoding="utf-8")
    assert "btn_rot_reset = LabelWideButton(" in viewers
    assert "btn_rot_reset.setMaximumWidth" not in viewers


def test_the_tab_names_come_before_the_corners_extras():
    """At the largest level the corner cluster's share of the window left Search as "S..." in a
    window 1280 px wide: the cap is now what the tab names leave, never below the cluster's
    least width, never above the share."""
    from genizah_app import GenizahGUI
    from PyQt6.QtWidgets import QTabWidget
    from desktop.widgets.overflow_row import OverflowRow

    class _Win(QWidget):
        _CORNER_WIDTH_SHARE = GenizahGUI._CORNER_WIDTH_SHARE
        _fit_corner_row = GenizahGUI._fit_corner_row

    win = _Win()
    win.tabs = QTabWidget(win)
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
        from PyQt6.QtWidgets import QHBoxLayout, QTabWidget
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
    from desktop.search_row1 import keep_mode_list_in_place
    host = QWidget()
    row = QHBoxLayout(host)
    query, modes = QLineEdit(), QComboBox()
    modes.addItems(["Exact", "Advanced (&) \u00b7 Regex", "Title"])
    row.addWidget(query)
    row.addWidget(modes)
    keep_mode_list_in_place(row, modes, query, [])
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
