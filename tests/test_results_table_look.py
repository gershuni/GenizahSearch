# -*- coding: utf-8 -*-
"""The Search tab's results table, as a reader sees it (desktop/result_table.py).

* the hits on a yellow ground under dark text, not red and bold;
* a selected row a tint under the window's own text colour, not the style's solid highlight,
  with the focus or without it, light or dark;
* the snippet in whole words, an ellipsis where text is hidden or the page goes on;
* the columns as wide as their header and rows ask, within the window, the snippet keeping its
  share; no fixed pixel widths.

The tables here are built with the app's own header, fitter and ``result_table.install``; the
last tests pin that ``create_search_tab`` builds the real one the same way.

GUI lane: run with ``python scripts/run_gui_tests.py`` (one file per process).
"""
from __future__ import annotations

import ast
import os
import re
import types
from pathlib import Path

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtGui import QColor, QFont, QImage, QPalette  # noqa: E402
from PyQt6.QtWidgets import (QApplication, QHeaderView, QStyleOptionViewItem,  # noqa: E402
                             QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget)

from desktop import result_table, theme  # noqa: E402
from desktop.column_chooser import ColumnFitter  # noqa: E402
from desktop.result_table import ResultSnippet, RowTintDelegate, SnippetEnds  # noqa: E402
from desktop.ui_widgets import CheckBoxHeader  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_ROOT = Path(__file__).resolve().parents[1]


def _dark_palette():
    return QPalette(QColor("#3a3a3a"), QColor("#202124"))


def _settle():
    for _ in range(4):
        QApplication.processEvents()


def _render(widget):
    img = QImage(widget.size(), QImage.Format.Format_ARGB32)
    img.fill(Qt.GlobalColor.white)
    widget.render(img)
    return img


def _near(colour, wanted, tolerance=6):
    wanted = QColor(wanted)
    return max(abs(colour.red() - wanted.red()), abs(colour.green() - wanted.green()),
               abs(colour.blue() - wanted.blue())) <= tolerance


# =========================================================================
# The hits: a yellow ground under dark text
# =========================================================================

def test_the_hit_is_on_the_hit_ground_under_dark_text_not_red():
    html = result_table.snippet_html("before *the hit* after", theme.LIGHT)
    assert f"background-color:{theme.LIGHT.hit_bg}" in html
    assert f"color:{theme.LIGHT.hit_text}" in html
    assert "#ff0000" not in html.lower() and "color:red" not in html.lower()
    assert theme.LIGHT.hit_bg == "#fde68a", "the design review's yellow"


def test_in_a_dark_window_the_hit_is_on_the_dark_ground():
    html = result_table.snippet_html("before *the hit* after", theme.DARK)
    assert f"background-color:{theme.DARK.hit_bg}" in html
    assert theme.LIGHT.hit_bg not in html


def test_the_snippet_text_is_text_and_the_line_breaks_are_grey():
    html = result_table.snippet_html("<b>x</b> \u2016 *y*", theme.LIGHT)
    assert "<b>" not in html and "&lt;b&gt;" in html
    assert f'color:{theme.LINE_BREAK_MARK}; font-weight:bold;">\u2016' in html


def test_the_cell_paints_the_hit_ground_and_no_red():
    cell = ResultSnippet("אבג *שלום* דהו")
    # Aliased text: with subpixel antialiasing (Linux, most desktops) the fringes of black
    # letters are pure red or blue pixels (tests/test_match_centred_cells.py says the same).
    aliased = QFont(cell.font())
    aliased.setStyleStrategy(QFont.StyleStrategy.NoAntialias)
    cell.setFont(aliased)
    cell.resize(400, 30)
    cell.show()
    _settle()
    img = _render(cell)
    pixels = [img.pixelColor(x, y) for x in range(img.width()) for y in range(img.height())]
    ground = theme.shades(theme.is_dark(cell.palette())).hit_bg
    assert any(_near(c, ground) for c in pixels), "no pixel on the hit's ground"
    assert not any(c.red() > 150 and c.green() < 80 and c.blue() < 80 for c in pixels)


def test_the_cell_follows_a_switch_to_dark_and_back():
    cell = ResultSnippet("אבג *שלום* דהו")
    light = QPalette(cell.palette())
    if theme.is_dark(light):
        light = QPalette(QColor("#e0e0e0"), QColor("#f5f5f5"))
        cell.setPalette(light)
    assert theme.LIGHT.hit_bg in cell.text()
    cell.setPalette(_dark_palette())
    assert theme.DARK.hit_bg in cell.text() and theme.LIGHT.hit_bg not in cell.text()
    cell.setPalette(light)
    assert theme.LIGHT.hit_bg in cell.text()


# =========================================================================
# The selected row: a tint, under the window's own text colour
# =========================================================================

def _tinted_table(palette=None):
    table = QTableWidget(3, 2)
    if palette is not None:
        table.setPalette(palette)
    table.setItemDelegate(RowTintDelegate(table))
    for r in range(3):
        for c in range(2):
            table.setItem(r, c, QTableWidgetItem("ab"))
    table.setColumnWidth(0, 200)
    table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
    table.resize(500, 200)
    return table


def _option(table, row):
    option = QStyleOptionViewItem()
    option.palette = QPalette(table.palette())
    table.itemDelegate().initStyleOption(option, table.model().index(row, 0))
    return option


@pytest.mark.parametrize("dark", [False, True])
def test_a_selected_row_is_the_tint_under_the_text_colour_with_or_without_the_focus(dark):
    table = _tinted_table(_dark_palette() if dark else None)
    dark = theme.is_dark(table.palette())
    tint = QColor(theme.shades(dark).row_selected)
    text = table.palette().color(QPalette.ColorGroup.Active, QPalette.ColorRole.Text)
    option = _option(table, 0)
    for group in (QPalette.ColorGroup.Active, QPalette.ColorGroup.Inactive):
        assert option.palette.color(group, QPalette.ColorRole.Highlight) == tint, group
        assert option.palette.color(group, QPalette.ColorRole.HighlightedText) == text, group


def test_a_selected_row_is_painted_in_the_tint():
    table = _tinted_table()
    table.show()
    table.selectRow(1)
    _settle()
    img = _render(table.viewport())
    x = 150                                              # column 0, past its two letters
    y_selected = table.rowViewportPosition(1) + table.rowHeight(1) // 2
    y_plain = table.rowViewportPosition(2) + table.rowHeight(2) // 2
    tint = theme.shades(theme.is_dark(table.palette())).row_selected
    assert _near(img.pixelColor(x, y_selected), tint)
    assert not _near(img.pixelColor(x, y_plain), tint)


# =========================================================================
# The snippet: whole words and an ellipsis
# =========================================================================

def test_snippet_ends_reads_where_the_snippet_stands_in_its_page():
    page = "שלום עולם ומלואו כולו"
    ends = result_table.snippet_ends("לום *עולם* ומלו", page)
    assert ends == SnippetEnds(before=True, after=True, first_partial=True, last_partial=True)
    whole = result_table.snippet_ends("*שלום* עולם", page)
    assert whole == SnippetEnds(before=False, after=True, first_partial=False, last_partial=False)


def test_snippet_ends_undoes_the_engines_line_breaks_and_asterisks():
    assert result_table.snippet_ends("ב \u2016 *ג*", "א ב\nג ד").before
    assert result_table.snippet_ends("א ב *ג*", "א*ב ג") == SnippetEnds()
    assert result_table.snippet_ends("ב *ג*", "א*ב ג").before


def test_snippet_ends_knows_nothing_of_a_snippet_not_in_its_page():
    assert result_table.snippet_ends("*x*", "something else") == SnippetEnds()
    assert result_table.snippet_ends("*x*", None) == SnippetEnds()


_WORDS = "אלף בית גימל דלת הא וו זין חית טית יוד כף למד מם נון סמך עין פא צדי קוף ריש שין תו"


def _elided(marked, width, ends=None):
    cell = ResultSnippet(marked, ends=ends)
    cell.resize(width, 30)
    cell.show()
    _settle()
    _render(cell)                       # the cell places its text at its first paint
    return cell


def _shown_words(cell):
    """The words, and the left and right edges of what the cell shows, in the text's coordinates."""
    _width, _centre, words, _marks = cell._measure()
    shown = cell._clip.mask().boundingRect()
    x = cell.label().x()
    left, right = shown.left() - x + 1, shown.right() - x
    return words, left, right


def test_a_word_the_cells_edge_would_cut_is_hidden_and_an_ellipsis_stands_there():
    cell = _elided(_WORDS[:40] + " *שלום* " + _WORDS[40:], 260)
    assert not cell._clip.mask().isEmpty(), "nothing hidden in a snippet wider than its cell"
    words, left, right = _shown_words(cell)
    starts = [round(w[0]) for w in words]
    ends = [round(w[1]) for w in words]
    assert any(abs(left - s) <= 1 for s in starts), "the shown text starts inside a word"
    assert any(abs(right - e) <= 1 for e in ends), "the shown text ends inside a word"
    assert len(cell.ellipses()) == 2, "an ellipsis on each side where text is hidden"
    for x, w in cell.ellipses():
        assert 0 <= x and x + w <= cell.width()


def test_a_word_the_engine_cut_is_hidden_even_when_the_snippet_fits():
    ends = SnippetEnds(before=True, after=True, first_partial=True, last_partial=False)
    cell = _elided("לום *עולם* ומלואו", 600, ends)
    words, left, right = _shown_words(cell)
    first = words[0]                    # the snippet's first word: on the right in Hebrew
    assert left > first[1] - 1 or right < first[0] + 1, "the cut first word is shown"
    assert len(cell.ellipses()) == 2, "the page goes on on both sides"


def test_a_whole_snippet_of_a_whole_page_has_no_ellipsis():
    cell = _elided("אבג *שלום* דהו", 600, SnippetEnds())
    assert cell._clip.mask().isEmpty()
    assert cell.ellipses() == []


def test_the_hit_is_never_hidden_by_the_whole_word_rule():
    """A hit glued to its neighbours (a lacuna's bracket) at the cell's edge is shown as far
    as the cell goes, not hidden as a word the edge cuts."""
    marked = "*[שלום]*" + _WORDS[:60]
    cell = _elided(marked, 200)
    img = _render(cell)
    ground = theme.shades(theme.is_dark(cell.palette())).hit_bg
    assert any(_near(img.pixelColor(x, 15), ground) for x in range(cell.width()))


def test_the_words_between_two_hits_are_not_hits():
    """Two hits farther apart than the cell (a refinement's earlier term marked beside the
    query's): the cell centres between them, and the plain words at its edges are hidden whole
    like any others, with an ellipsis on each side."""
    cell = _elided("*שלום* " + _WORDS + " " + _WORDS + " *עולם*", 220)
    assert not cell._clip.mask().isEmpty(), "nothing hidden in a snippet wider than its cell"
    words, left, right = _shown_words(cell)
    assert any(abs(left - round(w[0])) <= 1 for w in words), "the shown text starts inside a word"
    assert any(abs(right - round(w[1])) <= 1 for w in words), "the shown text ends inside a word"
    assert len(cell.ellipses()) == 2, "an ellipsis on each side where text is hidden"


# =========================================================================
# The widths: from the contents and the window
# =========================================================================

_LABELS = ["", "", "System ID", "Library", "Shelfmark", "Img", "Title", "Snippet", "Src",
           "PGP", "Domain", "Printed", "Edition"]
_ROW = {2: "990051361990205776", 3: "CUL", 4: "Ms. T-S AS 105.141", 5: "11",
        6: "Piyyut for the Sabbath, with a commentary", 8: "V0.8", 10: "Liturgy"}


def _results_window(width, rows=12):
    """The Search tab's table as ``create_search_tab`` builds it: its header, its modes, its
    fitter and ``result_table.install``."""
    w = QWidget()
    for name, col in dict(COL_CHECKBOX=0, COL_ACTIONS=1, COL_SYS_ID=2, COL_LIBRARY=3,
                          COL_SHELF=4, COL_IMG=5, COL_TITLE=6, COL_SNIPPET=7, COL_SRC=8,
                          COL_PGP=9, COL_DOMAIN=10, COL_PRINTED=11,
                          COL_TRANSCRIPTION=12).items():
        setattr(w, name, col)
    table = QTableWidget(0, 13)
    table.setHorizontalHeaderLabels(_LABELS)
    header = CheckBoxHeader(table, non_sortable_cols=[0, 1, 5],
                            filter_columns=[1, 4, 3, 6, 7, 10, 11],
                            filter_callback=lambda *a: None, star_columns=[1],
                            star_callback=lambda *a: None, desc_first_cols=[9, 11, 12])
    table.setHorizontalHeader(header)
    header.setSectionResizeMode(7, QHeaderView.ResizeMode.Interactive)
    for col in (0, 1, 9, 11, 12):
        header.setSectionResizeMode(col, QHeaderView.ResizeMode.Fixed)
    w.results_table = table
    w.results_columns = types.SimpleNamespace(
        fitter=ColumnFitter(table, header, [7], flex_share=result_table.SNIPPET_SHARE))
    result_table.install(w)
    layout = QVBoxLayout(w)
    layout.setContentsMargins(0, 0, 0, 0)
    layout.addWidget(table)
    for r in range(rows):
        table.insertRow(r)
        for col, text in _ROW.items():
            table.setItem(r, col, QTableWidgetItem(text))
        table.setCellWidget(r, 7, ResultSnippet(_WORDS + " *שלום* " + _WORDS))
    w.resize(width, 600)
    w.show()
    _settle()
    result_table.fit_columns(w)
    _settle()
    return w


def _widths(w):
    table = w.results_table
    return {c: table.columnWidth(c) for c in range(13) if not table.isColumnHidden(c)}


@pytest.mark.parametrize("width", [1280, 1920])
def test_the_columns_fit_the_window_and_no_header_is_cut(width):
    w = _results_window(width)
    table, header = w.results_table, w.results_table.horizontalHeader()
    vw = table.viewport().width()
    widths = _widths(w)
    assert sum(widths.values()) <= vw, "the table scrolls sideways"
    for c, got in widths.items():
        assert got >= header.sectionSizeHint(c) - 1, f"column {c}'s header is cut"
    if widths[7] < int(vw * result_table.SNIPPET_SHARE) - 1:     # only to keep a header whole
        for c, share in result_table.column_shares(w).items():
            if share is not None:
                assert widths[c] <= max(48, header.sectionSizeHint(c)) + 1, \
                    f"column {c} kept width the snippet's share needed"


@pytest.mark.parametrize("width", [1280, 1920])
def test_the_shelfmark_gives_way_last(width):
    """Too narrow a window for every column's contents: the shelfmark keeps its own while any
    other column of the table can still give way to its header's width."""
    w = _results_window(width)
    table, header = w.results_table, w.results_table.horizontalHeader()
    vw = table.viewport().width()
    if table.columnWidth(4) >= min(table.sizeHintForColumn(4), int(vw * 0.16)):
        return
    for c, share in result_table.column_shares(w).items():
        if share is not None and c != 4:
            assert table.columnWidth(c) <= max(48, header.sectionSizeHint(c)) + 1, \
                f"column {c} kept width the shelfmark needed"


def test_the_actions_column_is_not_taken_for_one_sized_by_hand():
    w = _results_window(1280)
    assert w.COL_ACTIONS not in w.results_columns.fitter.by_hand
    assert w.results_table.columnWidth(w.COL_ACTIONS) == result_table.actions_width()


def test_in_a_wider_window_the_columns_take_their_contents_and_the_snippet_the_rest():
    narrow, wide = _results_window(1280), _results_window(1920)
    table = wide.results_table
    vw = table.viewport().width()
    for c, share in result_table.column_shares(wide).items():
        if share is None:
            continue
        want = min(max(table.horizontalHeader().sectionSizeHint(c), table.sizeHintForColumn(c)),
                   max(48, int(vw * share)))
        assert table.columnWidth(c) >= want - 1, f"column {c} below its contents"
    assert _widths(wide)[7] > _widths(narrow)[7]


def test_in_a_wide_window_a_long_title_gives_its_room_to_the_snippet():
    """The snippet's room comes before the title's: a title longer than 8 % of the table ends
    with an ellipsis, and the snippet takes what it leaves (in the real program at 1920 px, a
    title of about 150 px and a snippet of about 780)."""
    w = _results_window(1920)
    table, header = w.results_table, w.results_table.horizontalHeader()
    vw = table.viewport().width()
    assert result_table.column_shares(w)[w.COL_TITLE] <= 0.08
    assert table.sizeHintForColumn(6) > int(vw * 0.08), "the title is not long enough to test"
    assert table.columnWidth(6) <= max(48, header.sectionSizeHint(6), int(vw * 0.08)) + 1
    assert table.textElideMode() == Qt.TextElideMode.ElideRight
    assert _widths(w)[7] > table.columnWidth(6) * 3


def test_no_column_has_its_old_fixed_width():
    """The table sized the columns in pixels (sys_id 135, shelfmark 175, snippet 600...);
    now they follow their contents: a column with less text in it is narrower."""
    w = _results_window(1920)
    table = w.results_table
    before = table.columnWidth(4)
    for r in range(table.rowCount()):
        table.item(r, 4).setText("ENA 1")
    result_table.fit_columns(w)
    _settle()
    assert table.columnWidth(4) < before


def test_a_column_sized_by_hand_keeps_its_width():
    w = _results_window(1920)
    table = w.results_table
    table.horizontalHeader().resizeSection(4, 260)
    _settle()
    result_table.fit_columns(w)
    _settle()
    assert table.columnWidth(4) == 260


def test_a_larger_text_size_measures_the_columns_again():
    w = _results_window(1920)
    table, header = w.results_table, w.results_table.horizontalHeader()
    font = QFont(table.font())
    font.setPointSizeF(font.pointSizeF() * 1.25)
    table.setFont(font)
    _settle()
    for c, got in _widths(w).items():
        assert got >= header.sectionSizeHint(c) - 1, f"column {c}'s header is cut at the larger size"


def test_the_header_hint_holds_the_label_and_its_icons():
    table = QTableWidget(0, 3)
    table.setHorizontalHeaderLabels(["", "Title", "Img"])
    header = CheckBoxHeader(table, filter_columns=[1], filter_callback=lambda *a: None)
    table.setHorizontalHeader(header)
    label = header.fontMetrics().horizontalAdvance("Title")
    icons = CheckBoxHeader.ICON_PADDING + CheckBoxHeader.ICON_SIZE + CheckBoxHeader.ICON_SPACING
    assert header.sectionSizeHint(1) >= label + icons
    assert header.sectionSizeHint(1) - header.sectionSizeHint(2) >= icons - 8
    assert header.sectionSizeHint(0) == CheckBoxHeader.CHECKBOX_SIZE + 2 * CheckBoxHeader.CHECKBOX_PADDING


# =========================================================================
# The real table is built this way
# =========================================================================

def _create_search_tab_source():
    tree = ast.parse((_ROOT / "genizah_app.py").read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "create_search_tab":
            return ast.get_source_segment((_ROOT / "genizah_app.py").read_text(encoding="utf-8"),
                                          node)
    raise AssertionError("create_search_tab not found")


def test_create_search_tab_builds_the_table_with_result_table():
    src = _create_search_tab_source()
    assert "result_table.install(self)" in src
    assert "flex_share=result_table.SNIPPET_SHARE" in src
    assert not re.search(r"results_table\.setColumnWidth\(", src), "a fixed pixel width is back"
    assert not re.search(r"results_table\.horizontalHeader\(\)\.resizeSection\(", src)


def test_the_snippet_cells_are_result_snippets_and_the_filter_reads_the_raw_snippet():
    src = (_ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert "result_table.ResultSnippet(" in src
    assert "render_asterisks_to_html" not in src
    assert re.search(r"lbl\.setProperty\(\s*['\"]filter_text['\"]", src), \
        "Copy Result and the filter read the result's own snippet"
