"""The Search tab's results table: how a row reads.

* **The hits** are on a yellow ground under dark text (``theme.Shades.hit_bg`` / ``hit_text``,
  the website's ``.highlight-match``), not red and bold: red on the solid blue of a selected row
  could not be read. The hit carries its own ground and text, so it reads the same on any row.
* **A selected row** is a tint of the window's background under the window's own text colour
  (``theme.Shades.row_selected``), not the style's solid highlight, with or without the focus
  (``RowTintDelegate``).
* **The snippet** shows whole words: a word the cell's edge would cut is hidden, and so is the
  first or last word the engine cut (it cuts at 60 characters, not at a word), and an ellipsis
  stands where text is hidden or where the page goes on (``ResultSnippet``,
  ``ui_widgets.MatchCentredSnippet``'s *elide*).
* **The columns** are as wide as their header and their rows ask, each at most a share of the
  table's width, and the snippet keeps at least ``SNIPPET_SHARE`` of it while every header is
  whole (``column_chooser.ColumnFitter``); there are no fixed pixel widths.

All of it is display only. The filter, "Copy Result" and the exports read the result's own
snippet (the ``filter_text`` property, the result dict), never the cell's markup.

The cells and the tint follow a switch between light and dark while the program is open.
"""
from __future__ import annotations

import html
import re

from PyQt6.QtCore import QEvent, Qt
from PyQt6.QtGui import QColor, QPalette
from PyQt6.QtWidgets import QApplication, QStyledItemDelegate

from desktop import theme
from desktop.ui_widgets import MatchCentredSnippet, SnippetEnds

#: The least share of the table's width the snippet keeps; the other columns give way to it,
#: down to their headers' widths.
SNIPPET_SHARE = 0.25

#: The row-action buttons (list star, view, browse): one size, three to a cell.
ACTION_BUTTON_SIZE = (28, 24)
ACTION_BUTTONS = 3

#: The engine's line-break mark in a table snippet (``SearchEngine.highlight``).
_LINE_BREAK = " \u2016 "
_MARK_RE = re.compile(r"\*(.*?)\*")


def snippet_html(marked: str, tones: theme.Shades | None = None) -> str:
    """The snippet cell's markup: *marked* (hits between ``*``) escaped, the hits on the hit
    ground, the line breaks in grey, as one centred right-to-left paragraph."""
    if not marked:
        return ""
    tones = tones or theme.LIGHT
    text = html.escape(marked).replace(
        "\u2016", f'<span style="color:{theme.LINE_BREAK_MARK}; font-weight:bold;">\u2016</span>')
    text = _MARK_RE.sub(
        lambda m: (f'<span style="background-color:{tones.hit_bg}; color:{tones.hit_text}; '
                   f'font-weight:{theme.STRONG_WEIGHT};">{m.group(1)}</span>'), text)
    return f"<p dir='rtl' align='center'>{text}</p>"


def snippet_ends(snippet: str, full_text: str | None) -> SnippetEnds:
    """Where *snippet* stands in *full_text*, its page: whether the page goes on before and after
    it, and whether its first and last words are cut. Nothing known (no page, or the snippet not
    found in it) is all False."""
    if not snippet or not full_text:
        return SnippetEnds()
    # The engine wrote each line break as " ‖ ", put "*" around the hit and turned the page's own
    # asterisks into spaces (SearchEngine.highlight); undo the first two, match the third.
    plain = snippet.replace(_LINE_BREAK, "\n").replace("*", "")
    page = full_text.replace("*", " ")
    start = page.find(plain)
    if not plain or start < 0:
        return SnippetEnds()
    end = start + len(plain)
    before = bool(page[:start].strip())
    after = bool(page[end:].strip())
    return SnippetEnds(
        before=before, after=after,
        first_partial=before and not page[start - 1].isspace() and not plain[0].isspace(),
        last_partial=after and not page[end].isspace() and not plain[-1].isspace())


class ResultSnippet(MatchCentredSnippet):
    """The Snippet cell of the results table: the hits centred and marked, whole words with an
    ellipsis, in the window's light or dark look (built again when that switches).

    *marked* is the snippet with its hits between ``*``; *ends* a ``SnippetEnds`` or a callable
    that gives one (``snippet_ends``), read at the cell's first paint."""

    def __init__(self, marked: str, ends=None, parent=None):
        self._marked = marked or ""
        self._dark = theme.is_dark(QApplication.palette())
        tones = theme.shades(self._dark)
        super().__init__(snippet_html(self._marked, tones), parent,
                         mark_background=tones.hit_bg, elide=True, ends=ends)
        self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)      # they are the row's (desktop/row_icons.py)

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.PaletteChange:
            dark = theme.is_dark(self.palette())
            if dark != self._dark:
                self._dark = dark
                tones = theme.shades(dark)
                self._html = snippet_html(self._marked, tones)
                self._mark_background = QColor(tones.hit_bg)
                self._label.setText(self._html)
                self._metrics = None
                self.update()


class RowTintDelegate(QStyledItemDelegate):
    """Draws a selected row in a tint of the window under its own text colour, in place of the
    style's solid highlight, the same with or without the focus. The tint is read from the
    view's palette at each paint, so it follows a switch between light and dark."""

    def initStyleOption(self, option, index):  # noqa: N802 - Qt API
        super().initStyleOption(option, index)
        tint = QColor(theme.shades(theme.is_dark(option.palette)).row_selected)
        text = option.palette.color(QPalette.ColorGroup.Active, QPalette.ColorRole.Text)
        for group in (QPalette.ColorGroup.Active, QPalette.ColorGroup.Inactive):
            option.palette.setColor(group, QPalette.ColorRole.Highlight, tint)
            option.palette.setColor(group, QPalette.ColorRole.HighlightedText, text)


def actions_width(spacing: int = 4, margins: int = 2) -> int:
    """The Actions column: room for its three buttons when the pointer shows them
    (``widgets.ActionsHoverWidget``'s spacing and margins)."""
    width, _height = ACTION_BUTTON_SIZE
    return ACTION_BUTTONS * width + (ACTION_BUTTONS - 1) * spacing + 2 * margins


def column_shares(window) -> dict:
    """The columns sized from their contents, each with the most of the table's width it may
    take (None: as wide as its contents, for the narrow fixed columns). In the order they keep
    their width when the table is too narrow for all: the last gives way first, the shelfmark
    last of all, and none below its header's width."""
    return {
        window.COL_SHELF: 0.16,
        window.COL_SRC: 0.14,        # MiDRASH-Dicta and MiDRASH-v0.8 differ at their ends
        window.COL_TITLE: 0.08,
        window.COL_SYS_ID: 0.12,
        window.COL_LIBRARY: 0.08,
        window.COL_IMG: 0.06,
        window.COL_DOMAIN: 0.14,
        window.COL_CHECKBOX: None,
        window.COL_PGP: None,
        window.COL_PRINTED: None,
        window.COL_TRANSCRIPTION: None,
    }


def install(window) -> None:
    """Give *window*'s results table its row tint and its widths from the contents and the
    window. After its ColumnFitter is made."""
    table = window.results_table
    table.setItemDelegate(RowTintDelegate(table))
    fitter = window.results_columns.fitter
    fitter.base[window.COL_ACTIONS] = actions_width()   # the fitter sizes it: not "by hand"
    fitter.fit_contents(column_shares(window))


def fit_columns(window) -> None:
    """The results' columns as wide as their rows ask now, within the window: after rows or their
    text arrive. A window built without its column chooser (a test's) is left as it is."""
    columns = getattr(window, "results_columns", None)
    fitter = getattr(columns, "fitter", None)
    if fitter is not None:
        fitter.fit_contents()


__all__ = [
    "ACTION_BUTTON_SIZE", "SNIPPET_SHARE", "ResultSnippet", "RowTintDelegate", "SnippetEnds",
    "actions_width", "column_shares", "fit_columns", "install", "snippet_ends", "snippet_html",
]
