"""The Search tab's first line, and its controls' rules in each mode.

The first line holds the query box, the mode list, Search, where to search, New and the tab's
"?"; the second (a wrapping row) holds Transcriptions, Gap, Tabular Search and Focus Search, then
the mode's own controls and the rest, as on the website's two-line form. On the first line they
left the query box a few letters in a window 1000 px wide.

PGP Tags searches by its tag list, so row 1's text controls hide and the mode list stays: it is
the way back to a text search. (The whole row used to hide, the list with it, and PGP Tags could
not be left.) The list sits in the row inside its "?" box (`desktop/option_help.py::wrap`), so the
widget kept is the one that is the list or holds it, and the "?" stays beside it. Leaving shows
again exactly what was hidden: the rest keep the visibility their own rules gave them (the refine
badge).

On the second line, in every mode, two more rules: the Gap field shows only where the search reads
the gap (`shared/search_engine.py::MODES_WITHOUT_GAP`), and the Tabular Search button (the only
one: the Responsa options row has none) opens the builder from any mode that searches the text
(`MODES_WITHOUT_TABULAR`: not Title, Shelfmark, Catalog or PGP Tags, nor Regex, the Advanced
mode's Regex switch), switching to Responsa, whose query it writes.

And the list keeps its place and its width in every mode, PGP Tags too
(`keep_mode_list_in_place`): what a mode shows or hides sits before it, and the query box takes
up the difference.

The line wraps (a FlowLayout, desktop/widgets/flow_layout.py): at the largest text sizes its
controls were wider together than a window 800 px wide. What does not fit goes to the next line,
last first (New, where to search, Search, the list), and the query box keeps at least
`QUERY_LEAST` px, grown with the text, on the first line beside its label: it is what is typed in,
and the rest is chosen once. Where all fits, the line is as before.
"""

from __future__ import annotations

from desktop.catalog_search import MODE_VALUES
from shared.search_engine import MODES_WITHOUT_GAP, MODES_WITHOUT_TABULAR

#: The query box's least width, in px at the first level of the 9 pt base, grown with the text:
#: some 25 letters, and row 1 still one line in a window 800 px wide at the usual size.
QUERY_LEAST = 160


def show_for_tags(row, mode_list, tags: bool, hidden: list | None) -> list | None:
    """Hide (`tags`) or restore row 1's widgets other than the mode list's own.

    What it hides keeps its room, so the list stays where it is, on the same line too where the
    line wraps. `hidden` is what the previous call returned; the result is what to pass next time.
    """
    if tags:
        if hidden:
            return hidden                                # already hidden: keep what to show again
        hidden = []
        for i in range(row.count()):
            widget = row.itemAt(i).widget()
            if widget is None or widget is mode_list or widget.isAncestorOf(mode_list):
                continue
            if not widget.isHidden():
                _retain_room(widget, True)               # keeps its room: the list stays in place
                widget.setVisible(False)
                hidden.append(widget)
        return hidden
    if hidden:
        for widget in hidden:
            _retain_room(widget, False)
            widget.setVisible(True)
        return []
    return hidden


def _retain_room(widget, retain: bool) -> None:
    policy = widget.sizePolicy()
    policy.setRetainSizeWhenHidden(retain)
    widget.setSizePolicy(policy)


def show_mode_extras(index: int, gap_field, tabular_button) -> None:
    """Row 1 for the mode at combo *index*: the Gap field where the gap is read, the Tabular
    Search button where the text is searched, Regex aside. Called after `show_for_tags`, so leaving PGP Tags ends with
    these rules, not with what that mode hid. Either widget may be None."""
    mode = MODE_VALUES[index] if 0 <= index < len(MODE_VALUES) else None
    if gap_field is not None:
        gap_field.setVisible(mode not in MODES_WITHOUT_GAP)
    if tabular_button is not None:
        tabular_button.setVisible(mode not in MODES_WITHOUT_TABULAR)


def _list_index(row, mode_list) -> int:
    """The row's index of the mode list, or of the "?" box holding it."""
    return next(i for i in range(row.count())
                if row.itemAt(i).widget() is not None
                and (row.itemAt(i).widget() is mode_list or row.itemAt(i).widget().isAncestorOf(mode_list)))


def keep_mode_list_in_place(row, mode_list, query, widgets) -> None:
    """Keep the mode list where it is in every mode, as on the website (common.css,
    `.search-action-side`). *widgets* -- what shows or hides on the first line: the refine badge
    and its Cancel -- move, in their order, to just before the list, so only
    the *query* box, the one that grows, takes up the difference; the list takes the width of its
    longest name, hidden ones too (Advanced (&) · Regex), in every mode; and a stretch before the
    query takes the room when PGP Tags hides it (`show_for_tags`). The width follows the text
    size (Settings > Text size): measured in the old font, the longest name was cut."""
    widgets = [w for w in widgets if w is not None]
    for widget in widgets:
        row.removeWidget(widget)
    at = _list_index(row, mode_list)
    for offset, widget in enumerate(widgets):
        row.insertWidget(at + offset, widget)
    row.insertStretch(0)                       # grows only when the query, stretch 1, is hidden
    row.setStretchFactor(query, 1)
    fit_mode_list_width(mode_list)
    _refit_when_the_font_changes(mode_list)
    _keep_query_room(query)


def _keep_query_room(query) -> None:
    """The query box's least width, `QUERY_LEAST` grown with the text, now and at each change of
    the text size: where row 1 wraps, its line keeps this much for it."""
    from desktop import theme
    from desktop.widgets import on_font_change

    def fit():
        query.setMinimumWidth(round(QUERY_LEAST * theme.text_grown()))

    fit()
    on_font_change(query, fit)


def fit_mode_list_width(mode_list) -> None:
    """Fix the list's width at that of its longest name in the font it has now."""
    from PyQt6.QtCore import QSize
    from PyQt6.QtWidgets import QStyle, QStyleOptionComboBox

    metrics = mode_list.fontMetrics()
    widest = max((metrics.horizontalAdvance(mode_list.itemText(i)) for i in range(mode_list.count())), default=0)
    option = QStyleOptionComboBox()
    mode_list.initStyleOption(option)
    size = mode_list.style().sizeFromContents(QStyle.ContentsType.CT_ComboBox, option,
                                              QSize(widest, metrics.height()), mode_list)
    mode_list.setFixedWidth(max(size.width(), mode_list.sizeHint().width()))


def _refit_when_the_font_changes(mode_list) -> None:
    """Measure the list again after each change of its font. After the event, not in it: an
    event filter runs before the combo's own handler, which drops the size hint it kept."""
    from PyQt6 import sip
    from PyQt6.QtCore import QEvent, QObject, QTimer

    if getattr(mode_list, "_width_follows_font", None) is not None:
        return

    class _Refit(QObject):
        def eventFilter(self, obj, event):  # noqa: N802 - Qt API
            if event.type() == QEvent.Type.FontChange:
                QTimer.singleShot(0, lambda: sip.isdeleted(obj) or fit_mode_list_width(obj))
            return False

    refit = _Refit(mode_list)
    mode_list.installEventFilter(refit)
    mode_list._width_follows_font = refit


def fit_search_slot(slot, search, pause, least: int, pause_width: int) -> None:
    """Search/Stop and Pause share one slot, of one width in both states, so nothing on the line
    moves when a search starts: Search alone, or Stop beside Pause. Fix it at the wider of the two
    in the font they have now, at least *least* (its width at the first level) grown with the
    text, and Pause at *pause_width* grown with the text (its glyph is drawn over the style's
    padding: measured with it, it would be twice as wide); again after each change of the text
    size. Search has the size Qt gives a button with its label; Stop, beside Pause, at least the
    room its label needs. Measured once, at 94 and 34 px, Stop and Pause's glyph no longer fitted
    at the largest sizes."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QStyle, QStyleOptionButton

    from desktop import theme
    from desktop.widgets import on_font_change
    from genizah_core import tr

    def face(text):
        """Search's size hint with *text* on it, whatever it reads now (QPushButton::sizeHint)."""
        opt = QStyleOptionButton()
        search.initStyleOption(opt)
        opt.text = text
        size = search.fontMetrics().size(Qt.TextFlag.TextShowMnemonic, text)
        return search.style().sizeFromContents(QStyle.ContentsType.CT_PushButton, opt, size, search).width()

    def fit():
        grown = theme.text_grown()
        pause.setFixedWidth(round(pause_width * grown))
        beside = theme.label_room(search, tr("Stop"))[0] + slot.layout().spacing() + pause.width()
        slot.setFixedWidth(max(round(least * grown), face(tr("Search")), beside))

    fit()
    on_font_change(pause, fit)


def tabular_search_button(tr, choose_responsa, open_builder):
    """The Tabular Search button (on the second line): it switches to Responsa
    (*choose_responsa*), then opens the builder (*open_builder*)."""
    from PyQt6.QtWidgets import QPushButton

    button = QPushButton(tr("Tabular Search"))
    button.setToolTip(tr("Open the tabular query builder"))
    button.setStyleSheet("padding: 2px 8px;")
    button.clicked.connect(lambda: (choose_responsa(), open_builder()))
    return button
