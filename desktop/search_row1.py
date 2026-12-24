"""The rules the Search tab's rows keep in each mode and at each text size; the rows themselves are
`desktop/search_bars.py`'s.

The Gap box shows only where the search reads the gap (`shared/search_engine.py::MODES_WITHOUT_GAP`),
and Tabular Search (one button; the Advanced options have none) opens the builder from any mode that
searches the text (`MODES_WITHOUT_TABULAR`: not Title, Shelfmark, Catalog or PGP Tags, nor Regex, the
Advanced mode's other choice), switching to Advanced, whose query it writes.

The mode list keeps the width of its longest name in every mode (`fit_mode_list`), Search and Stop
beside Pause one slot of one width (`fit_search_slot`), so nothing on the line moves when a mode is
chosen or a search starts. The query box keeps at least `QUERY_LEAST` px, grown with the text: it is
what is typed in, and the rest is chosen once.
"""

from __future__ import annotations

from desktop.catalog_search import MODE_VALUES
from shared.search_engine import MODES_WITHOUT_GAP, MODES_WITHOUT_TABULAR

#: The query box's least width, in px at the first level of the 9 pt base, grown with the text:
#: some 25 letters.
QUERY_LEAST = 160


def show_mode_extras(index: int, gap_field, tabular_button) -> None:
    """For the mode at combo *index*: the Gap box where the gap is read, the Tabular Search button
    where the text is searched, Regex aside. Either widget may be None."""
    mode = MODE_VALUES[index] if 0 <= index < len(MODE_VALUES) else None
    if gap_field is not None:
        gap_field.setVisible(mode not in MODES_WITHOUT_GAP)
    if tabular_button is not None:
        tabular_button.setVisible(mode not in MODES_WITHOUT_TABULAR)


def fit_mode_list(mode_list) -> None:
    """The list as wide as its longest name, hidden ones too (Advanced (&) · Regex), now and after
    each change of the text size: measured in the old font, the longest name was cut."""
    fit_mode_list_width(mode_list)
    _refit_when_the_font_changes(mode_list)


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
    button.clicked.connect(lambda: (choose_responsa(), open_builder()))
    return button
