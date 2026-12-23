# -*- coding: utf-8 -*-
"""The desktop's Standard / Regex choice: Regex is the Advanced mode with Regex chosen.

The mode list keeps the Regex row (``MODE_INDEX_REGEX``, the engine mode 'Regex'), hidden from
its popup and passed by the arrow keys, so that a saved index, the history, Settings' start mode
and the old sign / still choose it; the list then reads REGEX_CHOICE. Standard and Regex, each
with its "?", open the Advanced row and choose Advanced or that row; with Regex chosen the rest of
the row (a divider, the four switches, their "?"), the Gap and the Tabular Search button are
hidden.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop.catalog_search import (  # noqa: E402
    MODE_INDEX_REGEX, MODE_INDEX_RESPONSA, MODE_INDEX_TITLE,
)
from desktop.settings_search_tab import apply_start_defaults  # noqa: E402
from genizah_core import tr  # noqa: E402
from shared import option_help as oh  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _choose(w, index):
    w.mode_combo.setCurrentIndex(index)
    QApplication.processEvents()


def _rest(w):
    """The Advanced row's widgets after Standard and Regex."""
    ch, row = w.syntax_choice, w.responsa_sub_row.layout()
    widgets = [row.itemAt(i).widget() for i in range(row.count())]
    return [x for x in widgets if x is not None and x not in (ch.standard_box, ch.regex_box)]


def _state(w):
    ch = w.syntax_choice
    return {
        'row': not w.responsa_sub_row.isHidden(),
        'regex': ch.regex.isChecked(),
        'standard': ch.standard.isChecked(),
        'choice_shown': not ch.standard_box.isHidden() and not ch.regex_box.isHidden(),
        'rest': [not x.isHidden() for x in _rest(w)],
        'gap': not w.gap_input.isHidden(),
        'tabular': not w.btn_query_builder.isHidden(),
    }


# The rest: the divider, three switches, and the fourth with the row's "?" (they wrap as one).
ADVANCED = {'row': True, 'regex': False, 'standard': True, 'choice_shown': True, 'rest': [True] * 5,
            'gap': True, 'tabular': True}
REGEX = {'row': True, 'regex': True, 'standard': False, 'choice_shown': True, 'rest': [False] * 5,
         'gap': False, 'tabular': False}


def test_the_list_keeps_a_hidden_row_for_regex(search_tab):  # noqa: F811  (the imported fixture)
    w, _panel = search_tab
    combo = w.mode_combo
    row = combo._row(MODE_INDEX_REGEX)
    assert combo.view().isRowHidden(row)
    assert not combo.model().item(row).isEnabled()
    assert combo.itemData(MODE_INDEX_REGEX) == 'Regex'
    assert combo.itemText(MODE_INDEX_REGEX) == tr(oh.REGEX_CHOICE)
    # The arrow keys pass it by, both ways (and Fuzzy's row before it, hidden too).
    _choose(w, MODE_INDEX_RESPONSA)
    combo.setFocus()
    QTest.keyClick(combo, Qt.Key.Key_Down)
    assert combo.currentIndex() == MODE_INDEX_TITLE
    QTest.keyClick(combo, Qt.Key.Key_Up)
    assert combo.currentIndex() == MODE_INDEX_RESPONSA


def test_choosing_regex_hides_the_rest_of_the_row(search_tab):  # noqa: F811
    w, _panel = search_tab
    _choose(w, MODE_INDEX_RESPONSA)
    assert _state(w) == ADVANCED
    w.syntax_choice.regex.click()
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_REGEX
    assert w.mode_combo.currentText() == tr(oh.REGEX_CHOICE)
    assert _state(w) == REGEX
    w.syntax_choice.standard.click()
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_RESPONSA
    assert _state(w) == ADVANCED


def test_regex_chosen_another_way_chooses_it_in_the_row(search_tab):  # noqa: F811
    """A history item or a session (an index), the old sign typed, Settings' start mode."""
    w, _panel = search_tab
    _choose(w, MODE_INDEX_REGEX)
    assert _state(w) == REGEX
    _choose(w, 0)
    assert not _state(w)['row'] and not _state(w)['regex'] and _state(w)['standard']
    w.query_input.setText("/ ")
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_REGEX and _state(w) == REGEX
    w.query_input.clear()
    _choose(w, 0)
    apply_start_defaults(w, {'default_search_mode': 'regex'})
    QApplication.processEvents()
    assert w.mode_combo.currentIndex() == MODE_INDEX_REGEX and _state(w) == REGEX


def test_the_hebrew_guide_is_laid_out_right_to_left(monkeypatch):
    """Qt takes a line's direction from its first letter and ignores the isolates around a sign:
    in the Hebrew popup every line runs right to left all the same, the ones that open with a
    sign (\\b, {n,m}) too; the signs themselves stand between isolates."""
    import genizah_core
    from PyQt6.QtGui import QTextDocument
    from PyQt6.QtWidgets import QLabel

    from desktop.option_help import OptionPopup
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    before = _APP.layoutDirection()
    _APP.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    try:
        popup = OptionPopup(oh.entry('regex'), None, lambda _anchor: None)
        texts = [lbl.text() for lbl in popup.findChildren(QLabel)]
        lines = [t for t in texts if '</code>' in t]   # the signs, each in a code box
        assert len(lines) == sum(1 for ln in oh.entry('regex').lines if ln.label), texts
        for text in lines:
            doc = QTextDocument()
            doc.setHtml(text)
            assert doc.firstBlock().textDirection() == Qt.LayoutDirection.RightToLeft, text
        assert any('>&nbsp;' + oh.ltr('\\b') + '&nbsp;</code> ' in t for t in lines), lines
        assert not any('</b>' in t for t in lines), 'no bold label, no colon'
        popup.deleteLater()
    finally:
        _APP.setLayoutDirection(before)


def test_standard_and_regex_open_the_advanced_row(search_tab):  # noqa: F811
    """Standard, Regex, a divider, then the four switches and their "?"; each choice with its
    own "?" (Standard's: the signs; Regex's: the guide) and that "?"'s lead as its tooltip; one
    choice of the two. No legend of the signs: Standard's "?" lists them."""
    from PyQt6.QtWidgets import QFrame, QLabel

    from desktop.option_help import HelpButton

    w, _panel = search_tab
    ch = w.syntax_choice
    row = w.responsa_sub_row.layout()
    widgets = [row.itemAt(i).widget() for i in range(row.count())]
    assert widgets[:4] == [ch.standard_box, ch.regex_box, ch.divider, w.chk_responsa_variants]
    pair = w.chk_bidirectional.parentWidget()      # the row's "?" wraps with the last switch
    assert pair in widgets and len(pair.findChildren(HelpButton)) == 1
    assert isinstance(ch.divider, QFrame) and ch.divider.frameShape() == QFrame.Shape.VLine
    for button, box, key in ((ch.standard, ch.standard_box, 'standard_syntax'),
                             (ch.regex, ch.regex_box, 'regex')):
        assert box.isAncestorOf(button) and box.help_button.entry.key == key
        assert button.toolTip() == tr(oh.entry(key).lead)
        assert button.group() is ch.group
    assert ch.group.exclusive() and ch.standard.text() == tr(oh.STANDARD_CHOICE)
    assert not any('#' in x.text() for x in w.responsa_sub_row.findChildren(QLabel))


def test_the_list_names_the_modes_advanced_took_the_place_of(search_tab, monkeypatch):  # noqa: F811
    """Advanced's row in the open list has smaller lines under its name (CAPTION_ROLE, one a
    line), drawn by the combo's own delegate, so they start where the names start; the row is
    taller; the closed combo shows the name alone."""
    from PyQt6.QtCore import QPoint, QRect
    from PyQt6.QtGui import QFontMetrics, QImage, QPainter, QPalette
    from PyQt6.QtWidgets import QComboBox, QStyle, QStyleOptionViewItem

    from desktop.catalog_search import CAPTION_ROLE

    w, _panel = search_tab
    combo = w.mode_combo
    caption = oh.advanced_caption(tr)
    assert combo.itemData(MODE_INDEX_RESPONSA, CAPTION_ROLE) == caption and caption.count('\n') == 1
    assert combo.itemData(0, CAPTION_ROLE) is None
    _choose(w, MODE_INDEX_RESPONSA)
    assert combo.currentText() == combo.itemText(MODE_INDEX_RESPONSA)
    view, model, delegate = combo.view(), combo.model(), combo.itemDelegate()
    advanced = model.index(combo._row(MODE_INDEX_RESPONSA), 0)
    exact = model.index(combo._row(0), 0)
    tall, plain = view.sizeHintForIndex(advanced), view.sizeHintForIndex(exact)
    line = QFontMetrics(delegate.caption_font(view.font())).height()
    assert tall.height() == plain.height() + 2 * line + 2

    # The base draws the row's background once, then the name and each line without one (their
    # background transparent), unhighlighted, in the highlighted row's colour when it is lit
    # (recorded: the offscreen platform paints no text to look at).
    class Spy:
        def __init__(self, base):
            self.base, self.calls = base, []

        def paint(self, painter, option, index):
            self.calls.append((QRect(option.rect), index.data(), option.state,
                               QPalette(option.palette)))

        def sizeHint(self, option, index):
            return self.base.sizeHint(option, index)

    def drawn(state):
        spy = Spy(delegate._base)
        delegate._base = spy
        image = QImage(tall, QImage.Format.Format_RGB32)
        painter = QPainter(image)
        try:
            option = QStyleOptionViewItem()
            option.initFrom(view)
            option.rect = QRect(QPoint(0, 0), tall)
            option.state = state
            delegate.paint(painter, option, advanced)
        finally:
            painter.end()
            delegate._base = spy.base
        return option, spy.calls

    selected = QStyle.StateFlag.State_Selected
    for lit in (False, True):
        option, calls = drawn(QStyle.StateFlag.State_Enabled | (selected if lit else QStyle.StateFlag(0)))
        (back, blank, back_state, _), (name_rect, name, name_state, palette), *lines = calls
        assert back == option.rect and blank == '' and bool(back_state & selected) == lit
        assert name == combo.itemText(MODE_INDEX_RESPONSA)
        assert [text for _r, text, _s, _p in lines] == caption.split('\n')
        (first, *_), (second, *_) = lines
        assert name_rect.top() == 0 and name_rect.bottom() < first.top()
        assert second.top() == first.bottom() + 1 and second.bottom() < tall.height()
        for _r, _t, state, strip in [(name_rect, name, name_state, palette), *lines]:
            assert not state & selected
            assert strip.brush(QPalette.ColorRole.Window).color().alpha() == 0
        if lit:
            assert (palette.color(QPalette.ColorRole.Text)
                    == option.palette.color(QPalette.ColorRole.HighlightedText))

    # The popup is wider than the names by as much as a line is wider, on the side away from the
    # combo's edge (the left one in Hebrew).
    small, names = QFontMetrics(delegate.caption_font(view.font())), QFontMetrics(view.font())
    widest = max(names.horizontalAdvance(model.index(row, 0).data())
                 for row in range(model.rowCount()) if not view.isRowHidden(row))
    # A line a little wider than the names and than every other row's lines (Variants has its own
    # since Fuzzy moved into it, wider than the names in the Windows runner's font: public CI,
    # 2026-12-09), so that this line alone sets the width, and the wider popup still fits beside the
    # combo (a popup that would leave the screen is pushed onto it: the 400-W line below).
    advanced_row = combo._row(MODE_INDEX_RESPONSA)
    others = max((small.horizontalAdvance(line) for row in range(model.rowCount())
                  if row != advanced_row and not view.isRowHidden(row)
                  for line in (model.index(row, 0).data(CAPTION_ROLE) or '').split('\n')), default=0)
    long_line = 'W'
    while small.horizontalAdvance(long_line) - max(widest, others) < 8:
        long_line += 'W'
    combo.setItemData(MODE_INDEX_RESPONSA, f'x\n{long_line}', CAPTION_ROLE)
    # The list sits after the query side, toward the row's far end (desktop/search_row1.py), past
    # the 800px offscreen screen's middle: the window moves so the list starts 200px in, leaving the
    # wider popup room beside it in either direction.
    top = _panel.window()
    top.move(top.x() - (combo.mapToGlobal(QPoint(0, 0)).x() - 200), top.y())
    QApplication.processEvents()
    placed = []   # the popup's place as Qt puts it, in the same opening
    qt_show = QComboBox.showPopup

    def recorded(self):
        qt_show(self)
        placed.append(QRect(self.view().window().geometry()))
    monkeypatch.setattr(QComboBox, 'showPopup', recorded)
    try:
        for direction in (Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft):
            combo.setLayoutDirection(direction)
            combo.showPopup()
            try:
                QApplication.processEvents()
                own, wide = placed[-1], QRect(view.window().geometry())
            finally:
                combo.hidePopup()
                QApplication.processEvents()
            assert wide.width() - own.width() == small.horizontalAdvance(long_line) - widest > 0
            assert wide.height() == own.height()
            if direction == Qt.LayoutDirection.LeftToRight:
                assert wide.left() == own.left()
            else:
                assert wide.right() == own.right()
        # A line wider than the screen: the popup stays on it.
        combo.setItemData(MODE_INDEX_RESPONSA, 'x\n' + 'W' * 400, CAPTION_ROLE)
        combo.showPopup()
        try:
            QApplication.processEvents()
            wide, screen = view.window().geometry(), view.window().screen().availableGeometry()
        finally:
            combo.hidePopup()
            QApplication.processEvents()
        assert screen.left() <= wide.left() <= wide.right() <= screen.right() + 2, (wide, screen)
    finally:
        combo.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        combo.setItemData(MODE_INDEX_RESPONSA, caption, CAPTION_ROLE)


def test_the_signs_tooltip_no_longer_offers_the_regex_sign(search_tab):  # noqa: F811
    w, _panel = search_tab
    lines = w.query_input.toolTip().splitlines()
    assert not any(line.rstrip().endswith(': /') for line in lines), lines
    assert any('&' in line for line in lines), lines
