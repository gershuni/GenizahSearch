# -*- coding: utf-8 -*-
"""The desktop Help window: beside the program, with its contents, Home, Back, Forward, A- / A+
and Find in Help.

F1, the Help menu and every "?" opened Help modal (``dlg.exec()``): the program could not be used
until it closed, a followed link had no way back, and Ctrl+F did nothing. HelpDialog
(desktop/help_window.py) now loads Help.html through QTextBrowser's own history (``setSource``,
the file's own address, the text from memory with one language kept), and ``show_help`` keeps one
window, not modal, brought to the front at the asked place when it is already open. Asked for
while a modal dialog runs (Settings, Lab scoring), Help still opens modal over that dialog.

Find's match was drawn in the inactive selection colour, nearly the background in dark mode, and
left at the bottom of the text; it is now marked in amber and brought to the top. The text size
had only Ctrl+wheel; A- and A+ change it and it is kept, as is whether the contents are shown.

The real Help.html of this checkout; Qt offscreen; the app config is a dict here.
"""
from __future__ import annotations

import os
import re
from types import SimpleNamespace

import pytest
from PyQt6.QtCore import Qt, QUrl
from PyQt6.QtGui import QColor, QImage, QKeySequence, QShortcut, QTextDocument
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QDialog, QWidget

import desktop.help_window as hw

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

HELP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "Help.html")


@pytest.fixture
def config(monkeypatch):
    """The app config the window reads and writes: a dict, never the real profile."""
    store = {}
    monkeypatch.setattr(hw, "load_app_config", lambda: dict(store))
    monkeypatch.setattr(hw, "save_app_config", lambda new: store.update(new))
    monkeypatch.setattr(hw, "tr", lambda s: s)
    return store


@pytest.fixture
def make(config):
    """HelpDialog over the real Help.html; every one made is closed afterwards."""
    made = []

    def _make(lang="en", anchor=None, path=HELP, show=True):
        dlg = hw.HelpDialog(None, "Help", source_path=path, anchor=anchor, lang=lang)
        made.append(dlg)
        if show:
            dlg.show()
            QApplication.processEvents()
        return dlg

    yield _make
    for dlg in made:
        dlg.close()
        dlg.deleteLater()
    QApplication.processEvents()


def _fragment(dlg):
    return dlg.text.source().fragment()


def _top(dlg):
    return dlg.text.verticalScrollBar().value()


def _toc_anchors(lang):
    """The sections the Table of Contents box of Help.html links to, in its order."""
    html = open(HELP, encoding="utf-8").read()
    marker = "EN" if lang == "en" else "HE"
    part = html[html.index(f"<!-- START_LANG_{marker} -->"):html.index(f"<!-- END_LANG_{marker} -->")]
    return re.findall(r'<a href="#([^"]+)"', part[:part.index("</ul>")])


def _sections(dlg):
    """The topics in the contents; the sections of each are under it."""
    root = dlg.contents.invisibleRootItem()
    return [root.child(i) for i in range(root.childCount())]


def _section(dlg, anchor):
    return next(topic.child(i) for topic in _sections(dlg) for i in range(topic.childCount())
                if topic.child(i).data(0, hw._ENTRY)[0] == anchor)


# --------------------------------------------------------------------------- moving about

def test_help_is_loaded_from_its_own_address_with_one_language(make):
    dlg = make()
    assert os.path.normcase(dlg.text.source().toLocalFile()) == os.path.normcase(os.path.abspath(HELP))
    text = dlg.text.toPlainText()
    assert "Search" in text and "חיפוש" not in text
    hebrew = make(lang="he")
    assert "חיפוש" in hebrew.text.toPlainText()


def test_measuring_is_described_only_where_the_program_has_it(make, monkeypatch):
    said = {"en": "\nMeasuring\n", "he": "\nמדידה\n"}
    for on in (False, True):
        monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1" if on else "0")
        for lang, words in said.items():
            text = make(lang=lang).text.toPlainText()
            assert (words in text) is on
            assert ("Work from it" if lang == "en" else "עבודה מהקטע הזה") in text      # what stands around it


def test_back_returns_from_a_section_and_forward_goes_there_again(make):
    dlg = make()
    assert not dlg.btn_back.isEnabled() and not dlg.btn_forward.isEnabled()
    assert _top(dlg) == 0
    dlg.go_to("responsa")
    QApplication.processEvents()
    assert _fragment(dlg) == "responsa" and _top(dlg) > 0
    assert dlg.btn_back.isEnabled() and not dlg.btn_forward.isEnabled()
    dlg.btn_back.click()
    QApplication.processEvents()
    assert _fragment(dlg) == "" and _top(dlg) == 0
    assert dlg.btn_forward.isEnabled()
    dlg.btn_forward.click()
    QApplication.processEvents()
    assert _fragment(dlg) == "responsa" and _top(dlg) > 0


def test_a_link_in_help_moves_within_it_and_back_returns(make):
    """The contents box's links: a file: address stays in the window (any other scheme would be
    handed to the system's browser), and Back comes back from it."""
    dlg = make()
    dlg.text.setFocus()
    QTest.keyClick(dlg.text, Qt.Key.Key_Tab)          # the first link
    QTest.keyClick(dlg.text, Qt.Key.Key_Return)       # followed
    QApplication.processEvents()
    assert _fragment(dlg) != ""
    assert dlg.text.source().isLocalFile()
    assert dlg.btn_back.isEnabled()
    dlg.btn_back.click()
    QApplication.processEvents()
    assert _fragment(dlg) == ""


def test_opened_at_an_anchor_it_shows_that_section_and_back_goes_to_the_top(make):
    dlg = make(anchor="search")
    QApplication.processEvents()
    assert _fragment(dlg) == "search" and _top(dlg) > 0
    dlg.btn_back.click()
    QApplication.processEvents()
    assert _top(dlg) == 0


def test_home_goes_to_the_start_and_back_returns(make):
    dlg = make(anchor="responsa")
    QApplication.processEvents()
    assert _top(dlg) > 0
    dlg.btn_home.click()
    QApplication.processEvents()
    assert _fragment(dlg) == "" and _top(dlg) == 0
    dlg.btn_back.click()
    QApplication.processEvents()
    assert _fragment(dlg) == "responsa" and _top(dlg) > 0


# --------------------------------------------------------------------------- the contents

@pytest.mark.parametrize("lang", ["en", "he"])
def test_the_contents_list_the_sections_of_help_in_order(make, lang):
    dlg = make(lang=lang)
    sections = _sections(dlg)
    assert [s.data(0, hw._ENTRY)[0] for s in sections] == _toc_anchors(lang)
    assert all(s.text(0) for s in sections)
    search = next(s for s in sections if s.data(0, hw._ENTRY)[0] == "search")
    assert _section(dlg, "responsa").parent() is search          # its sections under it
    if lang == "he":
        assert re.search("[\u05d0-\u05ea]", sections[0].text(0))


def test_a_section_in_the_contents_opens_it_at_the_top_and_back_returns(make):
    dlg = make()
    responsa = _section(dlg, "responsa")
    dlg.contents.itemClicked.emit(responsa, 0)
    QApplication.processEvents()
    assert _fragment(dlg) == "responsa" and _top(dlg) > 0
    dlg.btn_back.click()
    QApplication.processEvents()
    assert _top(dlg) == 0


def test_the_open_section_in_the_contents_brings_its_start_back(make):
    """Clicked again after scrolling on, the section opened last comes back to the top, with no
    second history entry."""
    dlg = make()
    responsa = _section(dlg, "responsa")
    dlg.contents.itemClicked.emit(responsa, 0)
    QApplication.processEvents()
    start = _top(dlg)
    dlg.text.verticalScrollBar().setValue(start + 1500)
    QApplication.processEvents()
    assert _top(dlg) != start
    dlg.contents.itemClicked.emit(responsa, 0)
    QApplication.processEvents()
    assert _fragment(dlg) == "responsa" and _top(dlg) == start
    dlg.btn_back.click()
    QApplication.processEvents()
    assert _fragment(dlg) == "" and _top(dlg) == 0


def test_a_heading_without_an_id_is_brought_to_the_top(make, tmp_path):
    page = tmp_path / "Help.html"
    page.write_text('<h2 id="a">A</h2>' + "<p>text</p>" * 60 + "<h3>No id</h3>" + "<p>text</p>" * 60, encoding="utf-8")
    dlg = make(path=str(page))
    heading = _section(dlg, "")
    _anchor, position = heading.data(0, hw._ENTRY)
    dlg.contents.itemClicked.emit(heading, 0)
    QApplication.processEvents()
    block = dlg.text.document().findBlock(position)
    assert block.text().strip() == heading.text(0)
    want = int(dlg.text.document().documentLayout().blockBoundingRect(block).top())
    assert want > 0 and _top(dlg) == min(want, dlg.text.verticalScrollBar().maximum())


def test_the_contents_hide_and_show_and_that_is_kept(make, config):
    dlg = make()
    assert dlg.btn_contents.isChecked() and dlg.contents.isVisible()
    dlg.btn_contents.click()
    assert not dlg.contents.isVisible()
    dlg.close()
    assert config[hw.CONTENTS_KEY] is False
    again = make()
    assert not again.btn_contents.isChecked() and not again.contents.isVisible()
    again.btn_contents.click()
    assert again.contents.isVisible()


# --------------------------------------------------------------------------- the text size

def test_a_plus_and_a_minus_change_the_text_size_and_it_is_kept(make, config):
    dlg = make()
    base = dlg.text.font().pointSizeF()
    dlg.btn_larger.click()
    assert dlg.text.font().pointSizeF() == base + 1
    dlg.btn_smaller.click()
    dlg.btn_smaller.click()
    assert dlg.text.font().pointSizeF() == base - 1
    dlg.close()
    assert config[hw.ZOOM_KEY] == -1
    again = make()
    assert again.text.font().pointSizeF() == base - 1


def test_the_programs_text_size_is_not_kept_as_helps_own(make, config):
    """Settings > Text size changes the program's font while Help is open: Help's text follows
    it, and that is not Help's A- / A+ (it was saved as Help's zoom and added again at the next
    start). A zoom of Help's own is still kept."""
    from desktop import theme
    font, text = QApplication.font(), dict(theme._text)
    try:
        theme.set_text_level(_APP, 0, font.pointSizeF() if font.pointSizeF() > 0 else 9.0)
        QApplication.processEvents()
        dlg = make()
        theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
        QApplication.processEvents()
        assert dlg.text.font().pointSizeF() == QApplication.font().pointSizeF()   # it follows
        assert dlg.text_zoom() == 0
        dlg.close()
        assert config[hw.ZOOM_KEY] == 0
        again = make()
        assert again.text.font().pointSizeF() == QApplication.font().pointSizeF()
        again.btn_larger.click()
        again.close()
        assert config[hw.ZOOM_KEY] == 1
    finally:
        theme._text.update(text)
        QApplication.setFont(font)
        QApplication.processEvents()


def test_helps_own_zoom_survives_a_program_size_change_made_after_it(make, config):
    """Help zoomed first, then Settings > Text size: Help's A+ set its own font, so the program's
    change did not reach it, and the difference was saved as a zoom below nothing (+1 became
    -1.25). Help's text moves with the program's size and keeps its own step above it."""
    from desktop import theme
    font, text = QApplication.font(), dict(theme._text)
    try:
        theme.set_text_level(_APP, 0, font.pointSizeF() if font.pointSizeF() > 0 else 9.0)
        QApplication.processEvents()
        dlg = make()
        dlg.btn_larger.click()
        assert dlg.text_zoom() == 1
        theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1)
        QApplication.processEvents()
        assert dlg.text.font().pointSizeF() == QApplication.font().pointSizeF() + 1   # moved with it
        assert dlg.text_zoom() == 1
        theme.set_text_level(_APP, 0)                                                 # and back
        QApplication.processEvents()
        assert dlg.text.font().pointSizeF() == QApplication.font().pointSizeF() + 1
        dlg.close()
        assert config[hw.ZOOM_KEY] == 1
    finally:
        theme._text.update(text)
        QApplication.setFont(font)
        QApplication.processEvents()


def test_helps_own_zoom_survives_a_program_size_change_that_reaches_its_limit(make, config):
    """Help made 4 points smaller at the program's largest size, then the program's size lowered
    (Help's text held at its smallest) and raised again (Settings' Cancel): the size held at the
    limit was taken as Help's zoom, so Help came back a point larger and -3 was saved for -4. Help
    keeps the zoom it was given, also while the limit holds its text short of it."""
    from desktop import theme
    font, text = QApplication.font(), dict(theme._text)
    largest = len(theme.TEXT_STEPS) - 1
    try:
        theme.set_text_level(_APP, 0, 9.0)
        theme.set_text_level(_APP, largest)                          # 11.25 pt
        QApplication.processEvents()
        big = QApplication.font().pointSizeF()
        dlg = make()
        for _ in range(4):
            dlg.btn_smaller.click()
        assert dlg.text.font().pointSizeF() == big - 4
        theme.set_text_level(_APP, 0)                                # 9 pt: 9 - 4 is below 6
        QApplication.processEvents()
        assert dlg.text.font().pointSizeF() == hw.MIN_POINTS
        assert dlg.text_zoom() == -4                                 # given; -3 is what shows
        theme.set_text_level(_APP, largest)                          # Cancel in Settings
        QApplication.processEvents()
        assert dlg.text.font().pointSizeF() == big - 4
        assert dlg.text_zoom() == -4
        dlg.close()
        assert config[hw.ZOOM_KEY] == -4
        theme.set_text_level(_APP, 0)                                # opened again at 9 pt
        QApplication.processEvents()
        again = make()
        assert again.text.font().pointSizeF() == hw.MIN_POINTS
        theme.set_text_level(_APP, largest)
        QApplication.processEvents()
        assert again.text.font().pointSizeF() == big - 4             # the zoom it was given
    finally:
        theme._text.update(text)
        QApplication.setFont(font)
        QApplication.processEvents()


def test_closed_while_a_limit_holds_its_text_help_keeps_the_zoom_it_was_given(make, config):
    """Help made 4 points smaller at the program's largest size, the program's size lowered (Help's
    text held at 6 pt) and Help closed there: the size shown was saved (-3), so after a restart Help
    came back a point larger than the window kept open did. The zoom given is saved, and the window
    opened again draws what the one kept open draws."""
    from desktop import theme
    font, text = QApplication.font(), dict(theme._text)
    largest = len(theme.TEXT_STEPS) - 1
    try:
        theme.set_text_level(_APP, 0, 9.0)
        theme.set_text_level(_APP, largest)                          # 11.25 pt
        QApplication.processEvents()
        big = QApplication.font().pointSizeF()
        kept = make()
        for _ in range(4):
            kept.btn_smaller.click()
        theme.set_text_level(_APP, 0)                                # 9 pt: held at 6
        QApplication.processEvents()
        assert kept.text.font().pointSizeF() == hw.MIN_POINTS
        kept.close()                                                 # closed there
        assert config[hw.ZOOM_KEY] == -4
        fresh = make()                                               # as after a restart
        assert fresh.text.font().pointSizeF() == hw.MIN_POINTS
        theme.set_text_level(_APP, largest)
        QApplication.processEvents()
        assert fresh.text.font().pointSizeF() == kept.text.font().pointSizeF() == big - 4
    finally:
        theme._text.update(text)
        QApplication.setFont(font)
        QApplication.processEvents()


@pytest.mark.parametrize("saved, shown", [(1e6, hw.MAX_POINTS), (-1e6, hw.MIN_POINTS)])
def test_a_saved_zoom_past_every_limit_is_held_to_one(make, config, saved, shown):
    """A config written by hand, or damaged: the zoom read is held to the span within which the
    text can still move, so a runaway number is drawn at the limit and not saved again."""
    config[hw.ZOOM_KEY] = saved
    dlg = make()
    assert dlg.text.font().pointSizeF() == shown
    dlg.close()
    assert config[hw.ZOOM_KEY] == (hw.ZOOM_SPAN if saved > 0 else -hw.ZOOM_SPAN)


def test_a_ctrl_wheel_zoom_is_helps_own_and_moves_with_the_program(make, config):
    """QTextBrowser's own Ctrl+wheel sets the text's size without A- / A+: it is Help's zoom too,
    kept above the program's size when that changes, and saved."""
    from PyQt6.QtCore import QPoint, QPointF
    from PyQt6.QtGui import QWheelEvent
    from desktop import theme
    font, text = QApplication.font(), dict(theme._text)
    try:
        theme.set_text_level(_APP, 0, 9.0)
        QApplication.processEvents()
        dlg = make()
        base = dlg.text.font().pointSizeF()
        at = QPointF(20, 20)
        wheel = QWheelEvent(at, dlg.text.viewport().mapToGlobal(at), QPoint(), QPoint(0, 240),
                            Qt.MouseButton.NoButton, Qt.KeyboardModifier.ControlModifier,
                            Qt.ScrollPhase.NoScrollPhase, False)
        QApplication.sendEvent(dlg.text.viewport(), wheel)
        assert dlg.text.font().pointSizeF() == base + 2                # two notches, two points
        theme.set_text_level(_APP, 2)
        QApplication.processEvents()
        assert dlg.text.font().pointSizeF() == QApplication.font().pointSizeF() + 2
        dlg.close()
        assert config[hw.ZOOM_KEY] == 2
    finally:
        theme._text.update(text)
        QApplication.setFont(font)
        QApplication.processEvents()


def test_the_text_size_stays_within_its_bounds(make):
    dlg = make()
    dlg.zoom_text(100)
    assert dlg.text.font().pointSizeF() == hw.MAX_POINTS
    dlg.zoom_text(-100)
    assert dlg.text.font().pointSizeF() == hw.MIN_POINTS


def test_a_minus_and_a_plus_stop_at_their_limits_at_a_fractional_program_size(make):
    """The program's sizes go in steps of 0.75 points: at 9.75, A- reached 6.75 and then took a
    whole point (the step was rounded after the limit was applied), down to 5.75; A+ reached 39.75
    and then took nothing (a quarter point rounded away), short of 40. A- and A+ stop at the limits
    from a fractional size."""
    from desktop import theme
    font, text = QApplication.font(), dict(theme._text)
    try:
        theme.set_text_level(_APP, 0, 9.0)
        theme.set_text_level(_APP, 1)                                # 9.75 pt
        QApplication.processEvents()
        dlg = make()
        assert dlg.text.font().pointSizeF() == 9.75
        for _ in range(5):
            dlg.btn_smaller.click()
        assert dlg.text.font().pointSizeF() == hw.MIN_POINTS
        up = make()                                                  # from 9.75 upward
        for _ in range(30):
            up.btn_larger.click()
        assert up.text.font().pointSizeF() == 39.75
        up.btn_larger.click()
        assert up.text.font().pointSizeF() == hw.MAX_POINTS
    finally:
        theme._text.update(text)
        QApplication.setFont(font)
        QApplication.processEvents()


# --------------------------------------------------------------------------- find

def test_find_goes_from_match_to_match_and_round_again(make):
    dlg = make()
    dlg.find_edit.setText("responsa")
    assert dlg.find_text()
    first = dlg.match.selectionStart()
    assert dlg.match.selectedText().casefold() == "responsa"
    seen = [first]
    for _ in range(1000):
        assert dlg.find_text()
        at = dlg.match.selectionStart()
        if at == first:
            break
        assert at > seen[-1]
        seen.append(at)
    else:
        pytest.fail("Find never came back to the first match")
    assert len(seen) > 1
    assert dlg.find_text(backward=True)                 # back from the first: the last one
    assert dlg.match.selectionStart() == seen[-1]
    assert dlg.find_note.isHidden()


def _amber_pixels(dlg):
    """How many pixels of the match's line, as drawn, are the match colour."""
    start = dlg.text.textCursor()
    rect = dlg.text.cursorRect(start)
    image = dlg.text.viewport().grab().toImage()
    ratio = image.width() / dlg.text.viewport().width()
    amber = hw.MATCH_BACKGROUND.rgb()
    y0, y1 = int(rect.top() * ratio), int(rect.bottom() * ratio)
    return sum(1 for y in range(max(0, y0), min(image.height(), y1))
               for x in range(image.width()) if image.pixel(x, y) == amber)


@pytest.mark.parametrize("scheme", ["light", "dark"])
def test_the_match_is_marked_in_amber_in_light_and_dark_mode(make, scheme):
    """The match is an extra selection in fixed colours; the browser itself holds no selection,
    which it would draw over the mark in its inactive (dark: nearly background) colour."""
    dlg = make(show=False)
    if scheme == "dark":
        palette = dlg.text.palette()
        for role, colour in ((palette.ColorRole.Base, "#202020"), (palette.ColorRole.Text, "#e0e0e0"),
                             (palette.ColorRole.Highlight, "#2a2a2a"),
                             (palette.ColorRole.HighlightedText, "#e0e0e0")):
            palette.setColor(role, QColor(colour))
        dlg.text.setPalette(palette)
    dlg.show()
    QApplication.processEvents()
    dlg.find_edit.setFocus()
    dlg.find_edit.setText("tabular")
    assert dlg.find_text()
    QApplication.processEvents()
    marks = dlg.text.extraSelections()
    assert len(marks) == 1
    assert marks[0].cursor.selectedText() == dlg.match.selectedText()
    assert marks[0].format.background().color() == hw.MATCH_BACKGROUND
    assert marks[0].format.foreground().color() == hw.MATCH_FOREGROUND
    assert not dlg.text.textCursor().hasSelection()
    assert _amber_pixels(dlg) > 20


def test_the_match_is_brought_to_the_top_of_the_text(make):
    dlg = make()
    dlg.find_edit.setText("responsa")
    bar = dlg.text.verticalScrollBar()
    checked = 0
    for _ in range(6):
        assert dlg.find_text()
        QApplication.processEvents()
        line = dlg.text.cursorRect(dlg.text.textCursor())
        if bar.value() < bar.maximum():                 # not held back by the end of the text
            assert 0 <= line.top() <= line.height(), line
            checked += 1
    assert checked >= 3


def test_find_starts_from_what_is_shown_after_moving(make):
    dlg = make()
    dlg.find_edit.setText("the")                        # in every section
    assert dlg.find_text()
    dlg.go_to("lists")
    QApplication.processEvents()
    shown_from = dlg.text.cursorForPosition(dlg.text.viewport().rect().topLeft()).position()
    assert dlg.find_text()
    assert shown_from > 1000 and shown_from <= dlg.match.selectionStart() < shown_from + 2000


def _shown_from(dlg):
    return dlg.text.cursorForPosition(dlg.text.viewport().rect().topLeft()).position()


@pytest.mark.parametrize("how", ["link", "back", "forward"])
def test_find_starts_from_what_is_shown_after_a_link_back_or_forward(make, how):
    """The browser's own moves (a link followed, Back, Forward) forget the last match too: the
    next Find starts from the section now shown, not from the one left."""
    dlg = make()
    dlg.find_edit.setText("the")                        # in every section
    if how == "back":
        dlg.go_to("lists")
        QApplication.processEvents()
    elif how == "forward":
        dlg.go_to("lists")
        QApplication.processEvents()
        dlg.btn_back.click()
        QApplication.processEvents()
    assert dlg.find_text()
    left_at = dlg.match.selectionStart()
    if how == "link":
        dlg.text.setSource(dlg.text.page_url("lists"))  # what a followed link does
    else:
        (dlg.btn_back if how == "back" else dlg.btn_forward).click()
    QApplication.processEvents()
    shown_from = _shown_from(dlg)
    assert abs(shown_from - left_at) > 2000, (shown_from, left_at)    # far from the last match
    assert dlg.find_text()
    assert shown_from <= dlg.match.selectionStart() < shown_from + 2000, (shown_from, left_at)


def test_find_says_not_found_and_hides_it_when_the_text_changes(make):
    dlg = make()
    dlg.find_edit.setText("qqzzxx not in help")
    assert dlg.find_text() is False
    assert not dlg.find_note.isHidden()
    assert dlg.text.extraSelections() == []
    QTest.keyClicks(dlg.find_edit, "y")
    assert dlg.find_note.isHidden()


def test_find_finds_hebrew(make):
    dlg = make(lang="he")
    dlg.find_edit.setText("חיפוש")
    assert dlg.find_text()
    assert dlg.match.selectedText() == "חיפוש"


def test_enter_in_the_find_box_finds_and_never_closes_help(make):
    dlg = make()
    dlg.find_edit.setText("responsa")
    QTest.keyClick(dlg.find_edit, Qt.Key.Key_Return)
    first = dlg.match.selectionStart()
    assert dlg.isVisible() and dlg.text.extraSelections()
    QTest.keyClick(dlg.find_edit, Qt.Key.Key_Return)
    second = dlg.match.selectionStart()
    assert second > first
    QTest.keyClick(dlg.find_edit, Qt.Key.Key_Return, Qt.KeyboardModifier.ShiftModifier)
    assert dlg.match.selectionStart() == first
    assert dlg.isVisible()


def test_escape_empties_the_find_box_first_then_closes(make):
    dlg = make()
    dlg.find_edit.setText("responsa")
    assert dlg.find_text()
    QTest.keyClick(dlg.find_edit, Qt.Key.Key_Escape)
    assert dlg.find_edit.text() == "" and dlg.isVisible()
    assert dlg.text.extraSelections() == []
    QTest.keyClick(dlg.find_edit, Qt.Key.Key_Escape)
    assert not dlg.isVisible()


def test_the_find_and_text_size_keys(make):
    dlg = make(show=False)
    keys = {s.key().toString() for s in dlg.findChildren(QShortcut)}
    for standard in (QKeySequence.StandardKey.Find, QKeySequence.StandardKey.FindNext,
                     QKeySequence.StandardKey.FindPrevious, QKeySequence.StandardKey.ZoomIn,
                     QKeySequence.StandardKey.ZoomOut):
        assert QKeySequence(standard).toString() in keys
    assert "Ctrl+=" in keys
    dlg.show()
    dlg.focus_find()
    QApplication.processEvents()
    assert dlg.find_edit.hasFocus() or QApplication.focusWidget() is dlg.find_edit


def test_the_missing_file_notice_has_no_history_and_no_contents(make):
    dlg = make(path="Z:/no/such/Help.html")
    assert "could not be loaded" in dlg.text.toPlainText()
    dlg.go_to("search")                                 # no error, no history
    assert not dlg.btn_back.isEnabled()
    assert dlg.contents.topLevelItemCount() == 0
    assert not dlg.btn_contents.isVisible() and not dlg.contents.isVisible()


# --------------------------------------------------------------------------- show_help

@pytest.fixture
def owner(config):
    widget = QWidget()
    yield widget
    window = getattr(widget, "_help_window", None)
    if window is not None:
        window.close()
    widget.deleteLater()
    QApplication.processEvents()


def test_show_help_keeps_one_window_beside_the_program(owner):
    first = hw.show_help(owner, "Help", HELP, lang="en")
    QApplication.processEvents()
    assert first.isVisible() and not first.isModal()
    assert QApplication.activeModalWidget() is None     # the program stays usable

    again = hw.show_help(owner, "Help", HELP, anchor="responsa", lang="en")
    QApplication.processEvents()
    assert again is first and _fragment(first) == "responsa"
    assert first.btn_back.isEnabled()                   # Back returns to where the reader was

    first.close()
    reopened = hw.show_help(owner, "Help", HELP, anchor="search", lang="en")
    QApplication.processEvents()
    assert reopened is first and reopened.isVisible() and _fragment(reopened) == "search"


def test_show_help_builds_help_again_in_a_new_language(owner):
    english = hw.show_help(owner, "Help", HELP, lang="en")
    hebrew = hw.show_help(owner, "Help", HELP, lang="he")
    QApplication.processEvents()
    assert hebrew is not english and hebrew.lang == "he" and owner._help_window is hebrew


def test_inside_a_modal_dialog_help_opens_modal_over_it(owner, monkeypatch):
    modal = QDialog()
    shown = []
    monkeypatch.setattr(hw.QApplication, "activeModalWidget", staticmethod(lambda: modal))
    monkeypatch.setattr(hw.HelpDialog, "exec", lambda self: shown.append(self.parent()) or 0)
    try:
        hw.show_help(owner, "Help", HELP, anchor="lab", lang="en")
        assert shown == [modal]
        assert getattr(owner, "_help_window", None) is None
    finally:
        modal.deleteLater()


def _wait(condition, ms):
    """Process events until ``condition()`` holds; its last value (PyQt6 has no qWaitFor)."""
    import time
    end = time.monotonic() + ms / 1000
    while not condition() and time.monotonic() < end:
        QApplication.processEvents()
        time.sleep(0.01)
    QApplication.processEvents()
    return condition()


def _active(window, ms=3000):
    """Wait for ``window`` to be the active window; False when it never is."""
    return _wait(lambda: QApplication.activeWindow() is window, ms)


def _escape_closes(dialog):
    """Esc, as the reader presses it, reaches ``dialog`` and closes it."""
    QTest.keyClick(QApplication.focusWidget() or dialog, Qt.Key.Key_Escape)
    return _wait(lambda: not dialog.isVisible(), 2000)


def test_closing_help_gives_the_focus_back_to_the_window_it_came_from(owner):
    """From a window of its own (the Joins Lab): after Help, Esc closes that window again."""
    owner.show()
    dialog = QDialog(owner)
    dialog.show()
    dialog.activateWindow()
    if not _active(dialog):
        pytest.skip("a window cannot become active on this platform")
    shown = hw.show_help(owner, "Help", HELP, anchor="joins-lab", lang="en")
    assert _active(shown)
    shown.reject()                                      # Esc in Help, or its X
    assert _active(dialog), QApplication.activeWindow()
    assert _escape_closes(dialog)
    owner.hide()


def test_closing_help_over_a_modal_dialog_gives_it_the_focus_back(owner):
    """From a modal dialog (Settings, Pick from the shelf): Help opens modal over it, and after
    Help, Esc closes the dialog again."""
    from PyQt6.QtCore import QTimer
    owner.show()
    modal = QDialog(owner)
    modal.setModal(True)
    modal.show()
    modal.activateWindow()
    if not _active(modal):
        pytest.skip("a window cannot become active on this platform")
    closed = []

    def close_help():
        # As the reader's Esc: once Help is the active window. Its activation can arrive after
        # it is shown (offscreen, on Linux): closed before that, nothing was active to give back.
        help_dialog = QApplication.activeModalWidget()
        if isinstance(help_dialog, hw.HelpDialog) and QApplication.activeWindow() is help_dialog:
            closed.append(help_dialog)
            help_dialog.reject()
        else:
            QTimer.singleShot(50, close_help)

    QTimer.singleShot(50, close_help)
    hw.show_help(owner, "Help", HELP, anchor="settings", lang="en")   # returns when Help closes
    assert closed
    assert _active(modal), QApplication.activeWindow()
    assert _escape_closes(modal)
    owner.hide()


def test_the_main_window_opens_help_through_show_help(monkeypatch):
    import genizah_app
    calls = []
    monkeypatch.setattr(genizah_app, "show_help",
                        lambda owner, title, path, anchor=None, lang="en": calls.append((owner, path, anchor, lang)))
    monkeypatch.setattr(genizah_app.startup_tips, "mark_used", lambda name: None)
    me = SimpleNamespace()
    genizah_app.GenizahGUI.open_help_center(me, anchor="search")
    assert calls == [(me, genizah_app.Config.HELP_FILE, "search", genizah_app.CURRENT_LANG)]


@pytest.mark.parametrize("lang", ["en", "he"])
def test_the_pictures_are_drawn_and_a_press_opens_one_by_itself(make, monkeypatch, lang):
    for switch in ("IMAGE_SCALE_ENABLED", "GAP_TOOL_ENABLED"):      # six are of what these show
        monkeypatch.setenv(switch, "1")
    opened = []
    monkeypatch.setattr(hw.QDesktopServices, "openUrl", lambda url: opened.append(url) or True)
    dlg = make(lang)
    dlg.go_to("results")
    here = dlg.text.source()
    addresses = [name for name in re.findall(r'<img src="([^"]+)"', dlg.text.html)]
    assert len(addresses) == 8 and all(f"-{lang}." in name for name in addresses)
    for name in addresses:
        url = dlg.text.page_url().resolved(QUrl(name))
        assert not QImage.fromData(bytes(dlg.text.loadResource(QTextDocument.ResourceType.ImageResource, url))).isNull(), name
    dlg.text.setSource(QUrl(addresses[0]))
    assert [url.fileName() for url in opened] == [os.path.basename(addresses[0])] and dlg.text.source() == here
