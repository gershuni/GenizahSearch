# -*- coding: utf-8 -*-
"""The button roles on real widgets, painted: what ``tests/test_desktop_theme.py`` reads as text.

The fault the roles answer was on the screen, not in the code: a button with a literal background
kept that background when it was disabled, so Search looked ready on a start without data. So
these tests read painted pixels, under the Fusion style, as the program runs.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import gc
import os
from types import SimpleNamespace
from unittest.mock import MagicMock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtGui import QColor  # noqa: E402
from PyQt6.QtWidgets import (  # noqa: E402
    QApplication, QDialog, QFrame, QHBoxLayout, QLabel, QPushButton, QSpinBox, QTextEdit, QWidget)

import genizah_app as app  # noqa: E402
from desktop import (  # noqa: E402
    corrections_ui, reading_desk_puzzles, result_dialog, theme, update_ui)
from desktop.widgets.icons import without_icon  # noqa: E402
from genizah_core import tr  # noqa: E402
from shared.reading_desk_model import ReadingDeskState  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _set_style(name):
    """``setStyle`` walks every live widget, and a test's window left for the cyclic GC (the
    search tab's) could be freed in the middle of that walk: a segmentation fault in this fixture
    (the GUI lane under WSL; every run with the GC made to run often, on master as well). Collect
    first, and no collection during the walk."""
    gc.collect()
    gc.disable()
    try:
        _APP.setStyle(name)
    finally:
        gc.enable()


@pytest.fixture(autouse=True)
def themed():
    """Fusion and the theme, as `genizah_app.py` sets them at start. Yields the shades in use."""
    before_style, before_scheme = _APP.style().objectName(), dict(theme._scheme)
    _set_style("Fusion")
    theme.apply(_APP)
    yield theme.shades(theme._scheme["dark"])
    theme._scheme.update(before_scheme)
    _set_style(before_style)


def _settle():
    for _ in range(5):
        QApplication.processEvents()


def _shown(widget, width=400, height=120):
    if QApplication.platformName() != "offscreen":
        widget.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    widget.resize(width, height)
    widget.show()
    widget.activateWindow()            # offscreen: the window can take the keyboard focus
    _settle()
    return widget


def _pause(w, state):
    """The window's own pause states: the fixture's window stubs the method out."""
    app.GenizahGUI._apply_pause_state(w, w._pause_search, state)


def _face(button) -> str:
    """The colour of a glyph button's face, read above its glyph."""
    image = button.grab().toImage()
    return image.pixelColor(image.width() // 2, theme.BORDER + 1).name()


def _fill(button) -> str:
    """The colour of the button's face, read beside its label."""
    image = button.grab().toImage()
    return image.pixelColor(theme.RADIUS + theme.FOCUS_BORDER + 1, image.height() // 2).name()


def _main() -> str:
    """The main button's fill in the scheme the windows have now."""
    return theme.shades(theme._scheme["dark"]).primary_bg


@pytest.fixture
def host():
    """A window with a row of buttons: plain, and one of each role."""
    box = QWidget()
    row = QHBoxLayout(box)
    box.plain = QPushButton("Plain")
    box.primary, box.danger, box.quiet = QPushButton("Search"), QPushButton("Stop"), QPushButton("Cancel")
    box.toggle = QPushButton("Off")
    box.toggle.setCheckable(True)
    for button, role in ((box.primary, theme.PRIMARY_ROLE), (box.danger, theme.DANGER_ROLE),
                         (box.quiet, theme.QUIET_ROLE), (box.toggle, theme.TOGGLE_ROLE)):
        theme.set_role(button, role)
    for button in (box.plain, box.primary, box.danger, box.quiet, box.toggle):
        row.addWidget(button)
    box.plain.setFocus()               # the focus look is tested on its own
    _shown(box)
    yield box
    box.close()
    box.deleteLater()


# -- the roles, painted --------------------------------------------------------------------------

def test_each_role_paints_its_colour(host, themed):
    assert _fill(host.primary) == _main()
    assert _fill(host.danger) == theme.DANGER
    assert _fill(host.quiet) == themed.quiet_bg


@pytest.mark.parametrize("role", theme.ROLES)
def test_a_disabled_button_paints_grey_whatever_its_role(host, themed, role):
    """The fault itself: Search stayed green when it could not be pressed."""
    button = getattr(host, role)
    at_rest = _fill(button)
    button.setEnabled(False)
    _settle()
    assert _fill(button) == themed.disabled_bg != at_rest
    assert button.palette().buttonText().color() == QColor(themed.disabled_text)
    button.setEnabled(True)
    _settle()
    assert _fill(button) == at_rest


def test_changing_the_role_of_a_shown_button_repaints_it(host):
    """Search becoming Stop and back: without the second polish the button keeps the look of
    the role it was first given."""
    theme.set_role(host.primary, theme.DANGER_ROLE)
    _settle()
    assert _fill(host.primary) == theme.DANGER
    theme.set_role(host.primary, theme.PRIMARY_ROLE)
    _settle()
    assert _fill(host.primary) == _main()


def test_a_property_set_without_set_role_does_not_repaint(host):
    """Why `set_role` exists: Qt reads the property when the button is polished, not after."""
    host.primary.setProperty(theme.ROLE_PROPERTY, theme.DANGER_ROLE)
    _settle()
    assert _fill(host.primary) == _main()


def test_a_button_without_a_role_is_left_alone(host):
    lone = QPushButton("Plain")
    assert host.plain.sizeHint() == lone.sizeHint()
    assert _fill(host.plain) not in (_main(), theme.DANGER)
    assert not host.plain.font().bold()
    assert host.plain.styleSheet() == ""


def _drawn_by(widget) -> str:
    return widget.style().metaObject().className()


def test_only_the_role_buttons_are_drawn_through_the_stylesheet(host):
    """Why the sheet is on each role button and not on the application: with any application
    stylesheet Qt draws every widget through its stylesheet style, which sizes a spin box
    differently from Fusion even when no rule names it. A widget without a role is still drawn,
    and sized, by Fusion itself."""
    assert _APP.styleSheet() == ""
    fusion = _drawn_by(_APP)
    spin = QSpinBox(host)
    spin.ensurePolished()
    assert _drawn_by(spin) == _drawn_by(host.plain) == _drawn_by(host) == fusion
    for button in (host.primary, host.danger, host.quiet):
        assert _drawn_by(button) != fusion
    assert spin.sizeHint() == QSpinBox().sizeHint()


def test_a_theme_switch_repaints_the_role_buttons(host):
    """Windows switching its app theme while the program is open."""
    host.danger.setEnabled(False)
    for dark in (True, False):
        theme._use(_APP, dark)
        _settle()
        tones = theme.shades(dark)
        assert _fill(host.quiet) == tones.quiet_bg
        assert _fill(host.danger) == tones.disabled_bg
        assert _fill(host.primary) == _main()
        assert host.plain.styleSheet() == ""


def test_the_main_and_the_stop_button_are_bold_and_the_quiet_one_is_not(host):
    assert host.primary.font().bold() and host.danger.font().bold()
    assert not host.quiet.font().bold()


# -- sizes ---------------------------------------------------------------------------------------

def test_a_role_button_is_as_tall_as_the_fusion_button_beside_it_and_no_narrower(host):
    for button in (host.primary, host.danger, host.quiet):
        assert button.sizeHint().height() == host.plain.sizeHint().height(), button.text()
        assert button.width() >= theme.BUTTON_MIN_WIDTH
        assert button.height() == host.plain.height()


def test_the_floor_is_the_buttons_own_least_width_and_only_for_a_short_label(host):
    """No rule of the stylesheet names a width (`theme._fit_width` says why)."""
    floor = theme.BUTTON_MIN_WIDTH
    for button in (host.primary, host.danger, host.quiet):
        assert button.minimumWidth() == (floor if button.sizeHint().width() < floor else 0), button.text()
    assert host.danger.minimumWidth() == floor                     # "Stop": a short label
    long_one = QPushButton("A label that asks for more than the floor")
    theme.set_role(long_one, theme.QUIET_ROLE)
    assert long_one.sizeHint().width() > floor and long_one.minimumWidth() == 0
    theme.clear_role(host.danger)                                  # and the floor goes with the role
    _settle()
    assert host.danger.minimumWidth() == 0
    assert host.danger.sizeHint() == QPushButton(host.danger.text()).sizeHint()


def test_a_crowded_row_does_not_cut_a_role_buttons_label():
    """A least width that is set is the width a crowded row squeezes a button to. With the floor
    as a `min-width` of the stylesheet, Advanced Scoring was cut to 80 px in Lab Mode's panel.
    A role button with a longer label has no least width set, so it keeps its label, like the
    Fusion button it replaced."""
    box = QWidget()
    row = QHBoxLayout(box)
    filler = QLabel("x" * 120)
    filler.setMinimumWidth(10)                                     # the one that may give way
    button = QPushButton("Advanced Scoring and then some")
    theme.set_role(button, theme.QUIET_ROLE)
    row.addWidget(filler)
    row.addWidget(button)
    _shown(box, 200, 60)                                           # far less than the row asks for
    try:
        assert button.sizeHint().width() > theme.BUTTON_MIN_WIDTH
        assert button.width() >= button.sizeHint().width()
    finally:
        box.close()
        box.deleteLater()


def test_taking_the_focus_changes_the_border_and_not_the_size(host, themed):
    before = host.primary.sizeHint()
    edge = host.primary.grab().toImage().pixelColor(host.primary.width() // 2, 0).name()
    host.primary.setFocus()
    _settle()
    if not host.primary.hasFocus() and QApplication.platformName() != "offscreen":
        pytest.skip("a window kept off the screen takes no keyboard focus here")
    assert host.primary.hasFocus()
    assert host.primary.sizeHint() == before
    ring = host.primary.grab().toImage().pixelColor(host.primary.width() // 2, 0).name()
    assert edge == themed.primary_border and ring == themed.primary_focus


def test_a_narrow_button_may_be_narrower_than_the_floor(host):
    wide = host.danger.sizeHint().width()
    theme.set_role(host.danger, theme.DANGER_ROLE, narrow=True)
    _settle()
    assert host.danger.sizeHint().width() < wide
    assert host.danger.minimumWidth() < theme.BUTTON_MIN_WIDTH
    theme.set_role(host.danger, theme.PRIMARY_ROLE)          # the role changes, narrow stays
    _settle()
    assert host.danger.minimumWidth() < theme.BUTTON_MIN_WIDTH


# -- a role button inside a bar that has colours of its own -----------------------------------------

def test_a_bars_own_colours_do_not_reach_the_role_button_inside_it(themed):
    """The bars' colours are a stylesheet with no selector, which reaches every child. The role
    button's sheet is its own, and a widget's own sheet wins over a parent's."""
    bar = QFrame()
    bar.setStyleSheet("background-color: #d1ecf1; color: #0c5460; border-bottom: 1px solid #bee5eb;")
    row = QHBoxLayout(bar)
    label, button = QLabel("A new version"), QPushButton("Download")
    theme.set_role(button, theme.PRIMARY_ROLE)
    row.addWidget(label)
    row.addWidget(button)
    _shown(bar)
    try:
        assert _fill(button) == _main()
        assert button.palette().buttonText().color() == QColor(themed.primary_text)
        assert label.palette().windowText().color() == QColor("#0c5460")
        assert bar.grab().toImage().pixelColor(2, 2).name() == "#d1ecf1"
        button.setEnabled(False)
        _settle()
        assert _fill(button) == themed.disabled_bg
    finally:
        bar.close()
        bar.deleteLater()


@pytest.mark.parametrize("make, name", [
    (lambda: update_ui.UpdateNotificationBar(), "btn_download"),
    (lambda: update_ui.WhatsNewBar(), "btn_learn_more"),
    (lambda: update_ui.TelemetryConsentBar(), "btn_enable"),
])
def test_the_main_button_of_each_bar_is_the_one_main_colour(make, name):
    bar = make()
    _shown(bar, 900, 40)
    try:
        button = getattr(bar, name)
        assert theme.role_of(button) == theme.PRIMARY_ROLE
        assert button.styleSheet() == theme.build_stylesheet(theme._scheme["dark"])
        assert _fill(button) == _main()
    finally:
        bar.close()
        bar.deleteLater()


# -- the Search tab as the app builds it ---------------------------------------------------------

def test_search_is_the_main_action_and_fills_its_slot(search_tab):  # noqa: F811
    w, _panel = search_tab
    _pause(w, 'hidden')
    _settle()
    assert theme.role_of(w.btn_search) == theme.PRIMARY_ROLE
    assert w.btn_search.styleSheet() == theme.build_stylesheet(theme._scheme["dark"])
    assert w.btn_search.font().bold()
    assert w.search_btn_box.width() >= app.SEARCH_SLOT_W
    assert w.btn_search.width() == w.search_btn_box.width()
    assert w.btn_search.height() == QPushButton(tr("Search")).sizeHint().height()   # a Fusion button's
    w.btn_search.setEnabled(True)
    _settle()
    assert _fill(w.btn_search) == _main()


def test_search_looks_disabled_until_there_is_something_to_search(search_tab, themed):  # noqa: F811
    """A start without data: the button is disabled and has to look it."""
    w, _panel = search_tab
    w.btn_search.setEnabled(False)
    _settle()
    assert _fill(w.btn_search) == themed.disabled_bg


def test_stop_is_the_danger_role_at_one_weight_and_shares_the_slot_with_pause(search_tab):  # noqa: F811
    """As a run starts: the label, the role, and Pause shown beside it. The slot keeps its
    width, the two buttons do not overlap, and Stop is as bold as Search was."""
    w, _panel = search_tab
    w.btn_search.setEnabled(True)
    _pause(w, 'hidden')
    _settle()
    slot = w.search_btn_box.width()
    assert w.btn_search.width() == slot
    w.btn_search.setText(tr("Stop"))
    theme.set_role(w.btn_search, theme.DANGER_ROLE)
    _pause(w, 'pause')
    w.btn_search_pause.setVisible(True)
    _settle()
    assert w.search_btn_box.width() == slot
    assert w.btn_search_pause.width() == app.PAUSE_BTN_W
    assert w.btn_search.width() + 2 + app.PAUSE_BTN_W == slot
    assert not w.btn_search.geometry().intersects(w.btn_search_pause.geometry())
    assert w.btn_search.width() >= w.btn_search.sizeHint().width() - 2 * theme.NARROW_PADDING_H
    assert w.btn_search.font().bold() and _fill(w.btn_search) == theme.DANGER

    _pause(w, 'hidden')                                            # and back, as reset_ui does
    w.btn_search.setText(tr("Search"))
    theme.set_role(w.btn_search, theme.PRIMARY_ROLE)
    _settle()
    assert w.btn_search.width() == slot and w.btn_search.font().bold()
    assert _fill(w.btn_search) == _main()


def test_resume_is_the_main_action_and_pause_keeps_its_orange(search_tab, themed):  # noqa: F811
    """The glyph button beside Stop: Resume is the main colour, Pause its own orange, and a
    theme switch while it reads Pause does not hand it the role's look again."""
    w, _panel = search_tab
    w.btn_search.setEnabled(True)
    w.btn_search.setText(tr("Stop"))
    theme.set_role(w.btn_search, theme.DANGER_ROLE)
    pause = w.btn_search_pause
    try:
        _pause(w, 'resume')
        _settle()
        assert theme.role_of(pause) == theme.PRIMARY_ROLE and _face(pause) == _main()
        assert pause.minimumWidth() == pause.width() == app.PAUSE_BTN_W     # the role leaves its width alone
        assert w.btn_search.width() + 2 + app.PAUSE_BTN_W == w.search_btn_box.width()
        assert not w.btn_search.geometry().intersects(pause.geometry())

        _pause(w, 'pause')
        _settle()
        orange = QColor(_face(pause))                              # Fusion shades the literal #e67e22
        assert theme.role_of(pause) is None and pause.styleSheet().count("#e67e22") == 1
        assert 15 <= orange.hue() <= 40 and orange.name() != _main()
        theme._use(_APP, not theme._scheme["dark"])
        _settle()
        assert _face(pause) == orange.name()
        assert pause.width() == app.PAUSE_BTN_W

        _pause(w, 'resume')                                        # paused again after the switch
        _settle()
        assert _face(pause) == _main() and pause.width() == app.PAUSE_BTN_W
        pause.setEnabled(False)
        _settle()
        assert _face(pause) == theme.shades(theme._scheme["dark"]).disabled_bg
    finally:
        pause.setEnabled(True)
        _pause(w, 'hidden')
        w.btn_search.setText(tr("Search"))
        theme.set_role(w.btn_search, theme.PRIMARY_ROLE)


# -- the red and the grey buttons, where the app builds them -----------------------------------------

def test_advanced_scoring_is_the_quiet_role_and_keeps_its_label_in_a_crowded_panel(themed):
    """Lab Mode's panel is a full row of controls: in a window 1400 px wide the row is short of
    room, and the button must not be the one that is cut."""
    host = QWidget()
    row = QHBoxLayout(host)
    panel = app.LabPanel(host, 'search')
    row.addWidget(panel)
    panel.setVisible(True)
    _shown(host, 300, 60)                                          # the row's own least width decides
    try:
        button = panel.btn_scoring
        assert theme.role_of(button) == theme.QUIET_ROLE and not button.font().bold()
        assert _fill(button) == themed.quiet_bg
        assert button.width() >= button.sizeHint().width()
        panel.setEnabled(False)                                    # Lab Mode without its index
        _settle()
        assert _fill(button) == themed.disabled_bg
    finally:
        host.close()
        host.deleteLater()


def _edit_button():
    """Browse's Edit as create_browse_tab builds it: the words, and the drawn icon."""
    from desktop.widgets.icons import set_icon
    button = QPushButton(without_icon(tr("✏️ Edit")))
    set_icon(button, "edit")
    return button


def _edit_host():
    """What Browse's edit-mode methods read of the window, with real widgets."""
    host = QWidget()
    row = QHBoxLayout(host)
    w = SimpleNamespace(
        host=host, corrections_client=SimpleNamespace(is_logged_in=lambda: True),
        current_browse_sid="990000000000000", browse_edit_mode=False, browse_original_text="",
        browse_text=QTextEdit(), palette=host.palette, browse_edit_bar=QWidget(),
        browse_edit_status=QLabel(), btn_b_save_draft=QPushButton("Save"),
        btn_b_save_correction=QPushButton("Submit"), btn_b_edit=_edit_button(),
        _browse_on_text_changed=lambda: None)
    w._browse_cancel_edit = lambda: app.GenizahGUI._browse_cancel_edit(w)
    for widget in (w.btn_b_edit, w.browse_edit_bar, w.browse_edit_status, w.browse_text):
        row.addWidget(widget)
    return w


def test_exit_edit_is_the_danger_role_and_edit_is_a_plain_button_again(themed):
    """Both ways out of edit mode give the role back: Edit is the Fusion button it was."""
    w = _edit_host()
    edit = w.btn_b_edit
    _shown(w.host, 700, 200)
    try:
        at_rest, plain = edit.sizeHint(), _fill(edit)
        for leave in (app.GenizahGUI._browse_exit_edit_mode,       # after a correction was sent
                      app.GenizahGUI._browse_toggle_edit_mode):    # the button again: cancel
            app.GenizahGUI._browse_toggle_edit_mode(w)
            _settle()
            assert w.browse_edit_mode and edit.text() == without_icon(tr("❌ Exit Edit"))
            assert edit.icon().name() == "close"
            assert theme.role_of(edit) == theme.DANGER_ROLE and _fill(edit) == theme.DANGER
            assert edit.font().bold() and edit.width() >= edit.sizeHint().width()
            leave(w)
            _settle()
            assert not w.browse_edit_mode and edit.text() == without_icon(tr("✏️ Edit"))
            assert edit.icon().name() == "edit"
            assert theme.role_of(edit) is None and edit.styleSheet() == ""
            assert edit.minimumWidth() == 0 and edit.sizeHint() == at_rest
            assert _fill(edit) == plain and not edit.font().bold()
    finally:
        w.host.close()
        w.host.deleteLater()


def test_clear_all_is_the_danger_role_at_the_height_its_row_gives_it(themed):
    """Browse by Identification's row of filters: the app's own lines, on a bare button."""
    button = QPushButton(tr("Clear All"))
    button.setFixedHeight(26)
    theme.set_role(button, theme.DANGER_ROLE)
    _shown(button, 80, 26)
    try:
        assert button.height() == 26 and button.width() >= theme.BUTTON_MIN_WIDTH
        assert _fill(button) == theme.DANGER
    finally:
        button.close()
        button.deleteLater()


def test_a_discoverys_own_buttons_are_one_height_and_only_delete_is_filled(themed):
    """Edit, Delete, Pin and Hide, as their author who is also an admin sees them."""
    discovery = SimpleNamespace(
        id=1, discovery_type='discovery', is_answered=False, author_id='u1', is_pinned=False,
        is_hidden=False, title='A leaf of the same codex', content='The hands agree.',
        is_anonymous=False, author_full_name='A reader', author_username='reader', created_at=None,
        shelfmark='T-S 12.123', page_number=1, additional_shelfmarks=[], upvotes=3, downvotes=0,
        response_count=0, user_vote=None)
    client = MagicMock()
    client.is_logged_in.return_value = True
    client.current_user = SimpleNamespace(id='u1', role='admin', username='reader')
    client.get_discovery.return_value = discovery
    client.get_discovery_responses.return_value = []
    dlg = corrections_ui.DiscoveryDetailDialog(None, client, 1)
    _shown(dlg, 700, 600)
    try:
        delete = dlg.btn_delete
        assert theme.role_of(delete) == theme.DANGER_ROLE and _fill(delete) == theme.DANGER
        for name in ("btn_edit", "btn_pin", "btn_hide"):
            button = getattr(dlg, name)
            assert theme.role_of(button) == theme.QUIET_ROLE, name
            assert _fill(button) == themed.quiet_bg, name
            assert button.height() == delete.height(), name
            assert button.width() >= max(button.sizeHint().width(), theme.BUTTON_MIN_WIDTH), name
    finally:
        dlg.close()
        dlg.deleteLater()


# -- the other buttons that had a colour of their own --------------------------------------------
def test_rebuild_is_the_quiet_role_beside_advanced_scoring(themed):
    host = QWidget()
    row = QHBoxLayout(host)
    panel = app.LabPanel(host, 'search')
    row.addWidget(panel)
    panel.setVisible(True)
    _shown(host, 300, 60)
    try:
        rebuild = panel.btn_rebuild
        assert theme.role_of(rebuild) == theme.QUIET_ROLE and not rebuild.font().bold()
        assert _fill(rebuild) == themed.quiet_bg
        assert rebuild.height() == panel.btn_scoring.height()
        assert rebuild.width() >= rebuild.sizeHint().width()
        panel.setEnabled(False)                                    # it stayed orange before
        _settle()
        assert _fill(rebuild) == themed.disabled_bg
    finally:
        host.close()
        host.deleteLater()


def test_the_sync_windows_three_choices_are_plain_buttons_as_skip_is(monkeypatch):
    """Download, Upload and Merge are equal choices: none is the main action, and none has a
    colour or a height of its own. The window's own method builds them."""
    captured = []

    class Dialog(QDialog):
        def exec(self):
            captured.append(self)
            return 0

    monkeypatch.setattr(app, "QDialog", Dialog)
    host = QWidget()
    app.GenizahGUI._show_lists_sync_dialog(
        host, [{"name": "L", "item_count": 1}], [{"name": "C", "item_count": 2}], None)
    dlg = _shown(captured[0], 500, 200)
    try:
        buttons = {b.text(): b for b in dlg.findChildren(QPushButton)}
        skip = buttons[tr("Skip")]
        for label in ("Download from Cloud", "Upload to Cloud", "Merge Both"):
            button = buttons[tr(label)]
            assert button.styleSheet() == "" and theme.role_of(button) is None, label
            assert _drawn_by(button) == _drawn_by(skip), label
            assert button.height() == skip.height(), label
    finally:
        dlg.close()
        host.deleteLater()


def test_add_comment_is_the_main_action_of_the_comments_window(themed):
    client = MagicMock()
    client.is_server_available.return_value = True
    client.get_comments_for_document.return_value = []
    dlg = corrections_ui.CommentsViewerDialog(None, client, document_id='990000000000000',
                                              shelfmark='T-S 12.123')
    _shown(dlg, 500, 400)
    try:
        add = dlg.btn_add_comment
        assert theme.role_of(add) == theme.PRIMARY_ROLE and _fill(add) == _main()
        assert add.height() == dlg.btn_close.height()
        assert theme.role_of(dlg.btn_refresh) is None and theme.role_of(dlg.btn_close) is None
    finally:
        dlg.close()
        dlg.deleteLater()


def _open_in_puzzle(root):
    button, = [b for b in root.findChildren(QPushButton) if b.text() == tr("Open in Puzzle")]
    return button


def test_open_in_puzzle_is_the_quiet_role_inside_the_feeds_coloured_frame(themed):
    """The frame around a puzzle join styles everything inside it, a button too. The role is the
    button's own stylesheet, so its look is the role's and not the frame's."""
    client = MagicMock()
    client.get_discovery_stats.return_value = {}
    client.get_feed.return_value = ([corrections_ui.FeedItem(
        id='puzzle_join_7', item_type='puzzle_join', title='Two leaves of one letter',
        content_preview='T-S 12.123 + T-S AS 110.20')], 1)
    dlg = corrections_ui.DiscoveriesDialog(None, client)
    _shown(dlg, 900, 600)
    try:
        button = _open_in_puzzle(dlg)
        assert theme.role_of(button) == theme.QUIET_ROLE and _fill(button) == themed.quiet_bg
        assert button.width() >= max(button.sizeHint().width(), theme.BUTTON_MIN_WIDTH)
    finally:
        dlg.close()
        dlg.deleteLater()


def test_open_in_puzzle_is_the_quiet_role_on_a_community_join(themed):
    client = MagicMock()
    dlg = corrections_ui.JoinsDialog(None, client)
    dlg.document_id = '990000000000000'
    client.get_published_joins_for_fragment.return_value = [
        {'id': '7', 'title': 'Two leaves of one letter', 'author_name': 'A reader',
         'shelfmarks': ['T-S 12.123', 'T-S AS 110.20']}]
    dlg._load_community_joins()                                    # the window's own method
    _shown(dlg, 800, 550)
    try:
        button = _open_in_puzzle(dlg)
        assert theme.role_of(button) == theme.QUIET_ROLE and _fill(button) == themed.quiet_bg
        assert button.width() >= max(button.sizeHint().width(), theme.BUTTON_MIN_WIDTH)
    finally:
        dlg.close()
        dlg.deleteLater()


def test_open_file_and_its_location_are_plain_buttons_as_tall_as_their_row(monkeypatch):
    """The Manuscript Viewer on a My Library result: the two were blue and 4 px lower than the
    buttons beside them."""
    monkeypatch.setattr(result_dialog.ResultDialog, "load_result_by_index", lambda self, i: None)
    dlg = result_dialog.ResultDialog(MagicMock(), [{}], 0, MagicMock(), MagicMock())
    dlg.btn_rd_open_file.setVisible(True)
    dlg.btn_rd_open_file_location.setVisible(True)
    _shown(dlg, 1280, 800)
    try:
        beside = dlg.btn_add_to_list
        for name in ("btn_rd_open_file", "btn_rd_open_file_location"):
            button = getattr(dlg, name)
            assert button.isVisible(), name
            assert button.styleSheet() == "" and theme.role_of(button) is None, name
            assert button.height() == beside.height(), name
    finally:
        dlg.close()
        dlg.deleteLater()


def test_arrange_in_puzzle_is_the_main_action_of_a_desk_with_no_puzzle(themed):
    view = reading_desk_puzzles.PuzzleImagesView(ReadingDeskState(), known=[])
    _shown(view, 500, 400)
    try:
        button = view.findChild(QPushButton, 'rd-puzzle-arrange')
        assert theme.role_of(button) == theme.PRIMARY_ROLE and _fill(button) == _main()
        assert button.font().bold()
    finally:
        view.close()
        view.deleteLater()


def test_a_toggle_paints_off_and_on_and_keeps_its_width(themed):
    button = QPushButton("Translations OFF")
    button.setCheckable(True)
    theme.set_role(button, theme.TOGGLE_ROLE)
    box = QWidget()
    row = QHBoxLayout(box)
    row.addWidget(button)
    row.addStretch(1)
    _shown(box, 300, 60)
    try:
        width = button.width()
        assert _fill(button) == themed.quiet_bg
        button.setChecked(True)
        _settle()
        assert _fill(button) == themed.toggle_on_bg
        assert button.width() == width
        button.setChecked(False)
        _settle()
        assert _fill(button) == themed.quiet_bg
    finally:
        box.close()
        box.deleteLater()


def test_the_viewers_translations_buttons_are_toggles_as_tall_as_their_row(monkeypatch, themed):
    monkeypatch.setattr(result_dialog.ResultDialog, "load_result_by_index", lambda self, i: None)
    dlg = result_dialog.ResultDialog(MagicMock(), [{}], 0, MagicMock(), MagicMock())
    _shown(dlg, 1280, 800)
    try:
        for name in ("btn_rd_translations", "btn_compact_translations"):
            button = getattr(dlg, name)
            assert theme.role_of(button) == theme.TOGGLE_ROLE, name
            assert button.styleSheet() == theme.build_stylesheet(theme._scheme["dark"]), name
        assert dlg.btn_rd_translations.height() == dlg.btn_add_to_list.height()
        on = dlg.btn_rd_translations.isChecked()
        assert _fill(dlg.btn_rd_translations) == (themed.toggle_on_bg if on else themed.quiet_bg)
    finally:
        dlg.close()
        dlg.deleteLater()


def _box_in(widget, panel):
    from PyQt6.QtCore import QPoint, QRect
    return QRect(widget.mapTo(panel, QPoint(0, 0)), widget.size())


@pytest.mark.parametrize("rtl", [False, True], ids=["en", "he"])
def test_the_search_tab_has_no_translations_button_and_its_question_mark_is_in_the_corner(
        search_tab, rtl):  # noqa: F811
    """Its translations button stood out in row 2 more than anything a search needs (Settings has
    the switch); its "?" sat at row 2's far end, not in the corner as on the other tabs."""
    w, panel = search_tab
    panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft if rtl else Qt.LayoutDirection.LeftToRight)
    _settle()
    assert not hasattr(w, "btn_search_translations")
    labels = {b.text() for b in panel.findChildren(QPushButton)}
    assert not labels & {tr("Translations ON"), tr("Translations OFF")}
    help_btn = w.search_help_btn
    assert help_btn.text() == "?" and help_btn.isVisible()
    assert not w.search_row2.isAncestorOf(help_btn)
    row1, mark = _box_in(w.search_row1_container, panel), _box_in(help_btn, panel)
    assert row1.top() <= mark.center().y() <= row1.bottom()              # on row 1's line
    if rtl:
        assert mark.right() < row1.left() and mark.left() < 40           # the left end
    else:
        assert mark.left() > row1.right() and mark.right() > panel.width() - 40
    # PGP Tags empties row 1 but for the mode list: the "?" is outside it and stays.
    w.mode_combo.setCurrentIndex(w.MODE_PGP_TAGS)
    _settle()
    assert not w.query_input.isVisible()
    assert help_btn.isVisible()


def test_the_globe_refreshes_the_search_results_titles(window, monkeypatch):  # noqa: F811
    """Settings' Show translations and the Viewer's button reach the results through the globe's
    handler, now that the Search tab's own button, which refreshed them, is gone."""
    calls = []
    monkeypatch.setattr(window, "_refresh_search_titles", lambda: calls.append("titles"))
    monkeypatch.setattr(window, "_refresh_browse_extended_info", lambda **_k: None)
    monkeypatch.setattr(window, "_refresh_browse_title", lambda: None)
    monkeypatch.setattr(app, "save_app_config", lambda _values: None)
    window._browse_toggle_translations(True)
    assert calls == ["titles"]


def test_a_marked_tool_button_with_a_menu_paints_the_toggles_on_look(themed):
    from PyQt6.QtWidgets import QMenu, QToolButton
    button = QToolButton()
    button.setText("\U0001F517")
    button.setMinimumWidth(32)
    button.setPopupMode(QToolButton.ToolButtonPopupMode.MenuButtonPopup)
    button.setMenu(QMenu(button))
    box = QWidget()
    row = QHBoxLayout(box)
    row.addWidget(button)
    row.addStretch(1)
    native = button.sizeHint().height()
    theme.set_marked(button, False)
    _shown(box, 200, 60)
    try:
        off = button.size()
        assert _fill(button) == themed.quiet_bg
        assert off.height() == native                  # as tall as Fusion draws it
        theme.set_marked(button, True)
        _settle()
        assert _fill(button) == themed.toggle_on_bg
        assert button.size() == off                    # the row does not move
        theme.set_marked(button, False)
        _settle()
        assert _fill(button) == themed.quiet_bg
    finally:
        box.close()
        box.deleteLater()


def test_the_viewers_joins_start_off_and_cite_and_copy_link_are_plain(monkeypatch):
    monkeypatch.setattr(result_dialog.ResultDialog, "load_result_by_index", lambda self, i: None)
    dlg = result_dialog.ResultDialog(MagicMock(), [{}], 0, MagicMock(), MagicMock())
    _shown(dlg, 1280, 800)
    try:
        dark = theme._scheme["dark"]
        for name in ("btn_joins", "btn_compact_joins"):
            assert getattr(dlg, name).styleSheet() == theme.marked_sheet(True, dark, False), name
        for name in ("btn_cite", "btn_compact_cite", "btn_rd_copy_web"):
            assert getattr(dlg, name).styleSheet() == "", name
    finally:
        dlg.close()
        dlg.deleteLater()
