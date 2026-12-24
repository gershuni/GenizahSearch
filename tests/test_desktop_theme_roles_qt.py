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
    """The colour of the button's face, read beside its label, just inside the focus ring: a label
    as wide as the room its button gives it (the slot's Stop, as wide as its label needs at every
    text size) starts where the face was read further in."""
    image = button.grab().toImage()
    return image.pixelColor(theme.FOCUS_BORDER + 2, image.height() // 2).name()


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
    box.flat = QPushButton("Info")
    box.chip, box.chip_not, box.pill = QPushButton("1500-1600"), QPushButton("Left out"), QPushButton("Example")
    for button, role in ((box.primary, theme.PRIMARY_ROLE), (box.danger, theme.DANGER_ROLE),
                         (box.quiet, theme.QUIET_ROLE), (box.toggle, theme.TOGGLE_ROLE), (box.flat, theme.FLAT_ROLE),
                         (box.chip, theme.CHIP_ROLE), (box.chip_not, theme.CHIP_NOT_ROLE),
                         (box.pill, theme.PILL_ROLE)):
        theme.set_role(button, role)
    for button in (box.plain, box.primary, box.danger, box.quiet, box.toggle, box.flat, box.chip, box.chip_not,
                   box.pill):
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
    if role == theme.FLAT_ROLE:                     # it has no ground, at rest or disabled
        assert _fill(button) == at_rest
    else:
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
    """A start without data: the button is disabled and has to look it (no search runs: no Pause)."""
    w, _panel = search_tab
    _pause(w, 'hidden')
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
    theme.set_role(button, theme.FLAT_ROLE)
    return button


@pytest.fixture(autouse=True)
def _what_was_typed_is_dropped(monkeypatch):
    """The answer to the question Exit Edit asks (tests/test_edit_mode_page_change_qt.py)."""
    monkeypatch.setattr("desktop.edit_mode.ask_to_leave", lambda _window: "drop")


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
    w._browse_exit_edit_mode = lambda: app.GenizahGUI._browse_exit_edit_mode(w)
    w._browse_offer_edit = lambda *a, **k: app.GenizahGUI._browse_offer_edit(w, *a, **k)
    for widget in (w.btn_b_edit, w.browse_edit_bar, w.browse_edit_status, w.browse_text):
        row.addWidget(widget)
    return w


def test_exit_edit_is_the_danger_role_and_edit_is_a_flat_button_again(themed):
    """Both ways out of edit mode give the look back: Edit is the flat button it was."""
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
            # the way out says so, not "Enable edit mode"
            assert edit.toolTip() == without_icon(tr("❌ Exit Edit"))
            assert theme.role_of(edit) == theme.DANGER_ROLE and _fill(edit) == theme.DANGER
            assert edit.font().bold() and edit.width() >= edit.sizeHint().width()
            leave(w)
            _settle()
            assert not w.browse_edit_mode and edit.text() == without_icon(tr("✏️ Edit"))
            assert edit.icon().name() == "edit"
            assert edit.toolTip() == tr("Enable edit mode to make corrections")
            assert theme.role_of(edit) == theme.FLAT_ROLE
            assert edit.minimumWidth() == 0 and edit.sizeHint() == at_rest
            assert _fill(edit) == plain and not edit.font().bold()
    finally:
        w.host.close()
        w.host.deleteLater()


def test_browses_exit_edit_leaves_edit_mode_after_a_sign_out(themed):
    """Exit Edit is the one way out: signed out while editing (the account menu), it still leaves
    edit mode and gives the text back. Entering still asks for an account."""
    w = _edit_host()
    signed_in = {"yes": True}
    w.corrections_client = SimpleNamespace(is_logged_in=lambda: signed_in["yes"])
    w.browse_text.setPlainText("the page as it is")
    _shown(w.host, 700, 200)
    try:
        app.GenizahGUI._browse_toggle_edit_mode(w)
        assert w.browse_edit_mode
        w.browse_text.setPlainText("an edit that was not saved")
        signed_in["yes"] = False
        from unittest.mock import patch
        with patch("desktop.corrections_ui.QMessageBox") as warned:
            app.GenizahGUI._browse_toggle_edit_mode(w)            # Exit Edit, signed out
            assert not warned.called
            assert not w.browse_edit_mode and w.btn_b_edit.text() == without_icon(tr("✏️ Edit"))
            assert w.browse_text.toPlainText().strip().endswith("the page as it is")
            assert w.browse_text.isReadOnly() and theme.role_of(w.btn_b_edit) == theme.FLAT_ROLE
            app.GenizahGUI._browse_toggle_edit_mode(w)            # Edit, signed out: refused
            assert warned.called and not w.browse_edit_mode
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


# ── The Manuscript Viewer's Exit Edit, as Browse's ───────────────────────────────────────────────

def _viewer_in_edit_mode(monkeypatch):
    monkeypatch.setattr(result_dialog.ResultDialog, "load_result_by_index", lambda self, i: None)
    dlg = result_dialog.ResultDialog(MagicMock(), [{}], 0, MagicMock(), MagicMock())
    _shown(dlg, 1280, 800)
    dlg.text_ms.setPlainText("the page as it is")
    return dlg


def test_the_viewers_edit_reads_exit_edit_in_red_and_gives_the_text_back(monkeypatch, themed):
    dlg = _viewer_in_edit_mode(monkeypatch)
    edit = dlg.btn_rd_edit
    try:
        assert not hasattr(dlg, "btn_rd_cancel_edit")           # Exit Edit is the way out
        at_rest = _fill(edit)
        edit.click()
        _settle()
        assert dlg._rd_edit_mode and edit.text() == without_icon(tr("❌ Exit Edit"))
        assert edit.icon().name() == "close"
        # shortened to its icon, the tooltip names the way out
        assert edit.toolTip() == without_icon(tr("❌ Exit Edit"))
        assert theme.role_of(edit) == theme.DANGER_ROLE and _fill(edit) == theme.DANGER
        assert not dlg.text_ms.isReadOnly()
        dlg.text_ms.setPlainText("an edit that was not saved")
        edit.click()
        _settle()
        assert not dlg._rd_edit_mode and edit.text() == without_icon(tr("✏️ Edit"))
        assert edit.icon().name() == "edit"
        assert edit.toolTip() == tr("Enable edit mode to make corrections")
        assert dlg.text_ms.toPlainText().strip().endswith("the page as it is")
        assert "not saved" not in dlg.text_ms.toPlainText()
        assert dlg.text_ms.isReadOnly()
        assert theme.role_of(edit) is None and edit.styleSheet() == "" and _fill(edit) == at_rest
    finally:
        dlg.close()
        dlg.deleteLater()


def test_the_viewers_exit_edit_leaves_edit_mode_after_a_sign_out(monkeypatch, themed):
    """As in Browse: signed out while editing, Exit Edit still leaves edit mode and gives the text
    back; Edit, signed out, is refused."""
    dlg = _viewer_in_edit_mode(monkeypatch)
    edit = dlg.btn_rd_edit
    try:
        dlg._app.corrections_client.is_logged_in.return_value = True
        edit.click()
        _settle()
        assert dlg._rd_edit_mode
        dlg.text_ms.setPlainText("an edit that was not saved")
        dlg._app.corrections_client.is_logged_in.return_value = False
        warned = MagicMock()
        monkeypatch.setattr("desktop.corrections_ui.QMessageBox", warned)
        edit.click()                                            # Exit Edit, signed out
        _settle()
        assert not warned.called
        assert not dlg._rd_edit_mode and edit.text() == without_icon(tr("✏️ Edit"))
        assert dlg.text_ms.toPlainText().strip().endswith("the page as it is")
        assert dlg.text_ms.isReadOnly() and theme.role_of(edit) is None
        edit.click()                                            # Edit, signed out: refused
        _settle()
        assert warned.called and not dlg._rd_edit_mode
    finally:
        dlg.close()
        dlg.deleteLater()


def test_browses_edit_bar_has_save_and_submit_and_no_cancel(themed):
    """Exit Edit is the one way out in both windows: Browse's edit bar, built for real, has no
    Cancel beside Save and Submit."""
    from PyQt6.QtWidgets import QMainWindow
    w = app.GenizahGUI.__new__(app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"   # the one thing __init__ gives the tab first
    w.setCentralWidget(w.create_browse_tab())
    try:
        labels = {b.text() for b in w.browse_edit_bar.findChildren(QPushButton)}
        assert tr("Save") in labels and tr("Submit") in labels     # their icons drawn, apart
        assert tr("Cancel") not in labels
        assert not hasattr(w, "btn_b_cancel_edit")
    finally:
        w.close()
        w.deleteLater()


def test_browses_edit_bar_is_one_row_and_the_text_takes_the_height(themed):
    """In edit mode the bar is as tall as its row of buttons; the free height goes to the text."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QMainWindow
    w = app.GenizahGUI.__new__(app.GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = "all"
    w.setCentralWidget(w.create_browse_tab())
    w.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    w.resize(1280, 800)
    w.show()
    try:
        w.browse_edit_bar.show()
        for _ in range(5):
            QApplication.processEvents()
        bar = w.browse_edit_bar
        assert bar.height() == bar.sizeHint().height()
        assert w.browse_text.height() > 4 * bar.height()
    finally:
        w.close()
        w.deleteLater()


def test_after_a_correction_is_sent_the_viewers_edit_is_plain_again(monkeypatch, themed):
    """Submit, with an edit and a client that takes the correction: _rd_save_correction itself
    leaves edit mode, and Edit is a plain button again."""
    dlg = _viewer_in_edit_mode(monkeypatch)
    edit = dlg.btn_rd_edit
    monkeypatch.setattr(result_dialog.QInputDialog, "getMultiLineText", lambda *a, **k: ("", True))
    monkeypatch.setattr(result_dialog.QMessageBox, "information", lambda *a, **k: None)
    monkeypatch.setattr(dlg, "_rd_refresh_versions", lambda *a, **k: None)
    client = dlg._app.corrections_client
    client.create_correction.return_value = (SimpleNamespace(id=7), "ok")
    try:
        edit.click()
        _settle()
        assert theme.role_of(edit) == theme.DANGER_ROLE
        dlg.text_ms.setPlainText("the page, corrected")
        dlg._rd_save_correction(submit=True)                     # Submit, as its button calls it
        _settle()
        assert client.create_correction.call_args.kwargs["status"] == "pending"
        assert not dlg._rd_edit_mode and dlg.text_ms.isReadOnly()
        assert edit.text() == without_icon(tr("✏️ Edit")) and theme.role_of(edit) is None
        assert edit.styleSheet() == ""
    finally:
        dlg.close()
        dlg.deleteLater()


# ── Exit Edit is the one way out: usable while editing, whatever the page or result ────────────

_LOAD_RESULT = result_dialog.ResultDialog.load_result_by_index     # before any test stubs it


class _Past(Exception):
    """Raised by the first call after the code under test: what follows it does not run."""


def _past(*_a, **_k):
    raise _Past


def _show_result(monkeypatch, dlg, sys_id):
    """load_result_by_index for a result of ``sys_id`` (a My Library one starts 97), run for real
    as far as the Genizah-only buttons; the next call stops it."""
    monkeypatch.setattr(dlg, "_update_results_context", _past)
    dlg.all_results = [{"full_text": "x", "display": {"id": sys_id, "shelfmark": "C:/docs/notes/a.txt"}}]
    with pytest.raises(_Past):
        _LOAD_RESULT(dlg, 0)


def test_the_viewers_exit_edit_stays_usable_on_a_my_library_result(monkeypatch, themed):
    """A My Library result has no Edit, and there is no Cancel: while editing, Exit Edit stays
    enabled and leaves edit mode (giving back the text, as Cancel did); once out, Edit is off for
    that result, and a Genizah result offers it again."""
    dlg = _viewer_in_edit_mode(monkeypatch)
    edit = dlg.btn_rd_edit
    try:
        _show_result(monkeypatch, dlg, "970012345601234567")
        assert not edit.isEnabled()                              # not editing: no Edit here
        _show_result(monkeypatch, dlg, "990000000000001")
        assert edit.isEnabled()
        edit.click()
        _settle()
        assert dlg._rd_edit_mode
        dlg.text_ms.setPlainText("an edit that was not saved")
        _show_result(monkeypatch, dlg, "970012345601234567")
        assert not dlg.btn_img.isEnabled()                       # the result's Genizah-only actions
        assert edit.isEnabled() and edit.text() == without_icon(tr("❌ Exit Edit"))
        edit.click()
        _settle()
        assert not dlg._rd_edit_mode and dlg.text_ms.isReadOnly()
        assert "not saved" not in dlg.text_ms.toPlainText()
        assert not edit.isEnabled() and edit.text() == without_icon(tr("✏️ Edit"))
        _show_result(monkeypatch, dlg, "990000000000001")
        assert edit.isEnabled()
    finally:
        dlg.close()
        dlg.deleteLater()


@pytest.mark.parametrize("enabled, visible", [(False, True), (False, False)],
                         ids=["my_library", "synthetic"])
@pytest.mark.parametrize("leave", ["exit_edit", "sent"])
def test_browses_exit_edit_stays_usable_where_edit_is_not_offered(themed, enabled, visible, leave):
    """A My Library page turns Edit off, a synthetic record hides it; there is no Cancel. While
    editing, Exit Edit stays enabled and shown; once out (Exit Edit, or a sent correction), the
    page's own offer is back."""
    w = _edit_host()
    edit = w.btn_b_edit
    w.browse_text.setPlainText("the page as it is")
    _shown(w.host, 700, 200)
    try:
        w._browse_offer_edit(enabled, visible=visible)
        assert edit.isEnabled() == enabled and edit.isVisible() == visible
        w._browse_offer_edit(True)                               # a Genizah page: Edit
        app.GenizahGUI._browse_toggle_edit_mode(w)
        assert w.browse_edit_mode
        w.browse_text.setPlainText("an edit that was not saved")
        w._browse_offer_edit(enabled, visible=visible)           # then the other page, still editing
        assert edit.isEnabled() and edit.isVisible() and edit.text() == without_icon(tr("❌ Exit Edit"))
        if leave == "exit_edit":
            app.GenizahGUI._browse_toggle_edit_mode(w)              # Exit Edit: Cancel's way out
            assert w.browse_text.toPlainText().strip().endswith("the page as it is")
        else:
            app.GenizahGUI._browse_exit_edit_mode(w)                # what a sent correction calls
        assert not w.browse_edit_mode and w.browse_text.isReadOnly()
        assert edit.isEnabled() == enabled and edit.isVisible() == visible
    finally:
        w.host.close()
        w.host.deleteLater()


def test_browses_my_library_page_and_synthetic_record_offer_edit_through_the_one_helper():
    """The two places that take Edit away from Browse call _browse_offer_edit (which keeps Exit
    Edit while editing): a My Library page, run for real until it, and a synthetic record's
    enrichment; nothing else in the program switches Edit on or off or shows or hides it."""
    import pathlib
    import re
    offered = []

    def offer(*a, **k):
        offered.append((a, k))
        raise _Past
    page = {"p_num": 1, "text": "x", "current_idx": 1, "total_pages": 1}
    h = MagicMock(_browse_offer_edit=offer)
    h.searcher.get_local_browse_page.return_value = page
    with pytest.raises(_Past):
        app.GenizahGUI._open_local_browse_page(h, "970012345601234567")
    assert offered == [((False,), {})]
    src = (pathlib.Path(__file__).resolve().parent.parent / "genizah_app.py").read_text(encoding="utf-8")
    assert "self._browse_offer_edit(not _is_synth_row, visible=not _is_synth_row)" in src
    switched = re.findall(r"btn_b_edit\.set(?:Enabled|Visible)\((.*)\)", src)
    assert sorted(switched) == ["False",                         # built: no page yet
                                "enabled or self.browse_edit_mode", "visible or self.browse_edit_mode"], switched
