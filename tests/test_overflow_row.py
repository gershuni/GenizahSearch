"""OverflowRow / MenuGroupButton: one-line rows that never push a window off a small screen.

Pinned here: what does not fit moves into the More menu by priority; a button's
own shown/hidden state is never touched by overflow; the menu mirrors each button
(text, enabled, checked) and clicks the real one; RTL mirrors; the minimum width
is the pinned widgets plus More; a group button tracks whether any member applies.
"""

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QLabel, QPushButton, QToolButton, QVBoxLayout, QWidget

from desktop.widgets.overflow_row import PINNED, MenuGroupButton, OverflowRow, populate_menu_from_buttons

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _btn(text, w=100, h=30):
    b = QPushButton(text)
    b.setFixedSize(w, h)
    return b


def _row(width, rtl=False):
    host = QWidget()
    if rtl:
        host.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    lay = QVBoxLayout(host)
    lay.setContentsMargins(0, 0, 0, 0)
    row = OverflowRow("More")
    row.more_button.setFixedSize(60, 30)
    lay.addWidget(row)
    host.resize(width, 40)
    return host, row


def _settle(host):
    host.show()
    QApplication.processEvents()
    host.layout().activate()
    QApplication.processEvents()


def test_everything_fits_on_a_wide_row():
    host, row = _row(1000)
    bs = [row.add(_btn(f"b{i}")) for i in range(4)]
    _settle(host)
    assert row.overflowed() == []
    xs = [b.geometry().x() for b in bs]
    assert xs == sorted(xs) and all(b.width() == 100 for b in bs)
    assert not row.rect().intersects(row.more_button.geometry())   # parked outside


def test_narrow_row_moves_the_highest_priority_number_first():
    host, row = _row(400)
    a = row.add(_btn("a"), priority=0)
    b = row.add(_btn("b"), priority=3)
    c = row.add(_btn("c"), priority=1)
    d = row.add(_btn("d"), priority=3)
    _settle(host)
    # 4x100 + 3x6 = 418 > 400: with More (60) we can keep 3 buttons? 3x100+60+3x6 = 378 -> drop one.
    assert row.overflowed() == [d]          # tie on 3: the later one leaves first
    assert row.rect().contains(row.more_button.geometry())
    assert not row.rect().intersects(d.geometry()) and not d.isHidden()   # parked, never hidden
    assert d.focusPolicy() == Qt.FocusPolicy.NoFocus
    for w in (a, b, c):
        assert w.width() == 100


def test_pinned_widgets_never_overflow_and_set_the_minimum():
    host, row = _row(200)
    lbl = QLabel("Pinned")
    lbl.setFixedSize(80, 30)
    row.add(lbl, priority=PINNED)
    row.add(_btn("x"), priority=0)
    row.add(_btn("y"), priority=0)
    _settle(host)
    assert lbl.width() == 80
    assert row.minimumSizeHint().width() == 80 + 6 + 60


def test_hidden_buttons_are_not_offered_and_keep_their_state():
    host, row = _row(180)   # a+b = 206 > 180; a+More = 166 fits
    a = row.add(_btn("a"), priority=0)
    b = row.add(_btn("b"), priority=2)
    c = row.add(_btn("c"), priority=2)
    c.setVisible(False)                     # not applicable for this manuscript
    _settle(host)
    assert c not in row.overflowed()
    assert c.isHidden()
    assert b in row.overflowed() and not b.isHidden()
    c.setVisible(True)                      # its own code shows it again
    _settle(host)
    assert c in row.overflowed() or row.rect().contains(c.geometry())


def test_menu_mirrors_state_and_clicks_the_real_button():
    clicked = []
    b = _btn("Parallels")
    b.clicked.connect(lambda: clicked.append("p"))
    t = _btn("Info")
    t.setCheckable(True)
    t.setChecked(True)
    off = _btn("Catalog (0)")
    off.setEnabled(False)
    gone = _btn("Gone")
    holder = QWidget()
    for w in (b, t, off, gone):
        w.setParent(holder)
    gone.setVisible(False)
    from PyQt6.QtWidgets import QMenu
    m = QMenu()
    assert populate_menu_from_buttons(m, [b, t, off, gone]) == 3
    acts = m.actions()
    assert [a.text() for a in acts] == ["Parallels", "Info", "Catalog (0)"]
    assert acts[1].isCheckable() and acts[1].isChecked()
    assert not acts[2].isEnabled()
    acts[0].trigger()
    assert clicked == ["p"]


def test_symbol_only_tool_button_gets_its_tooltip_as_name():
    from PyQt6.QtWidgets import QMenu
    holder = QWidget()
    cite = QToolButton(holder)
    cite.setText("“”")
    cite.setToolTip("Cite this page")
    m = QMenu()
    populate_menu_from_buttons(m, [cite])
    assert "Cite this page" in m.actions()[0].text()


def test_rtl_row_is_mirrored():
    host, row = _row(1000, rtl=True)
    a = row.add(_btn("a"))
    b = row.add(_btn("b"))
    _settle(host)
    assert a.geometry().right() == row.width() - 1
    assert b.geometry().right() < a.geometry().left()


def test_stretch_item_takes_the_leftover_width():
    host, row = _row(600)
    row.add(_btn("prev"), priority=PINNED)
    lbl = row.add(QLabel("Result 1 of 3"), priority=PINNED, stretch=True)
    row.add(_btn("next"), priority=PINNED)
    _settle(host)
    assert lbl.width() == 600 - 200 - 12


def test_group_button_tracks_whether_any_member_applies():
    host, row = _row(800)
    fj = _btn("Bib FJMS (4)")
    cat = _btn("Catalog (2)")
    fj.setVisible(False)
    cat.setVisible(False)
    grp = MenuGroupButton("Sources", [fj, cat])
    row.add(grp, priority=1)
    _settle(host)
    assert grp.isHidden()
    cat.setVisible(True)                    # metadata arrived
    QApplication.processEvents()
    assert not grp.isHidden()
    grp._fill()
    assert [a.text() for a in grp.menu().actions()] == ["Catalog (2)"]
    cat.setVisible(False)
    QApplication.processEvents()
    assert grp.isHidden()


def test_adding_to_a_row_keeps_a_deliberately_hidden_widget_hidden():
    host, row = _row(800)
    shown = _btn("shown")          # never shown yet: not "hidden on purpose"
    gone = _btn("gone")
    gone.setVisible(False)         # hidden on purpose before it joined the row
    row.add(shown)
    row.add(gone)
    _settle(host)
    assert not shown.isHidden()
    assert gone.isHidden()


def _icon_btn(text, w=None):
    b = QPushButton(text)
    return b


def test_icons_before_menus():
    """Shrink labelled icon buttons to their icon first; only
    then move anything into More."""
    host, row = _row(1000)
    bs = [row.add(_icon_btn(t)) for t in ("★ Alpha button", "☆ Beta button",
                                          "♥ Gamma button")]
    _settle(host)
    full = [b.text() for b in bs]
    need_full = sum(b.sizeHint().width() for b in bs)
    host.resize(need_full // 2 + 40, 40)
    _settle(host)
    assert row.overflowed() == []                       # nothing moved to More yet
    short = [b.text() != f for b, f in zip(bs, full)]
    assert any(short), "nothing was shortened"
    # One at a time, least important first (the end of the row, on a tie), and
    # only as many as needed: the shortened ones form a suffix of the row.
    assert short == sorted(short), short
    for b, f, sh in zip(bs, full, short):
        assert b.text() == (f.split()[0] if sh else f)
        assert b.toolTip() == (f if sh else "")         # the label is the tooltip
    host.resize(1000, 40)
    _settle(host)
    assert [b.text() for b in bs] == full               # room again: labels back
    assert [b.toolTip() for b in bs] == ["", "", ""]


def _drawn_btn(text, name="info"):
    from desktop.widgets.icons import set_icon
    b = QPushButton(text)
    set_icon(b, name)
    return b


def test_a_button_with_a_drawn_icon_shrinks_to_the_icon_alone():
    """With no emoji left in its label, a button with one of the website's icons
    (desktop/widgets/icons.py) still shrinks to its icon before anything moves into More."""
    host, row = _row(1000)
    bs = [row.add(_drawn_btn(t, n)) for t, n in (("Information", "info"), ("Measurements", "straighten"),
                                                 ("Trans OFF", "translate"))]
    plain = row.add(_icon_btn("No icon here"), priority=PINNED)
    _settle(host)
    full = [b.text() for b in bs]
    need = sum(b.sizeHint().width() for b in bs) + plain.sizeHint().width()
    host.resize(need // 2 + 60, 40)
    _settle(host)
    assert row.overflowed() == []
    short = [b.text() == "" for b in bs]
    assert any(short), [b.text() for b in bs]
    assert plain.text() == "No icon here"                  # no icon: nothing to shrink to
    for b, f, sh in zip(bs, full, short):
        assert b.toolTip() == (f if sh else "")
        assert b.accessibleName() == (f if sh else "")       # the icon alone: its label names it
        if sh:
            side = b.iconSize().height()
            assert side < b.width() <= side + max(b.fontMetrics().height(), 12)
    host.resize(1000, 40)
    _settle(host)
    assert [b.text() for b in bs] == full
    assert [b.accessibleName() for b in bs] == ["", "", ""]  # Qt names each by its label again


def test_a_button_given_icon_only_shrinks_to_its_own_icon_and_keeps_its_tooltip():
    """The corner's website link: the program's icon, not a drawn one, and a tooltip of its own."""
    from PyQt6.QtGui import QIcon, QPixmap
    from desktop.widgets.overflow_row import ICON_ONLY
    host, row = _row(1000)
    pix = QPixmap(16, 16)
    pix.fill()
    site = QPushButton(QIcon(pix), "GenizahSearch.com")
    site.setToolTip("Visit our website")
    row.add(site, 4, short_text=ICON_ONLY)
    other = row.add(_icon_btn("Settings and more"), priority=PINNED)
    _settle(host)
    wide = site.sizeHint().width()
    full = wide + other.sizeHint().width()
    host.resize(full - site.sizeHint().width() // 2, 40)
    _settle(host)
    assert row.overflowed() == [] and site.text() == ""
    assert site.toolTip() == "Visit our website" and site.accessibleName() == "Visit our website"
    assert site.iconSize().height() < site.width() < wide
    host.resize(1000, 40)
    _settle(host)
    assert site.text() == "GenizahSearch.com" and site.toolTip() == "Visit our website"
    assert site.accessibleName() == ""                      # its tooltip unchanged: named by its label


def test_a_button_given_icon_only_without_an_icon_keeps_its_label():
    """The program's icon not found: an empty box would say nothing, so the label stays."""
    from desktop.widgets.overflow_row import ICON_ONLY
    host, row = _row(1000)
    site = row.add(QPushButton("GenizahSearch.com"), 4, short_text=ICON_ONLY)
    other = row.add(_icon_btn("Settings and more"), priority=PINNED)
    _settle(host)
    host.resize(site.sizeHint().width() // 2 + other.sizeHint().width(), 40)
    _settle(host)
    assert site.text() == "GenizahSearch.com" or row.overflowed()


def _texts_over_relayouts(row, b, passes=6):
    """The button's text after each of *passes* layouts at an unchanged width (something else in
    the window changing asks the row to lay itself out again)."""
    seen = []
    for _ in range(passes):
        row.layout().invalidate()
        QApplication.processEvents()
        seen.append(b.text())
    return seen


def test_a_short_label_neither_comes_back_nor_goes_at_every_layout_near_its_width():
    """A short label ("Go"): the style gives a button with a label at least 80 px (Fusion), the
    icon alone none, so the icon's size hint plus the label's advance fell short of what the label
    takes. Between the two widths each layout gave the label back and the next took it again. The
    label is measured as Qt sizes it: below its width the icon stays, from its width the label."""
    host, row = _row(400)
    b = row.add(_drawn_btn("Go", "info"))
    _settle(host)
    labelled = b.sizeHint().width()
    b.setText("")
    old_estimate = b.sizeHint().width() + b.fontMetrics().horizontalAdvance("Go")
    b.setText("Go")
    _settle(host)
    if old_estimate >= labelled:
        pytest.skip(f"this style gives a label no minimum ({old_estimate} >= {labelled})")
    for width in sorted({max(old_estimate, 61), (old_estimate + labelled) // 2, labelled - 1}):
        host.resize(width, 40)
        _settle(host)
        assert _texts_over_relayouts(row, b) == [""] * 6, width     # the icon stays
    for width in (labelled, labelled + 1):
        host.resize(width, 40)
        _settle(host)
        assert _texts_over_relayouts(row, b) == ["Go"] * 6, width   # the label stays
        assert b.width() >= labelled                                # and fits


def test_a_buttons_label_is_measured_as_qt_sizes_the_button():
    """What the row reckons a shortened button needs for its label is the button's own size hint
    with that label: a drawn icon, a style sheet's padding, a menu's arrow, a dialog's default
    button, a Hebrew label."""
    from PyQt6.QtWidgets import QDialog, QHBoxLayout, QMenu
    from desktop.widgets.overflow_row import OverflowLayout
    dialog = QDialog()
    lay = QHBoxLayout(dialog)
    styled = QPushButton("Measurements")
    styled.setStyleSheet("QPushButton { padding: 2px 14px; }")
    menu_btn = QPushButton("Export")
    menu_btn.setMenu(QMenu(menu_btn))
    auto = QPushButton("Go")                    # in a dialog: an auto-default button
    buttons = [_drawn_btn("Go", "info"), _drawn_btn("Information", "info"), QPushButton("OK"),
               styled, menu_btn, auto, _drawn_btn("מידע", "info"), _drawn_btn("", "info")]
    for b in buttons:
        lay.addWidget(b)
    dialog.show()
    QApplication.processEvents()
    assert auto.autoDefault()
    for b in buttons:
        assert OverflowLayout._labelled_width(b, b.text()) == b.sizeHint().width(), b.text()


def _spaced(b, spacing=0.3, words=0.0):
    """A letter-spaced font: a label's advance has a fraction, as Segoe UI's often has on Windows
    (Cambridge at 12 px is 58.36 px), so Qt's rounding of it shows on every platform."""
    from PyQt6.QtGui import QFont
    f = QFont(b.font())
    f.setLetterSpacing(QFont.SpacingType.AbsoluteSpacing, spacing)
    if words:
        f.setWordSpacing(words)
    b.setFont(f)
    return b


def _shown_as_icon(b):
    """What the row shows of *b* when shortened: nothing beside a drawn icon, else its label's."""
    from desktop.widgets.overflow_row import icon_part
    return "" if not b.icon().isNull() else icon_part(b.text())


def test_a_tool_buttons_label_is_measured_as_qt_sizes_the_button():
    """The library's link (Browse, the image viewer) is a tool button with its label beside its
    icon: what the row reckons it needs for its label, measured while it shows its icon, is its own
    size hint with that label. Beside, under or with no icon; a split or an instant menu; a style
    sheet's padding; a Hebrew label; a label whose advance has a fraction."""
    from PyQt6.QtCore import QSize
    from PyQt6.QtWidgets import QDialog, QHBoxLayout, QMenu
    from desktop.widgets import LibraryLinkButton
    from desktop.widgets.icons import set_icon
    from desktop.widgets.overflow_row import OverflowLayout
    styles, popups = Qt.ToolButtonStyle, QToolButton.ToolButtonPopupMode

    def tool(text, style, icon="info", popup=None, spaced=False, words=0.0):
        b = QToolButton()
        b.setToolButtonStyle(style)
        b.setText(text)
        if icon:
            set_icon(b, icon, label=True)
        if popup is not None:
            b.setMenu(QMenu(b))
            b.setPopupMode(popup)
        return _spaced(b, words=words) if spaced else b

    def link(text, spaced=False):
        b = LibraryLinkButton(icon="open_in_new")
        b.setText(text)
        return _spaced(b) if spaced else b

    styled = tool("Measurements", styles.ToolButtonTextBesideIcon)
    styled.setStyleSheet("QToolButton { padding: 2px 14px; }")
    wide_icon = tool("Go", styles.ToolButtonTextUnderIcon)      # a label narrower than its icon
    wide_icon.setIconSize(QSize(64, 32))
    buttons = [
        tool("Information", styles.ToolButtonTextBesideIcon),
        tool("Katz Center", styles.ToolButtonTextBesideIcon, spaced=True),
        tool("Princeton Digital Library", styles.ToolButtonTextBesideIcon, spaced=True, words=1.5),
        tool("Information", styles.ToolButtonTextUnderIcon),
        tool("\u2665 Trans ON", styles.ToolButtonTextOnly, icon=None),
        tool("\u2665 Trans ON", styles.ToolButtonTextBesideIcon, icon=None, spaced=True),
        tool("Export", styles.ToolButtonTextBesideIcon, popup=popups.MenuButtonPopup),
        tool("Bodleian", styles.ToolButtonTextBesideIcon, popup=popups.InstantPopup),
        tool("Information", styles.ToolButtonFollowStyle),
        tool("\u05de\u05d9\u05d3\u05e2", styles.ToolButtonTextBesideIcon),
        styled, wide_icon,
        link("Cambridge"), link("Manchester LUNA", spaced=True),
        link("\u05e7\u05d9\u05d9\u05de\u05d1\u05e8\u05d9\u05d3\u05d2'"),
    ]
    dialog = QDialog()
    lay = QHBoxLayout(dialog)
    for b in buttons:
        b.show()                                # the link hides itself until it has a record
        lay.addWidget(b)
    dialog.show()
    QApplication.processEvents()
    for b in buttons:
        label, want = b.text(), b.sizeHint().width()
        assert OverflowLayout._labelled_width(b, label) == want, label
        for shown in {_shown_as_icon(b), ""}:   # with no icon and no text Qt sizes it as an icon
            b.setText(shown)
            try:
                assert OverflowLayout._labelled_width(b, label) == want, (label, shown)
            finally:
                b.setText(label)


def test_a_button_with_a_size_hint_of_its_own_is_not_measured_as_its_kind():
    """A command link sizes itself its own way, and so may a subclass: reckoned, with room to spare,
    not measured as a push or tool button would be."""
    from PyQt6.QtCore import QSize
    from PyQt6.QtWidgets import QCommandLinkButton
    from desktop.widgets.overflow_row import OverflowLayout

    class Wide(QToolButton):
        def sizeHint(self):  # noqa: N802 - Qt API
            return QSize(300, 30)

    for b in (QCommandLinkButton("Open"), Wide()):
        assert OverflowLayout._labelled_width(b, "Open") is None, type(b).__name__


def test_a_tool_buttons_label_neither_comes_back_nor_goes_at_every_layout_near_its_width():
    """The library's link with a label whose advance has a fraction: Qt sizes the button by the
    label's rectangle, rounded out, and the row reckoned its advance, rounded to the nearest pixel,
    a pixel short. At that width each layout gave the label back and the next took it again. Below
    its width the icon stays, from its width the label."""
    from desktop.widgets import LibraryLinkButton
    from desktop.widgets.overflow_row import ICON_ONLY
    fm = _spaced(LibraryLinkButton(icon="open_in_new")).fontMetrics()
    labels = [t for t in ("Katz Center", "Manchester LUNA", "Cambridge", "Oxford", "Bodleian",
                          "Princeton Digital Library", "External Website")
              if fm.size(Qt.TextFlag.TextShowMnemonic, t).width() != fm.horizontalAdvance(t)]
    if not labels:
        pytest.skip("no label here whose advance Qt rounds two ways")
    for label in labels[:2]:
        host, row = _row(400)
        b = _spaced(LibraryLinkButton(icon="open_in_new"))
        b.setText(label)
        row.add(b, short_text=ICON_ONLY)
        b.show()
        _settle(host)
        labelled = b.sizeHint().width()
        for width in (labelled - 2, labelled - 1):
            host.resize(width, 40)
            _settle(host)
            assert _texts_over_relayouts(row, b) == [""] * 6, (label, width)     # the icon stays
        for width in (labelled, labelled + 1):
            host.resize(width, 40)
            _settle(host)
            assert _texts_over_relayouts(row, b) == [label] * 6, (label, width)  # the label stays
            assert b.width() >= labelled                                         # and fits


def test_a_button_of_another_kind_gets_its_label_back_only_with_pixels_to_spare():
    """A check box is not measured as Qt sizes it: its label is reckoned from its advance, which
    can be a pixel out. It comes back only with a few pixels more than that reckoning, so at no
    width does each layout give it back and take it again, and with room it does come back."""
    from PyQt6.QtWidgets import QCheckBox
    for text in ("\u2605 Joins", "\u2605 Translations", "\u2605 Manchester LUNA", "\u2605 Starred",
                 "\u2605 Cambridge"):
        host, row = _row(400)
        b = row.add(_spaced(QCheckBox(text), 0.6))
        _settle(host)
        labelled = b.sizeHint().width()
        for width in range(labelled - 6, labelled + 9):
            host.resize(width, 40)
            _settle(host)
            seen = _texts_over_relayouts(row, b)
            assert len(set(seen)) == 1, (text, width, seen)
            if seen[0] == text:
                assert b.width() >= labelled, (text, width)
        assert seen == [text] * 6                    # 8 px to spare: the label is back


def test_the_menu_shows_a_drawn_icon_beside_the_label():
    from PyQt6.QtWidgets import QMenu
    b = _drawn_btn("Information")
    menu = QMenu()
    populate_menu_from_buttons(menu, [b])
    act = menu.actions()[0]
    assert act.text() == "Information" and act.icon().name() == "info"


def test_a_label_changed_while_shortened_is_the_one_restored():
    host, row = _row(1000)
    other = row.add(_icon_btn("★ A long neighbouring label"))
    t = row.add(_icon_btn("♥ Trans ON"))          # last in the row: shortened first
    _settle(host)
    host.resize((t.sizeHint().width() + other.sizeHint().width()) // 2 + 30, 40)
    _settle(host)
    assert t.text() == "♥"
    t.setText("♥ Trans OFF")                       # the button's own code relabels it
    _settle(host)
    host.resize(1000, 40)
    _settle(host)
    assert t.text() == "♥ Trans OFF"


def test_a_label_changed_while_shown_as_its_icon_renames_it():
    """The compact Viewer's Trans OFF, shortened to its icon, toggled on: the tooltip the row gave
    it, and so its name, say Trans ON, not the state it left; a tooltip its own code gives it
    meanwhile is its own, kept then and when the label comes back."""
    host, row = _row(1000)
    other = row.add(_icon_btn("★ A long neighbouring label"))
    t = row.add(_drawn_btn("Trans OFF", "translate"))      # last in the row: shortened first
    _settle(host)
    host.resize((t.sizeHint().width() + other.sizeHint().width()) // 2 + 30, 40)
    _settle(host)
    narrow = host.width()
    assert (t.text(), t.toolTip(), t.accessibleName()) == ("", "Trans OFF", "Trans OFF")
    t.setText("Trans ON")                                 # its own code relabels it
    _settle(host)
    assert (t.text(), t.toolTip(), t.accessibleName()) == ("", "Trans ON", "Trans ON")
    t.setToolTip("Show translations")                      # a tooltip of its own, then room
    host.resize(1000, 40)
    _settle(host)
    assert (t.text(), t.toolTip(), t.accessibleName()) == ("Trans ON", "Show translations", "")
    t.setToolTip("")
    host.resize(narrow, 40)
    _settle(host)
    assert (t.text(), t.toolTip(), t.accessibleName()) == ("", "Trans ON", "Trans ON")
    t.setToolTip("Show translations")                      # its own, then relabelled while an icon
    t.setText("Trans OFF")
    _settle(host)
    assert (t.text(), t.toolTip(), t.accessibleName()) == ("", "Show translations", "Show translations")
    host.resize(1000, 40)
    _settle(host)
    assert (t.text(), t.toolTip(), t.accessibleName()) == ("Trans OFF", "Show translations", "")


def test_an_overflowed_button_keeps_its_label_for_the_menu():
    host, row = _row(1000)
    row.add(_btn("keep", w=120), priority=PINNED)
    labels = ["♥ Parallels search", "★ Puzzle board", "♣ Find joins", "♠ Other"]
    for t in labels:
        row.add(_icon_btn(t), priority=3)
    _settle(host)
    host.resize(10, 40)                  # clamps to the row's minimum: pinned + More
    _settle(host)
    over = row.overflowed()
    assert over, "four icons do not fit where only More (60) does"
    for w in over:                       # the menu is built from the button's text
        assert w.text() in labels


def test_group_button_is_never_shortened():
    host, row = _row(1000)
    fj = _btn("Bib FJMS (4)")
    grp = MenuGroupButton("Sources", [fj])
    row.add(grp, priority=1)
    row.add(_icon_btn("♥ Some long label here"))
    _settle(host)
    host.resize(150, 40)
    _settle(host)
    assert grp.text().startswith("Sources")


def test_a_group_folds_into_its_own_menu_only_when_needed():
    host, row = _row(1000)
    row.add(_btn("keep", w=100), priority=PINNED)
    members = [row.add(_btn(f"src{i}", w=100), priority=2, group="Sources") for i in range(3)]
    other = row.add(_btn("other", w=100), priority=3)
    _settle(host)
    grp = row.group_button("Sources")
    assert row.overflowed() == []
    assert not row.rect().intersects(grp.geometry())            # wide: no group menu
    host.resize(100 + 6 + 100 + 6 + 90 + 6 + 90, 40)          # keep + one src + two menus
    _settle(host)
    over = row.overflowed()
    assert other in over                                        # priority 3 leaves first...
    in_group = row.row.overflowed_in("Sources")
    assert in_group and all(m in members for m in in_group)     # ...then sources, into Sources
    assert other in row.row.overflowed_in(None) and other not in in_group
    assert row.rect().intersects(grp.geometry())



def test_a_lazily_filled_tool_button_menu_stays_a_submenu():
    """The viewer's Joins menu is empty until its aboutToShow fills
    it; in More it must stay a submenu (with the button's own action too, for a
    split button) instead of becoming a plain click."""
    from PyQt6.QtWidgets import QMenu
    holder = QWidget()
    joins = QToolButton(holder)
    joins.setText("\U0001f517")
    joins.setToolTip("View joined fragments")
    joins.setPopupMode(QToolButton.ToolButtonPopupMode.MenuButtonPopup)
    lazy = QMenu(joins)
    lazy.aboutToShow.connect(lambda: lazy.addAction("fragment A") if lazy.isEmpty() else None)
    joins.setMenu(lazy)
    m = QMenu()
    assert populate_menu_from_buttons(m, [joins]) == 2
    acts = m.actions()
    assert acts[0].menu() is None                  # the button's own action
    assert acts[1].menu() is lazy                  # the lazy submenu, still attached
    lazy.aboutToShow.emit()
    assert [a.text() for a in lazy.actions()] == ["fragment A"]


def test_a_dropped_label_alone_does_not_bring_an_empty_menu():
    """Dropping only the "Export Results:" label showed an empty
    Export menu, taking room from the format buttons."""
    host, row = _row(1000)
    lbl = QLabel("Export Results:")
    lbl.setFixedSize(120, 30)
    row.add(lbl, priority=1)
    for t in ("XLSX", "CSV"):
        row.add(_btn(t, w=60), priority=0)
    _settle(host)
    host.resize(60 + 6 + 60 + 20, 40)            # the two buttons fit; the label does not
    _settle(host)
    assert row.overflowed() == [lbl]
    assert not row.rect().intersects(row.more_button.geometry())   # no empty More
