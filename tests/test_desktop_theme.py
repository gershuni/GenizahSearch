# -*- coding: utf-8 -*-
"""``desktop/theme.py``: the names, the stylesheet built from them, and where the app uses them.

No display is needed here: the stylesheet is text, ``set_role`` and ``apply`` are exercised on
stand-ins, and the call sites in ``genizah_app.py`` are read from its syntax tree. The same roles
on real widgets, painted, are in ``tests/test_desktop_theme_roles_qt.py``.
"""
from __future__ import annotations

import ast
import os
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from desktop import theme

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROOT = Path(REPO)

STATES = (":hover", ":pressed", ":focus", ":disabled")


@pytest.fixture(autouse=True)
def _light_scheme():
    """Each test starts with the module drawing for light windows, and leaves it so."""
    before = dict(theme._scheme)
    theme._scheme["dark"] = False
    yield
    theme._scheme.update(before)


def _rules(sheet: str) -> list:
    """(selector, {property: value}) in the order written."""
    out = []
    for selector, body in re.findall(r"([^{}]+)\{([^{}]*)\}", sheet):
        props = dict((k.strip(), v.strip()) for k, v in
                     (part.split(":", 1) for part in body.split(";") if part.strip()))
        out.append((selector.strip(), props))
    return out


def _rule(sheet: str, role: str, state: str = "") -> dict:
    wanted = f'QPushButton[role="{role}"]{state}'
    found = [props for selector, props in _rules(sheet) if selector == wanted]
    assert len(found) == 1, (wanted, len(found))
    return found[0]


# -- the stylesheet ---------------------------------------------------------------------------

@pytest.mark.parametrize("dark", [False, True], ids=["light", "dark"])
def test_every_rule_is_scoped_to_a_button_with_a_role(dark):
    """A widget that was given no role keeps the look it had."""
    selectors = [selector for selector, _props in _rules(theme.build_stylesheet(dark))]
    assert selectors
    for selector in selectors:
        assert re.match(r'^(QPushButton\[role="(primary|danger|quiet|toggle|flat|chip|chip_not|pill)"\]|QToolButton\[role="flat"\])',
                        selector), selector


@pytest.mark.parametrize("dark", [False, True], ids=["light", "dark"])
@pytest.mark.parametrize("role", theme.ROLES)
def test_every_role_has_every_state(role, dark):
    sheet = theme.build_stylesheet(dark)
    assert _rule(sheet, role)["background-color"]
    for state in STATES:
        assert _rule(sheet, role, state), (role, state)


def _luminance(colour: str) -> float:
    def channel(c):
        c /= 255
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4
    r, g, b = (int(colour[i:i + 2], 16) for i in (1, 3, 5))
    return 0.2126 * channel(r) + 0.7152 * channel(g) + 0.0722 * channel(b)


def _contrast(a: str, b: str) -> float:
    hi, lo = sorted((_luminance(a), _luminance(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def test_the_main_button_is_outlined_in_the_websites_green():
    """The quiet button's background with a green border and green text: filled with the green
    and with white bold text it stood out more than anything beside it."""
    light, dark = theme.build_stylesheet(False), theme.build_stylesheet(True)
    rest = _rule(light, "primary")
    assert rest["background-color"] == theme.LIGHT.quiet_bg
    assert rest["color"] == "#047857" == theme.PRIMARY
    assert rest["border"].endswith("#047857")
    assert _rule(dark, "primary")["background-color"] == theme.DARK.quiet_bg
    # Dark: the palest green text and a middle green border. The bright mint (#6ee7b7 on
    # #34d399) stood out there more than anything else in the window.
    assert _rule(dark, "primary")["color"] == "#d1fae5"
    assert _rule(dark, "primary")["border"].endswith("#10b981")
    with open(os.path.join(REPO, "web", "static", "common.css"), encoding="utf-8") as fh:
        css = fh.read()
    website = set(re.findall(r"--primary-\d+: (#[0-9a-f]{6});", css))
    for tones in (theme.LIGHT, theme.DARK):
        used = {tones.primary_text, tones.primary_border, tones.primary_hover,
                tones.primary_hover_border, tones.primary_pressed, tones.primary_pressed_border,
                tones.primary_focus}
        assert used <= website, used - website


@pytest.mark.parametrize("dark", [False, True], ids=["light", "dark"])
def test_the_main_buttons_label_reads_in_every_state(dark):
    """WCAG AA for text, 4.5:1, at rest, under the mouse and pressed."""
    sheet = theme.build_stylesheet(dark)
    text = _rule(sheet, "primary")["color"]
    for state in ("", ":hover", ":pressed"):
        assert _contrast(text, _rule(sheet, "primary", state)["background-color"]) >= 4.5, state


@pytest.mark.parametrize("dark", [False, True], ids=["light", "dark"])
@pytest.mark.parametrize("role", theme.ROLES)
def test_a_disabled_button_is_grey_whatever_its_role(role, dark):
    """The fault this module was written for: a literal background stayed on a disabled button."""
    sheet = theme.build_stylesheet(dark)
    tones = theme.shades(dark)
    disabled = _rule(sheet, role, ":disabled")
    assert disabled["color"] == tones.disabled_text
    assert disabled["background-color"] != theme.DANGER
    if role == theme.FLAT_ROLE:                 # no ground and no frame, on or off: grey text alone
        assert disabled["background-color"] == disabled["border-color"] == "transparent"
    else:
        assert disabled["background-color"] == tones.disabled_bg
        assert disabled["border-color"] != _rule(sheet, role)["border"].split()[-1]
    assert disabled["color"] != _rule(sheet, role)["color"]
    # Written last among the role's rules: of two rules that match, the later one is used.
    selectors = [s for s, _p in _rules(sheet) if s.startswith(f'QPushButton[role="{role}"]')]
    assert selectors[-1].endswith(":disabled")


def test_the_light_and_the_dark_disabled_look_differ():
    assert theme.LIGHT.disabled_bg != theme.DARK.disabled_bg
    assert theme.build_stylesheet(False) != theme.build_stylesheet(True)


@pytest.mark.parametrize("role", theme.ROLES)
def test_taking_the_focus_does_not_change_a_buttons_size(role):
    """The focus border is wider; the padding gives up what it gains."""
    sheet = theme.build_stylesheet()

    def box(border_from, padding_from):
        border = int(re.match(r"(\d+)px", border_from["border"]).group(1))
        vertical, horizontal = (int(v[:-2]) for v in padding_from["padding"].split())
        return border + vertical, border + horizontal

    rest, focus = _rule(sheet, role), _rule(sheet, role, ":focus")
    assert box(focus, focus) == box(rest, rest)
    assert focus["border"] != rest["border"]
    # The narrow button's own padding, at rest and with the focus.
    narrow = _rule(sheet, role, '[narrow="true"]')
    narrow_focus = _rule(sheet, role, '[narrow="true"]:focus')
    assert box(focus, narrow_focus) == box(rest, narrow)
    # A disabled button changes colours only.
    assert set(_rule(sheet, role, ":disabled")) == {"background-color", "color", "border-color"}


def test_only_the_main_and_the_stop_buttons_are_bold():
    """Semibold: a step under bold, which Qt still counts as bold."""
    sheet = theme.build_stylesheet()
    assert _rule(sheet, "primary")["font-weight"] == _rule(sheet, "danger")["font-weight"] == "600"
    assert _rule(sheet, "quiet")["font-weight"] == "normal"


def test_a_narrow_button_has_the_side_room_of_a_fusion_button():
    sheet = theme.build_stylesheet()
    for role in theme.ROLES:
        narrow = _rule(sheet, role, '[narrow="true"]')
        # With the border, the 14 px a Fusion button puts around its label.
        assert 2 * (int(narrow["padding"].split()[1][:-2]) + theme.BORDER) == theme.NARROW_FLOOR == 14


def test_no_rule_gives_a_button_a_width():
    """Qt makes a ``min-width`` in a matching rule, even 0, the widget's least width. That
    replaces the one its code set (Resume would lose its fixed 34 px), and it is the width a
    crowded row may squeeze the button to, whatever its label needs (Advanced Scoring was cut to
    80 px). The floor is ``theme._fit_width``'s, on the button."""
    for dark in (False, True):
        for selector, props in _rules(theme.build_stylesheet(dark)):
            widths = [name for name in props if "width" in name and not name.startswith("border")]
            assert not widths, (selector, widths)


# -- the helpers ------------------------------------------------------------------------------

class _Colour:
    def __init__(self, lightness):
        self._lightness = lightness

    def lightness(self):
        return self._lightness


class _Palette:
    def __init__(self, lightness):
        self._lightness = lightness

    def window(self):
        return self

    def color(self):
        return _Colour(self._lightness)


class _Signal:
    def __init__(self):
        self.slots = []

    def connect(self, slot):
        self.slots.append(slot)

    def emit(self, *args):
        for slot in list(self.slots):
            slot(*args)


class _Hints:
    def __init__(self):
        self.colorSchemeChanged = _Signal()


class _Style:
    def __init__(self, log):
        self.log = log

    def unpolish(self, widget):
        self.log.append("unpolish")

    def polish(self, widget):
        self.log.append("polish")


class _Button:
    """What ``set_role`` asks of a button, written down as it is asked."""

    def __init__(self, label_width=120, kind="QPushButton"):
        self.props, self.log, self.sheet, self.kind = {}, [], "", kind
        # Its widths: the least and the most its code set, and what its label asks for.
        self.min_width, self.max_width, self.label_width = 0, 16777215, label_width

    def minimumWidth(self):
        return self.min_width

    def inherits(self, name):
        return name == self.kind

    def maximumWidth(self):
        return self.max_width

    def setMinimumWidth(self, width):
        self.min_width = width
        self.log.append(f"least width {width}")

    def sizeHint(self):
        return SimpleNamespace(width=lambda: self.label_width)

    def setProperty(self, name, value):
        self.props[name] = value
        self.log.append(f"set {name}")

    def property(self, name):
        return self.props.get(name)

    def styleSheet(self):
        return self.sheet

    def setStyleSheet(self, sheet):
        self.sheet = sheet
        self.log.append("sheet")

    def style(self):
        return _Style(self.log)

    def update(self):
        self.log.append("update")


class _App:
    def __init__(self, lightness, widgets=()):
        self.lightness = lightness
        self.widgets = list(widgets)
        self.sheets = []
        self.hints = _Hints()

    def palette(self):
        return _Palette(self.lightness)

    def setStyleSheet(self, sheet):
        self.sheets.append(sheet)

    def allWidgets(self):
        return list(self.widgets)

    def styleHints(self):
        return self.hints


def test_is_dark_is_the_probe_the_rest_of_the_desktop_uses():
    assert theme.is_dark(_Palette(127)) and not theme.is_dark(_Palette(128))


def test_set_role_gives_the_button_its_property_and_then_the_stylesheet():
    """The property first: Qt reads the sheet's property selectors when it is set."""
    button = _Button()
    theme.set_role(button, "danger")
    assert button.props == {"role": "danger"} and theme.role_of(button) == "danger"
    assert button.sheet == theme.build_stylesheet(False)
    assert button.log == ["set role", "sheet"]          # its label is long: no width is set


def test_a_role_that_changes_polishes_the_button_again():
    """Search becoming Stop: the sheet is the same text, so nothing tells Qt to read the
    property again unless the button is polished again."""
    button = _Button()
    theme.set_role(button, "primary")
    del button.log[:]
    theme.set_role(button, "danger")
    assert button.log == ["set role", "unpolish", "polish", "update"]
    assert button.props["role"] == "danger" and button.sheet == theme.build_stylesheet(False)


def test_narrow_is_kept_when_the_role_changes():
    button = _Button()
    theme.set_role(button, "primary", narrow=True)
    theme.set_role(button, "danger")
    assert button.props == {"narrow": True, "role": "danger"}


def test_clearing_a_role_takes_the_property_and_the_sheet_away():
    """A button that is a role on one face and has its own look on another (Resume, Pause)."""
    button = _Button()
    theme.set_role(button, theme.PRIMARY_ROLE, narrow=True)
    theme.clear_role(button)
    assert theme.role_of(button) is None and button.sheet == ""
    theme.clear_role(button)                                       # and again: nothing to take
    assert theme.role_of(button) is None and button.sheet == ""


def test_a_short_label_gets_the_floor_and_a_longer_one_no_width():
    """A least width that is set is the width a crowded row squeezes the button to: it is set
    only where the label needs less than the floor."""
    short, longer = _Button(label_width=42), _Button(label_width=101)
    theme.set_role(short, "quiet")
    theme.set_role(longer, "quiet")
    assert short.min_width == theme.BUTTON_MIN_WIDTH == 80
    assert longer.min_width == 0 and not [entry for entry in longer.log if "width" in entry]
    theme.set_role(short, "danger")                                # again: still the floor, once
    assert short.min_width == 80 and short.props[theme._WIDTH_PROPERTY] == 0


def test_the_floor_is_given_back_with_the_role_or_when_the_button_turns_narrow():
    for undo in (theme.clear_role, lambda button: theme.set_role(button, "danger", narrow=True)):
        button = _Button(label_width=42)
        button.min_width = 30                                      # its code's own
        theme.set_role(button, "danger")
        assert button.min_width == 80
        undo(button)
        assert button.min_width == 30 and button.props[theme._WIDTH_PROPERTY] is None


def test_a_width_the_code_set_is_left_alone():
    fixed, wide, moved = (_Button(label_width=42) for _ in range(3))
    fixed.min_width = fixed.max_width = 34                         # a fixed slot narrower than the floor
    wide.min_width = 120
    for button in (fixed, wide, moved):
        theme.set_role(button, "primary")
    assert (fixed.min_width, wide.min_width, moved.min_width) == (34, 120, 80)
    moved.min_width = 200                                          # its code changed it afterwards
    theme.clear_role(moved)
    assert moved.min_width == 200


def test_an_unknown_role_is_refused():
    button = _Button()
    with pytest.raises(ValueError):
        theme.set_role(button, "main")
    assert button.props == {} and theme.role_of(button) is None and button.sheet == ""


def test_apply_leaves_the_application_without_a_stylesheet():
    """Any application stylesheet makes Qt size every spin box differently (desktop/theme.py):
    the roles' sheet goes on the role buttons, one by one."""
    for lightness in (240, 40):
        app = _App(lightness)
        theme.apply(app)
        assert app.sheets == []


def test_buttons_made_in_a_dark_window_get_the_dark_sheet():
    theme.apply(_App(lightness=40))
    button = _Button()
    theme.set_role(button, "quiet")
    assert button.sheet == theme.build_stylesheet(True)


def test_a_theme_switch_restyles_the_role_buttons_and_nothing_else():
    search, cancel, plain = _Button(), _Button(), _Button()
    theme.set_role(search, "primary")
    theme.set_role(cancel, "quiet")
    app = _App(lightness=240, widgets=[search, plain, cancel])
    theme.apply(app)
    theme.apply(app)                         # a second call does not listen twice
    assert len(app.hints.colorSchemeChanged.slots) == 1
    assert search.sheet == cancel.sheet == theme.build_stylesheet(False)

    # Windows switched to its dark app theme. Qt sends the signal before it changes the
    # application palette: the palette read at that moment is still the light one.
    app.hints.colorSchemeChanged.emit(SimpleNamespace(name="Dark"))
    assert search.sheet == cancel.sheet == theme.build_stylesheet(True)
    app.lightness = 40
    app.hints.colorSchemeChanged.emit(SimpleNamespace(name="Light"))
    assert search.sheet == cancel.sheet == theme.build_stylesheet(False)
    app.hints.colorSchemeChanged.emit(SimpleNamespace(name="Unknown"))    # then the palette decides
    assert search.sheet == cancel.sheet == theme.build_stylesheet(True)
    assert plain.sheet == "" and plain.log == [] and app.sheets == []


# -- where genizah_app.py uses them -------------------------------------------------------------

def _app_tree():
    with open(os.path.join(REPO, "genizah_app.py"), encoding="utf-8-sig") as fh:
        return ast.parse(fh.read())


def _dotted(node) -> str:
    return ast.unparse(node)


def _blocks(tree):
    """Every list of statements in the file."""
    for node in ast.walk(tree):
        for field in ("body", "orelse", "finalbody"):
            block = getattr(node, field, None)
            if isinstance(block, list) and block and isinstance(block[0], ast.stmt):
                yield block


def test_the_theme_is_applied_right_after_the_fusion_style():
    for block in _blocks(_app_tree()):
        texts = [_dotted(stmt) for stmt in block]
        if "app.setStyle('Fusion')" in texts:
            at = texts.index("app.setStyle('Fusion')")
            assert texts[at + 1] == "theme.apply(app)", texts[at + 1]
            break
    else:
        raise AssertionError("genizah_app.py no longer sets the Fusion style")


RUN_BUTTONS = ("self.btn_search", "self.btn_comp_run")


def test_the_run_buttons_carry_no_style_string_of_their_own():
    """A style string set on the button would replace its role's, and with a literal
    background the button would again look ready when it is disabled."""
    calls = [_dotted(node) for node in ast.walk(_app_tree())
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
             and node.func.attr == "setStyleSheet" and _dotted(node.func.value) in RUN_BUTTONS]
    assert calls == []


def test_every_change_of_a_run_buttons_label_changes_its_role_with_it():
    """Search is the main action and Stop the danger one, before, during and after a run: each
    place that writes the label sets the role in the next statement."""
    wanted = {"Search": "theme.PRIMARY_ROLE", "Stop": "theme.DANGER_ROLE"}
    seen = {(button, label): 0 for button in RUN_BUTTONS for label in wanted}
    for block in _blocks(_app_tree()):
        texts = [_dotted(stmt) for stmt in block]
        for i, text in enumerate(texts):
            for button in RUN_BUTTONS:
                for label, role in wanted.items():
                    if text == f"{button}.setText(tr('{label}'))":
                        assert texts[i + 1] == f"theme.set_role({button}, {role})", (text, texts[i + 1])
                        seen[(button, label)] += 1
    # Search: two ways into a run and one way out. Parallels: two of each.
    assert seen == {("self.btn_search", "Search"): 1, ("self.btn_search", "Stop"): 2,
                    ("self.btn_comp_run", "Search"): 2, ("self.btn_comp_run", "Stop"): 2}


def test_both_run_buttons_are_built_as_the_main_action():
    built = [_dotted(node) for node in ast.walk(_app_tree())
             if isinstance(node, ast.Call) and _dotted(node.func) == "theme.set_role"]
    assert "theme.set_role(self.btn_search, theme.PRIMARY_ROLE, narrow=True)" in built
    assert built.count("theme.set_role(self.btn_comp_run, theme.PRIMARY_ROLE)") == 3   # built, both resets


# -- the main action is one colour: no button keeps the former green as its own -----------

FORMER_GREENS = ("#27ae60", "#2ecc71")
#: Not an action: the badge is a label. (The joins buttons, green when the manuscript has joins,
#: are drawn by ``theme.set_marked`` now.)
STATE_MARKS = {"answered_badge"}


def _filled_former_green():
    """(file, line, receiver) of every setStyleSheet call that fills a widget with the former green."""
    found = []
    for path in [ROOT / "genizah_app.py", *sorted((ROOT / "desktop").rglob("*.py"))]:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "setStyleSheet"):
                continue
            text = " ".join(c.value for c in ast.walk(node)
                            if isinstance(c, ast.Constant) and isinstance(c.value, str)).lower()
            for line in text.replace("}", ";").replace("{", ";").split(";"):
                name, _, value = line.partition(":")
                if name.strip() in ("background", "background-color") and value.strip().startswith(FORMER_GREENS):
                    receiver = node.func.value
                    found.append((path.name, node.lineno, getattr(receiver, "attr", getattr(receiver, "id", "?"))))
    return found


def test_no_action_button_is_filled_with_the_former_green():
    """Search, Find, Resume, Submit, Share, Save and Create are the primary role. A new button
    that should look like the main action takes the role, not a green of its own."""
    found = _filled_former_green()
    assert {receiver for _file, _line, receiver in found} == STATE_MARKS, found


def test_the_other_search_and_submit_buttons_are_the_main_action():
    """The call sites, as text: each takes the role where it used to take a style string."""
    def count(path, text):
        return (ROOT / path).read_text(encoding="utf-8").count(text)

    assert count("desktop/settings_dialogs.py", "theme.set_role(btn_search, theme.PRIMARY_ROLE)") == 1
    assert count("desktop/join_workbench.py", "theme.set_role(self.btn_find, theme.PRIMARY_ROLE)") == 2
    assert count("desktop/join_workbench.py", "theme.set_role(self.btn_find, theme.DANGER_ROLE)") == 1
    for name, times in (("self.btn_submit", 4), ("self.btn_create", 2), ("self.btn_submit_response", 1),
                        ("btn_save", 1)):
        assert count("desktop/corrections_ui.py", f"theme.set_role({name}, theme.PRIMARY_ROLE)") == times, name
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert "theme.set_role(btn, theme.PRIMARY_ROLE, narrow=True)" in app_src          # Resume
    assert "theme.set_role(self.btn_b_save_correction, theme.PRIMARY_ROLE)" in app_src
    assert "theme.set_role(self.btn_b_save_draft, theme.QUIET_ROLE)" in app_src
    # Browse's edit bar has no Cancel: Exit Edit is the way out, as in the Viewer.
    assert "btn_b_cancel_edit" not in app_src


def test_the_red_and_the_grey_buttons_are_the_danger_and_the_quiet_role():
    """Exit Edit, Clear All and Delete discard something; Advanced Scoring and the buttons beside
    Delete are the other choice. The call sites, as text; the Qt tests press them."""
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert app_src.count("theme.set_role(self.btn_scoring, theme.QUIET_ROLE)") == 2
    assert app_src.count("theme.set_role(self.btn_b_edit, theme.DANGER_ROLE)") == 1
    # Edit again, in the one method every way out of edit mode calls: a flat button, as beside it.
    assert app_src.count("theme.set_role(self.btn_b_edit, theme.FLAT_ROLE)") == 1
    assert "self.btn_b_edit.setStyleSheet(" not in app_src
    assert app_src.count("theme.set_role(self._catalog_clear_all_btn, theme.DANGER_ROLE)") == 1
    community = (ROOT / "desktop/corrections_ui.py").read_text(encoding="utf-8")
    assert community.count("theme.set_role(self.btn_delete, theme.DANGER_ROLE)") == 1
    for quiet in ("self.btn_edit", "self.btn_pin", "self.btn_hide"):
        assert community.count(f"theme.set_role({quiet}, theme.QUIET_ROLE)") == 1, quiet


def test_the_other_coloured_buttons_take_a_role_or_no_look_of_their_own():
    """The buttons that were filled with a colour of their own and no meaning: the one action of
    a window is the main colour, one that sits in a frame with colours of its own (or beside a
    quiet button) is quiet, and one in a row of plain buttons is a plain button. As text; the Qt
    tests build the windows."""
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert app_src.count("theme.set_role(self.btn_rebuild, theme.QUIET_ROLE)") == 1
    for name in ("download_btn", "upload_btn", "merge_btn"):        # the sync window: as Skip
        assert f"{name}.setStyleSheet(" not in app_src and f"theme.set_role({name}" not in app_src, name
    community = (ROOT / "desktop/corrections_ui.py").read_text(encoding="utf-8")
    assert community.count("theme.set_role(self.btn_add_comment, theme.PRIMARY_ROLE)") == 1
    for name in ("btn_fork", "btn_open"):                           # Open in Puzzle, both lists
        assert community.count(f"theme.set_role({name}, theme.QUIET_ROLE)") == 1, name
    viewer = (ROOT / "desktop/result_dialog.py").read_text(encoding="utf-8")
    for name in ("self.btn_rd_open_file", "self.btn_rd_open_file_location"):
        assert f"{name}.setStyleSheet(" not in viewer and f"theme.set_role({name}" not in viewer, name
    desk = (ROOT / "desktop/reading_desk_puzzles.py").read_text(encoding="utf-8")
    assert desk.count("theme.set_role(arrange, theme.PRIMARY_ROLE)") == 1
    assert "arrange.setStyleSheet(" not in desk


def test_pause_gives_the_role_back_before_it_takes_its_orange():
    """Pause's orange is a style string of its own. Were the Resume role left on the button, a
    theme switch would hand it the role stylesheet again and paint Pause as the main action."""
    func = next(n for n in ast.walk(_app_tree())
                if isinstance(n, ast.FunctionDef) and n.name == "_apply_pause_state")
    calls = [_dotted(n.func) for n in ast.walk(func) if isinstance(n, ast.Call)]
    assert calls.count("theme.clear_role") == 1 and calls.count("theme.set_role") == 1
    src = ast.get_source_segment((ROOT / "genizah_app.py").read_text(encoding="utf-8"), func)
    assert src.index("theme.clear_role(btn)") < src.index("#e67e22") < src.index("theme.set_role(btn")


def test_a_toggle_is_quiet_when_off_and_outlined_in_green_when_on():
    """Off it is a quiet button; on, a green border and green text on a pale green. The weight is
    the same both ways, so pressing it does not change its width."""
    for dark in (False, True):
        sheet, tones = theme.build_stylesheet(dark), theme.shades(dark)
        off, on = _rule(sheet, "toggle"), _rule(sheet, "toggle", ":checked")
        assert off["background-color"] == tones.quiet_bg and off["color"] == tones.quiet_text
        assert on == {"background-color": tones.toggle_on_bg, "color": tones.toggle_on_text,
                      "border-color": tones.toggle_on_border}
        assert _rule(sheet, "toggle", ":checked:hover") == {"background-color": tones.toggle_on_hover}
        assert _contrast(on["color"], on["background-color"]) >= 4.5
        assert _contrast(on["color"], tones.toggle_on_hover) >= 4.5
        selectors = [s for s, _p in _rules(sheet) if s.startswith('QPushButton[role="toggle"]')]
        assert selectors.index('QPushButton[role="toggle"]:checked') < selectors.index('QPushButton[role="toggle"]:focus')


def test_the_translations_buttons_are_toggles():
    """Browse and the Manuscript Viewer's two: they were filled blue (grey in Browse) when
    off and green when on, with no look the roles had. The Search tab has none: it stood out in
    row 2 more than anything a search needs, and Settings has the switch."""
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    for path, text in _desktop_sources().items():
        assert "btn_search_translations" not in text, path
        assert "_search_toggle_translations" not in text, path
    bars = (ROOT / "desktop/browse_bars.py").read_text(encoding="utf-8")
    assert "(win.btn_b_translations, None)" in bars[:bars.index("flat(button, icon)")]    # flat: on, a toggle's look
    viewer = (ROOT / "desktop/result_dialog.py").read_text(encoding="utf-8")
    for name in ("self.btn_rd_translations", "self.btn_compact_translations"):
        assert viewer.count(f"theme.set_role({name}, theme.TOGGLE_ROLE)") == 1, name
    for text in (app_src, viewer):
        for name in ("btn_search_translations", "btn_b_translations", "btn_rd_translations",
                     "btn_compact_translations"):
            assert f"{name}.setStyleSheet(" not in text, name


# -- a button that shows something found ----------------------------------------------------------

def test_a_marked_button_has_the_toggles_on_look_and_off_its_off_look_in_the_same_box():
    joins = _Button(kind="QToolButton")
    theme.set_marked(joins, True)
    assert joins.props[theme.MARKED_PROPERTY] is True
    assert joins.sheet == theme.marked_sheet(True, False)
    rules = dict(_rules(joins.sheet))
    tones = theme.shades(False)
    assert rules["QToolButton"]["background-color"] == tones.toggle_on_bg
    # On, the website's ring: twice the border, and the padding gives it back.
    assert rules["QToolButton"]["border"] == f"{theme.MARKED_ON_BORDER}px solid {tones.toggle_on_border}"
    assert theme.MARKED_ON_BORDER == 2 * theme.BORDER
    assert rules["QToolButton:disabled"]["background-color"] == tones.disabled_bg
    theme.set_marked(joins, False)
    assert joins.sheet == theme.marked_sheet(True, False, False) and joins.props[theme.MARKED_PROPERTY] is False
    off = dict(_rules(joins.sheet))["QToolButton"]
    assert off["background-color"] == tones.quiet_bg
    assert off["border"] == f"{theme.BORDER}px solid {tones.quiet_border}"
    on = rules["QToolButton"]
    assert off["padding"] == f"{theme.MARKED_PADDING}px"
    assert on["padding"] == f"{theme.MARKED_PADDING + theme.BORDER - theme.MARKED_ON_BORDER}px"
    assert on["border-radius"] == off["border-radius"]
    assert "QPushButton {" in theme.marked_sheet(False, True)
    # A tool button's menu arrow is drawn inside the outline, not in a box of its own.
    assert dict(_rules(joins.sheet))["QToolButton::menu-button"]["border"] == "none"
    assert "::menu-button" not in theme.marked_sheet(False, False)


def test_a_marked_button_among_flat_ones_has_no_frame_when_off():
    """Browse's Joins: outlined when there are joins, a flat button's look when there are none, and
    as tall both ways. It stays so when the marking or the scheme changes."""
    joins, tones = _Button(kind="QToolButton"), theme.LIGHT
    theme.set_marked(joins, False, flat=True)
    off = dict(_rules(joins.sheet))
    assert off["QToolButton"]["background-color"] == "transparent"
    assert off["QToolButton"]["border"] == f"{theme.BORDER}px solid transparent"
    assert off["QToolButton:disabled"]["background-color"] == off["QToolButton:disabled"]["border-color"] == "transparent"
    assert off["QToolButton:hover"]["background-color"] == tones.flat_hover
    theme.set_marked(joins, True)                       # still told so
    on = dict(_rules(joins.sheet))["QToolButton"]
    assert on["border"] == f"{theme.MARKED_ON_BORDER}px solid {tones.toggle_on_border}"
    for rule, border in ((off["QToolButton"], theme.BORDER), (on, theme.MARKED_ON_BORDER)):
        up_and_down = int(rule["padding"].split()[0].removesuffix("px"))
        assert up_and_down + border == theme.PADDING_V + theme.BORDER


@pytest.mark.parametrize("tones", [theme.LIGHT, theme.DARK], ids=["light", "dark"])
def test_what_a_flat_button_and_the_card_say_reads_on_their_grounds(tones):
    """WCAG AA for text, 4.5:1: a flat button's label under the pointer and pressed, on the card, and
    the muted text (a system number) on the card."""
    for ground in (tones.flat_hover, tones.flat_pressed, tones.card_bg):
        assert _contrast(tones.quiet_text, ground) >= 4.5, ground
    assert _contrast(tones.muted_text, tones.card_bg) >= 4.5


def test_a_theme_switch_redraws_a_marked_button_too():
    joins, plain = _Button(kind="QToolButton"), _Button(kind="QToolButton")
    theme.set_marked(joins, True)
    theme.set_marked(plain, False)
    app = _App(lightness=240, widgets=[joins, plain])
    theme._scheme["dark"] = False
    theme.apply(app)
    app.hints.colorSchemeChanged.emit(SimpleNamespace(name="Dark"))
    assert joins.sheet == theme.marked_sheet(True, True)
    assert plain.sheet == theme.marked_sheet(True, True, False)
    app.hints.colorSchemeChanged.emit(SimpleNamespace(name="Light"))
    assert joins.sheet == theme.marked_sheet(True, False)
    assert plain.sheet == theme.marked_sheet(True, False, False)


def _desktop_sources():
    texts = {"genizah_app.py": (ROOT / "genizah_app.py").read_text(encoding="utf-8")}
    for path in sorted((ROOT / "desktop").rglob("*.py")):
        texts[path.relative_to(ROOT).as_posix()] = path.read_text(encoding="utf-8")
    return texts


def test_the_joins_buttons_are_marked_when_the_page_has_joins_and_plain_when_not():
    """Browse and the Manuscript Viewer's two: they were filled green or grey (blue before the
    page was read), with white text."""
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert app_src.count("browse_bars.show_joins(self.btn_b_joins, ") == 3
    assert app_src.count("browse_bars.show_joins(self.btn_b_joins)") == 2      # made, and none
    viewer = (ROOT / "desktop/result_dialog.py").read_text(encoding="utf-8")
    for name in ("self.btn_joins", "self.btn_compact_joins"):
        assert viewer.count(f"theme.set_marked({name}, True)") == 2, name
        assert viewer.count(f"theme.set_marked({name}, False)") == 2, name     # made, and none
    for text, names in ((app_src, ("btn_b_joins",)), (viewer, ("btn_joins", "btn_compact_joins"))):
        for name in names:
            assert f"self.{name}.setStyleSheet(" not in text, name


def test_cite_and_copy_link_are_plain_tool_buttons():
    viewer = (ROOT / "desktop/result_dialog.py").read_text(encoding="utf-8")
    for name in ("btn_cite", "btn_compact_cite", "btn_rd_copy_web"):
        assert f"self.{name}.setStyleSheet(" not in viewer, name


def test_comments_and_the_library_filter_are_rings_not_filled_squares():
    """Their colour says something (there are comments; libraries are shown only, or hidden), so
    it stays, as a border and a tint; the label is the window's own colour."""
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert "btn_b_view_comments.setStyleSheet(\"background-color: #f39c12; color: white" not in app_src
    assert "border: 1px solid #f39c12" in app_src
    for filled in ("background-color: #d32f2f; color: white", "background-color: #e65100; color: white"):
        assert filled not in app_src
    assert app_src.count("border: 1px solid #dc2626") == 1 and app_src.count("border: 1px solid #ea580c") == 1


def test_the_browse_globe_is_never_given_a_words_label():
    """Search, the Manuscript Viewer and Settings set it to "Translations ON", which a 32 px
    button cut to two letters."""
    for path, text in _desktop_sources().items():
        assert "btn_b_translations.setText(" not in text, path


def test_the_website_is_the_programs_icon_and_name_not_a_globe():
    """Beside the language switch, a globe read as one."""
    app_src = (ROOT / "genizah_app.py").read_text(encoding="utf-8")
    assert "\\U0001F310 GenizahSearch.com" not in app_src and "\U0001F310 GenizahSearch.com" not in app_src
    assert 'self.corner_website_btn = QPushButton("GenizahSearch.com")' in app_src
    assert "self.corner_website_btn.setIcon(QApplication.windowIcon())" in app_src
    assert 'self.side_nav.add_button("\\U0001F310"' not in app_src
    assert "self.nav_website_btn.set_image(QApplication.windowIcon())" in app_src


# -- the notification bars (desktop/widgets/info_bar.py) ------------------------------------------

def _luminance(colour: str) -> float:
    channels = [int(colour.lstrip("#")[i:i + 2], 16) / 255 for i in (0, 2, 4)]
    linear = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def _contrast(a: str, b: str) -> float:
    hi, lo = sorted((_luminance(a), _luminance(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


@pytest.mark.parametrize("dark", [False, True], ids=["light", "dark"])
@pytest.mark.parametrize("kind", theme.BAR_KINDS)
def test_every_bar_rule_is_scoped_to_the_bar_and_never_to_a_role_button(kind, dark):
    rules = _rules(theme.info_bar_sheet(kind, dark))
    assert rules
    for selector, props in rules:
        assert selector.startswith(f"QFrame#{theme.BAR_OBJECT_NAME}"), selector
        if "QPushButton" in selector:
            assert f"[{theme.BAR_PART_PROPERTY}=" in selector, selector
        assert not any("width" in name for name in props), (selector, props)    # no size from the sheet


@pytest.mark.parametrize("dark", [False, True], ids=["light", "dark"])
@pytest.mark.parametrize("kind", theme.BAR_KINDS)
def test_a_bars_text_and_its_marks_sign_read_on_their_ground(kind, dark):
    tones = theme.bar_tones(kind, dark)
    assert _contrast(tones.text, tones.bg) >= 7, (kind, dark)          # the message and the links
    assert _contrast(theme.BAR_MARK_SIGN, tones.accent) >= 4.5, (kind, dark)
    assert _contrast(tones.close_hover, tones.bg) >= 4.5, (kind, dark)


def test_each_kind_has_a_ground_of_its_own_in_light_and_in_dark():
    grounds = {theme.bar_tones(kind, dark).bg for kind in theme.BAR_KINDS for dark in (False, True)}
    assert len(grounds) == 2 * len(theme.BAR_KINDS)
    assert theme.bar_tones(theme.SUCCESS_KIND).accent == theme.PRIMARY


def test_the_line_under_a_bar_is_drawn_not_a_border_of_its_sheet():
    """A frame's stylesheet border counted in its height in one layout and not in another."""
    for kind in theme.BAR_KINDS:
        ground = dict(_rules(theme.info_bar_sheet(kind)))[f"QFrame#{theme.BAR_OBJECT_NAME}"]
        assert ground == {"background-color": theme.bar_tones(kind).bg, "border": "none"}


def test_focus_on_a_link_or_the_close_button_changes_only_a_colour():
    rules = dict(_rules(theme.info_bar_sheet(theme.INFO_KIND)))
    for part in (theme.BAR_LINK, theme.BAR_CLOSE):
        rest = rules[f'QFrame#{theme.BAR_OBJECT_NAME} QPushButton[{theme.BAR_PART_PROPERTY}="{part}"]']
        focus = rules[f'QFrame#{theme.BAR_OBJECT_NAME} QPushButton[{theme.BAR_PART_PROPERTY}="{part}"]:focus']
        assert rest["border"] == f"{theme.BORDER}px solid transparent"
        assert focus == {"border-color": theme.bar_tones(theme.INFO_KIND).text}


def test_an_unknown_bar_kind_is_refused():
    with pytest.raises(ValueError):
        theme.bar_tones("warning")
    with pytest.raises(ValueError):
        theme.set_bar_kind(_Button(), "warning")


def test_a_theme_switch_redraws_a_bar_too():
    bar, plain = _Button(), _Button()
    theme.set_bar_kind(bar, theme.ACTION_KIND)
    assert bar.sheet == theme.info_bar_sheet(theme.ACTION_KIND, False) and bar.log[-1] == "update"
    app = _App(lightness=240, widgets=[bar, plain])
    theme.apply(app)
    app.hints.colorSchemeChanged.emit(SimpleNamespace(name="Dark"))
    assert bar.sheet == theme.info_bar_sheet(theme.ACTION_KIND, True)
    assert plain.sheet == "" and plain.log == [] and app.sheets == []


def test_no_bar_names_a_colour_of_its_own():
    """The five bars' colours are the theme's: none of their files carries a hex colour."""
    for rel in ("desktop/widgets/info_bar.py", "desktop/index_rebuild_bar.py"):
        assert not re.search(r"#[0-9a-fA-F]{6}\b", (ROOT / rel).read_text(encoding="utf-8")), rel
    for rel, classes in (("desktop/update_ui.py", ("UpdateNotificationBar", "WhatsNewBar",
                                                    "TelemetryConsentBar")),
                         ("desktop/startup_tips.py", ("TipStrip",))):
        tree = ast.parse((ROOT / rel).read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.ClassDef) and node.name in classes:
                source = ast.get_source_segment((ROOT / rel).read_text(encoding="utf-8"), node)
                assert not re.search(r"#[0-9a-fA-F]{6}\b", source), node.name
                assert "setStyleSheet(" not in source, node.name
                assert [ast.unparse(b) for b in node.bases] == ["InfoBar"], node.name
