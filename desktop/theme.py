"""The desktop app's look, named in one place: colours, one corner radius, one padding, the
stylesheet built from them, and the button roles.

The app had no shared look: every widget carried its own style string, so the main action was
green on the Search tab, blue on Parallels Search, teal or emerald in the update windows and
amber in the tips strip, and a button with a literal background kept that background when it was
disabled. This module is where a look is decided once.

How it is used:

* ``build_stylesheet()`` returns the one stylesheet. Every rule in it is scoped to a button that
  carries a role, ``QPushButton[role="primary"]``.
* ``set_role(button, "primary")`` gives a button its role and that stylesheet. Qt reads a property
  selector when a widget is polished and not again, so a role that changes while the window is
  open (Search becoming Stop, and back) has to go through ``set_role``, which polishes the button
  again.
* ``fusion()`` is the style ``genizah_app.py`` gives the application: Fusion, whose check boxes and
  radio buttons show in a dark window too (``desktop/box_style.py``).
* ``apply(app)`` is called once by ``genizah_app.py``, right after ``app.setStyle(fusion())``: it
  notes whether the windows are light or dark, and restyles the role buttons when Windows switches
  its app theme while the program is open.
* The notification bars over the tabs (``desktop/widgets/info_bar.py``) take their look from
  ``info_bar_sheet`` and ``bar_tones``, by kind: info, action needed, success. ``set_bar_kind``
  gives a bar its sheet; ``apply`` draws the bars again on a switch between light and dark.
* A button with a role must not be given another style string: it would replace the role's.
  One that is a role on one face and has a look of its own on another (Resume, Pause) gives the
  role back first, with ``clear_role``.

Why the stylesheet is set on each role button and not on the application: once an application
has any stylesheet, Qt draws every widget through its stylesheet style, and that style sizes a
spin box differently from Fusion even when no rule names it (measured with PyQt 6.10 on Windows:
every QSpinBox, QDoubleSpinBox and QDateEdit 15 or 16 px wider and its height hint 4 px lower).
Set on the button, the stylesheet reaches that button only, and a widget that was given no role
looks exactly as it did. The widget's own sheet also wins over a parent's, so a role button keeps
its look inside a bar or a window that has colours of its own.

The roles:

* ``primary``: the main action of a tab, a window or a bar. One per row of buttons. Outlined:
  the quiet button's background with a green border and green semibold text.
* ``danger``: stops a running job or discards something.
* ``quiet``: the other choice beside a primary button (Cancel, Later, Not now, Previous tip, Next tip).
* ``toggle``: a button that is on or off (Translations, Visual Similarity). Off, it looks like a
  quiet button; on, it is outlined in green on a pale green. Its label is the same weight both
  ways, so the button does not change width when it is pressed.
* ``flat``: a tool in a bar that has many (Browse's bars, the image's). It has no frame until the
  pointer is on it, so a frame is left to a field, a list, the main button and what is on. One
  that can be on is then drawn as a toggle that is on. Always narrow; also for a tool button.

A button whose state is something found, not a choice (Joins: the page has joined fragments or
has none), is drawn like a toggle, on or off, with ``set_marked``, whatever its class. On, its
border is twice as wide, as the website rings its Joins button: a pale green alone was missed.

Each has a look at rest, under the pointer, pressed, with the keyboard focus, and disabled. The
disabled look is one grey for every role, in a light and a dark variant.

No Qt import: the stylesheet is plain text and the helpers use only what they are handed, so the
names and the builder can be read and tested without a display.
"""
from __future__ import annotations

from dataclasses import dataclass

ROLE_PROPERTY = "role"
PRIMARY_ROLE = "primary"
DANGER_ROLE = "danger"
QUIET_ROLE = "quiet"
TOGGLE_ROLE = "toggle"
FLAT_ROLE = "flat"
#: Something that is on and a press takes away (a filter, a step of a search): small and round-ended.
CHIP_ROLE = "chip"
#: A chip that says something is left out.
CHIP_NOT_ROLE = "chip_not"
#: Something to try (an example search, a recent one): outlined, round-ended.
PILL_ROLE = "pill"
ROLES = (PRIMARY_ROLE, DANGER_ROLE, QUIET_ROLE, TOGGLE_ROLE, FLAT_ROLE, CHIP_ROLE, CHIP_NOT_ROLE, PILL_ROLE)
#: The roles drawn with round ends (``ROUND``); they are as wide as their words, with no floor.
ROUND_ROLES = (CHIP_ROLE, CHIP_NOT_ROLE, PILL_ROLE)

#: A role button that shares a fixed slot with another button (Stop beside Pause) sets this
#: property to true: it has less padding at its sides, and its width is its code's alone.
NARROW_PROPERTY = "narrow"
#: A flat button that is an icon alone among others: it stands closer to them than words do.
BARE_PROPERTY = "bare"
#: A flat button whose words are bold: a name that opens what it names.
STRONG_PROPERTY = "strong"
#: On a button ``set_marked`` drew: true with the on look of a toggle, false with the off look.
MARKED_PROPERTY = "marked"
#: On a button ``set_marked`` drew with *flat*: off, it has no frame, as a flat button.
MARKED_FLAT_PROPERTY = "markedFlat"
#: The padding of a button ``set_marked`` draws: with the border, a tool button is as tall as
#: Fusion draws one (23 px at 9 pt Segoe UI).
MARKED_PADDING = 1
#: The border of a button ``set_marked`` draws on: the website's ``ring-2`` on its Joins button.
#: The padding gives up what the border gains, so the button keeps its size.
MARKED_ON_BORDER = 2
#: The width of a marked tool button's menu arrow.
MENU_ARROW_WIDTH = 14
#: On a button whose least width ``_fit_width`` raised to the floor: the one its code had set.
_WIDTH_PROPERTY = "_theme_width_before"

# The main colour is the website's green (--primary-700 of web/static/common.css). The main
# button is outlined in it, not filled with it: filled, with white bold text, it stood out more
# than anything else in the window. Its shades are in ``Shades``.
PRIMARY = "#047857"
DANGER = "#b91c1c"
DANGER_HOVER = "#991b1b"
DANGER_PRESSED = "#7f1d1d"
#: Text on a filled (danger) button.
ON_FILLED = "#ffffff"
#: The weight of the main and the stop button's label: semibold, a step under bold.
STRONG_WEIGHT = "600"

#: One corner radius and one padding, in pixels. With the one-pixel border a role button is as
#: tall as the Fusion buttons, line edits and lists beside it (24 px at 9 pt Segoe UI).
RADIUS = 4
#: The corners of a chip and a pill: Qt draws a corner wider than half the height square.
ROUND = 9
PADDING_V = 3
PADDING_H = 12
BORDER = 1
#: The focus look is a wider border in a contrasting colour; the padding gives up what the
#: border gains, so the button does not change size when it takes the focus.
FOCUS_BORDER = 2
#: The narrowest a role button is drawn, border and padding included: the floor Fusion gives
#: every text button, so a short label ("OK") does not make a small button. ``_fit_width`` sets
#: it; no rule of the stylesheet names a width.
BUTTON_MIN_WIDTH = 80
#: The side padding of a narrow button: with the border, the 14 px a Fusion button puts around
#: its label, so Stop keeps the room it had beside Pause at a larger text size.
NARROW_PADDING_H = 6
#: The side padding of a flat button that is an icon alone.
BARE_PADDING_H = 3
#: The least a narrow button may be squeezed to: its border and padding, no label. A narrow
#: button gets no width from the theme, so the code that owns its slot sets this.
NARROW_FLOOR = 2 * (NARROW_PADDING_H + BORDER)


@dataclass(frozen=True)
class Shades:
    """The colours that differ between a light and a dark window."""

    #: The main button: outlined, on the quiet button's background, with a green border and
    #: green text, a pale green under the mouse (the website's --primary-50 to -900). In a dark
    #: window the text is the palest green and the border a middle one: the bright greens
    #: stood out there more than anything else.
    primary_bg: str
    primary_text: str
    primary_border: str
    primary_hover: str
    primary_hover_border: str
    primary_pressed: str
    primary_pressed_border: str
    #: The focus border of the main button.
    primary_focus: str
    quiet_bg: str
    quiet_text: str
    quiet_border: str
    quiet_hover: str
    quiet_pressed: str
    #: A toggle that is on.
    toggle_on_bg: str
    toggle_on_text: str
    toggle_on_border: str
    toggle_on_hover: str
    disabled_bg: str
    disabled_text: str
    disabled_border: str
    #: The focus border of the stop button: it has to stand out from the fill and the window.
    focus_ring: str
    #: The focus border of a quiet button.
    quiet_focus: str
    #: A search hit in a results snippet: its ground and its text (the website's
    #: ``.highlight-match``: yellow under dark text, a dark amber under white in a dark window).
    #: The hit carries both, so it reads the same on a selected row.
    hit_bg: str
    hit_text: str
    #: A selected row of the results table: a tint, under the window's own text colour.
    row_selected: str
    #: A flat button under the pointer, and pressed: on the window's ground, on the card's and on a tab's, which
    #: in a dark window is lighter than the window.
    flat_hover: str
    flat_pressed: str
    #: The card that names what is open (Browse's manuscript): its ground and its edge.
    card_bg: str
    card_border: str
    #: What is said beside the main thing (a system number, "of 12 pages"): AA on the window's
    #: ground and on the card's.
    muted_text: str
    #: A chip, a chip that leaves something out: ground, text, edge, and ground under the pointer.
    chip: tuple[str, str, str, str]
    chip_not: tuple[str, str, str, str]
    #: A pill's edge.
    pill_border: str


LIGHT = Shades(
    primary_bg="#ffffff", primary_text=PRIMARY, primary_border=PRIMARY,
    primary_hover="#ecfdf5", primary_hover_border=PRIMARY,
    primary_pressed="#d1fae5", primary_pressed_border="#065f46", primary_focus="#064e3b",
    quiet_bg="#ffffff", quiet_text="#1f2937", quiet_border="#c3c9d2",
    quiet_hover="#f1f5f4", quiet_pressed="#e2e8e6",
    toggle_on_bg="#ecfdf5", toggle_on_text=PRIMARY, toggle_on_border=PRIMARY, toggle_on_hover="#d1fae5",
    disabled_bg="#e5e7eb", disabled_text="#9ca3af", disabled_border="#d1d5db",
    focus_ring="#111827", quiet_focus=PRIMARY,
    hit_bg="#fde68a", hit_text="#1f2937", row_selected="#d1fae5",
    flat_hover="#dde8e3", flat_pressed="#cbdad3", card_bg="#eef7f3", card_border="#bfe0d3",
    muted_text="#5b6470",
    chip=("#e8f0fe", "#1558b0", "#a8c7fa", "#d2e3fc"), chip_not=("#ffe3e6", "#b3261e", "#ef9a9a", "#ffcdd2"),
    pill_border="#7fb8a3",
)
DARK = Shades(
    primary_bg="#3a3d41", primary_text="#d1fae5", primary_border="#10b981",
    primary_hover="#064e3b", primary_hover_border="#34d399",
    primary_pressed="#065f46", primary_pressed_border="#34d399", primary_focus="#a7f3d0",
    quiet_bg="#3a3d41", quiet_text="#f3f4f6", quiet_border="#6b7280",
    quiet_hover="#474b50", quiet_pressed="#2d3033",
    toggle_on_bg="#064e3b", toggle_on_text="#d1fae5", toggle_on_border="#10b981", toggle_on_hover="#065f46",
    disabled_bg="#3a3d41", disabled_text="#7d838c", disabled_border="#4b5057",
    focus_ring="#ffffff", quiet_focus="#34d399",
    hit_bg="#a16207", hit_text="#ffffff", row_selected="#064e3b",
    flat_hover="#5c6269", flat_pressed="#696f77", card_bg="#22332c", card_border="#3b5a4d",
    muted_text="#aab2bd",
    chip=("#1e3a5f", "#cfe0fd", "#3b6ea5", "#27496f"), chip_not=("#5c1f1f", "#fbd5d5", "#a35050", "#702828"),
    pill_border="#3f7f68",
)

#: The edge of a check box and of a radio button in a dark window, and of a disabled one, which is the
#: disabled text's grey (``desktop/box_style.py``). Each is 3:1 or more on the window, on a card, in
#: a list and in a menu. A light window keeps Fusion's own edge.
BOX_EDGE = "#9ca3af"
BOX_EDGE_OFF = DARK.disabled_text

#: The line-break mark (``‖``) inside a results snippet: a grey that reads on either ground.
LINE_BREAK_MARK = "#888888"


def shades(dark: bool) -> Shades:
    return DARK if dark else LIGHT


# -- the notification bars ------------------------------------------------------------------------
#
# The bars over the tabs (a new version, What's New, the usage-statistics question, the tip, the
# index) are one widget, ``desktop/widgets/info_bar.py``, with one height, one row of spacing and
# one look per kind. They had five colour schemes and three heights.

#: Something to know: a new version, the news, a tip, a build's progress, a question with no
#: pressure.
INFO_KIND = "info"
#: Something the program cannot do until the reader acts: no search index.
ACTION_KIND = "action"
#: Something that went well: the program was updated (What's New).
SUCCESS_KIND = "success"
BAR_KINDS = (INFO_KIND, ACTION_KIND, SUCCESS_KIND)

#: The object name every bar carries: its stylesheet's rules are scoped to it, so they reach the
#: bar's own label, links and progress bar and never a role button inside it.
BAR_OBJECT_NAME = "info_bar"
#: The property a bar carries its kind in: a switch between light and dark draws it again.
BAR_KIND_PROPERTY = "infoBarKind"
#: The property that names a part of a bar for its rules: a link or the close button.
BAR_PART_PROPERTY = "infoBarPart"
BAR_LINK = "link"
BAR_CLOSE = "close"
#: A bar's least height, and the room around its row: with a role button (24 px at 9 pt
#: Segoe UI) a bar is 36 px. A larger text size makes the row, and the bar, taller.
BAR_HEIGHT = 36
BAR_PADDING_V = 6
BAR_PADDING_H = 12
#: The room between the parts of a row, and the extra room before the close button.
BAR_SPACING = 8
BAR_CLOSE_GAP = 8
#: The progress bar of the index bar.
BAR_PROGRESS_WIDTH = 160
BAR_PROGRESS_HEIGHT = 14
#: The close button's glyph, larger than the text by this factor.
BAR_CLOSE_SCALE = 1.25


@dataclass(frozen=True)
class BarTones:
    """One kind of bar, in a light or a dark window."""

    #: The bar's ground and its text (the message, the links, the close button).
    bg: str
    text: str
    #: The line under the bar, and the progress bar's frame.
    border: str
    #: The kind's mark (a round sign before the message) and the progress bar's fill. The mark's
    #: sign is white on it.
    accent: str
    #: The progress bar's empty part.
    ground: str
    #: The close button under the pointer.
    close_hover: str


_BAR_TONES = {
    (INFO_KIND, False): BarTones(bg="#eff6ff", text="#1e3a8a", border="#bfdbfe", accent="#1d4ed8",
                                 ground="#ffffff", close_hover=DANGER),
    (ACTION_KIND, False): BarTones(bg="#fffbeb", text="#78350f", border="#fcd34d", accent="#b45309",
                                   ground="#ffffff", close_hover=DANGER),
    (SUCCESS_KIND, False): BarTones(bg="#ecfdf5", text="#064e3b", border="#a7f3d0", accent=PRIMARY,
                                    ground="#ffffff", close_hover=DANGER),
    (INFO_KIND, True): BarTones(bg="#172a46", text="#dbeafe", border="#1e40af", accent="#2563eb",
                                ground="#1f2937", close_hover="#f87171"),
    (ACTION_KIND, True): BarTones(bg="#3b2a0c", text="#fef3c7", border="#92400e", accent="#b45309",
                                  ground="#1f2937", close_hover="#f87171"),
    (SUCCESS_KIND, True): BarTones(bg="#0b2f25", text="#d1fae5", border="#065f46", accent=PRIMARY,
                                   ground="#1f2937", close_hover="#f87171"),
}

#: The sign on a bar's mark.
BAR_MARK_SIGN = "#ffffff"


def bar_tones(kind: str, dark: bool = False) -> BarTones:
    if kind not in BAR_KINDS:
        raise ValueError(f"kind must be one of {BAR_KINDS}, not {kind!r}")
    return _BAR_TONES[(kind, bool(dark))]


def info_bar_sheet(kind: str, dark: bool = False) -> str:
    """The stylesheet of a bar of *kind*: its ground and the line under it, its label, its links,
    its close button and its progress bar. Every rule is scoped to the bar's object name, and the
    links and the close button by a property no role button carries, so a role button inside the
    bar keeps the role's look (its own sheet wins where both name a property).

    The links and the close button have a border the colour of the ground at rest and the text's
    colour with the keyboard focus, so taking the focus shows and changes no size.

    The line under the bar is not a border of this sheet: Qt counts a frame's stylesheet border
    in its height in some layouts and not in others (the tip was 37 px beside 36), so the bar
    draws it (``InfoBar.paintEvent``) in ``BarTones.border``."""
    t = bar_tones(kind, dark)
    bar = f"QFrame#{BAR_OBJECT_NAME}"
    part = f"{bar} QPushButton[{BAR_PART_PROPERTY}="
    link, close = f'{part}"{BAR_LINK}"]', f'{part}"{BAR_CLOSE}"]'
    return "\n".join([
        f"{bar} {{ background-color: {t.bg}; border: none; }}",
        f"{bar} QLabel {{ color: {t.text}; background: transparent; border: none; }}",
        f"{link} {{ color: {t.text}; background: transparent; border: {BORDER}px solid transparent; "
        f"border-radius: {RADIUS}px; padding: {PADDING_V}px 4px; text-decoration: underline; }}",
        f"{link}:focus {{ border-color: {t.text}; }}",
        f"{close} {{ color: {t.text}; background: transparent; border: {BORDER}px solid transparent; "
        f"border-radius: {RADIUS}px; padding: 0px 6px; }}",
        f"{close}:hover {{ color: {t.close_hover}; }}",
        f"{close}:focus {{ border-color: {t.text}; }}",
        f"{bar} QProgressBar {{ background-color: {t.ground}; border: {BORDER}px solid {t.border}; "
        f"border-radius: 3px; }}",
        f"{bar} QProgressBar::chunk {{ background-color: {t.accent}; border-radius: 2px; }}",
    ]) + "\n"


def _selector(role: str, state: str = "") -> str:
    return f'QPushButton[{ROLE_PROPERTY}="{role}"]{state}'


def _role_rules(role: str, *, bg: str, text: str, border: str, hover: str, hover_border: str,
                pressed: str, pressed_border: str, focus: str, weight: str, tones: Shades,
                checked: tuple[str, str, str, str] | None = None, radius: int = RADIUS) -> list[str]:
    """The rules of one role. *checked* is the on look of a toggle: background, text, border,
    and background under the pointer."""
    grown = FOCUS_BORDER - BORDER
    narrow = f'[{NARROW_PROPERTY}="true"]'
    on = []
    if checked is not None:
        on_bg, on_text, on_border, on_hover = checked
        on = [
            f"{_selector(role, ':checked')} {{ background-color: {on_bg}; color: {on_text}; "
            f"border-color: {on_border}; }}",
            f"{_selector(role, ':checked:hover')} {{ background-color: {on_hover}; }}",
        ]
    # Of two rules that match a button, the one written later is used: the on look follows the
    # rest, hover and pressed ones, the focus border follows the on look, the narrow rules follow
    # the ones they change, and the disabled look comes last.
    # No rule names a width: ``_fit_width`` says why.
    return [
        f"{_selector(role)} {{ background-color: {bg}; color: {text}; "
        f"border: {BORDER}px solid {border}; border-radius: {radius}px; "
        f"padding: {PADDING_V}px {PADDING_H}px; font-weight: {weight}; }}",
        f"{_selector(role, ':hover')} {{ background-color: {hover}; border-color: {hover_border}; }}",
        f"{_selector(role, ':pressed')} {{ background-color: {pressed}; border-color: {pressed_border}; }}",
        *on,
        f"{_selector(role, ':focus')} {{ border: {FOCUS_BORDER}px solid {focus}; "
        f"padding: {PADDING_V - grown}px {PADDING_H - grown}px; }}",
        f"{_selector(role, narrow)} {{ padding: {PADDING_V}px {NARROW_PADDING_H}px; }}",
        f"{_selector(role, narrow + ':focus')} {{ "
        f"padding: {PADDING_V - grown}px {NARROW_PADDING_H - grown}px; }}",
        f"{_selector(role, ':disabled')} {{ background-color: {tones.disabled_bg}; "
        f"color: {tones.disabled_text}; border-color: {tones.disabled_border}; }}",
    ]


def build_stylesheet(dark: bool = False) -> str:
    """The stylesheet of the role buttons, for a light or a dark window."""
    tones = shades(dark)
    rules = _role_rules(
        PRIMARY_ROLE, bg=tones.primary_bg, text=tones.primary_text, border=tones.primary_border,
        hover=tones.primary_hover, hover_border=tones.primary_hover_border,
        pressed=tones.primary_pressed, pressed_border=tones.primary_pressed_border,
        focus=tones.primary_focus, weight=STRONG_WEIGHT, tones=tones)
    rules += _role_rules(
        DANGER_ROLE, bg=DANGER, text=ON_FILLED, border=DANGER, hover=DANGER_HOVER,
        hover_border=DANGER_HOVER, pressed=DANGER_PRESSED, pressed_border=DANGER_PRESSED,
        focus=tones.focus_ring, weight=STRONG_WEIGHT, tones=tones)
    rules += _role_rules(
        QUIET_ROLE, bg=tones.quiet_bg, text=tones.quiet_text, border=tones.quiet_border,
        hover=tones.quiet_hover, hover_border=tones.quiet_border, pressed=tones.quiet_pressed,
        pressed_border=tones.quiet_border, focus=tones.quiet_focus, weight="normal", tones=tones)
    rules += _role_rules(
        TOGGLE_ROLE, bg=tones.quiet_bg, text=tones.quiet_text, border=tones.quiet_border,
        hover=tones.quiet_hover, hover_border=tones.quiet_border, pressed=tones.quiet_pressed,
        pressed_border=tones.quiet_border, focus=tones.quiet_focus, weight="normal", tones=tones,
        checked=(tones.toggle_on_bg, tones.toggle_on_text, tones.toggle_on_border, tones.toggle_on_hover))
    for role, (bg, text, border, hover) in ((CHIP_ROLE, tones.chip), (CHIP_NOT_ROLE, tones.chip_not)):
        rules += _role_rules(role, bg=bg, text=text, border=border, hover=hover, hover_border=border, pressed=hover,
                             pressed_border=text, focus=text, weight="normal", tones=tones, radius=ROUND)
    rules += _role_rules(
        PILL_ROLE, bg=tones.quiet_bg, text=tones.quiet_text, border=tones.pill_border, hover=tones.toggle_on_bg,
        hover_border=tones.primary_border, pressed=tones.toggle_on_hover, pressed_border=tones.primary_border,
        focus=tones.quiet_focus, weight="normal", tones=tones, radius=ROUND)
    rules += _flat_rules(tones)
    return "\n".join(rules) + "\n"


#: The object name of a panel that lies over an image or a canvas: a scale bar, a mark, a line of text.
OVER_IMAGE = "over_image"
#: The property of a button on it that has no border: the "×" that closes it.
OVER_IMAGE_BARE = "bare"


def over_image_sheet() -> str:
    """The stylesheet of such a panel: white on dark in both themes, for what is under it is a photograph and not
    the window."""
    grown, panel = FOCUS_BORDER - BORDER, f"QFrame#{OVER_IMAGE}"
    return "\n".join([
        f"{panel} {{ background-color: rgba(0, 0, 0, 184); border: none; border-radius: {RADIUS}px; }}",
        f"{panel} QLabel {{ color: {ON_FILLED}; background-color: transparent; }}",
        f"{panel} QPushButton {{ color: {ON_FILLED}; background-color: transparent; font-weight: normal; "
        f"border: {BORDER}px solid rgba(255, 255, 255, 153); border-radius: {RADIUS}px; "
        f"padding: {PADDING_V}px {NARROW_PADDING_H}px; }}",
        f"{panel} QPushButton[{OVER_IMAGE_BARE}=\"true\"] {{ border-color: transparent; }}",
        f"{panel} QPushButton:hover {{ background-color: rgba(255, 255, 255, 38); }}",
        f"{panel} QPushButton:focus {{ border: {FOCUS_BORDER}px solid {ON_FILLED}; "
        f"padding: {PADDING_V - grown}px {NARROW_PADDING_H - grown}px; }}",
    ]) + "\n"


def _flat_rules(tones: Shades) -> list[str]:
    """The flat role's rules, for a push button and a tool button: the box of a narrow role button,
    with no frame and no ground of its own at rest or disabled. A menu it opens has no arrow: the
    whole button opens it."""
    grown = FOCUS_BORDER - BORDER
    narrow, strong = f'[{NARROW_PROPERTY}="true"]', f'[{STRONG_PROPERTY}="true"]'
    bare = f'[{BARE_PROPERTY}="true"]'
    rules = []
    for kind in ("QPushButton", "QToolButton"):
        def of(state=""):
            return f'{kind}[{ROLE_PROPERTY}="{FLAT_ROLE}"]{state}'
        rules += [
            f"{of()} {{ background-color: transparent; color: {tones.quiet_text}; "
            f"border: {BORDER}px solid transparent; border-radius: {RADIUS}px; "
            f"padding: {PADDING_V}px {NARROW_PADDING_H}px; font-weight: normal; }}",
            f"{of(strong)} {{ font-weight: bold; }}",
            f"{of(':hover')} {{ background-color: {tones.flat_hover}; }}",
            f"{of(':pressed')} {{ background-color: {tones.flat_pressed}; }}",
            f"{of(':checked')} {{ background-color: {tones.toggle_on_bg}; color: {tones.toggle_on_text}; "
            f"border-color: {tones.toggle_on_border}; }}",
            f"{of(':checked:hover')} {{ background-color: {tones.toggle_on_hover}; }}",
            f"{of(':focus')} {{ border: {FOCUS_BORDER}px solid {tones.quiet_focus}; "
            f"padding: {PADDING_V - grown}px {NARROW_PADDING_H - grown}px; }}",
            f"{of(narrow)} {{ padding: {PADDING_V}px {NARROW_PADDING_H}px; }}",
            f"{of(narrow + ':focus')} {{ padding: {PADDING_V - grown}px {NARROW_PADDING_H - grown}px; }}",
            f"{of(bare)} {{ padding: {PADDING_V}px {BARE_PADDING_H}px; }}",
            f"{of(bare + ':focus')} {{ padding: {PADDING_V - grown}px {BARE_PADDING_H - grown}px; }}",
            f"{of('::menu-indicator')} {{ image: none; }}",
            f"{of(':disabled')} {{ background-color: transparent; color: {tones.disabled_text}; "
            f"border-color: transparent; }}",
        ]
    return rules


# -- Text size ------------------------------------------------------------------------------------
#: What the window's text gains, in points, at each level of Settings > Text size (Ctrl+= /
#: Ctrl+- / Ctrl+0, A+ / A- beside the tabs): a pixel a level at 96 dpi, 12 px text becoming
#: 13, 14 and 15. The result lists gain more, 0, 2, 4, 6 (``GenizahGUI.RESULTS_TEXT_STEPS``):
#: they are what is read, and the tabs, toolbars and corner buttons around them have to fit in
#: a window 1280 px wide at the largest level. With 3 points a level there the tab names were
#: cut down to a word or two.
TEXT_STEPS = (0.0, 0.75, 1.5, 2.25)
#: On a widget whose text follows the level: its size, in points from the window's base size.
TEXT_OFFSET_PROPERTY = "textOffset"
#: On a widget whose fixed width or height follows the level: that size at the first level of the
#: 9 pt base (``DEFAULT_BASE_PT``), in pixels.
TEXT_WIDTH_PROPERTY = "textWidth"
TEXT_HEIGHT_PROPERTY = "textHeight"

#: The program's own text size in points before any level (the system's, 9 pt Segoe UI on
#: Windows; None until ``set_text_level`` is told it) and the level.
_text = {"base": None, "level": 0}
#: The base size when none has been given.
DEFAULT_BASE_PT = 9.0


def base_pt() -> float | None:
    """The program's text size at the first level, in points, once ``set_text_level`` was told
    it: the application's font is that size plus the level's step after that."""
    return _text["base"]


def text_pt(offset: float = 0.0, level: int | None = None) -> float:
    """The size, in points, of text *offset* points from the window's base size, at *level*
    (the level now when left out)."""
    if level is None:
        level = _text["level"]
    return (_text["base"] or DEFAULT_BASE_PT) + TEXT_STEPS[level] + offset


def follow_text_size(widget, offset: float = 0.0, *, width: int | None = None,
                     height: int | None = None) -> None:
    """Size *widget*'s text *offset* points from the window's base size, now and at every level.

    The offset says how the text stands to the window's: 0 is the window's size, -0.75 is the
    11 px a quiet label had beside 9 pt (12 px) text, 3 is the 16 px of an icon drawn with a
    symbol. *width* and *height* are a fixed width and height at the first level of the 9 pt base
    (``DEFAULT_BASE_PT``), in pixels; they grow with the text, from that size, so also where the
    system's own text is larger, and are never less than the label needs (``label_room``): give
    them after the widget's text, icon and stylesheet. The widgets inside *widget* do not take its size where *widget*
    or they have a stylesheet (``set_text_level`` says why): give each its own offset.

    The size is the widget's font, not a ``font-size`` in its stylesheet: a stylesheet's size
    would be the widget's whatever its font said, and would have to be written again at every
    level. A stylesheet that names a size must not be given to the widget as well."""
    widget.setProperty(TEXT_OFFSET_PROPERTY, float(offset))
    widget.setProperty(TEXT_WIDTH_PROPERTY, width)
    widget.setProperty(TEXT_HEIGHT_PROPERTY, height)
    _size(widget)


def _size(widget) -> None:
    offset = widget.property(TEXT_OFFSET_PROPERTY)
    font = widget.font()
    size = text_pt(offset)
    if font.pointSizeF() != size:
        font.setPointSizeF(size)
        widget.setFont(font)
        _forget_list_sizes(widget)
    grown = text_grown(offset)
    width = widget.property(TEXT_WIDTH_PROPERTY)
    height = widget.property(TEXT_HEIGHT_PROPERTY)
    if width or height:
        room = label_room(widget)
        if width:
            widget.setFixedWidth(max(round(width * grown), room[0]))
        if height:
            widget.setFixedHeight(max(round(height * grown), room[1]))


def refit(widget) -> None:
    """Size *widget* again where ``follow_text_size`` gave it a fixed size, after a change to what
    it shows: an icon given after its size (desktop/widgets/icons.py: ``set_icon``)."""
    if widget.property(TEXT_OFFSET_PROPERTY) is not None:
        _size(widget)


def text_grown(offset: float = 0.0) -> float:
    """How much larger text *offset* points from the window's size is now than at the first level
    of the 9 pt base, which the program's pixel sizes were drawn for (never less than 1): a system
    whose own text is larger (Windows' Text size) has larger text at every level, and a height of
    26 px held 15 pt text cut at the first level."""
    return max(1.0, text_pt(offset) / (DEFAULT_BASE_PT + offset))


def label_room(widget, text: str | None = None) -> tuple[int, int]:
    """The least width and height that show *widget*'s whole label (*text*, given, in its place),
    (0, 0) for one that shortens its own (``shown_label``, ``shown_text``: desktop/widgets) or
    wraps it: a fixed size never cuts it, also where the label is longer than the size was drawn
    for (another language, a font whose letters are wider than Segoe UI's). A push button's room
    is its label's (and icon's, and its menu's arrow) with its style's margins around it, without
    the least width Fusion gives any button with a label; a list's (combo box) is its longest
    row's, as Qt reckons a list's size from its rows; a spin box's is its size hint, which holds
    its longest value."""
    from PyQt6.QtCore import QRect, QSize, Qt
    from PyQt6.QtWidgets import (
        QAbstractButton, QAbstractSpinBox, QComboBox, QLabel, QPushButton, QStyle, QStyleOptionButton,
        QStyleOptionComboBox,
    )
    if hasattr(widget, "shown_label") or hasattr(widget, "shown_text"):
        return 0, 0
    if isinstance(widget, QPushButton):
        text, icon = widget.text() if text is None else text, not widget.icon().isNull()
        if not text and not icon:
            return 0, 0
        opt = QStyleOptionButton()
        try:
            widget.initStyleOption(opt)        # protected: PyQt reaches it on a button Python made
        except RuntimeError:
            return 0, 0
        opt.rect = QRect(0, 0, 1000, 1000)
        inner = widget.style().subElementRect(QStyle.SubElement.SE_PushButtonContents, opt, widget)
        need = widget.fontMetrics().size(Qt.TextFlag.TextShowMnemonic, text) if text else QSize(0, 0)
        w, h = need.width(), need.height()
        if icon:                               # as QPushButton.sizeHint counts it (overflow_row)
            w += widget.iconSize().width() + 4
            h = max(h, widget.iconSize().height())
        if widget.menu() is not None:
            w += widget.style().pixelMetric(QStyle.PixelMetric.PM_MenuButtonIndicator, opt, widget)
        return w + 1000 - inner.width(), h + 1000 - inner.height()
    if isinstance(widget, QComboBox):
        fm, widest = widget.fontMetrics(), 0
        for i in range(widget.count()):
            icon = widget.iconSize().width() + 4 if not widget.itemIcon(i).isNull() else 0
            widest = max(widest, fm.boundingRect(widget.itemText(i)).width() + icon)
        opt = QStyleOptionComboBox()
        widget.initStyleOption(opt)
        size = widget.style().sizeFromContents(QStyle.ContentsType.CT_ComboBox, opt,
                                               QSize(widest, max(fm.height(), 14) + 2), widget)
        return size.width(), size.height()
    if isinstance(widget, QAbstractSpinBox):
        hint = widget.sizeHint()
        return hint.width(), hint.height()
    if isinstance(widget, QLabel) and widget.wordWrap():
        return 0, 0
    if isinstance(widget, (QAbstractButton, QLabel)):
        hint = widget.sizeHint()
        return hint.width(), hint.height()
    return 0, 0


def set_text_level(app, level: int, base: float | None = None) -> int:
    """Make *level* the program's text size: the application's font, and the widgets
    ``follow_text_size`` was given, now and those made later. *base* is the size at the first
    level, in points, when it is known. The level is held to the steps there are; the one used
    is returned.

    The size is the application's font, not the main window's: Qt sizes a widget that has a
    stylesheet, and every widget inside one, from the application's font, and only when the
    widget is polished (measured with PyQt 6.10: a window's new font reached none of them, and
    neither did the application's until they were polished again). So the font is set on the
    application and those widgets are polished again; windows and widgets made later start at
    the size."""
    try:
        level = max(0, min(len(TEXT_STEPS) - 1, int(level)))
    except (TypeError, ValueError):
        level = 0
    if base is not None and base > 0:
        _text["base"] = float(base)
    _text["level"] = level
    font = app.font()
    if font.pointSizeF() != text_pt():
        font.setPointSizeF(text_pt())
        app.setFont(font)
        for widget in app.allWidgets():
            if _under_a_stylesheet(widget):
                style = widget.style()
                style.unpolish(widget)
                style.polish(widget)
                widget.updateGeometry()
        # A role button's floor was decided in the old font: a label that needed less than
        # BUTTON_MIN_WIDTH may need more now, and the floor would let a crowded row cut it.
        for widget in app.allWidgets():
            if role_of(widget) is not None:
                _fit_width(widget)
            _forget_list_sizes(widget)
    for widget in app.allWidgets():
        if widget.property(TEXT_OFFSET_PROPERTY) is not None:
            _size(widget)
    return level


def _forget_list_sizes(widget) -> None:
    """A list (combo box) whose font changed keeps the least width it measured in its old font
    (Qt 6 drops only its size hint on a font change), and a crowded row squeezes it to that width,
    under its rows: a style change drops both."""
    from PyQt6.QtCore import QEvent
    from PyQt6.QtWidgets import QApplication, QComboBox
    if isinstance(widget, QComboBox):
        QApplication.sendEvent(widget, QEvent(QEvent.Type.StyleChange))


def _under_a_stylesheet(widget) -> bool:
    """Whether *widget* or a widget it is inside has a stylesheet of its own."""
    while widget is not None:
        if widget.styleSheet():
            return True
        widget = widget.parentWidget()
    return False


def is_dark(palette) -> bool:
    """The probe the rest of the desktop code uses: a window darker than mid grey."""
    return palette.window().color().lightness() < 128


#: Whether the role buttons are drawn for dark windows. ``apply`` decides it.
_scheme = {"dark": False}


def fusion():
    """The application's style: Fusion, with check boxes and radio buttons that show in a dark window."""
    from desktop.box_style import BoxStyle
    return BoxStyle()


def apply(app) -> None:
    """Note whether the windows are light or dark, give the role buttons that exist that look,
    and do so again when Windows switches between its light and dark app theme while the program
    is open. Called once, right after ``app.setStyle(fusion())``."""
    _use(app, is_dark(app.palette()))
    changed = getattr(app.styleHints(), "colorSchemeChanged", None)   # Qt 6.5 and later
    if changed is not None and not getattr(app, "_theme_follows_scheme", False):
        app._theme_follows_scheme = True
        changed.connect(lambda scheme=None: _use(app, _scheme_is_dark(scheme, app)))


def _scheme_is_dark(scheme, app) -> bool:
    """Qt sends the signal before it changes the application palette, so the scheme the signal
    carries decides; the palette only when the scheme is not known."""
    name = getattr(scheme, "name", "")
    if name in ("Dark", "Light"):
        return name == "Dark"
    return is_dark(app.palette())


def _use(app, dark: bool) -> None:
    if dark == _scheme["dark"]:
        return
    _scheme["dark"] = dark
    for widget in app.allWidgets():
        if role_of(widget) is not None:
            _attach(widget)
        elif widget.property(MARKED_PROPERTY) is not None:
            set_marked(widget, widget.property(MARKED_PROPERTY))
        elif widget.property(BAR_KIND_PROPERTY) is not None:
            set_bar_kind(widget, widget.property(BAR_KIND_PROPERTY))


def dark_now() -> bool:
    """Whether the windows are drawn dark (``apply`` decides it)."""
    return _scheme["dark"]


def set_bar_kind(bar, kind: str) -> None:
    """Give a notification bar the look of *kind*, now; a switch between light and dark draws it
    again. The bar repaints its mark itself (``desktop/widgets/info_bar.py``)."""
    bar_tones(kind)                                  # refuses an unknown kind
    bar.setProperty(BAR_KIND_PROPERTY, kind)
    _give_sheet(bar, info_bar_sheet(kind, _scheme["dark"]))
    bar.update()


def _attach(button) -> None:
    """Give *button* the role stylesheet as its own, read with the properties it has now; a
    button without a role gets none."""
    sheet = build_stylesheet(_scheme["dark"]) if role_of(button) is not None else ""
    if not _give_sheet(button, sheet):
        style = button.style()
        style.unpolish(button)
        style.polish(button)
        button.update()
    _fit_width(button)


def _fit_width(button) -> None:
    """A role button with a short label is still ``BUTTON_MIN_WIDTH`` wide; one with a longer
    label keeps the least width Qt works out from the label.

    The floor is a least width set here, and only where the label needs less than the floor. It
    is not a ``min-width`` in the stylesheet, for two reasons, both measured with PyQt 6.10:

    * Qt turns a ``min-width`` in a matching rule, even 0, into the widget's least width, in
      place of the one its code set: as a role, Resume lost its fixed 34 px.
    * A least width that is set, by a rule or by code, is the width a crowded row may squeeze
      the button to, whatever its label needs; a button with none set is never made narrower
      than its label. With the floor in the stylesheet, Advanced Scoring in Lab Mode's panel
      was cut to 80 px, and its label with it, in a window 1400 px wide.

    A narrow button, whose slot is its code's, is given no width, nor is a chip or a pill. A label that changes should
    change before the role is given, or the role given again."""
    before = button.property(_WIDTH_PROPERTY)
    if before is not None:                         # give back what an earlier call raised
        if button.minimumWidth() == BUTTON_MIN_WIDTH:
            button.setMinimumWidth(before)
        button.setProperty(_WIDTH_PROPERTY, None)
    if role_of(button) in (None, *ROUND_ROLES) or button.property(NARROW_PROPERTY):
        return
    own = button.minimumWidth()
    if own < BUTTON_MIN_WIDTH <= button.maximumWidth() and button.sizeHint().width() < BUTTON_MIN_WIDTH:
        button.setProperty(_WIDTH_PROPERTY, own)
        button.setMinimumWidth(BUTTON_MIN_WIDTH)


def set_role(button, role: str, *, narrow: bool | None = None) -> None:
    """Give *button* a role and the look that goes with it, now.

    *narrow* true is for a button that shares a fixed slot (``NARROW_PROPERTY``): it takes its
    width from its code, not from the theme. Left out, what the button was told before stands,
    and a button told nothing is not narrow."""
    if role not in ROLES:
        raise ValueError(f"role must be one of {ROLES}, not {role!r}")
    if role == FLAT_ROLE:
        narrow = True
    if narrow is not None:
        button.setProperty(NARROW_PROPERTY, bool(narrow))
    button.setProperty(ROLE_PROPERTY, role)
    _attach(button)


def set_bare(button, bare: bool) -> None:
    """A flat button is an icon alone now (*bare*), or has its words again: the room at its sides."""
    if bool(button.property(BARE_PROPERTY)) != bare:
        button.setProperty(BARE_PROPERTY, bare)
        _attach(button)


def clear_role(button) -> None:
    """Take *button*'s role and its look away, now: for a button that is a role on one face and
    has a look of its own on another (Resume and Pause). The caller then gives it that look."""
    if button.property(ROLE_PROPERTY) is None:
        return
    button.setProperty(ROLE_PROPERTY, None)
    _attach(button)


def set_marked(button, on: bool, *, flat: bool | None = None) -> None:
    """Draw *button* like a toggle, on (*on*) or off: for a button whose state is something
    found, not a choice. Both looks have the same border and padding, so the button keeps its
    size: a tool button with a menu is 11 px narrower with a stylesheet than without, so off is
    not "no stylesheet". Any button class; not a role button. Give it off when the button is
    made. A switch between light and dark draws it again. *flat*: off, it has no frame, for a
    button among flat ones (Browse's Joins); left out, as it was told before."""
    if flat is not None:
        button.setProperty(MARKED_FLAT_PROPERTY, bool(flat))
    button.setProperty(MARKED_PROPERTY, bool(on))
    _give_sheet(button, marked_sheet(button.inherits("QToolButton"), _scheme["dark"], bool(on),
                                     flat=bool(button.property(MARKED_FLAT_PROPERTY))))


def _give_sheet(button, sheet: str) -> bool:
    """Set *sheet* as *button*'s own, if it is not already; whether it was set. The one place
    this module sets a stylesheet."""
    if button.styleSheet() == sheet:
        return False
    button.setStyleSheet(sheet)        # Qt polishes the button for a new sheet
    return True


def marked_sheet(tool_button: bool = False, dark: bool = False, on: bool = True, *,
                 flat: bool = False) -> str:
    """The stylesheet ``set_marked`` gives: the toggle's on or off look, and grey when disabled.
    *flat*: a flat button's off look, and its padding both ways."""
    kind = "QToolButton" if tool_button else "QPushButton"
    tones = shades(dark)
    if on:
        bg, text, border, hover = (tones.toggle_on_bg, tones.toggle_on_text, tones.toggle_on_border,
                                   tones.toggle_on_hover)
        width = MARKED_ON_BORDER
    else:
        bg, text, border, hover = tones.quiet_bg, tones.quiet_text, tones.quiet_border, tones.quiet_hover
        width = BORDER
        if flat:
            bg, border, hover = "transparent", "transparent", tones.flat_hover
    off_bg, off_border = ("transparent", "transparent") if flat else (tones.disabled_bg, tones.disabled_border)
    padding = f"{MARKED_PADDING + BORDER - width}px"
    if flat:            # as tall as the flat buttons beside it, and the menu's arrow inside
        padding = f"{PADDING_V + BORDER - width}px {NARROW_PADDING_H + BORDER - width}px"
    # A tool button's menu arrow, drawn inside the border: with a box of its own it stood
    # outside the outline.
    # And no arrow on a button that is all menu: Qt drew it in the corner, under the label, which says it
    # itself (the Manuscript Viewer's Joins).
    arrow = (f"{kind}::menu-button {{ border: none; background: transparent; width: {MENU_ARROW_WIDTH}px; }}\n"
             f"{kind}::menu-indicator {{ image: none; }}\n" if tool_button else "")
    return (f"{kind} {{ background-color: {bg}; color: {text}; border: {width}px solid {border}; "
            f"border-radius: {RADIUS}px; padding: {padding}; }}\n"
            f"{kind}:hover {{ background-color: {hover}; }}\n" + arrow +
            f"{kind}:disabled {{ background-color: {off_bg}; color: {tones.disabled_text}; "
            f"border-color: {off_border}; }}\n")


def role_of(button) -> str | None:
    """The role *button* carries, or None."""
    role = button.property(ROLE_PROPERTY)
    return role if role in ROLES else None

#: The list star, hollow or full: the website's ``--accent-amber``, in both schemes, as there.
LIST_STAR = "#f59e0b"

#: The dot on a new control (``desktop/new_controls.py``): the website's, in both schemes.
NEW_DOT = "#f59e0b"
#: Status and kind icons' own colours, as the website's (Tailwind's 600s), in both schemes:
#: approved / an identification, rejected, pending, a question.
ICON_GREEN, ICON_RED, ICON_AMBER, ICON_PURPLE = "#16a34a", "#dc2626", "#d97706", "#9333ea"


def icon_ink(button, *, disabled: bool = False, on: bool = False) -> str | None:
    """The colour of a drawn icon on *button* (``desktop/widgets/icons.py``): its label's, as its
    role or marked look gives it, grey when disabled; *on* for a toggle that is on. None for a
    button with neither, whose label takes the palette's colour."""
    role = role_of(button)
    marked = button.property(MARKED_PROPERTY)
    if role is None and marked is None:
        return None
    tones = shades(_scheme["dark"])
    if disabled:
        return tones.disabled_text
    if role == DANGER_ROLE:
        return ON_FILLED
    if role == PRIMARY_ROLE:
        return tones.primary_text
    if (role == TOGGLE_ROLE and on) or (role is None and marked):
        return tones.toggle_on_text
    if role in (CHIP_ROLE, CHIP_NOT_ROLE):
        return (tones.chip if role == CHIP_ROLE else tones.chip_not)[1]
    return tones.quiet_text
